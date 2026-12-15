/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package tasks

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	retrylib "github.com/avast/retry-go/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
)

// testUPID is a valid Proxmox UPID for use in tests.
const testUPID = "UPID:pve:00001234:00005678:AABBCCDD:vzcreate:100:root@pam:"

func newTestClient(t *testing.T, endpoint string) *Client {
	t.Helper()

	conn, err := api.NewConnection(endpoint, true, "", nil)
	require.NoError(t, err)

	creds, err := api.NewCredentials("", "", "", "user@pve!token=test", "", "")
	require.NoError(t, err)

	c, err := api.NewClient(creds, conn)
	require.NoError(t, err)

	return &Client{Client: c}
}

func writeJSON(w http.ResponseWriter, v any) {
	if err := json.NewEncoder(w).Encode(v); err != nil {
		panic(err)
	}
}

// TestWaitForTask_FailedTaskIncludesLog verifies that when a task fails with an
// actual error (not warnings), the error message includes the task log output.
func TestWaitForTask_FailedTaskIncludesLog(t *testing.T) {
	t.Parallel()

	mux := http.NewServeMux()

	// Task status: completed with an error exit code.
	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]any{
			"data": map[string]any{
				"status":     "stopped",
				"exitstatus": "ERROR: command failed",
			},
		})
	})

	// Task log: return lines including the error.
	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/log", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]any{
			"data": []map[string]any{
				{"n": 1, "t": "starting task"},
				{"n": 2, "t": "TASK ERROR: command failed"},
			},
		})
	})

	server := httptest.NewTLSServer(mux)
	defer server.Close()

	client := newTestClient(t, server.URL)

	result := client.WaitForTask(t.Context(), testUPID)
	require.Error(t, result.Err(), "WaitForTask should return error for non-OK exit code")

	assert.Contains(t, result.Err().Error(), "command failed")
}

// TestWaitForTask_FailedTaskWithLogFetchError verifies that when a task fails
// and fetching the log also fails, the original error is still returned.
func TestWaitForTask_FailedTaskWithLogFetchError(t *testing.T) {
	t.Parallel()

	mux := http.NewServeMux()

	// Task status: completed with error.
	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]any{
			"data": map[string]any{
				"status":     "stopped",
				"exitstatus": "ERROR",
			},
		})
	})

	// Task log: return error (log endpoint unavailable).
	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/log", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})

	server := httptest.NewTLSServer(mux)
	defer server.Close()

	client := newTestClient(t, server.URL)

	result := client.WaitForTask(t.Context(), testUPID)
	require.Error(t, result.Err())

	// Should still have the basic error info even if log fetch failed.
	assert.Contains(t, result.Err().Error(), "failed to complete with exit code: ERROR")
}

// TestWaitForTask_WarningsAreNonFatalByDefault verifies that when a task completes
// with warnings, WaitForTask succeeds and the warning text is available.
func TestWaitForTask_WarningsAreNonFatalByDefault(t *testing.T) {
	t.Parallel()

	mux := http.NewServeMux()

	// Task status: completed with warnings.
	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]any{
			"data": map[string]any{
				"status":     "stopped",
				"exitstatus": "WARNINGS: 1",
			},
		})
	})

	// Task log: verify it gets fetched even when warnings are ignored.
	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/log", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]any{
			"data": []map[string]any{
				{"n": 1, "t": "WARN: Systemd 258 detected. You may need to enable nesting."},
				{"n": 2, "t": "TASK WARNINGS: 1"},
			},
		})
	})

	server := httptest.NewTLSServer(mux)
	defer server.Close()

	client := newTestClient(t, server.URL)

	result := client.WaitForTask(t.Context(), testUPID)
	require.NoError(t, result.Err(), "WaitForTask should succeed — warnings are non-fatal by default")

	assert.True(t, result.HasWarnings(), "result should carry warning lines")
	assert.Len(t, result.Warnings(), 1, "TASK WARNINGS summary line should be filtered out")
	assert.Contains(t, result.Warnings()[0], "Systemd 258")
}

// TestWaitForTask_WithFailOnWarningsTreatsWarningsAsErrors verifies that when
// WithFailOnWarnings is used, a task completing with warnings returns an error.
func TestWaitForTask_WithFailOnWarningsTreatsWarningsAsErrors(t *testing.T) {
	t.Parallel()

	mux := http.NewServeMux()

	// Task status: completed with warnings.
	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]any{
			"data": map[string]any{
				"status":     "stopped",
				"exitstatus": "WARNINGS: 1",
			},
		})
	})

	// Task log: return warning lines (used by taskFailedResult when failOnWarnings is active).
	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/log", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]any{
			"data": []map[string]any{
				{"n": 1, "t": "WARN: some warning"},
				{"n": 2, "t": "TASK WARNINGS: 1"},
			},
		})
	})

	server := httptest.NewTLSServer(mux)
	defer server.Close()

	client := newTestClient(t, server.URL)

	result := client.WaitForTask(t.Context(), testUPID, WithFailOnWarnings())
	require.Error(t, result.Err(), "WaitForTask with WithFailOnWarnings should return error on warnings")
	assert.Contains(t, result.Err().Error(), "WARNINGS: 1", "error should include the exit code")

	// The WARN: line must also be surfaced as a separate warning so callers can emit it as a diagnostic.
	assert.True(t, result.HasWarnings(), "result should carry the warning lines")
	require.Len(t, result.Warnings(), 1)
	assert.Contains(t, result.Warnings()[0], "some warning")
}

// TestWaitForTask_FailedTaskWithWarningsDoesNotDuplicateWarnLines verifies that when a task
// fails and the log contains both error lines and WARN: lines, the WARN: text appears only in
// the separate warnings — not duplicated inside the error message.
func TestWaitForTask_FailedTaskWithWarningsDoesNotDuplicateWarnLines(t *testing.T) {
	t.Parallel()

	mux := http.NewServeMux()

	// Task status: failed with an error exit code.
	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]any{
			"data": map[string]any{
				"status":     "stopped",
				"exitstatus": "ERROR: allocation failed",
			},
		})
	})

	// Task log: mixed error and warning lines.
	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/log", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]any{
			"data": []map[string]any{
				{"n": 1, "t": "starting task"},
				{"n": 2, "t": "WARN: disk is nearly full"},
				{"n": 3, "t": "ERROR: allocation failed"},
				{"n": 4, "t": "TASK ERROR: allocation failed"},
			},
		})
	})

	server := httptest.NewTLSServer(mux)
	defer server.Close()

	client := newTestClient(t, server.URL)

	result := client.WaitForTask(t.Context(), testUPID)
	require.Error(t, result.Err())

	// The error message should contain the non-warning log lines.
	assert.Contains(t, result.Err().Error(), "allocation failed")
	assert.Contains(t, result.Err().Error(), "starting task")

	// The WARN: line must NOT appear in the error detail — it is surfaced separately as a warning.
	assert.NotContains(t, result.Err().Error(), "disk is nearly full",
		"WARN: lines should be excluded from the error detail to avoid duplication")

	// The warning should be available as a separate diagnostic.
	assert.True(t, result.HasWarnings(), "result should carry warning lines from the task log")
	require.Len(t, result.Warnings(), 1)
	assert.Contains(t, result.Warnings()[0], "disk is nearly full")
}

// dropConnection closes the request's connection without an HTTP response, as a client sees it when the
// endpoint cannot be reached.
func dropConnection(t *testing.T, w http.ResponseWriter) {
	t.Helper()

	hijacker, ok := w.(http.Hijacker)
	if !ok {
		t.Error("response writer cannot be hijacked")
		return
	}

	conn, _, err := hijacker.Hijack()
	if err != nil {
		t.Errorf("hijack: %v", err)
		return
	}

	_ = conn.Close()
}

// TestWaitForTask_SurvivesStatusPollsWithoutResponse verifies that a task is still waited for when its status
// cannot be polled for a while: the task runs in PVE whether the client reaches the API or not.
func TestWaitForTask_SurvivesStatusPollsWithoutResponse(t *testing.T) {
	t.Parallel()

	// One more than the attempts a single GET makes on its own, so the wait itself has to poll again.
	const unanswered = 4

	var polls atomic.Int32

	mux := http.NewServeMux()

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/status", func(w http.ResponseWriter, r *http.Request) {
		if polls.Add(1) <= unanswered {
			dropConnection(t, w)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]any{
			"data": map[string]any{
				"status":     "stopped",
				"exitstatus": "OK",
			},
		})
	})

	server := httptest.NewTLSServer(mux)
	defer server.Close()

	client := newTestClient(t, server.URL)

	result := client.WaitForTask(t.Context(), testUPID)
	require.NoError(t, result.Err(), "a status poll without a response must not fail the wait")
	assert.Greater(t, polls.Load(), int32(unanswered))
}

// attemptsPerPoll is how many times one status poll sends its GET before it gives up on a connection error.
const attemptsPerPoll = 3

// TestWaitForTask_TimeoutNamesTheFailedStatusPoll verifies that a wait that times out while its status polls
// get no response says so, and does not read as a task that was still running. The deadline arrives during the
// second poll, which must not erase what the first one found.
func TestWaitForTask_TimeoutNamesTheFailedStatusPoll(t *testing.T) {
	t.Parallel()

	ctx, expire := context.WithCancelCause(t.Context())
	defer expire(nil)

	var requests atomic.Int32

	mux := http.NewServeMux()

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/status", func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) > attemptsPerPoll {
			expire(context.DeadlineExceeded)
		}

		dropConnection(t, w)
	})

	server := httptest.NewTLSServer(mux)
	defer server.Close()

	client := newTestClient(t, server.URL)

	result := client.WaitForTask(ctx, testUPID)
	require.Error(t, result.Err())
	assert.Contains(t, result.Err().Error(), "timeout while waiting for task")
	assert.Contains(t, result.Err().Error(), "its last status poll failed")
}

// TestWaitForTask_TimeoutOfARunningTaskNamesNoFailedPoll verifies that a task that outlives its wait is reported
// as such when its status was polled last with an answer, whatever an earlier poll ran into.
func TestWaitForTask_TimeoutOfARunningTaskNamesNoFailedPoll(t *testing.T) {
	t.Parallel()

	ctx, expire := context.WithCancelCause(t.Context())
	defer expire(nil)

	var requests atomic.Int32

	mux := http.NewServeMux()

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/status", func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		if n <= attemptsPerPoll {
			dropConnection(t, w)
			return
		}

		// The poll after the first answered one is the last: the deadline arrives with it.
		if n > attemptsPerPoll+1 {
			expire(context.DeadlineExceeded)
		}

		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]any{
			"data": map[string]any{
				"status": "running",
			},
		})
	})

	server := httptest.NewTLSServer(mux)
	defer server.Close()

	client := newTestClient(t, server.URL)

	result := client.WaitForTask(ctx, testUPID)
	require.Error(t, result.Err())
	assert.Contains(t, result.Err().Error(), "timeout while waiting for task")
	assert.NotContains(t, result.Err().Error(), "its last status poll failed")
}

// TestWaitForTask_HTTPErrorEndsTheWait verifies that a status poll a PVE node answers with an error still ends the
// wait at once: only a poll no node answered is repeated.
func TestWaitForTask_HTTPErrorEndsTheWait(t *testing.T) {
	t.Parallel()

	var requests atomic.Int32

	mux := http.NewServeMux()

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/status", func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "no such task", http.StatusInternalServerError)
	})

	server := httptest.NewTLSServer(mux)
	defer server.Close()

	client := newTestClient(t, server.URL)

	result := client.WaitForTask(t.Context(), testUPID)
	require.Error(t, result.Err())
	assert.Contains(t, result.Err().Error(), "error while waiting for task")
	assert.Equal(t, int32(1), requests.Load(), "a poll that PVE answered must not be repeated")
}

// TestWaitForTask_SurvivesStatusPollsNoNodeAnswered verifies that a task is still waited for while its status polls
// are answered by a proxy that could not reach the node, as pveproxy answers 596 when its node's daemon does not.
func TestWaitForTask_SurvivesStatusPollsNoNodeAnswered(t *testing.T) {
	t.Parallel()

	// The answers of a proxy that could not reach the PVE node: pveproxy's own, and those of a proxy in front of PVE.
	noNodeAnswered := []int{
		http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout, 595, 596, 597,
	}

	for _, code := range noNodeAnswered {
		t.Run(http.StatusText(code)+strconv.Itoa(code), func(t *testing.T) {
			t.Parallel()

			const unanswered = 2

			var polls atomic.Int32

			mux := http.NewServeMux()

			mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/status", func(w http.ResponseWriter, r *http.Request) {
				if polls.Add(1) <= unanswered {
					http.Error(w, "no node answered", code)
					return
				}

				w.Header().Set("Content-Type", "application/json")
				writeJSON(w, map[string]any{
					"data": map[string]any{
						"status":     "stopped",
						"exitstatus": "OK",
					},
				})
			})

			server := httptest.NewTLSServer(mux)
			defer server.Close()

			client := newTestClient(t, server.URL)

			result := client.WaitForTask(t.Context(), testUPID)
			require.NoError(t, result.Err(), "a status poll no node answered must not fail the wait")
			assert.Equal(t, int32(unanswered+1), polls.Load())
		})
	}
}

// TestWaitForTask_TimeoutNamesAPollNoNodeAnswered verifies that a wait that times out while a proxy answers its
// status polls for an unreachable node says so.
func TestWaitForTask_TimeoutNamesAPollNoNodeAnswered(t *testing.T) {
	t.Parallel()

	ctx, expire := context.WithCancelCause(t.Context())
	defer expire(nil)

	var requests atomic.Int32

	mux := http.NewServeMux()

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/"+testUPID+"/status", func(w http.ResponseWriter, r *http.Request) {
		// The client sends a poll no node answers three times, so the fourth request is the second poll: the deadline
		// arrives with it.
		if requests.Add(1) > 3 {
			expire(context.DeadlineExceeded)
		}

		http.Error(w, "no node answered", 596)
	})

	server := httptest.NewTLSServer(mux)
	defer server.Close()

	client := newTestClient(t, server.URL)

	result := client.WaitForTask(ctx, testUPID)
	require.Error(t, result.Err())
	assert.Contains(t, result.Err().Error(), "timeout while waiting for task")
	assert.Contains(t, result.Err().Error(), "its last status poll failed")
}

// deadlineAfterProxyAnswer answers the first status poll that the task runs, and ends the second as the client does
// when its deadline comes while it waits to send a poll again that a proxy answered no node did.
type deadlineAfterProxyAnswer struct {
	api.Client

	expire context.CancelCauseFunc
	polls  int
}

func (c *deadlineAfterProxyAnswer) DoRequest(_ context.Context, _, _ string, _, responseBody any) error {
	c.polls++
	if c.polls == 1 {
		return json.Unmarshal([]byte(`{"data":{"status":"running"}}`), responseBody) //nolint:wrapcheck // as DoRequest decodes it
	}

	c.expire(context.DeadlineExceeded)

	return retrylib.Error{context.DeadlineExceeded, &api.HTTPError{Code: 596, Message: "Broken pipe"}}
}

// TestWaitForTask_TimeoutNamesTheProxyAnswerTheDeadlineCut checks that a wait whose deadline cuts a poll short after a
// proxy answered it still names that answer.
func TestWaitForTask_TimeoutNamesTheProxyAnswerTheDeadlineCut(t *testing.T) {
	t.Parallel()

	ctx, expire := context.WithCancelCause(t.Context())
	defer expire(nil)

	client := &Client{Client: &deadlineAfterProxyAnswer{expire: expire}}

	result := client.WaitForTask(ctx, testUPID)
	require.Error(t, result.Err())
	assert.Contains(t, result.Err().Error(), "timeout while waiting for task")
	assert.Contains(t, result.Err().Error(), "its last status poll failed")
	assert.Contains(t, result.Err().Error(), "596")
}
