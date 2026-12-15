/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package vms

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
	"github.com/bpg/terraform-provider-proxmox/proxmox/types"
)

// TestCreateVMRetry checks which failed creates are dispatched again, with the response bodies PVE sends.
func TestCreateVMRetry(t *testing.T) {
	t.Parallel()

	type response struct {
		code    int
		message string
	}

	alreadyExists := response{http.StatusInternalServerError, "unable to create VM 100 - VM 100 already exists on node 'pve'\n"}

	tests := []struct {
		name      string
		responses []response
		wantErr   string
		wantPosts int32
	}{
		{
			// PVE has written the VM's config with "lock: create" and killed the worker before it ran
			name:      "no worker upid is not retried",
			responses: []response{{http.StatusInternalServerError, "got no worker upid - start worker failed\n"}, alreadyExists},
			wantErr:   "got no worker upid",
			wantPosts: 1,
		},
		{
			// PVE refuses a create onto an ID that another guest holds, and that guest is not ours
			name:      "taken ID is not retried",
			responses: []response{alreadyExists},
			wantErr:   "already exists",
			wantPosts: 1,
		},
		{
			// the first create may have gone through, so "already exists" on the retry counts as done
			name:      "proxy timeout is retried",
			responses: []response{{596, ""}, alreadyExists},
			wantPosts: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var posts atomic.Int32

			mux := http.NewServeMux()
			mux.HandleFunc("POST /api2/json/qemu", func(w http.ResponseWriter, _ *http.Request) {
				res := tt.responses[min(int(posts.Add(1)), len(tt.responses))-1]

				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(res.code)

				if res.message != "" {
					assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": nil, "message": res.message}))
				}
			})

			server := httptest.NewTLSServer(mux)
			defer server.Close()

			conn, err := api.NewConnection(server.URL, true, "", nil)
			require.NoError(t, err)

			creds, err := api.NewCredentials("", "", "", "user@pve!token=test", "", "")
			require.NoError(t, err)

			apiClient, err := api.NewClient(creds, conn)
			require.NoError(t, err)

			client := &Client{Client: apiClient}

			err = client.CreateVM(t.Context(), &CreateRequestBody{VMID: 100}).Err()

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantPosts, posts.Load())
		})
	}
}

// onNode puts the VM client's paths under a node, as the nodes client does.
type onNode struct {
	api.Client
}

func (n onNode) ExpandPath(path string) string {
	return "nodes/pve/" + path
}

// sent is what the fake PVE does with one write.
type sent struct {
	runs   bool   // the write forks a task
	exit   string // how the task ends
	answer int    // what the client is answered, 0 for OK with the task's ID
}

// fakeVMWrites is a PVE node that runs a VM's config updates, starts and resizes in tasks. As in PVE, a start's
// task finds the VM running.
type fakeVMWrites struct {
	t *testing.T

	mu       sync.Mutex
	tasks    map[string]string // UPID to exit status
	running  bool
	writes   map[string][]sent // by route
	requests map[string]int    // by route
}

func (f *fakeVMWrites) write(route, kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		f.requests[route]++
		script := f.writes[route]
		s := script[min(f.requests[route], len(script))-1]

		var upid string

		if s.runs {
			exit := s.exit

			if kind == "qmstart" {
				if f.running {
					exit = "VM 100 already running"
				}

				f.running = f.running || exit == "OK"
			}

			upid = fmt.Sprintf("UPID:pve:%08X:00005678:AABBCCDD:%s:100:root@pam:", len(f.tasks)+1, kind)
			f.tasks[upid] = exit
		}

		w.Header().Set("Content-Type", "application/json")

		if s.answer != 0 {
			w.WriteHeader(s.answer)
			assert.NoError(f.t, json.NewEncoder(w).Encode(map[string]any{"data": nil}))

			return
		}

		assert.NoError(f.t, json.NewEncoder(w).Encode(map[string]any{"data": upid}))
	}
}

func (f *fakeVMWrites) client(t *testing.T) *Client {
	t.Helper()

	mux := http.NewServeMux()

	for route, kind := range map[string]string{
		"POST /api2/json/nodes/pve/qemu/100/config":       "qmconfig",
		"POST /api2/json/nodes/pve/qemu/100/status/start": "qmstart",
		"PUT /api2/json/nodes/pve/qemu/100/resize":        "resize",
	} {
		mux.HandleFunc(route, f.write(route, kind))
	}

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/{upid}/{what}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")

		if r.PathValue("what") == "log" {
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": []any{}}))

			return
		}

		exit, ok := f.tasks[r.PathValue("upid")]
		assert.True(t, ok, "no task %s", r.PathValue("upid"))

		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"status": "stopped", "exitstatus": exit},
		}))
	})

	server := httptest.NewTLSServer(mux)
	t.Cleanup(server.Close)

	conn, err := api.NewConnection(server.URL, true, "", nil)
	require.NoError(t, err)

	creds, err := api.NewCredentials("", "", "", "user@pve!token=test", "", "")
	require.NoError(t, err)

	apiClient, err := api.NewClient(creds, conn)
	require.NoError(t, err)

	return &Client{Client: onNode{apiClient}, VMID: 100}
}

// TestVMWriteWhoseAnswerWasLost checks which writes the client sends again when no node answered them: a start and a
// disk resize, which do no harm when they run twice, and not a config update, which can allocate a disk twice.
func TestVMWriteWhoseAnswerWasLost(t *testing.T) {
	t.Parallel()

	const (
		config = "POST /api2/json/nodes/pve/qemu/100/config"
		start  = "POST /api2/json/nodes/pve/qemu/100/status/start"
		resize = "PUT /api2/json/nodes/pve/qemu/100/resize"
	)

	startVM := func(ctx context.Context, c *Client) error { return c.StartVM(ctx, 60).Err() }

	tests := []struct {
		name         string
		route        string
		writes       []sent
		running      bool // the VM runs before the first write
		call         func(ctx context.Context, c *Client) error
		wantErr      string
		wantRequests int
	}{
		{
			name:   "config update",
			route:  config,
			writes: []sent{{runs: true, exit: "OK", answer: 596}, {runs: true, exit: "OK"}},
			call: func(ctx context.Context, c *Client) error {
				return c.UpdateVM(ctx, &UpdateRequestBody{})
			},
			wantErr:      "596",
			wantRequests: 1,
		},
		{
			// PVE answers the start sent again with a task that finds the VM running
			name:         "start that ran",
			route:        start,
			writes:       []sent{{runs: true, exit: "OK", answer: 596}, {runs: true, exit: "OK"}},
			call:         startVM,
			wantRequests: 2,
		},
		{
			name:         "start that did not run",
			route:        start,
			writes:       []sent{{answer: 596}, {runs: true, exit: "OK"}},
			call:         startVM,
			wantRequests: 2,
		},
		{
			// only the VM's own "already running" counts as started
			name:  "start that did not run, whose retry fails another way",
			route: start,
			writes: []sent{
				{answer: 596},
				{runs: true, exit: "QEMU storage daemon vm-100-efi-enroll already running with PID 1 (left over process?)"},
			},
			call:         startVM,
			wantErr:      "QEMU storage daemon",
			wantRequests: 2,
		},
		{
			// with no lost answer, a VM found running is not this start's doing
			name:         "start of a running VM",
			route:        start,
			writes:       []sent{{runs: true, exit: "OK"}},
			running:      true,
			call:         startVM,
			wantErr:      "already running",
			wantRequests: 1,
		},
		{
			// the size is absolute, so a resize that ran can be sent again
			name:   "resize",
			route:  resize,
			writes: []sent{{runs: true, exit: "OK", answer: 596}, {runs: true, exit: "OK"}},
			call: func(ctx context.Context, c *Client) error {
				return c.ResizeVMDisk(ctx, &ResizeDiskRequestBody{Disk: "scsi0", Size: *types.DiskSizeFromGigabytes(20)}).Err()
			},
			wantRequests: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := &fakeVMWrites{
				t:        t,
				tasks:    map[string]string{},
				running:  tt.running,
				writes:   map[string][]sent{tt.route: tt.writes},
				requests: map[string]int{},
			}

			err := tt.call(t.Context(), f.client(t))

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantRequests, f.requests[tt.route])
		})
	}
}
