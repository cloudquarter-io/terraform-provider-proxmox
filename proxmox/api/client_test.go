/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// RoundTripFunc .
type RoundTripFunc func(req *http.Request) *http.Response

// RoundTrip .
func (f RoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req), nil
}

// NewTestClient returns *http.Client with Transport replaced to avoid making real calls.
func newTestClient(fn RoundTripFunc) *http.Client {
	return &http.Client{
		Transport: fn,
	}
}

type dummyAuthenticator struct{}

func (dummyAuthenticator) IsRoot(_ context.Context) bool {
	return false
}

func (dummyAuthenticator) IsRootTicket(context.Context) bool {
	return false
}

func (dummyAuthenticator) AuthenticateRequest(_ context.Context, _ *http.Request) error {
	return nil
}

func TestClientDoRequest(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		status  string
		body    string
		wantErr error
	}{
		{name: "no error", status: "200 OK", wantErr: nil},
		{name: "not exists - 404 status", status: "404 missing", wantErr: ErrResourceDoesNotExist},
		{name: "not exists - 500 status", status: "500 This thing does not exist", wantErr: ErrResourceDoesNotExist},
		{name: "500 status", status: "500 Internal Server Error", wantErr: &HTTPError{
			Code:    500,
			Message: "Internal Server Error",
		}},
		{
			name:   "500 status with body",
			status: "500 create sdn zone object failed: 400 Parameter verification failed.",
			body:   `{"message":"create sdn zone object failed: 400 Parameter verification failed.\nipam: ipam-simple not existing\n","data":null}`,
			wantErr: &HTTPError{
				Code:    500,
				Message: "create sdn zone object failed: 400 Parameter verification failed. (ipam: ipam-simple not existing)",
			},
		},
		{
			name:    "not exists - 500 status with rbd ENOENT",
			status:  "500 rbd error: rbd: error opening image vm-97854-disk-0: (2) No such file or directory",
			wantErr: ErrResourceDoesNotExist,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := client{
				conn: &Connection{
					endpoint: "http://localhost",
					httpClient: newTestClient(func(_ *http.Request) *http.Response {
						sc, err := strconv.Atoi(strings.Fields(tt.status)[0])
						require.NoError(t, err)

						return &http.Response{
							Status:     tt.status,
							StatusCode: sc,
							Body:       io.NopCloser(strings.NewReader(tt.body)),
						}
					}),
				},
				auth: dummyAuthenticator{},
			}

			err := c.DoRequest(t.Context(), "POST", "any", nil, nil)
			fail := false

			switch {
			case err == nil && tt.wantErr == nil:
				return
			case err != nil && tt.wantErr == nil:
				fallthrough
			case err == nil && tt.wantErr != nil:
				fail = true
			default:
				var he, we *HTTPError
				if errors.As(err, &he) && errors.As(tt.wantErr, &we) {
					fail = !reflect.DeepEqual(he, we)
				} else {
					fail = !errors.Is(err, tt.wantErr)
				}
			}

			if fail {
				t.Errorf("DoRequest() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestNewConnectionExpiresIdleConnectionsBeforePveproxy(t *testing.T) {
	t.Parallel()

	conn, err := NewConnection("https://pve.example.com", true, "", nil)
	require.NoError(t, err)

	transport, ok := conn.httpClient.Transport.(*http.Transport)
	require.True(t, ok)
	require.Positive(t, transport.IdleConnTimeout)
	require.Less(t, transport.IdleConnTimeout, 5*time.Second)
}

type answerFunc func(req *http.Request) (*http.Response, error)

func (f answerFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// TestClientDoRequest_SendsAgainOnlyAReadThatGotNoAnswer checks that the client sends a read again when no node
// answered it, and that it leaves any other request, which may have run, to its operation.
func TestClientDoRequest_SendsAgainOnlyAReadThatGotNoAnswer(t *testing.T) {
	t.Parallel()

	brokenPipe := errors.New("write: broken pipe")

	tests := []struct {
		name         string
		method       string
		answers      []int // 0 is a request that got no HTTP response
		wantErr      bool
		wantCode     int // the HTTP error's code, when wantErr
		wantRequests int32
	}{
		{name: "read the proxy got no answer for", method: http.MethodGet, answers: []int{596, 200}, wantRequests: 2},
		{name: "read with no response", method: http.MethodGet, answers: []int{0, 200}, wantRequests: 2},
		{name: "head behind a proxy", method: http.MethodHead, answers: []int{502, 200}, wantRequests: 2},
		{
			name: "read no node ever answers", method: http.MethodGet, answers: []int{596},
			wantErr: true, wantCode: 596, wantRequests: 3,
		},
		{
			name: "read the node refused", method: http.MethodGet, answers: []int{500},
			wantErr: true, wantCode: 500, wantRequests: 1,
		},
		{
			name: "write the proxy got no answer for", method: http.MethodPost, answers: []int{596, 200},
			wantErr: true, wantCode: 596, wantRequests: 1,
		},
		{name: "write with no response", method: http.MethodPut, answers: []int{0, 200}, wantErr: true, wantRequests: 1},
		{
			name: "delete the proxy got no answer for", method: http.MethodDelete, answers: []int{596, 200},
			wantErr: true, wantCode: 596, wantRequests: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var requests atomic.Int32

			c := client{
				conn: &Connection{
					endpoint: "http://localhost",
					httpClient: &http.Client{Transport: answerFunc(func(_ *http.Request) (*http.Response, error) {
						code := tt.answers[min(int(requests.Add(1)), len(tt.answers))-1]
						if code == 0 {
							return nil, brokenPipe
						}

						return &http.Response{
							Status:     strconv.Itoa(code) + " " + http.StatusText(code),
							StatusCode: code,
							Body:       io.NopCloser(strings.NewReader("")),
						}, nil
					})},
				},
				auth: dummyAuthenticator{},
			}

			err := c.DoRequest(t.Context(), tt.method, "any", nil, nil)

			assert.Equal(t, tt.wantRequests, requests.Load())

			if !tt.wantErr {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)

			if tt.wantCode != 0 {
				httpErr, ok := errors.AsType[*HTTPError](err)
				require.True(t, ok, "want an HTTP error, got %v", err)
				assert.Equal(t, tt.wantCode, httpErr.Code)
			} else {
				assert.ErrorIs(t, err, brokenPipe)
			}
		})
	}
}

// TestClientDoRequest_KeepsTheProxyAnswerTheDeadlineCut checks that a read whose deadline comes while the client
// waits to send it again still returns what the proxy answered.
func TestClientDoRequest_KeepsTheProxyAnswerTheDeadlineCut(t *testing.T) {
	t.Parallel()

	ctx, expire := context.WithCancelCause(t.Context())
	defer expire(nil)

	c := client{
		conn: &Connection{
			endpoint: "http://localhost",
			httpClient: newTestClient(func(_ *http.Request) *http.Response {
				expire(context.DeadlineExceeded)

				return &http.Response{
					Status:     "596 Broken pipe",
					StatusCode: 596,
					Body:       io.NopCloser(strings.NewReader("")),
				}
			}),
		},
		auth: dummyAuthenticator{},
	}

	err := c.DoRequest(ctx, http.MethodGet, "any", nil, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	httpErr, ok := errors.AsType[*HTTPError](err)
	require.True(t, ok, "want the proxy's answer, got %v", err)
	assert.Equal(t, 596, httpErr.Code)
}
