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
	"slices"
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

// sent is what the fake PVE does with one write: whether the write runs, how its task ends, and what the client
// is answered (0 is OK with the task's ID).
type sent struct {
	runs   bool
	exit   string
	answer int
	// another config update of the VM starts alongside
	alongside bool
}

// fakeVMWrites is a PVE node that runs a VM's config updates and starts in tasks, as PVE does, and lists the
// config update tasks.
type fakeVMWrites struct {
	t *testing.T

	mu        sync.Mutex
	tasks     map[string]string // UPID to exit status
	listed    []string          // config update tasks the node lists
	running   bool
	writes    map[string][]sent // by route
	requests  map[string]int    // by route
	listFails bool
}

func (f *fakeVMWrites) newTask(kind, exit string) string {
	upid := fmt.Sprintf("UPID:pve:%08X:00005678:AABBCCDD:%s:100:root@pam:", len(f.tasks)+1, kind)
	f.tasks[upid] = exit

	if kind == "qmconfig" {
		f.listed = append(f.listed, upid)
	}

	return upid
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
				// PVE finds the VM running only inside the start's task.
				if f.running {
					exit = "VM 100 already running"
				}

				f.running = f.running || exit == "OK"
			}

			upid = f.newTask(kind, exit)
		}

		if s.alongside {
			f.newTask("qmconfig", "OK")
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

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		assert.Equal(t, "100", r.URL.Query().Get("vmid"))
		assert.Equal(t, "qmconfig", r.URL.Query().Get("typefilter"))

		if f.listFails {
			w.WriteHeader(http.StatusForbidden)

			return
		}

		var data []map[string]any
		for _, upid := range slices.Backward(f.listed) {
			data = append(data, map[string]any{"upid": upid})
		}

		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": data}))
	})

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

// TestVMWriteWhoseAnswerWasLost checks what a config update, a start and a disk resize do when no node answered
// them: each may have run, and none may run twice where that differs from running once.
func TestVMWriteWhoseAnswerWasLost(t *testing.T) {
	t.Parallel()

	const (
		config = "POST /api2/json/nodes/pve/qemu/100/config"
		start  = "POST /api2/json/nodes/pve/qemu/100/status/start"
		resize = "PUT /api2/json/nodes/pve/qemu/100/resize"
	)

	update := func(ctx context.Context, c *Client) error { return c.UpdateVM(ctx, &UpdateRequestBody{}) }
	startVM := func(ctx context.Context, c *Client) error { return c.StartVM(ctx, 60).Err() }

	tests := []struct {
		name         string
		route        string
		writes       []sent
		running      bool // the VM runs before the first write
		listFails    bool
		call         func(ctx context.Context, c *Client) error
		wantErr      string
		wantRequests int
	}{
		{
			// sending it again could allocate a disk twice: its task is waited for instead
			name:         "update that ran",
			route:        config,
			writes:       []sent{{runs: true, exit: "OK", answer: 596}},
			call:         update,
			wantRequests: 1,
		},
		{
			name:         "update that ran and failed",
			route:        config,
			writes:       []sent{{runs: true, exit: "unable to create image: got lock timeout", answer: 596}},
			call:         update,
			wantErr:      "unable to create image",
			wantRequests: 1,
		},
		{
			name:         "update that did not run",
			route:        config,
			writes:       []sent{{answer: 596}, {runs: true, exit: "OK"}},
			call:         update,
			wantRequests: 2,
		},
		{
			name:         "update with no task list",
			route:        config,
			writes:       []sent{{answer: 596}, {runs: true, exit: "OK"}},
			listFails:    true,
			call:         update,
			wantErr:      "596",
			wantRequests: 1,
		},
		{
			name:         "update alongside another",
			route:        config,
			writes:       []sent{{runs: true, exit: "OK", answer: 596, alongside: true}},
			call:         update,
			wantErr:      "which one it was is unknown",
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
				t:         t,
				tasks:     map[string]string{},
				running:   tt.running,
				writes:    map[string][]sent{tt.route: tt.writes},
				requests:  map[string]int{},
				listFails: tt.listFails,
			}
			// an update of the VM that finished before
			f.newTask("qmconfig", "OK")

			c := f.client(t)

			err := tt.call(t.Context(), c)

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
