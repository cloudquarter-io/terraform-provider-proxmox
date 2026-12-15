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

// sent is what the fake PVE does with one write.
type sent struct {
	runs    bool   // the write forks a task
	changes bool   // the task changes the VM's config
	late    bool   // the change lands only once the next copy has passed PVE's check before the fork
	exit    string // how the task ends
	answer  int    // what the client is answered, 0 for OK with the task's ID
	message string // the answer's message
	// another config update of the VM starts and changes its config alongside
	alongside bool
}

// fakeVMWrites is a PVE node that runs a VM's config updates and starts in tasks, lists the config update tasks,
// and refuses an update whose digest is not the config's, before it forks and again in the task, as PVE does.
type fakeVMWrites struct {
	t *testing.T

	mu          sync.Mutex
	digest      int
	lateChange  bool
	tasks       map[string]string // UPID to exit status
	listed      []string          // config update tasks the node lists
	running     bool
	writes      map[string][]sent // by route
	requests    map[string]int    // by route
	digests     []string          // the digest each config update carried
	applied     int               // config changes made by the update's copies
	configFails bool
	listFails   bool
}

func (f *fakeVMWrites) newTask(kind, exit string) string {
	upid := fmt.Sprintf("UPID:pve:%08X:00005678:AABBCCDD:%s:100:root@pam:", len(f.tasks)+1, kind)
	f.tasks[upid] = exit

	if kind == "qmconfig" {
		f.listed = append(f.listed, upid)
	}

	return upid
}

func (f *fakeVMWrites) configDigest() string {
	return fmt.Sprintf("digest-%d", f.digest)
}

func (f *fakeVMWrites) answer(w http.ResponseWriter, code int, message string, data any) {
	w.Header().Set("Content-Type", "application/json")

	if code != 0 {
		w.WriteHeader(code)
		assert.NoError(f.t, json.NewEncoder(w).Encode(map[string]any{"data": nil, "message": message}))

		return
	}

	assert.NoError(f.t, json.NewEncoder(w).Encode(map[string]any{"data": data}))
}

func (f *fakeVMWrites) write(route, kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		assert.NoError(f.t, r.ParseForm())

		f.requests[route]++
		script := f.writes[route]
		s := script[min(f.requests[route], len(script))-1]

		digest := r.PostForm.Get("digest")
		if kind == "qmconfig" {
			f.digests = append(f.digests, digest)

			if digest != "" && digest != f.configDigest() {
				f.answer(w, http.StatusInternalServerError, "checksum mismatch (file change by other user?)\n", nil)

				return
			}

			if f.lateChange {
				f.lateChange = false
				f.digest++
			}
		}

		var upid string

		if s.runs {
			exit := s.exit

			switch {
			case kind == "qmconfig" && digest != "" && digest != f.configDigest():
				exit = "checksum mismatch (file change by other user?)"
			case kind == "qmconfig" && s.changes && s.late:
				f.lateChange = true
				f.applied++
			case kind == "qmconfig" && s.changes:
				f.digest++
				f.applied++
			case kind == "qmstart":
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
			f.digest++
		}

		f.answer(w, s.answer, s.message, upid)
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

	mux.HandleFunc("GET /api2/json/nodes/pve/qemu/100/config", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		if f.configFails {
			f.answer(w, 596, "", nil)

			return
		}

		f.answer(w, 0, "", map[string]any{"digest": f.configDigest()})
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		assert.Equal(t, "100", r.URL.Query().Get("vmid"))
		assert.Equal(t, "qmconfig", r.URL.Query().Get("typefilter"))

		if f.listFails {
			f.answer(w, 596, "", nil)

			return
		}

		var data []map[string]any
		for _, upid := range slices.Backward(f.listed) {
			data = append(data, map[string]any{"upid": upid})
		}

		f.answer(w, 0, "", data)
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/{upid}/{what}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		if r.PathValue("what") == "log" {
			f.answer(w, 0, "", []any{})

			return
		}

		exit, ok := f.tasks[r.PathValue("upid")]
		assert.True(t, ok, "no task %s", r.PathValue("upid"))

		f.answer(w, 0, "", map[string]any{"status": "stopped", "exitstatus": exit})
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

// TestVMWriteWhoseAnswerWasLost checks what a config update, a start and a disk resize do when they may have run:
// none runs twice where that differs from running once.
func TestVMWriteWhoseAnswerWasLost(t *testing.T) {
	t.Parallel()

	const (
		config = "POST /api2/json/nodes/pve/qemu/100/config"
		start  = "POST /api2/json/nodes/pve/qemu/100/status/start"
		resize = "PUT /api2/json/nodes/pve/qemu/100/resize"
	)

	update := func(ctx context.Context, c *Client) error { return c.UpdateVM(ctx, &UpdateRequestBody{}) }
	startVM := func(ctx context.Context, c *Client) error { return c.StartVM(ctx, 60).Err() }

	ran := sent{runs: true, changes: true, exit: "OK"}
	lost := func(s sent) sent { s.answer = 596; return s }

	tests := []struct {
		name         string
		route        string
		writes       []sent
		running      bool // the VM runs before the first write
		configFails  bool
		listFails    bool
		call         func(ctx context.Context, c *Client) error
		wantErr      string
		wantRequests int
	}{
		{
			// PVE refuses the copy sent again, and the update's own task is waited for
			name:         "update that ran",
			route:        config,
			writes:       []sent{lost(ran), ran},
			call:         update,
			wantRequests: 2,
		},
		{
			// the copy sent again passes PVE's check before the fork, and is refused in its task
			name:         "update that changed the config after the next copy forked",
			route:        config,
			writes:       []sent{lost(sent{runs: true, changes: true, late: true, exit: "OK"}), ran},
			call:         update,
			wantRequests: 2,
		},
		{
			name:         "update that ran and failed after it changed the config",
			route:        config,
			writes:       []sent{lost(sent{runs: true, changes: true, exit: "hotplug problem"}), ran},
			call:         update,
			wantErr:      "hotplug problem",
			wantRequests: 2,
		},
		{
			// a task that met a lock changed nothing, so the copy sent again runs
			name:         "update that ran into a lock",
			route:        config,
			writes:       []sent{lost(sent{runs: true, exit: "can't lock file '/var/lock/qemu-server/lock-100.conf' - got timeout"}), ran},
			call:         update,
			wantRequests: 2,
		},
		{
			name:         "update that did not run",
			route:        config,
			writes:       []sent{lost(sent{}), ran},
			call:         update,
			wantRequests: 2,
		},
		{
			name:  "update whose answer timed out",
			route: config,
			writes: []sent{
				{
					runs: true, changes: true, exit: "OK", answer: http.StatusInternalServerError,
					message: "can't lock file '/var/log/pve/tasks/.active.lock' - got timeout",
				},
				ran,
			},
			call:         update,
			wantRequests: 2,
		},
		{
			name:         "update with no config digest",
			route:        config,
			writes:       []sent{lost(ran), ran},
			configFails:  true,
			call:         update,
			wantErr:      "596",
			wantRequests: 1,
		},
		{
			name:         "update with no task list",
			route:        config,
			writes:       []sent{lost(ran), ran},
			listFails:    true,
			call:         update,
			wantErr:      "could not be listed",
			wantRequests: 2,
		},
		{
			name:         "update alongside another",
			route:        config,
			writes:       []sent{lost(sent{runs: true, changes: true, exit: "OK", alongside: true}), ran},
			call:         update,
			wantErr:      "2 config updates",
			wantRequests: 2,
		},
		{
			// PVE answers the start sent again with a task that finds the VM running
			name:         "start that ran",
			route:        start,
			writes:       []sent{lost(sent{runs: true, exit: "OK"}), {runs: true, exit: "OK"}},
			call:         startVM,
			wantRequests: 2,
		},
		{
			name:         "start that did not run",
			route:        start,
			writes:       []sent{lost(sent{}), {runs: true, exit: "OK"}},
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
			writes: []sent{lost(sent{runs: true, exit: "OK"}), {runs: true, exit: "OK"}},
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
				t:           t,
				tasks:       map[string]string{},
				running:     tt.running,
				writes:      map[string][]sent{tt.route: tt.writes},
				requests:    map[string]int{},
				configFails: tt.configFails,
				listFails:   tt.listFails,
			}
			// an update of the VM that finished before
			f.newTask("qmconfig", "OK")

			err := tt.call(t.Context(), f.client(t))

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantRequests, f.requests[tt.route])
			assert.LessOrEqual(t, f.applied, 1, "the update ran more than once")

			// the first copy of an update carries no digest, and every later one the digest read before the first
			for i, digest := range f.digests {
				if i == 0 || tt.configFails {
					assert.Empty(t, digest)
				} else {
					assert.Equal(t, "digest-0", digest)
				}
			}
		})
	}
}
