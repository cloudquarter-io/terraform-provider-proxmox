/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package vms

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
	"github.com/bpg/terraform-provider-proxmox/proxmox/nodes/storage"
)

// fakeDatastore serves datastore nfs's content listing and the removal of its volumes. A removal answers as
// removeAnswer says for that call, and takes the volume away only when it answers OK without leaking it.
type fakeDatastore struct {
	mu      sync.Mutex
	volumes map[string]int // volume ID -> owning VMID
	removes map[string]int
	// removeAnswer returns, for the n-th removal of a volume (from 1), the HTTP status PVE answers with (0: none, the
	// connection is closed), and whether an OK removal leaves the volume behind, as PVE's own removals do when they
	// time out on the storage's lock.
	removeAnswer func(volumeID string, n int) (int, bool)
	// taskExit, when set, makes an OK removal run as a task, which ends with the exit status taskExit returns for the
	// n-th removal of the volume; only "OK" takes the volume away.
	taskExit func(volumeID string, n int) string
	tasks    map[string]string // UPID -> exit status
}

func (f *fakeDatastore) serve(t *testing.T) *httptest.Server {
	t.Helper()

	mux := http.NewServeMux()

	mux.HandleFunc("GET /api2/json/storage/nfs/content", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		// The listing names every VM's volumes, so that the owner check is the client's.
		data := make([]map[string]any, 0, len(f.volumes))
		for volumeID, vmID := range f.volumes {
			data = append(data, map[string]any{"volid": volumeID, "vmid": vmID, "content": "images", "format": "qcow2"})
		}

		sort.Slice(data, func(i, j int) bool { return data[i]["volid"].(string) < data[j]["volid"].(string) })

		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": data}))
	})

	mux.HandleFunc("DELETE /api2/json/storage/nfs/content/{volume}", func(w http.ResponseWriter, r *http.Request) {
		volumeID := r.PathValue("volume")

		f.mu.Lock()
		f.removes[volumeID]++
		n := f.removes[volumeID]
		code, leaks := f.removeAnswer(volumeID, n)

		// Code 0: the removal gets no HTTP answer at all.
		if code == 0 {
			f.mu.Unlock()

			conn, _, err := http.NewResponseController(w).Hijack()
			if assert.NoError(t, err) {
				assert.NoError(t, conn.Close())
			}

			return
		}

		// A null task ID: the removal finished within the request.
		var taskID any

		exitStatus := "OK"
		if code == http.StatusOK && f.taskExit != nil {
			exitStatus = f.taskExit(volumeID, n)
			upid := fmt.Sprintf("UPID:pve:%08X:00000000:6B200000:imgdel:%s:root@pam:", len(f.tasks)+1, volumeID)
			f.tasks[upid] = exitStatus
			taskID = upid
		}

		if code == http.StatusOK && !leaks && exitStatus == "OK" {
			delete(f.volumes, volumeID)
		}
		f.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)

		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": taskID}))
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/{upid}/status", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		exitStatus := f.tasks[r.PathValue("upid")]
		f.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"status": "stopped", "exitstatus": exitStatus},
		}))
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/{upid}/log", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": []any{}}))
	})

	return httptest.NewTLSServer(mux)
}

func (f *fakeDatastore) state() (map[string]int, map[string]int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return maps.Clone(f.volumes), maps.Clone(f.removes)
}

func newFreeImagesClient(t *testing.T, endpoint string) *Client {
	t.Helper()

	conn, err := api.NewConnection(endpoint, true, "", nil)
	require.NoError(t, err)

	creds, err := api.NewCredentials("", "", "", "user@pve!token=test", "", "")
	require.NoError(t, err)

	apiClient, err := api.NewClient(creds, conn)
	require.NoError(t, err)

	return &Client{Client: apiClient, VMID: 100}
}

const (
	cloudInitVolume = "nfs:100/vm-100-cloudinit.qcow2"
	diskVolume      = "nfs:100/vm-100-disk-0.qcow2"
	otherVMVolume   = "nfs:101/vm-101-disk-0.qcow2"
)

// TestFreeImages_RemovesAnImageARemovalLeftBehind verifies that an image is removed again when a removal answered OK
// and left it on the storage: the listing, not the answer, says when it is gone.
func TestFreeImages_RemovesAnImageARemovalLeftBehind(t *testing.T) {
	t.Parallel()

	ds := &fakeDatastore{
		volumes: map[string]int{cloudInitVolume: 100},
		removes: map[string]int{},
		removeAnswer: func(_ string, n int) (int, bool) {
			return http.StatusOK, n == 1
		},
	}

	server := ds.serve(t)
	defer server.Close()

	client := newFreeImagesClient(t, server.URL)

	err := client.FreeImages(t.Context(), []string{"nfs"}, func(*storage.DatastoreFileListResponseData) bool { return true })
	require.NoError(t, err)

	volumes, removes := ds.state()
	assert.Empty(t, volumes)
	assert.Equal(t, 2, removes[cloudInitVolume])
}

// TestFreeImages_RemovesOnlyTheVMsSelectedImages verifies that an image free does not select, and another VM's image,
// are kept.
func TestFreeImages_RemovesOnlyTheVMsSelectedImages(t *testing.T) {
	t.Parallel()

	ds := &fakeDatastore{
		volumes: map[string]int{cloudInitVolume: 100, diskVolume: 100, otherVMVolume: 101},
		removes: map[string]int{},
		removeAnswer: func(string, int) (int, bool) {
			return http.StatusOK, false
		},
	}

	server := ds.serve(t)
	defer server.Close()

	client := newFreeImagesClient(t, server.URL)

	err := client.FreeImages(t.Context(), []string{"nfs"}, func(image *storage.DatastoreFileListResponseData) bool {
		return image.VolumeID != diskVolume
	})
	require.NoError(t, err)

	volumes, removes := ds.state()
	assert.Equal(t, map[string]int{diskVolume: 100, otherVMVolume: 101}, volumes)
	assert.Equal(t, map[string]int{cloudInitVolume: 1}, removes)
}

// TestFreeImages_RefusedPermissionEndsAtOnce verifies that a removal PVE refuses for want of a permission is not tried
// again: no later attempt can succeed.
func TestFreeImages_RefusedPermissionEndsAtOnce(t *testing.T) {
	t.Parallel()

	// A second removal ends the context, so that a wait that does not end at once still ends.
	ctx, expire := context.WithCancelCause(t.Context())
	defer expire(nil)

	ds := &fakeDatastore{
		volumes: map[string]int{cloudInitVolume: 100},
		removes: map[string]int{},
		removeAnswer: func(_ string, n int) (int, bool) {
			if n > 1 {
				expire(context.DeadlineExceeded)
			}

			return http.StatusForbidden, false
		},
	}

	server := ds.serve(t)
	defer server.Close()

	client := newFreeImagesClient(t, server.URL)

	err := client.FreeImages(ctx, []string{"nfs"}, func(*storage.DatastoreFileListResponseData) bool { return true })
	require.Error(t, err)

	refused, ok := errors.AsType[*api.HTTPError](err)
	require.True(t, ok, "%v", err)
	assert.Equal(t, http.StatusForbidden, refused.Code)

	_, removes := ds.state()
	assert.Equal(t, 1, removes[cloudInitVolume])
}

// TestFreeImages_ReportsTheImagesLeftWhenItsContextEnds verifies that a wait for an image that keeps being left
// behind ends with its context, and says that images are still there.
func TestFreeImages_ReportsTheImagesLeftWhenItsContextEnds(t *testing.T) {
	t.Parallel()

	ctx, expire := context.WithCancelCause(t.Context())
	defer expire(nil)

	ds := &fakeDatastore{
		volumes: map[string]int{cloudInitVolume: 100},
		removes: map[string]int{},
	}
	ds.removeAnswer = func(_ string, n int) (int, bool) {
		if n > 1 {
			expire(context.DeadlineExceeded)
		}

		return http.StatusOK, true
	}

	server := ds.serve(t)
	defer server.Close()

	client := newFreeImagesClient(t, server.URL)

	err := client.FreeImages(ctx, []string{"nfs"}, func(*storage.DatastoreFileListResponseData) bool { return true })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "still listed")

	volumes, _ := ds.state()
	assert.Contains(t, volumes, cloudInitVolume)
}

// TestFreeImages_TriesAgainOnlyARemovalThatCanGo verifies that a removal is tried again when PVE timed out on the
// storage's lock, no node answered, or the image is already gone, and that any other failed removal ends it at once,
// as no later attempt would differ.
func TestFreeImages_TriesAgainOnlyARemovalThatCanGo(t *testing.T) {
	t.Parallel()

	const lockTimeout = "cfs-lock 'storage-nfs' error: got lock request timeout"

	tests := []struct {
		name string
		// answer is what the n-th removal answers: its HTTP status and, for an OK one, its task's exit status.
		answer      func(n int) (int, string)
		wantRemoves int
		wantRemoved bool
	}{
		{
			// The removal dispatches itself again up to 3 times on a lock timeout.
			name: "a removal that timed out on the lock",
			answer: func(n int) (int, string) {
				if n <= 3 {
					return http.StatusOK, lockTimeout
				}

				return http.StatusOK, "OK"
			},
			wantRemoves: 4,
			wantRemoved: true,
		},
		{
			// The removal dispatches itself again up to 3 times on an answer from a server error.
			name: "a removal no node answered",
			answer: func(n int) (int, string) {
				if n <= 3 {
					return 596, ""
				}

				return http.StatusOK, "OK"
			},
			wantRemoves: 4,
			wantRemoved: true,
		},
		{
			name: "a removal that got no HTTP answer",
			answer: func(n int) (int, string) {
				if n == 1 {
					return 0, ""
				}

				return http.StatusOK, "OK"
			},
			wantRemoves: 2,
			wantRemoved: true,
		},
		{
			name: "a removal of an image already gone",
			answer: func(n int) (int, string) {
				if n == 1 {
					return http.StatusNotFound, ""
				}

				return http.StatusOK, "OK"
			},
			wantRemoves: 2,
			wantRemoved: true,
		},
		{
			name: "a removal that failed otherwise",
			answer: func(int) (int, string) {
				return http.StatusOK, "rbd error: rbd: error: image still has watchers"
			},
			wantRemoves: 1,
		},
		{
			// A server error is an answer; the removal dispatches itself again up to 3 times on it.
			name: "a removal answered with a server error that is no proxy's",
			answer: func(int) (int, string) {
				return http.StatusNotImplemented, ""
			},
			wantRemoves: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// A removal past the ones wanted ends the context, so that a wait that does not end at once still ends.
			ctx, expire := context.WithCancelCause(t.Context())
			defer expire(nil)

			ds := &fakeDatastore{
				volumes: map[string]int{cloudInitVolume: 100},
				removes: map[string]int{},
				tasks:   map[string]string{},
			}
			ds.removeAnswer = func(_ string, n int) (int, bool) {
				if n > tt.wantRemoves {
					expire(context.DeadlineExceeded)
				}

				code, _ := tt.answer(n)

				return code, false
			}
			ds.taskExit = func(_ string, n int) string {
				_, exitStatus := tt.answer(n)

				return exitStatus
			}

			server := ds.serve(t)
			defer server.Close()

			client := newFreeImagesClient(t, server.URL)

			err := client.FreeImages(ctx, []string{"nfs"}, func(*storage.DatastoreFileListResponseData) bool { return true })

			volumes, removes := ds.state()
			assert.Equal(t, tt.wantRemoves, removes[cloudInitVolume])

			if tt.wantRemoved {
				require.NoError(t, err)
				assert.Empty(t, volumes)
			} else {
				require.Error(t, err)
				require.NotErrorIs(t, err, context.DeadlineExceeded)
				assert.Contains(t, volumes, cloudInitVolume)
			}
		})
	}
}
