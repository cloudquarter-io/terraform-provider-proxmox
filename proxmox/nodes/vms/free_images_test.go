/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package vms

import (
	"context"
	"encoding/json"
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

// fakeDatastore serves a datastore's content listing and the removal of its volumes. A removal answers as
// removeAnswer says for that call, and takes the volume away only when it answers OK without leaking it.
type fakeDatastore struct {
	mu      sync.Mutex
	volumes map[string]int // volume ID -> owning VMID
	removes map[string]int
	// removeAnswer returns, for the n-th removal of a volume (from 1), the HTTP status PVE answers with, and whether
	// an OK removal leaves the volume behind, as PVE's own removals do when they time out on the storage's lock.
	removeAnswer func(volumeID string, n int) (int, bool)
}

func (f *fakeDatastore) serve(t *testing.T, datastoreID string) *httptest.Server {
	t.Helper()

	mux := http.NewServeMux()

	mux.HandleFunc("GET /api2/json/storage/"+datastoreID+"/content", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		// The listing names every VM's volumes, so that the owner check is the client's.
		data := []map[string]any{}
		for volumeID, vmID := range f.volumes {
			data = append(data, map[string]any{"volid": volumeID, "vmid": vmID, "content": "images", "format": "qcow2"})
		}

		sort.Slice(data, func(i, j int) bool { return data[i]["volid"].(string) < data[j]["volid"].(string) })

		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": data}))
	})

	mux.HandleFunc("DELETE /api2/json/storage/"+datastoreID+"/content/{volume}", func(w http.ResponseWriter, r *http.Request) {
		volumeID := r.PathValue("volume")

		f.mu.Lock()
		f.removes[volumeID]++
		code, leaks := f.removeAnswer(volumeID, f.removes[volumeID])

		if code == http.StatusOK && !leaks {
			delete(f.volumes, volumeID)
		}
		f.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)

		// A null task ID: the removal finished within the request.
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": nil}))
	})

	return httptest.NewTLSServer(mux)
}

func (f *fakeDatastore) state() (map[string]int, map[string]int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	volumes := map[string]int{}
	for k, v := range f.volumes {
		volumes[k] = v
	}

	removes := map[string]int{}
	for k, v := range f.removes {
		removes[k] = v
	}

	return volumes, removes
}

func newFreeImagesClient(t *testing.T, endpoint string, vmID int) *Client {
	t.Helper()

	conn, err := api.NewConnection(endpoint, true, "", nil)
	require.NoError(t, err)

	creds, err := api.NewCredentials("", "", "", "user@pve!token=test", "", "")
	require.NoError(t, err)

	apiClient, err := api.NewClient(creds, conn)
	require.NoError(t, err)

	return &Client{Client: apiClient, VMID: vmID}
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

	server := ds.serve(t, "nfs")
	defer server.Close()

	client := newFreeImagesClient(t, server.URL, 100)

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

	server := ds.serve(t, "nfs")
	defer server.Close()

	client := newFreeImagesClient(t, server.URL, 100)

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

	server := ds.serve(t, "nfs")
	defer server.Close()

	client := newFreeImagesClient(t, server.URL, 100)

	err := client.FreeImages(ctx, []string{"nfs"}, func(*storage.DatastoreFileListResponseData) bool { return true })
	require.Error(t, err)
	assert.True(t, IsPermissionRefused(err))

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

	server := ds.serve(t, "nfs")
	defer server.Close()

	client := newFreeImagesClient(t, server.URL, 100)

	err := client.FreeImages(ctx, []string{"nfs"}, func(*storage.DatastoreFileListResponseData) bool { return true })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "still listed")

	volumes, _ := ds.state()
	assert.Contains(t, volumes, cloudInitVolume)
}
