/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package resource

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bpg/terraform-provider-proxmox/proxmox"
	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
)

const (
	freeTestDisk      = "nfs:100/vm-100-disk-0.qcow2"
	freeTestEFIDisk   = "nfs:100/vm-100-disk-1.qcow2"
	freeTestCloudInit = "nfs:100/vm-100-cloudinit.qcow2"
	freeTestLeftover  = "nfs:100/vm-100-disk-2.qcow2"
	freeTestOtherVM   = "nfs:101/vm-101-disk-0.qcow2"
)

// fakePVE serves VM 100's config on node pve, its HA state and datastore nfs, where removals always succeed.
type fakePVE struct {
	mu        sync.Mutex
	config    map[string]any
	haManaged bool
	volumes   map[string]int // volume ID -> owning VMID
}

func (f *fakePVE) serve(t *testing.T) proxmox.Client {
	t.Helper()

	writeData := func(w http.ResponseWriter, data any) {
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": data}))
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /api2/json/nodes/pve/qemu/100/config", func(w http.ResponseWriter, _ *http.Request) {
		writeData(w, f.config)
	})

	mux.HandleFunc("GET /api2/json/cluster/ha/resources/{id}", func(w http.ResponseWriter, _ *http.Request) {
		if !f.haManaged {
			http.Error(w, "no such resource", http.StatusNotFound)
			return
		}

		writeData(w, map[string]any{"sid": "vm:100", "type": "vm", "state": "started"})
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/storage/nfs/content", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		data := []map[string]any{}
		for _, volumeID := range slices.Sorted(maps.Keys(f.volumes)) {
			data = append(data, map[string]any{"volid": volumeID, "vmid": f.volumes[volumeID], "content": "images"})
		}

		writeData(w, data)
	})

	mux.HandleFunc("DELETE /api2/json/nodes/pve/storage/nfs/content/{volume}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		delete(f.volumes, r.PathValue("volume"))
		f.mu.Unlock()

		writeData(w, nil)
	})

	server := httptest.NewTLSServer(mux)
	t.Cleanup(server.Close)

	conn, err := api.NewConnection(server.URL, true, "", nil)
	require.NoError(t, err)

	creds, err := api.NewCredentials("", "", "", "user@pve!token=test", "", "")
	require.NoError(t, err)

	apiClient, err := api.NewClient(creds, conn)
	require.NoError(t, err)

	return proxmox.NewClient(apiClient, nil, "")
}

func (f *fakePVE) left() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Sorted(maps.Keys(f.volumes))
}

func freeTestConfig(extra map[string]any) map[string]any {
	config := map[string]any{
		"scsi0":    freeTestDisk + ",size=10G",
		"scsi1":    freeTestCloudInit + ",media=cdrom",
		"efidisk0": freeTestEFIDisk + ",efitype=4m,size=528K",
	}

	maps.Copy(config, extra)

	return config
}

func freeTestVolumes() map[string]int {
	return map[string]int{
		freeTestDisk:      100,
		freeTestEFIDisk:   100,
		freeTestCloudInit: 100,
		freeTestLeftover:  100,
		freeTestOtherVM:   101,
	}
}

// TestVMFreeImagesBeforeDestroy verifies which of the VM's images are removed before PVE destroys it: those the
// destroy would remove, and none when the destroy is refused or the images may back other VMs' disks.
func TestVMFreeImagesBeforeDestroy(t *testing.T) {
	t.Parallel()

	all := []string{freeTestOtherVM}
	none := []string{freeTestCloudInit, freeTestDisk, freeTestEFIDisk, freeTestLeftover, freeTestOtherVM}

	tests := []struct {
		name               string
		config             map[string]any
		haManaged          bool
		purge              bool
		deleteUnreferenced bool
		wantLeft           []string
	}{
		{
			name:               "every image of the VM",
			config:             freeTestConfig(nil),
			deleteUnreferenced: true,
			wantLeft:           all,
		},
		{
			name:     "only the referenced images, when unreferenced ones are kept",
			config:   freeTestConfig(nil),
			wantLeft: []string{freeTestLeftover, freeTestOtherVM},
		},
		{
			name:               "none of a template's",
			config:             freeTestConfig(map[string]any{"template": 1}),
			deleteUnreferenced: true,
			wantLeft:           none,
		},
		{
			name:               "none of a protected VM's",
			config:             freeTestConfig(map[string]any{"protection": 1}),
			deleteUnreferenced: true,
			wantLeft:           none,
		},
		{
			name:               "none of an HA-managed VM's without purge",
			config:             freeTestConfig(nil),
			haManaged:          true,
			deleteUnreferenced: true,
			wantLeft:           none,
		},
		{
			name:               "every image of an HA-managed VM with purge",
			config:             freeTestConfig(nil),
			haManaged:          true,
			purge:              true,
			deleteUnreferenced: true,
			wantLeft:           all,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pve := &fakePVE{config: tt.config, haManaged: tt.haManaged, volumes: freeTestVolumes()}
			client := pve.serve(t)

			diags := vmFreeImagesBeforeDestroy(t.Context(), client, client.Node("pve").VM(100), 100, tt.purge, tt.deleteUnreferenced)
			require.False(t, diags.HasError(), "%v", diags)

			assert.Equal(t, tt.wantLeft, pve.left())
		})
	}
}

// TestVMFreeLeftoverCloudInit verifies that a cloud-init image the VM's config no longer references is removed, and
// that the VM's other images, and a cloud-init image its config references, are kept.
func TestVMFreeLeftoverCloudInit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		config   map[string]any
		wantLeft []string
	}{
		{
			name:     "a leftover of a removed drive is removed",
			config:   map[string]any{"scsi0": freeTestDisk + ",size=10G", "efidisk0": freeTestEFIDisk + ",efitype=4m"},
			wantLeft: []string{freeTestDisk, freeTestEFIDisk, freeTestLeftover, freeTestOtherVM},
		},
		{
			name:     "a referenced cloud-init image is kept",
			config:   freeTestConfig(nil),
			wantLeft: []string{freeTestCloudInit, freeTestDisk, freeTestEFIDisk, freeTestLeftover, freeTestOtherVM},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pve := &fakePVE{config: tt.config, volumes: freeTestVolumes()}
			client := pve.serve(t)

			diags := vmFreeLeftoverCloudInit(t.Context(), client.Node("pve").VM(100), 100, "nfs")
			require.False(t, diags.HasError(), "%v", diags)

			assert.Equal(t, tt.wantLeft, pve.left())
		})
	}
}
