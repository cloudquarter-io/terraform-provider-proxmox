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
	"strings"
	"sync"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bpg/terraform-provider-proxmox/proxmox"
	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
	"github.com/bpg/terraform-provider-proxmox/proxmox/cluster"
	"github.com/bpg/terraform-provider-proxmox/proxmox/ssh"
	"github.com/bpg/terraform-provider-proxmox/proxmoxtf"
)

const (
	freeTestDisk      = "nfs:100/vm-100-disk-0.qcow2"
	freeTestEFIDisk   = "nfs:100/vm-100-disk-1.qcow2"
	freeTestCloudInit = "nfs:100/vm-100-cloudinit.qcow2"
	freeTestLeftover  = "nfs:100/vm-100-disk-2.qcow2"
	freeTestOtherVM   = "nfs:101/vm-101-disk-0.qcow2"
	freeTestISO       = "iso:iso/installer.iso"

	// freeTestNow is the node's time, Unix seconds.
	freeTestNow = 1_800_000_000
)

// freeTestVolume is an image on datastore nfs.
type freeTestVolume struct {
	vmID  int
	ctime int64 // 0: the storage reports none
}

// fakePVE serves node pve with VM 100, datastore nfs, the cluster's HA and replication state, and a destroy of VM 100.
// Removals and the destroy succeed, and each is recorded in order.
type fakePVE struct {
	mu          sync.Mutex
	config      map[string]any // nil: no VM 100
	haManaged   bool
	replicated  bool
	refuseFree  bool
	volumes     map[string]freeTestVolume
	removed     []string // volume IDs, and "destroy" for the destroy, in order
	isoListings int
}

func (f *fakePVE) serve(t *testing.T) (proxmox.Client, api.Client) {
	t.Helper()

	writeData := func(w http.ResponseWriter, data any) {
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": data}))
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /api2/json/nodes/pve/qemu/100/config", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		if f.config == nil {
			http.Error(w, "Configuration file 'nodes/pve/qemu-server/100.conf' does not exist", http.StatusInternalServerError)
			return
		}

		writeData(w, f.config)
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/qemu/100/status/current", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		if f.config == nil {
			http.Error(w, "Configuration file 'nodes/pve/qemu-server/100.conf' does not exist", http.StatusInternalServerError)
			return
		}

		writeData(w, map[string]any{"status": "stopped", "vmid": 100})
	})

	mux.HandleFunc("GET /api2/json/cluster/resources", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		data := []map[string]any{}
		if f.config != nil {
			data = append(data, map[string]any{"id": "qemu/100", "type": "qemu", "vmid": 100, "node": "pve", "status": "stopped"})
		}

		writeData(w, data)
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/time", func(w http.ResponseWriter, _ *http.Request) {
		writeData(w, map[string]any{"time": freeTestNow, "localtime": freeTestNow, "timezone": "UTC"})
	})

	mux.HandleFunc("GET /api2/json/cluster/ha/resources/{id}", func(w http.ResponseWriter, _ *http.Request) {
		if !f.haManaged {
			http.Error(w, "no such resource", http.StatusNotFound)
			return
		}

		writeData(w, map[string]any{"sid": "vm:100", "type": "vm", "state": "started"})
	})

	mux.HandleFunc("GET /api2/json/cluster/replication", func(w http.ResponseWriter, _ *http.Request) {
		data := []map[string]any{{"id": "101-0", "guest": 101, "target": "pve2", "type": "local", "jobnum": 0}}
		if f.replicated {
			data = append(data, map[string]any{"id": "100-0", "guest": 100, "target": "pve2", "type": "local", "jobnum": 0})
		}

		writeData(w, data)
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/storage/iso/content", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		f.isoListings++
		f.mu.Unlock()

		writeData(w, []map[string]any{})
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/storage/nfs/content", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		data := []map[string]any{}
		for _, volumeID := range slices.Sorted(maps.Keys(f.volumes)) {
			entry := map[string]any{"volid": volumeID, "vmid": f.volumes[volumeID].vmID, "content": "images"}
			if f.volumes[volumeID].ctime != 0 {
				entry["ctime"] = f.volumes[volumeID].ctime
			}

			data = append(data, entry)
		}

		writeData(w, data)
	})

	mux.HandleFunc("DELETE /api2/json/nodes/pve/storage/nfs/content/{volume}", func(w http.ResponseWriter, r *http.Request) {
		if f.refuseFree {
			http.Error(w, "Permission check failed (/storage/nfs, Datastore.Allocate)", http.StatusForbidden)
			return
		}

		f.mu.Lock()
		delete(f.volumes, r.PathValue("volume"))
		f.removed = append(f.removed, r.PathValue("volume"))
		f.mu.Unlock()

		writeData(w, nil)
	})

	const destroyUPID = "UPID:pve:00001234:00005678:6B200000:qmdestroy:100:root@pam:"

	// The destroy's path ends in a slash: its parameters are a query on "<vm>/".
	mux.HandleFunc("DELETE /api2/json/nodes/pve/qemu/100/{$}", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		f.config = nil
		f.removed = append(f.removed, "destroy")
		f.mu.Unlock()

		writeData(w, destroyUPID)
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/{upid}/status", func(w http.ResponseWriter, _ *http.Request) {
		writeData(w, map[string]any{"status": "stopped", "exitstatus": "OK"})
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks/{upid}/log", func(w http.ResponseWriter, _ *http.Request) {
		writeData(w, []map[string]any{})
	})

	server := httptest.NewTLSServer(mux)
	t.Cleanup(server.Close)

	conn, err := api.NewConnection(server.URL, true, "", nil)
	require.NoError(t, err)

	creds, err := api.NewCredentials("", "", "", "user@pve!token=test", "", "")
	require.NoError(t, err)

	apiClient, err := api.NewClient(creds, conn)
	require.NoError(t, err)

	return proxmox.NewClient(apiClient, nil, ""), apiClient
}

func (f *fakePVE) left() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Sorted(maps.Keys(f.volumes))
}

func (f *fakePVE) removals() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.removed)
}

func freeTestConfig(extra map[string]any) map[string]any {
	config := map[string]any{
		"scsi0":    freeTestDisk + ",size=10G",
		"scsi1":    freeTestCloudInit + ",media=cdrom",
		"ide2":     freeTestISO + ",media=cdrom",
		"efidisk0": freeTestEFIDisk + ",efitype=4m,size=528K",
	}

	maps.Copy(config, extra)

	return config
}

func freeTestVolumes() map[string]freeTestVolume {
	return map[string]freeTestVolume{
		freeTestDisk:      {vmID: 100},
		freeTestEFIDisk:   {vmID: 100},
		freeTestCloudInit: {vmID: 100},
		freeTestLeftover:  {vmID: 100},
		freeTestOtherVM:   {vmID: 101},
	}
}

// TestVMFreeImagesBeforeDestroy verifies which of the VM's images are removed before PVE destroys it: those the
// destroy would remove, and none when the destroy would be refused, the images may back other VMs' disks, unreferenced
// images are to be kept, or the removal is not allowed.
func TestVMFreeImagesBeforeDestroy(t *testing.T) {
	t.Parallel()

	all := []string{freeTestOtherVM}
	none := []string{freeTestCloudInit, freeTestDisk, freeTestEFIDisk, freeTestLeftover, freeTestOtherVM}

	tests := []struct {
		name                 string
		config               map[string]any
		haManaged            bool
		replicated           bool
		refuseFree           bool
		purge                bool
		keepUnreferenced     bool
		wantLeft             []string
		wantAttemptedRemoval bool
	}{
		{name: "every image of the VM", config: freeTestConfig(nil), wantLeft: all},
		{name: "none when unreferenced images are kept", config: freeTestConfig(nil), keepUnreferenced: true, wantLeft: none},
		{name: "none of a template's", config: freeTestConfig(map[string]any{"template": 1}), wantLeft: none},
		{name: "none of a protected VM's", config: freeTestConfig(map[string]any{"protection": 1}), wantLeft: none},
		{name: "none of a locked VM's", config: freeTestConfig(map[string]any{"lock": "suspended"}), wantLeft: none},
		{name: "none of an HA-managed VM's without purge", config: freeTestConfig(nil), haManaged: true, wantLeft: none},
		{
			name: "every image of an HA-managed VM with purge", config: freeTestConfig(nil),
			haManaged: true, purge: true, wantLeft: all,
		},
		{name: "none of a replicated VM's without purge", config: freeTestConfig(nil), replicated: true, wantLeft: none},
		{
			name: "every image of a replicated VM with purge", config: freeTestConfig(nil),
			replicated: true, purge: true, wantLeft: all,
		},
		{name: "none, without error, when not allowed", config: freeTestConfig(nil), refuseFree: true, wantLeft: none},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pve := &fakePVE{
				config:     tt.config,
				haManaged:  tt.haManaged,
				replicated: tt.replicated,
				refuseFree: tt.refuseFree,
				volumes:    freeTestVolumes(),
			}
			client, _ := pve.serve(t)

			diags := vmFreeImagesBeforeDestroy(
				t.Context(), client, client.Node("pve").VM(100), 100, tt.purge, !tt.keepUnreferenced,
			)
			require.False(t, diags.HasError(), "%v", diags)

			assert.Equal(t, tt.wantLeft, pve.left())
			assert.Zero(t, pve.isoListings, "a CD-ROM's datastore holds no image of the VM")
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
			client, _ := pve.serve(t)

			diags := vmFreeLeftoverCloudInit(t.Context(), client.Node("pve").VM(100), 100, "nfs")
			require.False(t, diags.HasError(), "%v", diags)

			assert.Equal(t, tt.wantLeft, pve.left())
		})
	}
}

// TestVMFreeOrphanImagesBeforeCreate verifies that, when no VM holds the VMID, its images older than the check are
// removed before the VM is made, and that newer images, images without a creation time and another VM's are kept;
// and that nothing is removed while a VM holds the VMID.
func TestVMFreeOrphanImagesBeforeCreate(t *testing.T) {
	t.Parallel()

	volumes := func() map[string]freeTestVolume {
		return map[string]freeTestVolume{
			freeTestCloudInit: {vmID: 100, ctime: freeTestNow - 3600},
			freeTestDisk:      {vmID: 100, ctime: freeTestNow + 1},
			freeTestLeftover:  {vmID: 100},
			freeTestOtherVM:   {vmID: 101, ctime: freeTestNow - 3600},
		}
	}

	tests := []struct {
		name     string
		config   map[string]any
		wantLeft []string
	}{
		{
			name:     "the older images of a VMID no VM holds",
			wantLeft: []string{freeTestDisk, freeTestLeftover, freeTestOtherVM},
		},
		{
			name:     "none of a VMID a VM holds",
			config:   map[string]any{"scsi0": freeTestDisk},
			wantLeft: []string{freeTestCloudInit, freeTestDisk, freeTestLeftover, freeTestOtherVM},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pve := &fakePVE{config: tt.config, volumes: volumes()}
			client, _ := pve.serve(t)

			diags := vmFreeOrphanImagesBeforeCreate(t.Context(), client, []string{"pve"}, 100, []string{"nfs"})
			require.False(t, diags.HasError(), "%v", diags)

			assert.Equal(t, tt.wantLeft, pve.left())
		})
	}
}

// noSSH stands in for the SSH client the provider configuration requires; nothing here uses it.
type noSSH struct {
	ssh.Client
}

// TestVMDelete_RemovesImagesBeforeTheVM verifies that the VM's images are removed before PVE destroys the VM, while
// its config still holds the VMID.
func TestVMDelete_RemovesImagesBeforeTheVM(t *testing.T) {
	t.Parallel()

	pve := &fakePVE{config: freeTestConfig(nil), volumes: freeTestVolumes()}
	_, apiClient := pve.serve(t)

	config, err := proxmoxtf.NewProviderConfiguration(apiClient, noSSH{}, "", cluster.IDGeneratorConfig{})
	require.NoError(t, err)

	d := schema.TestResourceDataRaw(t, VM().Schema, map[string]any{mkNodeName: "pve", mkVMID: 100})
	d.SetId("100")

	diags := vmDelete(t.Context(), d, config)
	require.False(t, diags.HasError(), "%v", diags)

	removals := pve.removals()
	require.NotEmpty(t, removals)
	assert.Equal(t, "destroy", removals[len(removals)-1], "the destroy comes last: %v", removals)
	assert.ElementsMatch(t,
		[]string{freeTestCloudInit, freeTestDisk, freeTestEFIDisk, freeTestLeftover},
		slices.DeleteFunc(removals, func(r string) bool { return !strings.HasPrefix(r, "nfs:") }),
	)
}
