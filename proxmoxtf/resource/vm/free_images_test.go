/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package resource

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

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

// fakePVE serves VM 100 on one node, datastore nfs (seen from any node), the cluster's HA and replication state and
// VMID check, a stop, config update, migration and destroy of VM 100, and a clone of VM 9000 (from any node) and a
// create, which fail unless cloneConfig makes the clone. Each request that removes an image or changes a VM is recorded
// in order.
type fakePVE struct {
	mu          sync.Mutex
	config      map[string]any // nil: no VM 100
	haManaged   bool
	replicated  bool
	refuseFree  bool
	volumes     map[string]freeTestVolume
	removed     []string // volume IDs, and the kind of each other request that changes a VM, in order
	isoListings int
	// heldFrom, when above 0, is the check of the VMID from which PVE finds it held while no VM 100 is configured on
	// pve, as it does for a VM elsewhere in the cluster that the token cannot see.
	heldFrom int
	checks   int
	// source is the config of VM 9000 on pve, the source of a clone.
	source map[string]any
	// leakFirst is how many clones or creates, from the first, run as a task that times out on the storage's lock and
	// leaves the new VM's cloud-init image and EFI disk behind, as PVE's cleanup does when its removal times out too.
	leakFirst int
	nfsShared bool
	made      int
	tasks     map[string]string // UPID -> exit status
	// cloneConfig, when set, is the config that a clone past leakFirst gives VM 100, with the nfs volumes it names, in a
	// task that ends OK. A clone while VM 100 exists is refused, as PVE refuses it.
	cloneConfig map[string]any
	// cloneLost loses the answer to the clone that makes VM 100.
	cloneLost bool
	// running is whether VM 100 runs; a stop, recorded as "stop", ends it.
	running bool
	// updateFails is PVE's answer to every config update of VM 100, which fails.
	updateFails string
	// updateStalls leaves every config update of VM 100 unanswered until the client gives up on it.
	updateStalls bool
	// destroyFails, when set, is the exit status of VM 100's destroy, which then leaves the VM.
	destroyFails string
	// destroyGone answers VM 100's destroy as PVE answers one sent again after an earlier copy destroyed the VM.
	destroyGone bool
	// destroyQuery is the query of VM 100's last destroy.
	destroyQuery url.Values
	// migrateFails is the exit status of every migration of VM 100, recorded as "migrate".
	migrateFails string
	// migrateStalls leaves every migration of VM 100 unanswered until the client gives up on it; with migrateLocks, the
	// migration runs on meanwhile, holding the VM's lock.
	migrateStalls, migrateLocks bool
	// migrateMoves, when set, is the node a migration of VM 100 moves it to, whatever its answer.
	migrateMoves string
	// node is the node VM 100 is on, pve when empty. Every other node answers for VM 100 as for a VM it does not have.
	node string
	// destroyMoves are the nodes VM 100 moves to, one just before each of its destroys reaches it, as when a migration
	// ends meanwhile.
	destroyMoves []string
	// hidden leaves VM 100 out of the cluster's resources, as for a VM the token cannot see.
	hidden bool
	// retired makes the check of a free VMID answer as PVE does for one a guest held before.
	retired bool
	// unanswered names the read that a proxy in front of PVE answers 503 for, and refused the one PVE refuses with
	// 403: "config" (VM 100's), "ha", "replication" or "listing" (the nfs datastore's content).
	unanswered, refused string
	// configStalls leaves VM 100's config read unanswered until the client gives up on it.
	configStalls bool
	// inUse makes the check of a held VMID answer in PVE 9.3's wording.
	inUse bool
}

// failRead answers the read as unanswered or refused name it, and reports whether it did.
func (f *fakePVE) failRead(w http.ResponseWriter, read string) bool {
	switch read {
	case f.unanswered:
		http.Error(w, "", http.StatusServiceUnavailable)
	case f.refused:
		http.Error(w, "permission check failed", http.StatusForbidden)
	default:
		return false
	}

	return true
}

// vmNode returns the node VM 100 is on.
func (f *fakePVE) vmNode() string {
	return cmp.Or(f.node, "pve")
}

// vmMissing answers a request for VM 100 on node as PVE answers when the node does not have it, and reports whether it
// did.
func (f *fakePVE) vmMissing(t *testing.T, w http.ResponseWriter, node string) bool {
	t.Helper()

	if f.config != nil && node == f.vmNode() {
		return false
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusInternalServerError)
	assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
		"data": nil, "message": "Configuration file 'nodes/" + node + "/qemu-server/100.conf' does not exist\n",
	}))

	return true
}

func (f *fakePVE) serve(t *testing.T) (proxmox.Client, api.Client) {
	t.Helper()

	writeData := func(w http.ResponseWriter, data any) {
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": data}))
	}

	mux := http.NewServeMux()
	testEnded := make(chan struct{})

	mux.HandleFunc("GET /api2/json/nodes/{node}/qemu/100/config", func(w http.ResponseWriter, r *http.Request) {
		if f.configStalls {
			<-r.Context().Done()
			return
		}

		f.mu.Lock()
		defer f.mu.Unlock()

		if f.failRead(w, "config") {
			return
		}

		if f.vmMissing(t, w, r.PathValue("node")) {
			return
		}

		config := maps.Clone(f.config)
		config["digest"] = fmt.Sprintf("%x", len(f.removed))

		writeData(w, config)
	})

	mux.HandleFunc("GET /api2/json/nodes/{node}/qemu/100/status/current", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		if f.vmMissing(t, w, r.PathValue("node")) {
			return
		}

		status := "stopped"
		if f.running {
			status = "running"
		}

		writeData(w, map[string]any{"status": status, "vmid": 100})
	})

	mux.HandleFunc("POST /api2/json/nodes/pve/qemu/100/status/stop", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		f.running = false
		f.removed = append(f.removed, "stop")

		writeData(w, "UPID:pve:00001235:00005678:6B200000:qmstop:100:root@pam:")
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks", func(w http.ResponseWriter, _ *http.Request) {
		writeData(w, []map[string]any{})
	})

	mux.HandleFunc("POST /api2/json/nodes/pve/qemu/100/config", func(w http.ResponseWriter, r *http.Request) {
		if f.updateStalls {
			select {
			case <-r.Context().Done():
			case <-testEnded:
			}

			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": nil, "message": f.updateFails}))
	})

	mux.HandleFunc("POST /api2/json/nodes/pve/qemu/100/migrate", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.removed = append(f.removed, "migrate")

		if f.migrateLocks {
			f.config["lock"] = "migrate"
		}

		if f.migrateMoves != "" {
			f.node = f.migrateMoves
		}
		f.mu.Unlock()

		if f.migrateStalls {
			select {
			case <-r.Context().Done():
			case <-testEnded:
			}

			return
		}

		const migrateUPID = "UPID:pve:00001236:00005678:6B200000:qmigrate:100:root@pam:"

		f.mu.Lock()
		if f.tasks == nil {
			f.tasks = map[string]string{}
		}

		f.tasks[migrateUPID] = f.migrateFails
		f.mu.Unlock()

		writeData(w, migrateUPID)
	})

	mux.HandleFunc("GET /api2/json/cluster/resources", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		data := []map[string]any{}
		if f.config != nil && !f.hidden {
			data = append(data, map[string]any{"id": "qemu/100", "type": "qemu", "vmid": 100, "node": f.vmNode(), "status": "stopped"})
		}

		writeData(w, data)
	})

	mux.HandleFunc("GET /api2/json/cluster/nextid", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		f.checks++

		vmID := r.URL.Query().Get("vmid")

		// PVE refuses the VMID as a parameter.
		refuse := func(reason string) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": nil, "errors": map[string]any{"vmid": reason}}))
		}

		switch {
		case f.config != nil || (f.heldFrom > 0 && f.checks >= f.heldFrom):
			if f.inUse {
				refuse("guest ID " + vmID + " is already in use")
			} else {
				refuse("VM " + vmID + " already exists")
			}
		case f.retired:
			refuse("guest ID " + vmID + " was used before")
		default:
			writeData(w, vmID)
		}
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/time", func(w http.ResponseWriter, _ *http.Request) {
		writeData(w, map[string]any{"time": freeTestNow, "localtime": freeTestNow, "timezone": "UTC"})
	})

	mux.HandleFunc("GET /api2/json/cluster/ha/resources/{id}", func(w http.ResponseWriter, _ *http.Request) {
		if f.failRead(w, "ha") {
			return
		}

		if !f.haManaged {
			http.Error(w, "no such resource", http.StatusNotFound)
			return
		}

		writeData(w, map[string]any{"sid": "vm:100", "type": "vm", "state": "started"})
	})

	mux.HandleFunc("GET /api2/json/cluster/replication", func(w http.ResponseWriter, _ *http.Request) {
		if f.failRead(w, "replication") {
			return
		}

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

	mux.HandleFunc("GET /api2/json/nodes/{node}/storage/nfs/status", func(w http.ResponseWriter, _ *http.Request) {
		writeData(w, map[string]any{"type": "nfs", "content": "images", "active": 1, "enabled": 1, "shared": f.nfsShared})
	})

	mux.HandleFunc("GET /api2/json/nodes/{node}/storage/nfs/content", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		if f.failRead(w, "listing") {
			return
		}

		data := make([]map[string]any, 0, len(f.volumes))

		for _, volumeID := range slices.Sorted(maps.Keys(f.volumes)) {
			entry := map[string]any{"volid": volumeID, "vmid": f.volumes[volumeID].vmID, "content": "images"}
			if f.volumes[volumeID].ctime != 0 {
				entry["ctime"] = f.volumes[volumeID].ctime
			}

			data = append(data, entry)
		}

		writeData(w, data)
	})

	mux.HandleFunc("DELETE /api2/json/nodes/{node}/storage/nfs/content/{volume}", func(w http.ResponseWriter, r *http.Request) {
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

	mux.HandleFunc("GET /api2/json/nodes/{node}/qemu/9000/config", func(w http.ResponseWriter, _ *http.Request) {
		writeData(w, f.source)
	})

	// A clone or create is recorded and, past leakFirst, refused, which ends the VM's creation there, unless cloneConfig
	// makes the clone.
	for pattern, made := range map[string]string{
		"POST /api2/json/nodes/{node}/qemu/9000/clone": "clone",
		"POST /api2/json/nodes/pve/qemu":               "create",
	} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			f.mu.Lock()
			defer f.mu.Unlock()

			f.removed = append(f.removed, made)
			f.made++

			if made == "clone" && f.config != nil {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
					"data": nil, "message": "unable to create VM 100: config file already exists\n",
				}))

				return
			}

			if made == "clone" && f.cloneConfig != nil && f.made > f.leakFirst {
				f.config = maps.Clone(f.cloneConfig)

				for _, value := range f.cloneConfig {
					if volume, _, _ := strings.Cut(fmt.Sprint(value), ","); strings.HasPrefix(volume, "nfs:") {
						f.volumes[volume] = freeTestVolume{vmID: 100, ctime: freeTestNow}
					}
				}

				if f.cloneLost {
					w.WriteHeader(596)
					return
				}

				writeData(w, fmt.Sprintf("UPID:pve:%08X:00000000:6B200000:qmclone:100:root@pam:", f.made))

				return
			}

			if f.made > f.leakFirst {
				http.Error(w, "refused by the test", http.StatusBadRequest)
				return
			}

			f.volumes[freeTestCloudInit] = freeTestVolume{vmID: 100, ctime: freeTestNow - 1}
			f.volumes[freeTestEFIDisk] = freeTestVolume{vmID: 100, ctime: freeTestNow - 1}

			node := r.PathValue("node")
			if node == "" {
				node = "pve"
			}

			upid := fmt.Sprintf("UPID:%s:%08X:00000000:6B200000:qm%s:100:root@pam:", node, f.made, made)
			if f.tasks == nil {
				f.tasks = map[string]string{}
			}

			// PVE's exit status of a clone or create whose disk allocation timed out on the storage's lock.
			const lockTimeout = "cfs-lock 'storage-nfs' error: got lock request timeout"
			if made == "clone" {
				f.tasks[upid] = "clone failed: " + lockTimeout
			} else {
				f.tasks[upid] = "unable to create VM 100 - " + lockTimeout
			}

			writeData(w, upid)
		})
	}

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		t.Logf("fake PVE does not serve %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	})

	const destroyUPID = "UPID:pve:00001234:00005678:6B200000:qmdestroy:100:root@pam:"

	// The destroy's path ends in a slash: its parameters are a query on "<vm>/". It is recorded as "destroy" on pve, and
	// as "destroy on <node>" on another node.
	mux.HandleFunc("DELETE /api2/json/nodes/{node}/qemu/100/{$}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		node := r.PathValue("node")
		if node == "pve" {
			f.removed = append(f.removed, "destroy")
		} else {
			f.removed = append(f.removed, "destroy on "+node)
		}

		f.destroyQuery = r.URL.Query()

		if len(f.destroyMoves) > 0 {
			f.node, f.destroyMoves = f.destroyMoves[0], f.destroyMoves[1:]
		}

		if f.vmMissing(t, w, node) {
			return
		}

		if f.destroyGone {
			f.config = nil

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
				"data": nil, "message": "Configuration file 'nodes/pve/qemu-server/100.conf' does not exist\n",
			}))

			return
		}

		if f.destroyFails != "" {
			if f.tasks == nil {
				f.tasks = map[string]string{}
			}

			f.tasks[destroyUPID] = f.destroyFails
		} else {
			f.config = nil
		}

		writeData(w, destroyUPID)
	})

	mux.HandleFunc("GET /api2/json/nodes/{node}/tasks/{upid}/status", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		exitStatus := "OK"
		if failed, ok := f.tasks[r.PathValue("upid")]; ok {
			exitStatus = failed
		}

		writeData(w, map[string]any{"status": "stopped", "exitstatus": exitStatus})
	})

	mux.HandleFunc("GET /api2/json/nodes/{node}/tasks/{upid}/log", func(w http.ResponseWriter, _ *http.Request) {
		writeData(w, []map[string]any{})
	})

	server := httptest.NewTLSServer(mux)
	t.Cleanup(server.Close)
	// before the server closes, which waits for its handlers
	t.Cleanup(func() { close(testEnded) })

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

// TestVMFreeImagesBeforeDestroy_FailsWhenAReadGetsNoAnswer verifies that a read the removal needs that gets no answer
// fails the delete, which is then tried again, and neither removes an image nor leaves them to the destroy.
func TestVMFreeImagesBeforeDestroy_FailsWhenAReadGetsNoAnswer(t *testing.T) {
	t.Parallel()

	none := []string{freeTestCloudInit, freeTestDisk, freeTestEFIDisk, freeTestLeftover, freeTestOtherVM}

	for _, read := range []string{"config", "ha", "replication", "listing"} {
		t.Run(read, func(t *testing.T) {
			t.Parallel()

			pve := &fakePVE{config: freeTestConfig(nil), volumes: freeTestVolumes(), unanswered: read}
			client, _ := pve.serve(t)

			// The listing gives up on its own, after about a minute of attempts, before the context ends.
			diags := vmFreeImagesBeforeDestroy(t.Context(), client, client.Node("pve").VM(100), 100, false, true)
			require.True(t, diags.HasError(), "the VM would be destroyed while its images could not go first")

			assert.Equal(t, none, pve.left())
		})
	}
}

// TestVMFreeImagesBeforeDestroy_FailsWhenAReadEndsWithItsContext verifies that a read cut off by the end of the
// context, which is no answer the client recognizes as such, fails the delete too.
func TestVMFreeImagesBeforeDestroy_FailsWhenAReadEndsWithItsContext(t *testing.T) {
	t.Parallel()

	pve := &fakePVE{config: freeTestConfig(nil), volumes: freeTestVolumes(), configStalls: true}
	client, _ := pve.serve(t)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	diags := vmFreeImagesBeforeDestroy(ctx, client, client.Node("pve").VM(100), 100, false, true)
	require.True(t, diags.HasError(), "the VM would be destroyed while its images could not go first")
	assert.Equal(t, []string{freeTestCloudInit, freeTestDisk, freeTestEFIDisk, freeTestLeftover, freeTestOtherVM}, pve.left())
}

// TestVMFreeImagesBeforeDestroy_LeavesTheImagesToTheDestroyWhenAReadIsRefused verifies that a read PVE refuses leaves
// every image to the destroy, without an error that would fail the delete.
func TestVMFreeImagesBeforeDestroy_LeavesTheImagesToTheDestroyWhenAReadIsRefused(t *testing.T) {
	t.Parallel()

	none := []string{freeTestCloudInit, freeTestDisk, freeTestEFIDisk, freeTestLeftover, freeTestOtherVM}

	for _, read := range []string{"config", "ha", "replication", "listing"} {
		t.Run(read, func(t *testing.T) {
			t.Parallel()

			pve := &fakePVE{config: freeTestConfig(nil), volumes: freeTestVolumes(), refused: read}
			client, _ := pve.serve(t)

			diags := vmFreeImagesBeforeDestroy(t.Context(), client, client.Node("pve").VM(100), 100, false, true)
			require.False(t, diags.HasError(), "%v", diags)

			assert.Equal(t, none, pve.left())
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

// TestVMFreeOrphanImagesBeforeCreate verifies that, while PVE finds the VMID free, its images older than the check are
// removed before a VM is made on it; that its newer images, those without a creation time, its template's base images
// and another VM's are kept; and that nothing is removed once PVE finds the VMID held, also by a VM the token cannot
// see. A VMID PVE finds used before is free.
func TestVMFreeOrphanImagesBeforeCreate(t *testing.T) {
	t.Parallel()

	const (
		cloudInitRaw   = "nfs:100/vm-100-cloudinit.raw"
		cloudInitVMDK  = "nfs:100/vm-100-cloudinit.vmdk"
		otherCloudInit = "nfs:101/vm-101-cloudinit.qcow2"
		newerDisk      = "nfs:100/vm-100-disk-1.raw"
		baseDisk       = "nfs:100/base-100-disk-2.qcow2"
		linkedDisk     = "nfs:9000/base-9000-disk-0.qcow2/100/vm-100-disk-3.qcow2"
	)

	tests := []struct {
		name     string
		config   map[string]any
		heldFrom int
		retired  bool
		inUse    bool
		volumes  map[string]freeTestVolume
		wantLeft []string
	}{
		{
			name: "the older images of a VMID PVE finds free",
			volumes: map[string]freeTestVolume{
				freeTestCloudInit: {vmID: 100, ctime: freeTestNow - 3600},
				cloudInitRaw:      {vmID: 100, ctime: freeTestNow + 1},
				cloudInitVMDK:     {vmID: 100},
				freeTestDisk:      {vmID: 100, ctime: freeTestNow - 3600},
				freeTestEFIDisk:   {vmID: 100, ctime: freeTestNow - 3600},
				linkedDisk:        {vmID: 100, ctime: freeTestNow - 3600},
				newerDisk:         {vmID: 100, ctime: freeTestNow},
				baseDisk:          {vmID: 100, ctime: freeTestNow - 3600},
				otherCloudInit:    {vmID: 101, ctime: freeTestNow - 3600},
			},
			wantLeft: []string{baseDisk, cloudInitRaw, cloudInitVMDK, newerDisk, otherCloudInit},
		},
		{
			name:    "the older images of a VMID PVE finds used before",
			retired: true,
			volumes: map[string]freeTestVolume{
				freeTestCloudInit: {vmID: 100, ctime: freeTestNow - 3600},
				cloudInitVMDK:     {vmID: 100},
				newerDisk:         {vmID: 100, ctime: freeTestNow},
				baseDisk:          {vmID: 100, ctime: freeTestNow - 3600},
			},
			wantLeft: []string{baseDisk, cloudInitVMDK, newerDisk},
		},
		{
			name:     "none of a VMID a VM holds",
			config:   map[string]any{"scsi0": freeTestDisk},
			volumes:  map[string]freeTestVolume{freeTestCloudInit: {vmID: 100, ctime: freeTestNow - 3600}},
			wantLeft: []string{freeTestCloudInit},
		},
		{
			name:     "none of a VMID a VM the token cannot see holds",
			heldFrom: 1,
			volumes:  map[string]freeTestVolume{freeTestCloudInit: {vmID: 100, ctime: freeTestNow - 3600}},
			wantLeft: []string{freeTestCloudInit},
		},
		{
			name:     "none of a VMID a VM the token cannot see holds, in PVE 9.3's wording",
			heldFrom: 1,
			inUse:    true,
			volumes:  map[string]freeTestVolume{freeTestCloudInit: {vmID: 100, ctime: freeTestNow - 3600}},
			wantLeft: []string{freeTestCloudInit},
		},
		{
			name:     "none once PVE finds the VMID held",
			heldFrom: 2,
			volumes: map[string]freeTestVolume{
				freeTestCloudInit: {vmID: 100, ctime: freeTestNow - 3600},
				cloudInitRaw:      {vmID: 100, ctime: freeTestNow - 3600},
			},
			wantLeft: []string{cloudInitRaw},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pve := &fakePVE{
				config: tt.config, heldFrom: tt.heldFrom, retired: tt.retired, inUse: tt.inUse, volumes: tt.volumes,
			}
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

// TestVMCreate_RemovesLeftoverImagesBeforeTheVMIsMade verifies that a clone and a custom create remove the VMID's
// leftover images before PVE is asked to make the VM, and again before each retry, whose failed attempt left its own
// behind: from the datastores of the source's disks for a clone, and from the datastore of the cloud-init drive to add
// for a custom create.
func TestVMCreate_RemovesLeftoverImagesBeforeTheVMIsMade(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		raw       map[string]any
		source    map[string]any
		leakFirst int
		nfsShared bool
		wantMade  []string
	}{
		{
			name:     "a clone",
			raw:      map[string]any{mkClone: []any{map[string]any{mkCloneVMID: 9000}}},
			source:   map[string]any{"scsi0": "nfs:9000/base-9000-disk-0.qcow2", "ide2": "nfs:9000/vm-9000-cloudinit.qcow2,media=cdrom"},
			wantMade: []string{freeTestCloudInit, freeTestDisk, "clone"},
		},
		{
			name:     "a clone of a VM without a cloud-init drive",
			raw:      map[string]any{mkClone: []any{map[string]any{mkCloneVMID: 9000}}},
			source:   map[string]any{"scsi0": "nfs:9000/base-9000-disk-0.qcow2"},
			wantMade: []string{freeTestCloudInit, freeTestDisk, "clone"},
		},
		{
			name:      "a clone retried",
			raw:       map[string]any{mkClone: []any{map[string]any{mkCloneVMID: 9000, mkCloneRetries: 2}}},
			source:    map[string]any{"scsi0": "nfs:9000/base-9000-disk-0.qcow2", "ide2": "nfs:9000/vm-9000-cloudinit.qcow2,media=cdrom"},
			leakFirst: 1,
			wantMade:  []string{freeTestCloudInit, freeTestDisk, "clone", freeTestCloudInit, freeTestEFIDisk, "clone"},
		},
		{
			name: "a clone from another node onto shared storage, retried",
			raw: map[string]any{mkClone: []any{map[string]any{
				mkCloneVMID: 9000, mkCloneNodeName: "pve2", mkCloneRetries: 2,
			}}},
			source:    map[string]any{"scsi0": "nfs:9000/base-9000-disk-0.qcow2", "ide2": "nfs:9000/vm-9000-cloudinit.qcow2,media=cdrom"},
			leakFirst: 1,
			nfsShared: true,
			wantMade:  []string{freeTestCloudInit, freeTestDisk, "clone", freeTestCloudInit, freeTestEFIDisk, "clone"},
		},
		{
			// The clone is made on the source's node, then migrated.
			name: "a clone from another node onto local storage, retried",
			raw: map[string]any{mkClone: []any{map[string]any{
				mkCloneVMID: 9000, mkCloneNodeName: "pve2", mkCloneRetries: 2,
			}}},
			source:    map[string]any{"scsi0": "nfs:9000/base-9000-disk-0.qcow2", "ide2": "nfs:9000/vm-9000-cloudinit.qcow2,media=cdrom"},
			leakFirst: 1,
			wantMade:  []string{freeTestCloudInit, freeTestDisk, "clone", freeTestCloudInit, freeTestEFIDisk, "clone"},
		},
		{
			name:     "a custom create",
			raw:      map[string]any{mkInitialization: []any{map[string]any{mkInitializationDatastoreID: "nfs"}}},
			wantMade: []string{freeTestCloudInit, freeTestDisk, "create"},
		},
		{
			name:      "a custom create retried",
			raw:       map[string]any{mkInitialization: []any{map[string]any{mkInitializationDatastoreID: "nfs"}}},
			leakFirst: 1,
			wantMade:  []string{freeTestCloudInit, freeTestDisk, "create", freeTestCloudInit, freeTestEFIDisk, "create"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pve := &fakePVE{
				source:    tt.source,
				leakFirst: tt.leakFirst,
				nfsShared: tt.nfsShared,
				volumes: map[string]freeTestVolume{
					freeTestCloudInit: {vmID: 100, ctime: freeTestNow - 3600},
					freeTestDisk:      {vmID: 100, ctime: freeTestNow - 3600},
				},
			}
			_, apiClient := pve.serve(t)

			config, err := proxmoxtf.NewProviderConfiguration(apiClient, noSSH{}, "", cluster.IDGeneratorConfig{})
			require.NoError(t, err)

			raw := map[string]any{mkNodeName: "pve", mkVMID: 100}
			maps.Copy(raw, tt.raw)

			d := schema.TestResourceDataRaw(t, VM().Schema, raw)

			diags := vmCreate(t.Context(), d, config)
			require.True(t, diags.HasError(), "the fake refuses to make the VM")

			assert.Equal(t, tt.wantMade, pve.removals())
			assert.Empty(t, pve.left())
		})
	}
}
