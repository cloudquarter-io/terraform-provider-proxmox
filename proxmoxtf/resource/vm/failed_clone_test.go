/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package resource

import (
	"cmp"
	"slices"
	"strings"
	"testing"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bpg/terraform-provider-proxmox/proxmox/cluster"
	"github.com/bpg/terraform-provider-proxmox/proxmoxtf"
)

// diagsText returns the summaries and details of the diagnostics, one per line.
func diagsText(diags diag.Diagnostics) string {
	lines := make([]string, 0, len(diags))

	for _, d := range diags {
		lines = append(lines, d.Summary+": "+d.Detail)
	}

	return strings.Join(lines, "\n")
}

// TestVMCreateClone_RemovesTheVMWhenALaterStepFails verifies that a clone whose config update fails is removed, with
// its disk images, and leaves no resource ID, so that the next create clones afresh; and that the VM and the ID are
// kept, with an error that says so, when the VM may not be the clone's own, when an HA resource references it, and when
// its destroy fails. A create that fails at its own deadline removes the VM all the same.
func TestVMCreateClone_RemovesTheVMWhenALaterStepFails(t *testing.T) {
	t.Parallel()

	const updateFails = "cfs-lock 'storage-nfs' error: got lock request timeout"

	tests := []struct {
		name         string
		cloneLost    bool
		running      bool
		haManaged    bool
		protected    bool
		destroyFails string
		destroyGone  bool
		updateStalls bool
		timeoutClone int      // the create's timeout_clone, 0 for the default
		wantFailure  string   // the create's own failure, updateFails when ""
		wantRemoved  []string // after the clone; images may be removed in any order, but before the destroy
		wantKept     string   // the reason the VM is kept, "" when it is removed
	}{
		{
			name:        "the config update fails",
			wantRemoved: []string{freeTestCloudInit, freeTestDisk, "destroy"},
		},
		{
			name:        "the VM runs",
			running:     true,
			wantRemoved: []string{"stop", freeTestCloudInit, freeTestDisk, "destroy"},
		},
		{
			name:      "a retry found the clone made",
			cloneLost: true,
			// the retry of the clone, which PVE refuses as VM 100 exists
			wantRemoved: []string{"clone"},
			wantKept:    "found VM 100 already made rather than making it",
		},
		{
			name:      "an HA resource references the VM",
			haManaged: true,
			wantKept:  "an HA resource references VM 100",
		},
		{
			name:        "the destroy's answer is lost",
			destroyGone: true,
			wantRemoved: []string{freeTestCloudInit, freeTestDisk, "destroy"},
		},
		{
			name:      "the VM is protected",
			running:   true,
			protected: true,
			wantKept:  "VM 100 is protected",
		},
		{
			name:         "the create's deadline passes",
			updateStalls: true,
			timeoutClone: 5,
			wantFailure:  "context deadline exceeded",
			wantRemoved:  []string{freeTestCloudInit, freeTestDisk, "destroy"},
		},
		{
			name:         "the destroy fails",
			destroyFails: "unable to remove VM 100 - refused by the test",
			wantRemoved:  []string{freeTestCloudInit, freeTestDisk, "destroy"},
			wantKept:     "refused by the test",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pve := &fakePVE{
				source: map[string]any{
					"scsi0": "nfs:9000/base-9000-disk-0.qcow2",
					"ide2":  "nfs:9000/vm-9000-cloudinit.qcow2,media=cdrom",
				},
				cloneConfig: map[string]any{
					"scsi0":      freeTestDisk + ",size=10G",
					"ide2":       freeTestCloudInit + ",media=cdrom",
					"protection": map[bool]int{false: 0, true: 1}[tt.protected],
				},
				cloneLost:    tt.cloneLost,
				running:      tt.running,
				haManaged:    tt.haManaged,
				destroyFails: tt.destroyFails,
				destroyGone:  tt.destroyGone,
				updateFails:  updateFails,
				updateStalls: tt.updateStalls,
				volumes:      map[string]freeTestVolume{},
			}
			_, apiClient := pve.serve(t)

			config, err := proxmoxtf.NewProviderConfiguration(apiClient, noSSH{}, "", cluster.IDGeneratorConfig{})
			require.NoError(t, err)

			raw := map[string]any{
				mkNodeName: "pve",
				mkVMID:     100,
				mkClone:    []any{map[string]any{mkCloneVMID: 9000, mkCloneRetries: 2}},
			}
			if tt.timeoutClone > 0 {
				raw[mkTimeoutClone] = tt.timeoutClone
			}

			d := schema.TestResourceDataRaw(t, VM().Schema, raw)

			diags := vmCreate(t.Context(), d, config)
			require.True(t, diags.HasError(), "the config update fails")

			wantFailure := cmp.Or(tt.wantFailure, updateFails)

			text := diagsText(diags)
			assert.Contains(t, text, wantFailure, "the create's own failure is returned")

			removals := pve.removals()
			require.NotEmpty(t, removals)
			require.Equal(t, "clone", removals[0], "%v", removals)

			// The images go in the order of their listing: their run is sorted.
			removed := slices.Clone(removals[1:])
			if first := slices.IndexFunc(removed, isImage); first >= 0 {
				end := first
				for end < len(removed) && isImage(removed[end]) {
					end++
				}

				slices.Sort(removed[first:end])
			}

			if len(removed) == 0 {
				removed = nil
			}

			assert.Equal(t, tt.wantRemoved, removed)

			pve.mu.Lock()
			vmExists := pve.config != nil
			destroyQuery := pve.destroyQuery
			pve.mu.Unlock()

			if slices.Contains(removed, "destroy") {
				assert.Equal(t, "0", destroyQuery.Get("purge"), "without purge, PVE refuses a VM that HA or replication references")
				assert.Equal(t, "1", destroyQuery.Get("destroy-unreferenced-disks"), "PVE also destroys the VMID's images that the config does not reference")
			}

			if tt.wantKept == "" {
				assert.Empty(t, d.Id(), "the VM is removed, so the resource has no ID")
				assert.False(t, vmExists, "VM 100 is destroyed")
				assert.Empty(t, pve.left(), "no image of VM 100 is left")
				assert.NotContains(t, text, "may be left")

				return
			}

			assert.Equal(t, "100", d.Id(), "the kept VM keeps the resource's ID")
			assert.True(t, vmExists, "VM 100 is kept")
			assert.Contains(t, text, "VM 100 may be left after the create failed")
			assert.Contains(t, text, tt.wantKept)
		})
	}
}

func isImage(removal string) bool {
	return strings.HasPrefix(removal, "nfs:")
}

// TestVMCreateClone_RemovesTheVMWhenItsMigrateFails verifies that a clone made on the source node, to be migrated to
// the target node as its storage is not shared, is removed from the source node when its migration fails, also at the
// create's deadline, and leaves no resource ID; that a VM the migration moved to the target node meanwhile is removed
// there; and that a VM whose migration still runs, that moved where the client cannot see it, or that is still listed on
// a node it was destroyed on, is kept, with its ID.
func TestVMCreateClone_RemovesTheVMWhenItsMigrateFails(t *testing.T) {
	t.Parallel()

	const migrateFails = "migration aborted: refused by the test"

	removed := []string{"clone", "migrate", freeTestDisk, "destroy"}

	tests := []struct {
		name          string
		migrateStalls bool
		migrateMoves  string
		migrateLocks  bool
		destroyMoves  []string
		hidden        bool
		retired       bool
		timeoutClone  int
		wantFailure   string
		wantRemovals  []string
		wantKept      string // the reason the VM is kept, "" when it is removed
	}{
		{name: "the migrate fails", wantFailure: migrateFails, wantRemovals: removed},
		{
			name:          "the create's deadline passes",
			migrateStalls: true,
			timeoutClone:  5,
			wantFailure:   "context deadline exceeded",
			wantRemovals:  removed,
		},
		{
			name:         "the VMID is found used before once the VM is destroyed",
			retired:      true,
			wantFailure:  migrateFails,
			wantRemovals: removed,
		},
		{
			name:          "the migration still runs at the create's deadline",
			migrateStalls: true,
			migrateLocks:  true,
			timeoutClone:  5,
			wantFailure:   "context deadline exceeded",
			wantRemovals:  []string{"clone", "migrate"},
			wantKept:      "VM 100 is locked (migrate)",
		},
		{
			name:          "the migration ends as the destroy is sent",
			migrateStalls: true,
			destroyMoves:  []string{"pve2"},
			timeoutClone:  5,
			wantFailure:   "context deadline exceeded",
			wantRemovals:  append(slices.Clone(removed), "destroy on pve2"),
		},
		{
			name:         "the migration ends though its answer says it failed",
			migrateMoves: "pve2",
			wantFailure:  migrateFails,
			wantRemovals: []string{"clone", "migrate", freeTestDisk, "destroy on pve2"},
		},
		{
			name:          "the migration ends as the destroy is sent, on a node the client cannot see",
			migrateStalls: true,
			destroyMoves:  []string{"pve2"},
			hidden:        true,
			timeoutClone:  5,
			wantFailure:   "context deadline exceeded",
			wantRemovals:  removed,
			wantKept:      "VM 100 is held on a node the client cannot see",
		},
		{
			name:         "the VM moves back to a node it was destroyed on",
			destroyMoves: []string{"pve2", "pve"},
			wantFailure:  migrateFails,
			wantRemovals: append(slices.Clone(removed), "destroy on pve2"),
			wantKept:     "VM 100 is still listed on node pve",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// pve is the source node, where the clone is made; pve2 the target.
			pve := &fakePVE{
				source: map[string]any{"scsi0": "nfs:9000/base-9000-disk-0.qcow2"},
				cloneConfig: map[string]any{
					"scsi0": freeTestDisk + ",size=10G",
				},
				migrateFails:  migrateFails,
				migrateStalls: tt.migrateStalls,
				migrateLocks:  tt.migrateLocks,
				migrateMoves:  tt.migrateMoves,
				destroyMoves:  tt.destroyMoves,
				hidden:        tt.hidden,
				retired:       tt.retired,
				volumes:       map[string]freeTestVolume{},
			}
			_, apiClient := pve.serve(t)

			config, err := proxmoxtf.NewProviderConfiguration(apiClient, noSSH{}, "", cluster.IDGeneratorConfig{})
			require.NoError(t, err)

			raw := map[string]any{
				mkNodeName: "pve2",
				mkVMID:     100,
				mkClone:    []any{map[string]any{mkCloneVMID: 9000, mkCloneNodeName: "pve"}},
			}
			if tt.timeoutClone > 0 {
				raw[mkTimeoutClone] = tt.timeoutClone
			}

			d := schema.TestResourceDataRaw(t, VM().Schema, raw)

			diags := vmCreate(t.Context(), d, config)
			require.True(t, diags.HasError(), "the migrate fails")

			text := diagsText(diags)
			assert.Contains(t, text, tt.wantFailure, "the create's own failure is returned")

			pve.mu.Lock()
			vmExists := pve.config != nil
			pve.mu.Unlock()

			assert.Equal(t, tt.wantRemovals, pve.removals())

			if tt.wantKept != "" {
				assert.Equal(t, "100", d.Id(), "the kept VM keeps the resource's ID")
				assert.True(t, vmExists, "VM 100 is kept")
				assert.Contains(t, text, "VM 100 may be left after the create failed")
				assert.Contains(t, text, tt.wantKept)

				return
			}

			assert.Empty(t, d.Id(), "the VM is removed, so the resource has no ID")
			assert.False(t, vmExists, "VM 100 is destroyed")
			assert.Empty(t, pve.left(), "no image of VM 100 is left")
		})
	}
}

func TestVMCreateClone_TakesItsOwnVMOnTheVMID(t *testing.T) {
	t.Parallel()

	const (
		updateFails  = "cfs-lock 'storage-nfs' error: got lock request timeout"
		owner        = "owner=4f1c2b7e-0d55-4c55-9a43-2f7b0e3c6a10"
		migrateFails = "migration aborted: refused by the test"
	)

	tests := []struct {
		name        string
		vmHas       string // the description of the VM already on VMID 100
		cloneSends  string // the description of the clone
		viaSource   bool   // the clone is made on node pve, the source, and migrated to pve2
		toTarget    bool   // the clone runs on node pve, the source, and puts the VM on pve2, the target
		vmLock      string // the lock of the VM already on VMID 100
		vmOn        string // the node of the VM already on VMID 100, pve when empty
		wantOwn     bool
		wantFailure string
	}{
		{name: "the VM has the clone's description", vmHas: owner, cloneSends: owner, wantOwn: true, wantFailure: updateFails},
		{
			name:        "the clone made on the source node has the clone's description",
			vmHas:       owner,
			cloneSends:  owner,
			viaSource:   true,
			wantOwn:     true,
			wantFailure: migrateFails,
		},
		{
			name:        "a task still locks the VM with the clone's description",
			vmHas:       owner,
			cloneSends:  owner,
			vmLock:      "clone",
			wantFailure: "already exists",
		},
		{
			name:        "the VM with the clone's description is on another node",
			vmHas:       owner,
			cloneSends:  owner,
			vmOn:        "pve2",
			wantFailure: "File exists",
		},
		{
			// PVE starts the clone, as the VM is not on pve, and its task fails on the VMID.
			name:       "the clone's task finds the VM with the clone's description on the target node",
			vmHas:      owner,
			cloneSends: owner,
			toTarget:   true,
			vmOn:       "pve2",
			wantOwn:    true,
		},
		{
			// PVE refuses the clone, as the VM is on pve, where the clone runs; it is not on the target node.
			name:        "the clone to the target node finds the VM with the clone's description on the source node",
			vmHas:       owner,
			cloneSends:  owner,
			toTarget:    true,
			wantFailure: "already exists",
		},
		{
			name:        "the clone's task finds a VM with another description on the target node",
			vmHas:       "owner=another",
			cloneSends:  owner,
			toTarget:    true,
			vmOn:        "pve2",
			wantFailure: "File exists",
		},
		{
			name:        "the clone's task finds the VM with the clone's description locked on the target node",
			vmHas:       owner,
			cloneSends:  owner,
			toTarget:    true,
			vmOn:        "pve2",
			vmLock:      "clone",
			wantFailure: "File exists",
		},
		{name: "the VM has another description", vmHas: "owner=another", cloneSends: owner, wantFailure: "already exists"},
		{name: "the clone has no description", wantFailure: "already exists"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			config := map[string]any{
				"scsi0": freeTestDisk + ",size=10G",
				"ide2":  freeTestCloudInit + ",media=cdrom",
			}
			if tt.vmHas != "" {
				config["description"] = tt.vmHas
			}

			if tt.vmLock != "" {
				config["lock"] = tt.vmLock
			}

			pve := &fakePVE{
				source: map[string]any{
					"scsi0": "nfs:9000/base-9000-disk-0.qcow2",
					"ide2":  "nfs:9000/vm-9000-cloudinit.qcow2,media=cdrom",
				},
				config:      config,
				node:        tt.vmOn,
				updateFails: updateFails,
				volumes: map[string]freeTestVolume{
					freeTestDisk:      {vmID: 100, ctime: freeTestNow},
					freeTestCloudInit: {vmID: 100, ctime: freeTestNow},
				},
			}
			if tt.viaSource {
				pve.migrateFails = migrateFails
			}

			if tt.toTarget {
				pve.nfsShared = true
			}

			_, apiClient := pve.serve(t)

			providerConfig, err := proxmoxtf.NewProviderConfiguration(apiClient, noSSH{}, "", cluster.IDGeneratorConfig{})
			require.NoError(t, err)

			raw := map[string]any{
				mkNodeName: "pve",
				mkVMID:     100,
				mkClone:    []any{map[string]any{mkCloneVMID: 9000, mkCloneRetries: 2}},
			}
			if tt.cloneSends != "" {
				raw[mkDescription] = tt.cloneSends
			}

			if tt.viaSource {
				raw[mkNodeName] = "pve2"
				raw[mkClone] = []any{map[string]any{mkCloneVMID: 9000, mkCloneNodeName: "pve"}}
			}

			if tt.toTarget {
				raw[mkNodeName] = "pve2"
				raw[mkClone] = []any{map[string]any{mkCloneVMID: 9000, mkCloneNodeName: "pve", mkCloneRetries: 2}}
			}

			d := schema.TestResourceDataRaw(t, VM().Schema, raw)

			diags := vmCreate(t.Context(), d, providerConfig)
			require.True(t, diags.HasError())

			text := diagsText(diags)
			assert.Contains(t, text, tt.wantFailure)

			pve.mu.Lock()
			vmExists := pve.config != nil
			pve.mu.Unlock()

			removals := pve.removals()
			require.NotEmpty(t, removals)
			assert.Equal(t, "clone", removals[0], "%v", removals)

			if tt.wantOwn {
				// The clone takes the VM, so the create goes on to its later steps; one that fails keeps the VM it found,
				// which the resource's ID tracks.
				assert.NotContains(t, removals, "destroy", "%v", removals)
				assert.True(t, vmExists, "VM 100 is kept")
				assert.Equal(t, "100", d.Id(), "the resource tracks the VM it took")
				assert.Contains(t, text, "found VM 100 already made rather than making it")

				return
			}

			assert.Equal(t, []string{"clone"}, removals, "the VM on VMID 100 is not this create's: nothing else is changed")
			assert.Empty(t, d.Id())
			assert.True(t, vmExists, "VM 100 is kept")
		})
	}
}
