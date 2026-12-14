/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package resource

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"

	"github.com/bpg/terraform-provider-proxmox/proxmox"
	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
	"github.com/bpg/terraform-provider-proxmox/proxmox/nodes/vms"
	"github.com/bpg/terraform-provider-proxmox/proxmox/types"
)

// vmConfigVolumes returns the volumes the VM's config references, and the datastores they are on.
func vmConfigVolumes(vmConfig *vms.GetResponseData) (map[string]bool, []string) {
	volumes := map[string]bool{}
	datastores := map[string]bool{}

	add := func(fileVolume string) {
		datastoreID, _, found := strings.Cut(fileVolume, ":")
		if !found || datastoreID == "" {
			return
		}

		volumes[fileVolume] = true
		datastores[datastoreID] = true
	}

	for _, device := range vmConfig.StorageDevices {
		if device != nil {
			add(device.FileVolume)
		}
	}

	if vmConfig.EFIDisk != nil {
		add(vmConfig.EFIDisk.FileVolume)
	}

	if vmConfig.TPMState != nil {
		add(vmConfig.TPMState.FileVolume)
	}

	return volumes, slices.Sorted(maps.Keys(datastores))
}

// vmFreeImagesBeforeDestroy removes the VM's disk images before PVE destroys the VM, while its config still holds the
// VMID: see vms.Client.FreeImages. It removes those PVE's destroy would: the images the config references and, with
// deleteUnreferenced, the VM's other images on the same datastores. PVE refuses to destroy a protected VM, and an
// HA-managed one without purge, and a template's images may back other VMs' disks: those are left to the destroy.
func vmFreeImagesBeforeDestroy(
	ctx context.Context,
	client proxmox.Client,
	vmAPI *vms.Client,
	vmID int,
	purge bool,
	deleteUnreferenced bool,
) diag.Diagnostics {
	vmConfig, err := vmAPI.GetVM(ctx)
	if err != nil {
		if errors.Is(err, api.ErrResourceDoesNotExist) {
			return nil
		}

		return diag.FromErr(err)
	}

	if (vmConfig.Template != nil && bool(*vmConfig.Template)) ||
		(vmConfig.DeletionProtection != nil && bool(*vmConfig.DeletionProtection)) {
		return nil
	}

	if !purge {
		haManaged, err := client.Cluster().HA().Resources().Exists(ctx, types.HAResourceID{
			Type: types.HAResourceTypeVM,
			Name: strconv.Itoa(vmID),
		})
		if err != nil {
			return diag.FromErr(fmt.Errorf("failed to check HA status for VM %d: %w", vmID, err))
		}

		if haManaged {
			return nil
		}
	}

	referenced, datastores := vmConfigVolumes(vmConfig)

	err = vmAPI.FreeImages(ctx, datastores, func(volumeID string) bool {
		return deleteUnreferenced || referenced[volumeID]
	})
	if err != nil {
		return diag.FromErr(err)
	}

	return nil
}

// vmFreeLeftoverCloudInit removes the VM's cloud-init images on the datastore that its config no longer references,
// before a cloud-init drive is added there: a removal of the previous drive that PVE timed out on leaves its image,
// and the new drive cannot be created while it is there. See vms.Client.FreeImages.
func vmFreeLeftoverCloudInit(ctx context.Context, vmAPI *vms.Client, vmID int, datastoreID string) diag.Diagnostics {
	vmConfig, err := vmAPI.GetVM(ctx)
	if err != nil {
		return diag.FromErr(err)
	}

	referenced, _ := vmConfigVolumes(vmConfig)
	cloudInitImage := fmt.Sprintf("vm-%d-cloudinit", vmID)

	err = vmAPI.FreeImages(ctx, []string{datastoreID}, func(volumeID string) bool {
		return strings.Contains(volumeID, cloudInitImage) && !referenced[volumeID]
	})
	if err != nil {
		return diag.FromErr(err)
	}

	return nil
}
