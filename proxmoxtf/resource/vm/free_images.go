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
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/terraform-plugin-log/tflog"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

	"github.com/bpg/terraform-provider-proxmox/proxmox"
	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
	"github.com/bpg/terraform-provider-proxmox/proxmox/cluster/replications"
	"github.com/bpg/terraform-provider-proxmox/proxmox/nodes/storage"
	"github.com/bpg/terraform-provider-proxmox/proxmox/nodes/vms"
	"github.com/bpg/terraform-provider-proxmox/proxmox/retry"
	"github.com/bpg/terraform-provider-proxmox/proxmox/types"
)

// vmConfigVolumes returns the volumes of the VM's disks, EFI disk, TPM state and cloud-init drive, and the datastores
// they are on. CD-ROMs other than the cloud-init drive hold no image of the VM.
func vmConfigVolumes(vmConfig *vms.GetResponseData, vmID int) (map[string]bool, []string) {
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
		if device == nil || (device.Media != nil && *device.Media == "cdrom" && !device.IsCloudInitDrive(vmID)) {
			continue
		}

		add(device.FileVolume)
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
// VMID: see vms.Client.FreeImages. It removes what the destroy would: the VM's images on the datastores its config
// uses, referenced or not. It leaves everything to the destroy, as before, when PVE would refuse to destroy the VM (a
// protected or locked VM; an HA-managed or replicated one without purge), when a template's images may back other
// VMs' disks, when unreferenced images are to be kept, and when PVE refuses to tell or refuses the removal. It returns
// an error when a read or removal it needs gets no answer (api.GotNoAnswer) or ends with its context: the delete is
// then tried again rather than the VM destroyed, as a destroy can leave an image behind when it times out on the
// storage's lock.
func vmFreeImagesBeforeDestroy(
	ctx context.Context,
	client proxmox.Client,
	vmAPI *vms.Client,
	vmID int,
	purge bool,
	deleteUnreferenced bool,
) diag.Diagnostics {
	if !deleteUnreferenced {
		return nil
	}

	leaveToDestroy := func(why string, err error) diag.Diagnostics {
		fields := map[string]any{"vm_id": vmID, "reason": why}
		if err != nil {
			fields["error"] = err.Error()
		}

		if err != nil && (api.GotNoAnswer(err) || ctx.Err() != nil) {
			return diag.FromErr(fmt.Errorf("the disk images of VM %d cannot go before its destroy: %s: %w", vmID, why, err))
		}

		tflog.Warn(ctx, "leaving the removal of the VM's disk images to its destroy", fields)

		return nil
	}

	vmConfig, err := vmAPI.GetVM(ctx)
	if err != nil {
		if errors.Is(err, api.ErrResourceDoesNotExist) {
			return nil
		}

		return leaveToDestroy("reading the VM's config failed", err)
	}

	if (vmConfig.Template != nil && bool(*vmConfig.Template)) ||
		(vmConfig.DeletionProtection != nil && bool(*vmConfig.DeletionProtection)) ||
		(vmConfig.Lock != nil && *vmConfig.Lock != "") {
		return nil
	}

	if !purge {
		haManaged, err := client.Cluster().HA().Resources().Exists(ctx, types.HAResourceID{
			Type: types.HAResourceTypeVM,
			Name: strconv.Itoa(vmID),
		})
		if err != nil {
			return leaveToDestroy("checking the VM's HA state failed", err)
		}

		if haManaged {
			return nil
		}

		jobs, err := client.Cluster().Replication("").GetReplications(ctx)
		if err != nil {
			return leaveToDestroy("listing the replication jobs failed", err)
		}

		if slices.ContainsFunc(jobs, func(job replications.ReplicationData) bool { return job.Guest == int64(vmID) }) {
			return nil
		}
	}

	_, datastores := vmConfigVolumes(vmConfig, vmID)

	err = vmAPI.FreeImages(ctx, datastores, func(*storage.DatastoreFileListResponseData) bool { return true })
	if err != nil {
		if ctx.Err() != nil {
			return diag.FromErr(err)
		}

		return leaveToDestroy("removing the VM's disk images failed", err)
	}

	return nil
}

// vmFreeLeftoverCloudInit removes, before a cloud-init drive is added to the VM on the datastore, the VM's cloud-init
// images there that its config does not reference: a removal of the previous drive that PVE timed out on leaves its
// image, and the new drive cannot be created while it is there. See vms.Client.FreeImages. It returns an error when
// the VM's config cannot be read or its context ended; when a removal fails otherwise, the drive is added as before.
func vmFreeLeftoverCloudInit(ctx context.Context, vmAPI *vms.Client, vmID int, datastoreID string) diag.Diagnostics {
	vmConfig, err := vmAPI.GetVM(ctx)
	if err != nil {
		return diag.FromErr(err)
	}

	referenced, _ := vmConfigVolumes(vmConfig, vmID)
	cloudInitImage := fmt.Sprintf("vm-%d-cloudinit", vmID)

	err = vmAPI.FreeImages(ctx, []string{datastoreID}, func(image *storage.DatastoreFileListResponseData) bool {
		return strings.Contains(image.VolumeID, cloudInitImage) && !referenced[image.VolumeID]
	})
	if err != nil {
		if ctx.Err() != nil {
			return diag.FromErr(err)
		}

		tflog.Warn(ctx, "leftover cloud-init images of the VM were not removed", map[string]any{
			"vm_id": vmID,
			"error": err.Error(),
		})
	}

	return nil
}

// vmFreeOrphanImagesBeforeCreate removes, before a VM is cloned or created onto the VMID, the VMID's images
// ("vm-<vmid>-…") on the datastores while no VM holds the VMID: PVE left them behind when it timed out removing them,
// after a destroy or a failed clone. The new VM's cloud-init drive cannot be created while its image is there, and
// any other image would stay beside the new VM, unreferenced, until its destroy. Before each removal, PVE's
// cluster-wide check must find the VMID free, and the image must be older than the time read before the first check,
// so an image of a VM made on the VMID is kept, as is one whose storage reports no creation time. PVE owns an image
// by its name, as its destroy with unreferenced disks does. The nodes are those whose view of the datastores the VM's
// images are created through, the first one giving the time. When it cannot, the VM is made as before.
func vmFreeOrphanImagesBeforeCreate(
	ctx context.Context,
	client proxmox.Client,
	nodeNames []string,
	vmID int,
	datastores []string,
) diag.Diagnostics {
	if len(datastores) == 0 || len(nodeNames) == 0 {
		return nil
	}

	nodeTime, err := client.Node(nodeNames[0]).GetTime(ctx)
	if err != nil {
		tflog.Warn(ctx, "could not read the node's time; leftover images of the VMID are not removed", map[string]any{
			"vm_id": vmID,
			"error": err.Error(),
		})

		return nil
	}

	createdBefore := time.Time(nodeTime.UTCTime).Unix()
	vmImage := fmt.Sprintf("vm-%d-", vmID)

	// heldErr is why the VMID was not found free, which leaves every image in place from then on.
	var heldErr error

	free := func(image *storage.DatastoreFileListResponseData) bool {
		_, volumeName, _ := strings.Cut(image.VolumeID, ":")
		if heldErr != nil || !strings.HasPrefix(path.Base(volumeName), vmImage) ||
			image.CreationTime == nil || *image.CreationTime >= createdBefore {
			return false
		}

		// Any refusal keeps the images, "was used before" too, which vmHeldOn reads as free. PVE answers it only under
		// next-id enforce and unique, and then refuses every create or clone on the VMID, so removing its images lets
		// no VM be made, and could take disks a destroy kept as unreferenced.
		if _, err := client.Cluster().GetNextID(ctx, &vmID); err != nil {
			heldErr = err

			return false
		}

		return true
	}

	for _, nodeName := range nodeNames {
		err = client.Node(nodeName).VM(vmID).FreeImages(ctx, datastores, free)
		if err != nil {
			if ctx.Err() != nil {
				return diag.FromErr(err)
			}

			tflog.Warn(ctx, "leftover images of the VMID were not removed before the VM was made", map[string]any{
				"vm_id": vmID,
				"node":  nodeName,
				"error": err.Error(),
			})
		}
	}

	if heldErr != nil {
		tflog.Warn(ctx, "the VMID was not found free; its leftover images are not removed", map[string]any{
			"vm_id": vmID,
			"error": heldErr.Error(),
		})
	}

	return nil
}

// volumeDatastores returns the datastores of the volumes, each once and in order. A volume is a volume ID or a new
// volume's "<datastore>:<size>"; one without a datastore is skipped.
func volumeDatastores(fileVolumes ...string) []string {
	datastores := map[string]bool{}

	for _, fileVolume := range fileVolumes {
		if datastoreID, _, found := strings.Cut(fileVolume, ":"); found && datastoreID != "" {
			datastores[datastoreID] = true
		}
	}

	return slices.Sorted(maps.Keys(datastores))
}

// vmFreeOrphanImagesBeforeClone returns vmFreeOrphanImagesBeforeCreate for a clone of VM cloneVMID onto vmID: on the
// clone's target datastore, or the datastores of the source VM's disks when it has none, and the datastore of the
// cloud-init drive to add, through the target node and the source node. It runs before the clone and before each
// retry of it, whose failed attempt may have left its images behind.
func vmFreeOrphanImagesBeforeClone(
	ctx context.Context,
	client proxmox.Client,
	d *schema.ResourceData,
	nodeName string,
	cloneNodeName string,
	cloneVMID int,
	vmID int,
	cloneDatastoreID string,
) func(ctx context.Context) diag.Diagnostics {
	nodeNames := []string{nodeName}
	sourceNodeName := nodeName

	if cloneNodeName != "" && cloneNodeName != nodeName {
		nodeNames = append(nodeNames, cloneNodeName)
		sourceNodeName = cloneNodeName
	}

	volumes := []string{}

	if cloneDatastoreID != "" {
		volumes = append(volumes, cloneDatastoreID+":")
	} else {
		sourceConfig, err := client.Node(sourceNodeName).VM(cloneVMID).GetVM(ctx)
		if err != nil {
			tflog.Warn(ctx, "could not read the source VM's config; leftover images of the VMID are not removed", map[string]any{
				"vm_id": vmID,
				"error": err.Error(),
			})

			return func(context.Context) diag.Diagnostics { return nil }
		}

		_, sourceDatastores := vmConfigVolumes(sourceConfig, cloneVMID)
		for _, datastoreID := range sourceDatastores {
			volumes = append(volumes, datastoreID+":")
		}
	}

	if initialization, ok := d.Get(mkInitialization).([]any); ok && len(initialization) > 0 && initialization[0] != nil {
		if datastoreID, _ := initialization[0].(map[string]any)[mkInitializationDatastoreID].(string); datastoreID != "" {
			volumes = append(volumes, datastoreID+":")
		}
	}

	datastores := volumeDatastores(volumes...)

	return func(ctx context.Context) diag.Diagnostics {
		return vmFreeOrphanImagesBeforeCreate(ctx, client, nodeNames, vmID, datastores)
	}
}

// beforeRetry returns the retry option that runs free before a VM's clone or create is dispatched again. Its errors
// come only from a context that ended, which the dispatch then fails on too; they are logged, to say where the time
// went.
func beforeRetry(free func(ctx context.Context) diag.Diagnostics) retry.Option {
	return retry.WithBeforeRedispatch(func(ctx context.Context) {
		for _, d := range free(ctx) {
			tflog.Warn(ctx, "leftover images of the VMID were not removed before the retry", map[string]any{
				"error": d.Summary,
			})
		}
	})
}
