/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package resource

import (
	"context"
	"fmt"
	"strconv"

	"github.com/hashicorp/terraform-plugin-log/tflog"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

	"github.com/bpg/terraform-provider-proxmox/proxmox"
	"github.com/bpg/terraform-provider-proxmox/proxmox/nodes/vms"
	"github.com/bpg/terraform-provider-proxmox/proxmox/retry"
	"github.com/bpg/terraform-provider-proxmox/proxmox/types"
	sdkresource "github.com/bpg/terraform-provider-proxmox/proxmoxtf/resource"
)

// vmCloneFoundMade returns the clone's retry option that sets *foundMade when the clone is taken as made because a
// retry found its target VMID held: that VM may be another's, made on the VMID while the clone's answer was lost.
func vmCloneFoundMade(foundMade *bool) retry.Option {
	return retry.WithAlreadyDoneCheck(func(err error) bool {
		found := vms.CloneTargetExists(err)
		*foundMade = *foundMade || found

		return found
	})
}

// vmRemoveFailedClone runs when a step of vmCreateClone after the clone failed with createDiags. Terraform would keep
// the half-made VM as a tainted resource, which only a destroy and a new create clear. Instead it removes the VM the
// clone made on vmID, without leaving its disk images, and clears the resource's ID, so that the next create clones
// afresh; the create still fails with createDiags. It keeps the VM and the ID, adding an error that says why, when the
// clone was found made rather than seen made, when an HA resource references the VM, and when the removal fails or
// its outcome is unknown. Every step is bounded by ctx, the create's.
func vmRemoveFailedClone(
	ctx context.Context,
	client proxmox.Client,
	d *schema.ResourceData,
	nodeName string,
	vmID int,
	foundMade bool,
	createDiags diag.Diagnostics,
) diag.Diagnostics {
	removalDiags := vmRemoveClone(ctx, client, d, nodeName, vmID, foundMade)
	if removalDiags.HasError() {
		return append(append(createDiags, diag.Diagnostic{
			Severity: diag.Error,
			Summary:  fmt.Sprintf("VM %d, which this create cloned, is kept after the create failed", vmID),
			Detail:   "The VM could not be removed, as the diagnostics that follow say.",
		}), removalDiags...)
	}

	d.SetId("")

	tflog.Warn(ctx, "removed the VM this create cloned, as a later step of the create failed", map[string]any{
		"vm_id": vmID,
	})

	return append(createDiags, removalDiags...)
}

// vmRemoveClone removes the VM the create cloned on vmID: see vmRemoveFailedClone.
func vmRemoveClone(
	ctx context.Context,
	client proxmox.Client,
	d *schema.ResourceData,
	nodeName string,
	vmID int,
	foundMade bool,
) diag.Diagnostics {
	if foundMade {
		return diag.Errorf("a retry of the clone found VM %d already made, so the VM may not be this create's", vmID)
	}

	// PVE stops an HA-managed VM through its HA resource, and destroys it only together with that resource.
	haManaged, err := client.Cluster().HA().Resources().Exists(ctx, types.HAResourceID{
		Type: types.HAResourceTypeVM,
		Name: strconv.Itoa(vmID),
	})
	if err != nil {
		return diag.FromErr(err)
	}

	if haManaged {
		return diag.Errorf("an HA resource references VM %d", vmID)
	}

	vmAPI := client.Node(nodeName).VM(vmID)

	status, err := vmAPI.GetVMStatus(ctx)
	if err != nil {
		return diag.FromErr(err)
	}

	var diags diag.Diagnostics

	if status.Status != "stopped" {
		diags = vmStop(ctx, vmAPI, d)
		if diags.HasError() {
			return diags
		}
	}

	// Without purge, PVE refuses to destroy a VM that an HA resource or a replication job references by then.
	diags = append(diags, vmFreeImagesBeforeDestroy(ctx, client, vmAPI, vmID, false, true)...)
	if diags.HasError() {
		return diags
	}

	return append(diags, sdkresource.TaskResultDiags(vmAPI.DeleteVM(ctx, false, true), "VM delete")...)
}
