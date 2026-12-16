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
	"strconv"

	"github.com/hashicorp/terraform-plugin-log/tflog"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"

	"github.com/bpg/terraform-provider-proxmox/proxmox"
	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
	"github.com/bpg/terraform-provider-proxmox/proxmox/cluster"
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
// clone was found made rather than seen made, when an HA resource references the VM, when it is protected or locked,
// and when the removal fails or its outcome is unknown. Every step is bounded by ctx.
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
			Summary:  fmt.Sprintf("VM %d may be left after the create failed", vmID),
			Detail:   "Its removal failed or could not be confirmed; the diagnostics that follow say why.",
		}), removalDiags...)
	}

	d.SetId("")

	tflog.Warn(ctx, "removed the VM this create cloned, as a later step of the create failed", map[string]any{
		"vm_id": vmID,
	})

	return append(createDiags, removalDiags...)
}

// vmRemoveClone removes the VM the create cloned on vmID, made on nodeName: see vmRemoveFailedClone.
//
// The removal is done only once the VMID is free cluster-wide. A node answers for a VM that has left it, as a
// migration moves it, as it answers for a VM destroyed. When the VM is on another node, it is removed there, once per
// node; otherwise it is kept.
func vmRemoveClone(
	ctx context.Context,
	client proxmox.Client,
	d *schema.ResourceData,
	nodeName string,
	vmID int,
	foundMade bool,
) diag.Diagnostics {
	if foundMade {
		return diag.Errorf("the clone found VM %d already made rather than making it, so it keeps the VM", vmID)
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

	var diags diag.Diagnostics

	tried := map[string]bool{}

	for {
		tried[nodeName] = true

		diags = append(diags, vmRemoveCloneFrom(ctx, client, d, nodeName, vmID)...)
		if diags.HasError() {
			return diags
		}

		heldOn, err := vmHeldOn(ctx, client, vmID)
		if err != nil {
			return append(diags, diag.FromErr(err)...)
		}

		if heldOn == "" {
			return diags
		}

		if tried[heldOn] {
			return append(diags, diag.Errorf("VM %d is still listed on node %s", vmID, heldOn)...)
		}

		nodeName = heldOn
	}
}

// vmHeldOn returns the node that holds VM vmID, or "" when the VMID is free cluster-wide.
func vmHeldOn(ctx context.Context, client proxmox.Client, vmID int) (string, error) {
	nodeName, err := client.Cluster().GetVMNodeName(ctx, vmID)
	if err == nil {
		return *nodeName, nil
	}

	if !errors.Is(err, cluster.ErrVMDoesNotExist) {
		return "", err
	}

	// The cluster's resources omit guests the client cannot see; the VMID check covers them all.
	_, err = client.Cluster().GetNextID(ctx, &vmID)

	switch {
	case err == nil:
		return "", nil
	case cluster.IsIDInUse(err):
		return "", fmt.Errorf("VM %d is held on a node the client cannot see: %w", vmID, err)
	case cluster.IsIDTaken(err):
		// No guest holds the VMID; one held it before.
		return "", nil
	default:
		return "", err
	}
}

// vmRemoveCloneFrom removes VM vmID from nodeName, unless it is protected or locked. A VM the node does not have is
// left to the caller to find.
func vmRemoveCloneFrom(
	ctx context.Context,
	client proxmox.Client,
	d *schema.ResourceData,
	nodeName string,
	vmID int,
) diag.Diagnostics {
	vmAPI := client.Node(nodeName).VM(vmID)

	vmConfig, err := vmAPI.GetVM(ctx)
	if errors.Is(err, api.ErrResourceDoesNotExist) {
		return nil
	}

	if err != nil {
		return diag.FromErr(err)
	}

	// PVE refuses to destroy a protected VM.
	if vmConfig.DeletionProtection != nil && bool(*vmConfig.DeletionProtection) {
		return diag.Errorf("VM %d is protected", vmID)
	}

	// PVE refuses to destroy a locked VM too.
	if vmConfig.Lock != nil && *vmConfig.Lock != "" {
		return diag.Errorf("VM %d is locked (%s)", vmID, *vmConfig.Lock)
	}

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

	// A destroy sent again after its answer was lost finds the VM gone, as does one that reaches the node after the VM
	// left it.
	deleteResult := vmAPI.DeleteVM(ctx, false, true)
	if errors.Is(deleteResult.Err(), api.ErrResourceDoesNotExist) {
		return diags
	}

	return append(diags, sdkresource.TaskResultDiags(deleteResult, "VM delete")...)
}

// vmCloneOwnTarget returns the clone's retry option that takes a VMID PVE refuses as held, on the clone's first
// dispatch, as the clone's own when the VM on it is on node, has the clone's description and holds no lock. With a
// description that names the resource, such a VM is this resource's clone, finished by a create whose outcome was
// lost. A VM a task still locks is refused, so a later create takes it once the task is done. The clone's retry
// options count a VM taken so as found, not made, so a later step that fails keeps it.
func vmCloneOwnTarget(
	ctx context.Context,
	client proxmox.Client,
	node string,
	vmID int,
	description string,
) retry.Option {
	return retry.WithOwnTargetCheck(func(err error) bool {
		return vms.CloneTargetExists(err) && vmCloneIsOwn(ctx, client, node, vmID, description)
	})
}

// vmCloneOwnTaskTarget returns the clone's retry option that takes, as vmCloneOwnTarget does, a VMID that the clone's
// task finds held. PVE starts a clone whose VMID a VM holds on another node than the one the clone runs on, and refuses
// it only inside the task; a clone run on the source node and moved to the target node leaves its VM there. It sets
// *foundMade when it takes the VM, so that a later step that fails keeps it.
func vmCloneOwnTaskTarget(
	ctx context.Context,
	client proxmox.Client,
	node string,
	vmID int,
	description string,
	foundMade *bool,
) retry.Option {
	held := vms.CloneTaskTargetExists(vmID)

	return retry.WithOwnTargetTaskCheck(func(err error) bool {
		if !held(err) || !vmCloneIsOwn(ctx, client, node, vmID, description) {
			return false
		}

		*foundMade = true

		return true
	})
}

// vmCloneIsOwn reports whether the VM on vmID is the clone's own: on node, with the clone's description, holding no
// lock. It logs why when it is not.
func vmCloneIsOwn(ctx context.Context, client proxmox.Client, node string, vmID int, description string) bool {
	vmConfig, getErr := client.Node(node).VM(vmID).GetVM(ctx)

	var refused string

	switch {
	case getErr != nil:
		refused = "it cannot be read on node " + node + ": " + getErr.Error()
	case vmConfig.Description == nil || *vmConfig.Description != description:
		refused = "its description is not the clone's"
	case vmConfig.Lock != nil && *vmConfig.Lock != "":
		refused = "it is locked (" + *vmConfig.Lock + ")"
	}

	if refused != "" {
		tflog.Warn(ctx, "the VM on the clone's VMID is not taken as the clone's own: "+refused, map[string]any{"vm_id": vmID})

		return false
	}

	return true
}
