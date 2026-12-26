/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package vms

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/terraform-plugin-log/tflog"

	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
	"github.com/bpg/terraform-provider-proxmox/proxmox/nodes/storage"
	"github.com/bpg/terraform-provider-proxmox/proxmox/nodes/tasks"
	"github.com/bpg/terraform-provider-proxmox/proxmox/retry"
	"github.com/bpg/terraform-provider-proxmox/utils/ip"
)

// CloneVM clones a virtual machine. opts add to or override the clone's retry behavior.
// The returned TaskResult carries any warnings from the task log.
func (c *Client) CloneVM(ctx context.Context, retries int, d *CloneRequestBody, opts ...retry.Option) tasks.TaskResult {
	// just a guard in case someone sets retries to zero unknowingly
	if retries <= 0 {
		retries = 1
	}

	op := retry.NewTaskOperation("VM clone", append([]retry.Option{
		retry.WithAttempts(uint(retries)),
		retry.WithBaseDelay(10 * time.Second),
		retry.WithRetryIf(retry.IsTransientAPIError),
		// PVE makes the clone's config inside its worker, so a clone whose worker did not start made nothing.
		retry.WithResendIfNotStarted(retry.IsWorkerNotStarted),
		retry.WithAlreadyDoneCheck(CloneTargetExists),
	}, opts...)...)

	return c.Tasks().DoTask(ctx, op,
		func() (*string, error) { return c.CloneVMAsync(ctx, d) },
	)
}

// CloneTargetExists reports whether PVE refused a clone because a VM already holds its target VMID. CloneVM takes the
// clone as made when an earlier dispatch of it failed, as that dispatch may have gone through; not when its worker did
// not start.
func CloneTargetExists(err error) bool {
	return retry.ErrorContains("already exists")(err)
}

// CloneTaskTargetExists returns a predicate that reports whether a clone's task failed because the config of its
// target VMID vmID exists. PVE's clone checks only the local node for that config before it starts the task, so a
// clone onto a VMID that a VM on another node of the cluster holds fails inside the task, where the write of the new
// VM's config is refused.
func CloneTaskTargetExists(vmID int) func(error) bool {
	held := fmt.Sprintf("/qemu-server/%d.conf' failed: File exists", vmID)

	return retry.ErrorContains(held)
}

// CloneVMAsync clones a virtual machine asynchronously.
func (c *Client) CloneVMAsync(ctx context.Context, d *CloneRequestBody) (*string, error) {
	resBody := &CloneResponseBody{}

	err := c.DoRequest(ctx, http.MethodPost, c.ExpandPath("clone"), d, resBody)
	if err != nil {
		return nil, fmt.Errorf("error cloning VM: %w", err)
	}

	if resBody.Data == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return resBody.Data, nil
}

// ConvertToTemplate converts a virtual machine to a template using proper endpoint.
func (c *Client) ConvertToTemplate(ctx context.Context) tasks.TaskResult {
	resBody := &UpdateAsyncResponseBody{}

	err := c.DoRequest(ctx, http.MethodPost, c.ExpandPath("template"), nil, resBody)
	if err != nil {
		return tasks.TaskFailed(fmt.Errorf("error converting VM %d to template: %w", c.VMID, err))
	}

	if resBody.Data != nil {
		return c.Tasks().WaitForTask(ctx, *resBody.Data)
	}

	return tasks.TaskOK()
}

// CreateVM creates a virtual machine. opts add to or override the create's retry behavior.
func (c *Client) CreateVM(ctx context.Context, d *CreateRequestBody, opts ...retry.Option) tasks.TaskResult {
	op := retry.NewTaskOperation("VM create", append([]retry.Option{
		// PVE writes the new VM's config with "lock: create" before it forks the worker and keeps it when the fork
		// fails, so a retry would only find that config and take "already exists" for success.
		retry.WithRetryIf(func(err error) bool {
			return retry.IsTransientAPIError(err) && !retry.IsNoWorkerUPID(err)
		}),
		retry.WithAlreadyDoneCheck(retry.ErrorContains("already exists")),
	}, opts...)...)

	res := c.Tasks().DoTask(ctx, op,
		func() (*string, error) { return c.CreateVMAsync(ctx, d) },
	)
	if retry.IsNoWorkerUPID(res.Err()) {
		return tasks.TaskFailed(fmt.Errorf(
			"%w\nPVE left VM %d with a locked, empty config; to remove it, run as root on the node: qm unlock %d && qm destroy %d",
			res.Err(), d.VMID, d.VMID, d.VMID,
		))
	}

	return res
}

// CreateVMAsync creates a virtual machine asynchronously.
func (c *Client) CreateVMAsync(ctx context.Context, d *CreateRequestBody) (*string, error) {
	resBody := &CreateResponseBody{}

	err := c.DoRequest(ctx, http.MethodPost, c.basePath(), d, resBody)
	if err != nil {
		return nil, fmt.Errorf("error creating VM: %w", err)
	}

	if resBody.TaskID == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return resBody.TaskID, nil
}

// DeleteVM deletes a virtual machine.
func (c *Client) DeleteVM(ctx context.Context, purge bool, destroyUnreferencedDisks bool) tasks.TaskResult {
	// what the provider's processes know of the VM's agent goes with the VM
	_ = os.Remove(c.agentAnsweringFile())

	purgeValue := 0
	if purge {
		purgeValue = 1
	}

	destroyUnreferencedDisksValue := 0
	if destroyUnreferencedDisks {
		destroyUnreferencedDisksValue = 1
	}

	op := retry.NewTaskOperation("VM delete",
		retry.WithRetryIf(func(err error) bool {
			return retry.IsTransientAPIError(err) && !errors.Is(err, api.ErrResourceDoesNotExist)
		}),
	)

	return c.Tasks().DoTask(ctx, op, func() (*string, error) {
		resBody := &DeleteResponseBody{}
		path := fmt.Sprintf("?destroy-unreferenced-disks=%d&purge=%d", destroyUnreferencedDisksValue, purgeValue)

		err := c.DoRequest(ctx, http.MethodDelete, c.ExpandPath(path), nil, resBody)
		if err != nil {
			return nil, fmt.Errorf("error deleting VM: %w", err)
		}

		if resBody.TaskID == nil {
			return nil, api.ErrNoDataObjectInResponse
		}

		return resBody.TaskID, nil
	})
}

// OwnsDisk reports whether the disk's volume belongs to this VM. Volume names that don't follow the
// vm-<id>- convention (LINSTOR, linked clones on directory storage) are checked against the owner PVE
// reports for them in the storage content list.
func (c *Client) OwnsDisk(ctx context.Context, disk *CustomStorageDevice) (bool, error) {
	if disk.IsOwnedBy(c.VMID) {
		return true, nil
	}

	datastoreID, _, found := strings.Cut(disk.FileVolume, ":")
	if !found || disk.PathInDatastore() == nil {
		return false, nil
	}

	storageClient := &storage.Client{Client: c.Client, StorageName: datastoreID}

	images, err := storageClient.ListVMImages(ctx, c.VMID)
	if err != nil {
		return false, fmt.Errorf("failed to check the owner of volume %s: %w", disk.FileVolume, err)
	}

	for _, image := range images {
		if image.VolumeID == disk.FileVolume && image.VMID != nil && *image.VMID == c.VMID {
			return true, nil
		}
	}

	return false, nil
}

// GetVM retrieves a virtual machine.
func (c *Client) GetVM(ctx context.Context) (*GetResponseData, error) {
	resBody := &GetResponseBody{}

	err := c.DoRequest(ctx, http.MethodGet, c.ExpandPath("config"), nil, resBody)
	if err != nil {
		return nil, fmt.Errorf("error retrieving VM %d: %w", c.VMID, err)
	}

	if resBody.Data == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return resBody.Data, nil
}

// GetVMPendingConfig retrieves the virtual machine configuration with its current and pending values.
func (c *Client) GetVMPendingConfig(ctx context.Context) ([]PendingConfigItem, error) {
	resBody := &PendingConfigResponseBody{}

	err := c.DoRequest(ctx, http.MethodGet, c.ExpandPath("pending"), nil, resBody)
	if err != nil {
		return nil, fmt.Errorf("error retrieving pending configuration of VM %d: %w", c.VMID, err)
	}

	return resBody.Data, nil
}

// GetVMNetworkInterfacesFromAgent retrieves the network interfaces reported by the QEMU agent.
func (c *Client) GetVMNetworkInterfacesFromAgent(ctx context.Context) (*GetQEMUNetworkInterfacesResponseData, error) {
	resBody := &GetQEMUNetworkInterfacesResponseBody{}

	err := c.DoRequest(ctx, http.MethodGet, c.ExpandPath("agent/network-get-interfaces"), nil, resBody)
	if err != nil {
		return nil, fmt.Errorf("error retrieving VM network interfaces from agent: %w", err)
	}

	if resBody.Data == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return resBody.Data, nil
}

// GetFileFromAgent reads a file inside the guest using the QEMU agent.
func (c *Client) GetFileFromAgent(ctx context.Context, path string) (string, error) {
	resBody := &GetAgentFileReadResponseBody{}

	err := c.DoRequest(ctx, http.MethodGet, c.ExpandPath("agent/file-read"), &GetAgentFileReadRequestBody{File: path}, resBody)
	if err != nil {
		return "", fmt.Errorf("error reading %s from VM %d via agent: %w", path, c.VMID, err)
	}

	if resBody.Data == nil {
		return "", api.ErrNoDataObjectInResponse
	}

	if resBody.Data.Truncated != nil && bool(*resBody.Data.Truncated) {
		return "", fmt.Errorf("%s on VM %d is too large to read via agent", path, c.VMID)
	}

	return resBody.Data.Content, nil
}

// GetVMStatus retrieves the status for a virtual machine.
func (c *Client) GetVMStatus(ctx context.Context) (*GetStatusResponseData, error) {
	resBody := &GetStatusResponseBody{}

	err := c.DoRequest(ctx, http.MethodGet, c.ExpandPath("status/current"), nil, resBody)
	if err != nil {
		return nil, fmt.Errorf("error retrieving VM status: %w", err)
	}

	if resBody.Data == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return resBody.Data, nil
}

// MigrateVM migrates a virtual machine.
func (c *Client) MigrateVM(ctx context.Context, d *MigrateRequestBody) tasks.TaskResult {
	taskID, err := c.MigrateVMAsync(ctx, d)
	if err != nil {
		return tasks.TaskFailed(err)
	}

	return c.Tasks().WaitForTask(ctx, *taskID)
}

// MigrateVMAsync migrates a virtual machine asynchronously.
func (c *Client) MigrateVMAsync(ctx context.Context, d *MigrateRequestBody) (*string, error) {
	resBody := &MigrateResponseBody{}

	err := c.DoRequest(ctx, http.MethodPost, c.ExpandPath("migrate"), d, resBody)
	if err != nil {
		return nil, fmt.Errorf("error migrating VM: %w", err)
	}

	if resBody.Data == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return resBody.Data, nil
}

// MoveVMDisk moves a virtual machine disk.
func (c *Client) MoveVMDisk(ctx context.Context, d *MoveDiskRequestBody) tasks.TaskResult {
	taskID, err := c.MoveVMDiskAsync(ctx, d)
	if err != nil {
		if strings.Contains(err.Error(), "you can't move to the same storage with same format") {
			// if someone tries to move to the same storage, the move is considered to be successful
			return tasks.TaskOK()
		}

		return tasks.TaskFailed(err)
	}

	return c.Tasks().WaitForTask(ctx, *taskID)
}

// MoveVMDiskAsync moves a virtual machine disk asynchronously.
func (c *Client) MoveVMDiskAsync(ctx context.Context, d *MoveDiskRequestBody) (*string, error) {
	resBody := &MoveDiskResponseBody{}

	err := c.DoRequest(ctx, http.MethodPost, c.ExpandPath("move_disk"), d, resBody)
	if err != nil {
		return nil, fmt.Errorf("error moving VM disk: %w", err)
	}

	if resBody.Data == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return resBody.Data, nil
}

// ListVMs retrieves a list of virtual machines.
func (c *Client) ListVMs(ctx context.Context) ([]*ListResponseData, error) {
	resBody := &ListResponseBody{}

	err := c.DoRequest(ctx, http.MethodGet, c.basePath(), nil, resBody)
	if err != nil {
		return nil, fmt.Errorf("error retrieving VMs: %w", err)
	}

	if resBody.Data == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return resBody.Data, nil
}

// RebuildCloudInitDisk regenerates and changes cloud-init config drive.
func (c *Client) RebuildCloudInitDisk(ctx context.Context) error {
	err := c.DoRequest(ctx, http.MethodPut, c.ExpandPath("cloudinit"), nil, nil)
	if err != nil {
		return fmt.Errorf("error rebuilding cloud-init drive: %w", err)
	}

	return nil
}

// RebootVMAndWaitForRunning reboots a virtual machine and waits for it to be running.
func (c *Client) RebootVMAndWaitForRunning(ctx context.Context, rebootTimeoutSec int) tasks.TaskResult {
	// We add 3 seconds padding to the timeout to account for retries and delays down the callstack.
	ctx, cancel := context.WithTimeout(ctx, time.Duration(rebootTimeoutSec+3)*time.Second)
	defer cancel()

	result := c.RebootVM(
		ctx,
		&RebootRequestBody{
			Timeout: &rebootTimeoutSec,
		},
	)
	if result.Err() != nil {
		return result
	}

	if err := c.WaitForVMStatus(ctx, "running"); err != nil {
		return tasks.TaskFailedWithWarnings(err, result.Warnings())
	}

	return result
}

// RebootVM reboots a virtual machine.
func (c *Client) RebootVM(ctx context.Context, d *RebootRequestBody) tasks.TaskResult {
	taskID, err := c.RebootVMAsync(ctx, d)
	if err != nil {
		return tasks.TaskFailed(err)
	}

	return c.Tasks().WaitForTask(ctx, *taskID)
}

// RebootVMAsync reboots a virtual machine asynchronously.
func (c *Client) RebootVMAsync(ctx context.Context, d *RebootRequestBody) (*string, error) {
	resBody := &RebootResponseBody{}

	err := c.DoRequest(ctx, http.MethodPost, c.ExpandPath("status/reboot"), d, resBody)
	if err != nil {
		return nil, fmt.Errorf("error rebooting VM: %w", err)
	}

	if resBody.Data == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return resBody.Data, nil
}

// ResizeVMDisk resizes a virtual machine disk.
func (c *Client) ResizeVMDisk(ctx context.Context, d *ResizeDiskRequestBody) tasks.TaskResult {
	// Retry wraps the entire operation (dispatch + wait) because "does not exist"
	// errors can come from WaitForTask on NFS storage when a disk was just moved
	// and the storage needs time to sync.
	op := retry.NewAPICallOperation("VM disk resize",
		retry.WithAttempts(5),
		retry.WithRetryIf(func(err error) bool {
			// The size is absolute, so a resize that may have run can be sent again.
			return retry.IsNoWorkerUPID(err) || strings.Contains(err.Error(), "got timeout") ||
				strings.Contains(err.Error(), "does not exist") || api.GotNoAnswer(err)
		}),
	)

	var taskResult tasks.TaskResult

	if err := op.Do(ctx, func() error {
		taskID, err := c.ResizeVMDiskAsync(ctx, d)
		if err != nil {
			return err
		}

		taskResult = c.Tasks().WaitForTask(ctx, *taskID)

		return taskResult.Err()
	}); err != nil && taskResult.Err() == nil {
		return tasks.TaskFailed(err)
	}

	return taskResult
}

// ResizeVMDiskAsync resizes a virtual machine disk asynchronously.
func (c *Client) ResizeVMDiskAsync(ctx context.Context, d *ResizeDiskRequestBody) (*string, error) {
	resBody := &MoveDiskResponseBody{}

	err := c.DoRequest(ctx, http.MethodPut, c.ExpandPath("resize"), d, resBody)
	if err != nil {
		return nil, fmt.Errorf("error moving VM disk: %w", err)
	}

	if resBody.Data == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return resBody.Data, nil
}

// ShutdownVM shuts down a virtual machine.
func (c *Client) ShutdownVM(ctx context.Context, d *ShutdownRequestBody) tasks.TaskResult {
	taskID, err := c.ShutdownVMAsync(ctx, d)
	if err != nil {
		return tasks.TaskFailed(err)
	}

	return c.Tasks().WaitForTask(ctx, *taskID)
}

// ShutdownVMAsync shuts down a virtual machine asynchronously.
func (c *Client) ShutdownVMAsync(ctx context.Context, d *ShutdownRequestBody) (*string, error) {
	resBody := &ShutdownResponseBody{}

	err := c.DoRequest(ctx, http.MethodPost, c.ExpandPath("status/shutdown"), d, resBody)
	if err != nil {
		return nil, fmt.Errorf("error shutting down VM: %w", err)
	}

	if resBody.Data == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return resBody.Data, nil
}

// StartVM starts a virtual machine.
// The returned TaskResult carries any warnings from the task log, or an error if the dispatch or task fails.
func (c *Client) StartVM(ctx context.Context, timeoutSec int) tasks.TaskResult {
	// A start whose answer was lost may have run. PVE checks whether the VM runs inside the start's task, so the
	// task of a start sent again then fails "already running", which counts as started.
	op := retry.NewTaskOperation("VM start",
		retry.WithRetryIf(func(err error) bool {
			return retry.IsWorkerNotStarted(err) || api.GotNoAnswer(err)
		}),
		retry.WithResendIfNotStarted(retry.IsWorkerNotStarted),
		retry.WithAlreadyDoneTaskCheck(retry.ErrorContains(fmt.Sprintf("VM %d already running", c.VMID))),
	)

	return c.Tasks().DoTask(ctx, op,
		func() (*string, error) {
			taskID, alreadyRunning, err := c.startVM(ctx, timeoutSec)
			if err != nil {
				return nil, fmt.Errorf("error starting VM: %w", err)
			}

			if alreadyRunning {
				return nil, nil
			}

			if taskID == nil {
				return nil, api.ErrNoDataObjectInResponse
			}

			return taskID, nil
		},
		tasks.WithIgnoreStatus(599),
	)
}

// StartVMAsync starts a virtual machine asynchronously.
// Returns (nil, nil) if the VM is already running.
func (c *Client) StartVMAsync(ctx context.Context, timeoutSec int) (*string, error) {
	op := retry.NewAPICallOperation("VM start",
		retry.WithRetryIf(retry.IsWorkerNotStarted),
		retry.WithResendIfNotStarted(retry.IsWorkerNotStarted),
	)

	var (
		taskID         *string
		alreadyRunning bool
	)

	err := op.Do(ctx, func() error {
		var err error

		taskID, alreadyRunning, err = c.startVM(ctx, timeoutSec)

		return err
	})
	if err != nil {
		return nil, fmt.Errorf("error starting VM: %w", err)
	}

	if alreadyRunning {
		return nil, nil //nolint:nilnil // nil taskID means VM is already running, no task to wait for
	}

	if taskID == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return taskID, nil
}

// startVM sends one start request, and reports whether PVE answered that the VM is already running.
func (c *Client) startVM(ctx context.Context, timeoutSec int) (*string, bool, error) {
	reqBody := &StartRequestBody{
		TimeoutSeconds: &timeoutSec,
	}
	resBody := &StartResponseBody{}

	err := c.DoRequest(ctx, http.MethodPost, c.ExpandPath("status/start"), reqBody, resBody)
	if err != nil {
		if strings.Contains(err.Error(), "already running") {
			return nil, true, nil
		}

		return nil, false, err
	}

	return resBody.Data, false, nil
}

// StopVM stops a virtual machine.
func (c *Client) StopVM(ctx context.Context) tasks.TaskResult {
	taskID, err := c.StopVMAsync(ctx)
	if err != nil {
		return tasks.TaskFailed(err)
	}

	return c.Tasks().WaitForTask(ctx, *taskID)
}

// StopVMAsync stops a virtual machine asynchronously.
func (c *Client) StopVMAsync(ctx context.Context) (*string, error) {
	resBody := &StopResponseBody{}

	err := c.DoRequest(ctx, http.MethodPost, c.ExpandPath("status/stop"), nil, resBody)
	if err != nil {
		return nil, fmt.Errorf("error stopping VM: %w", err)
	}

	if resBody.Data == nil {
		return nil, api.ErrNoDataObjectInResponse
	}

	return resBody.Data, nil
}

// updateBackgroundDelay is how many seconds PVE waits for an update inside the request before it returns a task ID.
const updateBackgroundDelay = 5

type updateAsyncRequestBody struct {
	*UpdateRequestBody

	BackgroundDelay int    `url:"background_delay"`
	Digest          string `url:"digest,omitempty"`
}

// UpdateVM updates a virtual machine and waits for the update to finish. PVE runs the update at most once, however
// often it is sent; see configUpdate.
func (c *Client) UpdateVM(ctx context.Context, d *UpdateRequestBody) error {
	u, err := c.newConfigUpdate(ctx, d)
	if err != nil {
		return err
	}

	return u.run(ctx)
}

// UpdateVMAsync updates a virtual machine asynchronously. It returns no task ID when the update has already finished.
func (c *Client) UpdateVMAsync(ctx context.Context, d *UpdateRequestBody) (*string, error) {
	return c.updateVM(ctx, d, "")
}

// updateVM sends one copy of an update, which PVE refuses when the VM's config digest is not digest, if given.
func (c *Client) updateVM(ctx context.Context, d *UpdateRequestBody, digest string) (*string, error) {
	resBody := &UpdateAsyncResponseBody{}

	// Without the delay a quick update's worker exits during a later request and can break that request's own
	// worker start ("got no worker upid").
	reqBody := &updateAsyncRequestBody{UpdateRequestBody: d, BackgroundDelay: updateBackgroundDelay, Digest: digest}

	err := c.DoRequest(ctx, http.MethodPost, c.ExpandPath("config"), reqBody, resBody)
	if err != nil {
		return nil, fmt.Errorf("error updating VM: %w", err)
	}

	return resBody.Data, nil
}

// isAgentNotReadyError checks if an HTTP error indicates the agent is not ready yet.
// This includes HTTP 500 errors with messages like "QEMU guest agent is not running"
// which can occur with certain SCSI controller types (e.g., virtio-scsi-single),
// and "qmp command 'guest-ping' failed - got timeout" which occurs when the QMP socket
// is connected but the guest agent process hasn't fully initialized yet.
func isAgentNotReadyError(err error) bool {
	var httpError *api.HTTPError
	if !errors.As(err, &httpError) {
		return false
	}

	if httpError.Code == http.StatusBadRequest {
		return true
	}

	if httpError.Code == http.StatusInternalServerError {
		msg := strings.ToLower(httpError.Message)

		if strings.Contains(msg, "qemu guest agent") &&
			(strings.Contains(msg, "not running") ||
				strings.Contains(msg, "not available") ||
				strings.Contains(msg, "not ready")) {
			return true
		}

		if strings.Contains(msg, "got timeout") {
			return true
		}
	}

	return false
}

// WaitForAgentReady waits for the QEMU guest agent to become responsive by polling the agent/ping endpoint.
// This should be called before any operation that requires the guest agent (e.g., reboot via agent),
// because the agent may not be ready immediately after VM start — the guest OS needs time to boot
// and start the qemu-guest-agent service.
func (c *Client) WaitForAgentReady(ctx context.Context) error {
	op := retry.NewPollOperation("VM agent ready",
		retry.WithRetryIf(isAgentNotReadyError),
	)

	err := op.DoPoll(ctx, func() error {
		return c.DoRequest(ctx, http.MethodPost, c.ExpandPath("agent/ping"), nil, nil)
	})

	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return fmt.Errorf("timeout while waiting for the QEMU agent on VM %d to become ready", c.VMID)
	}

	if err != nil {
		return fmt.Errorf("error waiting for QEMU agent on VM %d: %w", c.VMID, err)
	}

	return nil
}

// WaitForNetworkInterfacesFromVMAgent waits for a virtual machine's QEMU agent to publish the network interfaces.
func (c *Client) WaitForNetworkInterfacesFromVMAgent(
	ctx context.Context,
	timeout time.Duration,
	waitForIPConfig *WaitForIPConfig, // configuration for which IP types to wait for (nil = wait for any global unicast)
) (*GetQEMUNetworkInterfacesResponseData, error) {
	if waitForIPConfig != nil && waitForIPConfig.Skip {
		// wait_for_ip.enabled = false: the caller disabled the agent IP lookup entirely.
		// Return a non-nil empty Result to honor the success contract (err == nil => Result != nil).
		return &GetQEMUNetworkInterfacesResponseData{
			Result: &[]GetQEMUNetworkInterfacesResponseResult{},
		}, nil
	}

	errNoIPsYet := errors.New("no ips yet")

	ctxWithTimeout, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ch := make(chan os.Signal, 1)

	signal.Notify(ch, os.Interrupt)
	defer signal.Stop(ch)

	go func() {
		select {
		case <-ch:
			const msg = "interrupted by signal"
			tflog.Warn(ctx, msg)
			cancel()
		case <-ctxWithTimeout.Done():
		}
	}()

	op := retry.NewPollOperation("VM network interfaces",
		retry.WithRetryIf(func(err error) bool {
			return isAgentNotReadyError(err) || errors.Is(err, errNoIPsYet)
		}),
	)

	cfg := WaitForIPConfig{}
	if waitForIPConfig != nil {
		cfg = *waitForIPConfig
	}

	var (
		result    *GetQEMUNetworkInterfacesResponseData
		rejected  []string
		guestSent bool
		statusErr error
		// qemu is the process the VM ran as when its status was read, 0 if the status did not say
		qemu int
		// asked is whether the agent got a question
		asked bool
	)

	err := op.DoPoll(ctxWithTimeout, func() error {
		if !guestSent {
			sent, pid, err := c.guestHasSent(ctxWithTimeout)
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				// a read the wait's own end cut off says nothing about the VM
				return errNoIPsYet
			}

			statusErr = err
			if err != nil {
				if httpError, ok := errors.AsType[*api.HTTPError](err); ok && httpError.Code == http.StatusForbidden {
					return err
				}

				return errNoIPsYet
			}

			if !sent {
				return errNoIPsYet
			}

			guestSent, qemu = true, pid
		}

		data, err := c.askAgentInTurn(ctxWithTimeout, qemu)
		asked = asked || !errors.Is(err, errAgentTurn)

		if err != nil {
			if httpError, ok := errors.AsType[*api.HTTPError](err); ok {
				if httpError.Code == http.StatusForbidden {
					return err
				}

				if isAgentNotReadyError(err) {
					return errNoIPsYet
				}
			}

			return errNoIPsYet
		}

		if data == nil || data.Result == nil {
			return errNoIPsYet
		}

		ifaces := map[string][]string{}

		for _, nic := range *data.Result {
			if nic.IPAddresses != nil {
				for _, addr := range *nic.IPAddresses {
					ifaces[nic.Name] = append(ifaces[nic.Name], addr.Address)
				}
			}
		}

		match := cfg.Filter.Match(ifaces)
		rejected = match.Rejected

		if !match.Satisfied(cfg.IPv4, cfg.IPv6) {
			return errNoIPsYet
		}

		result = data

		return nil
	})

	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		unasked := ""

		switch {
		case guestSent && asked:
		case guestSent:
			unasked = ": " + errAgentTurn.Error() + ", so its agent was not asked"
		case statusErr != nil:
			unasked = fmt.Sprintf(": its status could not be read, so its agent was not asked: %v", statusErr)
		default:
			unasked = ": the guest has sent nothing on its network devices, so its agent was not asked"
		}

		return nil, fmt.Errorf(
			"timeout while waiting for the QEMU agent on VM \"%d\" to publish the network interfaces%s%s",
			c.VMID, unasked, ip.RejectedSuffix(rejected),
		)
	}

	if err != nil {
		return nil, fmt.Errorf("error waiting for VM network interfaces: %w", err)
	}

	return result, nil
}

// guestHasSent tells whether the guest has sent anything through its network devices, read from the VM's status,
// which Proxmox takes from the host without the agent. Until then the guest's network is not up and neither is its
// agent, and each question to the agent holds one of the node's API workers for the 3 seconds Proxmox waits on its
// ping. A VM with no network device on the host has nothing to read, and the agent is asked at once. The second
// result is the process the VM runs as, 0 if the status does not say.
func (c *Client) guestHasSent(ctx context.Context) (bool, int, error) {
	status, err := c.GetVMStatus(ctx)
	if err != nil {
		return false, 0, err
	}

	pid := 0
	if status.PID != nil {
		pid = *status.PID
	}

	if len(status.NICs) == 0 {
		return true, pid, nil
	}

	return status.NetOut != nil && *status.NetOut > 0, pid, nil
}

// Proxmox pings an agent for 3 seconds before it says that it is not running, and holds one of the node's API
// workers for that time. A node has three. So the processes of this provider that one user runs on one machine have
// at most one question open per node to an agent that is not answering: an agent is asked in the node's turn, unless
// it answered its last question to the VM's present QEMU process. A VM that was started again, or another VM on the
// same VMID, runs as another process, and its agent is asked in turn.
//
// Both are files in agentStateDir, because every operation on a resource may run in a provider process of its own:
// the turn is a lock on the node's file, which ends with its holder, and an agent that answers is a file of its VM
// that holds the QEMU process. Where the files cannot be used, the agents are asked without a turn.

// agentStateDir is the directory of those files, the user's alone (ownAgentStateDir).
//
//nolint:gochecknoglobals // tests keep their files apart
var agentStateDir = filepath.Join(os.TempDir(), "terraform-provider-proxmox-agents-"+strconv.Itoa(os.Geteuid()))

// agentTurnPoll is how often a wait looks whether the node's turn is free.
const agentTurnPoll = 100 * time.Millisecond

// errAgentTurn is the end of a wait whose turn to ask had not come.
var errAgentTurn = errors.New("the node's turn to ask the agent did not come")

// agentAnsweringFile is the file of the VM's answering agent. A VMID is one VM in a Proxmox cluster, on whichever
// node it runs.
func (c *Client) agentAnsweringFile() string {
	return filepath.Join(agentStateDir, strconv.Itoa(c.VMID)+".answering")
}

// agentTurnWarned is whether this process has said why it asks without a turn.
//
//nolint:gochecknoglobals // once per process
var agentTurnWarned sync.Once

// noAgentTurn says, in the log and once, why the agents are asked without a turn. A system without a turn says
// nothing: it never has one.
func noAgentTurn(ctx context.Context, err error) {
	if errors.Is(err, errors.ErrUnsupported) {
		return
	}

	agentTurnWarned.Do(func() {
		tflog.Warn(ctx, "the QEMU agents are asked without a turn per node", map[string]any{"error": err.Error()})
	})
}

// takeAgentTurn waits for the node's turn and returns what gives it back. Its only error is errAgentTurn, when ctx
// ends first. A turn that cannot be taken is no turn: the agent is asked as if it had come.
func (c *Client) takeAgentTurn(ctx context.Context) (func(), error) {
	noTurn := func() {}

	file, err := os.OpenFile(filepath.Join(agentStateDir, url.PathEscape(c.basePath())+".turn"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		noAgentTurn(ctx, err)
		return noTurn, nil
	}

	for {
		held, err := lockTurn(file)
		if err != nil {
			noAgentTurn(ctx, err)
		}

		if held || err != nil {
			return func() { _ = file.Close() }, nil //nolint:nilerr // a turn that cannot be taken is no turn
		}

		select {
		case <-ctx.Done():
			_ = file.Close()
			return noTurn, fmt.Errorf("%w: %w", errAgentTurn, ctx.Err())
		case <-time.After(agentTurnPoll):
		}
	}
}

// askAgentInTurn asks the VM's agent for its network interfaces, in the node's turn unless it answered its last
// question to qemu, the process the VM runs as (0 if not known: in turn). A caller whose context ends while it
// waits for the turn does not ask, and gets errAgentTurn.
func (c *Client) askAgentInTurn(ctx context.Context, qemu int) (*GetQEMUNetworkInterfacesResponseData, error) {
	if err := ownAgentStateDir(agentStateDir); err != nil {
		noAgentTurn(ctx, err)
		return c.GetVMNetworkInterfacesFromAgent(ctx)
	}

	answering := c.agentAnsweringFile()

	if last, err := os.ReadFile(answering); qemu == 0 || err != nil || string(last) != strconv.Itoa(qemu) {
		giveBack, err := c.takeAgentTurn(ctx)
		if err != nil {
			return nil, fmt.Errorf("VM %d: %w", c.VMID, err)
		}

		defer giveBack()
	}

	data, err := c.GetVMNetworkInterfacesFromAgent(ctx)
	if err != nil {
		_ = os.Remove(answering)
		return nil, err
	}

	if err := os.WriteFile(answering, []byte(strconv.Itoa(qemu)), 0o600); err != nil {
		// not written: the agent is asked in turn again
		tflog.Debug(ctx, "the QEMU agent's answer was not noted", map[string]any{"error": err.Error()})
	}

	return data, nil
}

// WaitForVMConfigUnlock waits for a virtual machine configuration to become unlocked.
func (c *Client) WaitForVMConfigUnlock(ctx context.Context, ignoreErrorResponse bool) error {
	stillLocked := errors.New("still locked")

	op := retry.NewPollOperation("VM config unlock",
		retry.WithRetryIf(func(err error) bool {
			return errors.Is(err, stillLocked) || ignoreErrorResponse
		}),
	)

	err := op.DoPoll(ctx, func() error {
		data, err := c.GetVMStatus(ctx)
		if err != nil {
			return err
		}

		if data.Lock != nil && *data.Lock != "" {
			return stillLocked
		}

		return nil
	})

	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("timeout while waiting for VM %d configuration to become unlocked", c.VMID)
	}

	if err != nil && !ignoreErrorResponse {
		return fmt.Errorf("error waiting for VM %d configuration to become unlocked: %w", c.VMID, err)
	}

	return nil
}

// WaitForVMStatus waits for a virtual machine to reach a specific status.
func (c *Client) WaitForVMStatus(ctx context.Context, status string) error {
	status = strings.ToLower(status)
	unexpectedStatus := fmt.Errorf("unexpected status %q", status)

	op := retry.NewPollOperation("VM status",
		retry.WithRetryIf(func(err error) bool {
			return errors.Is(err, unexpectedStatus)
		}),
	)

	err := op.DoPoll(ctx, func() error {
		data, err := c.GetVMStatus(ctx)
		if err != nil {
			return err
		}

		if data.Status != status {
			return unexpectedStatus
		}

		return nil
	})

	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("timeout while waiting for VM %d to enter the status %q", c.VMID, status)
	}

	if err != nil {
		return fmt.Errorf("error waiting for VM %d to enter the status %q: %w", c.VMID, status, err)
	}

	return nil
}
