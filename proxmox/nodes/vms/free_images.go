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
	"time"

	retrylib "github.com/avast/retry-go/v5"

	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
	"github.com/bpg/terraform-provider-proxmox/proxmox/nodes/storage"
	"github.com/bpg/terraform-provider-proxmox/proxmox/retry"
)

// FreeImages removes the disk images that PVE lists as owned by the VM on the given datastores and that free selects,
// and returns once a listing shows none of them. A removal that times out on the storage's lock, or that no node
// answered, is tried again until ctx ends; any other failed removal, and a failed listing, end it.
//
// PVE removes a disk image under its storage's lock. When it times out on that lock while destroying a VM or deleting
// a drive from its config, it only warns and keeps going: the task ends OK and the image stays on the storage, where
// it fails every later creation of the same image ("disk image ... already exists"), also for a VM given the VMID
// later. A removal through the storage's content API fails instead, so it can be tried again. Call it while the VM
// exists: its config holds the VMID, so the images listed as the VM's can be no other VM's.
func (c *Client) FreeImages(
	ctx context.Context,
	datastoreIDs []string,
	free func(image *storage.DatastoreFileListResponseData) bool,
) error {
	if len(datastoreIDs) == 0 {
		return nil
	}

	// lastErr is the pass's last removal error; stillListed why the last listing ended its pass, nil after one that
	// found nothing to remove.
	var lastErr, stillListed error

	err := retrylib.New(
		retrylib.Context(ctx),
		retrylib.UntilSucceeded(),
		retrylib.DelayType(retrylib.FixedDelay),
		retrylib.Delay(time.Second),
		retrylib.LastErrorOnly(true),
	).Do(func() error {
		left := 0
		lastErr = nil

		for _, datastoreID := range datastoreIDs {
			storageClient := &storage.Client{Client: c.Client, StorageName: datastoreID}

			// The listing retries what it can on its own: what it gives up on, a pass does not get past.
			images, err := storageClient.ListVMImages(ctx, c.VMID)
			if err != nil {
				return retrylib.Unrecoverable(
					fmt.Errorf("failed to list the disk images of VM %d on datastore %s: %w", c.VMID, datastoreID, err),
				)
			}

			for _, image := range images {
				if image.VMID == nil || *image.VMID != c.VMID || !free(image) {
					continue
				}

				left++

				// Whether it went, the next listing says.
				if err := storageClient.DeleteDatastoreFile(ctx, image.VolumeID).Err(); err != nil {
					if !removalCanBeRetried(err) {
						return retrylib.Unrecoverable(fmt.Errorf("failed to remove disk image %s of VM %d: %w", image.VolumeID, c.VMID, err))
					}

					lastErr = err
				}
			}
		}

		stillListed = nil

		if left > 0 {
			if lastErr != nil {
				stillListed = fmt.Errorf("%d disk images of VM %d still listed, last removal error: %w", left, c.VMID, lastErr)
			} else {
				stillListed = fmt.Errorf("%d disk images of VM %d still listed", left, c.VMID)
			}

			return stillListed
		}

		return nil
	})
	if err != nil {
		// A context that ended says nothing about the images: the last listing does.
		if stillListed != nil && ctx.Err() != nil {
			return fmt.Errorf("failed to remove the disk images of VM %d before %w: %w", c.VMID, context.Cause(ctx), stillListed)
		}

		return fmt.Errorf("failed to remove the disk images of VM %d: %w", c.VMID, err)
	}

	return nil
}

// removalCanBeRetried reports whether a failed removal can go another time: PVE timed out on the storage's lock, no
// node answered, or the image is already gone.
func removalCanBeRetried(err error) bool {
	if retry.IsLockTimeout(err) || errors.Is(err, api.ErrResourceDoesNotExist) {
		return true
	}

	if _, ok := errors.AsType[*url.Error](err); ok {
		return true
	}

	target, ok := errors.AsType[*api.HTTPError](err)

	return ok && target.Code > http.StatusInternalServerError
}

// IsPermissionRefused reports whether err is PVE refusing a request for want of a privilege.
func IsPermissionRefused(err error) bool {
	target, ok := errors.AsType[*api.HTTPError](err)

	return ok && target.Code == http.StatusForbidden
}
