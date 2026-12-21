/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package vms

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
)

// bootPlan is how a VM boots: its guest sends its first bytes at sendsAt and its agent answers from agentAt.
type bootPlan struct {
	// sendsAt is when the guest has sent something, unless it never does.
	sendsAt    time.Duration
	neverSends bool
	agentAt    time.Duration
	// noNICs is a VM with no network device on the host.
	noNICs bool
	// statusErrs are the answers of the first status reads, nil for a status.
	statusErrs []error
	// statusTakes is how long each status read takes, and lateAnswers whether a read the wait
	// stops waiting for still answers when it is done.
	statusTakes time.Duration
	lateAnswers bool
}

// fakeBootingVM is a VM booting by its plan.
type fakeBootingVM struct {
	bootPlan

	t     *testing.T
	start time.Time

	mu          sync.Mutex
	statusReads int
	// asked is when each agent question was asked.
	asked []time.Duration
}

var _ api.Client = (*fakeBootingVM)(nil)

func (f *fakeBootingVM) ExpandPath(path string) string { return "nodes/pve/" + path }

func (f *fakeBootingVM) IsRoot(context.Context) bool { return false }

func (f *fakeBootingVM) IsRootTicket(context.Context) bool { return false }

func (f *fakeBootingVM) HTTP() *http.Client { return nil }

func (f *fakeBootingVM) DoRequest(ctx context.Context, method, path string, _, resBody any) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	now := time.Since(f.start)

	switch {
	case method == http.MethodGet && path == "nodes/pve/qemu/100/status/current":
		f.statusReads++

		if f.lateAnswers {
			time.Sleep(f.statusTakes)
		} else {
			select {
			case <-ctx.Done():
				return fmt.Errorf("status read: %w", ctx.Err())
			case <-time.After(f.statusTakes):
			}
		}

		now = time.Since(f.start)
		if f.statusReads <= len(f.statusErrs) && f.statusErrs[f.statusReads-1] != nil {
			return f.statusErrs[f.statusReads-1]
		}

		var sent int64
		if !f.neverSends && now >= f.sendsAt {
			sent = 1514
		}

		status := map[string]any{"status": "running", "netout": sent}
		if !f.noNICs {
			status["nics"] = map[string]any{"tap100i0": map[string]any{"netin": 0, "netout": sent}}
		}

		return reply(resBody, status)
	case method == http.MethodGet && path == "nodes/pve/qemu/100/agent/network-get-interfaces":
		f.asked = append(f.asked, now)

		if now < f.agentAt {
			// Proxmox pings the agent for 3 seconds before it answers that it is not running
			time.Sleep(3 * time.Second)

			return &api.HTTPError{Code: http.StatusInternalServerError, Message: "QEMU guest agent is not running"}
		}

		return reply(resBody, map[string]any{"result": []map[string]any{{
			"name":             "eth0",
			"hardware-address": "bc:24:11:00:00:01",
			"ip-addresses":     []map[string]any{{"ip-address": "10.200.11.10", "ip-address-type": "ipv4", "prefix": 24}},
		}}})
	}

	f.t.Errorf("unexpected request %s %s", method, path)

	return &api.HTTPError{Code: http.StatusNotImplemented, Message: "not implemented"}
}

func TestWaitForNetworkInterfacesAsksTheAgentOnceTheGuestHasSent(t *testing.T) {
	t.Parallel()

	// signal.Notify starts its watcher once per process: started inside a bubble, it would outlive it
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt)
	signal.Stop(ch)

	statusRefused := &api.HTTPError{Code: http.StatusForbidden, Message: "Permission check failed"}
	nodeBusy := &api.HTTPError{Code: 596, Message: "Connection timed out"}

	tests := []struct {
		name string
		vm   bootPlan
		// wantErr is what the error says, empty for an address.
		wantErr string
		// wantFirstAsked is when the agent is first asked, and wantAsked how many times; 0 for never.
		wantFirstAsked time.Duration
		wantAsked      int
		// wantStatusReads is how many times the status is read; 0 for not counted.
		wantStatusReads int
	}{
		{
			name:            "a booting guest's agent is not asked before the guest has sent anything",
			vm:              bootPlan{sendsAt: 15 * time.Second, agentAt: 17 * time.Second},
			wantFirstAsked:  15 * time.Second,
			wantAsked:       2,
			wantStatusReads: 16,
		},
		{
			name:            "a running guest's agent is asked at once, after one status read",
			vm:              bootPlan{},
			wantAsked:       1,
			wantStatusReads: 1,
		},
		{
			name:            "the status is read until the guest has sent, never again after that",
			vm:              bootPlan{sendsAt: 2 * time.Second, agentAt: 12 * time.Second},
			wantFirstAsked:  2 * time.Second,
			wantAsked:       4,
			wantStatusReads: 3,
		},
		{
			name:            "a VM with no network device on the host has its agent asked at once",
			vm:              bootPlan{noNICs: true, neverSends: true, agentAt: 5 * time.Second},
			wantAsked:       3,
			wantStatusReads: 1,
		},
		{
			name:            "a status read the node fails is read again, and the agent is not asked meanwhile",
			vm:              bootPlan{statusErrs: []error{nodeBusy, nodeBusy}},
			wantFirstAsked:  2 * time.Second,
			wantAsked:       1,
			wantStatusReads: 3,
		},
		{
			name:            "a status the API refuses ends the wait",
			vm:              bootPlan{statusErrs: []error{statusRefused}},
			wantErr:         "Permission check failed",
			wantStatusReads: 1,
		},
		{
			name:    "a status that cannot be read until the timeout ends the wait without the agent asked",
			vm:      bootPlan{statusErrs: slices.Repeat([]error{nodeBusy}, 200)},
			wantErr: "its status could not be read, so its agent was not asked: error retrieving VM status: received an HTTP 596 response - Reason: Connection timed out",
		},
		{
			name:    "a status read the timeout cuts off does not change why the agent was not asked",
			vm:      bootPlan{neverSends: true, statusTakes: 13 * time.Second},
			wantErr: "the guest has sent nothing on its network devices, so its agent was not asked",
		},
		{
			name: "a refused status read that answers after the timeout still ends the wait as refused",
			vm: bootPlan{
				neverSends: true, statusTakes: 13 * time.Second, lateAnswers: true,
				statusErrs: append(make([]error, 8), statusRefused),
			},
			wantErr:         "Permission check failed",
			wantStatusReads: 9,
		},
		{
			name:    "a guest that never sends anything times out without its agent asked",
			vm:      bootPlan{neverSends: true},
			wantErr: "the guest has sent nothing on its network devices, so its agent was not asked",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				vm := &fakeBootingVM{bootPlan: tt.vm, t: t, start: time.Now()}

				c := &Client{Client: vm, VMID: 100}
				data, err := c.WaitForNetworkInterfacesFromVMAgent(t.Context(), 120*time.Second, &WaitForIPConfig{IPv4: true})

				if tt.wantErr != "" {
					require.Error(t, err)
					assert.Contains(t, err.Error(), tt.wantErr)
				} else {
					require.NoError(t, err)
					require.NotNil(t, data.Result)
					assert.Equal(t, "10.200.11.10", (*(*data.Result)[0].IPAddresses)[0].Address)
				}

				vm.mu.Lock()
				defer vm.mu.Unlock()

				assert.Len(t, vm.asked, tt.wantAsked, "agent questions, asked at %v", vm.asked)

				if tt.wantAsked > 0 && len(vm.asked) > 0 {
					assert.Equal(t, tt.wantFirstAsked, vm.asked[0], "first agent question")
				}

				if tt.wantStatusReads > 0 {
					assert.Equal(t, tt.wantStatusReads, vm.statusReads, "status reads")
				}
			})
		})
	}
}
