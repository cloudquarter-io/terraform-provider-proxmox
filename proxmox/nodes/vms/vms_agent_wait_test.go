/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package vms

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	// silentFrom is when a guest's agent stops answering again, unless it never does.
	silentFrom time.Duration
	// pid is the QEMU process the VM runs as; noPID is a status that does not say.
	pid   int
	noPID bool
	// agentRefuses is an agent question the API refuses.
	agentRefuses bool
}

// agentTurnHolder is set, to the directory of the agents' files, in the process that holds a turn for
// TestAgentTurnIsTheMachinesNotTheProcesss.
const agentTurnHolder = "AGENT_TURN_HOLDER"

// TestMain keeps the files of the agents' turns of this run apart from those of any other.
func TestMain(m *testing.M) {
	if dir := os.Getenv(agentTurnHolder); dir != "" {
		agentStateDir = dir

		os.Exit(m.Run())
	}

	dir, err := os.MkdirTemp("", "agents")
	if err != nil {
		panic(err)
	}

	agentStateDir = dir
	code := m.Run()
	_ = os.RemoveAll(dir)

	os.Exit(code)
}

// TestAgentTurnIsTheMachinesNotTheProcesss: every operation on a resource may run in a provider process of its own.
// A turn another process holds is waited for, and is free again when that process ends, however it ends.
func TestAgentTurnIsTheMachinesNotTheProcesss(t *testing.T) {
	t.Parallel()

	const node = "TestAgentTurnIsTheMachinesNotTheProcesss"

	if os.Getenv(agentTurnHolder) != "" {
		// the other process: takes the turn, says so, and holds it until it is killed
		c := &Client{Client: &fakeBootingVM{node: &fakeAgentNode{name: node}}, VMID: 100}

		giveBack, err := c.takeAgentTurn(t.Context())
		require.NoError(t, err)

		_, err = os.Stdout.WriteString("holds the turn\n")
		require.NoError(t, err)

		time.Sleep(time.Minute)
		giveBack()

		return
	}

	holder := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestAgentTurnIsTheMachinesNotTheProcesss$")

	holder.Env = append(os.Environ(), agentTurnHolder+"="+agentStateDir)

	out, err := holder.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, holder.Start())

	line, err := bufio.NewReader(out).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "holds the turn\n", line)

	c := &Client{Client: &fakeBootingVM{node: &fakeAgentNode{name: node}}, VMID: 200}

	waited, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()

	_, err = c.takeAgentTurn(waited)
	require.ErrorIs(t, err, errAgentTurn, "the turn another process holds was taken")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	require.NoError(t, holder.Process.Kill())
	require.Error(t, holder.Wait(), "the holder was killed")

	free, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	giveBack, err := c.takeAgentTurn(free)
	require.NoError(t, err, "the turn of a process that ended is still held")
	giveBack()
}

// agentQuestion is one question to an agent that was not answering: Proxmox held a worker of the node from..to.
type agentQuestion struct {
	vm       *fakeBootingVM
	from, to time.Time
}

// fakeAgentNode is what a Proxmox node saw of the agents of its VMs that were not answering.
type fakeAgentNode struct {
	name string
	// id tells the node's VMs from those of the other nodes of this run: a VMID is one VM.
	id int64

	mu      sync.Mutex
	open    int
	maxOpen int
	refused []agentQuestion
}

// agentNodes counts the nodes of this run.
var agentNodes atomic.Int64 //nolint:gochecknoglobals

// newAgentNode is a node no other test has, and no earlier run of this one: what the provider's processes know of
// a node's agents is kept by the node's name.
func newAgentNode(t *testing.T) *fakeAgentNode {
	t.Helper()

	id := agentNodes.Add(1)

	return &fakeAgentNode{name: fmt.Sprintf("node-%d", id), id: id}
}

// vmid is the VMID of the node's n-th VM.
func (n *fakeAgentNode) vmid(nth int) int {
	return int(n.id)*1000 + nth
}

func (n *fakeAgentNode) refuse(vm *fakeBootingVM) {
	from := time.Now()

	n.mu.Lock()
	n.open++
	n.maxOpen = max(n.maxOpen, n.open)
	n.mu.Unlock()

	// Proxmox pings the agent for 3 seconds before it answers that it is not running
	time.Sleep(3 * time.Second)

	n.mu.Lock()
	n.open--
	n.refused = append(n.refused, agentQuestion{vm: vm, from: from, to: time.Now()})
	n.mu.Unlock()
}

// fakeBootingVM is a VM booting by its plan.
type fakeBootingVM struct {
	bootPlan

	t     *testing.T
	start time.Time
	// node is the node the VM is on. Each test has nodes of its own: a node's turn is the process's.
	node *fakeAgentNode

	mu          sync.Mutex
	statusReads int
	// asked is when each agent question was asked.
	asked []time.Duration
}

var _ api.Client = (*fakeBootingVM)(nil)

func (f *fakeBootingVM) ExpandPath(path string) string { return "nodes/" + f.node.name + "/" + path }

func (f *fakeBootingVM) IsRoot(context.Context) bool { return false }

func (f *fakeBootingVM) IsRootTicket(context.Context) bool { return false }

func (f *fakeBootingVM) HTTP() *http.Client { return nil }

func (f *fakeBootingVM) DoRequest(ctx context.Context, method, path string, _, resBody any) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	now := time.Since(f.start)

	switch {
	case method == http.MethodGet && strings.HasSuffix(path, "/status/current"):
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
		if !f.noPID {
			status["pid"] = 4000 + f.pid
		}

		if !f.noNICs {
			status["nics"] = map[string]any{"tap100i0": map[string]any{"netin": 0, "netout": sent}}
		}

		return reply(resBody, status)
	case method == http.MethodGet && strings.HasSuffix(path, "/agent/network-get-interfaces"):
		f.asked = append(f.asked, now)

		if f.agentRefuses {
			return &api.HTTPError{Code: http.StatusForbidden, Message: "Permission check failed"}
		}

		if now < f.agentAt || (f.silentFrom > 0 && now >= f.silentFrom) {
			f.node.refuse(f)

			return &api.HTTPError{Code: http.StatusInternalServerError, Message: "QEMU guest agent is not running"}
		}

		return reply(resBody, map[string]any{"result": []map[string]any{{
			"name":             "eth0",
			"hardware-address": "bc:24:11:00:00:01",
			"ip-addresses":     []map[string]any{{"ip-address": "10.200.11.10", "ip-address-type": "ipv4", "prefix": 24}},
		}}})
	}

	if method == http.MethodDelete {
		return api.ErrResourceDoesNotExist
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
			name:            "an agent question the API refuses ends the wait",
			vm:              bootPlan{agentRefuses: true},
			wantErr:         "Permission check failed",
			wantAsked:       1,
			wantStatusReads: 1,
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
				vm := &fakeBootingVM{bootPlan: tt.vm, t: t, start: time.Now(), node: newAgentNode(t)}

				c := &Client{Client: vm, VMID: vm.node.vmid(100)}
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

// address waits for the address of the node's VM vmid as the VM resource does, and returns when the wait ended and
// its error.
func (f *fakeBootingVM) address(t *testing.T, vmid int, timeout time.Duration) (time.Duration, error) {
	t.Helper()

	c := &Client{Client: f, VMID: f.node.vmid(vmid)}
	_, err := c.WaitForNetworkInterfacesFromVMAgent(t.Context(), timeout, &WaitForIPConfig{IPv4: true})

	return time.Since(f.start), err
}

func TestWaitForNetworkInterfacesAsksOneSilentAgentAtATimePerNode(t *testing.T) {
	t.Parallel()

	// signal.Notify starts its watcher once per process: started inside a bubble, it would outlive it
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt)
	signal.Stop(ch)

	// boot starts the wait for the address of each VM of plans on node, all at once, and returns a function that
	// waits for the waits and gives when each ended and how.
	type ended struct {
		at  time.Duration
		err error
	}

	boot := func(t *testing.T, node *fakeAgentNode, firstVMID int, timeout time.Duration, plans ...bootPlan) func() []ended {
		t.Helper()

		vms := make([]*fakeBootingVM, len(plans))
		ends := make([]ended, len(plans))

		var wg sync.WaitGroup

		for i, plan := range plans {
			vms[i] = &fakeBootingVM{bootPlan: plan, t: t, start: time.Now(), node: node}

			wg.Go(func() {
				ends[i].at, ends[i].err = vms[i].address(t, firstVMID+i, timeout)
			})
		}

		return func() []ended {
			wg.Wait()
			return ends
		}
	}

	t.Run("VMs that boot together on a node hold one of its workers, and each gets its address", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			node := newAgentNode(t)

			plans := make([]bootPlan, 10)
			for i := range plans {
				plans[i] = bootPlan{agentAt: 20*time.Second + time.Duration(i)*5*time.Second}
			}

			wait := boot(t, node, 100, 120*time.Second, plans...)

			for i, end := range wait() {
				require.NoError(t, end.err, "VM %d", i)
			}

			assert.Equal(t, 1, node.maxOpen, "questions open at one time to agents that were not answering")
		})
	})

	t.Run("an agent that answers is asked at once, whoever has the turn", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			node := newAgentNode(t)

			running := &fakeBootingVM{t: t, start: time.Now(), node: node}
			_, err := running.address(t, 100, 120*time.Second)
			require.NoError(t, err)

			wait := boot(t, node, 200, 20*time.Second, slices.Repeat([]bootPlan{{agentAt: time.Hour}}, 5)...)

			// one second into a question to a silent agent
			time.Sleep(time.Second)

			at, err := running.address(t, 100, 120*time.Second)
			require.NoError(t, err)
			assert.Equal(t, time.Second, at, "the running VM's address")

			wait()
		})
	})

	t.Run("a node's turn is its own", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			busy, other := newAgentNode(t), newAgentNode(t)

			wait := boot(t, busy, 100, 20*time.Second, slices.Repeat([]bootPlan{{agentAt: time.Hour}}, 5)...)

			time.Sleep(time.Second)

			// a VM this process has not asked before, on another node
			vm := &fakeBootingVM{t: t, start: time.Now(), node: other}
			at, err := vm.address(t, 100, 120*time.Second)
			require.NoError(t, err)
			assert.Zero(t, at, "the address of the VM on the other node")

			wait()
		})
	})

	t.Run("an agent that stops answering is asked in the node's turn again", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			node := newAgentNode(t)

			stops := &fakeBootingVM{bootPlan: bootPlan{silentFrom: 10 * time.Second}, t: t, start: time.Now(), node: node}
			_, err := stops.address(t, 100, 120*time.Second)
			require.NoError(t, err)

			time.Sleep(10 * time.Second)

			// one other silent agent: with more, the turn could go by the stopped one for the whole wait
			wait := boot(t, node, 200, 60*time.Second, bootPlan{agentAt: time.Hour})
			_, err = stops.address(t, 100, 60*time.Second)
			require.Error(t, err)
			wait()

			// its first question after it stopped is asked at once: until then it was an agent that answers
			var own []agentQuestion

			for _, q := range node.refused {
				if q.vm == stops {
					own = append(own, q)
				}
			}

			require.Greater(t, len(own), 1, "questions to the agent that stopped answering")

			for _, q := range own[1:] {
				for _, o := range node.refused {
					if o.vm != stops && o.from.Before(q.to) && q.from.Before(o.to) {
						t.Errorf("a question to the stopped agent, open for %v, was open with another from %v into it",
							q.to.Sub(q.from), o.from.Sub(q.from))
					}
				}
			}
		})
	})

	// asksAtOnce tells whether a wait for vm's address, started one second into a question to a silent agent of
	// the same node, got it at once.
	asksAtOnce := func(t *testing.T, node *fakeAgentNode, vm *fakeBootingVM) bool {
		t.Helper()

		wait := boot(t, node, 200, 20*time.Second, slices.Repeat([]bootPlan{{agentAt: time.Hour}}, 5)...)
		defer wait()

		time.Sleep(time.Second)

		before := time.Since(vm.start)
		at, err := vm.address(t, 100, 120*time.Second)
		require.NoError(t, err)

		return at == before
	}

	t.Run("a VM started again is another QEMU process, and its agent is asked in turn", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			node := newAgentNode(t)

			vm := &fakeBootingVM{t: t, start: time.Now(), node: node}
			_, err := vm.address(t, 100, 120*time.Second)
			require.NoError(t, err)

			again := &fakeBootingVM{bootPlan: bootPlan{pid: 1}, t: t, start: time.Now(), node: node}
			assert.False(t, asksAtOnce(t, node, again), "the agent of the VM started again was asked out of turn")
		})
	})

	t.Run("a status that does not say the VM's process leaves its agent in turn", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			node := newAgentNode(t)

			vm := &fakeBootingVM{bootPlan: bootPlan{noPID: true}, t: t, start: time.Now(), node: node}
			_, err := vm.address(t, 100, 120*time.Second)
			require.NoError(t, err)

			assert.False(t, asksAtOnce(t, node, vm), "an agent was asked out of turn for a VM whose process is not known")
		})
	})

	t.Run("a wait that ends before its turn comes has not asked", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			node := newAgentNode(t)

			wait := boot(t, node, 100, 20*time.Second, bootPlan{agentAt: time.Hour})

			// half a second into the other VM's question, which takes 3 s
			time.Sleep(500 * time.Millisecond)

			late := &fakeBootingVM{t: t, start: time.Now(), node: node}
			at, err := late.address(t, 200, 2*time.Second)
			require.Error(t, err)
			assert.Contains(t, err.Error(), fmt.Sprintf("timeout while waiting for the QEMU agent on VM \"%d\" to publish the network interfaces", node.vmid(200))+
				": the node's turn to ask the agent did not come, so its agent was not asked")
			assert.Equal(t, 2*time.Second, at)
			assert.Empty(t, late.asked, "questions to the agent of the VM whose wait ended")

			wait()
		})
	})
}

// TestAgentStateDirIsTheUsersAlone: the files of the agents are kept only in a directory no one else can use.
func TestAgentStateDirIsTheUsersAlone(t *testing.T) {
	t.Parallel()

	parent := t.TempDir()

	made := filepath.Join(parent, "made")
	require.NoError(t, ownAgentStateDir(made))

	info, err := os.Stat(made)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o700), info.Mode().Perm(), "the directory it makes")
	require.NoError(t, ownAgentStateDir(made), "the directory it made, the second time")

	open := filepath.Join(parent, "open")
	require.NoError(t, os.Mkdir(open, 0o700))
	require.NoError(t, os.Chmod(open, 0o770))
	require.Error(t, ownAgentStateDir(open), "a directory others can use")

	link := filepath.Join(parent, "link")
	require.NoError(t, os.Symlink(made, link))
	require.Error(t, ownAgentStateDir(link), "a link to a directory")

	file := filepath.Join(parent, "file")
	require.NoError(t, os.WriteFile(file, nil, 0o600))
	require.Error(t, ownAgentStateDir(file), "a file")

	require.Error(t, ownAgentStateDir(filepath.Join(parent, "none", "below")), "a directory that cannot be made")
}

// TestDeleteVMForgetsItsAnsweringAgent: what the provider's processes know of a VM's agent goes with the VM, on
// whichever node it was asked.
func TestDeleteVMForgetsItsAnsweringAgent(t *testing.T) {
	t.Parallel()

	// signal.Notify starts its watcher once per process: started inside a bubble, it would outlive it
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt)
	signal.Stop(ch)

	synctest.Test(t, func(t *testing.T) {
		vm := &fakeBootingVM{t: t, start: time.Now(), node: newAgentNode(t)}
		c := &Client{Client: vm, VMID: vm.node.vmid(100)}

		_, err := c.WaitForNetworkInterfacesFromVMAgent(t.Context(), 120*time.Second, &WaitForIPConfig{IPv4: true})
		require.NoError(t, err)
		require.FileExists(t, c.agentAnsweringFile())

		// the VM moves to another node and is deleted there: nothing of it is left under either node
		moved := &Client{Client: &fakeBootingVM{bootPlan: bootPlan{pid: 1}, t: t, start: time.Now(), node: newAgentNode(t)}, VMID: c.VMID}

		_, err = moved.WaitForNetworkInterfacesFromVMAgent(t.Context(), 120*time.Second, &WaitForIPConfig{IPv4: true})
		require.NoError(t, err)

		_ = moved.DeleteVM(t.Context(), false, true)

		// under any name that ends in its VMID, and is not the file of another VM's longer one
		left, err := filepath.Glob(filepath.Join(agentStateDir, fmt.Sprintf("*[!0-9]%d.answering", c.VMID)))
		require.NoError(t, err)
		assert.Empty(t, left, "files of the deleted VM's agent")
		assert.NoFileExists(t, c.agentAnsweringFile())
	})
}
