/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

package vms

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-querystring/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
)

// PVE's constants and messages that the fake node reproduces, from qemu-server's update_vm_api and pve-common.
const (
	fakeLockWait         = 10 * time.Second // lock_config's wait for the VM's config lock
	fakeBackgroundDelay  = updateBackgroundDelay * time.Second
	fakeChecksumError    = "checksum mismatch (file change by other user?)"
	fakeConfigLockError  = "can't lock file '/var/lock/qemu-server/lock-100.conf' - got timeout"
	fakeActiveLockError  = "can't lock file '/var/log/pve/tasks/.active.lock' - got timeout"
	fakeActiveWriteError = "unable to open file '/var/log/pve/tasks/active.tmp.4242' - No space left on device"
	fakeNoWorkerError    = "got no worker upid - start worker failed"
	fakeStartLogError    = "starting worker failed: unable to create file '/var/log/pve/tasks/4/UPID:pve:00000004:00000000:00000000:qmconfig:100:user@pve!token:' - No space left on device"
	fakeUnreadStatus     = "unable to get last line from task log - Input/output error"
	fakeNoConfigError    = "Configuration file 'nodes/pve/qemu-server/100.conf' does not exist"
	fakeStorageCfgError  = "unable to open file '/etc/pve/storage.cfg' - Transport endpoint is not connected"
	fakeRBDError         = "rbd error: (110) Connection timed out"
	fakeNFSError         = "storage 'nfs' does not exist"

	unknownOutcome     = "the outcome of the config update of VM 100 is unknown"
	fakeStorageLockErr = "cfs-lock 'storage-nfs' error: got lock request timeout"
)

// fakeCopy is what happens to one config update request.
type fakeCopy struct {
	notDelivered  bool          // the request never reaches the node, and the client is answered 596
	arriveAfter   time.Duration // the request reaches the node this long after it is sent, and the client is answered 596
	lostAnswer    bool          // the node runs the request, and the client is answered 596
	garbledAnswer bool          // the node runs the request, and the client cannot decode the answer
	resetAnswer   bool          // the node runs the request, and the connection drops before its answer
	proxyStatus   int           // the node runs the request, and a proxy in front of it answers the client this status
	cannotConnect bool          // the client cannot connect to the node
	refuse        string        // the node refuses the request for this reason before it forks the task
	noWorker      bool          // the node fails to start the task, and the client is answered "got no worker upid"
	startError    string        // the node fails to start the task, and the client is answered this
	unregistered  bool          // the task starts, but is listed only when it ends, and the client is answered "got timeout"
	registerError string        // what the client is answered for an unregistered task, if not "got timeout"
	// listAfter lists the task this long after it starts. PVE lists a task once it registered it, which takes up to 10
	// seconds, or, when the registration timed out, when it ends: a listAfter over 10 seconds without unregistered
	// stands for a schedule PVE does not make.
	listAfter         time.Duration
	statusErrors      int           // the node answers this many polls of the task's status with an error
	statusErrorsAtEnd int           // the node answers this many polls of the task's status with an error once it ended
	warnings          bool          // the task ends OK with a warning
	exitUnread        string        // the task ends OK, and PVE reads this status for it
	logErrors         int           // the node answers this many reads of the task's log with an error
	hold              time.Duration // how long the task holds the VM's config lock once it has it
	fail              string        // the task's error once it runs, "" for OK
	failsBeforeLine   string        // the task's error under the config lock, before it logs the update's line
	failsUnchanged    bool          // the failed task left the config unchanged
	writesFirst       bool          // the task changes the config as soon as it gets the config lock, not when it ends
	otherWriterFirst  bool          // another writer changes the config, without a task, right before the request arrives
	otherTaskFirst    bool          // another update task changes the config right before the request arrives
	// otherHoldsLockAfter starts, this long after the task ends, another writer's update task that holds the config
	// lock for an hour and sorts before the update's tasks.
	otherHoldsLockAfter time.Duration
}

type fakeTask struct {
	upid         string
	end, listed  time.Time
	exit         string
	log          []string
	statusErrors int
	endErrors    int
	logErrors    int
}

// fakeNode is a PVE node that runs a VM's config updates as update_vm_api does, in fake time. It checks the digest a
// request carries before it forks the task and again when the task gets the config lock, which it waits for up to 10
// seconds; once the task is past that check it logs the update's parameter line, and it changes the config when the
// task ends, or as soon as it has the lock. It answers with the task's outcome when the task ends within the background
// delay, else with the task's ID, and lists a task once it is registered.
type fakeNode struct {
	t *testing.T

	mu sync.Mutex
	// copies are what happens to each request, in the order they are sent; the last one repeats.
	copies []fakeCopy
	sent   int
	// changes are when the config changed; its digest counts those up to now.
	changes []time.Time
	// lockFree is when the VM's config lock is free.
	lockFree time.Time
	tasks    []*fakeTask
	// failList and failConfigRead are the listing of the tasks and the read of the config that fail, counted from 1;
	// noDigestRead is the read of the config that answers no digest.
	failList, failConfigRead, noDigestRead int
	lists, configReads                     int
	// ran counts the requests whose task changed the config.
	ran int
	// late holds how the node answered each request that reached it after the client was answered.
	late []error
}

var _ api.Client = (*fakeNode)(nil)

func (f *fakeNode) ExpandPath(path string) string { return "nodes/pve/" + path }

func (f *fakeNode) IsRoot(context.Context) bool { return false }

func (f *fakeNode) IsRootTicket(context.Context) bool { return false }

func (f *fakeNode) HTTP() *http.Client { return nil }

func (f *fakeNode) DoRequest(ctx context.Context, method, path string, reqBody, resBody any) error {
	// a request made once the context ended gets no answer
	if err := ctx.Err(); err != nil {
		return &url.Error{Op: method, URL: path, Err: err}
	}

	if method == http.MethodPost && path == "nodes/pve/qemu/100/config" {
		return f.update(reqBody, resBody)
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	now := time.Now()
	form := formOf(f.t, reqBody)

	switch {
	case method == http.MethodGet && path == "nodes/pve/qemu/100/config":
		f.configReads++

		switch f.configReads {
		case f.failConfigRead:
			return &api.HTTPError{Code: http.StatusForbidden, Message: "Permission check failed"}
		case f.noDigestRead:
			return reply(resBody, map[string]any{"name": "web"})
		}

		return reply(resBody, map[string]any{"digest": f.digestAt(now)})
	case method == http.MethodGet && path == "nodes/pve/tasks":
		assert.Equal(f.t, url.Values{"vmid": {"100"}, "typefilter": {"qmconfig"}, "source": {"all"}}, form)

		if f.lists++; f.lists == f.failList {
			return &api.HTTPError{Code: http.StatusForbidden, Message: "Permission check failed"}
		}

		var listed []map[string]any

		for _, task := range f.tasks {
			if task.listed.After(now) {
				continue
			}

			listed = append(listed, map[string]any{"upid": task.upid})
		}

		return reply(resBody, listed)
	case method == http.MethodGet && strings.HasPrefix(path, "nodes/pve/tasks/"):
		escaped, what, _ := strings.Cut(strings.TrimPrefix(path, "nodes/pve/tasks/"), "/")
		upid, err := url.PathUnescape(escaped)
		require.NoError(f.t, err)

		task := f.task(upid)

		if what == "log" {
			if task.logErrors > 0 {
				task.logErrors--

				return &api.HTTPError{Code: http.StatusInternalServerError, Message: "Internal Server Error"}
			}

			last := "TASK " + task.exit
			if !endedOK(task.exit) {
				last = "TASK ERROR: " + task.exit
			}

			// the API returns 50 lines unless asked for another number, and every line for 0
			limit := 50
			if form.Has("limit") {
				limit, err = strconv.Atoi(form.Get("limit"))
				require.NoError(f.t, err)
			}

			var lines []map[string]any

			for i, line := range append(slices.Clone(task.log), last) {
				if limit > 0 && i >= limit {
					break
				}

				lines = append(lines, map[string]any{"n": i + 1, "t": line})
			}

			return reply(resBody, lines)
		}

		if task.statusErrors > 0 {
			task.statusErrors--

			return &api.HTTPError{Code: http.StatusInternalServerError, Message: "Internal Server Error"}
		}

		if now.Before(task.end) {
			return reply(resBody, map[string]any{"status": "running"})
		}

		if task.endErrors > 0 {
			task.endErrors--

			return &api.HTTPError{Code: http.StatusInternalServerError, Message: "Internal Server Error"}
		}

		return reply(resBody, map[string]any{"status": "stopped", "exitstatus": task.exit})
	}

	f.t.Errorf("unexpected request %s %s", method, path)

	return errors.New("unexpected request")
}

// update answers a config update request, after the background delay when its task is still running by then.
func (f *fakeNode) update(reqBody, resBody any) error {
	f.mu.Lock()

	form := formOf(f.t, reqBody)
	c := f.copies[min(f.sent, len(f.copies)-1)]
	f.sent++

	assert.NotEmpty(f.t, form.Get("digest"), "the digest of copy %d", f.sent)

	if c.cannotConnect {
		f.mu.Unlock()

		return &url.Error{Op: "Post", URL: "nodes/pve/qemu/100/config", Err: &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}}
	}

	if c.notDelivered || c.arriveAfter > 0 {
		if c.arriveAfter > 0 {
			time.AfterFunc(c.arriveAfter, func() {
				f.mu.Lock()
				defer f.mu.Unlock()

				_, _, err := f.run(c, form)
				f.late = append(f.late, err)
			})
		}

		f.mu.Unlock()

		return &api.HTTPError{Code: 596, Message: "Broken pipe"}
	}

	task, answerAt, err := f.run(c, form)
	f.mu.Unlock()

	switch {
	case c.lostAnswer:
		return &api.HTTPError{Code: 596, Message: "Broken pipe"}
	case c.proxyStatus != 0:
		return &api.HTTPError{Code: c.proxyStatus, Message: http.StatusText(c.proxyStatus)}
	case c.garbledAnswer:
		return errors.New("failed to decode HTTP POST response (path: nodes/pve/qemu/100/config) - Reason: unexpected EOF")
	case c.resetAnswer:
		return fmt.Errorf("failed to perform HTTP POST request (path: nodes/pve/qemu/100/config) - Reason: %w",
			&url.Error{Op: "Post", URL: "nodes/pve/qemu/100/config", Err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}})
	}

	time.Sleep(time.Until(answerAt))

	if err != nil {
		return err
	}

	if task.end.After(answerAt) {
		return reply(resBody, task.upid)
	}

	if !endedOK(task.exit) {
		return &api.HTTPError{Code: http.StatusInternalServerError, Message: "failed to update VM 100: " + task.exit}
	}

	return reply(resBody, nil)
}

// run runs a request on the node, and returns its task and when the node answers.
func (f *fakeNode) run(c fakeCopy, form url.Values) (*fakeTask, time.Time, error) {
	now := time.Now()
	digest := form.Get("digest")

	if c.otherWriterFirst {
		f.changes = append(f.changes, now)
	}

	if c.otherTaskFirst {
		// the other update sets what this one does, and more: its log holds this update's line only within longer lines
		f.tasks = append(f.tasks, &fakeTask{
			upid: f.upid(now), end: now, listed: now, exit: "OK",
			log: append(printed(perlUpdateLine(form)+" -tags other"), printed("other: "+perlUpdateLine(form))...),
		})
		f.changes = append(f.changes, now)
	}

	switch {
	case c.refuse != "":
		// update_vm_api checks the parameters, the permissions and the storage before the digest
		return nil, now, &api.HTTPError{Code: http.StatusInternalServerError, Message: c.refuse}
	case digest != "" && digest != f.digestAt(now):
		return nil, now, &api.HTTPError{Code: http.StatusInternalServerError, Message: fakeChecksumError}
	case c.noWorker:
		return nil, now, &api.HTTPError{Code: http.StatusInternalServerError, Message: fakeNoWorkerError}
	case c.startError != "":
		return nil, now, &api.HTTPError{Code: http.StatusInternalServerError, Message: c.startError}
	}

	task := &fakeTask{upid: f.upid(now), listed: now.Add(c.listAfter), statusErrors: c.statusErrors, endErrors: c.statusErrorsAtEnd, logErrors: c.logErrors}
	locked := maxTime(now, f.lockFree)

	if locked.After(now) {
		task.log = append(task.log, "trying to acquire lock...")
	}

	switch {
	case locked.Sub(now) > fakeLockWait:
		task.end, task.exit = now.Add(fakeLockWait), fakeConfigLockError
	case digest != "" && digest != f.digestAt(locked):
		task.end, task.exit = locked, fakeChecksumError
	case c.failsBeforeLine != "":
		task.end, task.exit = locked, c.failsBeforeLine
	default:
		task.log = append(task.log, printed(perlUpdateLine(form))...)
		task.end, task.exit = locked.Add(c.hold), "OK"
		f.lockFree = task.end

		switch {
		case c.fail != "":
			task.exit = c.fail
		case c.warnings:
			task.exit = "WARNINGS: 1"
		case c.exitUnread != "":
			task.exit = c.exitUnread
		}

		if c.fail == "" || !c.failsUnchanged {
			// update_vm_api writes the config once per option; a task that allocates a volume first writes late
			written := task.end
			if c.writesFirst {
				written = locked
			}

			f.changes = append(f.changes, written)
			f.ran++
		}
	}

	if c.unregistered {
		task.listed = task.end
	}

	if c.otherHoldsLockAfter > 0 {
		start := task.end.Add(c.otherHoldsLockAfter)
		f.tasks = append(f.tasks, &fakeTask{
			upid:   fmt.Sprintf("UPID:pve:00000000:00000000:%08X:qmconfig:100:other@pve:", start.Unix()),
			listed: start, end: start.Add(time.Hour), exit: "OK",
			log: printed(perlUpdateLine(form) + " -tags other"),
		})
		f.lockFree = start.Add(time.Hour)
		f.changes = append(f.changes, f.lockFree)
	}

	f.tasks = append(f.tasks, task)

	if c.unregistered {
		if c.registerError != "" {
			return nil, now, &api.HTTPError{Code: http.StatusInternalServerError, Message: c.registerError}
		}

		// fork_worker waits for the task list's lock up to 10 seconds
		return nil, now.Add(fakeLockWait), &api.HTTPError{Code: http.StatusInternalServerError, Message: fakeActiveLockError}
	}

	return task, minTime(task.end, now.Add(fakeBackgroundDelay)), nil
}

func (f *fakeNode) upid(now time.Time) string {
	return fmt.Sprintf("UPID:pve:%08X:00000000:%08X:qmconfig:100:user@pve!token:", len(f.tasks)+1, now.Unix())
}

func (f *fakeNode) task(upid string) *fakeTask {
	for _, task := range f.tasks {
		if task.upid == upid {
			return task
		}
	}

	f.t.Fatalf("no task %s", upid)

	return nil
}

func (f *fakeNode) digestAt(at time.Time) string {
	n := 0

	for _, changed := range f.changes {
		if !changed.After(at) {
			n++
		}
	}

	return fmt.Sprintf("digest-%d", n)
}

// perlUpdateLine builds the line update_vm_api logs from a request's form as the node decoded it.
func perlUpdateLine(form url.Values) string {
	var params []string

	for _, key := range slices.Sorted(maps.Keys(form)) {
		switch key {
		case "digest", "background_delay", "vmid":
			continue
		case "cipassword":
			params = append(params, "-"+key, "<hidden>")
		default:
			params = append(params, "-"+key, form.Get(key))
		}
	}

	return "update VM 100: " + strings.Join(params, " ")
}

// printed returns the log lines of a text a task prints, as the task log API returns them. The task prints the text
// to the log file with no encoding layer, as perl does: one byte per character when every character fits in a byte,
// else UTF-8. The API reads the file's bytes and returns each of them as a character.
func printed(text string) []string {
	var bytes []byte

	if strings.ContainsFunc(text, func(r rune) bool { return r > 0xFF }) {
		bytes = []byte(text)
	} else {
		for _, r := range text {
			bytes = append(bytes, byte(r))
		}
	}

	var returned strings.Builder

	for _, b := range bytes {
		returned.WriteRune(rune(b))
	}

	return strings.Split(returned.String(), "\n")
}

// formOf returns a request's parameters as the node decodes them from the wire.
func formOf(t *testing.T, reqBody any) url.Values {
	t.Helper()

	if reqBody == nil {
		return url.Values{}
	}

	values, err := query.Values(reqBody)
	require.NoError(t, err)

	form, err := url.ParseQuery(values.Encode())
	require.NoError(t, err)

	return form
}

func reply(resBody, data any) error {
	b, err := json.Marshal(map[string]any{"data": data})
	if err != nil {
		return fmt.Errorf("encoding the answer: %w", err)
	}

	if err := json.Unmarshal(b, resBody); err != nil {
		return fmt.Errorf("decoding the answer: %w", err)
	}

	return nil
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}

	return b
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}

	return b
}

// TestConfigUpdateSentAgain checks that a config update ends with the outcome of the one copy PVE ran, and that PVE
// never runs two copies of it, whatever happened to the answers.
func TestConfigUpdateSentAgain(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		copies []fakeCopy
		// lockedFor is how long another writer holds the VM's config lock from the start.
		lockedFor time.Duration
		// lockerChanges makes the writer that holds the lock change the config when it lets the lock go.
		lockerChanges bool
		// earlierTask is an update with the same parameters that ran before this one.
		earlierTask bool
		// failList, failConfigRead and noDigestRead are as in fakeNode.
		failList, failConfigRead, noDigestRead int
		// noDeadline runs the update with a context that has no deadline.
		noDeadline bool
		// untilEnd is whether the update is sent until the context ends.
		untilEnd bool
		wantErr  string
		// wantErrToo is what else the error says, and wantErrNot what it must not.
		wantErrToo, wantErrNot string
		// wantErrOnce is set when the error says wantErr once.
		wantErrOnce bool
		wantSent    int
		wantRan     int
		// wantLate and wantLateRan are how many requests reach the node after the client was answered, refused for
		// the digest and run.
		wantLate, wantLateRan int
	}{
		{
			name:     "an update that never reached the node is sent again",
			copies:   []fakeCopy{{notDelivered: true}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			// the copy sent again is refused under the config lock
			name:     "an update that ran is found by its task",
			copies:   []fakeCopy{{lostAnswer: true, hold: 8 * time.Second}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			// the copies sent again time out on the config lock it holds, then are refused under it
			name:     "an update whose task's status the node did not tell is found by its task",
			copies:   []fakeCopy{{hold: 20 * time.Second, statusErrors: 2}, {}},
			wantSent: 3,
			wantRan:  1,
		},
		{
			// as above
			name:     "an update whose task the node told running after a failed poll is found by its task",
			copies:   []fakeCopy{{hold: 20 * time.Second, statusErrors: 1}, {}},
			wantSent: 3,
			wantRan:  1,
		},
		{
			name:     "an update whose task ended OK after a failed poll is not sent again",
			copies:   []fakeCopy{{hold: 6 * time.Second, statusErrorsAtEnd: 1}},
			wantSent: 1,
			wantRan:  1,
		},
		{
			name:     "an update whose task ended with warnings after a failed poll is not sent again",
			copies:   []fakeCopy{{hold: 6 * time.Second, statusErrorsAtEnd: 1, warnings: true}},
			wantSent: 1,
			wantRan:  1,
		},
		{
			name:     "an update whose task ended with warnings within the background delay is not sent again",
			copies:   []fakeCopy{{warnings: true}},
			wantSent: 1,
			wantRan:  1,
		},
		{
			name:     "an update whose task ended with warnings is found by its task",
			copies:   []fakeCopy{{lostAnswer: true, warnings: true}},
			wantSent: 1,
			wantRan:  1,
		},
		{
			name:     "an update is found by its task while another writer's update task runs",
			copies:   []fakeCopy{{lostAnswer: true, otherHoldsLockAfter: 500 * time.Millisecond}},
			wantSent: 1,
			wantRan:  1,
		},
		{
			// the copy sent again is refused under the config lock
			name:     "an update a proxy in front of the node answered for is found by its task",
			copies:   []fakeCopy{{proxyStatus: 524, hold: 8 * time.Second}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			name:     "an update whose copy the client could not send fails with the copy sent again",
			copies:   []fakeCopy{{cannotConnect: true}, {refuse: fakeStorageCfgError}},
			wantErr:  fakeStorageCfgError,
			wantSent: 2,
			wantRan:  0,
		},
		{
			name:     "an update whose task failed to register is found by its task",
			copies:   []fakeCopy{{unregistered: true, registerError: fakeActiveWriteError, hold: 8 * time.Second}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			// the copy sent again is refused under the config lock
			name:     "an update whose answer the client could not read is found by its task",
			copies:   []fakeCopy{{garbledAnswer: true, hold: 8 * time.Second}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			// the copy sent again is refused under the config lock
			name:     "an update whose connection dropped once it was sent is found by its task",
			copies:   []fakeCopy{{resetAnswer: true, hold: 8 * time.Second}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			// the copy sent again is refused, and the task shows no status that tells it ran OK
			name:     "an update whose answered status PVE could not read fails as unknown",
			copies:   []fakeCopy{{exitUnread: fakeUnreadStatus}, {}},
			wantErr:  unknownOutcome,
			wantSent: 2,
			wantRan:  1,
		},
		{
			// as above
			name:     "an update whose task status PVE could not read fails as unknown",
			copies:   []fakeCopy{{exitUnread: "unexpected status", hold: 8 * time.Second}, {}},
			wantErr:  unknownOutcome,
			wantSent: 2,
			wantRan:  1,
		},
		{
			// the copy sent again fails
			name:        "an update whose copy sent again failed waits for the copy that arrives late",
			copies:      []fakeCopy{{arriveAfter: 30 * time.Second}, {fail: fakeRBDError, failsUnchanged: true, hold: 6 * time.Second}},
			wantSent:    2,
			wantRan:     1,
			wantLateRan: 1,
		},
		{
			// as above, with the second copy's status unread, and a third copy that fails
			name: "an update whose copy sent again failed after a failed poll waits for the copy that arrives late",
			copies: []fakeCopy{
				{arriveAfter: 60 * time.Second},
				{fail: fakeRBDError, failsUnchanged: true, hold: 6 * time.Second, statusErrors: 2},
				{fail: fakeRBDError, failsUnchanged: true},
			},
			wantSent:    3,
			wantRan:     1,
			wantLateRan: 1,
		},
		{
			// as above, with the failed copy's status answered within the background delay
			name:        "an update whose copy sent again was answered failed waits for the copy that arrives late",
			copies:      []fakeCopy{{arriveAfter: 30 * time.Second}, {fail: fakeRBDError, failsUnchanged: true}},
			wantSent:    2,
			wantRan:     1,
			wantLateRan: 1,
		},
		{
			// the third copy is refused for good
			name: "an update whose copy sent again timed out registering its task waits for the copy that arrives late",
			copies: []fakeCopy{
				{arriveAfter: 60 * time.Second},
				{unregistered: true, fail: fakeRBDError, failsUnchanged: true, hold: 20 * time.Second},
				{refuse: fakeStorageCfgError},
			},
			wantSent:    3,
			wantRan:     1,
			wantLateRan: 1,
		},
		{
			// the copy sent again fails before it logs the update's line
			name:       "an update whose copies all failed fails as unknown when one's answer was lost",
			copies:     []fakeCopy{{lostAnswer: true, fail: fakeRBDError, failsUnchanged: true, listAfter: 30 * time.Second}, {failsBeforeLine: fakeNoConfigError}},
			wantErr:    unknownOutcome,
			wantErrToo: fakeRBDError,
			wantSent:   2,
			wantRan:    0,
		},
		{
			// the copies sent again time out on the config lock it holds, then are refused under it
			name:     "an update whose task's status the node did not tell when looked for is looked at again",
			copies:   []fakeCopy{{lostAnswer: true, hold: 20 * time.Second, statusErrors: 2}, {}},
			wantSent: 3,
			wantRan:  1,
		},
		{
			// the copy sent again is refused for the other writer's change
			name:      "an update that did not get the config lock in time is sent again, with the new digest after another writer's change",
			copies:    []fakeCopy{{}, {otherWriterFirst: true}, {}},
			lockedFor: 15 * time.Second,
			wantSent:  3,
			wantRan:   1,
		},
		{
			name:          "an update refused under the config lock for another writer's change is sent again with the new digest",
			copies:        []fakeCopy{{}},
			lockedFor:     4 * time.Second,
			lockerChanges: true,
			wantSent:      2,
			wantRan:       1,
		},
		{
			// the copy sent again is refused for the digest
			name:     "an update whose task's log the node did not return is looked at again",
			copies:   []fakeCopy{{lostAnswer: true, hold: 8 * time.Second, logErrors: 1}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			// the copy sent again is refused under the config lock
			name:     "an update looks at the VM's tasks again when the node does not list them",
			copies:   []fakeCopy{{lostAnswer: true, hold: 3 * time.Second}, {}},
			failList: 2,
			wantSent: 2,
			wantRan:  1,
		},
		{
			// the copy sent again is refused for the digest before the task ends
			name:     "an update whose task changes the config as soon as it has the lock is found by its task",
			copies:   []fakeCopy{{lostAnswer: true, writesFirst: true, listAfter: 30 * time.Second, hold: 40 * time.Second}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			name:     "an update whose task the node failed to start is sent again",
			copies:   []fakeCopy{{noWorker: true}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			name:     "an update whose task the node killed before it ran is sent again until the context ends",
			copies:   []fakeCopy{{startError: fakeStartLogError}},
			untilEnd: true,
			wantErr:  fakeStartLogError,
			wantSent: 600,
			wantRan:  0,
		},
		{
			name:       "an update whose task the node killed before it ran fails with its error, without a deadline",
			copies:     []fakeCopy{{startError: fakeStartLogError}},
			noDeadline: true,
			wantErr:    fakeStartLogError,
			wantSent:   3,
			wantRan:    0,
		},
		{
			name:     "an update whose task the node could not fork is sent again",
			copies:   []fakeCopy{{startError: "unable to fork worker - Resource temporarily unavailable"}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			name:     "an update that never reached the node within the retries is sent again past them",
			copies:   []fakeCopy{{notDelivered: true}, {notDelivered: true}, {notDelivered: true}, {}},
			wantSent: 4,
			wantRan:  1,
		},
		{
			name:     "an update sent again past the retries is done when the node answers with the task of that copy",
			copies:   []fakeCopy{{notDelivered: true}, {notDelivered: true}, {notDelivered: true}, {hold: 8 * time.Second}},
			wantSent: 4,
			wantRan:  1,
		},
		{
			name:     "an update fails before it is sent when the node does not list the VM's tasks",
			copies:   []fakeCopy{{}},
			failList: 1,
			wantErr:  "error listing the VM's config update tasks",
			wantSent: 0,
			wantRan:  0,
		},
		{
			name:         "an update fails before it is sent when the config has no digest",
			copies:       []fakeCopy{{}},
			noDigestRead: 1,
			wantErr:      "error reading the VM's config digest",
			wantSent:     0,
			wantRan:      0,
		},
		{
			name:           "an update refused for another writer's change fails when the new digest cannot be read",
			copies:         []fakeCopy{{otherWriterFirst: true}, {}},
			failConfigRead: 2,
			wantErr:        "error reading the VM's config digest",
			wantSent:       1,
			wantRan:        0,
		},
		{
			name:       "an update whose copy ran and failed fails as unknown, with the failure, when its answer was lost",
			copies:     []fakeCopy{{lostAnswer: true, fail: fakeNFSError, failsUnchanged: true}, {fail: fakeNFSError, failsUnchanged: true}},
			wantErr:    unknownOutcome,
			wantErrToo: fakeNFSError,
			wantSent:   2,
			wantRan:    0,
		},
		{
			// the copies sent again within the retries time out on the config lock the update holds, and the one sent
			// after it ends is refused under it
			name:     "an update that holds the config lock past the retries is waited for",
			copies:   []fakeCopy{{lostAnswer: true, listAfter: 30 * time.Second, hold: 40 * time.Second}, {}},
			wantSent: 5,
			wantRan:  1,
		},
		{
			name:     "an update whose task is listed only when it ends is waited for",
			copies:   []fakeCopy{{unregistered: true, hold: 20 * time.Second}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			// the copy sent again is refused under the config lock within the background delay
			name:     "an update listed late is waited for after its copy sent again was refused",
			copies:   []fakeCopy{{lostAnswer: true, listAfter: 30 * time.Second, hold: 3 * time.Second}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			name:     "an update that reaches the node after its copy sent again ran is refused",
			copies:   []fakeCopy{{arriveAfter: 30 * time.Second}, {}},
			wantSent: 2,
			wantRan:  1,
			wantLate: 1,
		},
		{
			name:     "an update refused for a change by another writer is sent again with the new digest",
			copies:   []fakeCopy{{otherWriterFirst: true}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			name:       "an update that failed on a lock timeout after changing the config fails with that error and is not sent again",
			copies:     []fakeCopy{{fail: fakeStorageLockErr, hold: 6 * time.Second}, {}},
			wantErr:    fakeStorageLockErr,
			wantErrNot: checksumMismatch,
			wantSent:   1,
			wantRan:    1,
		},
		{
			// a second copy would get no answer without ever running, and a third would be refused for the digest
			name:       "an update that failed on a lock timeout after changing the config does not wait for a copy that cannot run",
			copies:     []fakeCopy{{fail: fakeStorageLockErr, writesFirst: true, hold: 12 * time.Second}, {notDelivered: true}, {}},
			wantErr:    fakeStorageLockErr,
			wantErrNot: checksumMismatch,
			wantSent:   1,
			wantRan:    1,
		},
		{
			name:           "an update that failed on a lock timeout is not sent again before the config's digest is read",
			copies:         []fakeCopy{{fail: fakeStorageLockErr}, {notDelivered: true}, {}},
			failConfigRead: 2,
			wantErr:        fakeStorageLockErr,
			wantErrNot:     checksumMismatch,
			wantSent:       1,
			wantRan:        1,
		},
		{
			name:       "an update that failed on a lock timeout fails with that error when a copy sent again is refused for another writer's change",
			copies:     []fakeCopy{{fail: fakeStorageLockErr, failsUnchanged: true}, {otherWriterFirst: true}, {}},
			wantErr:    fakeStorageLockErr,
			wantErrNot: checksumMismatch,
			wantSent:   2,
			wantRan:    0,
		},
		{
			name:     "an update whose copy failed on a lock timeout after changing the config fails with that error when its answer was lost",
			copies:   []fakeCopy{{lostAnswer: true, fail: fakeStorageLockErr}, {}},
			wantErr:  fakeStorageLockErr,
			wantSent: 1,
			wantRan:  1,
		},
		{
			// the copy sent again is refused before the failed one is listed
			name:     "an update whose copy failed after changing the config fails with its error when its answer was lost and it is listed late",
			copies:   []fakeCopy{{lostAnswer: true, fail: fakeNFSError, listAfter: 10 * time.Second}, {}},
			wantErr:  fakeNFSError,
			wantSent: 2,
			wantRan:  1,
		},
		{
			// the copy whose answer was lost never ran
			name:        "an update that failed on a lock timeout after changing the config fails with that error when an earlier answer was lost",
			copies:      []fakeCopy{{notDelivered: true}, {fail: fakeStorageLockErr, writesFirst: true, hold: 12 * time.Second}, {}},
			wantErr:     fakeStorageLockErr,
			wantErrOnce: true,
			wantErrNot:  checksumMismatch,
			wantSent:    2,
			wantRan:     1,
		},
		{
			name:        "an update that failed for good after changing the config fails with that error when an earlier answer was lost",
			copies:      []fakeCopy{{notDelivered: true}, {fail: fakeRBDError}, {}},
			wantErr:     fakeRBDError,
			wantErrOnce: true,
			wantSent:    2,
			wantRan:     1,
		},
		{
			// the copy that arrives late runs and ends OK, and PVE cannot read its status
			name: "an update whose copy that arrives late ran with a status PVE could not read fails as unknown",
			copies: []fakeCopy{
				{arriveAfter: 1500 * time.Millisecond, exitUnread: fakeUnreadStatus},
				{fail: fakeStorageLockErr, failsUnchanged: true, hold: time.Second},
				{},
			},
			wantErr:     unknownOutcome,
			wantSent:    3,
			wantRan:     1,
			wantLateRan: 1,
		},
		{
			// the second copy's answer is lost; the first copy's failure changed nothing
			name:       "an update ends with the error of the copy that failed after changing the config",
			copies:     []fakeCopy{{fail: fakeStorageLockErr, failsUnchanged: true}, {lostAnswer: true, fail: fakeRBDError}, {}},
			wantErr:    fakeRBDError,
			wantErrNot: fakeStorageLockErr,
			wantSent:   2,
			wantRan:    1,
		},
		{
			// the failed copy's task outlives the background delay, so the client waits for it
			name:     "an update whose task failed for good after changing the config fails with that error when an earlier answer was lost",
			copies:   []fakeCopy{{notDelivered: true}, {fail: fakeRBDError, hold: 8 * time.Second}, {}},
			wantErr:  fakeRBDError,
			wantSent: 2,
			wantRan:  1,
		},
		{
			name:           "an update that failed after changing the config fails with that error when an earlier answer was lost and a digest read fails",
			copies:         []fakeCopy{{notDelivered: true}, {fail: fakeRBDError}, {}},
			failConfigRead: 2,
			wantErr:        fakeRBDError,
			wantSent:       2,
			wantRan:        1,
		},
		{
			// it runs before the digest is read, and is listed as late as PVE lists a task that it registers
			name:        "an update whose copy sent again failed before changing the config is found by the task of the copy that ran after it",
			copies:      []fakeCopy{{arriveAfter: 1500 * time.Millisecond, listAfter: 10 * time.Second}, {fail: fakeStorageLockErr, failsUnchanged: true, hold: time.Second}, {}},
			wantSent:    2,
			wantRan:     1,
			wantLateRan: 1,
		},
		{
			// as above, with a task that changes the config at once and runs on
			name:        "an update whose copy sent again failed before changing the config waits for the running copy that changed it",
			copies:      []fakeCopy{{arriveAfter: 1500 * time.Millisecond, writesFirst: true, hold: 5 * time.Minute}, {fail: fakeStorageLockErr, failsUnchanged: true, hold: time.Second}, {}},
			wantSent:    2,
			wantRan:     1,
			wantLateRan: 1,
		},
		{
			name:     "an update that failed on a lock timeout before changing the config is sent again",
			copies:   []fakeCopy{{fail: fakeStorageLockErr, failsUnchanged: true}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			name:     "an update whose copy found by its task failed on a lock timeout before changing the config is sent again",
			copies:   []fakeCopy{{lostAnswer: true, fail: fakeStorageLockErr, failsUnchanged: true}, {}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			// the third copy is refused for the change the second made
			name: "an update that failed on a lock timeout waits for a copy sent again whose answer was lost",
			copies: []fakeCopy{
				{fail: fakeStorageLockErr, failsUnchanged: true},
				{lostAnswer: true, listAfter: 30 * time.Second},
				{},
			},
			wantSent: 3,
			wantRan:  1,
		},
		{
			name:       "an update whose copies keep failing on a lock timeout after a lost answer is sent until the context ends",
			copies:     []fakeCopy{{lostAnswer: true, fail: fakeStorageLockErr, failsUnchanged: true}, {fail: fakeStorageLockErr, failsUnchanged: true}},
			wantErr:    unknownOutcome,
			wantErrToo: fakeStorageLockErr,
			wantSent:   11,
			wantRan:    0,
		},
		{
			// the copies sent again fail to start
			name:       "an update whose copy found failed past the retries fails as unknown, with the failure, when its answer was lost",
			copies:     []fakeCopy{{lostAnswer: true, fail: fakeNFSError, failsUnchanged: true, listAfter: 10 * time.Second}, {noWorker: true}},
			untilEnd:   true,
			wantErr:    unknownOutcome,
			wantErrToo: fakeNFSError,
			wantSent:   600,
			wantRan:    0,
		},
		{
			name:     "an update whose task failed before it logged the update's line fails with its error",
			copies:   []fakeCopy{{failsBeforeLine: fakeNoConfigError}, {}},
			wantErr:  fakeNoConfigError,
			wantSent: 1,
			wantRan:  0,
		},
		{
			name:     "an update refused for another reason is not sent again",
			copies:   []fakeCopy{{refuse: fakeStorageCfgError}, {}},
			wantErr:  fakeStorageCfgError,
			wantSent: 1,
			wantRan:  0,
		},
		{
			name:     "an update whose copy sent again is refused for another reason waits for the copy whose answer was lost",
			copies:   []fakeCopy{{lostAnswer: true, listAfter: 30 * time.Second, hold: 3 * time.Second}, {refuse: fakeStorageCfgError}},
			wantSent: 2,
			wantRan:  1,
		},
		{
			name:        "an update whose copy sent again is refused for another reason waits for the copy that arrives late",
			copies:      []fakeCopy{{arriveAfter: 30 * time.Second}, {refuse: fakeStorageCfgError}},
			wantSent:    2,
			wantRan:     1,
			wantLateRan: 1,
		},
		{
			name:     "an update whose copy sent again is refused for another reason fails as unknown when no task shows the lost copy",
			copies:   []fakeCopy{{notDelivered: true}, {refuse: fakeStorageCfgError}},
			wantErr:  unknownOutcome,
			wantSent: 2,
			wantRan:  0,
		},
		{
			name:      "an update whose outcome no task shows fails as unknown when the context ends",
			copies:    []fakeCopy{{notDelivered: true}, {}},
			lockedFor: time.Hour,
			wantErr:   unknownOutcome,
			wantSent:  10,
			wantRan:   0,
		},
		{
			name:       "an update whose context has no deadline looks once for a copy whose answer was lost",
			copies:     []fakeCopy{{notDelivered: true}, {}},
			lockedFor:  time.Hour,
			noDeadline: true,
			wantErr:    unknownOutcome,
			wantSent:   3,
			wantRan:    0,
		},
		{
			// the copy sent again is refused under the config lock
			name:       "an update whose context has no deadline is found by its task when it looks once",
			copies:     []fakeCopy{{lostAnswer: true, hold: 8 * time.Second}, {}},
			noDeadline: true,
			wantSent:   2,
			wantRan:    1,
		},
		{
			name:        "an earlier update with the same parameters is not taken for this one",
			copies:      []fakeCopy{{notDelivered: true}, {}},
			lockedFor:   time.Hour,
			earlierTask: true,
			wantErr:     unknownOutcome,
			wantSent:    10,
			wantRan:     0,
		},
		{
			name:     "another writer's update task that sets more is not taken for this one",
			copies:   []fakeCopy{{notDelivered: true}, {otherTaskFirst: true}},
			wantErr:  unknownOutcome,
			wantSent: 2,
			wantRan:  0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				// a description longer than the 50 log lines the task log API returns unless asked for every line
				description := "first café\nsecond, 20 €\n" + strings.Repeat("more\n", 50) + "last"
				body := &UpdateRequestBody{Name: new("web-1"), Description: &description}
				f := &fakeNode{
					t: t, copies: tt.copies, lockFree: time.Now().Add(tt.lockedFor),
					failList: tt.failList, failConfigRead: tt.failConfigRead, noDigestRead: tt.noDigestRead,
				}

				if tt.lockerChanges {
					f.changes = append(f.changes, f.lockFree)
				}

				if tt.earlierTask {
					line, err := updateLogLine(100, body)
					require.NoError(t, err)

					f.tasks = append(f.tasks, &fakeTask{
						upid: f.upid(time.Now()), end: time.Now(), exit: "OK",
						log: printed(line),
					})
				}

				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
				defer cancel()

				if tt.noDeadline {
					// no deadline, but an end, so that an update that does not stop fails the test rather than hangs it
					var cancelLater context.CancelFunc

					ctx, cancelLater = context.WithCancel(t.Context())
					time.AfterFunc(time.Hour, cancelLater)
				}

				start := time.Now()
				err := (&Client{Client: f, VMID: 100}).UpdateVM(ctx, body)

				if tt.wantErr != "" {
					require.Error(t, err)
					assert.Contains(t, err.Error(), tt.wantErr)
					assert.Contains(t, err.Error(), tt.wantErrToo)

					if tt.wantErrOnce {
						assert.Equal(t, 1, strings.Count(err.Error(), tt.wantErr), "times the error says %q: %s", tt.wantErr, err)
					}

					if tt.wantErrNot != "" {
						assert.NotContains(t, err.Error(), tt.wantErrNot)
					}

					// only an outcome no task shows is unknown, and waits until the context ends, if it has a deadline
					unknown := strings.Contains(tt.wantErr, "is unknown")
					assert.Equal(t, unknown, strings.Contains(err.Error(), "is unknown"), "failed as unknown")
					assert.Equal(t, (unknown || tt.untilEnd) && !tt.noDeadline, time.Since(start) >= 10*time.Minute,
						"waited until the context ended")

					if !unknown && !tt.untilEnd {
						assert.Less(t, time.Since(start), time.Minute, "ended within seconds")
					}

					if tt.noDeadline {
						assert.Less(t, time.Since(start), time.Hour, "returned before the context ended")
					}
				} else {
					require.NoError(t, err)
				}

				// a copy still on its way runs or is refused by then
				time.Sleep(time.Hour)

				f.mu.Lock()
				defer f.mu.Unlock()

				assert.Equal(t, tt.wantSent, f.sent, "copies sent")

				assert.Equal(t, tt.wantRan, f.ran, "copies that changed the config")

				if assert.Len(t, f.late, tt.wantLate+tt.wantLateRan, "late copies") {
					lateRan := 0

					for _, err := range f.late {
						switch {
						case err == nil:
							lateRan++
						case !strings.Contains(err.Error(), fakeChecksumError):
							t.Errorf("a late copy failed with %v, not refused for the digest", err)
						}
					}

					assert.Equal(t, tt.wantLateRan, lateRan, "late copies that ran")
				}
			})
		})
	}
}

// TestUpdateLogLine pins the line update_vm_api logs when it runs an update.
func TestUpdateLogLine(t *testing.T) {
	t.Parallel()

	line, err := updateLogLine(100, &UpdateRequestBody{
		VMID:            100,
		Name:            new("web 1"),
		DedicatedMemory: new(2048),
		Delete:          []string{"ide2", "net1"},
		Description:     new("a=b&c\nd"),
		CloudInitConfig: &CustomCloudInitConfig{Password: new("secret"), Username: new("ops")},
	})
	require.NoError(t, err)

	assert.Equal(t, "update VM 100: -cipassword <hidden> -ciuser ops -delete ide2,net1 -description a=b&c\nd "+
		"-memory 2048 -name web 1", line)
}

// TestAsTaskLogShowsIt pins how the task log API returns a line the task printed.
func TestAsTaskLogShowsIt(t *testing.T) {
	t.Parallel()

	for line, want := range map[string]string{
		"plain":    "plain",
		"café":     "café",
		"20 €":     "20 â\u0082¬",
		"café 20€": "cafÃ© 20â\u0082¬",
		"café\n€":  "cafÃ©\nâ\u0082¬",
	} {
		assert.Equal(t, want, asTaskLogShowsIt(line), line)
	}
}

// TestConfigUpdateOnTheWire checks a config update over HTTP: its copies carry the config's digest and the background
// delay, a refusal for the digest in the status line sends it again with the new digest, and a connection closed with no
// answer sends it again with the same one.
func TestConfigUpdateOnTheWire(t *testing.T) {
	t.Parallel()

	var (
		mu      sync.Mutex
		digest  = "digest-1"
		posts   []url.Values
		answers = []string{"refuse", "drop", "apply"}
	)

	mux := http.NewServeMux()

	mux.HandleFunc("GET /api2/json/nodes/pve/qemu/100/config", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"digest": digest}}))
	})

	mux.HandleFunc("GET /api2/json/nodes/pve/tasks", func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, url.Values{"vmid": {"100"}, "typefilter": {"qmconfig"}, "source": {"all"}}, r.URL.Query())

		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": []any{}}))
	})

	mux.HandleFunc("POST /api2/json/nodes/pve/qemu/100/config", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		assert.NoError(t, r.ParseForm())

		posts = append(posts, r.PostForm)
		answer := answers[min(len(posts), len(answers))-1]

		if answer == "apply" {
			w.Header().Set("Content-Type", "application/json")
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": nil}))

			return
		}

		conn, buf, err := http.NewResponseController(w).Hijack()
		if !assert.NoError(t, err) {
			return
		}

		defer conn.Close()

		if answer == "drop" {
			return
		}

		// another writer changed the config: PVE answers with the reason in the status line
		digest = "digest-2"
		answer = fakeChecksumError

		body := `{"data":null,"message":"` + answer + `\n"}`
		_, err = fmt.Fprintf(buf, "HTTP/1.1 500 %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n"+
			"Connection: close\r\n\r\n%s", answer, len(body), body)
		assert.NoError(t, err)
		assert.NoError(t, buf.Flush())
	})

	server := httptest.NewTLSServer(mux)
	t.Cleanup(server.Close)

	conn, err := api.NewConnection(server.URL, true, "", nil)
	require.NoError(t, err)

	creds, err := api.NewCredentials("", "", "", "user@pve!token=test", "", "")
	require.NoError(t, err)

	apiClient, err := api.NewClient(creds, conn)
	require.NoError(t, err)

	c := &Client{Client: onNode{apiClient}, VMID: 100}
	require.NoError(t, c.UpdateVM(t.Context(), &UpdateRequestBody{Name: new("web-1")}))

	mu.Lock()
	defer mu.Unlock()

	if assert.Len(t, posts, 3) {
		for i, want := range []string{"digest-1", "digest-2", "digest-2"} {
			assert.Equal(t, want, posts[i].Get("digest"), "digest of copy %d", i+1)
			assert.Equal(t, "5", posts[i].Get("background_delay"), "background delay of copy %d", i+1)
			assert.Equal(t, "web-1", posts[i].Get("name"), "name of copy %d", i+1)
		}
	}
}
