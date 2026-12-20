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
	"maps"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/go-querystring/query"

	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
	"github.com/bpg/terraform-provider-proxmox/proxmox/nodes/tasks"
	"github.com/bpg/terraform-provider-proxmox/proxmox/retry"
)

// configUpdate sends a config update so that PVE runs it at most once, however often it is sent.
//
// A config update can allocate a volume for each `<storage>:<size>`, import-from, EFI or TPM key it carries, so it must
// never run twice, yet it may have to be sent again: no node answered it, or its task did not start or did not get the
// config lock in time. Every copy carries the config digest read before the first. qemu-server's update_vm_api refuses
// a copy whose digest is not the config's, in the request and again in the task under the config lock, and the first
// change a copy makes moves the digest: at most one copy changes the config, and none does once anything else has.
//
// While every copy's outcome is known, the update ends as its copies' answers and tasks tell. Once a copy's outcome is
// unseen, PVE may still run that copy: the update ends when a listed task shows a copy ran it OK, and else at the
// context's deadline, saying that its outcome is unknown. The task of a copy PVE ran past the digest check logs the
// update's parameter line, which tells the update's tasks among the VM's config update tasks that the node did not
// list before the first copy.
//
// A copy that ran and failed may have changed the config. When the digest moved since, no copy can start to run any
// more: once a copy past the check would be listed, the update ends with the failures seen since the digest was last
// read unmoved, unless a listed task ran the update and PVE could not read its status.
type configUpdate struct {
	c    *Client
	body *UpdateRequestBody

	digest string
	line   string

	// seen holds the tasks the update has no need to look at: those listed before the first copy, the copies' own once
	// they ended, and those looked at once they ended.
	seen map[string]struct{}

	// lost is set once PVE may have run a copy without the update seeing its outcome.
	lost bool
	// ranErr is the error of the first copy that ran and failed, maybe after changing the config.
	ranErr error
	// lookedErr is the error of the first task looked at that ran the update and failed.
	lookedErr error
	// again is set while the last copy's outcome asks to send the update again.
	again bool

	// unchecked is set while a copy ran and failed and the config's digest was not read since.
	unchecked bool
	// failures are the errors of the copies seen to run and fail since the digest was last read unmoved.
	failures []error
	// movedAt is when the digest was first read to have moved after a copy ran and failed.
	movedAt time.Time
	// pending is set when the last look left a task to look at again, or could not list the tasks.
	pending bool
	// unseenRun is set once a listed task ran the update and PVE could not read its status: it may have run it OK.
	unseenRun bool
}

// copyOutcome is what PVE did with one copy of an update.
type copyOutcome int

const (
	// copyApplied means PVE ran the copy and it ended OK.
	copyApplied copyOutcome = iota
	// copyRefused means PVE refused the copy because the config changed since its digest was read.
	copyRefused
	// copyNotRun means PVE never ran the copy: its task did not start, or did not get the config lock in time.
	copyNotRun
	// copyLost means PVE may have run the copy without the update seeing its outcome.
	copyLost
	// copyRanLockTimeout means PVE ran the copy and it failed on a lock timeout, maybe after changing the config.
	copyRanLockTimeout
	// copyRanFailed means PVE ran the copy and it failed in a way that sending it again does not change, maybe after
	// changing the config.
	copyRanFailed
	// copyFailed means PVE refused the copy in a way that sending it again does not change.
	copyFailed
)

// sendAgainError marks the answer of a copy after which the update is sent again.
type sendAgainError struct {
	error
}

func (e sendAgainError) Unwrap() error {
	return e.error
}

// The VM's config update tasks, as update_vm_api forks them.
const configUpdateTaskType = "qmconfig"

// taskListedWithin is how long after a task starts PVE lists it, with a margin: fork_worker waits up to 10 seconds for the
// task list's lock. A task it could not register by then is listed when it ends.
const taskListedWithin = 15 * time.Second

// What update_vm_api answers when the config's digest is not the one the request carries.
const checksumMismatch = "checksum mismatch (file change by other user?)"

// newConfigUpdate reads what the update needs before its first copy is sent: the config update tasks the node lists
// already, and the config's digest.
func (c *Client) newConfigUpdate(ctx context.Context, d *UpdateRequestBody) (*configUpdate, error) {
	line, err := updateLogLine(c.VMID, d)
	if err != nil {
		return nil, err
	}

	seen, err := c.configUpdateTasks(ctx)
	if err != nil {
		return nil, err
	}

	digest, err := c.configDigest(ctx)
	if err != nil {
		return nil, err
	}

	return &configUpdate{c: c, body: d, digest: digest, line: line, seen: seen}, nil
}

// run sends the update within the budget of an API call's retries, past it while a copy's task does not start, and
// waits for its outcome once a copy's is unseen.
func (u *configUpdate) run(ctx context.Context) error {
	err := retry.NewAPICallOperation("VM config update",
		retry.WithRetryIf(func(err error) bool {
			_, ok := errors.AsType[sendAgainError](err)
			return ok
		}),
		retry.WithResendIfNotStarted(u.notStarted),
	).Do(ctx, func() error { return u.attempt(ctx) })
	if err == nil || !u.lost {
		return err
	}

	return u.await(ctx, err)
}

// notStarted reports whether err is a copy's answer that its task's worker did not start, so the copy never ran.
func (u *configUpdate) notStarted(err error) bool {
	again, ok := errors.AsType[sendAgainError](err)

	return ok && u.c.answerOutcome(again.error) == copyNotRun && retry.IsWorkerNotStarted(again.error)
}

// attempt sends one copy, after looking for the task of a copy whose outcome is unseen. Once a copy ran and failed, it
// sends none unless the config's digest shows that a copy can still run.
func (u *configUpdate) attempt(ctx context.Context) error {
	// a look before the digest is read tells the tasks that ended before it
	if (u.lost || u.digestDue()) && u.look(ctx) {
		return nil
	}

	// the look may have found a copy that ran and failed
	if u.digestDue() {
		if err := u.checkDigest(ctx); err != nil {
			return err
		}
	}

	return u.sendCopy(ctx)
}

// digestDue reports whether the config's digest is to be read before another copy is sent: a copy ran and failed since
// it was last read, or, while every outcome is known, ever.
func (u *configUpdate) digestDue() bool {
	return u.unchecked || (!u.lost && u.ranErr != nil)
}

// checkDigest reads the config's digest after a copy ran and failed, right after a look. It returns nil when a copy can
// still run, the failure when the digest moved, and a sendAgainError when the digest cannot be read.
func (u *configUpdate) checkDigest(ctx context.Context) error {
	digest, err := u.c.configDigest(ctx)
	if err != nil {
		return sendAgainError{errors.Join(u.failure(), err)}
	}

	u.unchecked = false

	if digest == u.digest {
		// the copies that ran and failed so far changed nothing
		u.failures = nil

		return nil
	}

	u.movedAt = time.Now()

	return u.failure()
}

// failure returns the errors of the copies that ran and failed since the digest was last read unmoved, or else that of
// the first copy that ran and failed.
func (u *configUpdate) failure() error {
	if len(u.failures) > 0 {
		return errors.Join(u.failures...)
	}

	return u.ranErr
}

// sendCopy sends one copy and keeps what its outcome shows. It returns nil when the copy ran the update, a
// sendAgainError when the outcome asks to send the update again, and else the error that ends the sending.
func (u *configUpdate) sendCopy(ctx context.Context) error {
	outcome, err := u.send(ctx)

	u.again = false

	switch outcome {
	case copyApplied:
		return nil
	case copyLost:
		u.lost = true
	case copyNotRun:
	case copyRanLockTimeout, copyRanFailed:
		u.unchecked = true
		u.failures = append(u.failures, err)

		if u.ranErr == nil {
			u.ranErr = err
		}

		if outcome == copyRanFailed {
			return err
		}
	case copyRefused:
		switch {
		case u.lost:
			// a copy whose outcome is unseen may have changed the config
			return err
		case u.ranErr != nil:
			// a copy that ran may have changed the config, and no copy can run any more
			return u.ranErr
		}

		// Only another writer changed the config: every copy so far was refused or never ran, and none can run now.
		digest, digestErr := u.c.configDigest(ctx)
		if digestErr != nil {
			return errors.Join(err, digestErr)
		}

		u.digest = digest
	default:
		return err
	}

	u.again = true

	return sendAgainError{err}
}

// send sends one copy and, when PVE answers with its task, waits for the task.
func (u *configUpdate) send(ctx context.Context) (copyOutcome, error) {
	taskID, err := u.c.updateVM(ctx, u.body, u.digest)
	if err != nil {
		return u.c.answerOutcome(err), err
	}

	// PVE ran the update OK within the background delay.
	if taskID == nil {
		return copyApplied, nil
	}

	outcome, err := u.c.taskOutcome(ctx, *taskID)
	if outcome != copyLost {
		u.seen[*taskID] = struct{}{}
	}

	return outcome, err
}

// await looks at the listed tasks every poll interval until one shows a copy ran the update OK, and fails when the
// context ends first, or when a copy ran and failed, the config's digest moved and no listed task can be a copy that ran
// the update OK. While the last copy's outcome asks for it, it sends the update again, at intervals that double.
// Without a deadline on the context, it looks once.
func (u *configUpdate) await(ctx context.Context, cause error) error {
	if _, ok := ctx.Deadline(); !ok {
		if u.look(ctx) {
			return nil
		}

		return u.unknown(cause, nil)
	}

	var (
		errNotYet = errors.New("no listed task shows a copy ran the update OK yet")
		errFailed = errors.New("no copy ran the update OK, and none can run any more")
		last      error
	)

	// a copy goes out at the second look, and each next one after twice as many looks as the one before
	ticks, every := 0, 2

	err := retry.NewPollOperation("VM config update outcome",
		retry.WithRetryIf(func(err error) bool { return errors.Is(err, errNotYet) }),
	).DoPoll(ctx, func() error {
		if u.look(ctx) {
			return nil
		}

		if u.unchecked && u.movedAt.IsZero() {
			if err := u.checkDigest(ctx); err != nil {
				return errNotYet
			}
		}

		if !u.movedAt.IsZero() && !u.unseenRun {
			if u.pending || time.Since(u.movedAt) < taskListedWithin {
				return errNotYet
			}

			return errFailed
		}

		if !u.again {
			return errNotYet
		}

		if ticks++; ticks < every {
			return errNotYet
		}

		ticks, every = 0, 2*every

		last = u.sendCopy(ctx)
		if last == nil {
			return nil
		}

		return errNotYet
	})
	if err == nil {
		return nil
	}

	if errors.Is(err, errFailed) {
		return u.failure()
	}

	return u.unknown(cause, last)
}

// unknown returns the error of an update whose outcome is unknown, with what its copies and tasks showed.
func (u *configUpdate) unknown(cause, last error) error {
	known := []error{cause}

	for _, err := range []error{last, u.lookedErr} {
		if err != nil && !slices.ContainsFunc(known, func(k error) bool { return errors.Is(k, err) }) {
			known = append(known, err)
		}
	}

	return fmt.Errorf("the outcome of the config update of VM %d is unknown: no listed task shows that PVE ran a copy "+
		"of it OK, and a copy whose outcome the client did not see may still run: %w", u.c.VMID, errors.Join(known...))
}

// look looks once at the VM's config update tasks the update has not seen, without waiting for those still running,
// and reports whether one that ended ran the update OK.
func (u *configUpdate) look(ctx context.Context) bool {
	u.pending = true

	listed, err := u.c.configUpdateTasks(ctx)
	if err != nil {
		return false
	}

	u.pending = false

	for _, upid := range slices.Sorted(maps.Keys(listed)) {
		if _, ok := u.seen[upid]; ok {
			continue
		}

		status, err := u.c.Tasks().GetTaskStatus(ctx, upid)
		if err != nil || status.Status != "stopped" {
			// look at it again next time
			u.pending = true

			continue
		}

		ran, err := u.c.taskLogHasLine(ctx, upid, u.line)
		if err != nil {
			u.pending = true

			continue
		}

		u.seen[upid] = struct{}{}

		if !ran {
			continue
		}

		if endedOK(status.ExitCode) {
			return true
		}

		failed := fmt.Errorf("task %s failed: %s", upid, status.ExitCode)
		if u.lookedErr == nil {
			u.lookedErr = failed
		}

		// a status PVE could not read does not tell that the task failed
		if u.c.statusOutcome(status.ExitCode) == copyLost {
			u.unseenRun = true

			continue
		}

		u.unchecked = true

		// a copy whose task failed within the background delay was answered with the task's status
		if !slices.ContainsFunc(u.failures, func(err error) bool { return strings.Contains(err.Error(), status.ExitCode) }) {
			u.failures = append(u.failures, failed)
		}
	}

	return false
}

// endedOK reports whether a task's exit status is OK, with warnings or not, as WaitForTask reads it.
func endedOK(exitStatus string) bool {
	return exitStatus == "OK" ||
		(strings.HasPrefix(exitStatus, "WARNINGS: ") && !strings.Contains(exitStatus, "ERROR"))
}

// answerOutcome tells what PVE did with a copy from the error it answered.
func (c *Client) answerOutcome(err error) copyOutcome {
	httpErr, ok := errors.AsType[*api.HTTPError](err)

	if opErr, isOpErr := errors.AsType[*net.OpError](err); !ok && isOpErr && opErr.Op == "dial" {
		// the client never reached the node
		return copyNotRun
	}

	// An error with no status from PVE, such as a body that does not decode, or with a status that PVE does not answer,
	// such as a proxy's in front of it, leaves what PVE did unknown.
	if !ok || httpErr.Code > http.StatusNotImplemented {
		return copyLost
	}

	// With background_delay, a task that ended with an error within the delay answers its status, not its ID.
	if status, ok := strings.CutPrefix(httpErr.Message, fmt.Sprintf("failed to update VM %d: ", c.VMID)); ok {
		return c.statusOutcome(status)
	}

	switch {
	case strings.HasPrefix(httpErr.Message, checksumMismatch):
		return copyRefused
	case retry.IsWorkerNotStarted(errors.New(httpErr.Message)):
		// fork_worker did not fork the task, or killed it before it ran
		return copyNotRun
	case strings.Contains(httpErr.Message, "/var/log/pve/tasks/"):
		// fork_worker started the task and then failed to register it in the task list, by a lock timeout or else: the
		// task is listed when it ends, unless its registration then fails too
		return copyLost
	}

	return copyFailed
}

// statusOutcome tells what PVE did with a copy from the exit status of its task that failed.
func (c *Client) statusOutcome(status string) copyOutcome {
	switch {
	case strings.HasPrefix(status, "unable to get last line from task log - "), status == "unexpected status":
		// PVE could not read how the task ended
		return copyLost
	case strings.HasPrefix(status, checksumMismatch):
		return copyRefused
	case status == fmt.Sprintf("can't lock file '/var/lock/qemu-server/lock-%d.conf' - got timeout", c.VMID):
		return copyNotRun
	case retry.IsLockTimeout(errors.New(status)):
		return copyRanLockTimeout
	}

	return copyRanFailed
}

// taskOutcome waits for a copy's task to end and tells what PVE did with the copy. It returns copyLost with the wait's
// error when the wait ends before the task does.
func (c *Client) taskOutcome(ctx context.Context, upid string) (copyOutcome, error) {
	err := c.Tasks().WaitForTask(ctx, upid).Err()
	if err == nil {
		return copyApplied, nil
	}

	status, statusErr := c.Tasks().GetTaskStatus(ctx, upid)
	if statusErr != nil || status.Status != "stopped" {
		return copyLost, err
	}

	// the wait failed on a status poll, not on the task
	if endedOK(status.ExitCode) {
		return copyApplied, nil
	}

	return c.statusOutcome(status.ExitCode), err
}

// configDigest returns the digest of the VM's config.
func (c *Client) configDigest(ctx context.Context) (string, error) {
	resBody := &struct {
		Data *struct {
			Digest string `json:"digest"`
		} `json:"data"`
	}{}

	err := c.DoRequest(ctx, http.MethodGet, c.ExpandPath("config"), nil, resBody)
	if err != nil {
		return "", fmt.Errorf("error reading the VM's config digest: %w", err)
	}

	if resBody.Data == nil || resBody.Data.Digest == "" {
		return "", fmt.Errorf("error reading the VM's config digest: %w", api.ErrNoDataObjectInResponse)
	}

	return resBody.Data.Digest, nil
}

// configUpdateTasks returns the IDs of the VM's config update tasks its node lists, running or ended.
func (c *Client) configUpdateTasks(ctx context.Context) (map[string]struct{}, error) {
	resBody := &struct {
		Data []struct {
			UPID string `json:"upid"`
		} `json:"data"`
	}{}

	reqBody := &struct {
		VMID       int    `url:"vmid"`
		TypeFilter string `url:"typefilter"`
		Source     string `url:"source"`
	}{VMID: c.VMID, TypeFilter: configUpdateTaskType, Source: "all"}

	err := c.DoRequest(ctx, http.MethodGet, c.Client.ExpandPath("tasks"), reqBody, resBody)
	if err != nil {
		return nil, fmt.Errorf("error listing the VM's config update tasks: %w", err)
	}

	ids := make(map[string]struct{}, len(resBody.Data))
	for _, task := range resBody.Data {
		ids[task.UPID] = struct{}{}
	}

	return ids, nil
}

// taskLogHasLine reports whether a task's whole log has line as one of its lines.
func (c *Client) taskLogHasLine(ctx context.Context, upid, line string) (bool, error) {
	path, err := c.Tasks().BuildPath(upid, "log")
	if err != nil {
		return false, fmt.Errorf("error building path for task log: %w", err)
	}

	resBody := &tasks.GetTaskLogResponseBody{}

	// A limit of 0 returns every line.
	reqBody := &struct {
		Limit int `url:"limit"`
	}{}

	err = c.DoRequest(ctx, http.MethodGet, path, reqBody, resBody)
	if err != nil {
		return false, fmt.Errorf("error retrieving task log: %w", err)
	}

	lines := make([]string, 0, len(resBody.Data))
	for _, l := range resBody.Data {
		lines = append(lines, l.LineText)
	}

	return strings.Contains("\n"+strings.Join(lines, "\n")+"\n", "\n"+asTaskLogShowsIt(line)+"\n"), nil
}

// asTaskLogShowsIt returns a line the way the task log API shows it. A task prints to its log file with no encoding: a
// line as Latin-1 bytes, or as UTF-8 bytes when it has a character above U+00FF. The API reads the file as bytes and
// returns each byte as a character.
func asTaskLogShowsIt(line string) string {
	if !strings.ContainsFunc(line, func(r rune) bool { return r > 0xFF }) {
		return line
	}

	b := []byte(line)
	runes := make([]rune, len(b))

	for i, c := range b {
		runes[i] = rune(c)
	}

	return string(runes)
}

// updateLogLine returns the line update_vm_api logs when it runs an update past the digest check under the config
// lock: the request's parameters, sorted, without those it takes out first and with the cloud-init password hidden.
func updateLogLine(vmid int, d *UpdateRequestBody) (string, error) {
	values, err := query.Values(d)
	if err != nil {
		return "", fmt.Errorf("error encoding the VM config update: %w", err)
	}

	for _, key := range []string{"node", "vmid", "digest", "background_delay", "skip_cloud_init", "import-working-storage"} {
		values.Del(key)
	}

	params := make([]string, 0, 2*len(values))

	for _, key := range slices.Sorted(maps.Keys(values)) {
		value := values.Get(key)
		if key == "cipassword" {
			value = "<hidden>"
		}

		params = append(params, "-"+key, value)
	}

	return fmt.Sprintf("update VM %d: %s", vmid, strings.Join(params, " ")), nil
}
