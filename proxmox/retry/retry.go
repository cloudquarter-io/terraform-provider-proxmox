package retry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	retrylib "github.com/avast/retry-go/v5"
	"github.com/hashicorp/terraform-plugin-log/tflog"

	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
)

// Operation configures retry behavior for a Proxmox API operation.
type Operation struct {
	name      string
	attempts  uint
	baseDelay time.Duration
	retryIf   func(error) bool
	// Category-specific behavior, set by preset constructors.
	logOnRetry     bool
	lastErrorOnly  bool
	useBackoff     bool
	isAlreadyDone  func(error) bool
	isOwnTarget    func(error) bool
	isOwnTaskHeld  func(error) bool
	isTaskDone     func(error) bool
	retryTaskIf    func(error) bool
	untilSucceeded bool
	// beforeRedispatch runs before every dispatch but the first and those sent again because a worker did not start.
	beforeRedispatch func(ctx context.Context)
	// notStarted matches an answer that the request's worker did not start.
	notStarted func(error) bool
}

// retryableTaskError marks a task failure that DoTask may dispatch again.
type retryableTaskError struct {
	error
}

func (e retryableTaskError) Unwrap() error {
	return e.error
}

// Option configures an Operation.
type Option func(*Operation)

// WithAttempts sets the maximum number of retry attempts.
func WithAttempts(n uint) Option {
	return func(o *Operation) { o.attempts = n }
}

// WithBaseDelay sets the base delay between retry attempts.
func WithBaseDelay(d time.Duration) Option {
	return func(o *Operation) { o.baseDelay = d }
}

// WithRetryIf sets the predicate that determines whether an error is retryable.
func WithRetryIf(fn func(error) bool) Option {
	return func(o *Operation) { o.retryIf = fn }
}

// WithAlreadyDoneCheck sets a predicate that detects when a retry attempt finds
// evidence that the first attempt already succeeded (e.g. "already exists").
// Only a retry after a failed dispatch, the last or an earlier one, counts it as done. Otherwise a matching error is
// final and not retried.
func WithAlreadyDoneCheck(fn func(error) bool) Option {
	return func(o *Operation) { o.isAlreadyDone = fn }
}

// WithOwnTargetCheck sets a predicate for an error isAlreadyDone matches on a dispatch that no failed dispatch came
// before: it reports whether what holds the target is the operation's own, left by an earlier run whose outcome was
// lost. DoTask then counts the operation as done; otherwise such an error is final.
func WithOwnTargetCheck(fn func(error) bool) Option {
	return func(o *Operation) { o.isOwnTarget = fn }
}

// WithOwnTargetTaskCheck sets a predicate for a task that failed: it reports whether the task failed because its target
// is held, and what holds it is the operation's own, for APIs that find the target held only inside the task. DoTask
// then counts the operation as done, on any attempt.
func WithOwnTargetTaskCheck(fn func(error) bool) Option {
	return func(o *Operation) { o.isOwnTaskHeld = fn }
}

// WithAlreadyDoneTaskCheck sets a predicate that detects when a retry's task failed because
// an earlier dispatch that returned an error had gone through anyway, for APIs that only check
// for existing state inside the task. It is only checked after a failed dispatch, so the
// predicate must identify the object itself; a generic "already exists" also matches storage errors.
func WithAlreadyDoneTaskCheck(fn func(error) bool) Option {
	return func(o *Operation) { o.isTaskDone = fn }
}

// WithBeforeRedispatch sets a function DoTask runs before it dispatches the task again, such as to clear what a failed
// task left behind that would fail the next one.
func WithBeforeRedispatch(fn func(ctx context.Context)) Option {
	return func(o *Operation) { o.beforeRedispatch = fn }
}

// WithResendIfNotStarted makes DoTask and Do send a request again when its answer is an error matching notStarted: PVE
// did not start the request's worker, so nothing of it ran. Under a context with a deadline, such a request is sent
// again after the base delay until it starts or the context ends, using up no attempt; under one without, it takes the
// operation's attempts. DoTask never takes it for a failed dispatch.
func WithResendIfNotStarted(notStarted func(error) bool) Option {
	return func(o *Operation) { o.notStarted = notStarted }
}

// IsTransientAPIError returns true for HTTP 5xx, "got no worker upid",
// and "got timeout" errors.
func IsTransientAPIError(err error) bool {
	if err == nil {
		return false
	}

	if httpErr, ok := errors.AsType[*api.HTTPError](err); ok {
		return httpErr.Code >= http.StatusInternalServerError
	}

	return IsNoWorkerUPID(err) || strings.Contains(err.Error(), "got timeout")
}

// IsNoWorkerUPID reports whether err is PVE's "got no worker upid": the API call ran, but its task failed to start.
func IsNoWorkerUPID(err error) bool {
	return err != nil && strings.Contains(err.Error(), "got no worker upid")
}

// IsWorkerNotStarted reports whether err is one of the errors PVE's fork_worker answers when the request's worker did
// not start: the worker was not forked, or it was killed before it ran anything.
func IsWorkerNotStarted(err error) bool {
	if err == nil {
		return false
	}

	msg := err.Error()

	return strings.Contains(msg, "unable to fork worker") || strings.Contains(msg, "got no worker upid") ||
		strings.Contains(msg, "starting worker failed: ") || strings.Contains(msg, " - start worker failed")
}

// IsLockTimeout reports whether err is a PVE timeout waiting for a lock: lock_file for local files and non-shared
// storage, cfs_lock for shared storage. PVE gives up before running the locked code, so the task can be dispatched
// again. cfs_lock's "locked command timed out" is not matched: the locked code already ran for two minutes.
func IsLockTimeout(err error) bool {
	if err == nil {
		return false
	}

	msg := err.Error()

	return (strings.Contains(msg, "can't lock file") && strings.Contains(msg, "got timeout")) ||
		(strings.Contains(msg, "cfs-lock") && strings.Contains(msg, "got lock request timeout"))
}

// ErrorContains returns a predicate that checks if the error message contains substr.
func ErrorContains(substr string) func(error) bool {
	return func(err error) bool {
		if err == nil {
			return false
		}

		return strings.Contains(err.Error(), substr)
	}
}

// NewTaskOperation creates an Operation for async UPID-based task operations
// (create, clone, delete, start). Defaults: exponential backoff,
// retry logging, LastErrorOnly(false), WaitForTask errors are unrecoverable
// except lock timeouts, 3 attempts.
func NewTaskOperation(name string, opts ...Option) *Operation {
	o := &Operation{
		name:          name,
		attempts:      3,
		baseDelay:     1 * time.Second,
		logOnRetry:    true,
		lastErrorOnly: false,
		useBackoff:    true,
		retryTaskIf:   IsLockTimeout,
	}

	for _, opt := range opts {
		opt(o)
	}

	return o
}

// DoTask executes an async task operation with retry. The dispatchFn is retried
// according to the operation's retry configuration. Errors from waitFn are
// unrecoverable to prevent re-dispatch after a wait failure, unless they match
// the operation's task retry predicate (lock timeouts for task operations).
// A dispatch error matching isAlreadyDone (if configured) is success when an earlier dispatch failed or isOwnTarget
// matches it, and final otherwise. The isTaskDone check likewise only applies to the task of a retry after a failed dispatch.
func (o *Operation) DoTask(
	ctx context.Context,
	dispatchFn func() (*string, error),
	waitFn func(ctx context.Context, taskID string) error,
) error {
	dispatchFailed := false
	dispatched := false

	retryOpts := []retrylib.Option{
		retrylib.Context(ctx),
		retrylib.Attempts(o.attempts),
		retrylib.Delay(o.baseDelay),
		retrylib.LastErrorOnly(o.lastErrorOnly),
	}

	if o.useBackoff {
		retryOpts = append(retryOpts, retrylib.DelayType(retrylib.BackOffDelay))
	}

	// A custom RetryIf replaces retry-go's IsRecoverable check, so it has to be repeated here.
	retryOpts = append(retryOpts, retrylib.RetryIf(func(err error) bool {
		if !retrylib.IsRecoverable(err) {
			return false
		}

		if taskErr, ok := errors.AsType[retryableTaskError](err); ok {
			return taskErr.error != nil
		}

		return o.retryIf == nil || o.retryIf(err)
	}))

	if o.logOnRetry {
		retryOpts = append(retryOpts, retrylib.OnRetry(func(n uint, err error) {
			tflog.Warn(ctx, "retrying "+o.name, map[string]any{
				"attempt": n,
				"error":   err.Error(),
			})
		}))
	}

	//nolint:wrapcheck // errors from dispatchFn/waitFn pass through intentionally
	return retrylib.New(retryOpts...).Do(func() error {
		// A dispatch that failed may have gone through, and its effect can show on any later attempt.
		afterDispatchError := dispatchFailed

		if dispatched && o.beforeRedispatch != nil {
			o.beforeRedispatch(ctx)
		}

		dispatched = true

		taskID, err := o.dispatch(ctx, dispatchFn)

		dispatchFailed = dispatchFailed || (err != nil && !o.isNotStarted(err))
		if err != nil {
			if o.isAlreadyDone != nil && o.isAlreadyDone(err) {
				// When every earlier dispatch went through, PVE is refusing the request.
				if !afterDispatchError {
					if o.isOwnTarget != nil && o.isOwnTarget(err) {
						return nil
					}

					return retrylib.Unrecoverable(err)
				}

				return nil
			}

			return err
		}

		// nil taskID with nil error means the operation is already done
		// (e.g., "already running") — skip the wait.
		if taskID == nil {
			return nil
		}

		if err := waitFn(ctx, *taskID); err != nil {
			if o.isOwnTaskHeld != nil && o.isOwnTaskHeld(err) {
				return nil
			}

			if afterDispatchError && o.isTaskDone != nil && o.isTaskDone(err) {
				return nil
			}

			if o.retryTaskIf != nil && o.retryTaskIf(err) {
				return retryableTaskError{err}
			}

			return retrylib.Unrecoverable(err)
		}

		return nil
	})
}

// dispatch calls dispatchFn, and calls it again while its answer is that its worker did not start and the context's
// deadline allows: see WithResendIfNotStarted.
func (o *Operation) dispatch(ctx context.Context, dispatchFn func() (*string, error)) (*string, error) {
	for {
		taskID, err := dispatchFn()
		if !o.isNotStarted(err) {
			return taskID, err
		}

		deadline, ok := ctx.Deadline()
		if !ok {
			return taskID, err
		}

		tflog.Warn(ctx, "sending "+o.name+" again: its worker did not start", map[string]any{"error": err.Error()})

		timer := time.NewTimer(o.baseDelay)

		select {
		case <-ctx.Done():
		case <-timer.C:
		}

		timer.Stop()

		// A context ends at its deadline, but may not show it yet.
		if !time.Now().Before(deadline) {
			<-ctx.Done()
		}

		if ctx.Err() != nil {
			//nolint:wrapcheck // Unrecoverable only marks the error, which says what was not sent again
			return nil, retrylib.Unrecoverable(fmt.Errorf("%s was not sent again before %w: %w", o.name, context.Cause(ctx), err))
		}
	}
}

// isNotStarted reports whether err is an answer that the request's worker did not start.
func (o *Operation) isNotStarted(err error) bool {
	return err != nil && o.notStarted != nil && o.notStarted(err)
}

// NewAPICallOperation creates an Operation for synchronous API calls that block
// server-side (e.g. PUT /config). Defaults: exponential backoff, retry logging,
// LastErrorOnly(false), 3 attempts, 1s base delay.
func NewAPICallOperation(name string, opts ...Option) *Operation {
	o := &Operation{
		name:          name,
		attempts:      3,
		baseDelay:     1 * time.Second,
		logOnRetry:    true,
		lastErrorOnly: false,
		useBackoff:    true,
	}

	for _, opt := range opts {
		opt(o)
	}

	return o
}

// Do executes a synchronous API call with retry.
func (o *Operation) Do(ctx context.Context, fn func() error) error {
	retryOpts := []retrylib.Option{
		retrylib.Context(ctx),
		retrylib.Attempts(o.attempts),
		retrylib.Delay(o.baseDelay),
		retrylib.LastErrorOnly(o.lastErrorOnly),
	}

	if o.useBackoff {
		retryOpts = append(retryOpts, retrylib.DelayType(retrylib.BackOffDelay))
	}

	if o.retryIf != nil {
		// A custom RetryIf replaces retry-go's IsRecoverable check, so it has to be repeated here.
		retryOpts = append(retryOpts, retrylib.RetryIf(func(err error) bool {
			return retrylib.IsRecoverable(err) && o.retryIf(err)
		}))
	}

	if o.logOnRetry {
		retryOpts = append(retryOpts, retrylib.OnRetry(func(n uint, err error) {
			tflog.Warn(ctx, "retrying "+o.name, map[string]any{
				"attempt": n,
				"error":   err.Error(),
			})
		}))
	}

	//nolint:wrapcheck // errors from fn pass through intentionally
	return retrylib.New(retryOpts...).Do(func() error {
		_, err := o.dispatch(ctx, func() (*string, error) { return nil, fn() })

		return err
	})
}

// NewPollOperation creates an Operation for wait-for-condition polling loops
// (e.g. WaitForVMStatus, WaitForConfigUnlock). Defaults: fixed 1s delay,
// no attempt limit (relies on context deadline), LastErrorOnly(true),
// no retry logging.
func NewPollOperation(name string, opts ...Option) *Operation {
	o := &Operation{
		name:           name,
		baseDelay:      1 * time.Second,
		lastErrorOnly:  true,
		untilSucceeded: true,
	}

	for _, opt := range opts {
		opt(o)
	}

	return o
}

// DoPoll executes a polling loop with retry until fn returns nil or a
// non-retryable error. Uses fixed delay and no attempt limit by default.
func (o *Operation) DoPoll(ctx context.Context, fn func() error) error {
	retryOpts := []retrylib.Option{
		retrylib.Context(ctx),
		retrylib.Delay(o.baseDelay),
		retrylib.DelayType(retrylib.FixedDelay),
		retrylib.LastErrorOnly(o.lastErrorOnly),
	}

	if o.untilSucceeded {
		retryOpts = append(retryOpts, retrylib.UntilSucceeded())
	} else {
		retryOpts = append(retryOpts, retrylib.Attempts(o.attempts))
	}

	if o.retryIf != nil {
		retryOpts = append(retryOpts, retrylib.RetryIf(o.retryIf))
	}

	//nolint:wrapcheck // errors from fn pass through intentionally
	return retrylib.New(retryOpts...).Do(fn)
}
