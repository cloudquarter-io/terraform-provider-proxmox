package retry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	retrylib "github.com/avast/retry-go/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bpg/terraform-provider-proxmox/proxmox/api"
)

func TestIsTransientAPIError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"HTTP 500", &api.HTTPError{Code: http.StatusInternalServerError}, true},
		{"HTTP 503", &api.HTTPError{Code: http.StatusServiceUnavailable}, true},
		{"HTTP 400", &api.HTTPError{Code: http.StatusBadRequest}, false},
		{"HTTP 403", &api.HTTPError{Code: http.StatusForbidden}, false},
		{"HTTP 404", &api.HTTPError{Code: http.StatusNotFound}, false},
		{"got no worker upid", fmt.Errorf("got no worker upid"), true},
		{"got timeout", fmt.Errorf("got timeout"), true},
		{"wrapped got no worker upid", fmt.Errorf("error: %w", fmt.Errorf("got no worker upid")), true},
		{"wrapped got timeout", fmt.Errorf("error: %w", fmt.Errorf("got timeout")), true},
		{"generic error", errors.New("something else"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, IsTransientAPIError(tt.err))
		})
	}
}

func TestErrorContains(t *testing.T) {
	t.Parallel()

	check := ErrorContains("already exists")
	assert.True(t, check(fmt.Errorf("container 100 already exists")))
	assert.False(t, check(fmt.Errorf("something else")))
	assert.False(t, check(nil))
}

func TestDoTask_Success(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithRetryIf(IsTransientAPIError),
	)

	dispatched := 0
	waited := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++
			id := "UPID:test:1234"

			return &id, nil
		},
		func(_ context.Context, taskID string) error {
			waited++

			assert.Equal(t, "UPID:test:1234", taskID)

			return nil
		},
	)

	require.NoError(t, err)
	assert.Equal(t, 1, dispatched)
	assert.Equal(t, 1, waited)
}

func TestDoTask_RetryOnTransientError(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(IsTransientAPIError),
	)

	dispatched := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++
			if dispatched == 1 {
				return nil, &api.HTTPError{Code: http.StatusInternalServerError}
			}

			id := "UPID:test:1234"

			return &id, nil
		},
		func(_ context.Context, _ string) error { return nil },
	)

	require.NoError(t, err)
	assert.Equal(t, 2, dispatched)
}

func TestDoTask_AlreadyDoneOnRetry(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(IsTransientAPIError),
		WithAlreadyDoneCheck(ErrorContains("already exists")),
	)

	dispatched := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++
			if dispatched == 1 {
				return nil, &api.HTTPError{Code: http.StatusInternalServerError}
			}
			// Second attempt: "already exists" because first actually succeeded
			return nil, fmt.Errorf("container 100 already exists")
		},
		func(_ context.Context, _ string) error {
			t.Fatal("waitFn should not be called when already done")
			return nil
		},
	)

	require.NoError(t, err)
	assert.Equal(t, 2, dispatched)
}

func TestDoTask_AlreadyDoneIgnoredOnFirstAttempt(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(IsTransientAPIError),
		WithAlreadyDoneCheck(ErrorContains("already exists")),
	)

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			return nil, fmt.Errorf("container 100 already exists")
		},
		func(_ context.Context, _ string) error { return nil },
	)

	// "already exists" on first attempt is a real error, not suppressed
	require.Error(t, err)
	assert.Contains(t, err.Error(), "already exists")
}

func TestDoTask_OwnTargetOnFirstAttempt(t *testing.T) {
	t.Parallel()

	for _, own := range []bool{true, false} {
		op := NewTaskOperation("test-op",
			WithBaseDelay(1*time.Millisecond),
			WithRetryIf(IsTransientAPIError),
			WithAlreadyDoneCheck(ErrorContains("already exists")),
			WithOwnTargetCheck(func(error) bool { return own }),
		)

		dispatched := 0

		err := op.DoTask(t.Context(),
			func() (*string, error) {
				dispatched++

				return nil, fmt.Errorf("VM 100 already exists")
			},
			func(_ context.Context, _ string) error {
				t.Fatal("waitFn should not be called when the target is held")

				return nil
			},
		)

		assert.Equal(t, 1, dispatched, "own=%t", own)

		if own {
			require.NoError(t, err, "a target held by the operation's own is done")
		} else {
			require.Error(t, err, "a target held by another is final")
		}
	}
}

func TestDoTask_AlreadyDoneTakenIDNotRetried(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(IsTransientAPIError),
		WithAlreadyDoneCheck(ErrorContains("already exists")),
	)

	dispatched := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++

			// PVE refuses a taken ID with HTTP 500, which IsTransientAPIError matches.
			return nil, &api.HTTPError{
				Code:    http.StatusInternalServerError,
				Message: "unable to create VM 100 - VM 100 already exists on node 'pve'",
			}
		},
		func(_ context.Context, _ string) error { return nil },
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "already exists")
	assert.Equal(t, 1, dispatched)
}

func TestDoTask_AlreadyDoneIgnoredAfterLockTimeout(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(IsTransientAPIError),
		WithAlreadyDoneCheck(ErrorContains("already exists")),
	)

	dispatched := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++
			if dispatched == 1 {
				id := "UPID:test:1234"

				return &id, nil
			}

			return nil, &api.HTTPError{
				Code:    http.StatusInternalServerError,
				Message: "unable to create VM 100 - VM 100 already exists on node 'pve'",
			}
		},
		func(_ context.Context, _ string) error {
			return errors.New("can't lock file '/var/lock/qemu-server/lock-100.conf' - got timeout")
		},
	)

	// The first dispatch went through and its task failed, so the taken ID is not our earlier attempt.
	require.Error(t, err)
	assert.Contains(t, err.Error(), "already exists")
	assert.Equal(t, 2, dispatched)
}

func TestDoTask_AlreadyDoneTaskOnRetry(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(IsTransientAPIError),
		WithAlreadyDoneTaskCheck(ErrorContains("already referenced")),
	)

	dispatched := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++
			if dispatched == 1 {
				return nil, &api.HTTPError{Code: http.StatusInternalServerError}
			}

			id := "UPID:test:1234"

			return &id, nil
		},
		func(_ context.Context, _ string) error {
			return errors.New("MDS 'test' already referenced in ceph config, abort!")
		},
	)

	require.NoError(t, err)
	assert.Equal(t, 2, dispatched)
}

func TestDoTask_AlreadyDoneTaskIgnoredOnFirstAttempt(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(IsTransientAPIError),
		WithAlreadyDoneTaskCheck(ErrorContains("already referenced")),
	)

	dispatched := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++
			id := "UPID:test:1234"

			return &id, nil
		},
		func(_ context.Context, _ string) error {
			return errors.New("MDS 'test' already referenced in ceph config, abort!")
		},
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "already referenced")
	assert.Equal(t, 1, dispatched)
}

func TestDoTask_AlreadyDoneCheckIgnoresTaskFailure(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(IsTransientAPIError),
		WithAlreadyDoneCheck(ErrorContains("already exists")),
	)

	dispatched := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++
			if dispatched == 1 {
				return nil, &api.HTTPError{Code: http.StatusInternalServerError}
			}

			id := "UPID:test:1234"

			return &id, nil
		},
		func(_ context.Context, _ string) error {
			return errors.New("volume 'local-lvm:vm-100-cloudinit' already exists")
		},
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "already exists")
	assert.Equal(t, 2, dispatched)
}

func TestDoTask_AlreadyDoneTaskIgnoredAfterLockTimeout(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(IsTransientAPIError),
		WithAlreadyDoneTaskCheck(ErrorContains("already referenced")),
	)

	waited := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			id := "UPID:test:1234"

			return &id, nil
		},
		func(_ context.Context, _ string) error {
			waited++
			if waited == 1 {
				return errors.New("can't lock file '/var/lock/qemu-server/lock-100.conf' - got timeout")
			}

			return errors.New("MDS 'test' already referenced in ceph config, abort!")
		},
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "already referenced")
	assert.Equal(t, 2, waited)
}

func TestDoTask_NilTaskIDSkipsWait(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(IsTransientAPIError),
	)

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			// nil taskID, nil error = "already done" (e.g., already running)
			return nil, nil //nolint:nilnil // testing defensive nil-taskID handling
		},
		func(_ context.Context, _ string) error {
			t.Fatal("waitFn should not be called when taskID is nil")
			return nil
		},
	)

	require.NoError(t, err)
}

func TestDoTask_WaitErrorIsUnrecoverable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		waitErr error
	}{
		{"not matching retryIf", errors.New("task failed with exit code: ERROR")},
		{"matching retryIf", errors.New("task failed with exit code: VM 100 qmp command 'query-status' failed - got timeout")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			op := NewTaskOperation("test-op",
				WithBaseDelay(1*time.Millisecond),
				WithRetryIf(IsTransientAPIError),
			)

			dispatched := 0

			err := op.DoTask(t.Context(),
				func() (*string, error) {
					dispatched++
					id := "UPID:test:1234"

					return &id, nil
				},
				func(_ context.Context, _ string) error {
					return tt.waitErr
				},
			)

			require.Error(t, err)
			assert.Equal(t, 1, dispatched)
		})
	}
}

func TestDoTask_RetryOnLockTimeoutTaskFailure(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(ErrorContains("got no worker upid")),
	)

	dispatched := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++
			id := "UPID:test:1234"

			return &id, nil
		},
		func(_ context.Context, _ string) error {
			if dispatched == 1 {
				return errors.New("task failed with exit code: clone failed: " +
					"can't lock file '/var/lock/pve-manager/pve-storage-local-lvm' - got timeout")
			}

			return nil
		},
	)

	require.NoError(t, err)
	assert.Equal(t, 2, dispatched)
}

func TestIsLockTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"storage lock", errors.New("can't lock file '/var/lock/pve-manager/pve-storage-local-zfs' - got timeout"), true},
		{"config lock", errors.New("can't lock file '/var/lock/qemu-server/lock-100.conf' - got timeout"), true},
		{"other timeout", errors.New("VM 100 qmp command 'query-status' failed - got timeout"), false},
		{"other lock error", errors.New("can't lock file '/run/lock/x' - Permission denied"), false},
		{"shared storage lock", errors.New("cfs-lock 'storage-nfs' error: got lock request timeout"), true},
		{"cluster lock held too long", errors.New("cfs-lock 'storage-nfs' error: 'storage-nfs'-locked command timed out - aborting"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, IsLockTimeout(tt.err))
		})
	}
}

func TestDoTask_NoRetryOnNonTransient(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(IsTransientAPIError),
	)

	dispatched := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++
			return nil, &api.HTTPError{Code: http.StatusBadRequest, Message: "bad request"}
		},
		func(_ context.Context, _ string) error { return nil },
	)

	require.Error(t, err)
	assert.Equal(t, 1, dispatched)
}

func TestDo_Success(t *testing.T) {
	t.Parallel()

	op := NewAPICallOperation("test-op",
		WithRetryIf(ErrorContains("got timeout")),
	)

	called := 0

	err := op.Do(t.Context(), func() error {
		called++
		return nil
	})

	require.NoError(t, err)
	assert.Equal(t, 1, called)
}

func TestDo_RetryOnTimeout(t *testing.T) {
	t.Parallel()

	op := NewAPICallOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(ErrorContains("got timeout")),
	)

	called := 0

	err := op.Do(t.Context(), func() error {
		called++
		if called == 1 {
			return fmt.Errorf("got timeout")
		}

		return nil
	})

	require.NoError(t, err)
	assert.Equal(t, 2, called)
}

func TestDo_NoRetryOnNonMatchingError(t *testing.T) {
	t.Parallel()

	op := NewAPICallOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(ErrorContains("got timeout")),
	)

	called := 0

	err := op.Do(t.Context(), func() error {
		called++
		return fmt.Errorf("permission denied")
	})

	require.Error(t, err)
	assert.Equal(t, 1, called)
}

func TestDoPoll_Success(t *testing.T) {
	t.Parallel()

	stillWaiting := errors.New("still waiting")
	op := NewPollOperation("test-poll",
		WithRetryIf(func(err error) bool { return errors.Is(err, stillWaiting) }),
	)

	called := 0

	err := op.DoPoll(t.Context(), func() error {
		called++
		if called < 3 {
			return stillWaiting
		}

		return nil
	})

	require.NoError(t, err)
	assert.Equal(t, 3, called)
}

func TestDoPoll_ContextTimeout(t *testing.T) {
	t.Parallel()

	stillWaiting := errors.New("still waiting")
	op := NewPollOperation("test-poll",
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(func(err error) bool { return errors.Is(err, stillWaiting) }),
	)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	err := op.DoPoll(ctx, func() error {
		return stillWaiting
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestDoPoll_NonRetryableError(t *testing.T) {
	t.Parallel()

	stillWaiting := errors.New("still waiting")
	op := NewPollOperation("test-poll",
		WithRetryIf(func(err error) bool { return errors.Is(err, stillWaiting) }),
	)

	called := 0

	err := op.DoPoll(t.Context(), func() error {
		called++
		return fmt.Errorf("unexpected API error")
	})

	require.Error(t, err)
	assert.Equal(t, 1, called)
}

// TestDoTask_BeforeRedispatch verifies that the function set with WithBeforeRedispatch runs before every dispatch
// but the first, after a failed dispatch and after a failed task alike.
func TestDoTask_BeforeRedispatch(t *testing.T) {
	t.Parallel()

	var events []string

	op := NewTaskOperation("test-op",
		WithAttempts(3),
		WithBaseDelay(time.Millisecond),
		WithRetryIf(IsTransientAPIError),
		WithBeforeRedispatch(func(context.Context) { events = append(events, "before") }),
	)

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			events = append(events, "dispatch")

			if len(events) == 1 {
				return nil, &api.HTTPError{Code: http.StatusBadGateway, Message: "bad gateway"}
			}

			id := "UPID:test:1234"

			return &id, nil
		},
		func(context.Context, string) error {
			if len(events) == 3 {
				return errors.New("cfs-lock 'storage-nfs' error: got lock request timeout")
			}

			return nil
		},
	)

	require.NoError(t, err)
	assert.Equal(t, []string{"dispatch", "before", "dispatch", "before", "dispatch"}, events)
}

// TestDoTask_AlreadyDoneTaskAfterAnEarlierFailedDispatch checks that a dispatch that failed counts on every later
// attempt: its effect can show after a retry whose own task met a lock it held.
func TestDoTask_AlreadyDoneTaskAfterAnEarlierFailedDispatch(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(1*time.Millisecond),
		WithAlreadyDoneTaskCheck(ErrorContains("already running")),
	)

	dispatched := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++
			if dispatched == 1 {
				return nil, &api.HTTPError{Code: 596, Message: "Broken pipe"}
			}

			id := fmt.Sprintf("UPID:test:%d", dispatched)

			return &id, nil
		},
		func(_ context.Context, taskID string) error {
			if taskID == "UPID:test:2" {
				return errors.New("can't lock file '/var/lock/qemu-server/lock-100.conf' - got timeout")
			}

			return errors.New("VM 100 already running")
		},
	)

	require.NoError(t, err)
	assert.Equal(t, 3, dispatched)
}

// workerNotStartedAnswers returns the answers PVE's fork_worker gives when a request's worker did not start.
func workerNotStartedAnswers() []string {
	return []string{
		"unable to fork worker - Resource temporarily unavailable",
		"got no worker upid - start worker failed",
		"starting worker failed: unable to create output file '/var/log/pve/tasks/active' - No space left on device",
		"got strange worker upid ('UPID:pve:1' != 'UPID:pve:2') - start worker failed",
	}
}

func TestIsWorkerNotStarted(t *testing.T) {
	t.Parallel()

	for _, answer := range workerNotStartedAnswers() {
		assert.True(t, IsWorkerNotStarted(&api.HTTPError{Code: http.StatusInternalServerError, Message: answer}), answer)
	}

	assert.False(t, IsWorkerNotStarted(nil))
	assert.False(t, IsWorkerNotStarted(errors.New("unable to create VM 100: config file already exists")))
	assert.False(t, IsWorkerNotStarted(&api.HTTPError{Code: http.StatusInternalServerError}))
}

// TestDoTask_ResendIfNotStarted verifies that a dispatch whose worker did not start is sent again, past the attempts,
// until it starts, and that a refusal after it is not taken for that dispatch having gone through.
func TestDoTask_ResendIfNotStarted(t *testing.T) {
	t.Parallel()

	for _, answer := range workerNotStartedAnswers() {
		t.Run(answer, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
				defer cancel()

				op := NewTaskOperation("test-op",
					WithAttempts(1),
					WithBaseDelay(10*time.Second),
					WithRetryIf(IsTransientAPIError),
					WithResendIfNotStarted(IsWorkerNotStarted),
					WithAlreadyDoneCheck(ErrorContains("already exists")),
				)

				dispatched, waited := 0, 0
				start := time.Now()

				err := op.DoTask(ctx,
					func() (*string, error) {
						dispatched++
						if dispatched <= 5 {
							return nil, &api.HTTPError{Code: http.StatusInternalServerError, Message: answer}
						}

						return new("UPID:pve:1"), nil
					},
					func(_ context.Context, _ string) error {
						waited++
						return nil
					},
				)

				require.NoError(t, err)
				assert.Equal(t, 6, dispatched)
				assert.Equal(t, 1, waited)
				assert.Equal(t, 50*time.Second, time.Since(start), "sent again after the base delay")
			})
		})
	}

	t.Run("a refusal after it is final", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
			defer cancel()

			op := NewTaskOperation("test-op",
				WithAttempts(3),
				WithRetryIf(IsTransientAPIError),
				WithResendIfNotStarted(IsWorkerNotStarted),
				WithAlreadyDoneCheck(ErrorContains("already exists")),
			)

			dispatched := 0

			err := op.DoTask(ctx,
				func() (*string, error) {
					dispatched++
					if dispatched == 1 {
						return nil, &api.HTTPError{Code: http.StatusInternalServerError, Message: workerNotStartedAnswers()[1]}
					}

					return nil, errors.New("unable to create VM 100: config file already exists")
				},
				func(_ context.Context, _ string) error {
					t.Fatal("no task was started")
					return nil
				},
			)

			require.Error(t, err)
			assert.Contains(t, err.Error(), "already exists")
			assert.Equal(t, 2, dispatched)
		})
	})
}

// TestDoTask_ResendIfNotStartedUntilTheContextEnds verifies that a dispatch whose worker never starts is sent until the
// context ends, and fails with why it stopped and with the last answer.
func TestDoTask_ResendIfNotStartedUntilTheContextEnds(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
		defer cancel()

		op := NewTaskOperation("test-op",
			WithAttempts(1),
			WithBaseDelay(10*time.Second),
			WithResendIfNotStarted(IsWorkerNotStarted),
		)

		dispatched := 0
		start := time.Now()

		err := op.DoTask(ctx,
			func() (*string, error) {
				dispatched++
				return nil, &api.HTTPError{Code: http.StatusInternalServerError, Message: workerNotStartedAnswers()[0]}
			},
			func(_ context.Context, _ string) error { return nil },
		)

		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Contains(t, err.Error(), workerNotStartedAnswers()[0])
		assert.Equal(t, 10, dispatched)
		assert.Equal(t, 95*time.Second, time.Since(start))
	})
}

// TestDoTask_ResendIfNotStartedWithoutADeadline verifies that, under a context without a deadline, a dispatch whose
// worker did not start takes the operation's attempts.
func TestDoTask_ResendIfNotStartedWithoutADeadline(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithAttempts(3),
		WithBaseDelay(time.Millisecond),
		WithRetryIf(IsTransientAPIError),
		WithResendIfNotStarted(IsWorkerNotStarted),
	)

	dispatched := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++
			return nil, &api.HTTPError{Code: http.StatusInternalServerError, Message: workerNotStartedAnswers()[1]}
		},
		func(_ context.Context, _ string) error { return nil },
	)

	require.Error(t, err)
	assert.Equal(t, 3, dispatched)
}

// TestDo_ResendIfNotStarted verifies that a call whose worker did not start is sent again past the attempts.
func TestDo_ResendIfNotStarted(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()

		op := NewAPICallOperation("test-op",
			WithAttempts(1),
			WithResendIfNotStarted(IsWorkerNotStarted),
		)

		called := 0

		err := op.Do(ctx, func() error {
			called++
			if called <= 4 {
				return &api.HTTPError{Code: http.StatusInternalServerError, Message: workerNotStartedAnswers()[2]}
			}

			return nil
		})

		require.NoError(t, err)
		assert.Equal(t, 5, called)
	})
}

// TestDoTask_ResendIfNotStartedWithoutADeadlineIsNoFailedDispatch verifies that, under a context without a deadline,
// a dispatch whose worker did not start is still not taken for one that may have gone through.
func TestDoTask_ResendIfNotStartedWithoutADeadlineIsNoFailedDispatch(t *testing.T) {
	t.Parallel()

	op := NewTaskOperation("test-op",
		WithBaseDelay(time.Millisecond),
		WithRetryIf(IsTransientAPIError),
		WithResendIfNotStarted(IsWorkerNotStarted),
		WithAlreadyDoneCheck(ErrorContains("already exists")),
	)

	dispatched := 0

	err := op.DoTask(t.Context(),
		func() (*string, error) {
			dispatched++
			if dispatched == 1 {
				return nil, &api.HTTPError{Code: http.StatusInternalServerError, Message: workerNotStartedAnswers()[1]}
			}

			return nil, errors.New("unable to create VM 100: config file already exists")
		},
		func(_ context.Context, _ string) error { return nil },
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "already exists")
	assert.Equal(t, 2, dispatched)
}

// TestDo_UnrecoverableIsNotRetried verifies that Do does not call fn again after an unrecoverable error, whatever the
// operation's retry predicate says.
func TestDo_UnrecoverableIsNotRetried(t *testing.T) {
	t.Parallel()

	op := NewAPICallOperation("test-op",
		WithBaseDelay(time.Millisecond),
		WithRetryIf(func(error) bool { return true }),
	)

	called := 0

	err := op.Do(t.Context(), func() error {
		called++
		return retrylib.Unrecoverable(errors.New("final"))
	})

	require.Error(t, err)
	assert.Equal(t, 1, called)
}
