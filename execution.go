package bth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
	"github.com/BonfireTrunk/bth4go/internal/timeutil"
	"github.com/BonfireTrunk/bth4go/spi"
)

const (
	maxProgressLength = 4 * 1024
	maxStepNameLength = 64
	maxStepResultLen  = 8 * 1024
	maxTotalStepsLen  = 64 * 1024
	deferUnknownDelay = 5 * time.Second
)

type panicError struct {
	value any
}

func (e *panicError) Error() string {
	return fmt.Sprintf("panic: %v", e.value)
}

// TaskContext gives a running processor access to its task metadata, cancellation checks,
// progress reporting, and durable step checkpoints.
type TaskContext struct {
	exec *taskExecution
}

// Task returns the TaskView of the task as it was claimed.
func (tc *TaskContext) Task() TaskView {
	return tc.exec.view
}

// ID returns the task ID.
func (tc *TaskContext) ID() int64 {
	return tc.exec.record.ID
}

// AttemptNumber returns the current 1-based attempt number.
func (tc *TaskContext) AttemptNumber() int {
	return tc.exec.record.Attempts
}

// Headers returns a copy of the task's headers.
func (tc *TaskContext) Headers() map[string]string {
	return tc.exec.view.Headers()
}

// Clock returns the runner's clock.
func (tc *TaskContext) Clock() Clock {
	return tc.exec.settings.clock
}

// IsCancelRequested reports whether cancellation has been requested for this task.
func (tc *TaskContext) IsCancelRequested() bool {
	return tc.exec.isCancelRequested()
}

// CheckCancelled returns a LeaseLostError when the lease is known lost, a CancelledError when
// cancellation was requested, or nil otherwise.
func (tc *TaskContext) CheckCancelled() error {
	if tc.exec.leaseLost.Load() {
		return NewLeaseLostError(fmt.Sprintf("lease of task %d was lost", tc.exec.record.ID))
	}
	if tc.exec.cancelRequested.Load() {
		return NewCancelledError(tc.exec.cancelReasonText())
	}
	return nil
}

// Progress stores free-form operator progress text (at most 4096 UTF-16 code units).
func (tc *TaskContext) Progress(ctx context.Context, text string) error {
	if storedtext.UTF16Len(text) > maxProgressLength {
		return btherr.Validationf("progress longer than %d characters", maxProgressLength)
	}
	cleaned := storedtext.Clean(text)
	ok, err := tc.exec.settings.store.Progress(ctx, tc.exec.record.ID, tc.exec.record.Revision, &cleaned)
	if err != nil {
		return err
	}
	if !ok {
		tc.exec.leaseLost.Store(true)
		return NewLeaseLostError(fmt.Sprintf("lease of task %d was lost", tc.exec.record.ID))
	}
	return nil
}

// ClearProgress clears any previously reported operator progress text.
func (tc *TaskContext) ClearProgress(ctx context.Context) error {
	ok, err := tc.exec.settings.store.Progress(ctx, tc.exec.record.ID, tc.exec.record.Revision, nil)
	if err != nil {
		return err
	}
	if !ok {
		tc.exec.leaseLost.Store(true)
		return NewLeaseLostError(fmt.Sprintf("lease of task %d was lost", tc.exec.record.ID))
	}
	return nil
}

// StepRun runs a durable step without a return value.
func (tc *TaskContext) StepRun(ctx context.Context, name string, fn func(context.Context) error) error {
	if fn == nil {
		return btherr.Validation("step body is required")
	}
	_, err := Step(ctx, tc, name, func(ctx context.Context) (Void, error) {
		return Void{}, fn(ctx)
	})
	return err
}

// Step executes fn at most once per task under checkpoint name, persisting the JSON-encoded result
// before returning so retries skip completed steps and replay their stored results.
func Step[R any](ctx context.Context, tc *TaskContext, name string, fn func(context.Context) (R, error)) (R, error) {
	var zero R
	if tc == nil || tc.exec == nil {
		return zero, btherr.Validation("task context is required")
	}
	if fn == nil {
		return zero, btherr.Validation("step body is required")
	}
	if storedtext.IsBlank(name) || storedtext.UTF16Len(name) > maxStepNameLength {
		return zero, btherr.Validationf("step name must be 1 to %d characters", maxStepNameLength)
	}
	if err := storedtext.Require("step name", name); err != nil {
		return zero, err
	}

	exec := tc.exec
	isVoid := reflect.TypeFor[R]() == reflect.TypeFor[Void]()

	exec.stepsMu.Lock()
	done, completed := exec.steps[name]
	exec.stepsMu.Unlock()

	if completed {
		exec.settings.logger.Debug("skipping completed step", "task", exec.record.ID, "step", name, "completed_at", done.At)
		if isVoid {
			return zero, nil
		}
		var out R
		if err := exec.settings.codecs.DecodeStep(done.Result, &out); err != nil {
			return zero, err
		}
		return out, nil
	}

	if err := tc.CheckCancelled(); err != nil {
		return zero, err
	}
	if !isVoid {
		if err := exec.settings.codecs.RequireMapper(); err != nil {
			return zero, err
		}
	}

	result, err := fn(ctx)
	if err != nil {
		return zero, err
	}

	var encoded *string
	if !isVoid {
		raw, err := exec.settings.codecs.EncodeStep(result)
		if err != nil {
			return zero, err
		}
		if raw != nil {
			cleaned := storedtext.Clean(*raw)
			if storedtext.UTF16Len(cleaned) > maxStepResultLen {
				return zero, Unrecoverable(fmt.Sprintf("result of step %s exceeds %d characters", name, maxStepResultLen))
			}
			encoded = &cleaned
		}
	}

	// Serialize step writes per task so concurrent steps never clobber each other's checkpoints.
	exec.stepsMu.Lock()
	defer exec.stepsMu.Unlock()

	updated := make(map[string]StepResult, len(exec.steps)+1)
	maps.Copy(updated, exec.steps)
	entry := StepResult{At: exec.settings.clock.Now().UTC(), Result: encoded}
	updated[name] = entry

	var totalLen int64
	for k, v := range updated {
		totalLen += int64(storedtext.UTF16Len(k))
		if v.Result != nil {
			totalLen += int64(storedtext.UTF16Len(*v.Result))
		}
	}
	if totalLen > maxTotalStepsLen {
		return zero, Unrecoverable(fmt.Sprintf("steps of task %d exceed %d characters", exec.record.ID, maxTotalStepsLen))
	}

	saved, err := exec.settings.store.SaveSteps(ctx, exec.record.ID, exec.record.Revision, updated)
	if err != nil {
		return zero, err
	}
	if !saved {
		exec.leaseLost.Store(true)
		return zero, NewLeaseLostError(fmt.Sprintf("lease of task %d was lost before step %s could be recorded", exec.record.ID, name))
	}
	exec.steps[name] = entry
	return result, nil
}

type executionSettings struct {
	store         spi.ExecutionStore
	inspection    spi.InspectionStore
	names         *names
	codecs        *Codecs
	registry      *ProcessorRegistry
	retryPolicies *retryPolicies
	observer      *observers
	clock         Clock
	status        *runnerStatus
	keepSucceeded bool
	keepPayload   bool
	keepDead      bool
	failureDetail FailureDetail
	acks          *ackBatcher
	logger        *slog.Logger
}

type taskExecution struct {
	record        spi.TaskRecord
	view          TaskView
	settings      *executionSettings
	onFinished    func(*taskExecution)
	nanoTime      func() int64
	cancelContext bool

	stepsMu sync.Mutex
	steps   map[string]StepResult

	cancelRequested atomic.Bool
	cancelMu        sync.Mutex
	cancelReason    string

	leaseLost atomic.Bool
	reporting atomic.Bool

	startedSet      atomic.Bool
	startedNanosVal atomic.Int64
	overrunSet      atomic.Bool
	overrunNanosVal atomic.Int64

	// Serializes processor context cancellation with detachment when the processor returns.
	bodyMu               sync.Mutex
	bodyCancel           context.CancelFunc
	leaseLossInterrupted bool
	cancelInterrupted    bool
}

func newTaskExecution(
	ctx context.Context,
	rec spi.TaskRecord,
	settings *executionSettings,
	onFinished func(*taskExecution),
	nanoTime func() int64,
) (*taskExecution, error) {
	if nanoTime == nil {
		nanoTime = monotonicNanos
	}
	view, err := settings.names.view(ctx, rec)
	if err != nil {
		return nil, err
	}
	stepsCopy := make(map[string]StepResult, len(rec.Steps))
	maps.Copy(stepsCopy, rec.Steps)

	reg := settings.registry.get(view.TypeName())
	cancelCtx := reg != nil && reg.taskType.CancelContext()

	exec := &taskExecution{
		record:        rec,
		view:          view,
		settings:      settings,
		onFinished:    onFinished,
		nanoTime:      nanoTime,
		cancelContext: cancelCtx,
		steps:         stepsCopy,
	}
	if rec.CancelRequestedAt != nil {
		exec.cancelRequested.Store(true)
	}
	if rec.CancelReason != nil {
		exec.cancelReason = *rec.CancelReason
	}
	return exec, nil
}

func (e *taskExecution) taskID() int64           { return e.record.ID }
func (e *taskExecution) revision() int           { return e.record.Revision }
func (e *taskExecution) queueID() int            { return e.record.QueueID }
func (e *taskExecution) lostLease() bool         { return e.leaseLost.Load() }
func (e *taskExecution) isReporting() bool       { return e.reporting.Load() }
func (e *taskExecution) isCancelRequested() bool { return e.cancelRequested.Load() }

func (e *taskExecution) maxRunTime() *time.Duration {
	return e.record.MaxRunTime
}

func (e *taskExecution) startedNanos() (int64, bool) {
	if !e.startedSet.Load() {
		return 0, false
	}
	return e.startedNanosVal.Load(), true
}

func (e *taskExecution) overrunSinceNanos() (int64, bool) {
	if !e.overrunSet.Load() {
		return 0, false
	}
	return e.overrunNanosVal.Load(), true
}

func (e *taskExecution) markOverrun(nanos int64) {
	e.overrunNanosVal.Store(nanos)
	e.overrunSet.Store(true)
}

func (e *taskExecution) requestCancel(reason string) {
	if reason != "" {
		e.cancelMu.Lock()
		e.cancelReason = reason
		e.cancelMu.Unlock()
	}
	e.cancelRequested.Store(true)
	e.cancelBody(false)
}

func (e *taskExecution) markLeaseLost() {
	e.leaseLost.Store(true)
	e.cancelBody(true)
}

func (e *taskExecution) cancelReasonText() string {
	e.cancelMu.Lock()
	r := e.cancelReason
	e.cancelMu.Unlock()
	if r != "" {
		return r
	}
	return "cancel requested"
}

func (e *taskExecution) hasCancelReason() bool {
	e.cancelMu.Lock()
	r := e.cancelReason
	e.cancelMu.Unlock()
	return r != ""
}

func (e *taskExecution) cancelBody(leaseLoss bool) {
	if !e.cancelContext {
		return
	}
	e.bodyMu.Lock()
	defer e.bodyMu.Unlock()
	if e.bodyCancel != nil && (leaseLoss || !e.cancelInterrupted) {
		e.bodyCancel()
		if leaseLoss {
			e.leaseLossInterrupted = true
		} else {
			e.cancelInterrupted = true
		}
	}
}

func (e *taskExecution) run(leaseCtx context.Context, freeSlot func()) {
	if freeSlot == nil {
		freeSlot = func() {}
	}
	defer func() {
		if e.onFinished != nil {
			e.onFinished(e)
		}
	}()

	started := e.nanoTime()
	e.startedNanosVal.Store(started)
	e.startedSet.Store(true)

	runnerID := 0
	if e.record.RunnerID != nil {
		runnerID = *e.record.RunnerID
	}
	e.settings.observer.emit(EventStarted{Task: e.view, RunnerID: runnerID})

	reg := e.settings.registry.get(e.view.TypeName())
	if reg == nil {
		freeSlot()
		e.reporting.Store(true)
		e.deferTask(leaseCtx, "no processor registered for "+e.view.TypeName())
		return
	}

	failure, stack, wasLeaseLossInterrupted := e.executeProcessor(reg)

	freeSlot()
	e.reporting.Store(true)

	if wasLeaseLossInterrupted {
		e.fail(leaseCtx, NewLeaseLostError(fmt.Sprintf("lease of task %d was lost", e.record.ID)), "")
	} else if failure == nil {
		e.succeed(leaseCtx, started)
	} else {
		e.fail(leaseCtx, failure, stack)
	}
}

func (e *taskExecution) executeProcessor(reg *registration) (err error, stack string, leaseLossInterrupted bool) {
	procCtx := context.Background()
	var procCancel context.CancelFunc
	if e.cancelContext {
		procCtx, procCancel = context.WithCancel(context.Background())
		defer procCancel()
	}

	e.bodyMu.Lock()
	if e.leaseLost.Load() {
		e.bodyMu.Unlock()
		return NewLeaseLostError(fmt.Sprintf("lease of task %d was lost", e.record.ID)), "", false
	}
	e.bodyCancel = procCancel
	if e.cancelContext && e.cancelRequested.Load() && !e.cancelInterrupted {
		procCancel()
		e.cancelInterrupted = true
	}
	e.bodyMu.Unlock()

	defer func() {
		if r := recover(); r != nil {
			stack = string(debug.Stack())
			err = &panicError{value: r}
		}
		e.bodyMu.Lock()
		e.bodyCancel = nil
		leaseLossInterrupted = e.leaseLossInterrupted
		e.bodyMu.Unlock()
	}()

	tc := &TaskContext{exec: e}
	err = reg.run(procCtx, tc, e.settings.codecs, e.record.EncodedPayload)
	return err, "", false
}

func (e *taskExecution) deferTask(ctx context.Context, reason string) {
	e.settings.logger.Error("task cannot run on this runner, deferring", "task", e.record.ID, "reason", reason, "delay", deferUnknownDelay)
	e.apply(func() (bool, error) {
		return e.settings.store.Reschedule(ctx, e.record.ID, e.record.Revision, e.settings.clock.Now().UTC().Add(deferUnknownDelay))
	})
	id := e.record.ID
	e.settings.status.issue(IssueUnknownType, reason, &id)
	e.settings.observer.emit(EventDeferred{
		ID:     e.record.ID,
		Queue:  e.view.Queue(),
		Type:   e.view.TypeName(),
		Reason: reason,
	})
}

func (e *taskExecution) succeed(ctx context.Context, started int64) {
	rearm := e.rearmEffect()
	// A fixed-delay re-arm must commit atomically with its own ack, so it bypasses AckBatcher.
	outcome := e.apply(func() (bool, error) {
		if rearm == nil {
			return e.settings.acks.ack(ctx, e.record.ID, e.record.Revision)
		}
		return e.settings.store.Ack(ctx, e.record.ID, e.record.Revision, e.settings.keepSucceeded, e.settings.keepPayload, rearm)
	})
	if outcome == OutcomeLost {
		e.settings.logger.Warn("task completed but its lease was lost, it may run again", "task", e.record.ID)
	}
	runTime := time.Duration(max(int64(0), e.nanoTime()-started))
	e.settings.observer.emit(EventSucceeded{
		Task:    e.view,
		RunTime: runTime,
		Outcome: outcome,
	})
}

func (e *taskExecution) rearmEffect() *spi.ScheduleEffect {
	if !isFixedDelayOccurrence(&e.record) {
		return nil
	}
	raw := e.record.Headers[fixedDelayHeader]
	d, err := parseISODuration(raw)
	if err != nil {
		detail := fmt.Sprintf("schedule %s not re-armed: unreadable %s header", *e.record.ScheduleID, fixedDelayHeader)
		id := e.record.ID
		e.settings.status.issue(IssueScheduleRearm, detail, &id)
		e.settings.logger.Error(detail, "task", e.record.ID)
		return nil
	}
	return rearmEffect(&e.record, e.settings.clock.Now().UTC().Add(d))
}

func (e *taskExecution) fail(ctx context.Context, err error, stack string) {
	if resched, ok := errors.AsType[*RescheduleError](err); ok {
		// A cancel request wins over a voluntary reschedule so self-rescheduling tasks remain cancellable.
		if e.cancelRequested.Load() {
			e.settings.logger.Debug("task rescheduled itself while a cancel was requested", "task", e.record.ID)
			e.cancelled(ctx, e.cancelReasonText())
			return
		}
		due := timeutil.After(e.settings.clock.Now().UTC(), resched.Delay)
		e.settings.logger.Info("rescheduling task", "task", e.record.ID, "due_at", due)
		outcome := e.apply(func() (bool, error) {
			return e.settings.store.Reschedule(ctx, e.record.ID, e.record.Revision, due)
		})
		e.settings.observer.emit(EventRescheduled{Task: e.view, DueAt: due, Outcome: outcome})
		return
	}

	if _, ok := errors.AsType[*LeaseLostError](err); ok {
		e.settings.logger.Warn("task stopped", "task", e.record.ID, "err", failureText(e.settings.failureDetail, err))
		e.settings.observer.emit(EventRetrying{
			Task:    e.view,
			Err:     eventError(e.settings.failureDetail, err),
			RetryAt: e.settings.clock.Now().UTC(),
			Outcome: OutcomeLost,
		})
		return
	}

	if cancelledErr, ok := errors.AsType[*CancelledError](err); ok {
		reason := e.cancelReasonText()
		if e.settings.failureDetail == FailureDetailFull {
			reason = storedtext.Clean(cancelledErr.Error())
		}
		e.cancelled(ctx, reason)
		return
	}

	if e.cancelRequested.Load() {
		e.settings.logger.Debug("task stopped while a cancel was requested",
			"task", e.record.ID, "err", failureText(e.settings.failureDetail, err))
		e.cancelled(ctx, e.cancelReasonText())
		return
	}

	if _, ok := errors.AsType[*UnrecoverableError](err); ok {
		e.die(ctx, err, "unrecoverable: "+failureText(e.settings.failureDetail, err), stack)
		return
	}

	if _, ok := errors.AsType[*DataError](err); ok {
		e.die(ctx, err, "payload: "+failureText(e.settings.failureDetail, err), stack)
		return
	}

	decision := e.decide(err)
	if decision.Dead {
		e.die(ctx, err, decision.Reason, stack)
		return
	}
	e.retry(ctx, err, decision.Delay, stack)
}

func (e *taskExecution) cancelled(ctx context.Context, given string) {
	reason := given
	if !e.hasCancelReason() {
		reason = e.storedCancelReason(ctx, given)
	}
	e.settings.logger.Info("task cancelled", "task", e.record.ID, "reason", reason)
	pause := pauseEffect(&e.record)
	outcome := e.apply(func() (bool, error) {
		return e.settings.store.FinishCancelled(ctx, e.record.ID, e.record.Revision, &reason, true, pause)
	})
	e.settings.observer.emit(EventCancelled{Task: e.view, Reason: reason, Outcome: outcome})
	e.afterTerminal(StateCancelled, outcome, pause)
}

func (e *taskExecution) storedCancelReason(ctx context.Context, fallback string) string {
	rec, err := e.settings.inspection.Task(ctx, e.record.ID)
	if err != nil || rec == nil || rec.CancelReason == nil {
		return fallback
	}
	return *rec.CancelReason
}

func (e *taskExecution) decide(err error) RetryDecision {
	policy := e.settings.retryPolicies.resolve(e.record.RetryPolicy)
	if policy == nil {
		name := ""
		if e.record.RetryPolicy != nil {
			name = *e.record.RetryPolicy
		}
		id := e.record.ID
		e.settings.status.issue(IssueRetryPolicy, "unknown retry policy "+name, &id)
		e.settings.logger.Warn("task names unknown retry policy, using default", "task", e.record.ID, "policy", name)
		policy = e.settings.retryPolicies.defaultPolicy()
	}
	var decision RetryDecision
	var panicked any
	func() {
		defer func() {
			if r := recover(); r != nil {
				panicked = r
			}
		}()
		decision = policy.Decide(e.view, err)
	}()
	if panicked != nil {
		pErr := &panicError{value: panicked}
		desc := failureText(e.settings.failureDetail, pErr)
		e.settings.logger.Error("retry policy panicked, retrying immediately", "task", e.record.ID, "err", desc)
		id := e.record.ID
		e.settings.status.issue(IssueRetryPolicy, desc, &id)
		return RetryAfter(0)
	}
	return decision
}

func (e *taskExecution) retry(ctx context.Context, err error, delay time.Duration, stack string) {
	retryAt := timeutil.After(e.settings.clock.Now().UTC(), delay)
	e.settings.logger.Warn("task failed",
		"task", e.record.ID, "attempt", e.record.Attempts, "max_attempts", e.record.MaxAttempts,
		"err", failureText(e.settings.failureDetail, err))
	pause := pauseEffect(&e.record)
	info := failureInfoFromErr(e.settings.failureDetail, e.record.Attempts, e.settings.clock.Now().UTC(), err, stack)
	outcome, ok := e.applyFail(ctx, info, &retryAt, pause)
	if !ok {
		e.settings.observer.emit(EventRetrying{
			Task:    e.view,
			Err:     eventError(e.settings.failureDetail, err),
			RetryAt: retryAt,
			Outcome: OutcomeUnknown,
		})
		return
	}
	switch outcome {
	case spi.FailRetried:
		e.settings.observer.emit(EventRetrying{
			Task:    e.view,
			Err:     eventError(e.settings.failureDetail, err),
			RetryAt: retryAt,
			Outcome: OutcomeApplied,
		})
	case spi.FailDead:
		e.settings.observer.emit(EventDied{
			Task:    e.view,
			Err:     eventError(e.settings.failureDetail, err),
			Reason:  "attempts exhausted",
			Outcome: OutcomeApplied,
		})
		e.afterTerminal(StateDead, OutcomeApplied, pause)
	case spi.FailLost:
		e.settings.observer.emit(EventRetrying{
			Task:    e.view,
			Err:     eventError(e.settings.failureDetail, err),
			RetryAt: retryAt,
			Outcome: OutcomeLost,
		})
	}
}

func (e *taskExecution) die(ctx context.Context, err error, given string, stack string) {
	reason := given
	if reason == "" {
		reason = "no reason given"
	}
	e.settings.logger.Error("task failed and will not be retried",
		"task", e.record.ID, "reason", reason, "err", failureText(e.settings.failureDetail, err))
	pause := pauseEffect(&e.record)
	info := failureInfoFromErr(e.settings.failureDetail, e.record.Attempts, e.settings.clock.Now().UTC(), err, stack)
	failRes, ok := e.applyFail(ctx, info, nil, pause)
	outcome := OutcomeUnknown
	if ok {
		if failRes == spi.FailLost {
			outcome = OutcomeLost
		} else {
			outcome = OutcomeApplied
		}
	}
	e.settings.observer.emit(EventDied{
		Task:    e.view,
		Err:     eventError(e.settings.failureDetail, err),
		Reason:  reason,
		Outcome: outcome,
	})
	e.afterTerminal(StateDead, outcome, pause)
}

func (e *taskExecution) afterTerminal(state TaskState, outcome EventOutcome, pause *spi.ScheduleEffect) {
	if outcome != OutcomeApplied || pause == nil || !pause.IsApplied() {
		return
	}
	detail := fmt.Sprintf("schedule %s paused: occurrence ended %s", *e.record.ScheduleID, state.String())
	id := e.record.ID
	e.settings.status.issue(IssueSchedulePaused, detail, &id)
	e.settings.logger.Warn(detail)
}

func (e *taskExecution) applyFail(ctx context.Context, info FailureInfo, retryAt *time.Time, pause *spi.ScheduleEffect) (spi.FailOutcome, bool) {
	res, err := e.settings.store.Fail(ctx, e.record.ID, e.record.Revision, info, retryAt, e.settings.keepDead, pause)
	if err != nil {
		e.logStoreError(err)
		return 0, false
	}
	if res == spi.FailLost {
		e.settings.logger.Warn("task failed but its lease was lost", "task", e.record.ID)
	}
	return res, true
}

func (e *taskExecution) apply(transition func() (bool, error)) EventOutcome {
	applied, err := transition()
	if err != nil {
		e.logStoreError(err)
		return OutcomeUnknown
	}
	if applied {
		return OutcomeApplied
	}
	id := e.record.ID
	e.settings.status.issue(IssueLeaseLost, "transition rejected, the lease was taken over", &id)
	return OutcomeLost
}

func (e *taskExecution) logStoreError(err error) {
	if e.settings.status.storeError(err) {
		e.settings.logger.Error("unable to update task state, outcome is unknown; if not applied, lease expiration will retry it",
			"task", e.record.ID, "err", err)
	} else {
		e.settings.logger.Error("unable to update task state, outcome is unknown (repeated store error)",
			"task", e.record.ID, "error", err.Error())
	}
}

// parseISODuration parses Java Duration.toString() / timeutil.FormatISODuration strings
// such as "PT5S", "PT1H30M", "PT0.5S", or "P1DT2H".
func parseISODuration(s string) (time.Duration, error) {
	if s == "" {
		return 0, fmt.Errorf("empty ISO duration")
	}
	neg := false
	rest := s
	if rest[0] == '-' {
		neg = true
		rest = rest[1:]
	} else if rest[0] == '+' {
		rest = rest[1:]
	}
	if len(rest) < 2 || rest[0] != 'P' {
		return 0, fmt.Errorf("invalid ISO duration %q", s)
	}
	rest = rest[1:]

	var total time.Duration
	matchedAny := false
	inTime := false

	for len(rest) > 0 {
		if rest[0] == 'T' {
			if inTime {
				return 0, fmt.Errorf("invalid ISO duration %q", s)
			}
			inTime = true
			rest = rest[1:]
			if len(rest) == 0 {
				return 0, fmt.Errorf("invalid ISO duration %q", s)
			}
			continue
		}
		i := 0
		hasDot := false
		for i < len(rest) && ((rest[i] >= '0' && rest[i] <= '9') || rest[i] == '.') {
			if rest[i] == '.' {
				if hasDot {
					return 0, fmt.Errorf("invalid ISO duration %q", s)
				}
				hasDot = true
			}
			i++
		}
		if i == 0 || i >= len(rest) {
			return 0, fmt.Errorf("invalid ISO duration %q", s)
		}
		numStr := rest[:i]
		unit := rest[i]
		rest = rest[i+1:]

		if !inTime {
			if unit != 'D' || hasDot {
				return 0, fmt.Errorf("invalid ISO duration %q", s)
			}
			days, err := strconv.ParseInt(numStr, 10, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid ISO duration %q: %w", s, err)
			}
			total += time.Duration(days) * 24 * time.Hour
			matchedAny = true
			continue
		}

		switch unit {
		case 'H':
			if hasDot {
				return 0, fmt.Errorf("invalid ISO duration %q", s)
			}
			h, err := strconv.ParseInt(numStr, 10, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid ISO duration %q: %w", s, err)
			}
			total += time.Duration(h) * time.Hour
		case 'M':
			if hasDot {
				return 0, fmt.Errorf("invalid ISO duration %q", s)
			}
			m, err := strconv.ParseInt(numStr, 10, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid ISO duration %q: %w", s, err)
			}
			total += time.Duration(m) * time.Minute
		case 'S':
			if !hasDot {
				sec, err := strconv.ParseInt(numStr, 10, 64)
				if err != nil {
					return 0, fmt.Errorf("invalid ISO duration %q: %w", s, err)
				}
				total += time.Duration(sec) * time.Second
			} else {
				parts := strings.SplitN(numStr, ".", 2)
				sec, err := strconv.ParseInt(parts[0], 10, 64)
				if err != nil {
					return 0, fmt.Errorf("invalid ISO duration %q: %w", s, err)
				}
				fracStr := parts[1]
				if len(fracStr) == 0 {
					return 0, fmt.Errorf("invalid ISO duration %q", s)
				}
				if len(fracStr) > 9 {
					fracStr = fracStr[:9]
				}
				for len(fracStr) < 9 {
					fracStr += "0"
				}
				nanos, err := strconv.ParseInt(fracStr, 10, 64)
				if err != nil {
					return 0, fmt.Errorf("invalid ISO duration %q: %w", s, err)
				}
				total += time.Duration(sec)*time.Second + time.Duration(nanos)
			}
		default:
			return 0, fmt.Errorf("invalid ISO duration %q", s)
		}
		matchedAny = true
	}

	if !matchedAny {
		return 0, fmt.Errorf("invalid ISO duration %q", s)
	}
	if neg {
		total = -total
	}
	return total, nil
}
