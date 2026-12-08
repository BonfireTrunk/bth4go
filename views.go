package bth

import (
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

// TaskView is the application-facing view of a task with queue and type names resolved.
type TaskView struct {
	record spi.TaskRecord
	queue  string
	typ    string
}

// NewTaskView constructs a TaskView from a TaskRecord and resolved names (useful in tests and fakes).
func NewTaskView(rec spi.TaskRecord, queue, typeName string) TaskView {
	if rec.PayloadVersion == 0 {
		rec.PayloadVersion = 1
	}
	if rec.MaxAttempts == 0 {
		rec.MaxAttempts = 1
	}
	return TaskView{record: rec.Clone(), queue: queue, typ: typeName}
}

// ID returns the task's unique numeric identifier.
func (v TaskView) ID() int64 { return v.record.ID }

// Revision returns the task's monotonic state revision.
func (v TaskView) Revision() int { return v.record.Revision }

// Queue returns the resolved queue name for the task.
func (v TaskView) Queue() string { return v.queue }

// TypeName returns the resolved task type name.
func (v TaskView) TypeName() string { return v.typ }

// PayloadVersion returns the payload schema version recorded on enqueue.
func (v TaskView) PayloadVersion() int { return v.record.PayloadVersion }

// State returns the task's current lifecycle state.
func (v TaskView) State() TaskState { return v.record.State }

// Attempts returns the number of execution attempts started so far.
func (v TaskView) Attempts() int { return v.record.Attempts }

// MaxAttempts returns the maximum number of attempts allowed for the task.
func (v TaskView) MaxAttempts() int { return v.record.MaxAttempts }

// CreatedAt returns the timestamp when the task was created.
func (v TaskView) CreatedAt() *time.Time { return cloneTimePtr(v.record.CreatedAt) }

// DueAt returns the timestamp when a scheduled task becomes eligible to run.
func (v TaskView) DueAt() *time.Time { return cloneTimePtr(v.record.DueAt) }

// StateChangedAt returns the timestamp of the task's most recent state transition.
func (v TaskView) StateChangedAt() *time.Time { return cloneTimePtr(v.record.StateChangedAt) }

// EncodedPayload returns the serialized JSON payload, or nil if absent or cleared.
func (v TaskView) EncodedPayload() *string { return cloneStrPtr(v.record.EncodedPayload) }

// RunnerID returns the ID of the runner currently holding the lease, or nil.
func (v TaskView) RunnerID() *int { return cloneIntPtr(v.record.RunnerID) }

// LeaseUntil returns the current lease expiration timestamp, or nil.
func (v TaskView) LeaseUntil() *time.Time { return cloneTimePtr(v.record.LeaseUntil) }

// ClaimedAt returns the timestamp when the current lease was claimed, or nil.
func (v TaskView) ClaimedAt() *time.Time { return cloneTimePtr(v.record.ClaimedAt) }

// Account returns the optional account/tenant identifier attached to the task.
func (v TaskView) Account() *string { return cloneStrPtr(v.record.Account) }

// UniqueKey returns the optional deduplication key held by the task.
func (v TaskView) UniqueKey() *string { return cloneStrPtr(v.record.UniqueKey) }

// KeyKeep returns the duration the unique key is retained after completion, or nil.
func (v TaskView) KeyKeep() *time.Duration { return cloneDurPtr(v.record.KeyKeep) }

// KeyUntil returns the timestamp until which the unique key remains held, or nil.
func (v TaskView) KeyUntil() *time.Time { return cloneTimePtr(v.record.KeyUntil) }

// RetryPolicy returns the optional named retry policy attached to the task.
func (v TaskView) RetryPolicy() *string { return cloneStrPtr(v.record.RetryPolicy) }

// ScheduleID returns the recurring schedule ID that produced this task, or nil.
func (v TaskView) ScheduleID() *string { return cloneStrPtr(v.record.ScheduleID) }

// RetryOf returns the original task ID if this task was created via retry, or nil.
func (v TaskView) RetryOf() *int64 { return cloneInt64Ptr(v.record.RetryOf) }

// StartBy returns the deadline by which the task must start before expiring, or nil.
func (v TaskView) StartBy() *time.Time { return cloneTimePtr(v.record.StartBy) }

// MaxRunTime returns the optional maximum execution time for a single attempt.
func (v TaskView) MaxRunTime() *time.Duration { return cloneDurPtr(v.record.MaxRunTime) }

// CancelRequestedAt returns the timestamp when cancellation was requested, or nil.
func (v TaskView) CancelRequestedAt() *time.Time { return cloneTimePtr(v.record.CancelRequestedAt) }

// CancelReason returns the optional cancellation reason string.
func (v TaskView) CancelReason() *string { return cloneStrPtr(v.record.CancelReason) }

// Progress returns the optional operator-visible progress note.
func (v TaskView) Progress() *string { return cloneStrPtr(v.record.Progress) }

// LastFailure returns the most recent failure recorded for the task, or nil.
func (v TaskView) LastFailure() *FailureInfo { return v.record.LastFailure() }

// Headers returns a copy of the task's headers (non-nil empty map when unset).
func (v TaskView) Headers() map[string]string {
	if len(v.record.Headers) == 0 {
		return map[string]string{}
	}
	return maps.Clone(v.record.Headers)
}

// Steps returns a copy of the task's completed steps.
func (v TaskView) Steps() map[string]StepResult {
	if len(v.record.Steps) == 0 {
		return map[string]StepResult{}
	}
	out := make(map[string]StepResult, len(v.record.Steps))
	for k, s := range v.record.Steps {
		out[k] = StepResult{At: s.At, Result: cloneStrPtr(s.Result)}
	}
	return out
}

// Failures returns a copy of the task's recorded failures, oldest first.
func (v TaskView) Failures() []FailureInfo {
	if len(v.record.Failures) == 0 {
		return nil
	}
	return v.record.Clone().Failures
}

// String formats a concise diagnostic summary of the task.
func (v TaskView) String() string {
	return fmt.Sprintf("Task[#%d, %s, queue=%s, %s, attempts=%d/%d]",
		v.record.ID, v.typ, v.queue, v.record.State, v.record.Attempts, v.record.MaxAttempts)
}

// TaskViewPage holds one page of TaskView results and the opaque cursor for the next page.
type TaskViewPage struct {
	Items []TaskView
	Next  *string
}

// ScheduleView is the operator-facing view of a recurring schedule.
type ScheduleView struct {
	ID          string
	Revision    int64
	TypeName    string
	Queue       string
	Account     *string
	Cron        *string
	Zone        *string
	Misfire     Misfire
	FixedDelay  *time.Duration
	Overlap     Overlap
	Paused      bool
	NextFireAt  time.Time
	MaxAttempts int
	MaxRunTime  *time.Duration
}

// ScheduleViewPage holds one page of ScheduleView results and the cursor for the next page.
type ScheduleViewPage struct {
	Items []ScheduleView
	Next  *string
}

// RunnerView describes a registered runner with resolved queue and type names.
type RunnerView struct {
	ID         int
	Label      string
	StartedAt  time.Time
	LastSeenAt time.Time
	Running    int
	Accepting  bool
	Queues     []string
	Types      []string
}

// UnservedWork describes queued tasks that no live accepting runner currently covers.
// Type is nil when no live accepting runner processes the entire queue.
type UnservedWork struct {
	Queue   string
	Type    *string
	Waiting int64
}

// RunnerHealthStatus is the lifecycle state reported by BackgroundRunner.Health.
type RunnerHealthStatus int

const (
	RunnerStatusNew RunnerHealthStatus = iota
	RunnerStatusRunning
	RunnerStatusQuiet
	RunnerStatusStopping
	RunnerStatusStopped
)

// String returns the canonical uppercase runner health status name.
func (s RunnerHealthStatus) String() string {
	switch s {
	case RunnerStatusNew:
		return "NEW"
	case RunnerStatusRunning:
		return "RUNNING"
	case RunnerStatusQuiet:
		return "QUIET"
	case RunnerStatusStopping:
		return "STOPPING"
	case RunnerStatusStopped:
		return "STOPPED"
	default:
		return fmt.Sprintf("RunnerHealthStatus(%d)", int(s))
	}
}

// RunnerHealth is a point-in-time health snapshot of one BackgroundRunner.
type RunnerHealth struct {
	Status            RunnerHealthStatus
	RunnerID          int
	RunningTasks      int
	AbandonedAttempts int
	LastClaimAt       *time.Time
	LastMaintenanceAt *time.Time
	LastStoreErrorAt  *time.Time
	LastStoreError    *string
	IssueCount        int
}

// IssueKind identifies the category of a runner-local operational issue.
type IssueKind string

const (
	IssueUnknownType               IssueKind = "unknown-type"
	IssueStoreError                IssueKind = "store-error"
	IssueLeaseLost                 IssueKind = "lease-lost"
	IssueRetryPolicy               IssueKind = "retry-policy"
	IssueExecutorRejected          IssueKind = "executor-rejected"
	IssueAttemptAbandoned          IssueKind = "attempt-abandoned"
	IssueCorruptTask               IssueKind = "corrupt-task"
	IssueResourceSignalUnavailable IssueKind = "resource-signal-unavailable"
	IssueScheduleMisfire           IssueKind = "schedule-misfire"
	IssueScheduleOverlap           IssueKind = "schedule-overlap"
	IssueSchedulePaused            IssueKind = "schedule-paused"
	IssueScheduleRearm             IssueKind = "schedule-rearm"
	IssueScheduleBroken            IssueKind = "schedule-broken"
)

// Text returns the canonical kebab-case issue kind string sent over the admin API.
func (k IssueKind) Text() string { return string(k) }

// Issue is an operator-visible event recorded in memory by a runner (bounded to the last 100).
type Issue struct {
	At     time.Time
	Kind   IssueKind
	Detail string
	TaskID *int64
}

// EventOutcome reports whether the store applied an attempt's terminal or retry transition.
type EventOutcome int

const (
	OutcomeApplied EventOutcome = iota
	OutcomeLost
	OutcomeUnknown
)

// String returns the canonical uppercase outcome name.
func (o EventOutcome) String() string {
	switch o {
	case OutcomeApplied:
		return "APPLIED"
	case OutcomeLost:
		return "LOST"
	case OutcomeUnknown:
		return "UNKNOWN"
	default:
		return fmt.Sprintf("EventOutcome(%d)", int(o))
	}
}

// TaskEvent is emitted to a runner's TaskObserver. Always include a default branch in type switches.
type TaskEvent interface {
	taskEvent()
}

// EventStarted is emitted when a claimed task's processor is about to run.
type EventStarted struct {
	Task     TaskView
	RunnerID int
}

// EventSucceeded is emitted when a processor returns nil.
type EventSucceeded struct {
	Task    TaskView
	RunTime time.Duration
	Outcome EventOutcome
}

// EventRetrying is emitted when an attempt failed and is scheduled to retry.
type EventRetrying struct {
	Task    TaskView
	Err     error
	RetryAt time.Time
	Outcome EventOutcome
}

// EventDied is emitted when a task ends DEAD.
type EventDied struct {
	Task    TaskView
	Err     error
	Reason  string
	Outcome EventOutcome
}

// EventRescheduled is emitted when a processor returned RescheduleError.
type EventRescheduled struct {
	Task    TaskView
	DueAt   time.Time
	Outcome EventOutcome
}

// EventCancelled is emitted when a task ends CANCELLED.
type EventCancelled struct {
	Task    TaskView
	Reason  string
	Outcome EventOutcome
}

// EventExpired is emitted when maintenance expires a task past startBy.
type EventExpired struct {
	ID    int64
	Queue string
	Type  string
}

// EventLeaseExpired is emitted when maintenance recovers an expired lease.
type EventLeaseExpired struct {
	ID          int64
	Queue       string
	Type        string
	Attempts    int
	MaxAttempts int
	Dead        bool
}

// EventDeferred is emitted when a runner has no processor for a claimed task and reschedules it.
type EventDeferred struct {
	ID     int64
	Queue  string
	Type   string
	Reason string
}

// EventScheduleFired is emitted when a recurring definition commits a new occurrence.
type EventScheduleFired struct {
	ScheduleID string
	TaskID     int64
	FireAt     time.Time
}

// EventPurged is emitted when maintenance purges finished tasks past retention.
type EventPurged struct {
	State TaskState
	Count int64
}

func (EventStarted) taskEvent()       {}
func (EventSucceeded) taskEvent()     {}
func (EventRetrying) taskEvent()      {}
func (EventDied) taskEvent()          {}
func (EventRescheduled) taskEvent()   {}
func (EventCancelled) taskEvent()     {}
func (EventExpired) taskEvent()       {}
func (EventLeaseExpired) taskEvent()  {}
func (EventDeferred) taskEvent()      {}
func (EventScheduleFired) taskEvent() {}
func (EventPurged) taskEvent()        {}

// TaskObserver receives lifecycle TaskEvents from a BackgroundRunner.
type TaskObserver interface {
	OnEvent(event TaskEvent)
}

// TaskObserverFunc adapts a function to TaskObserver.
type TaskObserverFunc func(event TaskEvent)

// OnEvent calls f(event).
func (f TaskObserverFunc) OnEvent(event TaskEvent) { f(event) }

// LoggingTaskObserver logs every TaskEvent as a structured slog line.
type LoggingTaskObserver struct {
	logger *slog.Logger
}

// NewLoggingTaskObserver constructs a LoggingTaskObserver writing to logger (defaults to slog.Default()).
func NewLoggingTaskObserver(logger *slog.Logger) *LoggingTaskObserver {
	if logger == nil {
		logger = slog.Default()
	}
	return &LoggingTaskObserver{logger: logger}
}

// OnEvent writes one structured log record for event.
func (o *LoggingTaskObserver) OnEvent(event TaskEvent) {
	switch e := event.(type) {
	case EventStarted:
		o.logger.Debug("task started", "task", e.Task.ID(), "type", e.Task.TypeName(), "queue", e.Task.Queue(), "runner", e.RunnerID, "attempt", e.Task.Attempts())
	case EventSucceeded:
		o.logger.Info("task succeeded", "task", e.Task.ID(), "type", e.Task.TypeName(), "queue", e.Task.Queue(), "run_time", e.RunTime, "outcome", e.Outcome.String())
	case EventRetrying:
		o.logger.Warn("task retrying", "task", e.Task.ID(), "type", e.Task.TypeName(), "queue", e.Task.Queue(), "retry_at", e.RetryAt, "outcome", e.Outcome.String(), "err", e.Err)
	case EventDied:
		o.logger.Error("task died", "task", e.Task.ID(), "type", e.Task.TypeName(), "queue", e.Task.Queue(), "reason", e.Reason, "outcome", e.Outcome.String(), "err", e.Err)
	case EventRescheduled:
		o.logger.Info("task rescheduled", "task", e.Task.ID(), "type", e.Task.TypeName(), "queue", e.Task.Queue(), "due_at", e.DueAt, "outcome", e.Outcome.String())
	case EventCancelled:
		o.logger.Info("task cancelled", "task", e.Task.ID(), "type", e.Task.TypeName(), "queue", e.Task.Queue(), "reason", e.Reason, "outcome", e.Outcome.String())
	case EventExpired:
		o.logger.Warn("task expired", "task", e.ID, "type", e.Type, "queue", e.Queue)
	case EventLeaseExpired:
		o.logger.Warn("task lease expired", "task", e.ID, "type", e.Type, "queue", e.Queue, "attempts", e.Attempts, "max_attempts", e.MaxAttempts, "dead", e.Dead)
	case EventDeferred:
		o.logger.Warn("task deferred", "task", e.ID, "type", e.Type, "queue", e.Queue, "reason", e.Reason)
	case EventScheduleFired:
		o.logger.Debug("schedule fired", "schedule", e.ScheduleID, "task", e.TaskID, "fire_at", e.FireAt)
	case EventPurged:
		o.logger.Info("tasks purged", "state", e.State.String(), "count", e.Count)
	}
}

type observers struct {
	delegate TaskObserver
	logger   *slog.Logger
}

func newObservers(delegate TaskObserver, logger *slog.Logger) *observers {
	if logger == nil {
		logger = slog.Default()
	}
	return &observers{delegate: delegate, logger: logger}
}

func (o *observers) emit(event TaskEvent) {
	if o == nil || o.delegate == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			o.logger.Error("task observer panicked", "panic", r)
		}
	}()
	o.delegate.OnEvent(event)
}

func sortedStrings(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}
