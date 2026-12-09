package spi

import (
	"context"
	"fmt"
	"maps"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
)

// StoreInfo identifies a store engine and its schema version.
type StoreInfo struct {
	Engine        string
	SchemaVersion int
}

// EnqueueOutcomeKind classifies the outcome of ExecutionStore.Enqueue.
type EnqueueOutcomeKind int

const (
	EnqueueStored EnqueueOutcomeKind = iota
	EnqueueExists
	EnqueueDuplicateKey
)

// EnqueueOutcome is the atomic answer to ExecutionStore.Enqueue.
type EnqueueOutcome struct {
	Kind       EnqueueOutcomeKind
	ExistingID int64
}

// OutcomeStored returns an EnqueueOutcome indicating the task was stored.
func OutcomeStored() EnqueueOutcome { return EnqueueOutcome{Kind: EnqueueStored} }

// OutcomeExists returns an EnqueueOutcome indicating the ID already exists.
func OutcomeExists() EnqueueOutcome { return EnqueueOutcome{Kind: EnqueueExists} }

// OutcomeDuplicateKey returns an EnqueueOutcome indicating existingID holds the unique key.
func OutcomeDuplicateKey(existingID int64) EnqueueOutcome {
	return EnqueueOutcome{Kind: EnqueueDuplicateKey, ExistingID: existingID}
}

// FailOutcome is the atomic answer to ExecutionStore.Fail and FailExpired.
type FailOutcome int

const (
	FailRetried FailOutcome = iota
	FailDead
	FailLost
)

// String returns the canonical name of the fail outcome.
func (o FailOutcome) String() string {
	switch o {
	case FailRetried:
		return "RETRIED"
	case FailDead:
		return "DEAD"
	case FailLost:
		return "LOST"
	default:
		return fmt.Sprintf("FailOutcome(%d)", int(o))
	}
}

// CommitOutcome is the atomic answer to ScheduleStore.CommitSchedule.
type CommitOutcome int

const (
	CommitStored CommitOutcome = iota
	CommitSkipped
	CommitNotCommitted
)

// String returns the canonical name of the commit outcome.
func (o CommitOutcome) String() string {
	switch o {
	case CommitStored:
		return "STORED"
	case CommitSkipped:
		return "SKIPPED"
	case CommitNotCommitted:
		return "NOT_COMMITTED"
	default:
		return fmt.Sprintf("CommitOutcome(%d)", int(o))
	}
}

// QueueGrant specifies one queue's first-pass share and total cap in a ClaimRequest.
type QueueGrant struct {
	QueueID int
	Share   int
	Cap     int
}

// Validate checks 0 <= Share <= Cap.
func (g QueueGrant) Validate() error {
	if g.Share < 0 || g.Cap < 0 || g.Share > g.Cap {
		return btherr.Validation("queue grant requires 0 <= share <= cap")
	}
	return nil
}

// ClaimRequest describes an atomic multi-queue claim operation.
// KnownTypeIDs == nil accepts all types; an empty non-nil map accepts no types.
type ClaimRequest struct {
	Grants       []QueueGrant
	Count        int
	Lease        time.Duration
	RunnerID     int
	KnownTypeIDs map[int]struct{}
}

// Validate checks the request grants and count invariants.
func (r ClaimRequest) Validate() error {
	if len(r.Grants) == 0 {
		return btherr.Validation("grants must not be empty")
	}
	seen := make(map[int]struct{}, len(r.Grants))
	for _, g := range r.Grants {
		if err := g.Validate(); err != nil {
			return err
		}
		if _, dup := seen[g.QueueID]; dup {
			return btherr.Validation("duplicate queue grant")
		}
		seen[g.QueueID] = struct{}{}
	}
	return RequireCount(r.Count)
}

// LeaseRef identifies a leased task by its ID and fenced revision.
type LeaseRef struct {
	ID       int64
	Revision int
}

// LeaseStatus reports whether a lease is still owned and whether cancellation was requested.
type LeaseStatus struct {
	ID              int64
	Owned           bool
	CancelRequested bool
}

// PromoteResult reports how many tasks were promoted and the earliest remaining due time.
type PromoteResult struct {
	Moved   int
	NextDue *time.Time
}

// ExpiredLease describes a leased task whose lease has expired.
type ExpiredLease struct {
	ID              int64
	Revision        int
	Attempts        int
	MaxAttempts     int
	QueueID         int
	TypeID          int
	CancelRequested bool
}

// ExpiredTask identifies a task moved to EXPIRED because its startBy deadline passed.
type ExpiredTask struct {
	ID      int64
	QueueID int
	TypeID  int
}

// RunnerRecord describes a registered runner in the store's runner registry.
type RunnerRecord struct {
	ID         int
	Label      string
	StartedAt  time.Time
	LastSeenAt time.Time
	Running    int
	Accepting  bool
	QueueIDs   map[int]struct{}
	TypeIDs    map[int]struct{}
}

// Clone returns a copy of r with cloned ID sets.
func (r RunnerRecord) Clone() RunnerRecord {
	out := r
	out.QueueIDs = maps.Clone(r.QueueIDs)
	if out.QueueIDs == nil {
		out.QueueIDs = map[int]struct{}{}
	}
	out.TypeIDs = maps.Clone(r.TypeIDs)
	if out.TypeIDs == nil {
		out.TypeIDs = map[int]struct{}{}
	}
	return out
}

// TaskPage holds one page of a cursor-paged task listing.
type TaskPage struct {
	Items []TaskRecord
	Next  *string
}

// TaskStore provides store metadata, schema initialization, ID allocation, and name registries.
type TaskStore interface {
	Info() StoreInfo
	Init(ctx context.Context) error
	AllocateIDs(ctx context.Context, count int) (int64, error)
	AllocateRunnerID(ctx context.Context, label string, queueIDs, typeIDs map[int]struct{}) (int, error)
	QueueID(ctx context.Context, name string) (int, error)
	TypeID(ctx context.Context, name string) (int, error)
	QueueNames(ctx context.Context) (map[int]string, error)
	TypeNames(ctx context.Context) (map[int]string, error)
}

// ExecutionStore provides the atomic task lifecycle transitions used by clients and runners.
type ExecutionStore interface {
	TaskStore
	Enqueue(ctx context.Context, task TaskRecord) (EnqueueOutcome, error)
	EnqueueAll(ctx context.Context, tasks []TaskRecord) ([]EnqueueOutcome, error)
	Claim(ctx context.Context, req ClaimRequest) ([]TaskRecord, error)
	Renew(ctx context.Context, leases []LeaseRef, lease time.Duration) ([]LeaseStatus, error)
	Ack(ctx context.Context, id int64, revision int, keep, keepPayload bool, effect *ScheduleEffect) (bool, error)
	AckAll(ctx context.Context, leases []LeaseRef, keep, keepPayload bool) ([]bool, error)
	Fail(ctx context.Context, id int64, revision int, failure FailureInfo, retryAt *time.Time, keepDead bool, effect *ScheduleEffect) (FailOutcome, error)
	FailExpired(ctx context.Context, id int64, revision int, failure FailureInfo, retryAt *time.Time, keepDead bool, effect *ScheduleEffect) (FailOutcome, error)
	Reschedule(ctx context.Context, id int64, revision int, dueAt time.Time) (bool, error)
	Unclaim(ctx context.Context, id int64, revision int) (bool, error)
	SaveSteps(ctx context.Context, id int64, revision int, steps map[string]StepResult) (bool, error)
	Progress(ctx context.Context, id int64, revision int, progress *string) (bool, error)
	FinishCancelled(ctx context.Context, id int64, revision int, reason *string, keepPayload bool, effect *ScheduleEffect) (bool, error)
	FinishCancelledExpired(ctx context.Context, id int64, revision int, reason *string, keepPayload bool, effect *ScheduleEffect) (bool, error)
}

// MaintenanceStore provides background housekeeping operations.
type MaintenanceStore interface {
	TaskStore
	Promote(ctx context.Context, limit int) (PromoteResult, error)
	Reclaim(ctx context.Context, limit int) ([]ExpiredLease, error)
	Purge(ctx context.Context, state TaskState, retention time.Duration, limit int) (int64, error)
	ReleaseKeys(ctx context.Context, limit int) (int, error)
	Expire(ctx context.Context, limit int) ([]ExpiredTask, error)
	PurgeRunners(ctx context.Context, staleAfter time.Duration) (int, error)
}

// ScheduleStore persists recurring schedule definitions and commits occurrences atomically.
type ScheduleStore interface {
	TaskStore
	PutSchedule(ctx context.Context, def StoredSchedule, nextFireAt, keepUntil time.Time) (PutScheduleResult, error)
	DeleteSchedule(ctx context.Context, scheduleID string, expectedRevision *int64) (ScheduleOutcome, error)
	NextFireTimes(ctx context.Context) (map[string]time.Time, error)
	DueSchedules(ctx context.Context, upTo time.Time, limit int) ([]DueSchedule, error)
	CommitSchedule(ctx context.Context, due DueSchedule, nextFireAt time.Time, occurrence TaskRecord) (CommitOutcome, error)
	Schedules(ctx context.Context, afterID *string, limit int) ([]ScheduleEntry, error)
	UpcomingSchedules(ctx context.Context, limit int) ([]ScheduleEntry, error)
	Schedule(ctx context.Context, scheduleID string) (*ScheduleEntry, error)
	PauseSchedule(ctx context.Context, scheduleID string, expectedRevision *int64) (ScheduleOutcome, error)
	ResumeSchedule(ctx context.Context, scheduleID string, expectedRevision *int64, nextFireAt *time.Time) (ScheduleOutcome, error)
	TriggerSchedule(ctx context.Context, scheduleID string, expectedRevision *int64, fireAt time.Time) (ScheduleOutcome, error)
	SetNextFire(ctx context.Context, scheduleID string, revision int64, expectedFire, nextFireAt time.Time) (bool, error)
}

// InspectionStore provides read-only inspection queries over tasks and counts.
type InspectionStore interface {
	TaskStore
	Task(ctx context.Context, id int64) (*TaskRecord, error)
	IDHighWaterMark(ctx context.Context) (int64, error)
	TaskByKey(ctx context.Context, key string) (*TaskRecord, error)
	HoldsKey(ctx context.Context, id int64, key string) (bool, error)
	Counts(ctx context.Context) (map[int]StateCounts, error)
	QueuedByType(ctx context.Context) (map[int]map[int]int64, error)
	Tasks(ctx context.Context, state TaskState, queueID *int, cursor *string, limit int) (TaskPage, error)
}

// AdminStore provides operator mutations and runner registry operations.
type AdminStore interface {
	TaskStore
	Cancel(ctx context.Context, id int64, revision int, reason *string, effect *ScheduleEffect) (CancelOutcome, error)
	Retry(ctx context.Context, id int64, revision int) (RetryOutcome, error)
	Delete(ctx context.Context, id int64, revision int, effect *ScheduleEffect) (DeleteOutcome, error)
	PauseQueue(ctx context.Context, queueID int, paused bool) error
	Queues(ctx context.Context) ([]QueueInfo, error)
	Heartbeat(ctx context.Context, runnerID int, label string, queueIDs, typeIDs map[int]struct{}, running int, accepting bool) error
	Runners(ctx context.Context) ([]RunnerRecord, error)
}

// FullStore combines all store SPI interfaces implemented by every store engine.
type FullStore interface {
	ExecutionStore
	MaintenanceStore
	ScheduleStore
	InspectionStore
	AdminStore
}
