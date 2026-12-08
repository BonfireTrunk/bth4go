// Package storetest provides shared conformance, runner, and fault-injection contract test suites
// for spi.FullStore implementations.
package storetest

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

// FaultCut specifies where in a store call or server round trip a fault is injected.
type FaultCut int

const (
	// CutNone lets the request proceed normally.
	CutNone FaultCut = iota
	// CutBefore aborts before the request reaches the store or server; nothing changed.
	CutBefore
	// CutAfter lets the store or server complete the work, then drops the reply with a store error.
	CutAfter
)

// String returns the canonical lowercase name of the cut.
func (c FaultCut) String() string {
	switch c {
	case CutNone:
		return "none"
	case CutBefore:
		return "before"
	case CutAfter:
		return "after"
	default:
		return "unknown"
	}
}

// FaultController controls deterministic, random, or full-outage fault injection across fault points.
// *FaultPlan is the standard implementation.
type FaultController interface {
	Count()
	CutAt(point int, cut FaultCut)
	FailRandomly(seed uint64, probability float64, maxFaults int)
	Down()
	Disarm()
	Reached() int
	Fired() bool
	Faults() int
}

type faultMode int

const (
	faultModeOff faultMode = iota
	faultModeCount
	faultModeCut
	faultModeRandom
	faultModeDown
)

// FaultPlan decides which fault point of a store call fails and how.
// Points are counted across all goroutines while armed.
type FaultPlan struct {
	mu          sync.Mutex
	mode        faultMode
	reached     int
	target      int
	cut         FaultCut
	fired       bool
	rng         *rand.Rand
	probability float64
	budget      int
	faults      int
}

var _ FaultController = (*FaultPlan)(nil)

// Count counts reached fault points until Disarm without cutting any.
func (p *FaultPlan) Count() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armLocked(faultModeCount)
}

// CutAt cuts the 1-indexed point reached from now on using cut.
func (p *FaultPlan) CutAt(point int, cut FaultCut) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armLocked(faultModeCut)
	p.target = point
	p.cut = cut
}

// FailRandomly cuts each reached point with the given probability, choosing CutBefore or CutAfter
// with equal chance, until maxFaults cuts have been injected.
func (p *FaultPlan) FailRandomly(seed uint64, probability float64, maxFaults int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armLocked(faultModeRandom)
	p.rng = rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	p.probability = probability
	p.budget = maxFaults
}

// Down cuts every point with CutBefore, simulating a total loss of store connectivity.
func (p *FaultPlan) Down() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armLocked(faultModeDown)
}

// Disarm stops counting and cutting while preserving Reached, Fired, and Faults counts.
func (p *FaultPlan) Disarm() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = faultModeOff
}

func (p *FaultPlan) armLocked(mode faultMode) {
	p.mode = mode
	p.reached = 0
	p.fired = false
	p.faults = 0
}

// Reached returns how many fault points were reached since the plan was armed.
func (p *FaultPlan) Reached() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reached
}

// Fired reports whether CutAt cut its target point.
func (p *FaultPlan) Fired() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fired
}

// Faults returns how many fault points were cut since the plan was armed.
func (p *FaultPlan) Faults() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.faults
}

// Reach records one fault point and returns CutNone, CutBefore, or CutAfter.
func (p *FaultPlan) Reach() FaultCut {
	if p == nil {
		return CutNone
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	switch p.mode {
	case faultModeOff:
		return CutNone
	case faultModeCount:
		p.reached++
		return CutNone
	case faultModeCut:
		p.reached++
		if p.reached != p.target {
			return CutNone
		}
		p.fired = true
		p.faults++
		return p.cut
	case faultModeRandom:
		p.reached++
		if p.faults >= p.budget || p.rng.Float64() >= p.probability {
			return CutNone
		}
		p.faults++
		if p.rng.IntN(2) == 0 {
			return CutBefore
		}
		return CutAfter
	default:
		p.reached++
		p.faults++
		return CutBefore
	}
}

// Faulty pairs two views of one isolated store namespace: Store whose calls Plan cuts,
// and Plain which never fails and is used to prepare and verify state.
type Faulty struct {
	Store spi.FullStore
	Plain spi.FullStore
	Plan  FaultController
}

// FaultDecision decides per spi.FullStore method name whether and how to fail a call.
type FaultDecision func(method string) FaultCut

// FaultyStore wraps an spi.FullStore and injects store errors before or after whole method calls.
type FaultyStore struct {
	real     spi.FullStore
	decision FaultDecision
}

var _ spi.FullStore = (*FaultyStore)(nil)

// NewFaultyStore wraps real so every fallible store call consults plan.Reach().
func NewFaultyStore(real spi.FullStore, plan *FaultPlan) *FaultyStore {
	return NewFaultyStoreWithDecision(real, func(string) FaultCut {
		return plan.Reach()
	})
}

// NewFaultyStoreWithDecision wraps real so every fallible store call consults decision(method).
func NewFaultyStoreWithDecision(real spi.FullStore, decision FaultDecision) *FaultyStore {
	return &FaultyStore{real: real, decision: decision}
}

func (f *FaultyStore) decide(method string) FaultCut {
	if f.decision == nil {
		return CutNone
	}
	return f.decision(method)
}

func callFaulty[T any](f *FaultyStore, method string, fn func() (T, error)) (T, error) {
	var zero T
	cut := f.decide(method)
	if cut == CutBefore {
		return zero, spi.StoreErrorf("injected fault before %s", method)
	}
	res, err := fn()
	if err != nil {
		return zero, err
	}
	if cut == CutAfter {
		return zero, spi.StoreErrorf("injected fault after %s", method)
	}
	return res, nil
}

func callFaultyErr(f *FaultyStore, method string, fn func() error) error {
	cut := f.decide(method)
	if cut == CutBefore {
		return spi.StoreErrorf("injected fault before %s", method)
	}
	if err := fn(); err != nil {
		return err
	}
	if cut == CutAfter {
		return spi.StoreErrorf("injected fault after %s", method)
	}
	return nil
}

// Info returns the underlying store metadata.
func (f *FaultyStore) Info() spi.StoreInfo { return f.real.Info() }

// Init delegates Init with fault injection.
func (f *FaultyStore) Init(ctx context.Context) error {
	return callFaultyErr(f, "Init", func() error { return f.real.Init(ctx) })
}

// AllocateIDs delegates AllocateIDs with fault injection.
func (f *FaultyStore) AllocateIDs(ctx context.Context, count int) (int64, error) {
	return callFaulty(f, "AllocateIDs", func() (int64, error) { return f.real.AllocateIDs(ctx, count) })
}

// AllocateRunnerID delegates AllocateRunnerID with fault injection.
func (f *FaultyStore) AllocateRunnerID(ctx context.Context, label string, queueIDs, typeIDs map[int]struct{}) (int, error) {
	return callFaulty(f, "AllocateRunnerID", func() (int, error) { return f.real.AllocateRunnerID(ctx, label, queueIDs, typeIDs) })
}

// QueueID delegates QueueID with fault injection.
func (f *FaultyStore) QueueID(ctx context.Context, name string) (int, error) {
	return callFaulty(f, "QueueID", func() (int, error) { return f.real.QueueID(ctx, name) })
}

// TypeID delegates TypeID with fault injection.
func (f *FaultyStore) TypeID(ctx context.Context, name string) (int, error) {
	return callFaulty(f, "TypeID", func() (int, error) { return f.real.TypeID(ctx, name) })
}

// QueueNames delegates QueueNames with fault injection.
func (f *FaultyStore) QueueNames(ctx context.Context) (map[int]string, error) {
	return callFaulty(f, "QueueNames", func() (map[int]string, error) { return f.real.QueueNames(ctx) })
}

// TypeNames delegates TypeNames with fault injection.
func (f *FaultyStore) TypeNames(ctx context.Context) (map[int]string, error) {
	return callFaulty(f, "TypeNames", func() (map[int]string, error) { return f.real.TypeNames(ctx) })
}

// Enqueue delegates Enqueue with fault injection.
func (f *FaultyStore) Enqueue(ctx context.Context, task spi.TaskRecord) (spi.EnqueueOutcome, error) {
	return callFaulty(f, "Enqueue", func() (spi.EnqueueOutcome, error) { return f.real.Enqueue(ctx, task) })
}

// EnqueueAll delegates EnqueueAll with fault injection.
func (f *FaultyStore) EnqueueAll(ctx context.Context, tasks []spi.TaskRecord) ([]spi.EnqueueOutcome, error) {
	return callFaulty(f, "EnqueueAll", func() ([]spi.EnqueueOutcome, error) { return f.real.EnqueueAll(ctx, tasks) })
}

// Claim delegates Claim with fault injection.
func (f *FaultyStore) Claim(ctx context.Context, req spi.ClaimRequest) ([]spi.TaskRecord, error) {
	return callFaulty(f, "Claim", func() ([]spi.TaskRecord, error) { return f.real.Claim(ctx, req) })
}

// Renew delegates Renew with fault injection.
func (f *FaultyStore) Renew(ctx context.Context, leases []spi.LeaseRef, lease time.Duration) ([]spi.LeaseStatus, error) {
	return callFaulty(f, "Renew", func() ([]spi.LeaseStatus, error) { return f.real.Renew(ctx, leases, lease) })
}

// Ack delegates Ack with fault injection.
func (f *FaultyStore) Ack(ctx context.Context, id int64, revision int, keep, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	return callFaulty(f, "Ack", func() (bool, error) { return f.real.Ack(ctx, id, revision, keep, keepPayload, effect) })
}

// AckAll delegates AckAll with fault injection.
func (f *FaultyStore) AckAll(ctx context.Context, leases []spi.LeaseRef, keep, keepPayload bool) ([]bool, error) {
	return callFaulty(f, "AckAll", func() ([]bool, error) { return f.real.AckAll(ctx, leases, keep, keepPayload) })
}

// Fail delegates Fail with fault injection.
func (f *FaultyStore) Fail(ctx context.Context, id int64, revision int, failure spi.FailureInfo, retryAt *time.Time, keepDead bool, effect *spi.ScheduleEffect) (spi.FailOutcome, error) {
	return callFaulty(f, "Fail", func() (spi.FailOutcome, error) {
		return f.real.Fail(ctx, id, revision, failure, retryAt, keepDead, effect)
	})
}

// FailExpired delegates FailExpired with fault injection.
func (f *FaultyStore) FailExpired(ctx context.Context, id int64, revision int, failure spi.FailureInfo, retryAt *time.Time, keepDead bool, effect *spi.ScheduleEffect) (spi.FailOutcome, error) {
	return callFaulty(f, "FailExpired", func() (spi.FailOutcome, error) {
		return f.real.FailExpired(ctx, id, revision, failure, retryAt, keepDead, effect)
	})
}

// Reschedule delegates Reschedule with fault injection.
func (f *FaultyStore) Reschedule(ctx context.Context, id int64, revision int, dueAt time.Time) (bool, error) {
	return callFaulty(f, "Reschedule", func() (bool, error) { return f.real.Reschedule(ctx, id, revision, dueAt) })
}

// Unclaim delegates Unclaim with fault injection.
func (f *FaultyStore) Unclaim(ctx context.Context, id int64, revision int) (bool, error) {
	return callFaulty(f, "Unclaim", func() (bool, error) { return f.real.Unclaim(ctx, id, revision) })
}

// SaveSteps delegates SaveSteps with fault injection.
func (f *FaultyStore) SaveSteps(ctx context.Context, id int64, revision int, steps map[string]spi.StepResult) (bool, error) {
	return callFaulty(f, "SaveSteps", func() (bool, error) { return f.real.SaveSteps(ctx, id, revision, steps) })
}

// Progress delegates Progress with fault injection.
func (f *FaultyStore) Progress(ctx context.Context, id int64, revision int, progress *string) (bool, error) {
	return callFaulty(f, "Progress", func() (bool, error) { return f.real.Progress(ctx, id, revision, progress) })
}

// FinishCancelled delegates FinishCancelled with fault injection.
func (f *FaultyStore) FinishCancelled(ctx context.Context, id int64, revision int, reason *string, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	return callFaulty(f, "FinishCancelled", func() (bool, error) {
		return f.real.FinishCancelled(ctx, id, revision, reason, keepPayload, effect)
	})
}

// FinishCancelledExpired delegates FinishCancelledExpired with fault injection.
func (f *FaultyStore) FinishCancelledExpired(ctx context.Context, id int64, revision int, reason *string, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	return callFaulty(f, "FinishCancelledExpired", func() (bool, error) {
		return f.real.FinishCancelledExpired(ctx, id, revision, reason, keepPayload, effect)
	})
}

// Promote delegates Promote with fault injection.
func (f *FaultyStore) Promote(ctx context.Context, limit int) (spi.PromoteResult, error) {
	return callFaulty(f, "Promote", func() (spi.PromoteResult, error) { return f.real.Promote(ctx, limit) })
}

// Reclaim delegates Reclaim with fault injection.
func (f *FaultyStore) Reclaim(ctx context.Context, limit int) ([]spi.ExpiredLease, error) {
	return callFaulty(f, "Reclaim", func() ([]spi.ExpiredLease, error) { return f.real.Reclaim(ctx, limit) })
}

// Purge delegates Purge with fault injection.
func (f *FaultyStore) Purge(ctx context.Context, state spi.TaskState, retention time.Duration, limit int) (int64, error) {
	return callFaulty(f, "Purge", func() (int64, error) { return f.real.Purge(ctx, state, retention, limit) })
}

// ReleaseKeys delegates ReleaseKeys with fault injection.
func (f *FaultyStore) ReleaseKeys(ctx context.Context, limit int) (int, error) {
	return callFaulty(f, "ReleaseKeys", func() (int, error) { return f.real.ReleaseKeys(ctx, limit) })
}

// Expire delegates Expire with fault injection.
func (f *FaultyStore) Expire(ctx context.Context, limit int) ([]spi.ExpiredTask, error) {
	return callFaulty(f, "Expire", func() ([]spi.ExpiredTask, error) { return f.real.Expire(ctx, limit) })
}

// PurgeRunners delegates PurgeRunners with fault injection.
func (f *FaultyStore) PurgeRunners(ctx context.Context, staleAfter time.Duration) (int, error) {
	return callFaulty(f, "PurgeRunners", func() (int, error) { return f.real.PurgeRunners(ctx, staleAfter) })
}

// PutSchedule delegates PutSchedule with fault injection.
func (f *FaultyStore) PutSchedule(ctx context.Context, def spi.StoredSchedule, nextFireAt, keepUntil time.Time) (spi.PutScheduleResult, error) {
	return callFaulty(f, "PutSchedule", func() (spi.PutScheduleResult, error) {
		return f.real.PutSchedule(ctx, def, nextFireAt, keepUntil)
	})
}

// DeleteSchedule delegates DeleteSchedule with fault injection.
func (f *FaultyStore) DeleteSchedule(ctx context.Context, scheduleID string, expectedRevision *int64) (spi.ScheduleOutcome, error) {
	return callFaulty(f, "DeleteSchedule", func() (spi.ScheduleOutcome, error) {
		return f.real.DeleteSchedule(ctx, scheduleID, expectedRevision)
	})
}

// NextFireTimes delegates NextFireTimes with fault injection.
func (f *FaultyStore) NextFireTimes(ctx context.Context) (map[string]time.Time, error) {
	return callFaulty(f, "NextFireTimes", func() (map[string]time.Time, error) { return f.real.NextFireTimes(ctx) })
}

// DueSchedules delegates DueSchedules with fault injection.
func (f *FaultyStore) DueSchedules(ctx context.Context, upTo time.Time, limit int) ([]spi.DueSchedule, error) {
	return callFaulty(f, "DueSchedules", func() ([]spi.DueSchedule, error) { return f.real.DueSchedules(ctx, upTo, limit) })
}

// CommitSchedule delegates CommitSchedule with fault injection.
func (f *FaultyStore) CommitSchedule(ctx context.Context, due spi.DueSchedule, nextFireAt time.Time, occurrence spi.TaskRecord) (spi.CommitOutcome, error) {
	return callFaulty(f, "CommitSchedule", func() (spi.CommitOutcome, error) {
		return f.real.CommitSchedule(ctx, due, nextFireAt, occurrence)
	})
}

// Schedules delegates Schedules with fault injection.
func (f *FaultyStore) Schedules(ctx context.Context, afterID *string, limit int) ([]spi.ScheduleEntry, error) {
	return callFaulty(f, "Schedules", func() ([]spi.ScheduleEntry, error) { return f.real.Schedules(ctx, afterID, limit) })
}

// UpcomingSchedules delegates UpcomingSchedules with fault injection.
func (f *FaultyStore) UpcomingSchedules(ctx context.Context, limit int) ([]spi.ScheduleEntry, error) {
	return callFaulty(f, "UpcomingSchedules", func() ([]spi.ScheduleEntry, error) { return f.real.UpcomingSchedules(ctx, limit) })
}

// Schedule delegates Schedule with fault injection.
func (f *FaultyStore) Schedule(ctx context.Context, scheduleID string) (*spi.ScheduleEntry, error) {
	return callFaulty(f, "Schedule", func() (*spi.ScheduleEntry, error) { return f.real.Schedule(ctx, scheduleID) })
}

// PauseSchedule delegates PauseSchedule with fault injection.
func (f *FaultyStore) PauseSchedule(ctx context.Context, scheduleID string, expectedRevision *int64) (spi.ScheduleOutcome, error) {
	return callFaulty(f, "PauseSchedule", func() (spi.ScheduleOutcome, error) {
		return f.real.PauseSchedule(ctx, scheduleID, expectedRevision)
	})
}

// ResumeSchedule delegates ResumeSchedule with fault injection.
func (f *FaultyStore) ResumeSchedule(ctx context.Context, scheduleID string, expectedRevision *int64, nextFireAt *time.Time) (spi.ScheduleOutcome, error) {
	return callFaulty(f, "ResumeSchedule", func() (spi.ScheduleOutcome, error) {
		return f.real.ResumeSchedule(ctx, scheduleID, expectedRevision, nextFireAt)
	})
}

// TriggerSchedule delegates TriggerSchedule with fault injection.
func (f *FaultyStore) TriggerSchedule(ctx context.Context, scheduleID string, expectedRevision *int64, fireAt time.Time) (spi.ScheduleOutcome, error) {
	return callFaulty(f, "TriggerSchedule", func() (spi.ScheduleOutcome, error) {
		return f.real.TriggerSchedule(ctx, scheduleID, expectedRevision, fireAt)
	})
}

// SetNextFire delegates SetNextFire with fault injection.
func (f *FaultyStore) SetNextFire(ctx context.Context, scheduleID string, revision int64, expectedFire, nextFireAt time.Time) (bool, error) {
	return callFaulty(f, "SetNextFire", func() (bool, error) {
		return f.real.SetNextFire(ctx, scheduleID, revision, expectedFire, nextFireAt)
	})
}

// Task delegates Task with fault injection.
func (f *FaultyStore) Task(ctx context.Context, id int64) (*spi.TaskRecord, error) {
	return callFaulty(f, "Task", func() (*spi.TaskRecord, error) { return f.real.Task(ctx, id) })
}

// IDHighWaterMark delegates IDHighWaterMark with fault injection.
func (f *FaultyStore) IDHighWaterMark(ctx context.Context) (int64, error) {
	return callFaulty(f, "IDHighWaterMark", func() (int64, error) { return f.real.IDHighWaterMark(ctx) })
}

// TaskByKey delegates TaskByKey with fault injection.
func (f *FaultyStore) TaskByKey(ctx context.Context, key string) (*spi.TaskRecord, error) {
	return callFaulty(f, "TaskByKey", func() (*spi.TaskRecord, error) { return f.real.TaskByKey(ctx, key) })
}

// HoldsKey delegates HoldsKey with fault injection.
func (f *FaultyStore) HoldsKey(ctx context.Context, id int64, key string) (bool, error) {
	return callFaulty(f, "HoldsKey", func() (bool, error) { return f.real.HoldsKey(ctx, id, key) })
}

// Counts delegates Counts with fault injection.
func (f *FaultyStore) Counts(ctx context.Context) (map[int]spi.StateCounts, error) {
	return callFaulty(f, "Counts", func() (map[int]spi.StateCounts, error) { return f.real.Counts(ctx) })
}

// QueuedByType delegates QueuedByType with fault injection.
func (f *FaultyStore) QueuedByType(ctx context.Context) (map[int]map[int]int64, error) {
	return callFaulty(f, "QueuedByType", func() (map[int]map[int]int64, error) { return f.real.QueuedByType(ctx) })
}

// Tasks delegates Tasks with fault injection.
func (f *FaultyStore) Tasks(ctx context.Context, state spi.TaskState, queueID *int, cursor *string, limit int) (spi.TaskPage, error) {
	return callFaulty(f, "Tasks", func() (spi.TaskPage, error) { return f.real.Tasks(ctx, state, queueID, cursor, limit) })
}

// Cancel delegates Cancel with fault injection.
func (f *FaultyStore) Cancel(ctx context.Context, id int64, revision int, reason *string, effect *spi.ScheduleEffect) (spi.CancelOutcome, error) {
	return callFaulty(f, "Cancel", func() (spi.CancelOutcome, error) { return f.real.Cancel(ctx, id, revision, reason, effect) })
}

// Retry delegates Retry with fault injection.
func (f *FaultyStore) Retry(ctx context.Context, id int64, revision int) (spi.RetryOutcome, error) {
	return callFaulty(f, "Retry", func() (spi.RetryOutcome, error) { return f.real.Retry(ctx, id, revision) })
}

// Delete delegates Delete with fault injection.
func (f *FaultyStore) Delete(ctx context.Context, id int64, revision int, effect *spi.ScheduleEffect) (spi.DeleteOutcome, error) {
	return callFaulty(f, "Delete", func() (spi.DeleteOutcome, error) { return f.real.Delete(ctx, id, revision, effect) })
}

// PauseQueue delegates PauseQueue with fault injection.
func (f *FaultyStore) PauseQueue(ctx context.Context, queueID int, paused bool) error {
	return callFaultyErr(f, "PauseQueue", func() error { return f.real.PauseQueue(ctx, queueID, paused) })
}

// Queues delegates Queues with fault injection.
func (f *FaultyStore) Queues(ctx context.Context) ([]spi.QueueInfo, error) {
	return callFaulty(f, "Queues", func() ([]spi.QueueInfo, error) { return f.real.Queues(ctx) })
}

// Heartbeat delegates Heartbeat with fault injection.
func (f *FaultyStore) Heartbeat(ctx context.Context, runnerID int, label string, queueIDs, typeIDs map[int]struct{}, running int, accepting bool) error {
	return callFaultyErr(f, "Heartbeat", func() error {
		return f.real.Heartbeat(ctx, runnerID, label, queueIDs, typeIDs, running, accepting)
	})
}

// Runners delegates Runners with fault injection.
func (f *FaultyStore) Runners(ctx context.Context) ([]spi.RunnerRecord, error) {
	return callFaulty(f, "Runners", func() ([]spi.RunnerRecord, error) { return f.real.Runners(ctx) })
}
