package bthtest

import (
	"cmp"
	"context"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

const (
	defaultRegistryBound = math.MaxInt16
	maxFailures          = 20
	inMemorySchemaVer    = 1
	minCursorEpochSec    = -31557014167219200
	maxCursorEpochSec    = 31556889864403199
)

var _ spi.FullStore = (*InMemoryStore)(nil)

// Option configures an InMemoryStore.
type Option func(*InMemoryStore)

// WithClock sets the clock used by the store. Nil is ignored and keeps the default system clock.
func WithClock(clock spi.Clock) Option {
	return func(s *InMemoryStore) {
		if clock != nil {
			s.clock = clock
		}
	}
}

// WithRegistryBound sets the maximum queue and type ID the store allocates.
// Non-positive values are ignored and keep the default bound (32767).
func WithRegistryBound(maxID int) Option {
	return func(s *InMemoryStore) {
		if maxID > 0 {
			s.registryBound = maxID
		}
	}
}

type recurringEntry struct {
	definition spi.StoredSchedule
	nextFireAt time.Time
	occurrence *int64
	triggered  bool
}

type keptKey struct {
	id    int64
	until time.Time
}

type cursorPosition struct {
	at time.Time
	id int64
}

// InMemoryStore is an in-memory spi.FullStore implementation for tests.
// Every operation runs under a single mutex and reads time from its configured spi.Clock.
type InMemoryStore struct {
	clock         spi.Clock
	registryBound int

	mu                sync.Mutex
	initialized       bool
	schemaVersion     *int
	tasks             map[int64]spi.TaskRecord
	corrupted         map[int64]bool
	keyHolders        map[string]int64
	keptKeys          map[string]keptKey
	recurring         map[string]recurringEntry
	queueIDs          map[string]int
	registeredQueues  map[int]struct{}
	typeIDs           map[string]int
	pausedQueues      map[int]struct{}
	runners           map[int]spi.RunnerRecord
	nextTaskID        int64
	nextRunnerID      int
	nextQueueID       int
	nextTypeID        int
	recurringRevision int64
}

// NewInMemoryStore creates an empty InMemoryStore configured by opts.
func NewInMemoryStore(opts ...Option) *InMemoryStore {
	s := &InMemoryStore{
		clock:            spi.SystemClock(),
		registryBound:    defaultRegistryBound,
		tasks:            make(map[int64]spi.TaskRecord),
		corrupted:        make(map[int64]bool),
		keyHolders:       make(map[string]int64),
		keptKeys:         make(map[string]keptKey),
		recurring:        make(map[string]recurringEntry),
		queueIDs:         make(map[string]int),
		registeredQueues: make(map[int]struct{}),
		typeIDs:          make(map[string]int),
		pausedQueues:     make(map[int]struct{}),
		runners:          make(map[int]spi.RunnerRecord),
		nextTaskID:       1,
		nextRunnerID:     1,
		nextQueueID:      1,
		nextTypeID:       1,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// Info reports the engine name and expected schema version.
func (s *InMemoryStore) Info() spi.StoreInfo {
	return spi.StoreInfo{Engine: "in-memory", SchemaVersion: inMemorySchemaVer}
}

// Init initializes or verifies the store's schema version.
func (s *InMemoryStore) Init(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.schemaVersion != nil {
		if *s.schemaVersion != inMemorySchemaVer {
			return spi.StoreErrorf("in-memory store has schema version %d, expected %d", *s.schemaVersion, inMemorySchemaVer)
		}
		return nil
	}
	if s.initialized || len(s.tasks) > 0 || len(s.queueIDs) > 0 || len(s.typeIDs) > 0 || len(s.recurring) > 0 {
		return spi.StoreErrorf("in-memory store schema version is missing, expected %d", inMemorySchemaVer)
	}
	v := inMemorySchemaVer
	s.schemaVersion = &v
	s.initialized = true
	return nil
}

// AllocateIDs reserves count contiguous task IDs starting from the returned ID.
func (s *InMemoryStore) AllocateIDs(_ context.Context, count int) (int64, error) {
	if err := spi.RequireCount(count); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	first := s.nextTaskID
	s.nextTaskID += int64(count)
	return first, nil
}

// IDHighWaterMark returns the first task ID not yet handed out by AllocateIDs.
func (s *InMemoryStore) IDHighWaterMark(_ context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nextTaskID, nil
}

// AllocateRunnerID registers a new accepting runner and returns its unique ID.
func (s *InMemoryStore) AllocateRunnerID(_ context.Context, label string, queueIDs, typeIDs map[int]struct{}) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	id := s.nextRunnerID
	s.nextRunnerID++
	now := s.nowLocked()
	s.runners[id] = spi.RunnerRecord{
		ID:         id,
		Label:      label,
		StartedAt:  now,
		LastSeenAt: now,
		Running:    0,
		Accepting:  true,
		QueueIDs:   cloneIntSet(queueIDs),
		TypeIDs:    cloneIntSet(typeIDs),
	}
	return id, nil
}

// QueueID resolves or registers a queue name to its permanent numeric ID.
func (s *InMemoryStore) QueueID(_ context.Context, name string) (int, error) {
	if err := spi.RequireName("queue", name); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.queueIDs[name]; ok {
		return existing, nil
	}
	if s.nextQueueID > s.registryBound {
		return 0, spi.StoreErrorf("too many queue names registered, the limit is %d", s.registryBound)
	}
	id := s.nextQueueID
	s.nextQueueID++
	s.queueIDs[name] = id
	s.registeredQueues[id] = struct{}{}
	return id, nil
}

// TypeID resolves or registers a task type name to its permanent numeric ID.
func (s *InMemoryStore) TypeID(_ context.Context, name string) (int, error) {
	if err := spi.RequireName("type", name); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.typeIDs[name]; ok {
		return existing, nil
	}
	if s.nextTypeID > s.registryBound {
		return 0, spi.StoreErrorf("too many type names registered, the limit is %d", s.registryBound)
	}
	id := s.nextTypeID
	s.nextTypeID++
	s.typeIDs[name] = id
	return id, nil
}

// QueueNames returns a snapshot mapping every registered queue ID to its name.
func (s *InMemoryStore) QueueNames(_ context.Context) (map[int]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return invertRegistry(s.queueIDs), nil
}

// TypeNames returns a snapshot mapping every registered type ID to its name.
func (s *InMemoryStore) TypeNames(_ context.Context) (map[int]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return invertRegistry(s.typeIDs), nil
}

// Enqueue stores a single task, enforcing ID and unique-key uniqueness.
func (s *InMemoryStore) Enqueue(_ context.Context, task spi.TaskRecord) (spi.EnqueueOutcome, error) {
	if err := spi.RequireKey(task.UniqueKey); err != nil {
		return spi.EnqueueOutcome{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enqueueLocked(task, nil), nil
}

// EnqueueAll stores tasks in order and returns one outcome per task.
func (s *InMemoryStore) EnqueueAll(_ context.Context, tasks []spi.TaskRecord) ([]spi.EnqueueOutcome, error) {
	for _, task := range tasks {
		if err := spi.RequireKey(task.UniqueKey); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]spi.EnqueueOutcome, len(tasks))
	for i, task := range tasks {
		out[i] = s.enqueueLocked(task, nil)
	}
	return out, nil
}

// Claim atomically leases queued tasks according to the two-pass grant algorithm.
func (s *InMemoryStore) Claim(_ context.Context, req spi.ClaimRequest) ([]spi.TaskRecord, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowLocked()
	claimed := make([]spi.TaskRecord, 0)
	got := make([]int, len(req.Grants))
	filled := make([]bool, len(req.Grants))
	totalTaken := 0

	for i, grant := range req.Grants {
		if totalTaken >= req.Count {
			break
		}
		if _, paused := s.pausedQueues[grant.QueueID]; paused || grant.Share == 0 {
			continue
		}
		take := min(grant.Share, req.Count-totalTaken)
		got[i] = s.claimQueueLocked(req, grant, take, now, &claimed)
		totalTaken += got[i]
		filled[i] = got[i] == take && take > 0
	}
	for i, grant := range req.Grants {
		if totalTaken >= req.Count {
			break
		}
		if !filled[i] {
			continue
		}
		take := min(req.Count-totalTaken, grant.Cap-got[i])
		if take <= 0 {
			continue
		}
		more := s.claimQueueLocked(req, grant, take, now, &claimed)
		got[i] += more
		totalTaken += more
	}
	return claimed, nil
}

// Renew extends unexpired leases that still match their revision and reports cancel requests.
func (s *InMemoryStore) Renew(_ context.Context, leases []spi.LeaseRef, lease time.Duration) ([]spi.LeaseStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowLocked()
	until := now.Add(lease)
	out := make([]spi.LeaseStatus, len(leases))
	for i, ref := range leases {
		t, ok := s.tasks[ref.ID]
		if !ok || !fenced(t, ref.Revision) || t.LeaseUntil == nil || !t.LeaseUntil.After(now) {
			out[i] = spi.LeaseStatus{ID: ref.ID}
			continue
		}
		updated := t.Clone()
		updated.LeaseUntil = new(until)
		s.saveLocked(updated)
		out[i] = spi.LeaseStatus{
			ID:              ref.ID,
			Owned:           true,
			CancelRequested: t.CancelRequestedAt != nil,
		}
	}
	return out, nil
}

// Ack completes a leased task as SUCCEEDED (or removes it when keep is false) and applies effect atomically.
func (s *InMemoryStore) Ack(_ context.Context, id int64, revision int, keep, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ackLocked(id, revision, keep, keepPayload, effect), nil
}

// AckAll completes each leased task in leases without a schedule effect.
func (s *InMemoryStore) AckAll(_ context.Context, leases []spi.LeaseRef, keep, keepPayload bool) ([]bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]bool, len(leases))
	for i, ref := range leases {
		out[i] = s.ackLocked(ref.ID, ref.Revision, keep, keepPayload, nil)
	}
	return out, nil
}

// Fail records a failure on a leased task, rescheduling it for retryAt or ending it DEAD.
func (s *InMemoryStore) Fail(_ context.Context, id int64, revision int, failure spi.FailureInfo, retryAt *time.Time, keepDead bool, effect *spi.ScheduleEffect) (spi.FailOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[id]
	if !ok || !fenced(t, revision) {
		return spi.FailLost, nil
	}
	return s.failLocked(t, failure, retryAt, keepDead, effect), nil
}

// FailExpired records a failure on a leased task only if its lease is currently expired.
func (s *InMemoryStore) FailExpired(_ context.Context, id int64, revision int, failure spi.FailureInfo, retryAt *time.Time, keepDead bool, effect *spi.ScheduleEffect) (spi.FailOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[id]
	now := s.nowLocked()
	if !ok || !fenced(t, revision) || (t.LeaseUntil != nil && t.LeaseUntil.After(now)) {
		return spi.FailLost, nil
	}
	return s.failLocked(t, failure, retryAt, keepDead, effect), nil
}

// Reschedule moves a leased task back to SCHEDULED at dueAt and refunds its attempt.
func (s *InMemoryStore) Reschedule(_ context.Context, id int64, revision int, dueAt time.Time) (bool, error) {
	if err := spi.RequireDue(&dueAt); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.backToWaitingLocked(id, revision, spi.StateScheduled, &dueAt), nil
}

// Unclaim returns a leased task to QUEUED with its due time unchanged and refunds its attempt.
func (s *InMemoryStore) Unclaim(_ context.Context, id int64, revision int) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.backToWaitingLocked(id, revision, spi.StateQueued, nil), nil
}

// SaveSteps replaces the durable step map of a leased task without changing its revision.
func (s *InMemoryStore) SaveSteps(_ context.Context, id int64, revision int, steps map[string]spi.StepResult) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[id]
	if !ok || !fenced(t, revision) {
		return false, nil
	}
	after := t.Clone()
	after.Steps = steps
	s.saveLocked(after)
	return true, nil
}

// Progress updates the progress text of a leased task without changing its revision.
func (s *InMemoryStore) Progress(_ context.Context, id int64, revision int, progress *string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[id]
	if !ok || !fenced(t, revision) {
		return false, nil
	}
	after := t.Clone()
	after.Progress = cloneStringPtr(progress)
	s.saveLocked(after)
	return true, nil
}

// FinishCancelled moves a leased task to CANCELLED and applies effect atomically.
func (s *InMemoryStore) FinishCancelled(_ context.Context, id int64, revision int, reason *string, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finishCancelledLocked(id, revision, reason, keepPayload, effect, false), nil
}

// FinishCancelledExpired moves an expired leased task to CANCELLED and applies effect atomically.
func (s *InMemoryStore) FinishCancelledExpired(_ context.Context, id int64, revision int, reason *string, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finishCancelledLocked(id, revision, reason, keepPayload, effect, true), nil
}

// Promote moves up to limit due SCHEDULED tasks to QUEUED and reports the earliest remaining due time.
func (s *InMemoryStore) Promote(_ context.Context, limit int) (spi.PromoteResult, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return spi.PromoteResult{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowLocked()
	due := make([]spi.TaskRecord, 0)
	for _, t := range s.tasks {
		if t.State == spi.StateScheduled && t.DueAt != nil && !t.DueAt.After(now) {
			due = append(due, t)
		}
	}
	slices.SortFunc(due, compareByDue)
	if len(due) > limit {
		due = due[:limit]
	}
	for _, t := range due {
		after := t.Clone()
		after.State = spi.StateQueued
		after.Revision++
		after.StateChangedAt = new(now)
		s.saveLocked(after)
	}
	return spi.PromoteResult{Moved: len(due), NextDue: s.nextDueLocked()}, nil
}

// Reclaim lists up to limit leased tasks whose lease has expired, oldest lease first.
func (s *InMemoryStore) Reclaim(_ context.Context, limit int) ([]spi.ExpiredLease, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowLocked()
	expired := make([]spi.TaskRecord, 0)
	for _, t := range s.tasks {
		if t.State == spi.StateLeased && t.LeaseUntil != nil && !t.LeaseUntil.After(now) {
			expired = append(expired, t)
		}
	}
	slices.SortFunc(expired, func(a, b spi.TaskRecord) int {
		if c := a.LeaseUntil.Compare(*b.LeaseUntil); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	if len(expired) > limit {
		expired = expired[:limit]
	}
	out := make([]spi.ExpiredLease, len(expired))
	for i, t := range expired {
		out[i] = spi.ExpiredLease{
			ID:              t.ID,
			Revision:        t.Revision,
			Attempts:        t.Attempts,
			MaxAttempts:     t.MaxAttempts,
			QueueID:         t.QueueID,
			TypeID:          t.TypeID,
			CancelRequested: t.CancelRequestedAt != nil,
		}
	}
	return out, nil
}

// Purge deletes up to limit tasks in terminal state older than retention, retaining active key-keep windows.
func (s *InMemoryStore) Purge(_ context.Context, state spi.TaskState, retention time.Duration, limit int) (int64, error) {
	if err := spi.RequireTerminal(state); err != nil {
		return 0, err
	}
	if err := spi.RequireLimit(limit); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowLocked()
	cutoff := now.Add(-spi.TruncateDurationMillis(retention))
	old := make([]spi.TaskRecord, 0)
	for _, t := range s.tasks {
		if t.State == state && t.StateChangedAt != nil && !t.StateChangedAt.After(cutoff) {
			old = append(old, t)
		}
	}
	slices.SortFunc(old, compareByStateChanged)
	if len(old) > limit {
		old = old[:limit]
	}
	for _, t := range old {
		s.removeKeepingKeyLocked(t, t.KeyUntil, now)
	}
	return int64(len(old)), nil
}

// ReleaseKeys releases up to limit expired unique-key windows on terminal and removed tasks.
func (s *InMemoryStore) ReleaseKeys(_ context.Context, limit int) (int, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowLocked()
	expired := make([]spi.TaskRecord, 0)
	for _, t := range s.tasks {
		if t.State.IsTerminal() && t.KeyUntil != nil && !t.KeyUntil.After(now) {
			expired = append(expired, t)
		}
	}
	slices.SortFunc(expired, func(a, b spi.TaskRecord) int {
		if c := a.KeyUntil.Compare(*b.KeyUntil); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	if len(expired) > limit {
		expired = expired[:limit]
	}
	for _, t := range expired {
		s.releaseKeyLocked(t.ID)
	}

	type keptEntry struct {
		key  string
		kept keptKey
	}
	passed := make([]keptEntry, 0)
	for k, v := range s.keptKeys {
		if !v.until.After(now) {
			passed = append(passed, keptEntry{key: k, kept: v})
		}
	}
	slices.SortFunc(passed, func(a, b keptEntry) int {
		if c := a.kept.until.Compare(b.kept.until); c != 0 {
			return c
		}
		return cmp.Compare(a.kept.id, b.kept.id)
	})
	remaining := limit - len(expired)
	if len(passed) > remaining {
		passed = passed[:remaining]
	}
	for _, p := range passed {
		delete(s.keptKeys, p.key)
	}
	return len(expired) + len(passed), nil
}

// Expire moves up to limit QUEUED or SCHEDULED tasks whose startBy deadline has passed to EXPIRED.
func (s *InMemoryStore) Expire(_ context.Context, limit int) ([]spi.ExpiredTask, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowLocked()
	overdue := make([]spi.TaskRecord, 0)
	for _, t := range s.tasks {
		if (t.State == spi.StateQueued || t.State == spi.StateScheduled) && t.StartBy != nil && !t.StartBy.After(now) {
			overdue = append(overdue, t)
		}
	}
	slices.SortFunc(overdue, func(a, b spi.TaskRecord) int {
		if c := a.StartBy.Compare(*b.StartBy); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	if len(overdue) > limit {
		overdue = overdue[:limit]
	}
	out := make([]spi.ExpiredTask, len(overdue))
	for i, t := range overdue {
		after := t.Clone()
		after.State = spi.StateExpired
		after.Revision++
		after.StateChangedAt = new(now)
		s.finishLocked(t, after, now)
		out[i] = spi.ExpiredTask{ID: t.ID, QueueID: t.QueueID, TypeID: t.TypeID}
	}
	return out, nil
}

// PurgeRunners removes runner rows whose last heartbeat is older than staleAfter.
func (s *InMemoryStore) PurgeRunners(_ context.Context, staleAfter time.Duration) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cutoff := s.nowLocked().Add(-spi.TruncateDurationMillis(staleAfter))
	removed := 0
	for id, r := range s.runners {
		if r.LastSeenAt.Before(cutoff) {
			delete(s.runners, id)
			removed++
		}
	}
	return removed, nil
}

// PutSchedule creates or updates a recurring schedule definition.
func (s *InMemoryStore) PutSchedule(_ context.Context, def spi.StoredSchedule, nextFireAt, keepUntil time.Time) (spi.PutScheduleResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	normDef := def.Normalize()
	old, exists := s.recurring[normDef.ScheduleID]
	sameTiming := exists && old.definition.SameTiming(normDef)

	occurrenceRunning := false
	if sameTiming && old.occurrence != nil {
		if running, ok := s.tasks[*old.occurrence]; ok && !running.State.IsTerminal() {
			occurrenceRunning = true
		}
	}
	keep := sameTiming && (occurrenceRunning || !old.nextFireAt.After(spi.TruncateMillis(keepUntil)))
	fire := spi.TruncateMillis(nextFireAt)
	if keep {
		fire = old.nextFireAt
	}
	var occurrence *int64
	if occurrenceRunning {
		v := *old.occurrence
		occurrence = &v
	}
	if keep && old.definition.EqualDefinition(normDef) && equalInt64Ptr(occurrence, old.occurrence) {
		return spi.PutScheduleResult{Outcome: spi.PutScheduleUnchanged, NextFireAt: fire}, nil
	}

	s.recurringRevision++
	paused := normDef.Paused
	if exists {
		paused = old.definition.Paused
	}
	stored := normDef.WithPaused(paused).WithRevision(s.recurringRevision)
	saved := recurringEntry{
		definition: stored,
		nextFireAt: fire,
		occurrence: occurrence,
		triggered:  keep && old.triggered,
	}
	s.recurring[normDef.ScheduleID] = saved
	outcome := spi.PutScheduleCreated
	if exists {
		outcome = spi.PutScheduleChanged
	}
	return spi.PutScheduleResult{Outcome: outcome, NextFireAt: saved.nextFireAt}, nil
}

// DeleteSchedule removes a recurring schedule when expectedRevision matches (or is nil).
func (s *InMemoryStore) DeleteSchedule(_ context.Context, scheduleID string, expectedRevision *int64) (spi.ScheduleOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	r, ok := s.recurring[scheduleID]
	if outcome, refused := scheduleRefusal(r, ok, expectedRevision); refused {
		return outcome, nil
	}
	delete(s.recurring, scheduleID)
	return spi.ScheduleApplied, nil
}

// NextFireTimes returns every schedule's ID mapped to its next fire time.
func (s *InMemoryStore) NextFireTimes(_ context.Context) (map[string]time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make(map[string]time.Time, len(s.recurring))
	for id, r := range s.recurring {
		out[id] = r.nextFireAt
	}
	return out, nil
}

// DueSchedules returns up to limit unpaused schedules whose next fire time is at or before upTo.
func (s *InMemoryStore) DueSchedules(_ context.Context, upTo time.Time, limit int) ([]spi.DueSchedule, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	bound := spi.TruncateMillis(upTo)
	due := make([]spi.DueSchedule, 0)
	for id, r := range s.recurring {
		if !r.definition.Paused && !r.nextFireAt.After(bound) {
			due = append(due, spi.DueSchedule{
				ScheduleID: id,
				FireAt:     r.nextFireAt,
				Definition: r.definition.Clone(),
				Triggered:  r.triggered,
			})
		}
	}
	slices.SortFunc(due, func(a, b spi.DueSchedule) int {
		if c := a.FireAt.Compare(b.FireAt); c != 0 {
			return c
		}
		return spi.CompareScheduleID(a.ScheduleID, b.ScheduleID)
	})
	if len(due) > limit {
		due = due[:limit]
	}
	return due, nil
}

// CommitSchedule atomically enqueues an occurrence (or skips on duplicate key) and advances the schedule.
func (s *InMemoryStore) CommitSchedule(_ context.Context, due spi.DueSchedule, nextFireAt time.Time, given spi.TaskRecord) (spi.CommitOutcome, error) {
	if err := spi.RequireKey(given.UniqueKey); err != nil {
		return spi.CommitNotCommitted, err
	}
	occurrence := given.Clone()
	if occurrence.ScheduleID == nil {
		occurrence.ScheduleID = new(due.ScheduleID)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	current, ok := s.recurring[due.ScheduleID]
	if !ok ||
		current.definition.Paused ||
		current.definition.Revision != due.Definition.Revision ||
		!current.nextFireAt.Equal(spi.TruncateMillis(due.FireAt)) {
		return spi.CommitNotCommitted, nil
	}
	fireAt := due.FireAt
	outcome := s.enqueueLocked(occurrence, &fireAt)
	if outcome.Kind == spi.EnqueueExists {
		return spi.CommitNotCommitted, nil
	}

	occID := cloneInt64Ptr(current.occurrence)
	if current.definition.IsFixedDelay() {
		if outcome.Kind == spi.EnqueueStored {
			v := occurrence.ID
			occID = &v
		} else if outcome.Kind == spi.EnqueueDuplicateKey && occID == nil {
			if holder, exists := s.tasks[outcome.ExistingID]; exists &&
				!holder.State.IsTerminal() &&
				holder.ScheduleID != nil &&
				*holder.ScheduleID == due.ScheduleID {
				v := outcome.ExistingID
				occID = &v
			}
		}
	}
	s.recurring[due.ScheduleID] = recurringEntry{
		definition: current.definition.Clone(),
		nextFireAt: spi.TruncateMillis(nextFireAt),
		occurrence: occID,
		triggered:  false,
	}
	if outcome.Kind == spi.EnqueueStored {
		return spi.CommitStored, nil
	}
	return spi.CommitSkipped, nil
}

// Schedules lists up to limit schedule definitions ordered by spi.CompareScheduleID after afterID.
func (s *InMemoryStore) Schedules(_ context.Context, afterID *string, limit int) ([]spi.ScheduleEntry, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]spi.ScheduleEntry, 0, len(s.recurring))
	for id, r := range s.recurring {
		if afterID != nil && spi.CompareScheduleID(id, *afterID) <= 0 {
			continue
		}
		out = append(out, spi.ScheduleEntry{
			Definition: r.definition.Clone(),
			NextFireAt: r.nextFireAt,
		})
	}
	slices.SortFunc(out, func(a, b spi.ScheduleEntry) int {
		return spi.CompareScheduleID(a.Definition.ScheduleID, b.Definition.ScheduleID)
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// UpcomingSchedules lists up to limit unpaused schedules ordered by next fire time, then ID.
func (s *InMemoryStore) UpcomingSchedules(_ context.Context, limit int) ([]spi.ScheduleEntry, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]spi.ScheduleEntry, 0, len(s.recurring))
	for _, r := range s.recurring {
		if r.definition.Paused {
			continue
		}
		out = append(out, spi.ScheduleEntry{
			Definition: r.definition.Clone(),
			NextFireAt: r.nextFireAt,
		})
	}
	slices.SortFunc(out, func(a, b spi.ScheduleEntry) int {
		if c := a.NextFireAt.Compare(b.NextFireAt); c != 0 {
			return c
		}
		return spi.CompareScheduleID(a.Definition.ScheduleID, b.Definition.ScheduleID)
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// Schedule returns the schedule entry for scheduleID, or nil if it does not exist.
func (s *InMemoryStore) Schedule(_ context.Context, scheduleID string) (*spi.ScheduleEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	r, ok := s.recurring[scheduleID]
	if !ok {
		return nil, nil
	}
	return &spi.ScheduleEntry{
		Definition: r.definition.Clone(),
		NextFireAt: r.nextFireAt,
	}, nil
}

// PauseSchedule pauses a schedule without changing its revision or next fire time.
func (s *InMemoryStore) PauseSchedule(_ context.Context, scheduleID string, expectedRevision *int64) (spi.ScheduleOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	r, ok := s.recurring[scheduleID]
	if outcome, refused := scheduleRefusal(r, ok, expectedRevision); refused {
		return outcome, nil
	}
	s.recurring[scheduleID] = recurringEntry{
		definition: r.definition.WithPaused(true),
		nextFireAt: r.nextFireAt,
		occurrence: cloneInt64Ptr(r.occurrence),
		triggered:  r.triggered,
	}
	return spi.ScheduleApplied, nil
}

// ResumeSchedule unpauses a schedule, optionally replacing nextFireAt when no occurrence is running.
func (s *InMemoryStore) ResumeSchedule(_ context.Context, scheduleID string, expectedRevision *int64, nextFireAt *time.Time) (spi.ScheduleOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	r, ok := s.recurring[scheduleID]
	if outcome, refused := scheduleRefusal(r, ok, expectedRevision); refused {
		return outcome, nil
	}
	if !r.definition.Paused {
		return spi.ScheduleApplied, nil
	}
	resumed := r.definition.WithPaused(false)
	occurrenceRunning := false
	if r.occurrence != nil {
		if occ, exists := s.tasks[*r.occurrence]; exists && !occ.State.IsTerminal() {
			occurrenceRunning = true
		}
	}
	if nextFireAt == nil || occurrenceRunning {
		s.recurring[scheduleID] = recurringEntry{
			definition: resumed,
			nextFireAt: r.nextFireAt,
			occurrence: cloneInt64Ptr(r.occurrence),
			triggered:  r.triggered,
		}
	} else {
		s.recurringRevision++
		s.recurring[scheduleID] = recurringEntry{
			definition: resumed.WithRevision(s.recurringRevision),
			nextFireAt: spi.TruncateMillis(*nextFireAt),
			occurrence: cloneInt64Ptr(r.occurrence),
			triggered:  false,
		}
	}
	return spi.ScheduleApplied, nil
}

// TriggerSchedule sets a schedule's next fire time to fireAt, bumps its revision, and marks it triggered.
func (s *InMemoryStore) TriggerSchedule(_ context.Context, scheduleID string, expectedRevision *int64, fireAt time.Time) (spi.ScheduleOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	r, ok := s.recurring[scheduleID]
	if outcome, refused := scheduleRefusal(r, ok, expectedRevision); refused {
		return outcome, nil
	}
	s.recurringRevision++
	s.recurring[scheduleID] = recurringEntry{
		definition: r.definition.WithRevision(s.recurringRevision),
		nextFireAt: spi.TruncateMillis(fireAt),
		occurrence: nil,
		triggered:  true,
	}
	return spi.ScheduleApplied, nil
}

// SetNextFire replaces a schedule's next fire time when unpaused and matching revision and expectedFire.
func (s *InMemoryStore) SetNextFire(_ context.Context, scheduleID string, revision int64, expectedFire, nextFireAt time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	r, ok := s.recurring[scheduleID]
	if !ok ||
		r.definition.Revision != revision ||
		!r.nextFireAt.Equal(spi.TruncateMillis(expectedFire)) ||
		r.definition.Paused {
		return false, nil
	}
	s.recurring[scheduleID] = recurringEntry{
		definition: r.definition.Clone(),
		nextFireAt: spi.TruncateMillis(nextFireAt),
		occurrence: cloneInt64Ptr(r.occurrence),
		triggered:  false,
	}
	return true, nil
}

// Task returns the task with id, nil if missing, or spi.UnreadableTaskError if corrupted.
func (s *InMemoryStore) Task(_ context.Context, id int64) (*spi.TaskRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[id]
	if !ok {
		return nil, nil
	}
	if s.corrupted[id] {
		return nil, spi.UnreadableTask(id, "corrupted task", nil)
	}
	cp := t.Clone()
	return &cp, nil
}

// TaskByKey returns the task currently holding key, or nil if none holds it or only a removed-task window remains.
func (s *InMemoryStore) TaskByKey(_ context.Context, key string) (*spi.TaskRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	holderID, ok := s.keyHolders[key]
	if !ok {
		return nil, nil
	}
	holder, exists := s.tasks[holderID]
	if !exists || !keyHeld(holder, s.nowLocked()) {
		return nil, nil
	}
	if s.corrupted[holderID] {
		return nil, spi.UnreadableTask(holderID, "corrupted task", nil)
	}
	cp := holder.Clone()
	return &cp, nil
}

// HoldsKey reports whether id currently holds key (including via a removed-task keep window).
func (s *InMemoryStore) HoldsKey(_ context.Context, id int64, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowLocked()
	if holderID, ok := s.keyHolders[key]; ok {
		if holder, exists := s.tasks[holderID]; exists && keyHeld(holder, now) {
			return holderID == id, nil
		}
	}
	if keptBy, ok := s.keptKeyHolderLocked(key, now); ok {
		return keptBy == id, nil
	}
	return false, nil
}

// Counts returns per-state task counts for every registered queue (including corrupted tasks).
func (s *InMemoryStore) Counts(_ context.Context) (map[int]spi.StateCounts, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	result := make(map[int]spi.StateCounts, len(s.queueIDs))
	for _, qid := range s.queueIDs {
		result[qid] = spi.StateCounts{}
	}
	for _, t := range s.tasks {
		c := result[t.QueueID]
		switch t.State {
		case spi.StateQueued:
			c.Queued++
		case spi.StateScheduled:
			c.Scheduled++
		case spi.StateLeased:
			c.Leased++
		case spi.StateSucceeded:
			c.Succeeded++
		case spi.StateDead:
			c.Dead++
		case spi.StateCancelled:
			c.Cancelled++
		case spi.StateExpired:
			c.Expired++
		}
		result[t.QueueID] = c
	}
	return result, nil
}

// QueuedByType returns exact QUEUED counts grouped by queue ID and type ID, omitting zeros.
func (s *InMemoryStore) QueuedByType(_ context.Context) (map[int]map[int]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	result := make(map[int]map[int]int64)
	for _, t := range s.tasks {
		if t.State != spi.StateQueued {
			continue
		}
		byType := result[t.QueueID]
		if byType == nil {
			byType = make(map[int]int64)
			result[t.QueueID] = byType
		}
		byType[t.TypeID]++
	}
	return result, nil
}

// Tasks lists one page of tasks in state, ordered by (dueAt, id) for QUEUED/SCHEDULED and (stateChangedAt, id) otherwise.
// Corrupted tasks are omitted from Items while keeping their position in the cursor walk.
func (s *InMemoryStore) Tasks(_ context.Context, state spi.TaskState, queueID *int, cursor *string, limit int) (spi.TaskPage, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return spi.TaskPage{}, err
	}
	var pos *cursorPosition
	if cursor != nil {
		p, err := decodeCursor(*cursor)
		if err != nil {
			return spi.TaskPage{}, err
		}
		pos = &p
	}

	useDue := state == spi.StateQueued || state == spi.StateScheduled
	sortTime := func(t spi.TaskRecord) time.Time {
		if useDue {
			return *t.DueAt
		}
		return *t.StateChangedAt
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	found := make([]spi.TaskRecord, 0)
	for _, t := range s.tasks {
		if t.State != state {
			continue
		}
		if queueID != nil && t.QueueID != *queueID {
			continue
		}
		if pos != nil && !isAfterCursor(sortTime(t), t.ID, *pos) {
			continue
		}
		found = append(found, t)
	}
	slices.SortFunc(found, func(a, b spi.TaskRecord) int {
		if c := sortTime(a).Compare(sortTime(b)); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})

	hasMore := len(found) > limit
	if hasMore {
		found = found[:limit]
	}
	items := make([]spi.TaskRecord, 0, len(found))
	for _, t := range found {
		if s.corrupted[t.ID] {
			continue
		}
		items = append(items, t.Clone())
	}
	var next *string
	if hasMore {
		last := found[len(found)-1]
		encoded := encodeCursor(sortTime(last), last.ID)
		next = &encoded
	}
	return spi.TaskPage{Items: items, Next: next}, nil
}

// Cancel immediately cancels a waiting task or records a cancel request on a leased task.
func (s *InMemoryStore) Cancel(_ context.Context, id int64, revision int, reason *string, effect *spi.ScheduleEffect) (spi.CancelOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[id]
	if !ok {
		return spi.CancelNotFound, nil
	}
	if t.Revision != revision {
		return spi.CancelStale, nil
	}
	now := s.nowLocked()
	if t.State == spi.StateQueued || t.State == spi.StateScheduled {
		after := t.Clone()
		after.State = spi.StateCancelled
		after.Revision++
		after.StateChangedAt = new(now)
		after.CancelReason = cloneStringPtr(reason)
		after.CancelRequestedAt = new(now)
		s.finishLocked(t, after, now)
		s.applyEffectLocked(effect)
		return spi.CancelCancelled, nil
	}
	if t.State == spi.StateLeased {
		after := t.Clone()
		after.CancelReason = cloneStringPtr(reason)
		after.CancelRequestedAt = new(now)
		s.saveLocked(after)
		return spi.CancelRequested, nil
	}
	return spi.CancelFinished, nil
}

// Retry moves a DEAD, CANCELLED, or EXPIRED task back to QUEUED, retaining its key if still held.
func (s *InMemoryStore) Retry(_ context.Context, id int64, revision int) (spi.RetryOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[id]
	if !ok {
		return spi.RetryNotFound, nil
	}
	if t.Revision != revision {
		return spi.RetryStale, nil
	}
	if t.State != spi.StateDead && t.State != spi.StateCancelled && t.State != spi.StateExpired {
		return spi.RetryNotRetryable, nil
	}

	now := s.nowLocked()
	key := t.UniqueKey
	if key != nil && t.KeyUntil != nil && !t.KeyUntil.After(now) {
		s.releaseKeyLocked(id)
		t = s.tasks[id]
		key = nil
	}
	if key != nil {
		k := *key
		if holderID, exists := s.keyHolders[k]; exists && holderID != id {
			if holder, hok := s.tasks[holderID]; hok && keyHeld(holder, now) {
				return 0, spi.StoreErrorf("cannot retry task %d: its unique key is held by task %d", id, holderID)
			}
			s.releaseKeyLocked(holderID)
		}
		if keptBy, ok := s.keptKeyHolderLocked(k, now); ok {
			return 0, spi.StoreErrorf("cannot retry task %d: its unique key is held by task %d", id, keptBy)
		}
		s.keyHolders[k] = id
	}

	after := t.Clone()
	after.State = spi.StateQueued
	after.DueAt = new(now)
	after.StateChangedAt = new(now)
	after.Attempts = 0
	after.Revision++
	after.CancelRequestedAt = nil
	after.CancelReason = nil
	after.RunnerID = nil
	after.LeaseUntil = nil
	if key == nil {
		after.KeyKeep = nil
	}
	after.KeyUntil = nil
	after.StartBy = nil
	s.saveLocked(after)
	return spi.RetryRetried, nil
}

// Delete removes a non-leased task, releases its unique key, and applies effect atomically.
func (s *InMemoryStore) Delete(_ context.Context, id int64, revision int, effect *spi.ScheduleEffect) (spi.DeleteOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[id]
	if !ok {
		return spi.DeleteNotFound, nil
	}
	if t.Revision != revision {
		return spi.DeleteStale, nil
	}
	if t.State == spi.StateLeased {
		return spi.DeleteLeased, nil
	}
	s.removeLocked(t)
	s.applyEffectLocked(effect)
	return spi.DeleteDeleted, nil
}

// PauseQueue pauses or unpauses a registered queue; unknown queue IDs are ignored.
func (s *InMemoryStore) PauseQueue(_ context.Context, queueID int, paused bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if paused {
		if _, ok := s.registeredQueues[queueID]; ok {
			s.pausedQueues[queueID] = struct{}{}
		}
	} else {
		delete(s.pausedQueues, queueID)
	}
	return nil
}

// Queues returns all registered queues ordered by ID.
func (s *InMemoryStore) Queues(_ context.Context) ([]spi.QueueInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]spi.QueueInfo, 0, len(s.queueIDs))
	for name, id := range s.queueIDs {
		_, paused := s.pausedQueues[id]
		out = append(out, spi.QueueInfo{ID: id, Name: name, Paused: paused})
	}
	slices.SortFunc(out, func(a, b spi.QueueInfo) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return out, nil
}

// Heartbeat updates an existing runner row or re-creates a purged runner row with the given metadata.
func (s *InMemoryStore) Heartbeat(_ context.Context, runnerID int, label string, queueIDs, typeIDs map[int]struct{}, running int, accepting bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowLocked()
	if w, exists := s.runners[runnerID]; exists {
		w.LastSeenAt = now
		w.Running = running
		w.Accepting = accepting
		s.runners[runnerID] = w
		return nil
	}
	s.runners[runnerID] = spi.RunnerRecord{
		ID:         runnerID,
		Label:      label,
		StartedAt:  now,
		LastSeenAt: now,
		Running:    running,
		Accepting:  accepting,
		QueueIDs:   cloneIntSet(queueIDs),
		TypeIDs:    cloneIntSet(typeIDs),
	}
	return nil
}

// Runners returns all runner records ordered by ID.
func (s *InMemoryStore) Runners(_ context.Context) ([]spi.RunnerRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]spi.RunnerRecord, 0, len(s.runners))
	for _, r := range s.runners {
		out = append(out, r.Clone())
	}
	slices.SortFunc(out, func(a, b spi.RunnerRecord) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return out, nil
}

// CorruptTask marks task id as unreadable for fault-handling tests.
// It returns false if no task with id exists.
func (s *InMemoryStore) CorruptTask(id int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.tasks[id]; !ok {
		return false
	}
	s.corrupted[id] = true
	return true
}

// RemoveSchemaVersion deletes the stored schema version while leaving existing state intact.
func (s *InMemoryStore) RemoveSchemaVersion() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.schemaVersion = nil
	s.initialized = true
}

// WriteSchemaVersion overwrites the stored schema version with v for schema-mismatch tests.
func (s *InMemoryStore) WriteSchemaVersion(v int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	ver := v
	s.schemaVersion = &ver
	s.initialized = true
}

// FillRegistry advances the next queue and/or type ID counters for registry-bound tests.
// Non-positive arguments leave the corresponding counter unchanged.
func (s *InMemoryStore) FillRegistry(queueNext, typeNext int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if queueNext > 0 {
		s.nextQueueID = queueNext
	}
	if typeNext > 0 {
		s.nextTypeID = typeNext
	}
}

func (s *InMemoryStore) nowLocked() time.Time {
	return spi.TruncateMillis(s.clock.Now())
}

func (s *InMemoryStore) enqueueLocked(task spi.TaskRecord, forcedDue *time.Time) spi.EnqueueOutcome {
	now := s.nowLocked()
	if _, exists := s.tasks[task.ID]; exists {
		return spi.OutcomeExists()
	}
	if task.UniqueKey != nil {
		key := *task.UniqueKey
		if holderID, ok := s.keyHolders[key]; ok {
			if holder, exists := s.tasks[holderID]; exists && keyHeld(holder, now) {
				return spi.OutcomeDuplicateKey(holderID)
			}
			s.releaseKeyLocked(holderID)
		}
		if keptBy, ok := s.keptKeyHolderLocked(key, now); ok {
			// A resend of a task that was removed inside its key-keep window still reports EXISTS.
			if keptBy == task.ID {
				return spi.OutcomeExists()
			}
			return spi.OutcomeDuplicateKey(keptBy)
		}
	}

	var due time.Time
	switch {
	case forcedDue != nil:
		due = spi.TruncateMillis(*forcedDue)
	case task.DueAt != nil:
		due = spi.TruncateMillis(*task.DueAt)
	default:
		due = now
	}
	state := spi.StateQueued
	if forcedDue != nil || due.After(now) {
		state = spi.StateScheduled
	}

	rec := task.AsNew()
	if rec.CreatedAt == nil {
		rec.CreatedAt = new(now)
	}
	rec.State = state
	rec.DueAt = new(due)
	rec.StateChangedAt = new(now)
	s.saveLocked(rec)
	if rec.UniqueKey != nil {
		s.keyHolders[*rec.UniqueKey] = rec.ID
	}
	return spi.OutcomeStored()
}

func (s *InMemoryStore) saveLocked(t spi.TaskRecord) spi.TaskRecord {
	stored := t.Clone()
	stored.CreatedAt = spi.TruncateMillisPtr(stored.CreatedAt)
	stored.DueAt = spi.TruncateMillisPtr(stored.DueAt)
	stored.StateChangedAt = spi.TruncateMillisPtr(stored.StateChangedAt)
	stored.LeaseUntil = spi.TruncateMillisPtr(stored.LeaseUntil)
	stored.ClaimedAt = spi.TruncateMillisPtr(stored.ClaimedAt)
	stored.KeyUntil = spi.TruncateMillisPtr(stored.KeyUntil)
	stored.StartBy = spi.TruncateMillisPtr(stored.StartBy)
	stored.CancelRequestedAt = spi.TruncateMillisPtr(stored.CancelRequestedAt)
	stored.KeyKeep = spi.TruncateDurationMillisPtr(stored.KeyKeep)
	stored.MaxRunTime = spi.TruncateDurationMillisPtr(stored.MaxRunTime)
	s.tasks[stored.ID] = stored
	return stored
}

func (s *InMemoryStore) claimQueueLocked(req spi.ClaimRequest, grant spi.QueueGrant, take int, now time.Time, claimed *[]spi.TaskRecord) int {
	candidates := make([]spi.TaskRecord, 0)
	for _, t := range s.tasks {
		if t.State != spi.StateQueued || t.QueueID != grant.QueueID {
			continue
		}
		if t.StartBy != nil && !t.StartBy.After(now) {
			continue
		}
		if req.KnownTypeIDs != nil {
			if _, ok := req.KnownTypeIDs[t.TypeID]; !ok {
				continue
			}
		}
		candidates = append(candidates, t)
	}
	slices.SortFunc(candidates, compareByDue)
	if len(candidates) > take {
		candidates = candidates[:take]
	}
	for _, t := range candidates {
		leased := t.Clone()
		leased.State = spi.StateLeased
		leased.Attempts++
		leased.Revision++
		leased.ClaimedAt = new(now)
		leased.StateChangedAt = new(now)
		leased.RunnerID = new(req.RunnerID)
		if s.corrupted[t.ID] {
			// Expire the lease immediately so Reclaim hands the unreadable task to maintenance.
			leased.LeaseUntil = new(now)
			s.saveLocked(leased)
			continue
		}
		leased.LeaseUntil = new(now.Add(req.Lease))
		saved := s.saveLocked(leased)
		*claimed = append(*claimed, saved.Clone())
	}
	return len(candidates)
}

func (s *InMemoryStore) ackLocked(id int64, revision int, keep, keepPayload bool, effect *spi.ScheduleEffect) bool {
	t, ok := s.tasks[id]
	if !ok || !fenced(t, revision) {
		return false
	}
	now := s.nowLocked()
	s.applyEffectLocked(effect)
	if !keep {
		s.removeFinishedLocked(t, now)
		return true
	}
	after := t.Clone()
	after.State = spi.StateSucceeded
	after.Revision++
	after.StateChangedAt = new(now)
	after.LeaseUntil = nil
	if !keepPayload {
		after.EncodedPayload = nil
	}
	s.finishLocked(t, after, now)
	return true
}

func (s *InMemoryStore) failLocked(t spi.TaskRecord, failure spi.FailureInfo, retryAt *time.Time, keepDead bool, effect *spi.ScheduleEffect) spi.FailOutcome {
	now := s.nowLocked()
	failures := make([]spi.FailureInfo, 0, len(t.Failures)+1)
	failures = append(failures, t.Failures...)
	failures = append(failures, failure)
	if len(failures) > maxFailures {
		failures = failures[len(failures)-maxFailures:]
	}

	after := t.Clone()
	after.Failures = failures
	after.Revision++
	after.StateChangedAt = new(now)
	after.LeaseUntil = nil
	if retryAt != nil && t.Attempts < t.MaxAttempts {
		after.State = spi.StateScheduled
		after.DueAt = new(*retryAt)
		after.RunnerID = nil
		s.saveLocked(after)
		return spi.FailRetried
	}
	s.applyEffectLocked(effect)
	if !keepDead {
		s.removeFinishedLocked(t, now)
		return spi.FailDead
	}
	after.State = spi.StateDead
	s.finishLocked(t, after, now)
	return spi.FailDead
}

func (s *InMemoryStore) backToWaitingLocked(id int64, revision int, targetState spi.TaskState, dueAt *time.Time) bool {
	t, ok := s.tasks[id]
	if !ok || !fenced(t, revision) {
		return false
	}
	now := s.nowLocked()
	after := t.Clone()
	after.Attempts--
	after.Revision++
	after.StateChangedAt = new(now)
	after.LeaseUntil = nil
	after.RunnerID = nil
	after.State = targetState
	if dueAt != nil {
		after.DueAt = new(*dueAt)
	}
	s.saveLocked(after)
	return true
}

func (s *InMemoryStore) finishCancelledLocked(id int64, revision int, reason *string, keepPayload bool, effect *spi.ScheduleEffect, expiredOnly bool) bool {
	t, ok := s.tasks[id]
	now := s.nowLocked()
	if !ok || !fenced(t, revision) || (expiredOnly && t.LeaseUntil != nil && t.LeaseUntil.After(now)) {
		return false
	}
	s.applyEffectLocked(effect)
	after := t.Clone()
	after.State = spi.StateCancelled
	after.Revision++
	after.StateChangedAt = new(now)
	after.CancelReason = cloneStringPtr(reason)
	if after.CancelRequestedAt == nil {
		after.CancelRequestedAt = new(now)
	}
	after.LeaseUntil = nil
	if !keepPayload {
		after.EncodedPayload = nil
	}
	s.finishLocked(t, after, now)
	return true
}

func (s *InMemoryStore) applyEffectLocked(effect *spi.ScheduleEffect) {
	if effect == nil {
		return
	}
	r, ok := s.recurring[effect.ScheduleID()]
	if !ok || r.occurrence == nil || *r.occurrence != effect.OccurrenceID() {
		return
	}
	if effect.IsPause() {
		s.recurring[effect.ScheduleID()] = recurringEntry{
			definition: r.definition.WithPaused(true),
			nextFireAt: r.nextFireAt,
			occurrence: nil,
			triggered:  r.triggered,
		}
	} else {
		s.recurring[effect.ScheduleID()] = recurringEntry{
			definition: r.definition.Clone(),
			nextFireAt: spi.TruncateMillis(*effect.NextFireAt()),
			occurrence: nil,
			triggered:  false,
		}
	}
	effect.MarkApplied()
}

func (s *InMemoryStore) finishLocked(before, after spi.TaskRecord, now time.Time) {
	if before.UniqueKey != nil {
		if before.KeyKeep == nil {
			s.removeKeyHolderLocked(*before.UniqueKey, before.ID)
			after.UniqueKey = nil
			after.KeyUntil = nil
		} else {
			until := now.Add(*before.KeyKeep)
			after.KeyUntil = &until
		}
	}
	s.saveLocked(after)
}

func (s *InMemoryStore) removeLocked(t spi.TaskRecord) {
	delete(s.tasks, t.ID)
	delete(s.corrupted, t.ID)
	if t.UniqueKey != nil {
		s.removeKeyHolderLocked(*t.UniqueKey, t.ID)
	}
}

func (s *InMemoryStore) removeKeyHolderLocked(key string, id int64) {
	if holder, ok := s.keyHolders[key]; ok && holder == id {
		delete(s.keyHolders, key)
	}
}

func (s *InMemoryStore) removeFinishedLocked(t spi.TaskRecord, now time.Time) {
	var keyUntil *time.Time
	if t.UniqueKey != nil && t.KeyKeep != nil {
		u := now.Add(*t.KeyKeep)
		keyUntil = &u
	}
	s.removeKeepingKeyLocked(t, keyUntil, now)
}

func (s *InMemoryStore) removeKeepingKeyLocked(t spi.TaskRecord, keyUntil *time.Time, now time.Time) {
	held := false
	if t.UniqueKey != nil {
		if holder, ok := s.keyHolders[*t.UniqueKey]; ok && holder == t.ID {
			held = true
		}
	}
	s.removeLocked(t)
	if held && keyUntil != nil {
		until := spi.TruncateMillis(*keyUntil)
		if until.After(now) {
			s.keptKeys[*t.UniqueKey] = keptKey{id: t.ID, until: until}
		}
	}
}

func (s *InMemoryStore) releaseKeyLocked(id int64) {
	t, ok := s.tasks[id]
	if !ok || t.UniqueKey == nil {
		return
	}
	s.removeKeyHolderLocked(*t.UniqueKey, id)
	after := t.Clone()
	after.UniqueKey = nil
	after.KeyUntil = nil
	s.saveLocked(after)
}

func (s *InMemoryStore) keptKeyHolderLocked(key string, now time.Time) (int64, bool) {
	kept, ok := s.keptKeys[key]
	if !ok {
		return 0, false
	}
	if kept.until.After(now) {
		return kept.id, true
	}
	delete(s.keptKeys, key)
	return 0, false
}

func (s *InMemoryStore) nextDueLocked() *time.Time {
	var earliest *time.Time
	for _, t := range s.tasks {
		if t.State != spi.StateScheduled || t.DueAt == nil {
			continue
		}
		if earliest == nil || t.DueAt.Before(*earliest) {
			v := *t.DueAt
			earliest = &v
		}
	}
	return earliest
}

func keyHeld(holder spi.TaskRecord, now time.Time) bool {
	return !holder.State.IsTerminal() || (holder.KeyUntil != nil && holder.KeyUntil.After(now))
}

func fenced(t spi.TaskRecord, revision int) bool {
	return t.State == spi.StateLeased && t.Revision == revision
}

func scheduleRefusal(r recurringEntry, exists bool, expectedRevision *int64) (spi.ScheduleOutcome, bool) {
	if !exists {
		return spi.ScheduleNotFound, true
	}
	if expectedRevision != nil && r.definition.Revision != *expectedRevision {
		return spi.ScheduleStale, true
	}
	return 0, false
}

func compareByDue(a, b spi.TaskRecord) int {
	if c := a.DueAt.Compare(*b.DueAt); c != 0 {
		return c
	}
	return cmp.Compare(a.ID, b.ID)
}

func compareByStateChanged(a, b spi.TaskRecord) int {
	if c := a.StateChangedAt.Compare(*b.StateChangedAt); c != 0 {
		return c
	}
	return cmp.Compare(a.ID, b.ID)
}

func encodeCursor(at time.Time, id int64) string {
	return strconv.FormatInt(at.Unix(), 10) + "." + strconv.Itoa(at.Nanosecond()) + ":" + strconv.FormatInt(id, 10)
}

func decodeCursor(cursor string) (cursorPosition, error) {
	timePart, idPart, ok := strings.Cut(cursor, ":")
	if !ok || strings.Contains(idPart, ":") {
		return cursorPosition{}, spi.Validation("malformed cursor")
	}
	secPart, nanoPart, ok := strings.Cut(timePart, ".")
	if !ok || strings.Contains(nanoPart, ".") {
		return cursorPosition{}, spi.Validation("malformed cursor")
	}
	sec, err := strconv.ParseInt(secPart, 10, 64)
	if err != nil || sec < minCursorEpochSec || sec > maxCursorEpochSec {
		return cursorPosition{}, spi.Validation("malformed cursor")
	}
	nanos, err := strconv.ParseInt(nanoPart, 10, 64)
	if err != nil || nanos < 0 || nanos >= 1_000_000_000 {
		return cursorPosition{}, spi.Validation("malformed cursor")
	}
	id, err := strconv.ParseInt(idPart, 10, 64)
	if err != nil {
		return cursorPosition{}, spi.Validation("malformed cursor")
	}
	return cursorPosition{at: time.Unix(sec, nanos).UTC(), id: id}, nil
}

func isAfterCursor(at time.Time, id int64, p cursorPosition) bool {
	c := at.Compare(p.at)
	return c > 0 || (c == 0 && id > p.id)
}

func invertRegistry(registry map[string]int) map[int]string {
	out := make(map[int]string, len(registry))
	for name, id := range registry {
		out[id] = name
	}
	return out
}

func cloneIntSet(src map[int]struct{}) map[int]struct{} {
	if len(src) == 0 {
		return map[int]struct{}{}
	}
	return maps.Clone(src)
}

func cloneStringPtr(p *string) *string {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func equalInt64Ptr(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
