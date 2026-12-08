package storetest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"github.com/BonfireTrunk/bth4go/spi"
)

const (
	contractLease     = 30 * time.Second
	contractShort     = 200 * time.Millisecond
	contractPastShort = 300 * time.Millisecond
	contractMid       = 600 * time.Millisecond
	contractPastMid   = 700 * time.Millisecond
)

// RegistryKind identifies either the queue-name or task-type-name registry of a store.
type RegistryKind int

const (
	// RegistryQueue identifies the queue-name registry.
	RegistryQueue RegistryKind = iota
	// RegistryType identifies the task-type-name registry.
	RegistryType
)

// String returns the human-readable name of the registry kind.
func (k RegistryKind) String() string {
	if k == RegistryQueue {
		return "QUEUE"
	}
	return "TYPE"
}

// StoreContractConfig configures RunStoreContract for a concrete spi.FullStore implementation.
type StoreContractConfig struct {
	// NewStore creates a fresh, isolated spi.FullStore for namespace. Required.
	NewStore func(t *testing.T, namespace string) spi.FullStore

	// Clock returns the clock the store reads. Defaults to spi.SystemClock().
	Clock spi.Clock

	// Advance lets store time pass. Defaults to time.Sleep.
	Advance func(d time.Duration)

	// CompareSameTimeIDs orders task IDs that share a sort timestamp in listings.
	// Defaults to numeric ascending order (cmp.Compare[int64]).
	CompareSameTimeIDs func(a, b int64) int

	// ReleasesKeysOnItsOwn reports whether expired key-keep windows are released automatically
	// (for example via Redis hash-field TTL) so MaintenanceStore.ReleaseKeys returns 0.
	ReleasesKeysOnItsOwn bool

	// RegistryBound is the largest queue or type ID the store accepts. Defaults to math.MaxInt16 (32767).
	RegistryBound int

	// FillRegistry advances a registry holding ID 1 so the next new name receives lastID+1.
	// When nil, RunStoreContract registers filler names one by one.
	FillRegistry func(t *testing.T, fresh spi.FullStore, namespace string, kind RegistryKind, lastID int)

	// CorruptStoredValue overwrites a stored value of taskID in namespace with unreadable data.
	// Return false (or leave nil) if the store cannot hold unreadable data.
	CorruptStoredValue func(t *testing.T, namespace string, taskID int64) bool

	// WriteOtherSchemaVersion replaces the stored schema version in namespace with an unsupported one.
	// Return false (or leave nil) if the store keeps no schema version.
	WriteOtherSchemaVersion func(t *testing.T, namespace string) bool

	// RemoveSchemaVersion deletes the stored schema version in namespace while leaving tasks intact.
	// Return false (or leave nil) if the store keeps no schema version.
	RemoveSchemaVersion func(t *testing.T, namespace string) bool

	// AfterEach runs after each contract subtest's listing consistency check.
	AfterEach func(t *testing.T, namespace string)
}

var contractNamespaceSeq atomic.Int64

func nextNamespace(prefix string) string {
	n := contractNamespaceSeq.Add(1)
	suffix := time.Now().UnixNano() % 100_000
	if suffix < 0 {
		suffix = -suffix
	}
	return fmt.Sprintf("%s%d_%d", prefix, n, suffix)
}

type storeEnv struct {
	t         *testing.T
	ctx       context.Context
	cfg       StoreContractConfig
	store     spi.FullStore
	namespace string
	idle      int
	queue     int
	typeID    int
	runner    int
}

func newStoreEnv(t *testing.T, cfg StoreContractConfig) *storeEnv {
	t.Helper()
	ns := nextNamespace("sc")
	ctx := t.Context()
	st := cfg.NewStore(t, ns)
	if err := st.Init(ctx); err != nil {
		t.Fatalf("Init(%q): %v", ns, err)
	}
	// Distinct IDs for queue, type, and runner catch accidental field swaps across stores.
	idle, err := st.QueueID(ctx, "idle")
	if err != nil {
		t.Fatalf("QueueID(idle): %v", err)
	}
	queue, err := st.QueueID(ctx, "main")
	if err != nil {
		t.Fatalf("QueueID(main): %v", err)
	}
	if _, err := st.TypeID(ctx, "filler-1"); err != nil {
		t.Fatalf("TypeID(filler-1): %v", err)
	}
	if _, err := st.TypeID(ctx, "filler-2"); err != nil {
		t.Fatalf("TypeID(filler-2): %v", err)
	}
	typeID, err := st.TypeID(ctx, "work")
	if err != nil {
		t.Fatalf("TypeID(work): %v", err)
	}
	runner, err := st.AllocateRunnerID(ctx, "contract-test", intSet(queue), intSet(typeID))
	if err != nil {
		t.Fatalf("AllocateRunnerID: %v", err)
	}
	env := &storeEnv{
		t:         t,
		ctx:       ctx,
		cfg:       cfg,
		store:     st,
		namespace: ns,
		idle:      idle,
		queue:     queue,
		typeID:    typeID,
		runner:    runner,
	}
	t.Cleanup(func() {
		if !t.Failed() {
			env.listingsMatchReads()
		}
		if cfg.AfterEach != nil {
			cfg.AfterEach(t, ns)
		}
	})
	return env
}

func (e *storeEnv) now() time.Time {
	return e.cfg.Clock.Now().UTC()
}

func (e *storeEnv) advance(d time.Duration) {
	e.cfg.Advance(d)
}

func (e *storeEnv) assumeBefore(deadline time.Time) {
	e.t.Helper()
	if !e.now().Before(deadline) {
		e.t.Skip("machine took longer than the test's time window")
	}
}

func (e *storeEnv) allocID() int64 {
	e.t.Helper()
	id, err := e.store.AllocateIDs(e.ctx, 1)
	if err != nil {
		e.t.Fatalf("AllocateIDs(1): %v", err)
	}
	return id
}

func (e *storeEnv) newTask() spi.TaskRecord {
	return e.newTaskFor(e.queue, e.typeID)
}

func (e *storeEnv) newTaskFor(queueID, typeID int) spi.TaskRecord {
	e.t.Helper()
	return spi.TaskRecord{
		ID:             e.allocID(),
		QueueID:        queueID,
		TypeID:         typeID,
		PayloadVersion: 1,
		MaxAttempts:    3,
		CreatedAt:      new(e.now()),
		EncodedPayload: new("payload"),
	}
}

func (e *storeEnv) put(rec spi.TaskRecord) int64 {
	e.t.Helper()
	out, err := e.store.Enqueue(e.ctx, rec)
	if err != nil {
		e.t.Fatalf("Enqueue(%d): %v", rec.ID, err)
	}
	if out != spi.OutcomeStored() {
		e.t.Fatalf("Enqueue(%d) = %+v, want STORED", rec.ID, out)
	}
	return rec.ID
}

func (e *storeEnv) putNew() int64 {
	return e.put(e.newTask())
}

func (e *storeEnv) get(id int64) spi.TaskRecord {
	e.t.Helper()
	rec, err := e.store.Task(e.ctx, id)
	if err != nil {
		e.t.Fatalf("Task(%d): %v", id, err)
	}
	if rec == nil {
		e.t.Fatalf("task %d is missing", id)
	}
	return *rec
}

func (e *storeEnv) claim(count int, queueIDs ...int) []spi.TaskRecord {
	return e.claimFull(count, contractLease, nil, queueIDs...)
}

func (e *storeEnv) claimFull(count int, lease time.Duration, typeIDs map[int]struct{}, queueIDs ...int) []spi.TaskRecord {
	e.t.Helper()
	if len(queueIDs) == 0 {
		queueIDs = []int{e.queue}
	}
	grants := make([]spi.QueueGrant, len(queueIDs))
	for i, q := range queueIDs {
		grants[i] = spi.QueueGrant{QueueID: q, Share: count, Cap: count}
	}
	claimed, err := e.store.Claim(e.ctx, spi.ClaimRequest{
		Grants:       grants,
		Count:        count,
		Lease:        lease,
		RunnerID:     e.runner,
		KnownTypeIDs: typeIDs,
	})
	if err != nil {
		e.t.Fatalf("Claim: %v", err)
	}
	return claimed
}

func (e *storeEnv) claimOne() spi.TaskRecord {
	e.t.Helper()
	claimed := e.claim(1)
	if len(claimed) != 1 {
		e.t.Fatalf("claimOne: got %d tasks, want 1", len(claimed))
	}
	return claimed[0]
}

func (e *storeEnv) leased(rec spi.TaskRecord) spi.TaskRecord {
	e.t.Helper()
	return e.leasedWithDuration(rec, contractLease)
}

func (e *storeEnv) leasedWithDuration(rec spi.TaskRecord, lease time.Duration) spi.TaskRecord {
	e.t.Helper()
	id := e.put(rec)
	qID := rec.QueueID
	var extras []spi.TaskRecord
	defer func() {
		for _, ex := range extras {
			if ok, err := e.store.Unclaim(e.ctx, ex.ID, ex.Revision); err != nil || !ok {
				e.t.Fatalf("Unclaim extra task %d: ok=%v err=%v", ex.ID, ok, err)
			}
		}
	}()
	for {
		claimed, err := e.store.Claim(e.ctx, spi.ClaimRequest{
			Grants:   []spi.QueueGrant{{QueueID: qID, Share: 64, Cap: 64}},
			Count:    64,
			Lease:    lease,
			RunnerID: e.runner,
		})
		if err != nil {
			e.t.Fatalf("Claim(%d): %v", id, err)
		}
		if len(claimed) == 0 {
			e.t.Fatalf("leased(%d): task was not claimed", id)
		}
		var found *spi.TaskRecord
		for _, c := range claimed {
			if c.ID == id {
				cp := c
				found = &cp
			} else {
				extras = append(extras, c)
			}
		}
		if found != nil {
			return *found
		}
	}
}

func (e *storeEnv) shortLeased() spi.TaskRecord {
	e.t.Helper()
	return e.leasedWithDuration(e.newTask(), contractShort)
}

func (e *storeEnv) failure(attempt int) spi.FailureInfo {
	return spi.FailureInfo{
		Attempt: attempt,
		At:      new(e.now()),
		Type:    new("IllegalStateError"),
		Message: new(fmt.Sprintf("boom %d", attempt)),
	}
}

func (e *storeEnv) counts() spi.StateCounts {
	e.t.Helper()
	all, err := e.store.Counts(e.ctx)
	if err != nil {
		e.t.Fatalf("Counts: %v", err)
	}
	return all[e.queue]
}

func (e *storeEnv) inState(state spi.TaskState, rec spi.TaskRecord) int64 {
	e.t.Helper()
	switch state {
	case spi.StateQueued:
		return e.put(rec)
	case spi.StateScheduled:
		rec.DueAt = new(e.now().Add(time.Hour))
		return e.put(rec)
	case spi.StateLeased:
		return e.leased(rec).ID
	case spi.StateSucceeded:
		t := e.leased(rec)
		ok, err := e.store.Ack(e.ctx, t.ID, t.Revision, true, true, nil)
		if err != nil || !ok {
			e.t.Fatalf("Ack(%d): ok=%v err=%v", t.ID, ok, err)
		}
		return t.ID
	case spi.StateDead:
		t := e.leased(rec)
		out, err := e.store.Fail(e.ctx, t.ID, t.Revision, e.failure(1), nil, true, nil)
		if err != nil || out != spi.FailDead {
			e.t.Fatalf("Fail(%d): out=%v err=%v", t.ID, out, err)
		}
		return t.ID
	case spi.StateCancelled:
		id := e.put(rec)
		out, err := e.store.Cancel(e.ctx, id, e.get(id).Revision, new("stop"), nil)
		if err != nil || out != spi.CancelCancelled {
			e.t.Fatalf("Cancel(%d): out=%v err=%v", id, out, err)
		}
		return id
	case spi.StateExpired:
		rec.StartBy = new(e.now().Add(contractShort))
		id := e.put(rec)
		e.advance(contractPastShort)
		exp, err := e.store.Expire(e.ctx, 10)
		if err != nil || len(exp) != 1 || exp[0].ID != id {
			e.t.Fatalf("Expire(%d): exp=%+v err=%v", id, exp, err)
		}
		return id
	default:
		e.t.Fatalf("unsupported state %v", state)
		return 0
	}
}

func (e *storeEnv) listingsMatchReads() {
	e.t.Helper()
	// Use a fresh context because t.Context() is already cancelled when t.Cleanup runs.
	ctx := context.Background()
	for _, state := range spi.AllTaskStates() {
		var cursor *string
		pages := 0
		for {
			page, err := e.store.Tasks(ctx, state, nil, cursor, 100)
			if err != nil {
				e.t.Errorf("listingsMatchReads Tasks(%s): %v", state, err)
				return
			}
			for _, item := range page.Items {
				if item.State != state {
					e.t.Errorf("listed task %d state = %s, want %s", item.ID, item.State, state)
				}
				got, err := e.store.Task(ctx, item.ID)
				if err != nil {
					e.t.Errorf("listingsMatchReads Task(%d): %v", item.ID, err)
					continue
				}
				if got == nil {
					e.t.Errorf("listed task %d missing from Task()", item.ID)
					continue
				}
				if diff := diffTaskRecord(item, *got); diff != "" {
					e.t.Errorf("listed %s task %d differs from Task(): %s", state, item.ID, diff)
				}
				if (item.LeaseUntil != nil) != (state == spi.StateLeased) {
					e.t.Errorf("task %d in %s: leaseUntil=%v", item.ID, state, item.LeaseUntil)
				}
				if !state.IsTerminal() && item.KeyUntil != nil {
					e.t.Errorf("open task %d in %s has non-nil keyUntil=%v", item.ID, state, item.KeyUntil)
				}
			}
			cursor = page.Next
			pages++
			if cursor == nil || pages >= 1000 {
				break
			}
		}
		if cursor != nil {
			e.t.Errorf("walk of %s did not end within 1000 pages", state)
		}
	}
}

func (e *storeEnv) walkAllPages(state spi.TaskState, queueID *int, limit int) []spi.TaskRecord {
	e.t.Helper()
	var all []spi.TaskRecord
	var cursor *string
	for pages := range 10_000 {
		page, err := e.store.Tasks(e.ctx, state, queueID, cursor, limit)
		if err != nil {
			e.t.Fatalf("Tasks(%s, page=%d): %v", state, pages, err)
		}
		all = append(all, page.Items...)
		cursor = page.Next
		if cursor == nil {
			return all
		}
	}
	e.t.Fatalf("walkAllPages(%s) did not terminate", state)
	return nil
}

func (e *storeEnv) everyField(key string) spi.TaskRecord {
	return spi.TaskRecord{
		ID:             e.allocID(),
		Revision:       424_242,
		QueueID:        e.queue,
		TypeID:         e.typeID,
		PayloadVersion: 7,
		MaxAttempts:    9,
		CreatedAt:      new(spi.TruncateMillis(e.now().Add(-17 * time.Second))),
		EncodedPayload: new(`{"every":"field"}`),
		Account:        new("account-é"),
		Headers:        map[string]string{"h1": "v1", `h"2`: `v"2`},
		UniqueKey:      new(key),
		KeyKeep:        new(13 * time.Minute),
		RetryPolicy:    new("policy-x"),
		ScheduleID:     new("every"),
		RetryOf:        new(int64(31)),
		StartBy:        new(spi.TruncateMillis(e.now().Add(5 * time.Hour))),
		MaxRunTime:     new(41 * time.Second),
	}
}

func (e *storeEnv) withRunFields(rec spi.TaskRecord) spi.TaskRecord {
	at := spi.TruncateMillis(e.now().Add(-5 * time.Second))
	rec.State = spi.StateLeased
	rec.Attempts = 3
	rec.RunnerID = new(e.runner)
	rec.LeaseUntil = new(spi.TruncateMillis(e.now().Add(60 * time.Second)))
	rec.ClaimedAt = new(at)
	rec.KeyUntil = new(spi.TruncateMillis(e.now().Add(90 * time.Second)))
	rec.CancelRequestedAt = new(at)
	rec.CancelReason = new("copied")
	rec.Progress = new("copied")
	rec.Steps = map[string]spi.StepResult{"s": {At: at, Result: new("r")}}
	rec.Failures = []spi.FailureInfo{e.failure(2)}
	return rec
}

func (e *storeEnv) assertCarried(expected, actual spi.TaskRecord, step string) {
	e.t.Helper()
	if actual.ID != expected.ID {
		e.t.Fatalf("%s: id = %d, want %d", step, actual.ID, expected.ID)
	}
	if actual.QueueID != expected.QueueID {
		e.t.Fatalf("%s: queueID = %d, want %d", step, actual.QueueID, expected.QueueID)
	}
	if actual.TypeID != expected.TypeID {
		e.t.Fatalf("%s: typeID = %d, want %d", step, actual.TypeID, expected.TypeID)
	}
	if actual.PayloadVersion != expected.PayloadVersion {
		e.t.Fatalf("%s: payloadVersion = %d, want %d", step, actual.PayloadVersion, expected.PayloadVersion)
	}
	if actual.MaxAttempts != expected.MaxAttempts {
		e.t.Fatalf("%s: maxAttempts = %d, want %d", step, actual.MaxAttempts, expected.MaxAttempts)
	}
	if !equalTimePtr(actual.CreatedAt, expected.CreatedAt) {
		e.t.Fatalf("%s: createdAt = %v, want %v", step, actual.CreatedAt, expected.CreatedAt)
	}
	if !equalStrPtr(actual.Account, expected.Account) {
		e.t.Fatalf("%s: account = %v, want %v", step, actual.Account, expected.Account)
	}
	if !equalStringMap(actual.Headers, expected.Headers) {
		e.t.Fatalf("%s: headers = %v, want %v", step, actual.Headers, expected.Headers)
	}
	if !equalDurPtr(actual.KeyKeep, expected.KeyKeep) {
		e.t.Fatalf("%s: keyKeep = %v, want %v", step, actual.KeyKeep, expected.KeyKeep)
	}
	if !equalStrPtr(actual.RetryPolicy, expected.RetryPolicy) {
		e.t.Fatalf("%s: retryPolicy = %v, want %v", step, actual.RetryPolicy, expected.RetryPolicy)
	}
	if !equalStrPtr(actual.ScheduleID, expected.ScheduleID) {
		e.t.Fatalf("%s: scheduleID = %v, want %v", step, actual.ScheduleID, expected.ScheduleID)
	}
	if !equalInt64Ptr(actual.RetryOf, expected.RetryOf) {
		e.t.Fatalf("%s: retryOf = %v, want %v", step, actual.RetryOf, expected.RetryOf)
	}
	if !equalTimePtr(actual.StartBy, expected.StartBy) {
		e.t.Fatalf("%s: startBy = %v, want %v", step, actual.StartBy, expected.StartBy)
	}
	if !equalDurPtr(actual.MaxRunTime, expected.MaxRunTime) {
		e.t.Fatalf("%s: maxRunTime = %v, want %v", step, actual.MaxRunTime, expected.MaxRunTime)
	}
}

func (e *storeEnv) assertStoredAsGiven(given spi.TaskRecord, wantState spi.TaskState, path string) {
	e.t.Helper()
	stored := e.get(given.ID)
	e.assertCarried(given, stored, path)
	if stored.Revision != given.Revision {
		e.t.Fatalf("%s: revision = %d, want %d", path, stored.Revision, given.Revision)
	}
	if stored.State != wantState {
		e.t.Fatalf("%s: state = %s, want %s", path, stored.State, wantState)
	}
	if !equalTimePtr(stored.DueAt, given.DueAt) {
		e.t.Fatalf("%s: dueAt = %v, want %v", path, stored.DueAt, given.DueAt)
	}
	if !equalStrPtr(stored.EncodedPayload, given.EncodedPayload) {
		e.t.Fatalf("%s: payload mismatch", path)
	}
	if !equalStrPtr(stored.UniqueKey, given.UniqueKey) {
		e.t.Fatalf("%s: uniqueKey = %v, want %v", path, stored.UniqueKey, given.UniqueKey)
	}
	if stored.Attempts != 0 {
		e.t.Fatalf("%s: attempts = %d, want 0", path, stored.Attempts)
	}
	if stored.StateChangedAt == nil {
		e.t.Fatalf("%s: stateChangedAt is nil", path)
	}
	if stored.RunnerID != nil || stored.LeaseUntil != nil || stored.ClaimedAt != nil ||
		stored.KeyUntil != nil || stored.CancelRequestedAt != nil || stored.CancelReason != nil ||
		stored.Progress != nil || len(stored.Steps) != 0 || len(stored.Failures) != 0 {
		e.t.Fatalf("%s: run fields not cleared: %+v", path, stored)
	}
}

func runConcurrently[T any](n int, fn func(idx int) (T, error)) ([]T, error) {
	start := make(chan struct{})
	results := make([]T, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			results[i], errs[i] = fn(i)
		})
	}
	close(start)
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return results, nil
}

// RunStoreContract executes the complete spi.FullStore conformance contract against cfg.
func RunStoreContract(t *testing.T, cfg StoreContractConfig) {
	if cfg.NewStore == nil {
		t.Fatal("StoreContractConfig.NewStore is required")
	}
	if cfg.Clock == nil {
		cfg.Clock = spi.SystemClock()
	}
	if cfg.Advance == nil {
		cfg.Advance = time.Sleep
	}
	if cfg.CompareSameTimeIDs == nil {
		cfg.CompareSameTimeIDs = cmp.Compare[int64]
	}
	if cfg.RegistryBound <= 0 {
		cfg.RegistryBound = math.MaxInt16
	}

	run := func(name string, fn func(t *testing.T, e *storeEnv)) {
		t.Run(name, func(t *testing.T) {
			env := newStoreEnv(t, cfg)
			fn(t, env)
		})
	}

	// IDs, registries, init, validation.
	run("InfoReportsSchemaVersion", func(t *testing.T, e *storeEnv) {
		info := e.store.Info()
		if info.SchemaVersion <= 0 {
			t.Fatalf("SchemaVersion = %d, want > 0", info.SchemaVersion)
		}
		if spi.IsBlank(info.Engine) {
			t.Fatalf("Engine is blank")
		}
	})

	run("InitIsRepeatable", func(t *testing.T, e *storeEnv) {
		version := e.store.Info().SchemaVersion
		k1, k2, k3, k4, k5 := "l", "d", "x", "q", "s"
		running := e.leased(withKey(e.newTask(), k1, nil))
		done := e.leased(withKey(e.newTask(), k2, new(time.Hour)))
		if ok, err := e.store.Ack(e.ctx, done.ID, done.Revision, true, true, nil); err != nil || !ok {
			t.Fatalf("Ack: ok=%v err=%v", ok, err)
		}
		dead := e.leased(withKey(e.newTask(), k3, new(time.Hour)))
		if out, err := e.store.Fail(e.ctx, dead.ID, dead.Revision, e.failure(1), nil, true, nil); err != nil || out != spi.FailDead {
			t.Fatalf("Fail: out=%v err=%v", out, err)
		}
		queued := e.put(withKey(e.newTask(), k4, nil))
		schedRec := withKey(e.newTask(), k5, nil)
		schedRec.DueAt = new(e.now().Add(time.Hour))
		scheduled := e.put(schedRec)
		fire := spi.TruncateMillis(e.now().Add(60 * time.Second))
		if _, err := e.store.PutSchedule(e.ctx, e.fullDef("fixed"), fire, fire); err != nil {
			t.Fatalf("PutSchedule(fixed): %v", err)
		}
		if _, err := e.store.PutSchedule(e.ctx, e.cronDef("cron", "* * * * *"), fire.Add(5*time.Second), fire.Add(5*time.Second)); err != nil {
			t.Fatalf("PutSchedule(cron): %v", err)
		}
		ids := []int64{queued, scheduled, running.ID, done.ID, dead.ID}
		keys := []string{k1, k2, k3, k4, k5}
		before := e.captureStateSnapshot(ids, keys)

		if err := e.store.Init(e.ctx); err != nil {
			t.Fatalf("second Init: %v", err)
		}
		if err := e.store.Init(e.ctx); err != nil {
			t.Fatalf("third Init: %v", err)
		}

		if e.store.Info().SchemaVersion != version {
			t.Fatalf("schema version changed to %d", e.store.Info().SchemaVersion)
		}
		after := e.captureStateSnapshot(ids, keys)
		if diff := diffStateSnapshot(before, after); diff != "" {
			t.Fatalf("state changed after repeated Init: %s", diff)
		}
		maxID := slices.Max(ids)
		nextID, err := e.store.AllocateIDs(e.ctx, 1)
		if err != nil || nextID < maxID+1 {
			t.Fatalf("AllocateIDs = (%d, %v), want >= %d", nextID, err, maxID+1)
		}
		dupOut, err := e.store.Enqueue(e.ctx, withKey(e.newTask(), k1, nil))
		if err != nil || dupOut != spi.OutcomeDuplicateKey(running.ID) {
			t.Fatalf("duplicate Enqueue = (%+v, %v), want DuplicateKey(%d)", dupOut, err, running.ID)
		}
		if c := e.claimOne(); c.ID != queued {
			t.Fatalf("claimOne = %d, want %d", c.ID, queued)
		}
	})

	run("InitRefusesOtherSchemaVersion", func(t *testing.T, e *storeEnv) {
		if cfg.WriteOtherSchemaVersion == nil || !cfg.WriteOtherSchemaVersion(t, e.namespace) {
			t.Skip("store keeps no schema version")
		}
		if err := e.store.Init(e.ctx); !errors.Is(err, spi.ErrStore) {
			t.Fatalf("Init with wrong schema version: got %v, want ErrStore", err)
		}
		if err := e.store.Init(e.ctx); !errors.Is(err, spi.ErrStore) {
			t.Fatalf("second Init with wrong schema version: got %v, want ErrStore", err)
		}
	})

	run("InitRefusesMissingSchemaVersionWithTasks", func(t *testing.T, e *storeEnv) {
		e.putNew()
		if cfg.RemoveSchemaVersion == nil || !cfg.RemoveSchemaVersion(t, e.namespace) {
			t.Skip("store keeps no schema version")
		}
		if err := e.store.Init(e.ctx); !errors.Is(err, spi.ErrStore) {
			t.Fatalf("Init without schema version: got %v, want ErrStore", err)
		}
		if err := e.store.Init(e.ctx); !errors.Is(err, spi.ErrStore) {
			t.Fatalf("second Init without schema version: got %v, want ErrStore", err)
		}
	})

	run("AllocateIDsDisjointAndHighWaterMark", func(t *testing.T, e *storeEnv) {
		fresh, err := e.store.IDHighWaterMark(e.ctx)
		if err != nil || fresh != 1 {
			t.Fatalf("fresh IDHighWaterMark = (%d, %v), want (1, nil)", fresh, err)
		}
		first, err := e.store.AllocateIDs(e.ctx, 10)
		if err != nil || first != fresh {
			t.Fatalf("AllocateIDs(10) = (%d, %v), want (%d, nil)", first, err, fresh)
		}
		if hwm, err := e.store.IDHighWaterMark(e.ctx); err != nil || hwm != first+10 {
			t.Fatalf("IDHighWaterMark = (%d, %v), want %d", hwm, err, first+10)
		}
		second, err := e.store.AllocateIDs(e.ctx, 5)
		if err != nil || second < first+10 {
			t.Fatalf("AllocateIDs(5) = (%d, %v), want >= %d", second, err, first+10)
		}
		third, err := e.store.AllocateIDs(e.ctx, 1)
		if err != nil || third < second+5 {
			t.Fatalf("AllocateIDs(1) = (%d, %v), want >= %d", third, err, second+5)
		}
		if hwm, err := e.store.IDHighWaterMark(e.ctx); err != nil || hwm != third+1 {
			t.Fatalf("IDHighWaterMark = (%d, %v), want %d", hwm, err, third+1)
		}
	})

	run("AllocateRunnerIDUnique", func(t *testing.T, e *storeEnv) {
		a, err := e.store.AllocateRunnerID(e.ctx, "a", nil, nil)
		if err != nil {
			t.Fatalf("AllocateRunnerID(a): %v", err)
		}
		b, err := e.store.AllocateRunnerID(e.ctx, "b", nil, nil)
		if err != nil {
			t.Fatalf("AllocateRunnerID(b): %v", err)
		}
		if a == b || a == e.runner || b == e.runner {
			t.Fatalf("runner IDs not unique: a=%d b=%d runner=%d", a, b, e.runner)
		}
	})

	run("RegistriesStablePermanentAndIndependent", func(t *testing.T, e *storeEnv) {
		ns := nextNamespace("reg")
		fresh := cfg.NewStore(t, ns)
		if err := fresh.Init(e.ctx); err != nil {
			t.Fatalf("Init: %v", err)
		}
		qa, err := fresh.QueueID(e.ctx, "a")
		if err != nil || qa != 1 {
			t.Fatalf("QueueID(a) = (%d, %v), want 1", qa, err)
		}
		qb, err := fresh.QueueID(e.ctx, "b")
		if err != nil || qb != 2 {
			t.Fatalf("QueueID(b) = (%d, %v), want 2", qb, err)
		}
		if qa2, err := fresh.QueueID(e.ctx, "a"); err != nil || qa2 != 1 {
			t.Fatalf("QueueID(a) second = (%d, %v), want 1", qa2, err)
		}
		ta, err := fresh.TypeID(e.ctx, "y")
		if err != nil || ta != 1 {
			t.Fatalf("TypeID(y) = (%d, %v), want 1", ta, err)
		}
		if ta2, err := fresh.TypeID(e.ctx, "y"); err != nil || ta2 != 1 {
			t.Fatalf("TypeID(y) second = (%d, %v), want 1", ta2, err)
		}
		qNames, err := fresh.QueueNames(e.ctx)
		if err != nil || !maps.Equal(qNames, map[int]string{1: "a", 2: "b"}) {
			t.Fatalf("QueueNames = (%v, %v)", qNames, err)
		}
		tNames, err := fresh.TypeNames(e.ctx)
		if err != nil || !maps.Equal(tNames, map[int]string{1: "y"}) {
			t.Fatalf("TypeNames = (%v, %v)", tNames, err)
		}
	})

	run("RegistryRefusesOverflow", func(t *testing.T, e *storeEnv) {
		bound := cfg.RegistryBound
		register := func(st spi.TaskStore, kind RegistryKind, name string) (int, error) {
			if kind == RegistryQueue {
				return st.QueueID(e.ctx, name)
			}
			return st.TypeID(e.ctx, name)
		}
		for _, kind := range []RegistryKind{RegistryQueue, RegistryType} {
			ns := nextNamespace("bnd")
			fresh := cfg.NewStore(t, ns)
			if err := fresh.Init(e.ctx); err != nil {
				t.Fatalf("Init: %v", err)
			}
			if id, err := register(fresh, kind, "first"); err != nil || id != 1 {
				t.Fatalf("%s first = (%d, %v), want 1", kind, id, err)
			}
			if cfg.FillRegistry != nil {
				cfg.FillRegistry(t, fresh, ns, kind, bound-1)
			} else {
				for id := 2; id <= bound-1; id++ {
					if _, err := register(fresh, kind, fmt.Sprintf("filler%d", id)); err != nil {
						t.Fatalf("%s filler %d: %v", kind, id, err)
					}
				}
			}
			if id, err := register(fresh, kind, "last"); err != nil || id != bound {
				t.Fatalf("%s last = (%d, %v), want %d", kind, id, err, bound)
			}
			if _, err := register(fresh, kind, "one-too-many"); !errors.Is(err, spi.ErrStore) {
				t.Fatalf("%s overflow = %v, want ErrStore", kind, err)
			}
			if id, err := register(fresh, kind, "first"); err != nil || id != 1 {
				t.Fatalf("%s first after overflow = (%d, %v)", kind, id, err)
			}
			if id, err := register(fresh, kind, "last"); err != nil || id != bound {
				t.Fatalf("%s last after overflow = (%d, %v)", kind, id, err)
			}
			var names map[int]string
			var err error
			if kind == RegistryQueue {
				names, err = fresh.QueueNames(e.ctx)
			} else {
				names, err = fresh.TypeNames(e.ctx)
			}
			if err != nil {
				t.Fatalf("%s names: %v", kind, err)
			}
			if names[1] != "first" || names[bound] != "last" {
				t.Fatalf("%s names missing first/last", kind)
			}
			for _, v := range names {
				if v == "one-too-many" {
					t.Fatalf("%s recorded overflowed name", kind)
				}
			}
		}
	})

	run("ValidationRulesRefused", func(t *testing.T, e *storeEnv) {
		queuesBefore, _ := e.store.QueueNames(e.ctx)
		typesBefore, _ := e.store.TypeNames(e.ctx)
		for _, bad := range []string{"", " ", "\t"} {
			if _, err := e.store.QueueID(e.ctx, bad); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("QueueID(%q) = %v, want ErrValidation", bad, err)
			}
			if _, err := e.store.TypeID(e.ctx, bad); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("TypeID(%q) = %v, want ErrValidation", bad, err)
			}
		}
		if qAfter, _ := e.store.QueueNames(e.ctx); !maps.Equal(qAfter, queuesBefore) {
			t.Fatalf("QueueNames changed after validation error")
		}
		if tAfter, _ := e.store.TypeNames(e.ctx); !maps.Equal(tAfter, typesBefore) {
			t.Fatalf("TypeNames changed after validation error")
		}
		if _, err := e.store.AllocateIDs(e.ctx, 0); !errors.Is(err, spi.ErrValidation) {
			t.Fatalf("AllocateIDs(0) = %v, want ErrValidation", err)
		}
		leased := e.leased(e.newTask())
		if _, err := e.store.Reschedule(e.ctx, leased.ID, leased.Revision, time.Time{}); !errors.Is(err, spi.ErrValidation) {
			t.Fatalf("Reschedule(zero) = %v, want ErrValidation", err)
		}
		if diff := diffTaskRecord(leased, e.get(leased.ID)); diff != "" {
			t.Fatalf("task changed after invalid Reschedule: %s", diff)
		}

		// Limits below 1 refused everywhere and change nothing.
		done := e.leased(e.newTask())
		if ok, err := e.store.Ack(e.ctx, done.ID, done.Revision, true, false, nil); err != nil || !ok {
			t.Fatalf("Ack: %v %v", ok, err)
		}
		ov := e.newTask()
		ov.StartBy = new(e.now().Add(contractShort))
		overdue := e.put(ov)
		fire := spi.TruncateMillis(e.now())
		if _, err := e.store.PutSchedule(e.ctx, e.cronDef("due", "* * * * *"), fire, fire); err != nil {
			t.Fatalf("PutSchedule: %v", err)
		}
		e.advance(contractPastShort)
		countsBefore := e.counts()

		for _, limit := range []int{0, -1, math.MinInt32} {
			if _, err := e.store.Promote(e.ctx, limit); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("Promote(%d) = %v", limit, err)
			}
			if _, err := e.store.Reclaim(e.ctx, limit); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("Reclaim(%d) = %v", limit, err)
			}
			if _, err := e.store.Expire(e.ctx, limit); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("Expire(%d) = %v", limit, err)
			}
			if _, err := e.store.Purge(e.ctx, spi.StateSucceeded, 0, limit); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("Purge(%d) = %v", limit, err)
			}
			if _, err := e.store.ReleaseKeys(e.ctx, limit); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("ReleaseKeys(%d) = %v", limit, err)
			}
			if _, err := e.store.DueSchedules(e.ctx, fire, limit); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("DueSchedules(%d) = %v", limit, err)
			}
			if _, err := e.store.Tasks(e.ctx, spi.StateQueued, nil, nil, limit); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("Tasks(%d) = %v", limit, err)
			}
			if _, err := e.store.Schedules(e.ctx, nil, limit); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("Schedules(%d) = %v", limit, err)
			}
			if _, err := e.store.UpcomingSchedules(e.ctx, limit); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("UpcomingSchedules(%d) = %v", limit, err)
			}
		}
		if e.counts() != countsBefore {
			t.Fatalf("counts changed after invalid limit calls")
		}
		if dues, err := e.store.DueSchedules(e.ctx, fire, 10); err != nil || len(dues) != 1 {
			t.Fatalf("DueSchedules = (%d, %v)", len(dues), err)
		}
		if exp, err := e.store.Expire(e.ctx, 10); err != nil || len(exp) != 1 || exp[0].ID != overdue {
			t.Fatalf("Expire = (%+v, %v)", exp, err)
		}
		if purged, err := e.store.Purge(e.ctx, spi.StateSucceeded, 0, 10); err != nil || purged != 1 {
			t.Fatalf("Purge = (%d, %v)", purged, err)
		}
	})

	run("PausingUnknownQueueChangesNothing", func(t *testing.T, e *storeEnv) {
		before, err := e.store.Queues(e.ctx)
		if err != nil {
			t.Fatalf("Queues: %v", err)
		}
		unknown := 0
		for _, q := range before {
			if q.ID > unknown {
				unknown = q.ID
			}
		}
		unknown++
		if err := e.store.PauseQueue(e.ctx, unknown, true); err != nil {
			t.Fatalf("PauseQueue(unknown): %v", err)
		}
		after, err := e.store.Queues(e.ctx)
		if err != nil || !slices.Equal(before, after) {
			t.Fatalf("Queues changed: %+v vs %+v (err=%v)", after, before, err)
		}
		reg, err := e.store.QueueID(e.ctx, "registered-after-a-pause")
		if err != nil {
			t.Fatalf("QueueID: %v", err)
		}
		qs, err := e.store.Queues(e.ctx)
		if err != nil {
			t.Fatalf("Queues: %v", err)
		}
		for _, q := range qs {
			if q.ID == reg && q.Paused {
				t.Fatalf("newly registered queue %d inherited paused flag from unknown pause", reg)
			}
		}
	})

	// Enqueue & unique key semantics.
	run("EnqueueImmediateFutureOptionalAndEmptyText", func(t *testing.T, e *storeEnv) {
		before := e.now()
		id := e.put(e.newTask())
		after := e.now()
		got := e.get(id)
		if got.State != spi.StateQueued || got.Attempts != 0 || got.QueueID != e.queue || got.TypeID != e.typeID {
			t.Fatalf("unexpected immediate task: %+v", got)
		}
		assertTimeBetween(t, "dueAt", got.DueAt, spi.TruncateMillis(before), after.Add(time.Millisecond))
		assertTimeBetween(t, "stateChangedAt", got.StateChangedAt, spi.TruncateMillis(before), after.Add(time.Millisecond))

		due := spi.TruncateMillis(e.now().Add(time.Hour))
		fut := e.newTask()
		fut.DueAt = &due
		futID := e.put(fut)
		gotFut := e.get(futID)
		if gotFut.State != spi.StateScheduled || !equalTimePtr(gotFut.DueAt, &due) {
			t.Fatalf("future task = %+v", gotFut)
		}

		// Empty text stored as empty string, not nil.
		empty := e.newTask()
		empty.Account = new("")
		empty.Headers = map[string]string{"h": ""}
		emptyID := e.put(empty)
		gotEmpty := e.get(emptyID)
		if gotEmpty.Account == nil || *gotEmpty.Account != "" {
			t.Fatalf("empty account = %v, want empty string", gotEmpty.Account)
		}
		if len(gotEmpty.Headers) != 1 || gotEmpty.Headers["h"] != "" {
			t.Fatalf("empty header = %v", gotEmpty.Headers)
		}
		if _, err := e.store.Cancel(e.ctx, emptyID, gotEmpty.Revision, new(""), nil); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if r := e.get(emptyID).CancelReason; r == nil || *r != "" {
			t.Fatalf("empty cancelReason = %v, want empty string", r)
		}
	})

	run("NewTaskNormalizationOnEveryWayIn", func(t *testing.T, e *storeEnv) {
		// Missing CreatedAt -> defaulted to StateChangedAt.
		fire := spi.TruncateMillis(e.now().Add(time.Second))
		single := e.newTask()
		single.CreatedAt = nil
		batched := e.newTask()
		batched.CreatedAt = nil
		batched.DueAt = new(spi.TruncateMillis(e.now().Add(time.Hour)))
		if _, err := e.store.PutSchedule(e.ctx, e.cronDef("nightly", "* * * * *"), fire, fire); err != nil {
			t.Fatalf("PutSchedule: %v", err)
		}
		occ := e.newTask()
		occ.CreatedAt = nil
		occ.DueAt = &fire
		occ.State = spi.StateScheduled

		e.put(single)
		if outs, err := e.store.EnqueueAll(e.ctx, []spi.TaskRecord{batched}); err != nil || len(outs) != 1 || outs[0] != spi.OutcomeStored() {
			t.Fatalf("EnqueueAll: (%+v, %v)", outs, err)
		}
		if out, err := e.store.CommitSchedule(e.ctx, e.dueOf("nightly", fire), fire.Add(time.Minute), occ); err != nil || out != spi.CommitStored {
			t.Fatalf("CommitSchedule: (%v, %v)", out, err)
		}
		for _, id := range []int64{single.ID, batched.ID, occ.ID} {
			got := e.get(id)
			if !equalTimePtr(got.CreatedAt, got.StateChangedAt) {
				t.Fatalf("task %d: createdAt=%v != stateChangedAt=%v", id, got.CreatedAt, got.StateChangedAt)
			}
		}

		// KeyKeep without UniqueKey is dropped on each way in.
		keep := 5 * time.Minute
		kSingle := e.newTask()
		kSingle.KeyKeep = &keep
		kBatched := e.newTask()
		kBatched.KeyKeep = &keep
		if _, err := e.store.PutSchedule(e.ctx, e.cronDef("kdrop", "* * * * *"), fire, fire); err != nil {
			t.Fatalf("PutSchedule: %v", err)
		}
		kOcc := e.newTask()
		kOcc.DueAt = &fire
		kOcc.State = spi.StateScheduled
		kOcc.KeyKeep = &keep
		e.put(kSingle)
		if _, err := e.store.EnqueueAll(e.ctx, []spi.TaskRecord{kBatched}); err != nil {
			t.Fatalf("EnqueueAll: %v", err)
		}
		if out, err := e.store.CommitSchedule(e.ctx, e.dueOf("kdrop", fire), fire.Add(time.Minute), kOcc); err != nil || out != spi.CommitStored {
			t.Fatalf("CommitSchedule: %v %v", out, err)
		}
		for _, id := range []int64{kSingle.ID, kBatched.ID, kOcc.ID} {
			if e.get(id).KeyKeep != nil {
				t.Fatalf("task %d kept keyKeep without uniqueKey", id)
			}
		}

		// Empty unique key refused on each way in and nothing stored.
		badSingle := withKey(e.newTask(), "", nil)
		sound := e.newTask()
		badBatched := withKey(e.newTask(), "", nil)
		if _, err := e.store.PutSchedule(e.ctx, e.cronDef("badkey", "* * * * *"), fire, fire); err != nil {
			t.Fatalf("PutSchedule: %v", err)
		}
		badOcc := withKey(e.newTask(), "", nil)
		badOcc.DueAt = &fire
		badOcc.State = spi.StateScheduled
		if _, err := e.store.Enqueue(e.ctx, badSingle); !errors.Is(err, spi.ErrValidation) {
			t.Fatalf("Enqueue empty key = %v, want ErrValidation", err)
		}
		if _, err := e.store.EnqueueAll(e.ctx, []spi.TaskRecord{sound, badBatched}); !errors.Is(err, spi.ErrValidation) {
			t.Fatalf("EnqueueAll empty key = %v, want ErrValidation", err)
		}
		if _, err := e.store.CommitSchedule(e.ctx, e.dueOf("badkey", fire), fire.Add(time.Minute), badOcc); !errors.Is(err, spi.ErrValidation) {
			t.Fatalf("CommitSchedule empty key = %v, want ErrValidation", err)
		}
		for _, id := range []int64{badSingle.ID, sound.ID, badBatched.ID, badOcc.ID} {
			if got, err := e.store.Task(e.ctx, id); err != nil || got != nil {
				t.Fatalf("task %d should not exist: (%v, %v)", id, got, err)
			}
		}
		if nf := e.nextFireOf("badkey"); !nf.Equal(fire) {
			t.Fatalf("badkey nextFire = %v, want %v", nf, fire)
		}

		// Every producer field stored as given and run fields stripped on every way in.
		later := spi.TruncateMillis(e.now().Add(time.Hour))
		past := spi.TruncateMillis(e.now().Add(-time.Second))
		evSched := e.withRunFields(e.everyField("ev1"))
		evSched.DueAt = &later
		evQueued := e.withRunFields(e.everyField("ev2"))
		evQueued.DueAt = &past
		evQueued.Revision = 515_151
		e.put(evSched)
		e.put(evQueued)
		e.assertStoredAsGiven(evSched, spi.StateScheduled, "enqueue scheduled")
		e.assertStoredAsGiven(evQueued, spi.StateQueued, "enqueue queued")

		evB1 := e.withRunFields(e.everyField("ev3"))
		evB1.DueAt = &later
		evB1.Revision = 626_262
		evB2 := e.withRunFields(e.everyField("ev4"))
		evB2.DueAt = &past
		evB2.Revision = 737_373
		if outs, err := e.store.EnqueueAll(e.ctx, []spi.TaskRecord{evB1, evB2}); err != nil || len(outs) != 2 || outs[0] != spi.OutcomeStored() || outs[1] != spi.OutcomeStored() {
			t.Fatalf("EnqueueAll everyField: (%+v, %v)", outs, err)
		}
		e.assertStoredAsGiven(evB1, spi.StateScheduled, "enqueueAll scheduled")
		e.assertStoredAsGiven(evB2, spi.StateQueued, "enqueueAll queued")

		if _, err := e.store.PutSchedule(e.ctx, e.cronDef("every", "* * * * *"), fire, fire); err != nil {
			t.Fatalf("PutSchedule(every): %v", err)
		}
		evOcc := e.withRunFields(e.everyField("ev5"))
		evOcc.DueAt = &fire
		evOcc.Revision = 848_484
		if out, err := e.store.CommitSchedule(e.ctx, e.dueOf("every", fire), later, evOcc); err != nil || out != spi.CommitStored {
			t.Fatalf("CommitSchedule everyField: (%v, %v)", out, err)
		}
		e.assertStoredAsGiven(evOcc, spi.StateScheduled, "commitSchedule")
	})

	run("EnqueueExistingIDReturnsExistsInEveryState", func(t *testing.T, e *storeEnv) {
		order := []spi.TaskState{
			spi.StateLeased, spi.StateSucceeded, spi.StateDead, spi.StateCancelled,
			spi.StateExpired, spi.StateQueued, spi.StateScheduled,
		}
		for _, state := range order {
			key := "k-" + state.String()
			id := e.inState(state, withKey(e.newTask(), key, new(time.Hour)))
			before := e.get(id)
			if before.State != state {
				t.Fatalf("state = %s, want %s", before.State, state)
			}
			countsBefore := e.counts()
			holder, err := e.store.TaskByKey(e.ctx, key)
			if err != nil || holder == nil || diffTaskRecord(*holder, before) != "" {
				t.Fatalf("TaskByKey(%s) = (%v, %v)", key, holder, err)
			}
			conflict := withKey(e.newTask(), key, new(time.Hour))
			conflict.ID = id
			conflict.EncodedPayload = new("conflicting")
			out, err := e.store.Enqueue(e.ctx, conflict)
			if err != nil || out != spi.OutcomeExists() {
				t.Fatalf("%s: Enqueue existing = (%+v, %v), want EXISTS", state, out, err)
			}
			if diff := diffTaskRecord(e.get(id), before); diff != "" {
				t.Fatalf("%s: task modified: %s", state, diff)
			}
			if e.counts() != countsBefore {
				t.Fatalf("%s: counts modified", state)
			}
		}
	})

	run("UniqueKeyDedupAndKeyKeepWindows", func(t *testing.T, e *storeEnv) {
		holder := e.put(withKey(e.newTask(), "order-1", nil))
		second := withKey(e.newTask(), "order-1", nil)
		out, err := e.store.Enqueue(e.ctx, second)
		if err != nil || out != spi.OutcomeDuplicateKey(holder) {
			t.Fatalf("duplicate Enqueue = (%+v, %v), want DuplicateKey(%d)", out, err, holder)
		}
		if got, err := e.store.Task(e.ctx, second.ID); err != nil || got != nil {
			t.Fatalf("rejected duplicate stored: (%v, %v)", got, err)
		}

		// Held while leased, released on ack/fail without keyKeep.
		leased := e.leased(withKey(e.newTask(), "leased-k", nil))
		if out, err := e.store.Enqueue(e.ctx, withKey(e.newTask(), "leased-k", nil)); err != nil || out != spi.OutcomeDuplicateKey(leased.ID) {
			t.Fatalf("while leased = (%+v, %v)", out, err)
		}
		if ok, err := e.store.Ack(e.ctx, leased.ID, leased.Revision, true, true, nil); err != nil || !ok {
			t.Fatalf("Ack: %v %v", ok, err)
		}
		e.put(withKey(e.newTask(), "leased-k", nil))

		// Held after terminal until keyUntil.
		kept := e.leased(withKey(e.newTask(), "kept-k", new(contractShort)))
		endedFrom := e.now()
		if ok, err := e.store.Ack(e.ctx, kept.ID, kept.Revision, true, true, nil); err != nil || !ok {
			t.Fatalf("Ack kept: %v %v", ok, err)
		}
		done := e.get(kept.ID)
		if done.StateChangedAt == nil || done.StateChangedAt.Before(spi.TruncateMillis(endedFrom)) {
			t.Fatalf("stateChangedAt = %v < %v", done.StateChangedAt, endedFrom)
		}
		if done.KeyUntil == nil {
			t.Fatalf("keyUntil is nil")
		}
		whileHeld, err := e.store.Enqueue(e.ctx, withKey(e.newTask(), "kept-k", nil))
		if err != nil {
			t.Fatalf("Enqueue whileHeld: %v", err)
		}
		e.assumeBefore(*done.KeyUntil)
		if whileHeld != spi.OutcomeDuplicateKey(kept.ID) {
			t.Fatalf("whileHeld = %+v, want DuplicateKey(%d)", whileHeld, kept.ID)
		}
		e.advance(contractPastShort)
		e.put(withKey(e.newTask(), "kept-k", nil))
	})

	run("EnqueueAllOrderOutcomesAndDuplicates", func(t *testing.T, e *storeEnv) {
		a := withKey(e.newTask(), "k", nil)
		a.EncodedPayload = new("pa")
		b := withKey(e.newTask(), "k", nil)
		b.EncodedPayload = new("pb")
		c := e.newTask()
		c.EncodedPayload = new("pc")

		outs, err := e.store.EnqueueAll(e.ctx, []spi.TaskRecord{a, b, c, a})
		if err != nil {
			t.Fatalf("EnqueueAll: %v", err)
		}
		want := []spi.EnqueueOutcome{
			spi.OutcomeStored(),
			spi.OutcomeDuplicateKey(a.ID),
			spi.OutcomeStored(),
			spi.OutcomeExists(),
		}
		if !slices.Equal(outs, want) {
			t.Fatalf("outcomes = %+v, want %+v", outs, want)
		}
		if got, err := e.store.Task(e.ctx, b.ID); err != nil || got != nil {
			t.Fatalf("duplicate b should not exist: (%v, %v)", got, err)
		}
		if e.counts().Queued != 2 {
			t.Fatalf("queued = %d, want 2", e.counts().Queued)
		}
	})

	run("ConcurrentEnqueueKeyAndIDContention", func(t *testing.T, e *storeEnv) {
		// Same key across 8 goroutines -> 1 winner, 7 duplicates naming winner.
		for round := range 3 {
			key := fmt.Sprintf("race-%d", round)
			recs := make([]spi.TaskRecord, 8)
			for i := range recs {
				recs[i] = withKey(e.newTask(), key, nil)
			}
			outs, err := runConcurrently(len(recs), func(i int) (spi.EnqueueOutcome, error) {
				return e.store.Enqueue(e.ctx, recs[i])
			})
			if err != nil {
				t.Fatalf("round %d concurrent Enqueue: %v", round, err)
			}
			var winner int64
			winners := 0
			for i, out := range outs {
				if out == spi.OutcomeStored() {
					winners++
					winner = recs[i].ID
				}
			}
			if winners != 1 {
				t.Fatalf("round %d: winners = %d, want 1", round, winners)
			}
			for i, out := range outs {
				if recs[i].ID != winner {
					if out != spi.OutcomeDuplicateKey(winner) {
						t.Fatalf("round %d[%d]: outcome = %+v, want DuplicateKey(%d)", round, i, out, winner)
					}
					if got, err := e.store.Task(e.ctx, recs[i].ID); err != nil || got != nil {
						t.Fatalf("loser %d stored", recs[i].ID)
					}
				}
			}
			holder, err := e.store.TaskByKey(e.ctx, key)
			if err != nil || holder == nil || holder.ID != winner {
				t.Fatalf("TaskByKey(%s) = (%v, %v), want %d", key, holder, err, winner)
			}
		}

		// Same ID with different keys -> 1 winner, 7 EXISTS, loser keys never held.
		for round := range 3 {
			id := e.allocID()
			recs := make([]spi.TaskRecord, 8)
			for i := range recs {
				r := withKey(e.newTask(), fmt.Sprintf("same-id-%d-%d", round, i), nil)
				r.ID = id
				r.EncodedPayload = new(fmt.Sprintf("p%d", i))
				recs[i] = r
			}
			outs, err := runConcurrently(len(recs), func(i int) (spi.EnqueueOutcome, error) {
				return e.store.Enqueue(e.ctx, recs[i])
			})
			if err != nil {
				t.Fatalf("same-id round %d: %v", round, err)
			}
			winnerIdx := -1
			for i, out := range outs {
				if out == spi.OutcomeStored() {
					if winnerIdx >= 0 {
						t.Fatalf("multiple winners for ID %d", id)
					}
					winnerIdx = i
				} else if out != spi.OutcomeExists() {
					t.Fatalf("loser outcome = %+v, want EXISTS", out)
				}
			}
			if winnerIdx < 0 {
				t.Fatalf("no winner for ID %d", id)
			}
			for i, r := range recs {
				if i != winnerIdx {
					if got, err := e.store.TaskByKey(e.ctx, *r.UniqueKey); err != nil || got != nil {
						t.Fatalf("loser key %s held by %v", *r.UniqueKey, got)
					}
				}
			}
			stored := e.get(id)
			if !equalStrPtr(stored.EncodedPayload, recs[winnerIdx].EncodedPayload) {
				t.Fatalf("stored payload mismatch")
			}
		}

		// Racing key cleanup (ReleaseKeys + Purge) against new holder enqueue.
		var oldIDs []int64
		for round := range 4 {
			tRec := e.leased(withKey(e.newTask(), fmt.Sprintf("swap-%d", round), new(contractShort)))
			if ok, err := e.store.Ack(e.ctx, tRec.ID, tRec.Revision, true, true, nil); err != nil || !ok {
				t.Fatalf("Ack: %v %v", ok, err)
			}
			oldIDs = append(oldIDs, tRec.ID)
		}
		e.advance(contractPastShort)
		for round := range 4 {
			key := fmt.Sprintf("swap-%d", round)
			recs := make([]spi.TaskRecord, 6)
			for i := range recs {
				recs[i] = withKey(e.newTask(), key, nil)
			}
			outs, err := runConcurrently(len(recs)+2, func(i int) (spi.EnqueueOutcome, error) {
				if i == len(recs) {
					_, err := e.store.ReleaseKeys(e.ctx, 10)
					return spi.EnqueueOutcome{Kind: -1}, err
				}
				if i == len(recs)+1 {
					_, err := e.store.Purge(e.ctx, spi.StateSucceeded, 0, 10)
					return spi.EnqueueOutcome{Kind: -1}, err
				}
				return e.store.Enqueue(e.ctx, recs[i])
			})
			if err != nil {
				t.Fatalf("swap round %d: %v", round, err)
			}
			var winner int64
			winners := 0
			for i := range recs {
				if outs[i] == spi.OutcomeStored() {
					winners++
					winner = recs[i].ID
				}
			}
			if winners != 1 {
				t.Fatalf("swap round %d winners = %d, want 1", round, winners)
			}
			if holder, err := e.store.TaskByKey(e.ctx, key); err != nil || holder == nil || holder.ID != winner {
				t.Fatalf("swap round %d holder = (%v, %v), want %d", round, holder, err, winner)
			}
		}
		_, _ = e.store.ReleaseKeys(e.ctx, 10)
		for {
			n, err := e.store.Purge(e.ctx, spi.StateSucceeded, 0, 10)
			if err != nil {
				t.Fatalf("Purge: %v", err)
			}
			if n == 0 {
				break
			}
		}
		for _, id := range oldIDs {
			if got, err := e.store.Task(e.ctx, id); err != nil || got != nil {
				t.Fatalf("old task %d not purged", id)
			}
		}
	})

	// Claim fairness, grants, filtering, and concurrency.
	run("ClaimOrderingGrantsAndFiltering", func(t *testing.T, e *storeEnv) {
		if got := e.claim(5); len(got) != 0 {
			t.Fatalf("empty queue claim = %d", len(got))
		}
		// Order by due then id.
		base := spi.TruncateMillis(e.now().Add(-60 * time.Second))
		late := e.newTask()
		late.DueAt = new(base.Add(10 * time.Second))
		lateID := e.put(late)
		early1 := e.newTask()
		early1.DueAt = new(base)
		early1ID := e.put(early1)
		early2 := e.newTask()
		early2.DueAt = new(base)
		early2ID := e.put(early2)
		claimed := e.claim(3)
		if len(claimed) != 3 || claimed[2].ID != lateID {
			t.Fatalf("claim order = %v, want late=%d last", taskIDs(claimed), lateID)
		}
		if claimed[0].ID != min(early1ID, early2ID) || claimed[1].ID != max(early1ID, early2ID) {
			t.Fatalf("claim ties = [%d,%d], want [%d,%d]", claimed[0].ID, claimed[1].ID, min(early1ID, early2ID), max(early1ID, early2ID))
		}
		for _, c := range claimed {
			if diff := diffTaskRecord(c, e.get(c.ID)); diff != "" {
				t.Fatalf("claimed task differs from Task(): %s", diff)
			}
		}

		// Two-pass QueueGrant fairness and caps.
		second, err := e.store.QueueID(e.ctx, "second")
		if err != nil {
			t.Fatalf("QueueID: %v", err)
		}
		emptyQ, err := e.store.QueueID(e.ctx, "empty")
		if err != nil {
			t.Fatalf("QueueID: %v", err)
		}
		var firstIDs, secondIDs []int64
		past := spi.TruncateMillis(e.now().Add(-60 * time.Second))
		for i := range 5 {
			r1 := e.newTask()
			r1.DueAt = new(past.Add(time.Duration(2*i) * time.Millisecond))
			firstIDs = append(firstIDs, e.put(r1))
			r2 := e.newTaskFor(second, e.typeID)
			r2.DueAt = new(past.Add(time.Duration(2*i+1) * time.Millisecond))
			secondIDs = append(secondIDs, e.put(r2))
		}
		grants := []spi.QueueGrant{
			{QueueID: e.queue, Share: 1, Cap: 2},
			{QueueID: emptyQ, Share: 3, Cap: 3},
			{QueueID: second, Share: 1, Cap: 4},
		}
		got, err := e.store.Claim(e.ctx, spi.ClaimRequest{
			Grants: grants, Count: 6, Lease: contractLease, RunnerID: e.runner,
		})
		if err != nil {
			t.Fatalf("Claim grants: %v", err)
		}
		want := []int64{firstIDs[0], secondIDs[0], firstIDs[1], secondIDs[1], secondIDs[2], secondIDs[3]}
		if !slices.Equal(taskIDs(got), want) {
			t.Fatalf("grant claim = %v, want %v", taskIDs(got), want)
		}
		if e.get(firstIDs[2]).State != spi.StateQueued || e.get(secondIDs[4]).State != spi.StateQueued {
			t.Fatalf("remaining tasks should stay QUEUED")
		}

		// Paused queues, zero shares, and partial fills.
		pausedQ, _ := e.store.QueueID(e.ctx, "paused")
		zeroQ, _ := e.store.QueueID(e.ctx, "zero")
		partialQ, _ := e.store.QueueID(e.ctx, "partial")
		pausedID := e.put(e.newTaskFor(pausedQ, e.typeID))
		zeroID := e.put(e.newTaskFor(zeroQ, e.typeID))
		partialID := e.put(e.newTaskFor(partialQ, e.typeID))
		if err := e.store.PauseQueue(e.ctx, pausedQ, true); err != nil {
			t.Fatalf("PauseQueue: %v", err)
		}
		got2, err := e.store.Claim(e.ctx, spi.ClaimRequest{
			Grants: []spi.QueueGrant{
				{QueueID: pausedQ, Share: 2, Cap: 5},
				{QueueID: zeroQ, Share: 0, Cap: 5},
				{QueueID: partialQ, Share: 2, Cap: 5},
				{QueueID: e.queue, Share: 1, Cap: 2},
			},
			Count: 5, Lease: contractLease, RunnerID: e.runner,
		})
		if err != nil {
			t.Fatalf("Claim paused/zero: %v", err)
		}
		want2 := []int64{partialID, firstIDs[2], firstIDs[3]}
		if !slices.Equal(taskIDs(got2), want2) {
			t.Fatalf("paused/zero claim = %v, want %v", taskIDs(got2), want2)
		}
		if e.get(pausedID).State != spi.StateQueued || e.get(zeroID).State != spi.StateQueued {
			t.Fatalf("paused/zero tasks must stay QUEUED")
		}

		// KnownTypeIDs filtering skips unknown types without consuming attempts.
		otherType, _ := e.store.TypeID(e.ctx, "other")
		q3, _ := e.store.QueueID(e.ctx, "typefilter")
		knownID := e.put(e.newTaskFor(q3, e.typeID))
		unknownID := e.put(e.newTaskFor(q3, otherType))
		unknownBefore := e.get(unknownID)
		filtered := e.claimFull(5, contractLease, intSet(e.typeID), q3)
		if !slices.Equal(taskIDs(filtered), []int64{knownID}) {
			t.Fatalf("filtered claim = %v, want [%d]", taskIDs(filtered), knownID)
		}
		if diff := diffTaskRecord(e.get(unknownID), unknownBefore); diff != "" {
			t.Fatalf("unknown type task mutated: %s", diff)
		}
		if gotOther := e.claimFull(1, contractLease, intSet(otherType), q3); !slices.Equal(taskIDs(gotOther), []int64{unknownID}) {
			t.Fatalf("claim otherType = %v, want [%d]", taskIDs(gotOther), unknownID)
		}
	})

	run("ConcurrentClaimsAndAllocateIDs", func(t *testing.T, e *storeEnv) {
		const total = 120
		for range total {
			e.putNew()
		}
		perThread, err := runConcurrently(8, func(_ int) ([]int64, error) {
			w, err := e.store.AllocateRunnerID(e.ctx, "t", nil, nil)
			if err != nil {
				return nil, err
			}
			var mine []int64
			for {
				got, err := e.store.Claim(e.ctx, spi.ClaimRequest{
					Grants: []spi.QueueGrant{{QueueID: e.queue, Share: 5, Cap: 5}},
					Count:  5, Lease: contractLease, RunnerID: w,
				})
				if err != nil {
					return nil, err
				}
				if len(got) == 0 {
					return mine, nil
				}
				for _, r := range got {
					mine = append(mine, r.ID)
				}
			}
		})
		if err != nil {
			t.Fatalf("concurrent Claim: %v", err)
		}
		seen := make(map[int64]bool, total)
		for _, list := range perThread {
			for _, id := range list {
				if seen[id] {
					t.Fatalf("duplicate claim for task %d", id)
				}
				seen[id] = true
			}
		}
		if len(seen) != total {
			t.Fatalf("claimed %d unique tasks, want %d", len(seen), total)
		}

		// Concurrent AllocateIDs of mixed block sizes never overlap.
		type idRange struct {
			first int64
			count int
		}
		sizes := []int{1, 64}
		rangesPerThread, err := runConcurrently(8, func(idx int) ([]idRange, error) {
			out := make([]idRange, 0, 50)
			for i := range 50 {
				cnt := sizes[(idx+i)%2]
				first, err := e.store.AllocateIDs(e.ctx, cnt)
				if err != nil {
					return nil, err
				}
				out = append(out, idRange{first: first, count: cnt})
			}
			return out, nil
		})
		if err != nil {
			t.Fatalf("concurrent AllocateIDs: %v", err)
		}
		var all []idRange
		for _, list := range rangesPerThread {
			all = append(all, list...)
		}
		slices.SortFunc(all, func(a, b idRange) int { return cmp.Compare(a.first, b.first) })
		for i := 1; i < len(all); i++ {
			if all[i].first < all[i-1].first+int64(all[i-1].count) {
				t.Fatalf("overlapping ID ranges: %+v and %+v", all[i-1], all[i])
			}
		}
	})

	// Register the remaining contract groups.
	registerStoreLifecycleTests(run)
	registerStoreMaintenanceAndAdminTests(run, cfg)
	registerStoreScheduleTests(run)
}

func withKey(rec spi.TaskRecord, key string, keep *time.Duration) spi.TaskRecord {
	rec.UniqueKey = new(key)
	rec.KeyKeep = keep
	return rec
}

func intSet(ids ...int) map[int]struct{} {
	m := make(map[int]struct{}, len(ids))
	for _, id := range ids {
		m[id] = struct{}{}
	}
	return m
}

func taskIDs(recs []spi.TaskRecord) []int64 {
	out := make([]int64, len(recs))
	for i, r := range recs {
		out[i] = r.ID
	}
	return out
}

func expiredTaskIDs(items []spi.ExpiredTask) []int64 {
	out := make([]int64, len(items))
	for i, x := range items {
		out[i] = x.ID
	}
	return out
}

func expiredLeaseIDs(items []spi.ExpiredLease) []int64 {
	out := make([]int64, len(items))
	for i, x := range items {
		out[i] = x.ID
	}
	return out
}

func assertTimeBetween(t *testing.T, label string, got *time.Time, lo, hi time.Time) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s is nil, want between %v and %v", label, lo, hi)
	}
	if got.Before(lo) || got.After(hi) {
		t.Fatalf("%s = %v, want between %v and %v", label, *got, lo, hi)
	}
}

func equalStrPtr(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalIntPtr(a, b *int) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalInt64Ptr(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalDurPtr(a, b *time.Duration) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalTimePtr(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

func equalStringMap(a, b map[string]string) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return maps.Equal(a, b)
}

func equalStepMap(a, b map[string]spi.StepResult) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || !va.At.Equal(vb.At) || !equalStrPtr(va.Result, vb.Result) {
			return false
		}
	}
	return true
}

func equalFailureSlice(a, b []spi.FailureInfo) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Attempt != b[i].Attempt ||
			!equalTimePtr(a[i].At, b[i].At) ||
			!equalStrPtr(a[i].Type, b[i].Type) ||
			!equalStrPtr(a[i].Message, b[i].Message) ||
			!equalStrPtr(a[i].Stack, b[i].Stack) {
			return false
		}
	}
	return true
}

func diffTaskRecord(a, b spi.TaskRecord) string {
	switch {
	case a.ID != b.ID:
		return fmt.Sprintf("ID %d != %d", a.ID, b.ID)
	case a.Revision != b.Revision:
		return fmt.Sprintf("Revision %d != %d", a.Revision, b.Revision)
	case a.QueueID != b.QueueID:
		return fmt.Sprintf("QueueID %d != %d", a.QueueID, b.QueueID)
	case a.TypeID != b.TypeID:
		return fmt.Sprintf("TypeID %d != %d", a.TypeID, b.TypeID)
	case a.PayloadVersion != b.PayloadVersion:
		return fmt.Sprintf("PayloadVersion %d != %d", a.PayloadVersion, b.PayloadVersion)
	case a.State != b.State:
		return fmt.Sprintf("State %s != %s", a.State, b.State)
	case a.Attempts != b.Attempts:
		return fmt.Sprintf("Attempts %d != %d", a.Attempts, b.Attempts)
	case a.MaxAttempts != b.MaxAttempts:
		return fmt.Sprintf("MaxAttempts %d != %d", a.MaxAttempts, b.MaxAttempts)
	case !equalTimePtr(a.CreatedAt, b.CreatedAt):
		return fmt.Sprintf("CreatedAt %v != %v", a.CreatedAt, b.CreatedAt)
	case !equalTimePtr(a.DueAt, b.DueAt):
		return fmt.Sprintf("DueAt %v != %v", a.DueAt, b.DueAt)
	case !equalTimePtr(a.StateChangedAt, b.StateChangedAt):
		return fmt.Sprintf("StateChangedAt %v != %v", a.StateChangedAt, b.StateChangedAt)
	case !equalStrPtr(a.EncodedPayload, b.EncodedPayload):
		return fmt.Sprintf("EncodedPayload differs (%v vs %v)", a.EncodedPayload != nil, b.EncodedPayload != nil)
	case !equalIntPtr(a.RunnerID, b.RunnerID):
		return fmt.Sprintf("RunnerID %v != %v", a.RunnerID, b.RunnerID)
	case !equalTimePtr(a.LeaseUntil, b.LeaseUntil):
		return fmt.Sprintf("LeaseUntil %v != %v", a.LeaseUntil, b.LeaseUntil)
	case !equalTimePtr(a.ClaimedAt, b.ClaimedAt):
		return fmt.Sprintf("ClaimedAt %v != %v", a.ClaimedAt, b.ClaimedAt)
	case !equalStrPtr(a.Account, b.Account):
		return fmt.Sprintf("Account %v != %v", a.Account, b.Account)
	case !equalStringMap(a.Headers, b.Headers):
		return fmt.Sprintf("Headers %v != %v", a.Headers, b.Headers)
	case !equalStrPtr(a.UniqueKey, b.UniqueKey):
		return fmt.Sprintf("UniqueKey %v != %v", a.UniqueKey, b.UniqueKey)
	case !equalDurPtr(a.KeyKeep, b.KeyKeep):
		return fmt.Sprintf("KeyKeep %v != %v", a.KeyKeep, b.KeyKeep)
	case !equalTimePtr(a.KeyUntil, b.KeyUntil):
		return fmt.Sprintf("KeyUntil %v != %v", a.KeyUntil, b.KeyUntil)
	case !equalStrPtr(a.RetryPolicy, b.RetryPolicy):
		return fmt.Sprintf("RetryPolicy %v != %v", a.RetryPolicy, b.RetryPolicy)
	case !equalStrPtr(a.ScheduleID, b.ScheduleID):
		return fmt.Sprintf("ScheduleID %v != %v", a.ScheduleID, b.ScheduleID)
	case !equalInt64Ptr(a.RetryOf, b.RetryOf):
		return fmt.Sprintf("RetryOf %v != %v", a.RetryOf, b.RetryOf)
	case !equalTimePtr(a.StartBy, b.StartBy):
		return fmt.Sprintf("StartBy %v != %v", a.StartBy, b.StartBy)
	case !equalDurPtr(a.MaxRunTime, b.MaxRunTime):
		return fmt.Sprintf("MaxRunTime %v != %v", a.MaxRunTime, b.MaxRunTime)
	case !equalTimePtr(a.CancelRequestedAt, b.CancelRequestedAt):
		return fmt.Sprintf("CancelRequestedAt %v != %v", a.CancelRequestedAt, b.CancelRequestedAt)
	case !equalStrPtr(a.CancelReason, b.CancelReason):
		return fmt.Sprintf("CancelReason %v != %v", a.CancelReason, b.CancelReason)
	case !equalStrPtr(a.Progress, b.Progress):
		return fmt.Sprintf("Progress %v != %v", a.Progress, b.Progress)
	case !equalStepMap(a.Steps, b.Steps):
		return fmt.Sprintf("Steps %v != %v", a.Steps, b.Steps)
	case !equalFailureSlice(a.Failures, b.Failures):
		return fmt.Sprintf("Failures %v != %v", a.Failures, b.Failures)
	default:
		return ""
	}
}

func equalStoredSchedule(a, b spi.StoredSchedule) bool {
	return a.EqualDefinition(b) && a.Paused == b.Paused && a.Revision == b.Revision
}

func equalScheduleEntries(a, b []spi.ScheduleEntry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !equalStoredSchedule(a[i].Definition, b[i].Definition) || !a[i].NextFireAt.Equal(b[i].NextFireAt) {
			return false
		}
	}
	return true
}

type stateSnapshot struct {
	tasks      map[int64]*spi.TaskRecord
	byKey      map[string]*spi.TaskRecord
	counts     map[int]spi.StateCounts
	schedules  []spi.ScheduleEntry
	nextFires  map[string]time.Time
	hwm        int64
	queueNames map[int]string
	typeNames  map[int]string
}

func (e *storeEnv) captureStateSnapshot(ids []int64, keys []string) stateSnapshot {
	e.t.Helper()
	snap := stateSnapshot{
		tasks: make(map[int64]*spi.TaskRecord, len(ids)),
		byKey: make(map[string]*spi.TaskRecord, len(keys)),
	}
	var err error
	for _, id := range ids {
		snap.tasks[id], err = e.store.Task(e.ctx, id)
		if err != nil {
			e.t.Fatalf("Task(%d): %v", id, err)
		}
	}
	for _, k := range keys {
		snap.byKey[k], err = e.store.TaskByKey(e.ctx, k)
		if err != nil {
			e.t.Fatalf("TaskByKey(%s): %v", k, err)
		}
	}
	snap.counts, err = e.store.Counts(e.ctx)
	if err != nil {
		e.t.Fatalf("Counts: %v", err)
	}
	snap.schedules, err = e.store.Schedules(e.ctx, nil, math.MaxInt32)
	if err != nil {
		e.t.Fatalf("Schedules: %v", err)
	}
	snap.nextFires, err = e.store.NextFireTimes(e.ctx)
	if err != nil {
		e.t.Fatalf("NextFireTimes: %v", err)
	}
	snap.hwm, err = e.store.IDHighWaterMark(e.ctx)
	if err != nil {
		e.t.Fatalf("IDHighWaterMark: %v", err)
	}
	snap.queueNames, err = e.store.QueueNames(e.ctx)
	if err != nil {
		e.t.Fatalf("QueueNames: %v", err)
	}
	snap.typeNames, err = e.store.TypeNames(e.ctx)
	if err != nil {
		e.t.Fatalf("TypeNames: %v", err)
	}
	return snap
}

func diffStateSnapshot(a, b stateSnapshot) string {
	for id, ta := range a.tasks {
		tb := b.tasks[id]
		if (ta == nil) != (tb == nil) {
			return fmt.Sprintf("task %d presence changed", id)
		}
		if ta != nil {
			if d := diffTaskRecord(*ta, *tb); d != "" {
				return fmt.Sprintf("task %d: %s", id, d)
			}
		}
	}
	for k, ta := range a.byKey {
		tb := b.byKey[k]
		if (ta == nil) != (tb == nil) {
			return fmt.Sprintf("key %s presence changed", k)
		}
		if ta != nil {
			if d := diffTaskRecord(*ta, *tb); d != "" {
				return fmt.Sprintf("key %s: %s", k, d)
			}
		}
	}
	if !maps.Equal(a.counts, b.counts) {
		return fmt.Sprintf("counts %v != %v", a.counts, b.counts)
	}
	if !equalScheduleEntries(a.schedules, b.schedules) {
		return fmt.Sprintf("schedules differ")
	}
	if len(a.nextFires) != len(b.nextFires) {
		return "nextFires length differs"
	}
	for k, va := range a.nextFires {
		if vb, ok := b.nextFires[k]; !ok || !va.Equal(vb) {
			return fmt.Sprintf("nextFire[%s] %v != %v", k, va, vb)
		}
	}
	if a.hwm != b.hwm {
		return fmt.Sprintf("hwm %d != %d", a.hwm, b.hwm)
	}
	if !maps.Equal(a.queueNames, b.queueNames) {
		return "queueNames differ"
	}
	if !maps.Equal(a.typeNames, b.typeNames) {
		return "typeNames differ"
	}
	return ""
}

// Keep unused bth import avoided if not needed in this file.
var _ = bth.MaxAttempts
