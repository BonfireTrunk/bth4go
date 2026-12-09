package bthtest_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/bthtest"
	"github.com/BonfireTrunk/bth4go/spi"
)

func TestMutableClock(t *testing.T) {
	t.Parallel()

	def := bthtest.NewMutableClock(time.Time{})
	wantDef := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	if !def.Now().Equal(wantDef) || def.Now().Location() != time.UTC {
		t.Fatalf("default clock = %v, want %v UTC", def.Now(), wantDef)
	}

	loc := time.FixedZone("UTC+2", 2*3600)
	start := time.Date(2026, 6, 1, 12, 0, 0, 0, loc)
	clk := bthtest.NewMutableClock(start)
	if clk.Now().Location() != time.UTC || !clk.Now().Equal(start.UTC()) {
		t.Fatalf("Now() = %v, want %v UTC", clk.Now(), start.UTC())
	}

	clk.Advance(90 * time.Second)
	if !clk.Now().Equal(start.UTC().Add(90 * time.Second)) {
		t.Fatalf("after Advance: %v", clk.Now())
	}

	next := time.Date(2027, 1, 2, 3, 4, 5, 0, loc)
	clk.Set(next)
	if clk.Now().Location() != time.UTC || !clk.Now().Equal(next.UTC()) {
		t.Fatalf("after Set: %v", clk.Now())
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				clk.Advance(time.Millisecond)
				_ = clk.Now()
			}
		})
	}
	wg.Wait()
	if got, want := clk.Now(), next.UTC().Add(800*time.Millisecond); !got.Equal(want) {
		t.Fatalf("after concurrent Advance: got %v, want %v", got, want)
	}
}

func TestInfoInitAndSchemaHooks(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	s := bthtest.NewInMemoryStore()
	info := s.Info()
	if info.Engine != "in-memory" || info.SchemaVersion != 1 {
		t.Fatalf("Info() = %+v, want in-memory v1", info)
	}
	if err := s.Init(ctx); err != nil {
		t.Fatalf("first Init: %v", err)
	}
	if err := s.Init(ctx); err != nil {
		t.Fatalf("second Init: %v", err)
	}

	s.WriteSchemaVersion(99)
	if err := s.Init(ctx); !errors.Is(err, spi.ErrStore) {
		t.Fatalf("Init with wrong version = %v, want ErrStore", err)
	}

	s.WriteSchemaVersion(1)
	if err := s.Init(ctx); err != nil {
		t.Fatalf("Init after restoring version: %v", err)
	}

	s.RemoveSchemaVersion()
	if err := s.Init(ctx); !errors.Is(err, spi.ErrStore) {
		t.Fatalf("Init with removed version = %v, want ErrStore", err)
	}
}

func TestRegistriesAndFillRegistry(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	s := bthtest.NewInMemoryStore(bthtest.WithRegistryBound(50))
	if _, err := s.QueueID(ctx, "  "); !errors.Is(err, spi.ErrValidation) {
		t.Fatalf("blank queue name err = %v, want ErrValidation", err)
	}
	if _, err := s.TypeID(ctx, ""); !errors.Is(err, spi.ErrValidation) {
		t.Fatalf("empty type name err = %v, want ErrValidation", err)
	}

	q1, err := s.QueueID(ctx, "first")
	if err != nil || q1 != 1 {
		t.Fatalf("QueueID(first) = %d, %v", q1, err)
	}
	t1, err := s.TypeID(ctx, "t-first")
	if err != nil || t1 != 1 {
		t.Fatalf("TypeID(t-first) = %d, %v", t1, err)
	}

	s.FillRegistry(50, 50)
	qLast, err := s.QueueID(ctx, "last")
	if err != nil || qLast != 50 {
		t.Fatalf("QueueID(last) = %d, %v", qLast, err)
	}
	if _, err := s.QueueID(ctx, "overflow"); !errors.Is(err, spi.ErrStore) {
		t.Fatalf("QueueID(overflow) = %v, want ErrStore", err)
	}
	if existing, err := s.QueueID(ctx, "first"); err != nil || existing != 1 {
		t.Fatalf("existing QueueID after full = %d, %v", existing, err)
	}

	tLast, err := s.TypeID(ctx, "t-last")
	if err != nil || tLast != 50 {
		t.Fatalf("TypeID(t-last) = %d, %v", tLast, err)
	}
	if _, err := s.TypeID(ctx, "t-overflow"); !errors.Is(err, spi.ErrStore) {
		t.Fatalf("TypeID(t-overflow) = %v, want ErrStore", err)
	}

	qNames, err := s.QueueNames(ctx)
	if err != nil || qNames[1] != "first" || qNames[50] != "last" || len(qNames) != 2 {
		t.Fatalf("QueueNames = %v, %v", qNames, err)
	}
	tNames, err := s.TypeNames(ctx)
	if err != nil || tNames[1] != "t-first" || tNames[50] != "t-last" || len(tNames) != 2 {
		t.Fatalf("TypeNames = %v, %v", tNames, err)
	}
}

func TestEnqueueDuplicatesAndKeyWindows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	clk := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 0, 789_000, time.UTC))
	s := bthtest.NewInMemoryStore(bthtest.WithClock(clk))
	q, _ := s.QueueID(ctx, "main")
	tp, _ := s.TypeID(ctx, "job")
	runner, _ := s.AllocateRunnerID(ctx, "r1", map[int]struct{}{q: {}}, map[int]struct{}{tp: {}})

	// Empty unique key is refused.
	if _, err := s.Enqueue(ctx, spi.TaskRecord{ID: 1, QueueID: q, TypeID: tp, UniqueKey: new("")}); !errors.Is(err, spi.ErrValidation) {
		t.Fatalf("empty key err = %v, want ErrValidation", err)
	}

	// Enqueue strips run-only fields, drops KeyKeep without UniqueKey, and truncates to millis.
	id1, _ := s.AllocateIDs(ctx, 1)
	raw := spi.TaskRecord{
		ID:          id1,
		QueueID:     q,
		TypeID:      tp,
		MaxAttempts: 3,
		Attempts:    5,
		KeyKeep:     new(10 * time.Second),
		Progress:    new("stale"),
		DueAt:       new(clk.Now().Add(500*time.Millisecond + 999*time.Microsecond)),
	}
	out, err := s.Enqueue(ctx, raw)
	if err != nil || out.Kind != spi.EnqueueStored {
		t.Fatalf("Enqueue raw = %+v, %v", out, err)
	}
	got1, err := s.Task(ctx, id1)
	if err != nil || got1 == nil {
		t.Fatalf("Task(%d) = %v, %v", id1, got1, err)
	}
	if got1.State != spi.StateScheduled || got1.Attempts != 0 || got1.KeyKeep != nil || got1.Progress != nil {
		t.Fatalf("stored task not cleaned: %+v", got1)
	}
	if got1.DueAt.Nanosecond()%1_000_000 != 0 || got1.CreatedAt.Nanosecond()%1_000_000 != 0 {
		t.Fatalf("timestamps not truncated to millis: due=%v created=%v", got1.DueAt, got1.CreatedAt)
	}

	// Duplicate ID returns EXISTS.
	if dup, err := s.Enqueue(ctx, raw); err != nil || dup.Kind != spi.EnqueueExists {
		t.Fatalf("duplicate ID = %+v, %v", dup, err)
	}

	// Key-only window after Ack(keep=false) keeps key taken until window expires.
	id2, _ := s.AllocateIDs(ctx, 1)
	id3, _ := s.AllocateIDs(ctx, 1)
	keyed := spi.TaskRecord{
		ID:          id2,
		QueueID:     q,
		TypeID:      tp,
		MaxAttempts: 3,
		UniqueKey:   new("order-42"),
		KeyKeep:     new(5 * time.Second),
	}
	if o, err := s.Enqueue(ctx, keyed); err != nil || o.Kind != spi.EnqueueStored {
		t.Fatalf("Enqueue keyed = %+v, %v", o, err)
	}
	claimed, err := s.Claim(ctx, spi.ClaimRequest{
		Grants:   []spi.QueueGrant{{QueueID: q, Share: 1, Cap: 1}},
		Count:    1,
		Lease:    30 * time.Second,
		RunnerID: runner,
	})
	if err != nil || len(claimed) != 1 || claimed[0].ID != id2 {
		t.Fatalf("Claim = %+v, %v", claimed, err)
	}
	if ok, err := s.Ack(ctx, id2, claimed[0].Revision, false, false, nil); err != nil || !ok {
		t.Fatalf("Ack(keep=false) = %v, %v", ok, err)
	}

	if byKey, err := s.TaskByKey(ctx, "order-42"); err != nil || byKey != nil {
		t.Fatalf("TaskByKey after removal = %v, %v; want nil", byKey, err)
	}
	if held, err := s.HoldsKey(ctx, id2, "order-42"); err != nil || !held {
		t.Fatalf("HoldsKey(%d) = %v, %v; want true", id2, held, err)
	}
	// Resend of removed task itself reports EXISTS.
	if o, err := s.Enqueue(ctx, keyed); err != nil || o.Kind != spi.EnqueueExists {
		t.Fatalf("resend removed task = %+v, %v; want EXISTS", o, err)
	}
	// Different task with same key reports DuplicateKey(id2).
	other := spi.TaskRecord{ID: id3, QueueID: q, TypeID: tp, MaxAttempts: 3, UniqueKey: new("order-42")}
	if o, err := s.Enqueue(ctx, other); err != nil || o.Kind != spi.EnqueueDuplicateKey || o.ExistingID != id2 {
		t.Fatalf("Enqueue duplicate key = %+v, %v; want DuplicateKey(%d)", o, err, id2)
	}

	// After window ends, ReleaseKeys frees it and new task is stored.
	clk.Advance(6 * time.Second)
	if released, err := s.ReleaseKeys(ctx, 10); err != nil || released != 1 {
		t.Fatalf("ReleaseKeys = %d, %v; want 1", released, err)
	}
	if o, err := s.Enqueue(ctx, other); err != nil || o.Kind != spi.EnqueueStored {
		t.Fatalf("Enqueue after key expiry = %+v, %v; want STORED", o, err)
	}
}

func TestTwoPassClaimAndFilters(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	clk := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	s := bthtest.NewInMemoryStore(bthtest.WithClock(clk))
	qA, _ := s.QueueID(ctx, "a")
	qB, _ := s.QueueID(ctx, "b")
	qPaused, _ := s.QueueID(ctx, "paused")
	tKnown, _ := s.TypeID(ctx, "known")
	tUnknown, _ := s.TypeID(ctx, "unknown")
	runner, _ := s.AllocateRunnerID(ctx, "r1", map[int]struct{}{qA: {}, qB: {}}, map[int]struct{}{tKnown: {}})

	if err := s.PauseQueue(ctx, qPaused, true); err != nil {
		t.Fatalf("PauseQueue: %v", err)
	}

	// Queue A has 4 known tasks; Queue B has 1 known + 1 unknown + 1 expired startBy; Paused has 2.
	firstID, _ := s.AllocateIDs(ctx, 9)
	batch := []spi.TaskRecord{
		{ID: firstID + 0, QueueID: qA, TypeID: tKnown, MaxAttempts: 3, DueAt: new(clk.Now().Add(-4 * time.Second))},
		{ID: firstID + 1, QueueID: qA, TypeID: tKnown, MaxAttempts: 3, DueAt: new(clk.Now().Add(-3 * time.Second))},
		{ID: firstID + 2, QueueID: qA, TypeID: tKnown, MaxAttempts: 3, DueAt: new(clk.Now().Add(-2 * time.Second))},
		{ID: firstID + 3, QueueID: qA, TypeID: tKnown, MaxAttempts: 3, DueAt: new(clk.Now().Add(-1 * time.Second))},
		{ID: firstID + 4, QueueID: qB, TypeID: tKnown, MaxAttempts: 3, DueAt: new(clk.Now().Add(-2 * time.Second))},
		{ID: firstID + 5, QueueID: qB, TypeID: tUnknown, MaxAttempts: 3, DueAt: new(clk.Now().Add(-5 * time.Second))},
		{ID: firstID + 6, QueueID: qB, TypeID: tKnown, MaxAttempts: 3, StartBy: new(clk.Now())},
		{ID: firstID + 7, QueueID: qPaused, TypeID: tKnown, MaxAttempts: 3},
		{ID: firstID + 8, QueueID: qPaused, TypeID: tKnown, MaxAttempts: 3},
	}
	if _, err := s.EnqueueAll(ctx, batch); err != nil {
		t.Fatalf("EnqueueAll: %v", err)
	}

	// Pass 1: qPaused skipped; qA takes share=2 (filled); qB takes 1 of share=2 (not filled).
	// Pass 2: qA is filled, takes 1 more up to cap=3 (total 4 <= count=5).
	claimed, err := s.Claim(ctx, spi.ClaimRequest{
		Grants: []spi.QueueGrant{
			{QueueID: qPaused, Share: 2, Cap: 2},
			{QueueID: qA, Share: 2, Cap: 3},
			{QueueID: qB, Share: 2, Cap: 4},
		},
		Count:        5,
		Lease:        10 * time.Second,
		RunnerID:     runner,
		KnownTypeIDs: map[int]struct{}{tKnown: {}},
	})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	wantIDs := []int64{firstID + 0, firstID + 1, firstID + 4, firstID + 2}
	if len(claimed) != len(wantIDs) {
		t.Fatalf("claimed %d tasks, want %d", len(claimed), len(wantIDs))
	}
	for i, want := range wantIDs {
		if claimed[i].ID != want {
			t.Fatalf("claimed[%d].ID = %d, want %d", i, claimed[i].ID, want)
		}
	}
}

func TestFencingRenewFailCapAndAdminOps(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	clk := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	s := bthtest.NewInMemoryStore(bthtest.WithClock(clk))
	q, _ := s.QueueID(ctx, "main")
	tp, _ := s.TypeID(ctx, "job")
	runner, _ := s.AllocateRunnerID(ctx, "r1", map[int]struct{}{q: {}}, map[int]struct{}{tp: {}})

	id, _ := s.AllocateIDs(ctx, 1)
	if _, err := s.Enqueue(ctx, spi.TaskRecord{
		ID:          id,
		QueueID:     q,
		TypeID:      tp,
		MaxAttempts: 25,
		UniqueKey:   new("u1"),
		KeyKeep:     new(time.Minute),
	}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	// Fail 22 times and confirm failures list is capped at last 20.
	for attempt := 1; attempt <= 22; attempt++ {
		claimed, err := s.Claim(ctx, spi.ClaimRequest{
			Grants:   []spi.QueueGrant{{QueueID: q, Share: 1, Cap: 1}},
			Count:    1,
			Lease:    5 * time.Second,
			RunnerID: runner,
		})
		if err != nil || len(claimed) != 1 {
			t.Fatalf("attempt %d claim: %v, %v", attempt, claimed, err)
		}
		retryAt := clk.Now()
		fo, err := s.Fail(ctx, id, claimed[0].Revision, spi.FailureInfo{Attempt: attempt}, &retryAt, true, nil)
		if err != nil || fo != spi.FailRetried {
			t.Fatalf("attempt %d fail = %v, %v", attempt, fo, err)
		}
		if _, err := s.Promote(ctx, 10); err != nil {
			t.Fatalf("Promote: %v", err)
		}
	}
	rec, err := s.Task(ctx, id)
	if err != nil || len(rec.Failures) != 20 || rec.Failures[0].Attempt != 3 || rec.Failures[19].Attempt != 22 {
		t.Fatalf("failures = %+v, %v; want attempts 3..22", rec.Failures, err)
	}

	// Claim, request cancel, verify Renew reports CancelRequested, then expire lease and verify Renew fails.
	claimed, _ := s.Claim(ctx, spi.ClaimRequest{
		Grants:   []spi.QueueGrant{{QueueID: q, Share: 1, Cap: 1}},
		Count:    1,
		Lease:    5 * time.Second,
		RunnerID: runner,
	})
	rev := claimed[0].Revision
	if co, err := s.Cancel(ctx, id, rev, new("operator"), nil); err != nil || co != spi.CancelRequested {
		t.Fatalf("Cancel leased = %v, %v", co, err)
	}
	statuses, err := s.Renew(ctx, []spi.LeaseRef{{ID: id, Revision: rev}}, 5*time.Second)
	if err != nil || len(statuses) != 1 || !statuses[0].Owned || !statuses[0].CancelRequested {
		t.Fatalf("Renew active = %+v, %v", statuses, err)
	}

	clk.Advance(6 * time.Second)
	statuses, err = s.Renew(ctx, []spi.LeaseRef{{ID: id, Revision: rev}}, 5*time.Second)
	if err != nil || statuses[0].Owned {
		t.Fatalf("Renew expired = %+v, %v; must not revive", statuses, err)
	}
	if ok, err := s.FinishCancelledExpired(ctx, id, rev, new("expired-cancel"), false, nil); err != nil || !ok {
		t.Fatalf("FinishCancelledExpired = %v, %v", ok, err)
	}

	// Retry inside keep window preserves unique key and clears cancel fields.
	cancelled, _ := s.Task(ctx, id)
	if ro, err := s.Retry(ctx, id, cancelled.Revision); err != nil || ro != spi.RetryRetried {
		t.Fatalf("Retry = %v, %v", ro, err)
	}
	retried, _ := s.Task(ctx, id)
	if retried.State != spi.StateQueued || retried.Attempts != 0 || retried.UniqueKey == nil || *retried.UniqueKey != "u1" || retried.CancelRequestedAt != nil {
		t.Fatalf("retried task = %+v", retried)
	}
}

func TestSchedulesFixedDelayAndEffects(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	clk := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	s := bthtest.NewInMemoryStore(bthtest.WithClock(clk))
	q, _ := s.QueueID(ctx, "main")
	tp, _ := s.TypeID(ctx, "job")
	runner, _ := s.AllocateRunnerID(ctx, "r1", map[int]struct{}{q: {}}, map[int]struct{}{tp: {}})

	def := spi.StoredSchedule{
		ScheduleID:  "fixed-a",
		TypeID:      tp,
		QueueID:     q,
		FixedDelay:  new(30 * time.Second),
		OverlapSkip: true,
		MaxAttempts: 3,
	}
	fire1 := clk.Now().Add(time.Second)
	res, err := s.PutSchedule(ctx, def, fire1, fire1)
	if err != nil || res.Outcome != spi.PutScheduleCreated {
		t.Fatalf("PutSchedule = %+v, %v", res, err)
	}
	// Repeating identical put is UNCHANGED.
	res2, err := s.PutSchedule(ctx, def, fire1.Add(time.Minute), fire1.Add(time.Minute))
	if err != nil || res2.Outcome != spi.PutScheduleUnchanged || !res2.NextFireAt.Equal(fire1) {
		t.Fatalf("second PutSchedule = %+v, %v", res2, err)
	}

	due, err := s.DueSchedules(ctx, fire1, 10)
	if err != nil || len(due) != 1 || due[0].ScheduleID != "fixed-a" {
		t.Fatalf("DueSchedules = %+v, %v", due, err)
	}

	occID, _ := s.AllocateIDs(ctx, 1)
	parked := clk.Now().Add(365 * 24 * time.Hour)
	occ := spi.TaskRecord{
		ID:          occID,
		QueueID:     q,
		TypeID:      tp,
		MaxAttempts: 3,
		UniqueKey:   new("sched:fixed-a"),
	}
	co, err := s.CommitSchedule(ctx, due[0], parked, occ)
	if err != nil || co != spi.CommitStored {
		t.Fatalf("CommitSchedule = %v, %v", co, err)
	}

	// Triggering while occurrence holds key leads to CommitSkipped and re-records the running occurrence.
	fire2 := clk.Now().Add(2 * time.Second)
	if so, err := s.TriggerSchedule(ctx, "fixed-a", nil, fire2); err != nil || so != spi.ScheduleApplied {
		t.Fatalf("TriggerSchedule = %v, %v", so, err)
	}
	due2, _ := s.DueSchedules(ctx, fire2, 10)
	if len(due2) != 1 || !due2[0].Triggered {
		t.Fatalf("due2 = %+v, want triggered", due2)
	}
	occID2, _ := s.AllocateIDs(ctx, 1)
	co2, err := s.CommitSchedule(ctx, due2[0], parked, spi.TaskRecord{
		ID:          occID2,
		QueueID:     q,
		TypeID:      tp,
		MaxAttempts: 3,
		UniqueKey:   new("sched:fixed-a"),
	})
	if err != nil || co2 != spi.CommitSkipped {
		t.Fatalf("overlapping CommitSchedule = %v, %v; want SKIPPED", co2, err)
	}

	// Promote, claim, and Ack with RearmEffect re-arms the schedule atomically.
	clk.Advance(5 * time.Second)
	_, _ = s.Promote(ctx, 10)
	claimed, _ := s.Claim(ctx, spi.ClaimRequest{
		Grants:   []spi.QueueGrant{{QueueID: q, Share: 1, Cap: 1}},
		Count:    1,
		Lease:    10 * time.Second,
		RunnerID: runner,
	})
	rearmAt := clk.Now().Add(30 * time.Second)
	effect := spi.RearmEffect("fixed-a", occID, rearmAt)
	if ok, err := s.Ack(ctx, occID, claimed[0].Revision, true, true, effect); err != nil || !ok {
		t.Fatalf("Ack with effect = %v, %v", ok, err)
	}
	if !effect.IsApplied() {
		t.Fatalf("expected RearmEffect to be applied")
	}
	entry, err := s.Schedule(ctx, "fixed-a")
	if err != nil || entry == nil || !entry.NextFireAt.Equal(rearmAt) {
		t.Fatalf("Schedule after rearm = %+v, %v", entry, err)
	}
}

func TestCursorPagingAndCorruptionHook(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	clk := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	s := bthtest.NewInMemoryStore(bthtest.WithClock(clk))
	q, _ := s.QueueID(ctx, "main")
	tp, _ := s.TypeID(ctx, "job")
	runner, _ := s.AllocateRunnerID(ctx, "r1", map[int]struct{}{q: {}}, map[int]struct{}{tp: {}})

	ids, _ := s.AllocateIDs(ctx, 3)
	for i := range int64(3) {
		if _, err := s.Enqueue(ctx, spi.TaskRecord{
			ID:          ids + i,
			QueueID:     q,
			TypeID:      tp,
			MaxAttempts: 3,
			DueAt:       new(clk.Now().Add(time.Duration(i-10) * time.Second)),
		}); err != nil {
			t.Fatalf("Enqueue %d: %v", i, err)
		}
	}

	// Malformed cursors fail with ErrValidation.
	for _, bad := range []string{"", "garbage", "1:2", "1.2:3:4", "999999999999999999.0:1"} {
		b := bad
		if _, err := s.Tasks(ctx, spi.StateQueued, &q, &b, 10); !errors.Is(err, spi.ErrValidation) {
			t.Fatalf("Tasks(cursor=%q) = %v, want ErrValidation", bad, err)
		}
	}

	// Corrupt the first task.
	if !s.CorruptTask(ids) {
		t.Fatalf("CorruptTask(%d) returned false", ids)
	}
	if s.CorruptTask(999999) {
		t.Fatalf("CorruptTask(missing) returned true")
	}

	// Task() returns UnreadableTaskError with TaskID.
	_, err := s.Task(ctx, ids)
	unreadable, ok := errors.AsType[*spi.UnreadableTaskError](err)
	if !ok || unreadable.TaskID != ids {
		t.Fatalf("Task(corrupted) err = %v, want UnreadableTaskError(%d)", err, ids)
	}

	// Counts still includes corrupted task.
	counts, _ := s.Counts(ctx)
	if counts[q].Queued != 3 {
		t.Fatalf("Counts queued = %d, want 3", counts[q].Queued)
	}

	// Tasks(limit=1) omits corrupted task on page 1 but still returns Next cursor to walk past it.
	p1, err := s.Tasks(ctx, spi.StateQueued, &q, nil, 1)
	if err != nil || len(p1.Items) != 0 || p1.Next == nil {
		t.Fatalf("page 1 = %+v, %v; want empty items with non-nil Next", p1, err)
	}
	p2, err := s.Tasks(ctx, spi.StateQueued, &q, p1.Next, 2)
	if err != nil || len(p2.Items) != 2 || p2.Next != nil || p2.Items[0].ID != ids+1 || p2.Items[1].ID != ids+2 {
		t.Fatalf("page 2 = %+v, %v; want [%d, %d] with nil Next", p2, err, ids+1, ids+2)
	}

	// Claim skips returning corrupted task and immediately expires its lease so Reclaim finds it.
	claimed, err := s.Claim(ctx, spi.ClaimRequest{
		Grants:   []spi.QueueGrant{{QueueID: q, Share: 10, Cap: 10}},
		Count:    10,
		Lease:    30 * time.Second,
		RunnerID: runner,
	})
	if err != nil || len(claimed) != 2 || claimed[0].ID != ids+1 || claimed[1].ID != ids+2 {
		t.Fatalf("Claim with corrupted = %+v, %v", claimed, err)
	}
	expired, err := s.Reclaim(ctx, 10)
	if err != nil || len(expired) != 1 || expired[0].ID != ids {
		t.Fatalf("Reclaim = %+v, %v; want [%d]", expired, err, ids)
	}
	fo, err := s.FailExpired(ctx, ids, expired[0].Revision, spi.FailureInfo{Attempt: 1}, nil, true, nil)
	if err != nil || fo != spi.FailDead {
		t.Fatalf("FailExpired corrupted = %v, %v; want DEAD", fo, err)
	}
	if do, err := s.Delete(ctx, ids, expired[0].Revision+1, nil); err != nil || do != spi.DeleteDeleted {
		t.Fatalf("Delete corrupted = %v, %v; want DELETED", do, err)
	}
}

func TestLeaseTransitionsMaintenanceAndRunners(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	clk := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	s := bthtest.NewInMemoryStore(bthtest.WithClock(clk))
	q, _ := s.QueueID(ctx, "main")
	tp, _ := s.TypeID(ctx, "job")
	runner, _ := s.AllocateRunnerID(ctx, "runner-1", map[int]struct{}{q: {}}, map[int]struct{}{tp: {}})

	if hwm, err := s.IDHighWaterMark(ctx); err != nil || hwm != 1 {
		t.Fatalf("initial IDHighWaterMark = %d, %v", hwm, err)
	}
	first, _ := s.AllocateIDs(ctx, 5)
	if hwm, err := s.IDHighWaterMark(ctx); err != nil || hwm != 6 {
		t.Fatalf("IDHighWaterMark after AllocateIDs(5) = %d, %v", hwm, err)
	}

	// Pausing an unregistered queue ID has no effect.
	if err := s.PauseQueue(ctx, 99, true); err != nil {
		t.Fatalf("PauseQueue(unknown): %v", err)
	}
	queues, _ := s.Queues(ctx)
	if len(queues) != 1 || queues[0].ID != q || queues[0].Paused {
		t.Fatalf("Queues = %+v", queues)
	}

	if _, err := s.EnqueueAll(ctx, []spi.TaskRecord{
		{ID: first + 0, QueueID: q, TypeID: tp, MaxAttempts: 3, UniqueKey: new("purged-key"), KeyKeep: new(time.Hour)},
		{ID: first + 1, QueueID: q, TypeID: tp, MaxAttempts: 3},
		{ID: first + 2, QueueID: q, TypeID: tp, MaxAttempts: 3},
		{ID: first + 3, QueueID: q, TypeID: tp, MaxAttempts: 3},
		{ID: first + 4, QueueID: q, TypeID: tp, MaxAttempts: 3, StartBy: new(clk.Now().Add(time.Second))},
	}); err != nil {
		t.Fatalf("EnqueueAll: %v", err)
	}

	byType, _ := s.QueuedByType(ctx)
	if byType[q][tp] != 5 {
		t.Fatalf("QueuedByType = %v, want 5", byType)
	}

	claimed, _ := s.Claim(ctx, spi.ClaimRequest{
		Grants:   []spi.QueueGrant{{QueueID: q, Share: 4, Cap: 4}},
		Count:    4,
		Lease:    10 * time.Second,
		RunnerID: runner,
	})
	if len(claimed) != 4 {
		t.Fatalf("claimed len = %d, want 4", len(claimed))
	}

	// SaveSteps and Progress keep revision unchanged.
	steps := map[string]spi.StepResult{"s1": {At: clk.Now(), Result: new(`"ok"`)}}
	if ok, err := s.SaveSteps(ctx, claimed[0].ID, claimed[0].Revision, steps); err != nil || !ok {
		t.Fatalf("SaveSteps = %v, %v", ok, err)
	}
	if ok, err := s.Progress(ctx, claimed[0].ID, claimed[0].Revision, new("50%")); err != nil || !ok {
		t.Fatalf("Progress = %v, %v", ok, err)
	}
	got0, _ := s.Task(ctx, claimed[0].ID)
	if got0.Revision != claimed[0].Revision || got0.Progress == nil || *got0.Progress != "50%" || len(got0.Steps) != 1 {
		t.Fatalf("after SaveSteps/Progress: %+v", got0)
	}

	// AckAll completes claimed[0] and claimed[1].
	acked, err := s.AckAll(ctx, []spi.LeaseRef{
		{ID: claimed[0].ID, Revision: claimed[0].Revision},
		{ID: claimed[1].ID, Revision: claimed[1].Revision},
		{ID: claimed[1].ID, Revision: claimed[1].Revision + 99},
	}, true, false)
	if err != nil || len(acked) != 3 || !acked[0] || !acked[1] || acked[2] {
		t.Fatalf("AckAll = %v, %v", acked, err)
	}

	// Reschedule refunds attempt and validates non-zero dueAt.
	if _, err := s.Reschedule(ctx, claimed[2].ID, claimed[2].Revision, time.Time{}); !errors.Is(err, spi.ErrValidation) {
		t.Fatalf("Reschedule(zero) = %v, want ErrValidation", err)
	}
	if ok, err := s.Reschedule(ctx, claimed[2].ID, claimed[2].Revision, clk.Now().Add(time.Minute)); err != nil || !ok {
		t.Fatalf("Reschedule = %v, %v", ok, err)
	}
	got2, _ := s.Task(ctx, claimed[2].ID)
	if got2.State != spi.StateScheduled || got2.Attempts != 0 {
		t.Fatalf("rescheduled task = %+v", got2)
	}

	// Unclaim refunds attempt and returns to QUEUED; then claim and FinishCancelled.
	if ok, err := s.Unclaim(ctx, claimed[3].ID, claimed[3].Revision); err != nil || !ok {
		t.Fatalf("Unclaim = %v, %v", ok, err)
	}
	reclaimed, _ := s.Claim(ctx, spi.ClaimRequest{
		Grants:   []spi.QueueGrant{{QueueID: q, Share: 1, Cap: 1}},
		Count:    1,
		Lease:    10 * time.Second,
		RunnerID: runner,
	})
	if len(reclaimed) != 1 || reclaimed[0].ID != claimed[3].ID {
		t.Fatalf("reclaim unclaimed = %+v", reclaimed)
	}
	if ok, err := s.FinishCancelled(ctx, reclaimed[0].ID, reclaimed[0].Revision, new("done"), false, nil); err != nil || !ok {
		t.Fatalf("FinishCancelled = %v, %v", ok, err)
	}

	// Advance past startBy and purge retention; Expire moves task 4, Purge removes succeeded tasks while keeping active key window.
	clk.Advance(2 * time.Second)
	expiredTasks, err := s.Expire(ctx, 10)
	if err != nil || len(expiredTasks) != 1 || expiredTasks[0].ID != first+4 {
		t.Fatalf("Expire = %+v, %v", expiredTasks, err)
	}
	if _, err := s.Purge(ctx, spi.StateQueued, time.Second, 10); !errors.Is(err, spi.ErrValidation) {
		t.Fatalf("Purge(QUEUED) = %v, want ErrValidation", err)
	}
	purged, err := s.Purge(ctx, spi.StateSucceeded, time.Second, 10)
	if err != nil || purged != 2 {
		t.Fatalf("Purge(SUCCEEDED) = %d, %v; want 2", purged, err)
	}
	if held, _ := s.HoldsKey(ctx, first+0, "purged-key"); !held {
		t.Fatalf("expected purged task's active key window to remain held")
	}

	// Runner purge and Heartbeat recreation.
	clk.Advance(10 * time.Minute)
	if removed, err := s.PurgeRunners(ctx, time.Minute); err != nil || removed != 1 {
		t.Fatalf("PurgeRunners = %d, %v; want 1", removed, err)
	}
	if err := s.Heartbeat(ctx, runner, "runner-reborn", map[int]struct{}{q: {}}, map[int]struct{}{tp: {}}, 2, false); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	runners, _ := s.Runners(ctx)
	if len(runners) != 1 || runners[0].ID != runner || runners[0].Label != "runner-reborn" || runners[0].Running != 2 || runners[0].Accepting {
		t.Fatalf("Runners after heartbeat = %+v", runners)
	}
}

func TestScheduleListingPauseResumeSetNextFireAndDelete(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	clk := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	s := bthtest.NewInMemoryStore(bthtest.WithClock(clk))
	q, _ := s.QueueID(ctx, "main")
	tp, _ := s.TypeID(ctx, "job")

	base := clk.Now().Add(time.Minute)
	for i, id := range []string{"sched-c", "sched-a", "sched-b"} {
		_, err := s.PutSchedule(ctx, spi.StoredSchedule{
			ScheduleID:  id,
			TypeID:      tp,
			QueueID:     q,
			Cron:        new("* * * * *"),
			MaxAttempts: 3,
		}, base.Add(time.Duration(3-i)*time.Minute), base.Add(10*time.Minute))
		if err != nil {
			t.Fatalf("PutSchedule(%s): %v", id, err)
		}
	}

	// Schedules returns UTF-8 ID order with afterID pagination.
	all, err := s.Schedules(ctx, nil, 2)
	if err != nil || len(all) != 2 || all[0].Definition.ScheduleID != "sched-a" || all[1].Definition.ScheduleID != "sched-b" {
		t.Fatalf("Schedules(nil, 2) = %+v, %v", all, err)
	}
	rest, err := s.Schedules(ctx, new("sched-b"), 10)
	if err != nil || len(rest) != 1 || rest[0].Definition.ScheduleID != "sched-c" {
		t.Fatalf("Schedules(sched-b, 10) = %+v, %v", rest, err)
	}

	// Pause sched-b (soonest fire time) and verify UpcomingSchedules excludes it.
	entryB, _ := s.Schedule(ctx, "sched-b")
	wrongRev := entryB.Definition.Revision + 1
	if so, err := s.PauseSchedule(ctx, "sched-b", &wrongRev); err != nil || so != spi.ScheduleStale {
		t.Fatalf("PauseSchedule stale = %v, %v", so, err)
	}
	if so, err := s.PauseSchedule(ctx, "sched-b", &entryB.Definition.Revision); err != nil || so != spi.ScheduleApplied {
		t.Fatalf("PauseSchedule = %v, %v", so, err)
	}
	upcoming, err := s.UpcomingSchedules(ctx, 10)
	if err != nil || len(upcoming) != 2 || upcoming[0].Definition.ScheduleID != "sched-a" || upcoming[1].Definition.ScheduleID != "sched-c" {
		t.Fatalf("UpcomingSchedules = %+v, %v", upcoming, err)
	}

	// Resume with new nextFireAt bumps revision; SetNextFire updates unpaused schedule.
	newFire := base.Add(30 * time.Second)
	if so, err := s.ResumeSchedule(ctx, "sched-b", nil, &newFire); err != nil || so != spi.ScheduleApplied {
		t.Fatalf("ResumeSchedule = %v, %v", so, err)
	}
	resumedB, _ := s.Schedule(ctx, "sched-b")
	if resumedB.Definition.Paused || !resumedB.NextFireAt.Equal(newFire) || resumedB.Definition.Revision == entryB.Definition.Revision {
		t.Fatalf("resumedB = %+v", resumedB)
	}
	laterFire := base.Add(20 * time.Minute)
	if ok, err := s.SetNextFire(ctx, "sched-b", resumedB.Definition.Revision, newFire, laterFire); err != nil || !ok {
		t.Fatalf("SetNextFire = %v, %v", ok, err)
	}
	fireTimes, _ := s.NextFireTimes(ctx)
	if !fireTimes["sched-b"].Equal(laterFire) {
		t.Fatalf("NextFireTimes[sched-b] = %v, want %v", fireTimes["sched-b"], laterFire)
	}

	// DeleteSchedule removes it and reports NOT_FOUND afterward.
	if so, err := s.DeleteSchedule(ctx, "sched-b", &resumedB.Definition.Revision); err != nil || so != spi.ScheduleApplied {
		t.Fatalf("DeleteSchedule = %v, %v", so, err)
	}
	if so, err := s.DeleteSchedule(ctx, "sched-b", nil); err != nil || so != spi.ScheduleNotFound {
		t.Fatalf("DeleteSchedule missing = %v, %v", so, err)
	}
}
