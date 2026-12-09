package storetest

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

func registerStoreMaintenanceAndAdminTests(run func(name string, fn func(t *testing.T, e *storeEnv)), cfg StoreContractConfig) {
	run("PromoteReclaimAndExpire", func(t *testing.T, e *storeEnv) {
		// Promote moves due tasks, keeps dueAt, reports nextDue, honors limit.
		dueAt := e.now().Add(contractShort)
		laterDue := spi.TruncateMillis(e.now().Add(time.Hour))
		r1 := e.newTask()
		r1.DueAt = &dueAt
		id1 := e.put(r1)
		r2 := e.newTask()
		r2.DueAt = &dueAt
		id2 := e.put(r2)
		rLater := e.newTask()
		rLater.DueAt = &laterDue
		laterID := e.put(rLater)
		origDue := *e.get(id1).DueAt

		early, err := e.store.Promote(e.ctx, 10)
		if err != nil {
			t.Fatalf("Promote early: %v", err)
		}
		e.assumeBefore(dueAt)
		if early.Moved != 0 {
			t.Fatalf("early Promote moved %d, want 0", early.Moved)
		}
		e.advance(contractPastShort)
		p1, err := e.store.Promote(e.ctx, 1)
		if err != nil || p1.Moved != 1 || p1.NextDue == nil {
			t.Fatalf("Promote(1) = (%+v, %v)", p1, err)
		}
		p2, err := e.store.Promote(e.ctx, 10)
		if err != nil || p2.Moved != 1 || !equalTimePtr(p2.NextDue, &laterDue) {
			t.Fatalf("Promote(10) = (%+v, %v), want moved=1 nextDue=%v", p2, err, laterDue)
		}
		if e.get(id1).State != spi.StateQueued || !e.get(id1).DueAt.Equal(origDue) || e.get(id2).State != spi.StateQueued {
			t.Fatalf("promoted tasks mismatch")
		}
		if e.get(laterID).State != spi.StateScheduled {
			t.Fatalf("later task promoted early")
		}

		// Reclaim oldest-first with queue/type/attempts/maxAttempts/cancelRequested.
		otherQ, _ := e.store.QueueID(e.ctx, "lease-q")
		otherT, _ := e.store.TypeID(e.ctx, "lease-t")
		c1 := e.claimFull(1, contractShort, nil)[0]
		e.advance(40 * time.Millisecond)
		e.put(e.newTaskFor(otherQ, otherT))
		c2 := e.claimFull(1, contractShort, nil, otherQ)[0]
		if out, err := e.store.Cancel(e.ctx, c2.ID, c2.Revision, new("stop"), nil); err != nil || out != spi.CancelRequested {
			t.Fatalf("Cancel c2: (%v, %v)", out, err)
		}
		live := e.leased(e.newTask())
		e.advance(contractPastShort)

		exp1, err := e.store.Reclaim(e.ctx, 1)
		if err != nil || len(exp1) != 1 || exp1[0].ID != c1.ID {
			t.Fatalf("Reclaim(1) = (%+v, %v), want [%d]", exp1, err, c1.ID)
		}
		expAll, err := e.store.Reclaim(e.ctx, 10)
		if err != nil || !slices.Equal(expiredLeaseIDs(expAll), []int64{c1.ID, c2.ID}) {
			t.Fatalf("Reclaim(10) = (%+v, %v), want [%d %d]", expAll, err, c1.ID, c2.ID)
		}
		if expAll[0].QueueID != e.queue || expAll[0].TypeID != e.typeID || expAll[0].CancelRequested {
			t.Fatalf("expAll[0] = %+v", expAll[0])
		}
		if expAll[1].QueueID != otherQ || expAll[1].TypeID != otherT || !expAll[1].CancelRequested {
			t.Fatalf("expAll[1] = %+v", expAll[1])
		}
		if e.get(live.ID).State != spi.StateLeased {
			t.Fatalf("live task disturbed")
		}

		// Expire: overdue queued & scheduled tasks, reports queue & type, never touches leased, claim skips past startBy.
		sb := e.now().Add(contractShort)
		eQueued := withKey(e.newTask(), "exp-q", nil)
		eQueued.StartBy = &sb
		eqID := e.put(eQueued)
		eSched := withKey(e.newTaskFor(otherQ, otherT), "exp-s", new(time.Hour))
		eSched.DueAt = new(e.now().Add(time.Hour))
		eSched.StartBy = &sb
		esID := e.put(eSched)
		eLeasedRec := e.newTask()
		eLeasedRec.StartBy = &sb
		eLeasedID := e.put(eLeasedRec)
		// Drain remaining queued task if any before claiming eLeasedID.
		var eLeased spi.TaskRecord
		for _, c := range e.claim(10) {
			if c.ID == eLeasedID {
				eLeased = c
			} else if c.ID == eqID {
				_, _ = e.store.Unclaim(e.ctx, c.ID, c.Revision)
			}
		}
		e.assumeBefore(sb)
		if eLeased.ID != eLeasedID {
			t.Fatalf("did not lease eLeasedID")
		}
		e.advance(contractPastShort)

		// Claim must skip eqID whose startBy passed.
		if got := e.claim(10); len(got) != 0 {
			t.Fatalf("claim returned expired-startBy task: %+v", taskIDs(got))
		}
		expired, err := e.store.Expire(e.ctx, 10)
		if err != nil || len(expired) != 2 {
			t.Fatalf("Expire = (%+v, %v), want 2", expired, err)
		}
		byID := map[int64]spi.ExpiredTask{}
		for _, x := range expired {
			byID[x.ID] = x
		}
		if byID[eqID] != (spi.ExpiredTask{ID: eqID, QueueID: e.queue, TypeID: e.typeID}) ||
			byID[esID] != (spi.ExpiredTask{ID: esID, QueueID: otherQ, TypeID: otherT}) {
			t.Fatalf("expired metadata mismatch: %+v", expired)
		}
		if e.get(eLeasedID).State != spi.StateLeased {
			t.Fatalf("leased task was expired")
		}
		// eqID key was released (no keyKeep); esID key is kept (1h keyKeep).
		e.put(withKey(e.newTask(), "exp-q", nil))
		if out, err := e.store.Enqueue(e.ctx, withKey(e.newTask(), "exp-s", nil)); err != nil || out != spi.OutcomeDuplicateKey(esID) {
			t.Fatalf("exp-s key should still be held: (%+v, %v)", out, err)
		}
	})

	run("PurgeAndReleaseKeysAllTerminalStates", func(t *testing.T, e *storeEnv) {
		// Non-terminal states refused by Purge.
		for _, state := range []spi.TaskState{spi.StateLeased, spi.StateScheduled, spi.StateQueued} {
			id := e.inState(state, e.newTask())
			if _, err := e.store.Purge(e.ctx, state, 0, 10); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("Purge(%s) = %v, want ErrValidation", state, err)
			}
			if got, err := e.store.Task(e.ctx, id); err != nil || got == nil {
				t.Fatalf("non-terminal %s task removed", state)
			}
		}

		// Clean namespace for terminal purge ordering & retention.
		ns2 := nextNamespace("prg")
		st2 := cfg.NewStore(t, ns2)
		if err := st2.Init(e.ctx); err != nil {
			t.Fatalf("Init: %v", err)
		}
		q2, _ := st2.QueueID(e.ctx, "main")
		t2, _ := st2.TypeID(e.ctx, "work")
		r2, _ := st2.AllocateRunnerID(e.ctx, "r", intSet(q2), intSet(t2))
		e2 := &storeEnv{t: t, ctx: e.ctx, cfg: cfg, store: st2, namespace: ns2, queue: q2, typeID: t2, runner: r2}

		terminals := []spi.TaskState{spi.StateSucceeded, spi.StateDead, spi.StateCancelled, spi.StateExpired}
		oldIDs := map[spi.TaskState][]int64{}
		for _, st := range terminals {
			for range 3 {
				oldIDs[st] = append(oldIDs[st], e2.inState(st, e2.newTask()))
				e2.advance(20 * time.Millisecond)
			}
		}
		e2.advance(contractPastMid)
		youngFrom := e2.now()
		youngIDs := map[spi.TaskState]int64{}
		for _, st := range []spi.TaskState{spi.StateExpired, spi.StateSucceeded, spi.StateDead, spi.StateCancelled} {
			youngIDs[st] = e2.inState(st, e2.newTask())
		}

		for _, st := range terminals {
			if n, err := st2.Purge(e.ctx, st, time.Hour, 10); err != nil || n != 0 {
				t.Fatalf("Purge(%s, 1h) = (%d, %v), want 0", st, n, err)
			}
			n1, err := st2.Purge(e.ctx, st, contractMid, 2)
			if err != nil || n1 != 2 {
				t.Fatalf("Purge(%s, mid, 2) = (%d, %v), want 2", st, n1, err)
			}
			if got, _ := st2.Task(e.ctx, oldIDs[st][0]); got != nil {
				t.Fatalf("%s oldest not purged", st)
			}
			if got, _ := st2.Task(e.ctx, oldIDs[st][1]); got != nil {
				t.Fatalf("%s second oldest not purged", st)
			}
			if got, _ := st2.Task(e.ctx, oldIDs[st][2]); got == nil {
				t.Fatalf("%s third should remain due to limit", st)
			}
			n2, err := st2.Purge(e.ctx, st, contractMid, 2)
			if err != nil {
				t.Fatalf("Purge rest: %v", err)
			}
			e2.assumeBefore(youngFrom.Add(contractMid))
			if n2 != 1 {
				t.Fatalf("Purge(%s) rest = %d, want 1", st, n2)
			}
			if got, _ := st2.Task(e.ctx, youngIDs[st]); got == nil {
				t.Fatalf("%s young task purged prematurely", st)
			}
		}

		// Purge of task with held key preserves key window; ReleaseKeys releases expired keys respecting limit.
		kept := e2.leased(withKey(e2.newTask(), "held-purge", new(contractMid)))
		keptFrom := e2.now()
		if ok, err := st2.Ack(e.ctx, kept.ID, kept.Revision, true, true, nil); err != nil || !ok {
			t.Fatalf("Ack: %v %v", ok, err)
		}
		e2.advance(50 * time.Millisecond)
		if n, err := st2.Purge(e.ctx, spi.StateSucceeded, 10*time.Millisecond, 10); err != nil || n < 1 {
			t.Fatalf("Purge held = (%d, %v)", n, err)
		}
		if got, _ := st2.Task(e.ctx, kept.ID); got != nil {
			t.Fatalf("kept task not purged")
		}
		dup, err := st2.Enqueue(e.ctx, withKey(e2.newTask(), "held-purge", nil))
		if err != nil {
			t.Fatalf("Enqueue held-purge: %v", err)
		}
		e2.assumeBefore(keptFrom.Add(contractMid))
		if dup != spi.OutcomeDuplicateKey(kept.ID) {
			t.Fatalf("purged task's held key = %+v, want DuplicateKey(%d)", dup, kept.ID)
		}

		// ReleaseKeys across finished + removed tasks with limit.
		for _, k := range []string{"rk-1", "rk-2"} {
			l := e2.leased(withKey(e2.newTask(), k, new(contractShort)))
			_, _ = st2.Ack(e.ctx, l.ID, l.Revision, true, true, nil)
		}
		for _, k := range []string{"rk-3", "rk-4"} {
			l := e2.leased(withKey(e2.newTask(), k, new(contractShort)))
			_, _ = st2.Ack(e.ctx, l.ID, l.Revision, false, false, nil)
		}
		e2.advance(contractPastMid)
		if cfg.ReleasesKeysOnItsOwn {
			if n, err := st2.ReleaseKeys(e.ctx, 3); err != nil || n != 0 {
				t.Fatalf("ReleaseKeys (auto) = (%d, %v), want 0", n, err)
			}
		} else {
			n1, err := st2.ReleaseKeys(e.ctx, 3)
			if err != nil || n1 != 3 {
				t.Fatalf("ReleaseKeys(3) = (%d, %v), want 3", n1, err)
			}
			n2, err := st2.ReleaseKeys(e.ctx, 10)
			if err != nil || n2 != 2 {
				t.Fatalf("ReleaseKeys rest = (%d, %v), want 2", n2, err)
			}
			if n3, err := st2.ReleaseKeys(e.ctx, 10); err != nil || n3 != 0 {
				t.Fatalf("ReleaseKeys empty = (%d, %v), want 0", n3, err)
			}
		}
		for _, k := range []string{"held-purge", "rk-1", "rk-2", "rk-3", "rk-4"} {
			e2.put(withKey(e2.newTask(), k, nil))
		}
	})

	run("AdminCancelRetryDeletePauseAndRunners", func(t *testing.T, e *storeEnv) {
		// Cancel queued, scheduled, leased, missing, stale, finished.
		qID := e.put(withKey(e.newTask(), "cq", nil))
		qRev := e.get(qID).Revision
		if out, err := e.store.Cancel(e.ctx, qID, qRev+1, new("x"), nil); err != nil || out != spi.CancelStale {
			t.Fatalf("Cancel stale = (%v, %v)", out, err)
		}
		if out, err := e.store.Cancel(e.ctx, qID, qRev, new("why"), nil); err != nil || out != spi.CancelCancelled {
			t.Fatalf("Cancel queued = (%v, %v)", out, err)
		}
		if e.get(qID).State != spi.StateCancelled || *e.get(qID).CancelReason != "why" || e.get(qID).UniqueKey != nil {
			t.Fatalf("after Cancel queued: %+v", e.get(qID))
		}
		if out, err := e.store.Cancel(e.ctx, qID, e.get(qID).Revision, new("x"), nil); err != nil || out != spi.CancelFinished {
			t.Fatalf("Cancel finished = (%v, %v)", out, err)
		}
		if out, err := e.store.Cancel(e.ctx, e.allocID(), 0, new("x"), nil); err != nil || out != spi.CancelNotFound {
			t.Fatalf("Cancel missing = (%v, %v)", out, err)
		}

		// Retry dead/cancelled/expired, keeps live keyKeep window, drops expired keyKeep without clobbering new holder.
		deadKept := e.leased(withKey(e.newTask(), "rk-live", new(time.Hour)))
		_, _ = e.store.Fail(e.ctx, deadKept.ID, deadKept.Revision, e.failure(1), nil, true, nil)
		deadRev := e.get(deadKept.ID).Revision
		if out, err := e.store.Retry(e.ctx, deadKept.ID, deadRev-1); err != nil || out != spi.RetryStale {
			t.Fatalf("Retry stale = (%v, %v)", out, err)
		}
		if out, err := e.store.Retry(e.ctx, deadKept.ID, deadRev); err != nil || out != spi.RetryRetried {
			t.Fatalf("Retry dead = (%v, %v)", out, err)
		}
		retried := e.get(deadKept.ID)
		if retried.State != spi.StateQueued || retried.Attempts != 0 || *retried.UniqueKey != "rk-live" || retried.KeyUntil != nil {
			t.Fatalf("retried task = %+v", retried)
		}
		if out, err := e.store.Retry(e.ctx, deadKept.ID, retried.Revision); err != nil || out != spi.RetryNotRetryable {
			t.Fatalf("Retry queued = (%v, %v)", out, err)
		}
		if out, err := e.store.Retry(e.ctx, e.allocID(), 0); err != nil || out != spi.RetryNotFound {
			t.Fatalf("Retry missing = (%v, %v)", out, err)
		}

		// Retry after key window expired and new holder took the key leaves new holder intact.
		deadExp := e.leased(withKey(e.newTask(), "rk-exp", new(contractShort)))
		_, _ = e.store.Fail(e.ctx, deadExp.ID, deadExp.Revision, e.failure(1), nil, true, nil)
		e.advance(contractPastShort)
		newHolder := e.put(withKey(e.newTask(), "rk-exp", nil))
		if out, err := e.store.Retry(e.ctx, deadExp.ID, e.get(deadExp.ID).Revision); err != nil || out != spi.RetryRetried {
			t.Fatalf("Retry after key expired = (%v, %v)", out, err)
		}
		if e.get(deadExp.ID).UniqueKey != nil {
			t.Fatalf("retried task reclaimed expired key")
		}
		if holder, _ := e.store.TaskByKey(e.ctx, "rk-exp"); holder == nil || holder.ID != newHolder {
			t.Fatalf("new holder clobbered: %v", holder)
		}

		// Retry of expired task clears startBy.
		expID := e.inState(spi.StateExpired, e.newTask())
		if out, err := e.store.Retry(e.ctx, expID, e.get(expID).Revision); err != nil || out != spi.RetryRetried {
			t.Fatalf("Retry expired = (%v, %v)", out, err)
		}
		if e.get(expID).StartBy != nil {
			t.Fatalf("Retry did not clear StartBy")
		}

		// Delete: works on every state except leased; stale/notFound/leased outcomes.
		leased := e.leased(e.newTask())
		if out, err := e.store.Delete(e.ctx, leased.ID, leased.Revision+1, nil); err != nil || out != spi.DeleteStale {
			t.Fatalf("Delete stale = (%v, %v)", out, err)
		}
		if out, err := e.store.Delete(e.ctx, leased.ID, leased.Revision, nil); err != nil || out != spi.DeleteLeased {
			t.Fatalf("Delete leased = (%v, %v)", out, err)
		}
		if out, err := e.store.Delete(e.ctx, e.allocID(), 0, nil); err != nil || out != spi.DeleteNotFound {
			t.Fatalf("Delete missing = (%v, %v)", out, err)
		}
		delID := e.put(withKey(e.newTask(), "del-k", nil))
		if out, err := e.store.Delete(e.ctx, delID, e.get(delID).Revision, nil); err != nil || out != spi.DeleteDeleted {
			t.Fatalf("Delete queued = (%v, %v)", out, err)
		}
		if got, _ := e.store.Task(e.ctx, delID); got != nil {
			t.Fatalf("deleted task still exists")
		}
		e.put(withKey(e.newTask(), "del-k", nil))

		// Heartbeat, Runners, PurgeRunners, and restore on Heartbeat.
		staleRunner, err := e.store.AllocateRunnerID(e.ctx, "stale", intSet(e.queue), intSet(e.typeID))
		if err != nil {
			t.Fatalf("AllocateRunnerID(stale): %v", err)
		}
		e.advance(contractPastShort)
		seenFrom := e.now()
		if err := e.store.Heartbeat(e.ctx, e.runner, "ignored-rename", intSet(), intSet(), 4, false); err != nil {
			t.Fatalf("Heartbeat: %v", err)
		}
		runners, err := e.store.Runners(e.ctx)
		if err != nil {
			t.Fatalf("Runners: %v", err)
		}
		var me *spi.RunnerRecord
		for i := range runners {
			if runners[i].ID == e.runner {
				me = &runners[i]
			}
		}
		if me == nil || me.Running != 4 || me.Accepting || me.Label != "contract-test" {
			t.Fatalf("runner after Heartbeat = %+v", me)
		}
		purgedRunners, err := e.store.PurgeRunners(e.ctx, contractShort)
		if err != nil {
			t.Fatalf("PurgeRunners: %v", err)
		}
		e.assumeBefore(seenFrom.Add(contractShort))
		if purgedRunners != 1 {
			t.Fatalf("PurgeRunners = %d, want 1", purgedRunners)
		}
		// Heartbeat restores purged runner under same ID.
		if err := e.store.Heartbeat(e.ctx, staleRunner, "restored", intSet(e.queue), intSet(e.typeID), 2, true); err != nil {
			t.Fatalf("Heartbeat restore: %v", err)
		}
		runnersAfter, _ := e.store.Runners(e.ctx)
		foundRestored := false
		for _, r := range runnersAfter {
			if r.ID == staleRunner {
				foundRestored = true
				if r.Label != "restored" || r.Running != 2 || !r.Accepting {
					t.Fatalf("restored runner = %+v", r)
				}
			}
		}
		if !foundRestored {
			t.Fatalf("purged runner %d not restored by Heartbeat", staleRunner)
		}
	})

	run("CountsQueuedByTypeAndCursorPagingOrdering", func(t *testing.T, e *storeEnv) {
		second, _ := e.store.QueueID(e.ctx, "second")
		otherType, _ := e.store.TypeID(e.ctx, "other")

		if byType, err := e.store.QueuedByType(e.ctx); err != nil || len(byType) != 0 {
			t.Fatalf("empty QueuedByType = (%v, %v)", byType, err)
		}
		e.put(e.newTask())
		e.put(e.newTask())
		e.put(e.newTaskFor(e.queue, otherType))
		e.put(e.newTaskFor(second, otherType))
		byType, err := e.store.QueuedByType(e.ctx)
		if err != nil {
			t.Fatalf("QueuedByType: %v", err)
		}
		if byType[e.queue][e.typeID] != 2 || byType[e.queue][otherType] != 1 || byType[second][otherType] != 1 {
			t.Fatalf("QueuedByType = %v", byType)
		}
		counts, err := e.store.Counts(e.ctx)
		if err != nil {
			t.Fatalf("Counts: %v", err)
		}
		if counts[e.idle] != (spi.StateCounts{}) || counts[e.queue].Queued != 3 || counts[second].Queued != 1 {
			t.Fatalf("Counts = %v", counts)
		}

		// Malformed cursors refused with ErrValidation.
		for _, bad := range []string{"garbage", "1", ":5", "5:", "a:b", "a.b:c", "1:2:3", ""} {
			if _, err := e.store.Tasks(e.ctx, spi.StateQueued, nil, &bad, 10); !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("cursor %q = %v, want ErrValidation", bad, err)
			}
		}

		// Extreme cursors either succeed or return ErrValidation, never ErrStore.
		for _, far := range []string{
			fmt.Sprintf("%d:1", math.MinInt64),
			"-300000000000000000:1",
			"9223372036854775:1",
			fmt.Sprintf("%d:1", math.MaxInt64),
		} {
			if _, err := e.store.Tasks(e.ctx, spi.StateQueued, nil, &far, 10); err != nil && !errors.Is(err, spi.ErrValidation) {
				t.Fatalf("far cursor %q = %v, want nil or ErrValidation", far, err)
			}
		}

		// Year 3000 (past 2262) cursor walk terminates cleanly.
		farQ, _ := e.store.QueueID(e.ctx, "far3000")
		farTime := time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)
		var farIDs []int64
		for i := 1; i <= 3; i++ {
			r := e.newTaskFor(farQ, e.typeID)
			r.DueAt = new(farTime.Add(time.Duration(i) * time.Second))
			farIDs = append(farIDs, e.put(r))
		}
		if got := taskIDs(e.walkAllPages(spi.StateScheduled, &farQ, 2)); !slices.Equal(got, farIDs) {
			t.Fatalf("year 3000 walk = %v, want %v", got, farIDs)
		}

		// Exact-limit page has nil Next; adding one more yields a cursor.
		exactQ, _ := e.store.QueueID(e.ctx, "exact")
		var exIDs []int64
		for range 3 {
			exIDs = append(exIDs, e.put(e.newTaskFor(exactQ, e.typeID)))
		}
		pExact, err := e.store.Tasks(e.ctx, spi.StateQueued, &exactQ, nil, 3)
		if err != nil || len(pExact.Items) != 3 || pExact.Next != nil {
			t.Fatalf("exact page = (%d items, next=%v, err=%v)", len(pExact.Items), pExact.Next, err)
		}
		exIDs = append(exIDs, e.put(e.newTaskFor(exactQ, e.typeID)))
		p1, err := e.store.Tasks(e.ctx, spi.StateQueued, &exactQ, nil, 3)
		if err != nil || len(p1.Items) != 3 || p1.Next == nil {
			t.Fatalf("p1 = (%d items, next=%v, err=%v)", len(p1.Items), p1.Next, err)
		}
		p2, err := e.store.Tasks(e.ctx, spi.StateQueued, &exactQ, p1.Next, 3)
		if err != nil || len(p2.Items) != 1 || p2.Next != nil {
			t.Fatalf("p2 = (%d items, next=%v, err=%v)", len(p2.Items), p2.Next, err)
		}
		gotExact := append(taskIDs(p1.Items), taskIDs(p2.Items)...)
		slices.Sort(gotExact)
		slices.Sort(exIDs)
		if !slices.Equal(gotExact, exIDs) {
			t.Fatalf("paged ids = %v, want %v", gotExact, exIDs)
		}

		// Cursor walk while cancelling the cursor task between pages sees every task once.
		walkQ, _ := e.store.QueueID(e.ctx, "walkcancel")
		var allWalk []int64
		for range 9 {
			allWalk = append(allWalk, e.put(e.newTaskFor(walkQ, e.typeID)))
		}
		var seen []int64
		var cursor *string
		cancelledOne := false
		for range 30 {
			page, err := e.store.Tasks(e.ctx, spi.StateQueued, &walkQ, cursor, 2)
			if err != nil {
				t.Fatalf("walk Tasks: %v", err)
			}
			for _, it := range page.Items {
				seen = append(seen, it.ID)
			}
			if page.Next == nil {
				break
			}
			if !cancelledOne {
				last := page.Items[len(page.Items)-1]
				if out, err := e.store.Cancel(e.ctx, last.ID, last.Revision, new("mid"), nil); err != nil || out != spi.CancelCancelled {
					t.Fatalf("mid-walk Cancel: (%v, %v)", out, err)
				}
				cancelledOne = true
			}
			cursor = page.Next
		}
		slices.Sort(seen)
		slices.Sort(allWalk)
		if !cancelledOne || !slices.Equal(seen, allWalk) {
			t.Fatalf("mid-walk cancel seen=%v want=%v", seen, allWalk)
		}

		// Multi-queue merge in due order and tie-breaking via CompareSameTimeIDs across all 7 states.
		mq1, _ := e.store.QueueID(e.ctx, "merge1")
		mq2, _ := e.store.QueueID(e.ctx, "merge2")
		past := spi.TruncateMillis(e.now().Add(-60 * time.Second))
		var expectedMerge []int64
		for i := range 8 {
			q := mq1
			if i%2 == 1 {
				q = mq2
			}
			r := e.newTaskFor(q, e.typeID)
			r.DueAt = new(past.Add(time.Duration(i) * time.Millisecond))
			expectedMerge = append(expectedMerge, e.put(r))
		}
		allQueued := e.walkAllPages(spi.StateQueued, nil, 2)
		var mergeSeen []int64
		for _, it := range allQueued {
			if it.QueueID == mq1 || it.QueueID == mq2 {
				mergeSeen = append(mergeSeen, it.ID)
			}
		}
		if !slices.Equal(mergeSeen, expectedMerge) {
			t.Fatalf("multi-queue merge order = %v, want %v", mergeSeen, expectedMerge)
		}

		// Same-timestamp tie breaking across IDs of different decimal lengths (9..12).
		hwm, _ := e.store.IDHighWaterMark(e.ctx)
		if hwm < 95 {
			_, _ = e.store.AllocateIDs(e.ctx, int(95-hwm))
		}
		tieQ, _ := e.store.QueueID(e.ctx, "tie")
		tieDue := spi.TruncateMillis(e.now().Add(2 * time.Hour))
		var tieIDs []int64
		for range 8 {
			r := e.newTaskFor(tieQ, e.typeID)
			r.DueAt = &tieDue
			tieIDs = append(tieIDs, e.put(r))
		}
		wantTies := slices.Clone(tieIDs)
		slices.SortFunc(wantTies, cfg.CompareSameTimeIDs)
		if gotTies := taskIDs(e.walkAllPages(spi.StateScheduled, &tieQ, 3)); !slices.Equal(gotTies, wantTies) {
			t.Fatalf("same-time tie order = %v, want %v", gotTies, wantTies)
		}
	})

	run("UnreadableTaskHandling", func(t *testing.T, e *storeEnv) {
		bad := e.putNew()
		good := e.putNew()
		if cfg.CorruptStoredValue == nil || !cfg.CorruptStoredValue(t, e.namespace, bad) {
			t.Skip("store cannot hold an unreadable value")
		}
		if _, err := e.store.Task(e.ctx, bad); err == nil {
			t.Fatalf("Task(%d) succeeded for corrupt row", bad)
		} else {
			ue, ok := errors.AsType[*spi.UnreadableTaskError](err)
			if !ok || ue.TaskID != bad {
				t.Fatalf("Task(%d) err = %v, want UnreadableTaskError(%d)", bad, err, bad)
			}
		}
		// Listing omits bad task and walks past it.
		page, err := e.store.Tasks(e.ctx, spi.StateQueued, &e.queue, nil, 10)
		if err != nil || !slices.Equal(taskIDs(page.Items), []int64{good}) {
			t.Fatalf("Tasks with corrupt row = (%v, %v), want [%d]", taskIDs(page.Items), err, good)
		}
		first, err := e.store.Tasks(e.ctx, spi.StateQueued, &e.queue, nil, 1)
		if err != nil || len(first.Items) != 0 || first.Next == nil {
			t.Fatalf("first page on corrupt row = (%d items, next=%v, err=%v)", len(first.Items), first.Next, err)
		}
		second, err := e.store.Tasks(e.ctx, spi.StateQueued, &e.queue, first.Next, 1)
		if err != nil || !slices.Equal(taskIDs(second.Items), []int64{good}) {
			t.Fatalf("second page past corrupt row = (%v, %v), want [%d]", taskIDs(second.Items), err, good)
		}

		// Claim omits bad task and expires its lease so maintenance can FailExpired + Delete it.
		claimed := e.claim(10)
		if !slices.Equal(taskIDs(claimed), []int64{good}) {
			t.Fatalf("Claim with corrupt row = %v, want [%d]", taskIDs(claimed), good)
		}
		exp, err := e.store.Reclaim(e.ctx, 10)
		if err != nil || !slices.Equal(expiredLeaseIDs(exp), []int64{bad}) {
			t.Fatalf("Reclaim corrupt row = (%+v, %v), want [%d]", exp, err, bad)
		}
		if out, err := e.store.FailExpired(e.ctx, bad, exp[0].Revision, e.failure(1), nil, true, nil); err != nil || out != spi.FailDead {
			t.Fatalf("FailExpired corrupt row = (%v, %v), want DEAD", out, err)
		}
		if out, err := e.store.Delete(e.ctx, bad, exp[0].Revision+1, nil); err != nil || out != spi.DeleteDeleted {
			t.Fatalf("Delete corrupt row = (%v, %v), want DELETED", out, err)
		}
	})

	run("ConcurrentMaintenanceRaces", func(t *testing.T, e *storeEnv) {
		const threads = 6

		// Concurrent FailExpired applies once per task and records one failure.
		var leases []spi.TaskRecord
		for range 4 {
			leases = append(leases, e.shortLeased())
		}
		e.advance(contractPastShort)
		retryAt := spi.TruncateMillis(e.now().Add(time.Hour))
		racedFail, err := runConcurrently(threads, func(tid int) (map[int64]spi.FailOutcome, error) {
			out := make(map[int64]spi.FailOutcome, len(leases))
			for _, l := range leases {
				fi := spi.FailureInfo{Attempt: 1, At: new(spi.TruncateMillis(e.now())), Type: new("race"), Message: new(fmt.Sprintf("t%d", tid))}
				res, err := e.store.FailExpired(e.ctx, l.ID, l.Revision, fi, &retryAt, true, nil)
				if err != nil {
					return nil, err
				}
				out[l.ID] = res
			}
			return out, nil
		})
		if err != nil {
			t.Fatalf("concurrent FailExpired: %v", err)
		}
		for _, l := range leases {
			wins := 0
			for _, m := range racedFail {
				if m[l.ID] != spi.FailLost {
					wins++
				}
			}
			if wins != 1 {
				t.Fatalf("task %d FailExpired wins = %d, want 1", l.ID, wins)
			}
			if got := e.get(l.ID); got.State != spi.StateScheduled || len(got.Failures) != 1 {
				t.Fatalf("task %d after FailExpired race = %+v", l.ID, got)
			}
		}

		// FailExpired racing FinishCancelledExpired applies exactly one.
		var raceLeases []spi.TaskRecord
		for range 4 {
			raceLeases = append(raceLeases, e.shortLeased())
		}
		e.advance(contractPastShort)
		racedBoth, err := runConcurrently(threads, func(tid int) (map[int64]bool, error) {
			out := make(map[int64]bool, len(raceLeases))
			for _, l := range raceLeases {
				if tid%2 == 0 {
					res, err := e.store.FailExpired(e.ctx, l.ID, l.Revision, e.failure(1), nil, true, nil)
					if err != nil {
						return nil, err
					}
					out[l.ID] = res == spi.FailDead
				} else {
					ok, err := e.store.FinishCancelledExpired(e.ctx, l.ID, l.Revision, new(fmt.Sprintf("c%d", tid)), true, nil)
					if err != nil {
						return nil, err
					}
					out[l.ID] = ok
				}
			}
			return out, nil
		})
		if err != nil {
			t.Fatalf("FailExpired vs FinishCancelledExpired: %v", err)
		}
		for _, l := range raceLeases {
			wins := 0
			for _, m := range racedBoth {
				if m[l.ID] {
					wins++
				}
			}
			if wins != 1 {
				t.Fatalf("task %d end race wins = %d, want 1", l.ID, wins)
			}
		}

		// Concurrent Promote moves each due task exactly once.
		var dueIDs []int64
		for range 12 {
			r := e.newTask()
			r.DueAt = new(e.now().Add(contractShort))
			dueIDs = append(dueIDs, e.put(r))
		}
		e.advance(contractPastShort)
		movedPerThread, err := runConcurrently(threads, func(_ int) (int, error) {
			total := 0
			for {
				res, err := e.store.Promote(e.ctx, 3)
				if err != nil {
					return 0, err
				}
				if res.Moved == 0 {
					return total, nil
				}
				total += res.Moved
			}
		})
		if err != nil {
			t.Fatalf("concurrent Promote: %v", err)
		}
		sumMoved := 0
		for _, n := range movedPerThread {
			sumMoved += n
		}
		if sumMoved != len(dueIDs) {
			t.Fatalf("concurrent Promote total = %d, want %d", sumMoved, len(dueIDs))
		}

		// Concurrent Expire moves each overdue task exactly once.
		var expIDs []int64
		for i := range 12 {
			r := e.newTask()
			r.StartBy = new(e.now().Add(contractShort))
			if i%2 == 1 {
				r.DueAt = new(e.now().Add(time.Hour))
			}
			expIDs = append(expIDs, e.put(r))
		}
		e.advance(contractPastShort)
		expPerThread, err := runConcurrently(threads, func(_ int) ([]int64, error) {
			var mine []int64
			for {
				got, err := e.store.Expire(e.ctx, 3)
				if err != nil {
					return nil, err
				}
				if len(got) == 0 {
					return mine, nil
				}
				mine = append(mine, expiredTaskIDs(got)...)
			}
		})
		if err != nil {
			t.Fatalf("concurrent Expire: %v", err)
		}
		var allExp []int64
		for _, list := range expPerThread {
			allExp = append(allExp, list...)
		}
		slices.Sort(allExp)
		slices.Sort(expIDs)
		if !slices.Equal(allExp, expIDs) {
			t.Fatalf("concurrent Expire = %v, want %v", allExp, expIDs)
		}
	})

	run("LargeBatchEnqueueClaimRenewAckAllAndPurge", func(t *testing.T, e *storeEnv) {
		const total = 1200
		second, _ := e.store.QueueID(e.ctx, "bulk-second")
		otherType, _ := e.store.TypeID(e.ctx, "bulk-other")
		firstID, err := e.store.AllocateIDs(e.ctx, total)
		if err != nil {
			t.Fatalf("AllocateIDs: %v", err)
		}
		base := spi.TruncateMillis(e.now().Add(-time.Hour))
		batch := make([]spi.TaskRecord, total)
		for i := range total {
			q := e.queue
			if i%5 == 0 {
				q = second
			}
			tp := e.typeID
			if i%2 == 1 {
				tp = otherType
			}
			rec := spi.TaskRecord{
				ID:             firstID + int64(i),
				QueueID:        q,
				TypeID:         tp,
				PayloadVersion: 1,
				MaxAttempts:    3,
				CreatedAt:      new(spi.TruncateMillis(e.now())),
				DueAt:          new(base.Add(time.Duration(i) * time.Millisecond)),
				EncodedPayload: new(fmt.Sprintf("payload-%d", i)),
				Headers:        map[string]string{"n": fmt.Sprintf("%d", i)},
			}
			if i%10 == 0 {
				rec.UniqueKey = new(fmt.Sprintf("bulk-key-%d", i))
			}
			batch[i] = rec
		}
		outs, err := e.store.EnqueueAll(e.ctx, batch)
		if err != nil || len(outs) != total {
			t.Fatalf("EnqueueAll(%d): len=%d err=%v", total, len(outs), err)
		}
		for i, o := range outs {
			if o != spi.OutcomeStored() {
				t.Fatalf("outs[%d] = %+v, want STORED", i, o)
			}
		}

		// Claim 1000, renew with 2 stale + 1 cancel-requested, ackAll, then purge.
		claimed := e.claim(1000, e.queue, second)
		if len(claimed) != 1000 {
			t.Fatalf("Claim(1000) = %d", len(claimed))
		}
		refs := make([]spi.LeaseRef, len(claimed))
		for i, c := range claimed {
			refs[i] = spi.LeaseRef{ID: c.ID, Revision: c.Revision}
		}
		sent := slices.Clone(refs)
		sent[100].Revision++
		sent[700].Revision++
		if out, err := e.store.Cancel(e.ctx, refs[500].ID, refs[500].Revision, new("stop"), nil); err != nil || out != spi.CancelRequested {
			t.Fatalf("Cancel[500]: (%v, %v)", out, err)
		}
		statuses, err := e.store.Renew(e.ctx, sent, 10*time.Minute)
		if err != nil || len(statuses) != 1000 {
			t.Fatalf("Renew(1000): len=%d err=%v", len(statuses), err)
		}
		for i, st := range statuses {
			stale := i == 100 || i == 700
			if st.ID != refs[i].ID || st.Owned == stale || st.CancelRequested != (i == 500) {
				t.Fatalf("statuses[%d] = %+v", i, st)
			}
		}
		acked, err := e.store.AckAll(e.ctx, sent, true, false)
		if err != nil || len(acked) != 1000 {
			t.Fatalf("AckAll(1000): len=%d err=%v", len(acked), err)
		}
		for i, ok := range acked {
			stale := i == 100 || i == 700
			if ok == stale {
				t.Fatalf("acked[%d] = %v, stale=%v", i, ok, stale)
			}
		}
		rest := e.claim(1000, e.queue, second)
		if len(rest) != 200 {
			t.Fatalf("rest Claim = %d, want 200", len(rest))
		}
		restRefs := make([]spi.LeaseRef, len(rest))
		for i, c := range rest {
			restRefs[i] = spi.LeaseRef{ID: c.ID, Revision: c.Revision}
		}
		if _, err := e.store.AckAll(e.ctx, restRefs, false, false); err != nil {
			t.Fatalf("AckAll rest: %v", err)
		}
		e.advance(50 * time.Millisecond)
		if purged, err := e.store.Purge(e.ctx, spi.StateSucceeded, 10*time.Millisecond, 1000); err != nil || purged != 998 {
			t.Fatalf("Purge(1000) = (%d, %v), want 998", purged, err)
		}
	})
}

var _ = maps.Equal[map[int]string, map[int]string]
