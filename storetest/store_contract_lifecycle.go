package storetest

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"github.com/BonfireTrunk/bth4go/spi"
)

func registerStoreLifecycleTests(run func(name string, fn func(t *testing.T, e *storeEnv))) {
	run("ProducerFieldsSurviveEveryTransition", func(t *testing.T, e *storeEnv) {
		given := e.everyField("walk")
		e.put(given)

		walked := func(expected spi.TaskRecord, step string, wantRev int) spi.TaskRecord {
			t.Helper()
			got := e.get(expected.ID)
			e.assertCarried(expected, got, step)
			if got.Revision != wantRev {
				t.Fatalf("%s: revision = %d, want %d", step, got.Revision, wantRev)
			}
			if !equalStrPtr(got.UniqueKey, expected.UniqueKey) {
				t.Fatalf("%s: uniqueKey = %v, want %v", step, got.UniqueKey, expected.UniqueKey)
			}
			if !equalStrPtr(got.EncodedPayload, expected.EncodedPayload) {
				t.Fatalf("%s: payload changed", step)
			}
			return got
		}

		if c := e.claimOne(); c.ID != given.ID {
			t.Fatalf("claimOne = %d, want %d", c.ID, given.ID)
		}
		cur := walked(given, "claim", given.Revision+1)

		statuses, err := e.store.Renew(e.ctx, []spi.LeaseRef{{ID: given.ID, Revision: cur.Revision}}, contractLease)
		if err != nil || len(statuses) != 1 || !statuses[0].Owned {
			t.Fatalf("Renew: (%+v, %v)", statuses, err)
		}
		walked(given, "renew", cur.Revision)

		if ok, err := e.store.SaveSteps(e.ctx, given.ID, cur.Revision, map[string]spi.StepResult{
			"first": {At: spi.TruncateMillis(e.now()), Result: new("ok")},
		}); err != nil || !ok {
			t.Fatalf("SaveSteps: (%v, %v)", ok, err)
		}
		walked(given, "saveSteps", cur.Revision)

		if ok, err := e.store.Progress(e.ctx, given.ID, cur.Revision, new("half")); err != nil || !ok {
			t.Fatalf("Progress: (%v, %v)", ok, err)
		}
		walked(given, "progress", cur.Revision)

		if out, err := e.store.Fail(e.ctx, given.ID, cur.Revision, e.failure(1), new(spi.TruncateMillis(e.now().Add(-time.Second))), true, nil); err != nil || out != spi.FailRetried {
			t.Fatalf("Fail retry: (%v, %v)", out, err)
		}
		cur = walked(given, "fail retry", cur.Revision+1)
		if res, err := e.store.Promote(e.ctx, 10); err != nil || res.Moved != 1 {
			t.Fatalf("Promote: (%+v, %v)", res, err)
		}
		cur = walked(given, "promote", cur.Revision+1)

		if c := e.claimOne(); c.ID != given.ID {
			t.Fatalf("second claim = %d", c.ID)
		}
		cur = walked(given, "second claim", cur.Revision+1)
		if ok, err := e.store.Reschedule(e.ctx, given.ID, cur.Revision, spi.TruncateMillis(e.now().Add(-time.Second))); err != nil || !ok {
			t.Fatalf("Reschedule: (%v, %v)", ok, err)
		}
		cur = walked(given, "reschedule", cur.Revision+1)
		if res, err := e.store.Promote(e.ctx, 10); err != nil || res.Moved != 1 {
			t.Fatalf("second Promote: (%+v, %v)", res, err)
		}
		cur = walked(given, "second promote", cur.Revision+1)

		if c := e.claimOne(); c.ID != given.ID {
			t.Fatalf("third claim = %d", c.ID)
		}
		cur = walked(given, "third claim", cur.Revision+1)
		if ok, err := e.store.Unclaim(e.ctx, given.ID, cur.Revision); err != nil || !ok {
			t.Fatalf("Unclaim: (%v, %v)", ok, err)
		}
		cur = walked(given, "unclaim", cur.Revision+1)

		if c := e.claimOne(); c.ID != given.ID {
			t.Fatalf("fourth claim = %d", c.ID)
		}
		cur = walked(given, "fourth claim", cur.Revision+1)
		if out, err := e.store.Cancel(e.ctx, given.ID, cur.Revision, new("stop"), nil); err != nil || out != spi.CancelRequested {
			t.Fatalf("Cancel: (%v, %v)", out, err)
		}
		walked(given, "cancel request", cur.Revision)
		if ok, err := e.store.FinishCancelled(e.ctx, given.ID, cur.Revision, new("stop"), true, nil); err != nil || !ok {
			t.Fatalf("FinishCancelled: (%v, %v)", ok, err)
		}
		cur = walked(given, "finishCancelled", cur.Revision+1)

		retriedExpected := given.Clone()
		retriedExpected.StartBy = nil
		if out, err := e.store.Retry(e.ctx, given.ID, cur.Revision); err != nil || out != spi.RetryRetried {
			t.Fatalf("Retry: (%v, %v)", out, err)
		}
		cur = walked(retriedExpected, "retry", cur.Revision+1)

		if c := e.claimFull(1, contractShort, nil); len(c) != 1 || c[0].ID != given.ID {
			t.Fatalf("short claim = %+v", c)
		}
		cur = walked(retriedExpected, "short claim", cur.Revision+1)
		e.advance(contractPastShort)
		if exp, err := e.store.Reclaim(e.ctx, 10); err != nil || !slices.Equal(expiredLeaseIDs(exp), []int64{given.ID}) {
			t.Fatalf("Reclaim: (%+v, %v)", exp, err)
		}
		if out, err := e.store.FailExpired(e.ctx, given.ID, cur.Revision, e.failure(2), nil, true, nil); err != nil || out != spi.FailDead {
			t.Fatalf("FailExpired: (%v, %v)", out, err)
		}
		cur = walked(retriedExpected, "failExpired", cur.Revision+1)

		if out, err := e.store.Retry(e.ctx, given.ID, cur.Revision); err != nil || out != spi.RetryRetried {
			t.Fatalf("second Retry: (%v, %v)", out, err)
		}
		cur = walked(retriedExpected, "second retry", cur.Revision+1)
		if c := e.claimOne(); c.ID != given.ID {
			t.Fatalf("fifth claim = %d", c.ID)
		}
		cur = walked(retriedExpected, "fifth claim", cur.Revision+1)
		if ok, err := e.store.Ack(e.ctx, given.ID, cur.Revision, true, true, nil); err != nil || !ok {
			t.Fatalf("Ack: (%v, %v)", ok, err)
		}
		cur = walked(retriedExpected, "ack", cur.Revision+1)
		if cur.State != spi.StateSucceeded {
			t.Fatalf("final state = %s, want SUCCEEDED", cur.State)
		}
	})

	run("TimesPrecisionAndLongestWindows", func(t *testing.T, e *storeEnv) {
		odd := spi.TruncateMillis(e.now()).Add(456_789 * time.Nanosecond)
		oddWindow := 10*time.Minute + 456_789*time.Nanosecond

		// Due within current millisecond is queued immediately.
		inMs := e.newTask()
		inMs.DueAt = &odd
		inMsID := e.put(inMs)
		if e.get(inMsID).State != spi.StateQueued {
			t.Fatalf("due within current ms should be QUEUED, got %s", e.get(inMsID).State)
		}

		// Sub-millisecond fields truncated cleanly.
		waitRec := withKey(e.newTask(), "ms-wait", &oddWindow)
		waitRec.CreatedAt = &odd
		waitRec.DueAt = new(odd.Add(time.Hour))
		waitRec.StartBy = new(odd.Add(2 * time.Hour))
		waitRec.MaxRunTime = &oddWindow
		waitID := e.put(waitRec)
		got := e.get(waitID)
		assertWholeMillis(t, got, "enqueue")
		if !got.CreatedAt.Equal(spi.TruncateMillis(odd)) || *got.KeyKeep != 10*time.Minute || *got.MaxRunTime != 10*time.Minute {
			t.Fatalf("unexpected truncation: %+v", got)
		}

		// MaxTimeFromNow (100 years) and longest key keep window.
		longest := spi.MaxTimeFromNow
		ahead := spi.TruncateMillis(e.now().Add(longest))
		back := spi.TruncateMillis(e.now().Add(-longest))
		farRec := e.newTask()
		farRec.DueAt = &ahead
		farRec.StartBy = &ahead
		farID := e.put(farRec)
		if !e.get(farID).DueAt.Equal(ahead) || !e.get(farID).StartBy.Equal(ahead) {
			t.Fatalf("far times altered: due=%v startBy=%v", e.get(farID).DueAt, e.get(farID).StartBy)
		}
		backRec := e.newTask()
		backRec.DueAt = &back
		backID := e.put(backRec)
		if !e.get(backID).DueAt.Equal(back) {
			t.Fatalf("back time altered: %v", e.get(backID).DueAt)
		}

		acked := e.leased(withKey(e.newTask(), "max-keep", &longest))
		if ok, err := e.store.Ack(e.ctx, acked.ID, acked.Revision, true, true, nil); err != nil || !ok {
			t.Fatalf("Ack max-keep: %v %v", ok, err)
		}
		gotAcked := e.get(acked.ID)
		if gotAcked.KeyUntil == nil || !gotAcked.KeyUntil.Equal(gotAcked.StateChangedAt.Add(longest)) {
			t.Fatalf("keyUntil = %v, want %v", gotAcked.KeyUntil, gotAcked.StateChangedAt.Add(longest))
		}
		if out, err := e.store.Enqueue(e.ctx, withKey(e.newTask(), "max-keep", nil)); err != nil || out != spi.OutcomeDuplicateKey(acked.ID) {
			t.Fatalf("duplicate under max-keep = (%+v, %v)", out, err)
		}
	})

	run("RenewSemantics", func(t *testing.T, e *storeEnv) {
		leased := e.leased(e.newTask())
		beforeUntil := *e.get(leased.ID).LeaseUntil
		e.advance(50 * time.Millisecond)

		statuses, err := e.store.Renew(e.ctx, []spi.LeaseRef{{ID: leased.ID, Revision: leased.Revision}}, 5*time.Minute)
		if err != nil {
			t.Fatalf("Renew: %v", err)
		}
		want := []spi.LeaseStatus{{ID: leased.ID, Owned: true, CancelRequested: false}}
		if !slices.Equal(statuses, want) {
			t.Fatalf("Renew = %+v, want %+v", statuses, want)
		}
		after := e.get(leased.ID)
		if !after.LeaseUntil.After(beforeUntil.Add(time.Minute)) || after.Revision != leased.Revision {
			t.Fatalf("after Renew: leaseUntil=%v rev=%d", after.LeaseUntil, after.Revision)
		}

		// Wrong revision, queued task, missing task.
		queued := e.putNew()
		missing := e.allocID()
		statuses, err = e.store.Renew(e.ctx, []spi.LeaseRef{
			{ID: leased.ID, Revision: leased.Revision + 1},
			{ID: queued, Revision: 0},
			{ID: missing, Revision: 0},
			{ID: leased.ID, Revision: leased.Revision},
		}, contractLease)
		if err != nil {
			t.Fatalf("Renew mixed: %v", err)
		}
		wantOwned := []bool{false, false, false, true}
		for i, w := range wantOwned {
			if statuses[i].Owned != w {
				t.Fatalf("statuses[%d] = %+v, want owned=%v", i, statuses[i], w)
			}
		}

		// Cancel request reported by Renew.
		if out, err := e.store.Cancel(e.ctx, leased.ID, leased.Revision, new("stop"), nil); err != nil || out != spi.CancelRequested {
			t.Fatalf("Cancel: (%v, %v)", out, err)
		}
		statuses, err = e.store.Renew(e.ctx, []spi.LeaseRef{{ID: leased.ID, Revision: leased.Revision}}, contractLease)
		if err != nil || len(statuses) != 1 || !statuses[0].Owned || !statuses[0].CancelRequested {
			t.Fatalf("Renew after cancel = (%+v, %v)", statuses, err)
		}

		// Expired lease is not owned and not extended.
		e.putNew()
		// Drain the previously queued task first so short claim gets the right task.
		shortClaim := e.claimFull(1, contractShort, nil)[0]
		until := *e.get(shortClaim.ID).LeaseUntil
		e.advance(contractPastShort)
		statuses, err = e.store.Renew(e.ctx, []spi.LeaseRef{{ID: shortClaim.ID, Revision: shortClaim.Revision}}, contractLease)
		if err != nil || len(statuses) != 1 || statuses[0].Owned {
			t.Fatalf("Renew expired = (%+v, %v), want not owned", statuses, err)
		}
		if !e.get(shortClaim.ID).LeaseUntil.Equal(until) {
			t.Fatalf("expired leaseUntil modified")
		}

		// Renew before expiry keeps away from Reclaim.
		e.putNew()
		midFrom := e.now()
		midTask := e.claimFull(1, contractMid, nil)[0]
		if midTask.LeaseUntil.Before(spi.TruncateMillis(midFrom).Add(contractMid)) {
			t.Fatalf("leaseUntil %v < %v", midTask.LeaseUntil, midFrom.Add(contractMid))
		}
		e.advance(100 * time.Millisecond)
		stMid, err := e.store.Renew(e.ctx, []spi.LeaseRef{{ID: midTask.ID, Revision: midTask.Revision}}, contractLease)
		if err != nil {
			t.Fatalf("Renew mid: %v", err)
		}
		e.assumeBefore(*midTask.LeaseUntil)
		if len(stMid) != 1 || !stMid[0].Owned {
			t.Fatalf("Renew mid = %+v", stMid)
		}
		e.advance(contractPastMid)
		exp, err := e.store.Reclaim(e.ctx, 10)
		if err != nil {
			t.Fatalf("Reclaim: %v", err)
		}
		for _, item := range exp {
			if item.ID == midTask.ID {
				t.Fatalf("renewed task %d was reclaimed", midTask.ID)
			}
		}
	})

	run("AckAndAckAllSemanticsAndHoldsKey", func(t *testing.T, e *storeEnv) {
		// Keep=true, keepPayload=false keeps steps, drops payload.
		t1 := e.leased(e.newTask())
		steps := map[string]spi.StepResult{"one": {At: spi.TruncateMillis(e.now()), Result: new(`{"a":1}`)}}
		if ok, err := e.store.SaveSteps(e.ctx, t1.ID, t1.Revision, steps); err != nil || !ok {
			t.Fatalf("SaveSteps: %v %v", ok, err)
		}
		if ok, err := e.store.Ack(e.ctx, t1.ID, t1.Revision+1, true, false, nil); err != nil || ok {
			t.Fatalf("Ack wrong rev: %v %v", ok, err)
		}
		if ok, err := e.store.Ack(e.ctx, t1.ID, t1.Revision, true, false, nil); err != nil || !ok {
			t.Fatalf("Ack: %v %v", ok, err)
		}
		if ok, err := e.store.Ack(e.ctx, t1.ID, t1.Revision, true, false, nil); err != nil || ok {
			t.Fatalf("second Ack should be false: %v %v", ok, err)
		}
		done1 := e.get(t1.ID)
		if done1.State != spi.StateSucceeded || done1.Revision != t1.Revision+1 || done1.EncodedPayload != nil || !equalStepMap(done1.Steps, steps) || done1.LeaseUntil != nil {
			t.Fatalf("after Ack(keep=true, payload=false): %+v", done1)
		}

		// Keep=true, keepPayload=true preserves payload.
		t2 := e.leased(e.newTask())
		if ok, err := e.store.Ack(e.ctx, t2.ID, t2.Revision, true, true, nil); err != nil || !ok {
			t.Fatalf("Ack keepPayload: %v %v", ok, err)
		}
		if got := e.get(t2.ID).EncodedPayload; got == nil || *got != "payload" {
			t.Fatalf("kept payload = %v", got)
		}

		// Keep=false removes task, but keyKeep window stays held & HoldsKey reports true,
		// and re-enqueueing same ID with kept key answers EXISTS without restoring the task.
		rem := e.leased(withKey(e.newTask(), "rem-k", new(contractShort)))
		keptFrom := e.now()
		if ok, err := e.store.Ack(e.ctx, rem.ID, rem.Revision, false, false, nil); err != nil || !ok {
			t.Fatalf("Ack remove: %v %v", ok, err)
		}
		if got, err := e.store.Task(e.ctx, rem.ID); err != nil || got != nil {
			t.Fatalf("removed task still present: (%v, %v)", got, err)
		}
		if got, err := e.store.TaskByKey(e.ctx, "rem-k"); err != nil || got != nil {
			t.Fatalf("TaskByKey for removed task = (%v, %v), want nil", got, err)
		}
		held, err := e.store.HoldsKey(e.ctx, rem.ID, "rem-k")
		if err != nil {
			t.Fatalf("HoldsKey: %v", err)
		}
		e.assumeBefore(keptFrom.Add(contractShort))
		if !held {
			t.Fatalf("HoldsKey(removed) = false, want true inside window")
		}
		resend := withKey(e.newTask(), "rem-k", new(contractShort))
		resend.ID = rem.ID
		if out, err := e.store.Enqueue(e.ctx, resend); err != nil || out != spi.OutcomeExists() {
			t.Fatalf("resend removed task = (%+v, %v), want EXISTS", out, err)
		}
		if out, err := e.store.Enqueue(e.ctx, withKey(e.newTask(), "rem-k", nil)); err != nil || out != spi.OutcomeDuplicateKey(rem.ID) {
			t.Fatalf("duplicate of removed task = (%+v, %v), want DuplicateKey(%d)", out, err, rem.ID)
		}
		e.advance(contractPastShort)
		if heldAfter, err := e.store.HoldsKey(e.ctx, rem.ID, "rem-k"); err != nil || heldAfter {
			t.Fatalf("HoldsKey after window = (%v, %v), want false", heldAfter, err)
		}
		e.put(withKey(e.newTask(), "rem-k", nil))

		// AckAll: empty slice, mixed valid/stale/duplicate refs.
		if res, err := e.store.AckAll(e.ctx, nil, true, true); err != nil || len(res) != 0 {
			t.Fatalf("AckAll(nil) = (%v, %v)", res, err)
		}
		a := e.leased(e.newTask())
		b := e.leased(e.newTask())
		c := e.leased(withKey(e.newTask(), "ackall-k", new(time.Hour)))
		res, err := e.store.AckAll(e.ctx, []spi.LeaseRef{
			{ID: a.ID, Revision: a.Revision},
			{ID: b.ID, Revision: b.Revision + 1},
			{ID: c.ID, Revision: c.Revision},
			{ID: a.ID, Revision: a.Revision},
		}, false, false)
		if err != nil {
			t.Fatalf("AckAll: %v", err)
		}
		if !slices.Equal(res, []bool{true, false, true, false}) {
			t.Fatalf("AckAll = %v, want [true false true false]", res)
		}
		if e.get(b.ID).State != spi.StateLeased {
			t.Fatalf("stale b should remain LEASED")
		}
		if out, err := e.store.Enqueue(e.ctx, withKey(e.newTask(), "ackall-k", nil)); err != nil || out != spi.OutcomeDuplicateKey(c.ID) {
			t.Fatalf("ackall-k duplicate = (%+v, %v)", out, err)
		}
	})

	run("FailFailExpiredAndFailureBound", func(t *testing.T, e *storeEnv) {
		// Retry with full failure info and null message/stack.
		t1 := e.leased(e.newTask())
		retryAt := spi.TruncateMillis(e.now().Add(10 * time.Minute))
		info := spi.FailureInfo{
			Attempt: 1,
			At:      new(spi.TruncateMillis(e.now())),
			Type:    new("IOError"),
			Message: new("disk"),
			Stack:   new("trace"),
		}
		if out, err := e.store.Fail(e.ctx, t1.ID, t1.Revision+1, info, &retryAt, true, nil); err != nil || out != spi.FailLost {
			t.Fatalf("Fail wrong rev = (%v, %v)", out, err)
		}
		if out, err := e.store.Fail(e.ctx, t1.ID, t1.Revision, info, &retryAt, true, nil); err != nil || out != spi.FailRetried {
			t.Fatalf("Fail retry = (%v, %v)", out, err)
		}
		got := e.get(t1.ID)
		if got.State != spi.StateScheduled || !equalTimePtr(got.DueAt, &retryAt) || got.Revision != t1.Revision+1 || got.LeaseUntil != nil || !equalFailureSlice(got.Failures, []spi.FailureInfo{info}) {
			t.Fatalf("after Fail retry: %+v", got)
		}

		// Failure without message/stack round-trips as nils.
		tNil := e.leased(e.newTask())
		nilInfo := spi.FailureInfo{Attempt: 1, At: new(spi.TruncateMillis(e.now())), Type: new("Err")}
		if out, err := e.store.Fail(e.ctx, tNil.ID, tNil.Revision, nilInfo, nil, true, nil); err != nil || out != spi.FailDead {
			t.Fatalf("Fail nil msg/stack = (%v, %v)", out, err)
		}
		if lf := e.get(tNil.ID).LastFailure(); lf == nil || lf.Message != nil || lf.Stack != nil {
			t.Fatalf("LastFailure = %+v, want nil message & stack", lf)
		}

		// Exhausted attempts -> DEAD even when retryAt != nil.
		ex := e.newTask()
		ex.MaxAttempts = 1
		exLeased := e.leased(ex)
		if out, err := e.store.Fail(e.ctx, exLeased.ID, exLeased.Revision, e.failure(1), &retryAt, true, nil); err != nil || out != spi.FailDead {
			t.Fatalf("Fail exhausted = (%v, %v), want DEAD", out, err)
		}

		// keepDead=false removes dead task (and preserves keyKeep).
		rm := e.leased(withKey(e.newTask(), "dead-rm", new(contractShort)))
		if out, err := e.store.Fail(e.ctx, rm.ID, rm.Revision, e.failure(1), nil, false, nil); err != nil || out != spi.FailDead {
			t.Fatalf("Fail remove = (%v, %v)", out, err)
		}
		if got, err := e.store.Task(e.ctx, rm.ID); err != nil || got != nil {
			t.Fatalf("removed dead task still present")
		}
		if out, err := e.store.Enqueue(e.ctx, withKey(e.newTask(), "dead-rm", nil)); err != nil || out != spi.OutcomeDuplicateKey(rm.ID) {
			t.Fatalf("removed dead key = (%+v, %v)", out, err)
		}

		// Failures bounded to last 20.
		qBound, _ := e.store.QueueID(e.ctx, "bound-q")
		bTask := e.newTaskFor(qBound, e.typeID)
		bTask.MaxAttempts = 100
		bID := e.put(bTask)
		for attempt := 1; attempt <= 25; attempt++ {
			if _, err := e.store.Promote(e.ctx, 10); err != nil {
				t.Fatalf("Promote: %v", err)
			}
			c := e.claim(1, qBound)[0]
			if out, err := e.store.Fail(e.ctx, c.ID, c.Revision, e.failure(attempt), new(e.now().Add(-time.Second)), true, nil); err != nil || out != spi.FailRetried {
				t.Fatalf("attempt %d Fail = (%v, %v)", attempt, out, err)
			}
		}
		fails := e.get(bID).Failures
		if len(fails) != 20 || fails[0].Attempt != 6 || fails[19].Attempt != 25 {
			t.Fatalf("failures len=%d first=%d last=%d, want 20 (6..25)", len(fails), fails[0].Attempt, fails[len(fails)-1].Attempt)
		}

		// FailExpired: lost while live or renewed, works once expired.
		live := e.leased(e.newTask())
		if out, err := e.store.FailExpired(e.ctx, live.ID, live.Revision, e.failure(1), nil, true, nil); err != nil || out != spi.FailLost {
			t.Fatalf("FailExpired live = (%v, %v), want LOST", out, err)
		}
		exp := e.shortLeased()
		e.advance(contractPastShort)
		if out, err := e.store.FailExpired(e.ctx, exp.ID, exp.Revision+1, e.failure(1), nil, true, nil); err != nil || out != spi.FailLost {
			t.Fatalf("FailExpired wrong rev = (%v, %v)", out, err)
		}
		if out, err := e.store.FailExpired(e.ctx, exp.ID, exp.Revision, e.failure(1), new(e.now().Add(-time.Second)), true, nil); err != nil || out != spi.FailRetried {
			t.Fatalf("FailExpired expired = (%v, %v)", out, err)
		}
		if e.get(exp.ID).State != spi.StateScheduled {
			t.Fatalf("after FailExpired state = %s", e.get(exp.ID).State)
		}
	})

	run("RescheduleUnclaimStepsProgressAndFencing", func(t *testing.T, e *storeEnv) {
		// Reschedule refunds attempt.
		t1 := e.leased(e.newTask())
		due := spi.TruncateMillis(e.now().Add(time.Hour))
		if ok, err := e.store.Reschedule(e.ctx, t1.ID, t1.Revision+1, due); err != nil || ok {
			t.Fatalf("Reschedule wrong rev: %v %v", ok, err)
		}
		if ok, err := e.store.Reschedule(e.ctx, t1.ID, t1.Revision, due); err != nil || !ok {
			t.Fatalf("Reschedule: %v %v", ok, err)
		}
		got1 := e.get(t1.ID)
		if got1.State != spi.StateScheduled || got1.Attempts != 0 || !equalTimePtr(got1.DueAt, &due) || got1.LeaseUntil != nil || got1.RunnerID != nil {
			t.Fatalf("after Reschedule: %+v", got1)
		}

		// Unclaim returns to QUEUED at original due, refunds attempt.
		id2 := e.putNew()
		origDue := *e.get(id2).DueAt
		t2 := e.claimOne()
		if ok, err := e.store.Unclaim(e.ctx, t2.ID, t2.Revision+1); err != nil || ok {
			t.Fatalf("Unclaim wrong rev: %v %v", ok, err)
		}
		if ok, err := e.store.Unclaim(e.ctx, t2.ID, t2.Revision); err != nil || !ok {
			t.Fatalf("Unclaim: %v %v", ok, err)
		}
		got2 := e.get(id2)
		if got2.State != spi.StateQueued || got2.Attempts != 0 || !got2.DueAt.Equal(origDue) || got2.RunnerID != nil {
			t.Fatalf("after Unclaim: %+v", got2)
		}
		if c := e.claimOne(); c.ID != id2 {
			t.Fatalf("reclaim after Unclaim = %d, want %d", c.ID, id2)
		}

		// SaveSteps replaces map, keeps revision, clears with empty map, survives retry.
		t3 := e.leased(e.newTask())
		at := spi.TruncateMillis(e.now())
		s1 := map[string]spi.StepResult{"a": {At: at, Result: new("1")}}
		if ok, err := e.store.SaveSteps(e.ctx, t3.ID, t3.Revision+1, s1); err != nil || ok {
			t.Fatalf("SaveSteps wrong rev")
		}
		if ok, err := e.store.SaveSteps(e.ctx, t3.ID, t3.Revision, s1); err != nil || !ok {
			t.Fatalf("SaveSteps s1: %v %v", ok, err)
		}
		if !equalStepMap(e.get(t3.ID).Steps, s1) || e.get(t3.ID).Revision != t3.Revision {
			t.Fatalf("after SaveSteps s1: %+v", e.get(t3.ID))
		}
		s2 := map[string]spi.StepResult{"b": {At: at, Result: nil}, "c": {At: at, Result: new("3")}}
		if ok, err := e.store.SaveSteps(e.ctx, t3.ID, t3.Revision, s2); err != nil || !ok {
			t.Fatalf("SaveSteps s2: %v %v", ok, err)
		}
		if !equalStepMap(e.get(t3.ID).Steps, s2) {
			t.Fatalf("after SaveSteps s2: %+v", e.get(t3.ID).Steps)
		}
		if ok, err := e.store.SaveSteps(e.ctx, t3.ID, t3.Revision, map[string]spi.StepResult{}); err != nil || !ok {
			t.Fatalf("SaveSteps clear: %v %v", ok, err)
		}
		if len(e.get(t3.ID).Steps) != 0 {
			t.Fatalf("steps not cleared: %+v", e.get(t3.ID).Steps)
		}

		// Progress updates without bumping revision.
		if ok, err := e.store.Progress(e.ctx, t3.ID, t3.Revision+1, new("x")); err != nil || ok {
			t.Fatalf("Progress wrong rev")
		}
		if ok, err := e.store.Progress(e.ctx, t3.ID, t3.Revision, new("half way")); err != nil || !ok {
			t.Fatalf("Progress: %v %v", ok, err)
		}
		if p := e.get(t3.ID).Progress; p == nil || *p != "half way" || e.get(t3.ID).Revision != t3.Revision {
			t.Fatalf("Progress = %v rev=%d", p, e.get(t3.ID).Revision)
		}

		// Every runner op rejected on non-leased tasks even with current revision.
		for _, state := range []spi.TaskState{
			spi.StateSucceeded, spi.StateDead, spi.StateCancelled, spi.StateExpired, spi.StateQueued, spi.StateScheduled,
		} {
			id := e.inState(state, e.newTask())
			before := e.get(id)
			if accepted := e.acceptedRunnerOps(id, before.Revision, nil); len(accepted) != 0 {
				t.Fatalf("%s accepted runner ops %v", state, accepted)
			}
			if diff := diffTaskRecord(e.get(id), before); diff != "" {
				t.Fatalf("%s modified by rejected runner ops: %s", state, diff)
			}
		}
	})

	run("OldRunnerAfterTakeoverChangesNothing", func(t *testing.T, e *storeEnv) {
		a := e.runningFixedDelayOccurrence("takeover", contractShort)
		aSteps := map[string]spi.StepResult{"one": {At: spi.TruncateMillis(e.now()), Result: new("1")}}
		if ok, err := e.store.SaveSteps(e.ctx, a.ID, a.Revision, aSteps); err != nil || !ok {
			t.Fatalf("SaveSteps a: %v %v", ok, err)
		}
		if ok, err := e.store.Progress(e.ctx, a.ID, a.Revision, new("a is here")); err != nil || !ok {
			t.Fatalf("Progress a: %v %v", ok, err)
		}
		e.advance(contractPastShort)
		if exp, err := e.store.Reclaim(e.ctx, 10); err != nil || !slices.Equal(expiredLeaseIDs(exp), []int64{a.ID}) {
			t.Fatalf("Reclaim: (%+v, %v)", exp, err)
		}
		if out, err := e.store.FailExpired(e.ctx, a.ID, a.Revision, e.failure(1), new(e.now().Add(-time.Second)), true, spi.PauseEffect("takeover", a.ID)); err != nil || out != spi.FailRetried {
			t.Fatalf("FailExpired retry: (%v, %v)", out, err)
		}
		if res, err := e.store.Promote(e.ctx, 10); err != nil || res.Moved != 1 {
			t.Fatalf("Promote: (%+v, %v)", res, err)
		}
		b := e.claimOne()
		if b.ID != a.ID || b.Revision <= a.Revision {
			t.Fatalf("takeover claim = %+v", b)
		}
		bSteps := maps.Clone(aSteps)
		bSteps["two"] = spi.StepResult{At: spi.TruncateMillis(e.now()), Result: new("2")}
		if ok, err := e.store.SaveSteps(e.ctx, b.ID, b.Revision, bSteps); err != nil || !ok {
			t.Fatalf("SaveSteps b: %v %v", ok, err)
		}
		expected := e.get(b.ID)
		parked := e.nextFireOf("takeover")

		schedName := "takeover"
		if accepted := e.acceptedRunnerOps(a.ID, a.Revision, &schedName); len(accepted) != 0 {
			t.Fatalf("old runner accepted ops %v", accepted)
		}
		if diff := diffTaskRecord(e.get(b.ID), expected); diff != "" {
			t.Fatalf("b modified by old runner: %s", diff)
		}
		if !e.nextFireOf("takeover").Equal(parked) || e.pausedOf("takeover") {
			t.Fatalf("schedule modified by old runner")
		}

		rearmed := spi.TruncateMillis(e.now().Add(90 * time.Second))
		eff := spi.RearmEffect("takeover", b.ID, rearmed)
		if ok, err := e.store.Ack(e.ctx, b.ID, b.Revision, true, true, eff); err != nil || !ok || !eff.IsApplied() {
			t.Fatalf("Ack b: ok=%v err=%v applied=%v", ok, err, eff.IsApplied())
		}
		if !e.nextFireOf("takeover").Equal(rearmed) {
			t.Fatalf("nextFire = %v, want %v", e.nextFireOf("takeover"), rearmed)
		}
	})

	run("FinishCancelledAndCancelRequestPreservation", func(t *testing.T, e *storeEnv) {
		// FinishCancelled keeps earlier cancelRequestedAt, drops payload when keepPayload=false.
		t1 := e.leased(withKey(e.newTask(), "fc-k", new(time.Hour)))
		if out, err := e.store.Cancel(e.ctx, t1.ID, t1.Revision, new("ask"), nil); err != nil || out != spi.CancelRequested {
			t.Fatalf("Cancel: (%v, %v)", out, err)
		}
		reqAt := *e.get(t1.ID).CancelRequestedAt
		e.advance(50 * time.Millisecond)
		if ok, err := e.store.FinishCancelled(e.ctx, t1.ID, t1.Revision+1, new("done"), false, nil); err != nil || ok {
			t.Fatalf("FinishCancelled wrong rev")
		}
		if ok, err := e.store.FinishCancelled(e.ctx, t1.ID, t1.Revision, new("done"), false, nil); err != nil || !ok {
			t.Fatalf("FinishCancelled: %v %v", ok, err)
		}
		done := e.get(t1.ID)
		if done.State != spi.StateCancelled || done.Revision != t1.Revision+1 || !done.CancelRequestedAt.Equal(reqAt) || *done.CancelReason != "done" || done.EncodedPayload != nil || done.KeyUntil == nil {
			t.Fatalf("after FinishCancelled: %+v", done)
		}

		// FinishCancelledExpired is no-op after lease renewal, applies once expired.
		t2 := e.shortLeased()
		if ok, err := e.store.FinishCancelledExpired(e.ctx, t2.ID, t2.Revision, new("stop"), true, nil); err != nil || ok {
			t.Fatalf("FinishCancelledExpired while live should be false")
		}
		e.advance(contractPastShort)
		if ok, err := e.store.FinishCancelledExpired(e.ctx, t2.ID, t2.Revision, new("stop"), true, nil); err != nil || !ok {
			t.Fatalf("FinishCancelledExpired expired: %v %v", ok, err)
		}
		if e.get(t2.ID).State != spi.StateCancelled {
			t.Fatalf("state = %s, want CANCELLED", e.get(t2.ID).State)
		}

		// Cancel request stays with a task that goes back to waiting (fail retry / reschedule / unclaim).
		for _, way := range []string{"fail", "reschedule", "unclaim"} {
			qWay, _ := e.store.QueueID(e.ctx, "way-"+way)
			e.put(e.newTaskFor(qWay, e.typeID))
			cur := e.claim(1, qWay)[0]
			if out, err := e.store.Cancel(e.ctx, cur.ID, cur.Revision, new("stop"), nil); err != nil || out != spi.CancelRequested {
				t.Fatalf("%s Cancel: (%v, %v)", way, out, err)
			}
			requested := *e.get(cur.ID).CancelRequestedAt
			switch way {
			case "fail":
				if out, err := e.store.Fail(e.ctx, cur.ID, cur.Revision, e.failure(1), new(e.now().Add(-time.Second)), true, nil); err != nil || out != spi.FailRetried {
					t.Fatalf("fail: %v %v", out, err)
				}
			case "reschedule":
				if ok, err := e.store.Reschedule(e.ctx, cur.ID, cur.Revision, e.now().Add(-time.Second)); err != nil || !ok {
					t.Fatalf("reschedule: %v %v", ok, err)
				}
			case "unclaim":
				if ok, err := e.store.Unclaim(e.ctx, cur.ID, cur.Revision); err != nil || !ok {
					t.Fatalf("unclaim: %v %v", ok, err)
				}
			}
			waiting := e.get(cur.ID)
			if !equalTimePtr(waiting.CancelRequestedAt, &requested) || !equalStrPtr(waiting.CancelReason, new("stop")) {
				t.Fatalf("%s lost cancel request while waiting: %+v", way, waiting)
			}
			_, _ = e.store.Promote(e.ctx, 10)
			again := e.claim(1, qWay)[0]
			if st, err := e.store.Renew(e.ctx, []spi.LeaseRef{{ID: again.ID, Revision: again.Revision}}, contractLease); err != nil || len(st) != 1 || !st[0].CancelRequested {
				t.Fatalf("%s Renew after re-claim = (%+v, %v)", way, st, err)
			}
			if ok, err := e.store.FinishCancelled(e.ctx, again.ID, again.Revision, new("stop"), true, nil); err != nil || !ok {
				t.Fatalf("%s FinishCancelled: %v %v", way, ok, err)
			}
		}

		// Nil reason clears an earlier cancel reason.
		tClear := e.leased(e.newTask())
		_, _ = e.store.Cancel(e.ctx, tClear.ID, tClear.Revision, new("first"), nil)
		_, _ = e.store.Cancel(e.ctx, tClear.ID, tClear.Revision, nil, nil)
		if e.get(tClear.ID).CancelReason != nil {
			t.Fatalf("expected nil cancelReason after nil cancel request, got %v", *e.get(tClear.ID).CancelReason)
		}
		_, _ = e.store.FinishCancelled(e.ctx, tClear.ID, tClear.Revision, nil, true, nil)
		if e.get(tClear.ID).CancelReason != nil {
			t.Fatalf("expected nil cancelReason after nil FinishCancelled")
		}
	})

	run("LargestAllowedValuesAndAwkwardText", func(t *testing.T, e *storeEnv) {
		// Largest values (ASCII and 4-byte UTF-8) at exact limits.
		for _, multibyte := range []bool{false, true} {
			payload := strings.Repeat("x", bth.MaxPayloadBytes)
			if multibyte {
				payload = strings.Repeat("\U0001F600", bth.MaxPayloadBytes/4)
			}
			hdrs := map[string]string{"h": strings.Repeat("v", bth.MaxHeadersBytes-1)}
			if multibyte {
				hdrs = make(map[string]string, 64)
				for i := range 64 {
					hdrs[fmt.Sprintf("h%02d", i)] = strings.Repeat("\u8a9e", 40) + "\u00e9xxx"
				}
			}
			key := strings.Repeat("k", bth.MaxUniqueKeyLength-1) + fmt.Sprintf("%t", multibyte)[:1]
			acct := strings.Repeat("a", bth.MaxAccountLength)
			rec := e.newTask()
			rec.PayloadVersion = math.MaxInt32
			rec.MaxAttempts = bth.MaxAttempts
			rec.MaxRunTime = new(bth.MaxRunTime)
			rec.EncodedPayload = &payload
			rec.Headers = hdrs
			rec.Account = &acct
			rec.UniqueKey = &key
			rec.KeyKeep = new(time.Hour)
			id := e.put(rec)

			got := e.get(id)
			if got.MaxAttempts != bth.MaxAttempts || *got.MaxRunTime != bth.MaxRunTime || got.PayloadVersion != math.MaxInt32 {
				t.Fatalf("limits altered: maxAttempts=%d maxRunTime=%v payloadVer=%d", got.MaxAttempts, got.MaxRunTime, got.PayloadVersion)
			}
			if *got.EncodedPayload != payload || !equalStringMap(got.Headers, hdrs) || *got.Account != acct || *got.UniqueKey != key {
				t.Fatalf("largest fields did not round-trip (multibyte=%v)", multibyte)
			}
			claimed := e.claimOne()
			if claimed.ID != id || *claimed.EncodedPayload != payload || !equalStringMap(claimed.Headers, hdrs) {
				t.Fatalf("claimed largest fields mismatch")
			}
			if ok, err := e.store.Ack(e.ctx, claimed.ID, claimed.Revision, true, true, nil); err != nil || !ok {
				t.Fatalf("Ack largest: %v %v", ok, err)
			}
		}

		// Awkward texts across payloads, headers, keys, progress, steps, failures, queues, types, runners, schedules.
		awkward := []string{
			"plain",
			"PLAIN",
			"smile \U0001F600 family \U0001F468\u200D\U0001F469\u200D\U0001F467",
			"café 日本語 العربية Да",
			`double " single ' back` + "` tick",
			`back\slash \n \\ \" \u0041 end\`,
			"colon:colon::k:1:",
			"line1\nline2\r\nline3\ttab\t",
			"%", "_", "%_%", `{"a":1,"b":[true,null,"x"]}`,
			" leading", "trailing ", "'; DROP TABLE x; --",
			"%s %d ${x} {{x}} @NAME@ KEYS[1] <b>&amp;</b>",
		}
		at := spi.TruncateMillis(e.now())
		for _, text := range awkward {
			rec := e.newTask()
			rec.Account = &text
			rec.Headers = map[string]string{text: text}
			rec.UniqueKey = &text
			rec.RetryPolicy = &text
			rec.ScheduleID = &text
			rec.EncodedPayload = &text
			id := e.put(rec)
			got := e.get(id)
			if *got.Account != text || got.Headers[text] != text || *got.UniqueKey != text || *got.RetryPolicy != text || *got.ScheduleID != text || *got.EncodedPayload != text {
				t.Fatalf("awkward text %q did not round-trip on task", text)
			}
			byKey, err := e.store.TaskByKey(e.ctx, text)
			if err != nil || byKey == nil || byKey.ID != id {
				t.Fatalf("TaskByKey(%q) = (%v, %v)", text, byKey, err)
			}
			c := e.claimOne()
			if ok, err := e.store.Progress(e.ctx, c.ID, c.Revision, &text); err != nil || !ok {
				t.Fatalf("Progress(%q): %v %v", text, ok, err)
			}
			steps := map[string]spi.StepResult{text: {At: at, Result: &text}, "empty": {At: at, Result: nil}}
			if ok, err := e.store.SaveSteps(e.ctx, c.ID, c.Revision, steps); err != nil || !ok {
				t.Fatalf("SaveSteps(%q): %v %v", text, ok, err)
			}
			fi := spi.FailureInfo{Attempt: 1, At: &at, Type: &text, Message: &text, Stack: &text}
			if out, err := e.store.Fail(e.ctx, c.ID, c.Revision, fi, nil, true, nil); err != nil || out != spi.FailDead {
				t.Fatalf("Fail(%q): %v %v", text, out, err)
			}
			final := e.get(c.ID)
			if *final.Progress != text || !equalStepMap(final.Steps, steps) || !equalFailureSlice(final.Failures, []spi.FailureInfo{fi}) {
				t.Fatalf("awkward run fields failed for %q", text)
			}
			qid, err := e.store.QueueID(e.ctx, text)
			if err != nil {
				t.Fatalf("QueueID(%q): %v", text, err)
			}
			tid, err := e.store.TypeID(e.ctx, text)
			if err != nil {
				t.Fatalf("TypeID(%q): %v", text, err)
			}
			if qid2, _ := e.store.QueueID(e.ctx, text); qid2 != qid {
				t.Fatalf("QueueID(%q) not stable", text)
			}
			if tid2, _ := e.store.TypeID(e.ctx, text); tid2 != tid {
				t.Fatalf("TypeID(%q) not stable", text)
			}
		}
	})
}

func (e *storeEnv) acceptedRunnerOps(id int64, revision int, scheduleID *string) []string {
	e.t.Helper()
	var accepted []string
	far := spi.TruncateMillis(e.now().Add(5000 * time.Second))
	pause := func() *spi.ScheduleEffect {
		if scheduleID == nil {
			return nil
		}
		return spi.PauseEffect(*scheduleID, id)
	}
	var rearm *spi.ScheduleEffect
	if scheduleID != nil {
		rearm = spi.RearmEffect(*scheduleID, id, far)
	}
	if st, err := e.store.Renew(e.ctx, []spi.LeaseRef{{ID: id, Revision: revision}}, contractLease); err != nil {
		e.t.Fatalf("Renew: %v", err)
	} else if len(st) > 0 && st[0].Owned {
		accepted = append(accepted, "Renew")
	}
	if ok, err := e.store.Ack(e.ctx, id, revision, true, true, rearm); err != nil {
		e.t.Fatalf("Ack: %v", err)
	} else if ok {
		accepted = append(accepted, "Ack")
	}
	if out, err := e.store.Fail(e.ctx, id, revision, e.failure(1), nil, true, pause()); err != nil {
		e.t.Fatalf("Fail: %v", err)
	} else if out != spi.FailLost {
		accepted = append(accepted, "Fail")
	}
	if out, err := e.store.FailExpired(e.ctx, id, revision, e.failure(1), nil, true, pause()); err != nil {
		e.t.Fatalf("FailExpired: %v", err)
	} else if out != spi.FailLost {
		accepted = append(accepted, "FailExpired")
	}
	if ok, err := e.store.Reschedule(e.ctx, id, revision, far); err != nil {
		e.t.Fatalf("Reschedule: %v", err)
	} else if ok {
		accepted = append(accepted, "Reschedule")
	}
	if ok, err := e.store.Unclaim(e.ctx, id, revision); err != nil {
		e.t.Fatalf("Unclaim: %v", err)
	} else if ok {
		accepted = append(accepted, "Unclaim")
	}
	if ok, err := e.store.SaveSteps(e.ctx, id, revision, map[string]spi.StepResult{"stale": {At: spi.TruncateMillis(e.now()), Result: new("x")}}); err != nil {
		e.t.Fatalf("SaveSteps: %v", err)
	} else if ok {
		accepted = append(accepted, "SaveSteps")
	}
	if ok, err := e.store.Progress(e.ctx, id, revision, new("stale")); err != nil {
		e.t.Fatalf("Progress: %v", err)
	} else if ok {
		accepted = append(accepted, "Progress")
	}
	if ok, err := e.store.FinishCancelled(e.ctx, id, revision, new("stale"), true, pause()); err != nil {
		e.t.Fatalf("FinishCancelled: %v", err)
	} else if ok {
		accepted = append(accepted, "FinishCancelled")
	}
	if ok, err := e.store.FinishCancelledExpired(e.ctx, id, revision, new("stale"), true, pause()); err != nil {
		e.t.Fatalf("FinishCancelledExpired: %v", err)
	} else if ok {
		accepted = append(accepted, "FinishCancelledExpired")
	}
	return accepted
}

func assertWholeMillis(t *testing.T, r spi.TaskRecord, step string) {
	t.Helper()
	checks := []struct {
		name string
		val  *time.Time
	}{
		{"CreatedAt", r.CreatedAt},
		{"DueAt", r.DueAt},
		{"StateChangedAt", r.StateChangedAt},
		{"LeaseUntil", r.LeaseUntil},
		{"ClaimedAt", r.ClaimedAt},
		{"KeyUntil", r.KeyUntil},
		{"StartBy", r.StartBy},
		{"CancelRequestedAt", r.CancelRequestedAt},
	}
	for _, c := range checks {
		if c.val != nil && c.val.Nanosecond()%1_000_000 != 0 {
			t.Fatalf("%s.%s has sub-ms nanos: %v", step, c.name, *c.val)
		}
	}
}
