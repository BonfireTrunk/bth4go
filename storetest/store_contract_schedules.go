package storetest

import (
	"math"
	"slices"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

func (e *storeEnv) cronDef(id, expr string) spi.StoredSchedule {
	return spi.StoredSchedule{
		ScheduleID:     id,
		TypeID:         e.typeID,
		PayloadVersion: 1,
		QueueID:        e.queue,
		Account:        new("acme"),
		Cron:           new(expr),
		EncodedPayload: new("{}"),
		MaxAttempts:    3,
	}
}

func (e *storeEnv) fullDef(id string) spi.StoredSchedule {
	return spi.StoredSchedule{
		ScheduleID:      id,
		TypeID:          e.typeID,
		PayloadVersion:  2,
		QueueID:         e.queue,
		Account:         new("acme"),
		Zone:            new("Europe/Berlin"),
		Misfire:         new(spi.MisfireCodeCatchUp),
		CatchUpMaxFires: 5,
		FixedDelay:      new(90 * time.Second),
		OverlapSkip:     true,
		EncodedPayload:  new(`{"a":1}`),
		MaxAttempts:     4,
		MaxRunTime:      new(10 * time.Minute),
	}
}

func (e *storeEnv) allSchedules() []spi.ScheduleEntry {
	e.t.Helper()
	entries, err := e.store.Schedules(e.ctx, nil, math.MaxInt32)
	if err != nil {
		e.t.Fatalf("Schedules: %v", err)
	}
	return entries
}

func (e *storeEnv) scheduleEntry(id string) spi.ScheduleEntry {
	e.t.Helper()
	entry, err := e.store.Schedule(e.ctx, id)
	if err != nil {
		e.t.Fatalf("Schedule(%s): %v", id, err)
	}
	if entry == nil {
		e.t.Fatalf("schedule %s not found", id)
	}
	return *entry
}

func (e *storeEnv) revisionOf(id string) int64 {
	return e.scheduleEntry(id).Definition.Revision
}

func (e *storeEnv) nextFireOf(id string) time.Time {
	e.t.Helper()
	m, err := e.store.NextFireTimes(e.ctx)
	if err != nil {
		e.t.Fatalf("NextFireTimes: %v", err)
	}
	t, ok := m[id]
	if !ok {
		e.t.Fatalf("next fire for %s missing", id)
	}
	return t
}

func (e *storeEnv) pausedOf(id string) bool {
	return e.scheduleEntry(id).Definition.Paused
}

func (e *storeEnv) dueOf(id string, upTo time.Time) spi.DueSchedule {
	e.t.Helper()
	dues, err := e.store.DueSchedules(e.ctx, upTo, 100)
	if err != nil {
		e.t.Fatalf("DueSchedules: %v", err)
	}
	for _, d := range dues {
		if d.ScheduleID == id {
			return d
		}
	}
	e.t.Fatalf("schedule %s not due up to %v", id, upTo)
	return spi.DueSchedule{}
}

func (e *storeEnv) parkedFire() time.Time {
	return spi.TruncateMillis(e.now().Add(365 * 100 * 24 * time.Hour))
}

func (e *storeEnv) fixedDelayOccurrence(scheduleID string, fire time.Time) spi.TaskRecord {
	r := e.newTask()
	r.ScheduleID = new(scheduleID)
	r.DueAt = &fire
	r.State = spi.StateScheduled
	r.UniqueKey = new("sched:" + scheduleID)
	return r
}

func (e *storeEnv) committedFixedDelayOccurrence(scheduleID string) spi.TaskRecord {
	e.t.Helper()
	fire := spi.TruncateMillis(e.now().Add(time.Second))
	if _, err := e.store.PutSchedule(e.ctx, e.fullDef(scheduleID), fire, fire); err != nil {
		e.t.Fatalf("PutSchedule(%s): %v", scheduleID, err)
	}
	due := e.dueOf(scheduleID, fire)
	occ := e.fixedDelayOccurrence(scheduleID, fire)
	out, err := e.store.CommitSchedule(e.ctx, due, e.parkedFire(), occ)
	if err != nil || out != spi.CommitStored {
		e.t.Fatalf("CommitSchedule(%s) = (%v, %v)", scheduleID, out, err)
	}
	return occ
}

func (e *storeEnv) runningFixedDelayOccurrence(scheduleID string, lease time.Duration) spi.TaskRecord {
	e.t.Helper()
	occ := e.committedFixedDelayOccurrence(scheduleID)
	e.advance(2 * time.Second)
	if _, err := e.store.Promote(e.ctx, 10); err != nil {
		e.t.Fatalf("Promote: %v", err)
	}
	claimed := e.claimFull(1, lease, nil)
	if len(claimed) != 1 || claimed[0].ID != occ.ID {
		e.t.Fatalf("claimed = %+v, want %d", taskIDs(claimed), occ.ID)
	}
	return claimed[0]
}

func registerStoreScheduleTests(run func(name string, fn func(t *testing.T, e *storeEnv))) {
	run("PutScheduleChangeDetectionAndTimingRules", func(t *testing.T, e *storeEnv) {
		otherQueue, _ := e.store.QueueID(e.ctx, "sched-q2")
		otherType, _ := e.store.TypeID(e.ctx, "sched-t2")
		fire := spi.TruncateMillis(e.now().Add(60 * time.Second))

		base := spi.StoredSchedule{
			ScheduleID:      "a",
			TypeID:          e.typeID,
			PayloadVersion:  1,
			QueueID:         e.queue,
			Account:         new("acme"),
			Cron:            new("0 3 * * *"),
			Zone:            new("UTC"),
			Misfire:         new(spi.MisfireCodeSkip),
			CatchUpMaxFires: 3,
			OverlapSkip:     true,
			EncodedPayload:  new("{}"),
			MaxAttempts:     3,
			MaxRunTime:      new(5 * time.Second),
		}
		res, err := e.store.PutSchedule(e.ctx, base, fire, fire)
		if err != nil || res.Outcome != spi.PutScheduleCreated || !res.NextFireAt.Equal(fire) {
			t.Fatalf("PutSchedule create = (%+v, %v)", res, err)
		}
		// Identical put (even with paused=true) is UNCHANGED and preserves revision.
		rev0 := e.revisionOf("a")
		if res, err := e.store.PutSchedule(e.ctx, base.WithPaused(true), fire.Add(5*time.Second), fire); err != nil || res.Outcome != spi.PutScheduleUnchanged || !res.NextFireAt.Equal(fire) {
			t.Fatalf("unchanged put = (%+v, %v)", res, err)
		}
		if e.revisionOf("a") != rev0 {
			t.Fatalf("unchanged put bumped revision")
		}

		// Every single definition field change is detected and bumps revision.
		mutations := []struct {
			name   string
			mutate func(*spi.StoredSchedule)
		}{
			{"typeID", func(d *spi.StoredSchedule) { d.TypeID = otherType }},
			{"payloadVersion", func(d *spi.StoredSchedule) { d.PayloadVersion = 2 }},
			{"queueID", func(d *spi.StoredSchedule) { d.QueueID = otherQueue }},
			{"account", func(d *spi.StoredSchedule) { d.Account = nil }},
			{"cron", func(d *spi.StoredSchedule) { d.Cron = new("0 4 * * *") }},
			{"zone", func(d *spi.StoredSchedule) { d.Zone = new("Asia/Kolkata") }},
			{"misfire", func(d *spi.StoredSchedule) { d.Misfire = new(spi.MisfireCodeCatchUp) }},
			{"catchUpMaxFires", func(d *spi.StoredSchedule) { d.CatchUpMaxFires = 4 }},
			{"overlapSkip", func(d *spi.StoredSchedule) { d.OverlapSkip = false }},
			{"encodedPayload", func(d *spi.StoredSchedule) { d.EncodedPayload = nil }},
			{"maxAttempts", func(d *spi.StoredSchedule) { d.MaxAttempts = 4 }},
			{"maxRunTime", func(d *spi.StoredSchedule) { d.MaxRunTime = new(6 * time.Second) }},
			{"switchToFixedDelay", func(d *spi.StoredSchedule) { d.Cron = nil; d.FixedDelay = new(60 * time.Second) }},
		}
		for _, m := range mutations {
			variant := base.Clone()
			m.mutate(&variant)
			beforeRev := e.revisionOf("a")
			r1, err := e.store.PutSchedule(e.ctx, variant, fire, fire)
			if err != nil || r1.Outcome != spi.PutScheduleChanged {
				t.Fatalf("%s: PutSchedule = (%+v, %v), want CHANGED", m.name, r1, err)
			}
			if e.revisionOf("a") == beforeRev {
				t.Fatalf("%s: revision did not change", m.name)
			}
			if r2, err := e.store.PutSchedule(e.ctx, variant, fire, fire); err != nil || r2.Outcome != spi.PutScheduleUnchanged {
				t.Fatalf("%s repeat: (%+v, %v), want UNCHANGED", m.name, r2, err)
			}
			if r3, err := e.store.PutSchedule(e.ctx, base, fire, fire); err != nil || r3.Outcome != spi.PutScheduleChanged {
				t.Fatalf("%s restore: (%+v, %v), want CHANGED", m.name, r3, err)
			}
		}

		// keepUntil before stored fire resets fire and counts as CHANGED.
		beforeRev := e.revisionOf("a")
		if r, err := e.store.PutSchedule(e.ctx, base, fire, fire.Add(-time.Second)); err != nil || r.Outcome != spi.PutScheduleChanged || e.revisionOf("a") == beforeRev {
			t.Fatalf("keepUntil before fire: (%+v, %v)", r, err)
		}

		// Operator pause survives PutSchedule; unpause survives PutSchedule(paused=true).
		if out, err := e.store.PauseSchedule(e.ctx, "a", nil); err != nil || out != spi.ScheduleApplied {
			t.Fatalf("PauseSchedule: (%v, %v)", out, err)
		}
		if _, err := e.store.PutSchedule(e.ctx, base, fire, fire); err != nil {
			t.Fatalf("PutSchedule while paused: %v", err)
		}
		if !e.pausedOf("a") {
			t.Fatalf("operator pause lost on PutSchedule")
		}
		if out, err := e.store.ResumeSchedule(e.ctx, "a", nil, nil); err != nil || out != spi.ScheduleApplied {
			t.Fatalf("ResumeSchedule: (%v, %v)", out, err)
		}
		if _, err := e.store.PutSchedule(e.ctx, base.WithPaused(true), fire, fire); err != nil {
			t.Fatalf("PutSchedule(paused=true) after resume: %v", err)
		}
		if e.pausedOf("a") {
			t.Fatalf("operator resume overridden by PutSchedule")
		}
	})

	run("SchedulePagingCodePointOrderAndUpcoming", func(t *testing.T, e *storeEnv) {
		fire := spi.TruncateMillis(e.now().Add(600 * time.Second))
		pua := "\uE000"
		emoji := "\U0001F600"
		for _, id := range []string{emoji, "b", "A", pua, "a"} {
			if _, err := e.store.PutSchedule(e.ctx, e.cronDef(id, "0 3 * * *"), fire, fire); err != nil {
				t.Fatalf("PutSchedule(%q): %v", id, err)
			}
		}
		// Page size 2 -> code point order: A, a, b, U+E000, U+1F600.
		var seen []string
		var after *string
		for range 10 {
			page, err := e.store.Schedules(e.ctx, after, 2)
			if err != nil {
				t.Fatalf("Schedules: %v", err)
			}
			if len(page) == 0 {
				break
			}
			for _, ent := range page {
				seen = append(seen, ent.Definition.ScheduleID)
			}
			last := page[len(page)-1].Definition.ScheduleID
			after = &last
		}
		want := []string{"A", "a", "b", pua, emoji}
		if !slices.Equal(seen, want) {
			t.Fatalf("schedule code point order = %q, want %q", seen, want)
		}

		// UpcomingSchedules ordered by NextFireAt then code point, excluding paused.
		earlier := fire.Add(-10 * time.Second)
		if _, err := e.store.PutSchedule(e.ctx, e.cronDef("first", "0 3 * * *"), earlier, earlier); err != nil {
			t.Fatalf("PutSchedule(first): %v", err)
		}
		if out, err := e.store.PauseSchedule(e.ctx, "a", nil); err != nil || out != spi.ScheduleApplied {
			t.Fatalf("PauseSchedule(a): %v %v", out, err)
		}
		upcoming, err := e.store.UpcomingSchedules(e.ctx, 10)
		if err != nil {
			t.Fatalf("UpcomingSchedules: %v", err)
		}
		var upIDs []string
		for _, u := range upcoming {
			upIDs = append(upIDs, u.Definition.ScheduleID)
		}
		wantUp := []string{"first", "A", "b", pua, emoji}
		if !slices.Equal(upIDs, wantUp) {
			t.Fatalf("UpcomingSchedules = %q, want %q", upIDs, wantUp)
		}
		// Single lookup.
		if got, err := e.store.Schedule(e.ctx, "missing"); err != nil || got != nil {
			t.Fatalf("Schedule(missing) = (%v, %v)", got, err)
		}
		if got, err := e.store.Schedule(e.ctx, "first"); err != nil || got == nil || !got.NextFireAt.Equal(earlier) {
			t.Fatalf("Schedule(first) = (%+v, %v)", got, err)
		}
	})

	run("ScheduleCASMutationsTriggeredFlagAndSetNextFire", func(t *testing.T, e *storeEnv) {
		fire := spi.TruncateMillis(e.now().Add(3600 * time.Second))
		if _, err := e.store.PutSchedule(e.ctx, e.cronDef("s", "* * * * *"), fire, fire); err != nil {
			t.Fatalf("PutSchedule: %v", err)
		}
		rev := e.revisionOf("s")
		stale := rev + 1

		// Stale revision rejected on pause/resume/trigger/delete.
		if out, err := e.store.PauseSchedule(e.ctx, "s", &stale); err != nil || out != spi.ScheduleStale {
			t.Fatalf("Pause stale = (%v, %v)", out, err)
		}
		if out, err := e.store.ResumeSchedule(e.ctx, "s", &stale, nil); err != nil || out != spi.ScheduleStale {
			t.Fatalf("Resume stale = (%v, %v)", out, err)
		}
		if out, err := e.store.TriggerSchedule(e.ctx, "s", &stale, fire); err != nil || out != spi.ScheduleStale {
			t.Fatalf("Trigger stale = (%v, %v)", out, err)
		}
		if out, err := e.store.DeleteSchedule(e.ctx, "s", &stale); err != nil || out != spi.ScheduleStale {
			t.Fatalf("Delete stale = (%v, %v)", out, err)
		}
		// Missing schedule -> NOT_FOUND.
		if out, err := e.store.PauseSchedule(e.ctx, "missing", nil); err != nil || out != spi.ScheduleNotFound {
			t.Fatalf("Pause missing = (%v, %v)", out, err)
		}
		if out, err := e.store.DeleteSchedule(e.ctx, "missing", nil); err != nil || out != spi.ScheduleNotFound {
			t.Fatalf("Delete missing = (%v, %v)", out, err)
		}

		// Trigger marks due.Triggered=true and bumps revision; pause+resume without nextFire preserves mark.
		asked := spi.TruncateMillis(e.now().Add(time.Second))
		if out, err := e.store.TriggerSchedule(e.ctx, "s", &rev, asked); err != nil || out != spi.ScheduleApplied {
			t.Fatalf("Trigger: (%v, %v)", out, err)
		}
		trigRev := e.revisionOf("s")
		if trigRev == rev {
			t.Fatalf("Trigger did not bump revision")
		}
		if !e.dueOf("s", asked).Triggered {
			t.Fatalf("Triggered flag not set")
		}
		if out, err := e.store.PauseSchedule(e.ctx, "s", &trigRev); err != nil || out != spi.ScheduleApplied {
			t.Fatalf("Pause: (%v, %v)", out, err)
		}
		if e.revisionOf("s") != trigRev {
			t.Fatalf("Pause changed revision")
		}
		if out, err := e.store.ResumeSchedule(e.ctx, "s", &trigRev, nil); err != nil || out != spi.ScheduleApplied {
			t.Fatalf("Resume: (%v, %v)", out, err)
		}
		if !e.dueOf("s", asked).Triggered {
			t.Fatalf("Triggered flag lost across pause+resume")
		}

		// SetNextFire checks revision and expectedFire, keeps revision, clears Triggered.
		next := asked.Add(60 * time.Second)
		if ok, err := e.store.SetNextFire(e.ctx, "s", trigRev+1, asked, next); err != nil || ok {
			t.Fatalf("SetNextFire wrong rev: (%v, %v)", ok, err)
		}
		if ok, err := e.store.SetNextFire(e.ctx, "s", trigRev, asked.Add(time.Second), next); err != nil || ok {
			t.Fatalf("SetNextFire wrong fire: (%v, %v)", ok, err)
		}
		if ok, err := e.store.SetNextFire(e.ctx, "s", trigRev, asked, next); err != nil || !ok {
			t.Fatalf("SetNextFire: (%v, %v)", ok, err)
		}
		if e.revisionOf("s") != trigRev || e.dueOf("s", next).Triggered {
			t.Fatalf("SetNextFire did not preserve rev or clear Triggered")
		}
		if out, err := e.store.DeleteSchedule(e.ctx, "s", &trigRev); err != nil || out != spi.ScheduleApplied {
			t.Fatalf("Delete: (%v, %v)", out, err)
		}
	})

	run("CommitScheduleOverlapSkipAndConcurrency", func(t *testing.T, e *storeEnv) {
		// Concurrent CommitSchedule on same due succeeds exactly once.
		fire := spi.TruncateMillis(e.now().Add(time.Second))
		next := spi.TruncateMillis(e.now().Add(time.Hour))
		if _, err := e.store.PutSchedule(e.ctx, e.cronDef("race", "* * * * *"), fire, fire); err != nil {
			t.Fatalf("PutSchedule: %v", err)
		}
		due := e.dueOf("race", fire)
		occA := e.newTask()
		occA.DueAt = &fire
		occA.State = spi.StateScheduled
		occB := e.newTask()
		occB.DueAt = &fire
		occB.State = spi.StateScheduled

		outs, err := runConcurrently(2, func(i int) (spi.CommitOutcome, error) {
			if i == 0 {
				return e.store.CommitSchedule(e.ctx, due, next, occA)
			}
			return e.store.CommitSchedule(e.ctx, due, next, occB)
		})
		if err != nil {
			t.Fatalf("concurrent CommitSchedule: %v", err)
		}
		storedCnt := 0
		for _, o := range outs {
			if o == spi.CommitStored {
				storedCnt++
			}
		}
		if storedCnt != 1 {
			t.Fatalf("concurrent CommitSchedule outcomes = %+v, want 1 STORED", outs)
		}
		if !e.nextFireOf("race").Equal(next) {
			t.Fatalf("nextFire = %v, want %v", e.nextFireOf("race"), next)
		}

		// Occurrence with nil ScheduleID inherits the schedule's ID.
		for _, id := range []int64{occA.ID, occB.ID} {
			if rec, _ := e.store.Task(e.ctx, id); rec != nil {
				if rec.ScheduleID == nil || *rec.ScheduleID != "race" {
					t.Fatalf("inherited ScheduleID = %v, want race", rec.ScheduleID)
				}
			}
		}

		// OverlapSkip skips when unique key is held while advancing nextFireAt.
		ovDef := e.cronDef("ov", "* * * * *")
		ovDef.OverlapSkip = true
		base := spi.TruncateMillis(e.now().Add(-60 * time.Second))
		if _, err := e.store.PutSchedule(e.ctx, ovDef, base, base); err != nil {
			t.Fatalf("PutSchedule(ov): %v", err)
		}
		occ1 := withKey(e.newTask(), "sched:ov", nil)
		occ1.DueAt = &base
		occ1.State = spi.StateScheduled
		if out, err := e.store.CommitSchedule(e.ctx, e.dueOf("ov", e.now()), base.Add(time.Second), occ1); err != nil || out != spi.CommitStored {
			t.Fatalf("first ov commit = (%v, %v), want STORED", out, err)
		}
		occ2 := withKey(e.newTask(), "sched:ov", nil)
		occ2.DueAt = new(base.Add(time.Second))
		occ2.State = spi.StateScheduled
		if out, err := e.store.CommitSchedule(e.ctx, e.dueOf("ov", e.now()), base.Add(2*time.Second), occ2); err != nil || out != spi.CommitSkipped {
			t.Fatalf("overlapping ov commit = (%v, %v), want SKIPPED", out, err)
		}
		if got, _ := e.store.Task(e.ctx, occ2.ID); got != nil {
			t.Fatalf("skipped occurrence was stored")
		}
		if !e.nextFireOf("ov").Equal(base.Add(2 * time.Second)) {
			t.Fatalf("ov nextFire did not advance on SKIPPED")
		}

		// Taken occurrence ID rejects commit without advancing schedule.
		taken := e.putNew()
		occTaken := e.newTask()
		occTaken.ID = taken
		occTaken.DueAt = new(base.Add(2 * time.Second))
		if out, err := e.store.CommitSchedule(e.ctx, e.dueOf("ov", e.now()), base.Add(3*time.Second), occTaken); err != nil || out != spi.CommitNotCommitted {
			t.Fatalf("taken ID commit = (%v, %v), want NOT_COMMITTED", out, err)
		}
		if !e.nextFireOf("ov").Equal(base.Add(2 * time.Second)) {
			t.Fatalf("nextFire advanced on taken ID")
		}
	})

	run("ScheduleEffectAtomicityAcrossTransitions", func(t *testing.T, e *storeEnv) {
		// Ack re-arms fixed-delay schedule and reports IsApplied; stale occurrence ignored.
		run1 := e.runningFixedDelayOccurrence("fx-ack", contractLease)
		parked := e.nextFireOf("fx-ack")
		other := e.leased(e.newTask())
		wrongEff := spi.RearmEffect("fx-ack", other.ID, spi.TruncateMillis(e.now().Add(5000*time.Second)))
		if ok, err := e.store.Ack(e.ctx, other.ID, other.Revision, true, true, wrongEff); err != nil || !ok || wrongEff.IsApplied() {
			t.Fatalf("wrong occurrence Ack: ok=%v err=%v applied=%v", ok, err, wrongEff.IsApplied())
		}
		if !e.nextFireOf("fx-ack").Equal(parked) {
			t.Fatalf("parked fire altered by wrong occurrence")
		}
		rearmed := spi.TruncateMillis(e.now().Add(90 * time.Second))
		goodEff := spi.RearmEffect("fx-ack", run1.ID, rearmed)
		if ok, err := e.store.Ack(e.ctx, run1.ID, run1.Revision, false, false, goodEff); err != nil || !ok || !goodEff.IsApplied() {
			t.Fatalf("Ack rearm: ok=%v err=%v applied=%v", ok, err, goodEff.IsApplied())
		}
		if !e.nextFireOf("fx-ack").Equal(rearmed) {
			t.Fatalf("nextFire = %v, want %v", e.nextFireOf("fx-ack"), rearmed)
		}

		// Fail retry does NOT pause; Fail dead DOES pause.
		run2 := e.runningFixedDelayOccurrence("fx-fail", contractLease)
		pRetry := spi.PauseEffect("fx-fail", run2.ID)
		if out, err := e.store.Fail(e.ctx, run2.ID, run2.Revision, e.failure(1), new(e.now().Add(5*time.Second)), true, pRetry); err != nil || out != spi.FailRetried || pRetry.IsApplied() || e.pausedOf("fx-fail") {
			t.Fatalf("Fail retry with pause effect: out=%v err=%v applied=%v paused=%v", out, err, pRetry.IsApplied(), e.pausedOf("fx-fail"))
		}
		e.advance(6 * time.Second)
		_, _ = e.store.Promote(e.ctx, 10)
		run2b := e.claimOne()
		pDead := spi.PauseEffect("fx-fail", run2b.ID)
		if out, err := e.store.Fail(e.ctx, run2b.ID, run2b.Revision, e.failure(2), nil, true, pDead); err != nil || out != spi.FailDead || !pDead.IsApplied() || !e.pausedOf("fx-fail") {
			t.Fatalf("Fail dead with pause effect: out=%v err=%v applied=%v paused=%v", out, err, pDead.IsApplied(), e.pausedOf("fx-fail"))
		}

		// FinishCancelled, FailExpired, FinishCancelledExpired pause fixed-delay schedule.
		run3 := e.runningFixedDelayOccurrence("fx-fc", contractLease)
		pFC := spi.PauseEffect("fx-fc", run3.ID)
		if ok, err := e.store.FinishCancelled(e.ctx, run3.ID, run3.Revision, new("stop"), true, pFC); err != nil || !ok || !pFC.IsApplied() || !e.pausedOf("fx-fc") {
			t.Fatalf("FinishCancelled pause: ok=%v err=%v applied=%v", ok, err, pFC.IsApplied())
		}

		run4 := e.runningFixedDelayOccurrence("fx-fe", contractShort)
		e.advance(contractPastShort)
		pFE := spi.PauseEffect("fx-fe", run4.ID)
		if out, err := e.store.FailExpired(e.ctx, run4.ID, run4.Revision, e.failure(1), nil, true, pFE); err != nil || out != spi.FailDead || !pFE.IsApplied() || !e.pausedOf("fx-fe") {
			t.Fatalf("FailExpired pause: out=%v err=%v applied=%v", out, err, pFE.IsApplied())
		}

		run5 := e.runningFixedDelayOccurrence("fx-fce", contractShort)
		_, _ = e.store.Cancel(e.ctx, run5.ID, run5.Revision, new("stop"), nil)
		e.advance(contractPastShort)
		pFCE := spi.PauseEffect("fx-fce", run5.ID)
		if ok, err := e.store.FinishCancelledExpired(e.ctx, run5.ID, e.get(run5.ID).Revision, new("stop"), true, pFCE); err != nil || !ok || !pFCE.IsApplied() || !e.pausedOf("fx-fce") {
			t.Fatalf("FinishCancelledExpired pause: ok=%v err=%v applied=%v", ok, err, pFCE.IsApplied())
		}

		// Cancel and Delete of waiting fixed-delay occurrence pause schedule; Cancel of leased does not.
		waitC := e.committedFixedDelayOccurrence("fx-waitc")
		pWC := spi.PauseEffect("fx-waitc", waitC.ID)
		if out, err := e.store.Cancel(e.ctx, waitC.ID, e.get(waitC.ID).Revision, new("stop"), pWC); err != nil || out != spi.CancelCancelled || !pWC.IsApplied() || !e.pausedOf("fx-waitc") {
			t.Fatalf("Cancel waiting occurrence: out=%v err=%v applied=%v", out, err, pWC.IsApplied())
		}
		waitD := e.committedFixedDelayOccurrence("fx-waitd")
		pWD := spi.PauseEffect("fx-waitd", waitD.ID)
		if out, err := e.store.Delete(e.ctx, waitD.ID, e.get(waitD.ID).Revision, pWD); err != nil || out != spi.DeleteDeleted || !pWD.IsApplied() || !e.pausedOf("fx-waitd") {
			t.Fatalf("Delete waiting occurrence: out=%v err=%v applied=%v", out, err, pWD.IsApplied())
		}

		// Operator trigger forgets running occurrence so its ack does not overwrite the trigger time.
		run6 := e.runningFixedDelayOccurrence("fx-trig", contractLease)
		trigAt := spi.TruncateMillis(e.now().Add(30 * time.Second))
		if out, err := e.store.TriggerSchedule(e.ctx, "fx-trig", nil, trigAt); err != nil || out != spi.ScheduleApplied {
			t.Fatalf("Trigger: (%v, %v)", out, err)
		}
		staleRearm := spi.RearmEffect("fx-trig", run6.ID, spi.TruncateMillis(e.now().Add(90*time.Second)))
		if ok, err := e.store.Ack(e.ctx, run6.ID, run6.Revision, true, true, staleRearm); err != nil || !ok || staleRearm.IsApplied() {
			t.Fatalf("Ack after trigger: ok=%v err=%v applied=%v", ok, err, staleRearm.IsApplied())
		}
		if !e.nextFireOf("fx-trig").Equal(trigAt) {
			t.Fatalf("nextFire = %v, want %v", e.nextFireOf("fx-trig"), trigAt)
		}

		// PutSchedule recovers a parked fixed-delay schedule once its occurrence finished without rearm.
		run7 := e.runningFixedDelayOccurrence("fx-rec", contractLease)
		if ok, err := e.store.Ack(e.ctx, run7.ID, run7.Revision, false, false, nil); err != nil || !ok {
			t.Fatalf("Ack without effect: %v %v", ok, err)
		}
		recNext := spi.TruncateMillis(e.now().Add(90 * time.Second))
		if res, err := e.store.PutSchedule(e.ctx, e.fullDef("fx-rec"), recNext, recNext); err != nil || res.Outcome != spi.PutScheduleChanged || !res.NextFireAt.Equal(recNext) {
			t.Fatalf("PutSchedule recovery = (%+v, %v)", res, err)
		}
	})
}
