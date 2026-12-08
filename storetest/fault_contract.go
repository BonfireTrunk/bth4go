package storetest

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

// FaultContractConfig configures RunFaultContract against a fault-injectable store.
type FaultContractConfig struct {
	// NewFaulty creates a fresh isolated namespace with a fault-injecting store, a plain store
	// pointing at the same backing state, and the FaultController that drives cuts.
	NewFaulty func(t *testing.T, namespace string) Faulty
	// Clock returns the store's current time (defaults to time.Now().UTC()).
	Clock func() time.Time
	// Advance advances the store's clock when mutable; if nil, tests sleep briefly for short windows.
	Advance func(d time.Duration)
	// ReleasesKeysOnItsOwn skips the ReleaseKeys fault sweep when the store expires keys
	// natively without I/O (e.g. Redis HPEXPIREAT).
	ReleasesKeysOnItsOwn bool
}

func (c FaultContractConfig) now() time.Time {
	if c.Clock != nil {
		return c.Clock().UTC()
	}
	return time.Now().UTC()
}

func (c FaultContractConfig) wait(d time.Duration) {
	if c.Advance != nil {
		c.Advance(d)
		return
	}
	time.Sleep(d)
}

const maxFaultCutPoints = 10

type normalizedFailure struct {
	Attempt int
	HasAt   bool
	Type    *string
	Message *string
	Stack   *string
}

type normalizedStep struct {
	HasAt  bool
	Result *string
}

type normalizedTask struct {
	ID                   int64
	Revision             int
	QueueID              int
	TypeID               int
	PayloadVersion       int
	State                spi.TaskState
	Attempts             int
	MaxAttempts          int
	HasCreatedAt         bool
	HasDueAt             bool
	HasStateChangedAt    bool
	EncodedPayload       *string
	RunnerID             *int
	HasLeaseUntil        bool
	HasClaimedAt         bool
	Account              *string
	UniqueKey            *string
	KeyKeep              *time.Duration
	HasKeyUntil          bool
	RetryPolicy          *string
	ScheduleID           *string
	RetryOf              *int64
	Headers              map[string]string
	HasStartBy           bool
	MaxRunTime           *time.Duration
	HasCancelRequestedAt bool
	CancelReason         *string
	Progress             *string
	Steps                map[string]normalizedStep
	Failures             []normalizedFailure
}

type normalizedSchedule struct {
	ScheduleID      string
	TypeID          int
	PayloadVersion  int
	QueueID         int
	Account         *string
	Cron            *string
	Zone            *string
	Misfire         *string
	CatchUpMaxFires int
	FixedDelay      *time.Duration
	OverlapSkip     bool
	EncodedPayload  *string
	MaxAttempts     int
	MaxRunTime      *time.Duration
	Paused          bool
	HasNextFireAt   bool
}

type normalizedRunner struct {
	ID        int
	Label     string
	Running   int
	Accepting bool
	QueueIDs  []int
	TypeIDs   []int
}

type worldSnapshot struct {
	Queues       []spi.QueueInfo
	Counts       map[int]spi.StateCounts
	QueuedByType map[int]map[int]int64
	Tasks        []normalizedTask
	KeyHolders   map[string]int64
	Schedules    []normalizedSchedule
	Runners      []normalizedRunner
}

func captureWorld(t *testing.T, ctx context.Context, store spi.FullStore, knownKeys []string) worldSnapshot {
	t.Helper()
	queues, err := store.Queues(ctx)
	if err != nil {
		t.Fatalf("captureWorld Queues: %v", err)
	}
	slices.SortFunc(queues, func(a, b spi.QueueInfo) int { return a.ID - b.ID })

	counts, err := store.Counts(ctx)
	if err != nil {
		t.Fatalf("captureWorld Counts: %v", err)
	}
	if counts == nil {
		counts = map[int]spi.StateCounts{}
	}

	qbt, err := store.QueuedByType(ctx)
	if err != nil {
		t.Fatalf("captureWorld QueuedByType: %v", err)
	}
	if qbt == nil {
		qbt = map[int]map[int]int64{}
	}

	var tasks []normalizedTask
	seenTasks := make(map[int64]bool)
	keysToCheck := make(map[string]struct{}, len(knownKeys))
	for _, k := range knownKeys {
		keysToCheck[k] = struct{}{}
	}

	for _, st := range spi.AllTaskStates() {
		var cursor *string
		for {
			page, err := store.Tasks(ctx, st, nil, cursor, 100)
			if err != nil {
				t.Fatalf("captureWorld Tasks(%s): %v", st, err)
			}
			for _, rec := range page.Items {
				if seenTasks[rec.ID] {
					t.Fatalf("duplicate task %d in state %s listing", rec.ID, st)
				}
				seenTasks[rec.ID] = true
				direct, err := store.Task(ctx, rec.ID)
				if err != nil {
					t.Fatalf("captureWorld Task(%d): %v", rec.ID, err)
				}
				if direct == nil {
					t.Fatalf("listed task %d missing from Task()", rec.ID)
				}
				if direct.State != st {
					t.Fatalf("listed task %d in state %s but Task() returned %s", rec.ID, st, direct.State)
				}
				if direct.UniqueKey != nil {
					keysToCheck[*direct.UniqueKey] = struct{}{}
				}
				tasks = append(tasks, normalizeTask(*direct))
			}
			if page.Next == nil {
				break
			}
			cursor = page.Next
		}
	}
	slices.SortFunc(tasks, func(a, b normalizedTask) int {
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})

	keyHolders := make(map[string]int64)
	for k := range keysToCheck {
		h, err := store.TaskByKey(ctx, k)
		if err != nil {
			t.Fatalf("captureWorld TaskByKey(%q): %v", k, err)
		}
		if h != nil {
			keyHolders[k] = h.ID
		}
	}

	var scheds []normalizedSchedule
	var afterID *string
	for {
		items, err := store.Schedules(ctx, afterID, 100)
		if err != nil {
			t.Fatalf("captureWorld Schedules: %v", err)
		}
		for _, entry := range items {
			scheds = append(scheds, normalizeSchedule(entry.Definition, entry.NextFireAt))
		}
		if len(items) < 100 {
			break
		}
		last := items[len(items)-1].Definition.ScheduleID
		afterID = &last
	}
	slices.SortFunc(scheds, func(a, b normalizedSchedule) int {
		if a.ScheduleID < b.ScheduleID {
			return -1
		}
		if a.ScheduleID > b.ScheduleID {
			return 1
		}
		return 0
	})

	rawRunners, err := store.Runners(ctx)
	if err != nil {
		t.Fatalf("captureWorld Runners: %v", err)
	}
	runners := make([]normalizedRunner, 0, len(rawRunners))
	for _, rr := range rawRunners {
		qids := make([]int, 0, len(rr.QueueIDs))
		for id := range rr.QueueIDs {
			qids = append(qids, id)
		}
		slices.Sort(qids)
		tids := make([]int, 0, len(rr.TypeIDs))
		for id := range rr.TypeIDs {
			tids = append(tids, id)
		}
		slices.Sort(tids)
		runners = append(runners, normalizedRunner{
			ID:        rr.ID,
			Label:     rr.Label,
			Running:   rr.Running,
			Accepting: rr.Accepting,
			QueueIDs:  qids,
			TypeIDs:   tids,
		})
	}
	slices.SortFunc(runners, func(a, b normalizedRunner) int { return a.ID - b.ID })

	return worldSnapshot{
		Queues:       queues,
		Counts:       counts,
		QueuedByType: qbt,
		Tasks:        tasks,
		KeyHolders:   keyHolders,
		Schedules:    scheds,
		Runners:      runners,
	}
}

func normalizeTask(r spi.TaskRecord) normalizedTask {
	hdrs := maps.Clone(r.Headers)
	if len(hdrs) == 0 {
		hdrs = nil
	}
	var steps map[string]normalizedStep
	if len(r.Steps) > 0 {
		steps = make(map[string]normalizedStep, len(r.Steps))
		for k, v := range r.Steps {
			steps[k] = normalizedStep{HasAt: !v.At.IsZero(), Result: v.Result}
		}
	}
	var fails []normalizedFailure
	for _, f := range r.Failures {
		fails = append(fails, normalizedFailure{
			Attempt: f.Attempt,
			HasAt:   f.At != nil,
			Type:    f.Type,
			Message: f.Message,
			Stack:   f.Stack,
		})
	}
	return normalizedTask{
		ID:                   r.ID,
		Revision:             r.Revision,
		QueueID:              r.QueueID,
		TypeID:               r.TypeID,
		PayloadVersion:       r.PayloadVersion,
		State:                r.State,
		Attempts:             r.Attempts,
		MaxAttempts:          r.MaxAttempts,
		HasCreatedAt:         r.CreatedAt != nil,
		HasDueAt:             r.DueAt != nil,
		HasStateChangedAt:    r.StateChangedAt != nil,
		EncodedPayload:       r.EncodedPayload,
		RunnerID:             r.RunnerID,
		HasLeaseUntil:        r.LeaseUntil != nil,
		HasClaimedAt:         r.ClaimedAt != nil,
		Account:              r.Account,
		UniqueKey:            r.UniqueKey,
		KeyKeep:              r.KeyKeep,
		HasKeyUntil:          r.KeyUntil != nil,
		RetryPolicy:          r.RetryPolicy,
		ScheduleID:           r.ScheduleID,
		RetryOf:              r.RetryOf,
		Headers:              hdrs,
		HasStartBy:           r.StartBy != nil,
		MaxRunTime:           r.MaxRunTime,
		HasCancelRequestedAt: r.CancelRequestedAt != nil,
		CancelReason:         r.CancelReason,
		Progress:             r.Progress,
		Steps:                steps,
		Failures:             fails,
	}
}

func normalizeSchedule(s spi.StoredSchedule, nextFire time.Time) normalizedSchedule {
	return normalizedSchedule{
		ScheduleID:      s.ScheduleID,
		TypeID:          s.TypeID,
		PayloadVersion:  s.PayloadVersion,
		QueueID:         s.QueueID,
		Account:         s.Account,
		Cron:            s.Cron,
		Zone:            s.Zone,
		Misfire:         s.Misfire,
		CatchUpMaxFires: s.CatchUpMaxFires,
		FixedDelay:      s.FixedDelay,
		OverlapSkip:     s.OverlapSkip,
		EncodedPayload:  s.EncodedPayload,
		MaxAttempts:     s.MaxAttempts,
		MaxRunTime:      s.MaxRunTime,
		Paused:          s.Paused,
		HasNextFireAt:   !nextFire.IsZero(),
	}
}

func pointsToCut(total int) []int {
	if total <= 0 {
		return nil
	}
	if total <= maxFaultCutPoints {
		out := make([]int, total)
		for i := range total {
			out[i] = i + 1
		}
		return out
	}
	seen := make(map[int]struct{}, maxFaultCutPoints)
	out := make([]int, 0, maxFaultCutPoints)
	for i := range maxFaultCutPoints {
		p := 1 + i*(total-1)/(maxFaultCutPoints-1)
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			out = append(out, p)
		}
	}
	return out
}

type faultCase struct {
	keys    []string
	atomic  bool
	setup   func(t *testing.T, ctx context.Context, plain spi.FullStore)
	op      func(ctx context.Context, store spi.FullStore) error
	verify  func(t *testing.T, ctx context.Context, plain spi.FullStore)
	resend  func(ctx context.Context, store spi.FullStore) error
	advance time.Duration
}

func runFaultSweep(t *testing.T, cfg FaultContractConfig, fc faultCase) {
	t.Helper()
	ctx := context.Background()

	// Baseline run: count fault points and capture before/after snapshots.
	base := cfg.NewFaulty(t, nextNamespace("fc"))
	if err := base.Plain.Init(ctx); err != nil {
		t.Fatalf("base Init: %v", err)
	}
	if fc.setup != nil {
		fc.setup(t, ctx, base.Plain)
	}
	if fc.advance > 0 {
		cfg.wait(fc.advance)
	}
	before := captureWorld(t, ctx, base.Plain, fc.keys)

	base.Plan.Count()
	if err := fc.op(ctx, base.Store); err != nil {
		t.Fatalf("baseline op failed: %v", err)
	}
	total := base.Plan.Reached()
	base.Plan.Disarm()
	if total == 0 {
		t.Fatalf("baseline op reached 0 fault points")
	}
	after := captureWorld(t, ctx, base.Plain, fc.keys)
	if fc.verify != nil {
		fc.verify(t, ctx, base.Plain)
	}

	for _, point := range pointsToCut(total) {
		for _, mode := range []FaultCut{CutBefore, CutAfter} {
			f := cfg.NewFaulty(t, nextNamespace("fc"))
			if err := f.Plain.Init(ctx); err != nil {
				t.Fatalf("Init (cut %d %s): %v", point, mode, err)
			}
			if fc.setup != nil {
				fc.setup(t, ctx, f.Plain)
			}
			if fc.advance > 0 {
				cfg.wait(fc.advance)
			}

			f.Plan.CutAt(point, mode)
			err := fc.op(ctx, f.Store)
			fired := f.Plan.Fired()
			f.Plan.Disarm()
			if fired && err == nil {
				t.Fatalf("cut %d (%s) fired fault but op returned nil error", point, mode)
			}

			got := captureWorld(t, ctx, f.Plain, fc.keys)

			// Verify Counts match Tasks in got regardless of cut outcome.
			checkCountsMatchTasks(t, got, fmt.Sprintf("cut %d (%s)", point, mode))

			if fc.atomic {
				if !reflect.DeepEqual(got, before) && !reflect.DeepEqual(got, after) {
					t.Fatalf("non-atomic state at cut %d (%s):\n  got != before and got != after\n  got tasks=%+v\n  before tasks=%+v\n  after tasks=%+v\n  got scheds=%+v\n  before scheds=%+v\n  after scheds=%+v",
						point, mode, got.Tasks, before.Tasks, after.Tasks, got.Schedules, before.Schedules, after.Schedules)
				}
			}

			if fc.resend != nil {
				if err := fc.resend(ctx, f.Plain); err != nil {
					t.Fatalf("resend after cut %d (%s) failed: %v", point, mode, err)
				}
				settled := captureWorld(t, ctx, f.Plain, fc.keys)
				if !reflect.DeepEqual(settled, after) {
					t.Fatalf("resend after cut %d (%s) did not converge to after state:\n  settled tasks=%+v\n  after tasks=%+v",
						point, mode, settled.Tasks, after.Tasks)
				}
			}
		}
	}
}

func checkCountsMatchTasks(t *testing.T, snap worldSnapshot, label string) {
	t.Helper()
	expected := make(map[int]spi.StateCounts)
	for _, tk := range snap.Tasks {
		c := expected[tk.QueueID]
		switch tk.State {
		case spi.StateScheduled:
			c.Scheduled++
		case spi.StateQueued:
			c.Queued++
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
		expected[tk.QueueID] = c
	}
	for qid, want := range expected {
		got := snap.Counts[qid]
		if got != want {
			t.Fatalf("%s: counts mismatch for queue %d: got %+v want %+v", label, qid, got, want)
		}
	}
	for qid, got := range snap.Counts {
		if got != expected[qid] {
			t.Fatalf("%s: unexpected counts for queue %d: got %+v want %+v", label, qid, got, expected[qid])
		}
	}
}

func faultTaskRecord(id int64, qID, tID int, state spi.TaskState, now time.Time) spi.TaskRecord {
	due := now
	if state == spi.StateScheduled {
		due = now.Add(time.Hour)
	}
	return spi.TaskRecord{
		ID:             id,
		QueueID:        qID,
		TypeID:         tID,
		PayloadVersion: 1,
		State:          state,
		MaxAttempts:    3,
		CreatedAt:      &now,
		DueAt:          &due,
	}
}

// RunFaultContract sweeps cut-before and cut-after faults across every mutating store SPI call,
// verifying index/count consistency, atomicity, and idempotent recovery after mid-call failures.
func RunFaultContract(t *testing.T, cfg FaultContractConfig) {
	if cfg.NewFaulty == nil {
		t.Fatal("FaultContractConfig.NewFaulty is required")
	}

	t.Run("AllocateIDsAndRegistries", func(t *testing.T) {
		runFaultSweep(t, cfg, faultCase{
			atomic: false,
			op: func(ctx context.Context, s spi.FullStore) error {
				if _, err := s.AllocateIDs(ctx, 10); err != nil {
					return err
				}
				return nil
			},
		})
		runFaultSweep(t, cfg, faultCase{
			atomic: false,
			op: func(ctx context.Context, s spi.FullStore) error {
				qID, err := s.QueueID(ctx, "fault-q")
				if err != nil {
					return err
				}
				tID, err := s.TypeID(ctx, "fault-t")
				if err != nil {
					return err
				}
				_, err = s.AllocateRunnerID(ctx, "r-1", map[int]struct{}{qID: {}}, map[int]struct{}{tID: {}})
				return err
			},
		})
	})

	t.Run("EnqueueImmediateDelayedAndKeyed", func(t *testing.T) {
		var qID, tID int
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"fk-1"},
			atomic: true,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
				tID, _ = plain.TypeID(ctx, "t")
				_, _ = plain.AllocateIDs(ctx, 5)
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				rec := faultTaskRecord(1, qID, tID, spi.StateQueued, cfg.now())
				k := "fk-1"
				kk := time.Minute
				rec.UniqueKey = &k
				rec.KeyKeep = &kk
				_, err := s.Enqueue(ctx, rec)
				return err
			},
			resend: func(ctx context.Context, s spi.FullStore) error {
				rec := faultTaskRecord(1, qID, tID, spi.StateQueued, cfg.now())
				k := "fk-1"
				kk := time.Minute
				rec.UniqueKey = &k
				rec.KeyKeep = &kk
				_, err := s.Enqueue(ctx, rec)
				return err
			},
		})

		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
				tID, _ = plain.TypeID(ctx, "t")
				_, _ = plain.AllocateIDs(ctx, 5)
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				rec := faultTaskRecord(1, qID, tID, spi.StateScheduled, cfg.now())
				_, err := s.Enqueue(ctx, rec)
				return err
			},
			resend: func(ctx context.Context, s spi.FullStore) error {
				rec := faultTaskRecord(1, qID, tID, spi.StateScheduled, cfg.now())
				_, err := s.Enqueue(ctx, rec)
				return err
			},
		})
	})

	t.Run("EnqueueAllSmallAndBatch", func(t *testing.T) {
		var qID, tID int
		makeBatch := func(n int) []spi.TaskRecord {
			now := cfg.now()
			recs := make([]spi.TaskRecord, n)
			for i := range n {
				st := spi.StateQueued
				if i%3 == 0 {
					st = spi.StateScheduled
				}
				recs[i] = faultTaskRecord(int64(i+1), qID, tID, st, now)
				if i%4 == 0 {
					k := fmt.Sprintf("bk-%d", i)
					recs[i].UniqueKey = &k
				}
			}
			return recs
		}

		for _, size := range []int{5, 60} {
			runFaultSweep(t, cfg, faultCase{
				atomic: false,
				setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
					qID, _ = plain.QueueID(ctx, "q")
					tID, _ = plain.TypeID(ctx, "t")
					_, _ = plain.AllocateIDs(ctx, size+5)
				},
				op: func(ctx context.Context, s spi.FullStore) error {
					_, err := s.EnqueueAll(ctx, makeBatch(size))
					return err
				},
				resend: func(ctx context.Context, s spi.FullStore) error {
					_, err := s.EnqueueAll(ctx, makeBatch(size))
					return err
				},
			})
		}
	})

	t.Run("ClaimAndRenew", func(t *testing.T) {
		var qID, tID int
		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
				tID, _ = plain.TypeID(ctx, "t")
				_, _ = plain.AllocateIDs(ctx, 5)
				_, _ = plain.Enqueue(ctx, faultTaskRecord(1, qID, tID, spi.StateQueued, cfg.now()))
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.Claim(ctx, spi.ClaimRequest{
					Grants:       []spi.QueueGrant{{QueueID: qID, Share: 2, Cap: 2}},
					Count:        2,
					Lease:        time.Minute,
					RunnerID:     1,
					KnownTypeIDs: map[int]struct{}{tID: {}},
				})
				return err
			},
		})

		var claimedRev int
		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
				tID, _ = plain.TypeID(ctx, "t")
				_, _ = plain.AllocateIDs(ctx, 5)
				_, _ = plain.Enqueue(ctx, faultTaskRecord(1, qID, tID, spi.StateQueued, cfg.now()))
				cl, _ := plain.Claim(ctx, spi.ClaimRequest{
					Grants:   []spi.QueueGrant{{QueueID: qID, Share: 1, Cap: 1}},
					Count:    1,
					Lease:    time.Minute,
					RunnerID: 1,
				})
				claimedRev = cl[0].Revision
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.Renew(ctx, []spi.LeaseRef{{ID: 1, Revision: claimedRev}}, 2*time.Minute)
				return err
			},
		})
	})

	t.Run("AckAckAllFailRescheduleUnclaimStepsProgress", func(t *testing.T) {
		var qID, tID, rev int
		setupLeased := func(t *testing.T, ctx context.Context, plain spi.FullStore) {
			qID, _ = plain.QueueID(ctx, "q")
			tID, _ = plain.TypeID(ctx, "t")
			_, _ = plain.AllocateIDs(ctx, 5)
			rec := faultTaskRecord(1, qID, tID, spi.StateQueued, cfg.now())
			k := "ack-k"
			kk := time.Minute
			rec.UniqueKey = &k
			rec.KeyKeep = &kk
			_, _ = plain.Enqueue(ctx, rec)
			cl, _ := plain.Claim(ctx, spi.ClaimRequest{
				Grants:   []spi.QueueGrant{{QueueID: qID, Share: 1, Cap: 1}},
				Count:    1,
				Lease:    time.Minute,
				RunnerID: 1,
			})
			rev = cl[0].Revision
		}

		// Ack keep.
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"ack-k"},
			atomic: true,
			setup:  setupLeased,
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.Ack(ctx, 1, rev, true, false, nil)
				return err
			},
		})
		// Ack remove.
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"ack-k"},
			atomic: true,
			setup:  setupLeased,
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.Ack(ctx, 1, rev, false, false, nil)
				return err
			},
		})
		// AckAll.
		var refs []spi.LeaseRef
		runFaultSweep(t, cfg, faultCase{
			atomic: false,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
				tID, _ = plain.TypeID(ctx, "t")
				_, _ = plain.AllocateIDs(ctx, 10)
				for i := int64(1); i <= 4; i++ {
					_, _ = plain.Enqueue(ctx, faultTaskRecord(i, qID, tID, spi.StateQueued, cfg.now()))
				}
				cl, _ := plain.Claim(ctx, spi.ClaimRequest{
					Grants:   []spi.QueueGrant{{QueueID: qID, Share: 4, Cap: 4}},
					Count:    4,
					Lease:    time.Minute,
					RunnerID: 1,
				})
				refs = make([]spi.LeaseRef, len(cl))
				for i, c := range cl {
					refs[i] = spi.LeaseRef{ID: c.ID, Revision: c.Revision}
				}
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.AckAll(ctx, refs, true, false)
				return err
			},
			resend: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.AckAll(ctx, refs, true, false)
				return err
			},
		})
		// Fail retry.
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"ack-k"},
			atomic: true,
			setup:  setupLeased,
			op: func(ctx context.Context, s spi.FullStore) error {
				now := cfg.now()
				retryAt := now.Add(time.Minute)
				msg := "boom"
				_, err := s.Fail(ctx, 1, rev, spi.FailureInfo{Attempt: 1, At: &now, Message: &msg}, &retryAt, true, nil)
				return err
			},
		})
		// Fail dead.
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"ack-k"},
			atomic: true,
			setup:  setupLeased,
			op: func(ctx context.Context, s spi.FullStore) error {
				now := cfg.now()
				msg := "fatal"
				_, err := s.Fail(ctx, 1, rev, spi.FailureInfo{Attempt: 1, At: &now, Message: &msg}, nil, true, nil)
				return err
			},
		})
		// Reschedule.
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"ack-k"},
			atomic: true,
			setup:  setupLeased,
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.Reschedule(ctx, 1, rev, cfg.now().Add(time.Minute))
				return err
			},
		})
		// Unclaim.
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"ack-k"},
			atomic: true,
			setup:  setupLeased,
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.Unclaim(ctx, 1, rev)
				return err
			},
		})
		// SaveSteps.
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"ack-k"},
			atomic: true,
			setup:  setupLeased,
			op: func(ctx context.Context, s spi.FullStore) error {
				res := `"ok"`
				_, err := s.SaveSteps(ctx, 1, rev, map[string]spi.StepResult{"s1": {At: cfg.now(), Result: &res}})
				return err
			},
		})
		// Progress.
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"ack-k"},
			atomic: true,
			setup:  setupLeased,
			op: func(ctx context.Context, s spi.FullStore) error {
				p := "50%"
				_, err := s.Progress(ctx, 1, rev, &p)
				return err
			},
		})
		// FinishCancelled.
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"ack-k"},
			atomic: true,
			setup:  setupLeased,
			op: func(ctx context.Context, s spi.FullStore) error {
				r := "stopped"
				_, err := s.FinishCancelled(ctx, 1, rev, &r, false, nil)
				return err
			},
		})
	})

	t.Run("AdminCancelRetryDeletePauseAndHeartbeat", func(t *testing.T) {
		var qID, tID int
		setupQueued := func(t *testing.T, ctx context.Context, plain spi.FullStore) {
			qID, _ = plain.QueueID(ctx, "q")
			tID, _ = plain.TypeID(ctx, "t")
			_, _ = plain.AllocateIDs(ctx, 5)
			rec := faultTaskRecord(1, qID, tID, spi.StateQueued, cfg.now())
			k := "adm-k"
			rec.UniqueKey = &k
			_, _ = plain.Enqueue(ctx, rec)
		}

		// Cancel queued.
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"adm-k"},
			atomic: true,
			setup:  setupQueued,
			op: func(ctx context.Context, s spi.FullStore) error {
				r := "abort"
				_, err := s.Cancel(ctx, 1, 0, &r, nil)
				return err
			},
		})
		// Retry cancelled.
		var cancelRev int
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"adm-k"},
			atomic: true,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				setupQueued(t, ctx, plain)
				r := "abort"
				_, _ = plain.Cancel(ctx, 1, 0, &r, nil)
				tk, _ := plain.Task(ctx, 1)
				cancelRev = tk.Revision
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.Retry(ctx, 1, cancelRev)
				return err
			},
		})
		// Delete queued.
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"adm-k"},
			atomic: true,
			setup:  setupQueued,
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.Delete(ctx, 1, 0, nil)
				return err
			},
		})
		// PauseQueue.
		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				return s.PauseQueue(ctx, qID, true)
			},
		})
		// Heartbeat.
		var rID int
		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
				tID, _ = plain.TypeID(ctx, "t")
				rID, _ = plain.AllocateRunnerID(ctx, "hb", map[int]struct{}{qID: {}}, map[int]struct{}{tID: {}})
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				return s.Heartbeat(ctx, rID, "hb", map[int]struct{}{qID: {}}, map[int]struct{}{tID: {}}, 2, true)
			},
		})
	})

	t.Run("MaintenancePromoteReclaimExpirePurgeReleaseKeys", func(t *testing.T) {
		var qID, tID int
		// Promote.
		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
				tID, _ = plain.TypeID(ctx, "t")
				_, _ = plain.AllocateIDs(ctx, 5)
				rec := faultTaskRecord(1, qID, tID, spi.StateScheduled, cfg.now())
				past := cfg.now().Add(-time.Second)
				rec.DueAt = &past
				_, _ = plain.Enqueue(ctx, rec)
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.Promote(ctx, 10)
				return err
			},
		})
		// Reclaim + FailExpired.
		runFaultSweep(t, cfg, faultCase{
			atomic:  true,
			advance: 30 * time.Millisecond,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
				tID, _ = plain.TypeID(ctx, "t")
				_, _ = plain.AllocateIDs(ctx, 5)
				_, _ = plain.Enqueue(ctx, faultTaskRecord(1, qID, tID, spi.StateQueued, cfg.now()))
				_, _ = plain.Claim(ctx, spi.ClaimRequest{
					Grants:   []spi.QueueGrant{{QueueID: qID, Share: 1, Cap: 1}},
					Count:    1,
					Lease:    5 * time.Millisecond,
					RunnerID: 1,
				})
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				reclaimed, err := s.Reclaim(ctx, 10)
				if err != nil || len(reclaimed) == 0 {
					return err
				}
				now := cfg.now()
				msg := "expired"
				retryAt := now.Add(time.Minute)
				_, err = s.FailExpired(ctx, reclaimed[0].ID, reclaimed[0].Revision,
					spi.FailureInfo{Attempt: reclaimed[0].Attempts, At: &now, Message: &msg}, &retryAt, true, nil)
				return err
			},
		})
		// Expire.
		runFaultSweep(t, cfg, faultCase{
			keys:   []string{"exp-k"},
			atomic: true,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
				tID, _ = plain.TypeID(ctx, "t")
				_, _ = plain.AllocateIDs(ctx, 5)
				rec := faultTaskRecord(1, qID, tID, spi.StateQueued, cfg.now())
				past := cfg.now().Add(-time.Second)
				rec.StartBy = &past
				k := "exp-k"
				rec.UniqueKey = &k
				_, _ = plain.Enqueue(ctx, rec)
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.Expire(ctx, 10)
				return err
			},
		})
		// Purge.
		runFaultSweep(t, cfg, faultCase{
			atomic:  true,
			advance: 30 * time.Millisecond,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
				tID, _ = plain.TypeID(ctx, "t")
				_, _ = plain.AllocateIDs(ctx, 5)
				_, _ = plain.Enqueue(ctx, faultTaskRecord(1, qID, tID, spi.StateQueued, cfg.now()))
				cl, _ := plain.Claim(ctx, spi.ClaimRequest{
					Grants:   []spi.QueueGrant{{QueueID: qID, Share: 1, Cap: 1}},
					Count:    1,
					Lease:    time.Minute,
					RunnerID: 1,
				})
				_, _ = plain.Ack(ctx, cl[0].ID, cl[0].Revision, true, false, nil)
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.Purge(ctx, spi.StateSucceeded, 5*time.Millisecond, 10)
				return err
			},
		})
		// ReleaseKeys.
		if !cfg.ReleasesKeysOnItsOwn {
			runFaultSweep(t, cfg, faultCase{
				keys:    []string{"rel-k"},
				atomic:  true,
				advance: 30 * time.Millisecond,
				setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
					qID, _ = plain.QueueID(ctx, "q")
					tID, _ = plain.TypeID(ctx, "t")
					_, _ = plain.AllocateIDs(ctx, 5)
					rec := faultTaskRecord(1, qID, tID, spi.StateQueued, cfg.now())
					k := "rel-k"
					kk := 5 * time.Millisecond
					rec.UniqueKey = &k
					rec.KeyKeep = &kk
					_, _ = plain.Enqueue(ctx, rec)
					cl, _ := plain.Claim(ctx, spi.ClaimRequest{
						Grants:   []spi.QueueGrant{{QueueID: qID, Share: 1, Cap: 1}},
						Count:    1,
						Lease:    time.Minute,
						RunnerID: 1,
					})
					_, _ = plain.Ack(ctx, cl[0].ID, cl[0].Revision, true, false, nil)
				},
				op: func(ctx context.Context, s spi.FullStore) error {
					_, err := s.ReleaseKeys(ctx, 10)
					return err
				},
			})
		}
	})

	t.Run("SchedulesAndScheduleEffects", func(t *testing.T) {
		var qID, tID int
		var sRev int64
		var sEntry spi.ScheduleEntry
		var dueItem spi.DueSchedule
		cronExpr := "*/5 * * * *"
		misfire := spi.MisfireCodeFireOnceNow

		setupSchedule := func(t *testing.T, ctx context.Context, plain spi.FullStore) {
			qID, _ = plain.QueueID(ctx, "q")
			tID, _ = plain.TypeID(ctx, "t")
			_, _ = plain.AllocateIDs(ctx, 5)
			now := cfg.now()
			sched := spi.StoredSchedule{
				ScheduleID:     "fs-1",
				TypeID:         tID,
				PayloadVersion: 1,
				QueueID:        qID,
				Cron:           &cronExpr,
				Misfire:        &misfire,
				MaxAttempts:    3,
			}
			_, _ = plain.PutSchedule(ctx, sched, now.Add(-time.Second), now.Add(time.Minute))
			items, _ := plain.Schedules(ctx, nil, 10)
			sEntry = items[0]
			sRev = sEntry.Definition.Revision
			due, _ := plain.DueSchedules(ctx, now.Add(time.Second), 10)
			if len(due) > 0 {
				dueItem = due[0]
			}
		}

		// PutSchedule create.
		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
				tID, _ = plain.TypeID(ctx, "t")
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				now := cfg.now()
				sched := spi.StoredSchedule{
					ScheduleID:     "fs-new",
					TypeID:         tID,
					PayloadVersion: 1,
					QueueID:        qID,
					Cron:           &cronExpr,
					Misfire:        &misfire,
					MaxAttempts:    3,
				}
				_, err := s.PutSchedule(ctx, sched, now.Add(time.Minute), now.Add(2*time.Minute))
				return err
			},
		})
		// CommitSchedule.
		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup:  setupSchedule,
			op: func(ctx context.Context, s spi.FullStore) error {
				rec := faultTaskRecord(1, qID, tID, spi.StateQueued, cfg.now())
				sid := "fs-1"
				rec.ScheduleID = &sid
				_, err := s.CommitSchedule(ctx, dueItem, cfg.now().Add(5*time.Minute), rec)
				return err
			},
		})
		// PauseSchedule / TriggerSchedule / SetNextFire / DeleteSchedule.
		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup:  setupSchedule,
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.PauseSchedule(ctx, "fs-1", &sRev)
				return err
			},
		})
		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup:  setupSchedule,
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.TriggerSchedule(ctx, "fs-1", &sRev, cfg.now())
				return err
			},
		})
		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup:  setupSchedule,
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.SetNextFire(ctx, "fs-1", sRev, sEntry.NextFireAt, cfg.now().Add(10*time.Minute))
				return err
			},
		})
		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup:  setupSchedule,
			op: func(ctx context.Context, s spi.FullStore) error {
				_, err := s.DeleteSchedule(ctx, "fs-1", &sRev)
				return err
			},
		})
		// Ack with atomic Rearm ScheduleEffect.
		var leasedRev int
		runFaultSweep(t, cfg, faultCase{
			atomic: true,
			setup: func(t *testing.T, ctx context.Context, plain spi.FullStore) {
				qID, _ = plain.QueueID(ctx, "q")
				tID, _ = plain.TypeID(ctx, "t")
				_, _ = plain.AllocateIDs(ctx, 5)
				now := cfg.now()
				fd := time.Second
				sched := spi.StoredSchedule{
					ScheduleID:     "fd-eff",
					TypeID:         tID,
					PayloadVersion: 1,
					QueueID:        qID,
					FixedDelay:     &fd,
					MaxAttempts:    3,
				}
				if _, err := plain.PutSchedule(ctx, sched, now.Add(-time.Second), now.Add(time.Second)); err != nil {
					t.Fatalf("PutSchedule: %v", err)
				}
				due, err := plain.DueSchedules(ctx, now.Add(time.Second), 10)
				if err != nil || len(due) == 0 {
					t.Fatalf("DueSchedules: len=%d err=%v", len(due), err)
				}
				rec := faultTaskRecord(1, qID, tID, spi.StateQueued, now)
				sid := "fd-eff"
				rec.ScheduleID = &sid
				if out, err := plain.CommitSchedule(ctx, due[0], now.Add(time.Hour), rec); err != nil || out != spi.CommitStored {
					t.Fatalf("CommitSchedule: out=%v err=%v", out, err)
				}
				if _, err := plain.Promote(ctx, 10); err != nil {
					t.Fatalf("Promote: %v", err)
				}
				cl, err := plain.Claim(ctx, spi.ClaimRequest{
					Grants:   []spi.QueueGrant{{QueueID: qID, Share: 1, Cap: 1}},
					Count:    1,
					Lease:    time.Minute,
					RunnerID: 1,
				})
				if err != nil || len(cl) != 1 {
					t.Fatalf("Claim: len=%d err=%v", len(cl), err)
				}
				leasedRev = cl[0].Revision
			},
			op: func(ctx context.Context, s spi.FullStore) error {
				eff := spi.RearmEffect("fd-eff", 1, cfg.now().Add(time.Minute))
				_, err := s.Ack(ctx, 1, leasedRev, true, false, eff)
				return err
			},
		})
	})
}
