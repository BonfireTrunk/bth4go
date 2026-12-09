package storetest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"github.com/BonfireTrunk/bth4go/spi"
)

// RunnerContractConfig supplies a fresh store factory for end-to-end BackgroundRunner tests.
type RunnerContractConfig struct {
	// NewStore creates a store backed by an isolated namespace using real wall-clock time.
	NewStore func(t *testing.T, namespace string) spi.FullStore
}

type runnerEnv struct {
	t       *testing.T
	ctx     context.Context
	store   spi.FullStore
	runners []*bth.BackgroundRunner
}

func newRunnerEnv(t *testing.T, cfg RunnerContractConfig) *runnerEnv {
	t.Helper()
	ns := nextNamespace("rc")
	store := cfg.NewStore(t, ns)
	env := &runnerEnv{
		t:     t,
		ctx:   context.Background(),
		store: store,
	}
	t.Cleanup(func() {
		for _, r := range env.runners {
			r.Stop(context.Background())
		}
	})
	return env
}

func testQueues() bth.Queues {
	return bth.MustQueues("Q:DEF", "Q:LOW", "Q:MED", "Q:HIGH")
}

func fixed100ms() bth.RetryPolicy {
	p, err := bth.FixedRetry(100 * time.Millisecond)
	if err != nil {
		panic(err)
	}
	return p
}

func (e *runnerEnv) newRunner(extra ...bth.RunnerOption) *bth.BackgroundRunner {
	e.t.Helper()
	opts := []bth.RunnerOption{
		bth.WithQueues(testQueues()),
		bth.WithConcurrency(bth.MustFixedConcurrency(8)),
		bth.WithLeaseDuration(time.Second),
		bth.WithIdlePollInterval(20 * time.Millisecond),
		bth.WithMaintenanceCheckInterval(time.Second),
		bth.WithScheduledTaskCheckInterval(50 * time.Millisecond),
		bth.WithScheduleCheckInterval(200 * time.Millisecond),
		bth.WithPurgeInterval(time.Second),
		bth.WithShutdownTimeout(5 * time.Second),
		bth.WithRetryPolicy(fixed100ms()),
		bth.WithLogger(slog.New(slog.DiscardHandler)),
	}
	opts = append(opts, extra...)
	r, err := bth.NewRunner(e.ctx, e.store, opts...)
	if err != nil {
		e.t.Fatalf("NewRunner: %v", err)
	}
	e.runners = append(e.runners, r)
	return r
}

func (e *runnerEnv) newClient(extra ...bth.ClientOption) *bth.TaskClient {
	e.t.Helper()
	opts := []bth.ClientOption{
		bth.WithClientQueues(testQueues()),
		bth.WithClientLogger(slog.New(slog.DiscardHandler)),
	}
	opts = append(opts, extra...)
	c, err := bth.NewClient(e.ctx, e.store, opts...)
	if err != nil {
		e.t.Fatalf("NewClient: %v", err)
	}
	return c
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, desc)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func waitForState(t *testing.T, admin bth.AdminOps, id int64, want bth.TaskState, timeout time.Duration) *bth.TaskView {
	t.Helper()
	var got *bth.TaskView
	waitUntil(t, timeout, fmt.Sprintf("task %d state=%s", id, want), func() bool {
		v, err := admin.Task(context.Background(), id)
		if err != nil || v == nil {
			return false
		}
		got = v
		return v.State() == want
	})
	return got
}

func awaitChan(t *testing.T, ch <-chan struct{}, timeout time.Duration, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("timed out after %s waiting for %s", timeout, desc)
	}
}

// RunRunnerContract runs the end-to-end BackgroundRunner, TaskClient, and AdminOps conformance suite.
func RunRunnerContract(t *testing.T, cfg RunnerContractConfig) {
	if cfg.NewStore == nil {
		t.Fatal("RunnerContractConfig.NewStore is required")
	}

	t.Run("TypedPayloadAndLeasedState", func(t *testing.T) {
		testRunnerTypedPayloadAndLeasedState(t, cfg)
	})
	t.Run("VoidTask", func(t *testing.T) {
		testRunnerVoidTask(t, cfg)
	})
	t.Run("SucceededPayloadClearedOrKept", func(t *testing.T) {
		testRunnerSucceededPayloadRetention(t, cfg)
	})
	t.Run("ZeroSucceededRetentionDropsImmediately", func(t *testing.T) {
		testRunnerZeroSucceededRetention(t, cfg)
	})
	t.Run("CallerIDResendAndMismatchDetection", func(t *testing.T) {
		testRunnerCallerIDResend(t, cfg)
	})
	t.Run("GeneratedIDCollisionAbandonsBlock", func(t *testing.T) {
		testRunnerGeneratedIDCollision(t, cfg)
	})
	t.Run("RetriesBackoffAndDeadLettering", func(t *testing.T) {
		testRunnerRetriesAndDeadLettering(t, cfg)
	})
	t.Run("NullCharacterCleaningAndStepLimits", func(t *testing.T) {
		testRunnerNullCharsAndStepLimits(t, cfg)
	})
	t.Run("UnrecoverableAndRescheduleSignals", func(t *testing.T) {
		testRunnerUnrecoverableAndReschedule(t, cfg)
	})
	t.Run("DurableStepsAndProgress", func(t *testing.T) {
		testRunnerStepsAndProgress(t, cfg)
	})
	t.Run("UniqueKeyDedupAndDelayedScheduling", func(t *testing.T) {
		testRunnerUniqueKeyAndDelay(t, cfg)
	})
	t.Run("QuietResumeDrainStopAndHealth", func(t *testing.T) {
		testRunnerLifecycleAndHealth(t, cfg)
	})
	t.Run("UnregisteredTypeAndFrozenRegistry", func(t *testing.T) {
		testRunnerUnregisteredTypeAndFrozenRegistry(t, cfg)
	})
	t.Run("TwoRunnersNeverDoubleRun", func(t *testing.T) {
		testRunnerTwoRunners(t, cfg)
	})
	t.Run("CancellationCooperativeQueuedAndRetry", func(t *testing.T) {
		testRunnerCancellation(t, cfg)
	})
	t.Run("MaxRunTimeCancelContextAndAbandonedAttempt", func(t *testing.T) {
		testRunnerMaxRunTimeAndCancelContext(t, cfg)
	})
	t.Run("LostLeaseCancelContextAndNonOptIn", func(t *testing.T) {
		testRunnerLostLease(t, cfg)
	})
	t.Run("StartByExpiryAndLongDelayClamp", func(t *testing.T) {
		testRunnerStartByAndDelayClamp(t, cfg)
	})
	t.Run("NamedRetryPolicyAndUnknownFallback", func(t *testing.T) {
		testRunnerNamedRetryPolicy(t, cfg)
	})
	t.Run("QueuePauseAndWeightedPolicies", func(t *testing.T) {
		testRunnerQueuePauseAndPolicies(t, cfg)
	})
	t.Run("FixedDelayScheduleLifecycle", func(t *testing.T) {
		testRunnerFixedDelaySchedule(t, cfg)
	})
	t.Run("CronMisfireAndOverlapPolicies", func(t *testing.T) {
		testRunnerCronMisfireAndOverlap(t, cfg)
	})
	t.Run("ScheduleAdminPauseResumeTriggerDelete", func(t *testing.T) {
		testRunnerScheduleAdminOps(t, cfg)
	})
}

type samplePayload struct {
	Who   string `json:"who"`
	Count int    `json:"count"`
}

func testRunnerTypedPayloadAndLeasedState(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustTaskType[samplePayload]("greet")
	entered := make(chan struct{})
	release := make(chan struct{})
	var seenPayload atomic.Value
	var seenHeaders atomic.Value

	r := env.newRunner()
	bth.MustRegister(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext, p samplePayload) error {
		seenPayload.Store(p)
		seenHeaders.Store(tc.Headers())
		close(entered)
		<-release
		return nil
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	req := bth.NewRequest(tt, samplePayload{Who: "world", Count: 7}).
		Queue("Q:HIGH").
		Account("acct-42").
		Header("trace", "xyz").
		MustBuild()
	res, err := r.Client().Enqueue(env.ctx, req)
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if res.Duplicate || !res.Created || res.ID <= 0 {
		t.Fatalf("unexpected EnqueueResult: %+v", res)
	}

	awaitChan(t, entered, 10*time.Second, "processor entry")
	leased, err := r.Admin().Task(env.ctx, res.ID)
	if err != nil || leased == nil {
		t.Fatalf("Task while leased: %v, %v", leased, err)
	}
	if leased.State() != bth.StateLeased || leased.Attempts() != 1 || leased.Queue() != "Q:HIGH" || leased.TypeName() != "greet" {
		t.Fatalf("unexpected leased view: %+v", leased)
	}
	if leased.RunnerID() == nil || *leased.RunnerID() != r.RunnerID() {
		t.Fatalf("leased RunnerID=%v want %d", leased.RunnerID(), r.RunnerID())
	}
	if leased.Account() == nil || *leased.Account() != "acct-42" {
		t.Fatalf("leased Account=%v", leased.Account())
	}

	close(release)
	done := waitForState(t, r.Admin(), res.ID, bth.StateSucceeded, 10*time.Second)
	if done.Attempts() != 1 {
		t.Fatalf("done attempts=%d", done.Attempts())
	}
	if p := seenPayload.Load().(samplePayload); p != (samplePayload{Who: "world", Count: 7}) {
		t.Fatalf("payload=%+v", p)
	}
	if hdrs := seenHeaders.Load().(map[string]string); hdrs["trace"] != "xyz" {
		t.Fatalf("headers=%v", hdrs)
	}
}

func testRunnerVoidTask(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustVoidTaskType("ping")
	var ran atomic.Bool

	r := env.newRunner()
	bth.MustRegisterVoid(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		ran.Store(true)
		return nil
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	res, err := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).MustBuild())
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	waitForState(t, r.Admin(), res.ID, bth.StateSucceeded, 10*time.Second)
	if !ran.Load() {
		t.Fatal("void task did not run")
	}
}

func testRunnerSucceededPayloadRetention(t *testing.T, cfg RunnerContractConfig) {
	tt := bth.MustTaskType[samplePayload]("payload-check")

	// Default: clear payload on succeed.
	{
		env := newRunnerEnv(t, cfg)
		r := env.newRunner()
		bth.MustRegister(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext, p samplePayload) error { return nil })
		if err := r.Start(env.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		res, err := r.Client().Enqueue(env.ctx, bth.NewRequest(tt, samplePayload{Who: "clear", Count: 1}).MustBuild())
		if err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		v := waitForState(t, r.Admin(), res.ID, bth.StateSucceeded, 10*time.Second)
		if v.EncodedPayload() != nil {
			t.Fatalf("expected nil payload when keepSucceededPayload=false, got %q", *v.EncodedPayload())
		}
	}

	// Keep payload on succeed.
	{
		env := newRunnerEnv(t, cfg)
		r := env.newRunner(bth.WithKeepSucceededPayload(true))
		bth.MustRegister(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext, p samplePayload) error { return nil })
		if err := r.Start(env.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		res, err := r.Client().Enqueue(env.ctx, bth.NewRequest(tt, samplePayload{Who: "keep", Count: 2}).MustBuild())
		if err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		v := waitForState(t, r.Admin(), res.ID, bth.StateSucceeded, 10*time.Second)
		if v.EncodedPayload() == nil || !strings.Contains(*v.EncodedPayload(), "keep") {
			t.Fatalf("expected payload kept, got %v", v.EncodedPayload())
		}
	}
}

func testRunnerZeroSucceededRetention(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustVoidTaskType("ephemeral")
	done := make(chan struct{})

	r := env.newRunner(bth.WithSucceededRetention(0))
	bth.MustRegisterVoid(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		close(done)
		return nil
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	res, err := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).MustBuild())
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	awaitChan(t, done, 10*time.Second, "ephemeral run")
	waitUntil(t, 10*time.Second, "ephemeral task removed", func() bool {
		v, err := r.Admin().Task(env.ctx, res.ID)
		return err == nil && v == nil
	})
}

func testRunnerCallerIDResend(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	c := env.newClient()
	tt := bth.MustTaskType[samplePayload]("idem")

	// Unallocated caller ID is rejected.
	if _, err := c.Enqueue(env.ctx, bth.NewRequest(tt, samplePayload{Who: "bad"}).ID(999999).MustBuild()); !errors.Is(err, bth.ErrValidation) {
		t.Fatalf("unallocated caller ID: got %v, want ErrValidation", err)
	}

	id, err := c.NextID(env.ctx)
	if err != nil {
		t.Fatalf("NextID: %v", err)
	}
	req := bth.NewRequest(tt, samplePayload{Who: "alice", Count: 1}).UniqueKey("k-idem").ID(id).MustBuild()
	r1, err := c.Enqueue(env.ctx, req)
	if err != nil || !r1.Created || r1.Duplicate || r1.ID != id {
		t.Fatalf("first enqueue: res=%+v err=%v", r1, err)
	}

	// Exact resend returns same ID, Created=false.
	r2, err := c.Enqueue(env.ctx, req)
	if err != nil || r2.Created || r2.Duplicate || r2.ID != id {
		t.Fatalf("exact resend: res=%+v err=%v", r2, err)
	}

	// Different payload with same ID fails with ErrIDReused.
	diff := bth.NewRequest(tt, samplePayload{Who: "bob", Count: 2}).UniqueKey("k-idem").ID(id).MustBuild()
	if _, err := c.Enqueue(env.ctx, diff); !errors.Is(err, bth.ErrIDReused) {
		t.Fatalf("different payload resend: got %v, want ErrIDReused", err)
	}

	// After task is cancelled and retried (releasing uniqueKey on the original), resending the original ID still succeeds.
	v, err := c.Task(env.ctx, id)
	if err != nil || v == nil {
		t.Fatalf("Task(%d): %v, %v", id, v, err)
	}
	if _, err := c.Admin().Cancel(env.ctx, id, v.Revision(), "cancel before retry"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	v, _ = c.Task(env.ctx, id)
	if _, err := c.Admin().Retry(env.ctx, id, v.Revision()); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	r3, err := c.Enqueue(env.ctx, req)
	if err != nil || r3.Created || r3.ID != id {
		t.Fatalf("resend after retry: res=%+v err=%v", r3, err)
	}
}

func testRunnerGeneratedIDCollision(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	c := env.newClient(bth.WithClientIDBlockSize(10))
	tt := bth.MustVoidTaskType("collide")

	// Force block reservation by allocating one task, then directly occupy the next ID in the store.
	first, err := c.Enqueue(env.ctx, bth.NewVoidRequest(tt).MustBuild())
	if err != nil {
		t.Fatalf("first enqueue: %v", err)
	}
	qID, err := env.store.QueueID(env.ctx, "Q:DEF")
	if err != nil {
		t.Fatalf("QueueID: %v", err)
	}
	tID, err := env.store.TypeID(env.ctx, "collide")
	if err != nil {
		t.Fatalf("TypeID: %v", err)
	}
	now := time.Now().UTC()
	rec := spi.TaskRecord{
		ID:             first.ID + 1,
		QueueID:        qID,
		TypeID:         tID,
		PayloadVersion: 1,
		State:          bth.StateQueued,
		MaxAttempts:    1,
		CreatedAt:      &now,
		DueAt:          &now,
	}
	if _, err := env.store.Enqueue(env.ctx, rec); err != nil {
		t.Fatalf("direct store Enqueue: %v", err)
	}

	// Client's next generated ID collides with first.ID+1, so it abandons the block and allocates a fresh ID.
	second, err := c.Enqueue(env.ctx, bth.NewVoidRequest(tt).MustBuild())
	if err != nil {
		t.Fatalf("second enqueue after collision: %v", err)
	}
	if second.ID <= first.ID+1 {
		t.Fatalf("expected second ID > %d after block abandon, got %d", first.ID+1, second.ID)
	}
}

func testRunnerRetriesAndDeadLettering(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustVoidTaskType("flaky")

	var mu sync.Mutex
	var events []bth.TaskEvent
	obs := bth.TaskObserverFunc(func(ev bth.TaskEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	})

	var attempts atomic.Int32
	r := env.newRunner(bth.WithObserver(obs))
	bth.MustRegisterVoid(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		n := attempts.Add(1)
		if n < 3 {
			return fmt.Errorf("transient boom %d", n)
		}
		return nil
	})
	alwaysFail := bth.MustVoidTaskType("always-fail")
	bth.MustRegisterVoid(r.Registry(), alwaysFail, func(ctx context.Context, tc *bth.TaskContext) error {
		return fmt.Errorf("attempt %d failed", tc.AttemptNumber())
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	res, err := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).MaxAttempts(5).MustBuild())
	if err != nil {
		t.Fatalf("Enqueue flaky: %v", err)
	}
	v := waitForState(t, r.Admin(), res.ID, bth.StateSucceeded, 10*time.Second)
	if v.Attempts() != 3 || len(v.Failures()) != 2 {
		t.Fatalf("flaky task attempts=%d failures=%d", v.Attempts(), len(v.Failures()))
	}

	deadRes, err := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(alwaysFail).MaxAttempts(2).MustBuild())
	if err != nil {
		t.Fatalf("Enqueue alwaysFail: %v", err)
	}
	dv := waitForState(t, r.Admin(), deadRes.ID, bth.StateDead, 10*time.Second)
	if dv.Attempts() != 2 || len(dv.Failures()) != 2 {
		t.Fatalf("dead task attempts=%d failures=%d", dv.Attempts(), len(dv.Failures()))
	}

	waitUntil(t, 5*time.Second, "observer events", func() bool {
		mu.Lock()
		defer mu.Unlock()
		var sawRetrying, sawSucceeded, sawDied bool
		for _, ev := range events {
			switch e := ev.(type) {
			case bth.EventRetrying:
				if e.Task.ID() == res.ID && e.Outcome == bth.OutcomeApplied {
					sawRetrying = true
				}
			case bth.EventSucceeded:
				if e.Task.ID() == res.ID && e.Outcome == bth.OutcomeApplied {
					sawSucceeded = true
				}
			case bth.EventDied:
				if e.Task.ID() == deadRes.ID && e.Outcome == bth.OutcomeApplied {
					sawDied = true
				}
			}
		}
		return sawRetrying && sawSucceeded && sawDied
	})
}

func testRunnerNullCharsAndStepLimits(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	nulTask := bth.MustVoidTaskType("nul-text")
	badStepName := bth.MustVoidTaskType("bad-step-name")
	bigStep := bth.MustVoidTaskType("big-step")

	var stepNameErr atomic.Value
	r := env.newRunner()
	bth.MustRegisterVoid(r.Registry(), nulTask, func(ctx context.Context, tc *bth.TaskContext) error {
		if err := tc.Progress(ctx, "hi\x00there"); err != nil {
			return err
		}
		if _, err := bth.Step(ctx, tc, "s1", func(ctx context.Context) (string, error) {
			return "val\x00ok", nil
		}); err != nil {
			return err
		}
		return bth.Unrecoverable("fail\x00msg")
	})
	bth.MustRegisterVoid(r.Registry(), badStepName, func(ctx context.Context, tc *bth.TaskContext) error {
		err := tc.StepRun(ctx, "bad\x00name", func(ctx context.Context) error { return nil })
		stepNameErr.Store(err)
		return nil
	})
	bth.MustRegisterVoid(r.Registry(), bigStep, func(ctx context.Context, tc *bth.TaskContext) error {
		_, err := bth.Step(ctx, tc, "huge", func(ctx context.Context) (string, error) {
			return strings.Repeat("x", 9000), nil
		})
		return err
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	r1, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(nulTask).MaxAttempts(3).MustBuild())
	v1 := waitForState(t, r.Admin(), r1.ID, bth.StateDead, 10*time.Second)
	if v1.Progress() == nil || strings.Contains(*v1.Progress(), "\x00") || !strings.Contains(*v1.Progress(), "\uFFFD") {
		t.Fatalf("progress NUL not replaced: %v", v1.Progress())
	}
	if sr, ok := v1.Steps()["s1"]; !ok || sr.Result == nil || strings.Contains(*sr.Result, "\x00") {
		t.Fatalf("step result NUL not cleaned: %+v", sr)
	}
	if v1.LastFailure() == nil || v1.LastFailure().Message == nil || strings.Contains(*v1.LastFailure().Message, "\x00") {
		t.Fatalf("failure message NUL not cleaned: %+v", v1.LastFailure())
	}

	r2, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(badStepName).MustBuild())
	waitForState(t, r.Admin(), r2.ID, bth.StateSucceeded, 10*time.Second)
	if err, _ := stepNameErr.Load().(error); !errors.Is(err, bth.ErrValidation) {
		t.Fatalf("step name with NUL: got %v, want ErrValidation", err)
	}

	r3, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(bigStep).MaxAttempts(3).MustBuild())
	v3 := waitForState(t, r.Admin(), r3.ID, bth.StateDead, 10*time.Second)
	if v3.Attempts() != 1 {
		t.Fatalf("oversized step should end DEAD on attempt 1, got attempts=%d", v3.Attempts())
	}

	// Step with result without JSONMapper fails with ErrConfiguration.
	env2 := newRunnerEnv(t, cfg)
	noJSON := bth.MustVoidTaskType("no-json-step")
	var noJSONErr atomic.Value
	rNoJSON := env2.newRunner(bth.WithoutJSONMapper())
	bth.MustRegisterVoid(rNoJSON.Registry(), noJSON, func(ctx context.Context, tc *bth.TaskContext) error {
		_, err := bth.Step(ctx, tc, "s", func(ctx context.Context) (string, error) { return "v", nil })
		noJSONErr.Store(err)
		return nil
	})
	if err := rNoJSON.Start(env2.ctx); err != nil {
		t.Fatalf("Start noJSON: %v", err)
	}
	r4, _ := rNoJSON.Client().Enqueue(env2.ctx, bth.NewVoidRequest(noJSON).MustBuild())
	waitForState(t, rNoJSON.Admin(), r4.ID, bth.StateSucceeded, 10*time.Second)
	if err, _ := noJSONErr.Load().(error); !errors.Is(err, bth.ErrConfiguration) {
		t.Fatalf("step without JSONMapper: got %v, want ErrConfiguration", err)
	}
}

func testRunnerUnrecoverableAndReschedule(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	unrec := bth.MustVoidTaskType("unrec")
	resched := bth.MustVoidTaskType("resched")

	var reschedRuns atomic.Int32
	r := env.newRunner()
	bth.MustRegisterVoid(r.Registry(), unrec, func(ctx context.Context, tc *bth.TaskContext) error {
		return bth.Unrecoverable("stop now")
	})
	bth.MustRegisterVoid(r.Registry(), resched, func(ctx context.Context, tc *bth.TaskContext) error {
		if reschedRuns.Add(1) < 3 {
			return bth.Reschedule(50 * time.Millisecond)
		}
		return nil
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	uRes, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(unrec).MaxAttempts(5).MustBuild())
	uv := waitForState(t, r.Admin(), uRes.ID, bth.StateDead, 10*time.Second)
	if uv.Attempts() != 1 {
		t.Fatalf("unrecoverable attempts=%d want 1", uv.Attempts())
	}

	rsRes, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(resched).MaxAttempts(1).MustBuild())
	rsv := waitForState(t, r.Admin(), rsRes.ID, bth.StateSucceeded, 10*time.Second)
	if reschedRuns.Load() != 3 || rsv.Attempts() != 1 {
		t.Fatalf("reschedule runs=%d attempts=%d want 3/1", reschedRuns.Load(), rsv.Attempts())
	}
}

func testRunnerStepsAndProgress(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustVoidTaskType("stepped")

	var step1Count, step2Count atomic.Int32
	var replayedVal atomic.Value
	progVisible := make(chan struct{})
	release := make(chan struct{})

	r := env.newRunner()
	bth.MustRegisterVoid(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		v, err := bth.Step(ctx, tc, "charge", func(ctx context.Context) (string, error) {
			step1Count.Add(1)
			return "receipt-99", nil
		})
		if err != nil {
			return err
		}
		replayedVal.Store(v)
		if tc.AttemptNumber() == 1 {
			return errors.New("crash after charge")
		}
		if err := tc.Progress(ctx, "halfway"); err != nil {
			return err
		}
		close(progVisible)
		<-release
		return tc.StepRun(ctx, "notify", func(ctx context.Context) error {
			step2Count.Add(1)
			return nil
		})
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	res, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).MaxAttempts(3).MustBuild())
	awaitChan(t, progVisible, 10*time.Second, "progress visible")
	mid, err := r.Admin().Task(env.ctx, res.ID)
	if err != nil || mid == nil || mid.Progress() == nil || *mid.Progress() != "halfway" {
		t.Fatalf("progress while running: %v, %v", mid, err)
	}
	close(release)

	done := waitForState(t, r.Admin(), res.ID, bth.StateSucceeded, 10*time.Second)
	if step1Count.Load() != 1 || step2Count.Load() != 1 {
		t.Fatalf("step1=%d step2=%d want 1/1", step1Count.Load(), step2Count.Load())
	}
	if replayedVal.Load() != "receipt-99" {
		t.Fatalf("replayedVal=%v", replayedVal.Load())
	}
	if len(done.Steps()) != 2 {
		t.Fatalf("expected 2 steps persisted, got %d", len(done.Steps()))
	}
}

func testRunnerUniqueKeyAndDelay(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustVoidTaskType("dedup-delay")
	var ran atomic.Int32
	var ranAt atomic.Int64

	r := env.newRunner()
	bth.MustRegisterVoid(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		ran.Add(1)
		ranAt.Store(time.Now().UnixNano())
		return nil
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// KeepAfterDone unique key deduplicates even after task completes.
	kRes1, err := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).
		UniqueKeyWith("keep-k", bth.MustKeepAfterDone(30*time.Second)).MustBuild())
	if err != nil || kRes1.Duplicate {
		t.Fatalf("first keyed: %+v %v", kRes1, err)
	}
	waitForState(t, r.Admin(), kRes1.ID, bth.StateSucceeded, 10*time.Second)

	kRes2, err := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).
		UniqueKeyWith("keep-k", bth.MustKeepAfterDone(30*time.Second)).MustBuild())
	if err != nil || !kRes2.Duplicate || kRes2.ID != kRes1.ID {
		t.Fatalf("expected duplicate against kept key, got %+v %v", kRes2, err)
	}

	// UntilDone releases key immediately on completion.
	uRes1, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).UniqueKey("until-k").MustBuild())
	waitForState(t, r.Admin(), uRes1.ID, bth.StateSucceeded, 10*time.Second)
	uRes2, err := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).UniqueKey("until-k").MustBuild())
	if err != nil || uRes2.Duplicate || uRes2.ID == uRes1.ID {
		t.Fatalf("expected new task after UntilDone completion, got %+v %v", uRes2, err)
	}
	waitForState(t, r.Admin(), uRes2.ID, bth.StateSucceeded, 10*time.Second)

	// Delayed task waits at least its delay before running.
	start := time.Now()
	dRes, err := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).Delay(250*time.Millisecond).MustBuild())
	if err != nil {
		t.Fatalf("Enqueue delayed: %v", err)
	}
	waitForState(t, r.Admin(), dRes.ID, bth.StateSucceeded, 10*time.Second)
	elapsed := time.Unix(0, ranAt.Load()).Sub(start)
	if elapsed < 180*time.Millisecond {
		t.Fatalf("delayed task ran too early: %s", elapsed)
	}
}

func testRunnerLifecycleAndHealth(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustVoidTaskType("slow")
	entered := make(chan struct{})
	release := make(chan struct{})
	var runs atomic.Int32

	r := env.newRunner(bth.WithRunnerLabel("test-runner-1"), bth.WithConcurrency(bth.MustFixedConcurrency(1)))
	bth.MustRegisterVoid(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		if runs.Add(1) == 1 {
			close(entered)
			<-release
		}
		return nil
	})
	if h := r.Health(); h.Status != bth.RunnerStatusNew {
		t.Fatalf("health before Start=%s want NEW", h.Status)
	}
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if h := r.Health(); h.Status != bth.RunnerStatusRunning || h.RunnerID <= 0 {
		t.Fatalf("health after Start=%+v", h)
	}

	// Runner appears in AdminOps.Runners.
	waitUntil(t, 5*time.Second, "runner visible in Runners()", func() bool {
		runners, err := r.Admin().Runners(env.ctx)
		if err != nil {
			return false
		}
		for _, rv := range runners {
			if rv.ID == r.RunnerID() && rv.Label == "test-runner-1" && rv.Accepting {
				return true
			}
		}
		return false
	})

	// Quiet stops claiming new work while running task finishes.
	first, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).MustBuild())
	awaitChan(t, entered, 10*time.Second, "first task entered")
	r.Quiet()
	if !r.IsQuiet() || r.Health().Status != bth.RunnerStatusQuiet {
		t.Fatalf("expected QUIET, got %+v", r.Health())
	}
	second, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).MustBuild())

	// Drain waits until first finishes; release first concurrently.
	drained := make(chan bool, 1)
	go func() {
		drained <- r.Drain(env.ctx, 10*time.Second)
	}()
	time.Sleep(80 * time.Millisecond)
	close(release)
	if !<-drained {
		t.Fatal("Drain returned false")
	}
	waitForState(t, r.Admin(), first.ID, bth.StateSucceeded, 10*time.Second)

	// Second task stays queued while quiet.
	v2, _ := r.Admin().Task(env.ctx, second.ID)
	if v2 == nil || v2.State() != bth.StateQueued {
		t.Fatalf("expected second task still QUEUED while quiet, got %v", v2)
	}

	// Resume claims second task.
	r.Resume()
	waitForState(t, r.Admin(), second.ID, bth.StateSucceeded, 10*time.Second)

	// Stop waits for running tasks and reports STOPPED.
	if !r.Stop(env.ctx) {
		t.Fatal("Stop returned false")
	}
	if h := r.Health(); h.Status != bth.RunnerStatusStopped {
		t.Fatalf("health after Stop=%s want STOPPED", h.Status)
	}
}

func testRunnerUnregisteredTypeAndFrozenRegistry(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	known := bth.MustVoidTaskType("known")
	unknown := bth.MustVoidTaskType("unknown")

	r := env.newRunner()
	bth.MustRegisterVoid(r.Registry(), known, func(ctx context.Context, tc *bth.TaskContext) error { return nil })
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Registering after Start is refused.
	if err := bth.RegisterVoid(r.Registry(), unknown, func(ctx context.Context, tc *bth.TaskContext) error { return nil }); !errors.Is(err, bth.ErrConfiguration) {
		t.Fatalf("register after Start: got %v, want ErrConfiguration", err)
	}

	// Task of unregistered type is never claimed by this runner.
	uRes, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(unknown).MustBuild())
	kRes, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(known).MustBuild())
	waitForState(t, r.Admin(), kRes.ID, bth.StateSucceeded, 10*time.Second)
	time.Sleep(100 * time.Millisecond)
	uv, _ := r.Admin().Task(env.ctx, uRes.ID)
	if uv == nil || uv.State() != bth.StateQueued {
		t.Fatalf("unregistered type should remain QUEUED, got %v", uv)
	}
}

func testRunnerTwoRunners(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustTaskType[int]("work-item")

	const total = 100
	counts := make([]atomic.Int32, total)
	var done atomic.Int32

	handler := func(ctx context.Context, tc *bth.TaskContext, idx int) error {
		counts[idx].Add(1)
		done.Add(1)
		return nil
	}

	r1 := env.newRunner(bth.WithConcurrency(bth.MustFixedConcurrency(4)))
	r2 := env.newRunner(bth.WithConcurrency(bth.MustFixedConcurrency(4)))
	bth.MustRegister(r1.Registry(), tt, handler)
	bth.MustRegister(r2.Registry(), tt, handler)
	if err := r1.Start(env.ctx); err != nil {
		t.Fatalf("r1 Start: %v", err)
	}
	if err := r2.Start(env.ctx); err != nil {
		t.Fatalf("r2 Start: %v", err)
	}

	reqs := make([]*bth.TaskRequest, total)
	for i := range total {
		reqs[i] = bth.NewRequest(tt, i).MustBuild()
	}
	if _, err := r1.Client().EnqueueAll(env.ctx, reqs); err != nil {
		t.Fatalf("EnqueueAll: %v", err)
	}

	waitUntil(t, 20*time.Second, "all 100 tasks executed", func() bool {
		return done.Load() == total
	})
	// Brief wait to catch any duplicate execution.
	time.Sleep(100 * time.Millisecond)
	for i := range total {
		if c := counts[i].Load(); c != 1 {
			t.Fatalf("item %d ran %d times, want 1", i, c)
		}
	}
}

func testRunnerCancellation(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	coop := bth.MustVoidTaskType("coop-cancel")
	entered := make(chan struct{})
	var runs atomic.Int32

	r := env.newRunner()
	bth.MustRegisterVoid(r.Registry(), coop, func(ctx context.Context, tc *bth.TaskContext) error {
		if runs.Add(1) == 1 {
			close(entered)
			for {
				if err := tc.CheckCancelled(); err != nil {
					return err
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
		return nil
	})

	// Immediate queued cancel before Start.
	qRes, err := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(coop).MustBuild())
	if err != nil {
		t.Fatalf("Enqueue queued: %v", err)
	}
	qv, _ := r.Admin().Task(env.ctx, qRes.ID)
	out, err := r.Admin().Cancel(env.ctx, qRes.ID, qv.Revision(), "operator abort")
	if err != nil || out != bth.CancelCancelled {
		t.Fatalf("Cancel queued: out=%v err=%v", out, err)
	}
	qv, _ = r.Admin().Task(env.ctx, qRes.ID)
	if qv.State() != bth.StateCancelled || qv.CancelReason() == nil || *qv.CancelReason() != "operator abort" {
		t.Fatalf("cancelled queued task=%+v", qv)
	}

	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Cooperative cancel while leased.
	lRes, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(coop).MustBuild())
	awaitChan(t, entered, 10*time.Second, "coop task entered")
	lv, _ := r.Admin().Task(env.ctx, lRes.ID)
	out, err = r.Admin().Cancel(env.ctx, lRes.ID, lv.Revision(), "stop please")
	if err != nil || out != bth.CancelRequested {
		t.Fatalf("Cancel leased: out=%v err=%v", out, err)
	}
	cv := waitForState(t, r.Admin(), lRes.ID, bth.StateCancelled, 10*time.Second)
	if cv.CancelReason() == nil || *cv.CancelReason() != "stop please" {
		t.Fatalf("cancel reason=%v", cv.CancelReason())
	}

	// Retry cancelled task succeeds on fresh attempt.
	rOut, err := r.Admin().Retry(env.ctx, lRes.ID, cv.Revision())
	if err != nil || rOut != bth.RetryRetried {
		t.Fatalf("Retry cancelled: out=%v err=%v", rOut, err)
	}
	waitForState(t, r.Admin(), lRes.ID, bth.StateSucceeded, 10*time.Second)
}

func testRunnerMaxRunTimeAndCancelContext(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	ctxCancel := bth.MustVoidTaskType("ctx-cancel").WithCancelContext()
	stuck := bth.MustVoidTaskType("stuck-overrun")

	var ctxErr atomic.Value
	stuckRelease := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-stuckRelease:
		default:
			close(stuckRelease)
		}
	})
	var stuckRuns atomic.Int32

	r := env.newRunner(bth.WithLeaseDuration(time.Second))
	bth.MustRegisterVoid(r.Registry(), ctxCancel, func(ctx context.Context, tc *bth.TaskContext) error {
		<-ctx.Done()
		ctxErr.Store(ctx.Err())
		return tc.CheckCancelled()
	})
	bth.MustRegisterVoid(r.Registry(), stuck, func(ctx context.Context, tc *bth.TaskContext) error {
		if stuckRuns.Add(1) == 1 {
			<-stuckRelease
			return nil
		}
		return nil
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// MaxRunTime cancels context for opt-in task type.
	res1, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(ctxCancel).MaxRunTime(150*time.Millisecond).MustBuild())
	waitForState(t, r.Admin(), res1.ID, bth.StateCancelled, 10*time.Second)
	if ctxErr.Load() == nil {
		t.Fatal("expected processor context to be cancelled on maxRunTime overrun")
	}

	// Overrunning task that ignores cancellation gets abandoned, lease expires, and second attempt succeeds.
	res2, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(stuck).MaxRunTime(150*time.Millisecond).MaxAttempts(2).MustBuild())
	waitForState(t, r.Admin(), res2.ID, bth.StateSucceeded, 15*time.Second)
	if stuckRuns.Load() < 2 {
		t.Fatalf("expected 2 runs after abandoned overrun, got %d", stuckRuns.Load())
	}
	var sawAbandoned bool
	for _, iss := range r.Issues() {
		if iss.Kind == bth.IssueAttemptAbandoned {
			sawAbandoned = true
		}
	}
	if !sawAbandoned {
		t.Fatalf("expected IssueAttemptAbandoned in issues=%+v", r.Issues())
	}
	close(stuckRelease)
}

func testRunnerLostLease(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	optIn := bth.MustVoidTaskType("lease-optin").WithCancelContext()
	nonOptIn := bth.MustVoidTaskType("lease-plain")

	optInEntered := make(chan struct{})
	var optInCtxCancelled atomic.Bool
	plainEntered := make(chan struct{})
	var plainSawLeaseLost atomic.Bool

	r := env.newRunner(bth.WithLeaseDuration(time.Second))
	bth.MustRegisterVoid(r.Registry(), optIn, func(ctx context.Context, tc *bth.TaskContext) error {
		close(optInEntered)
		<-ctx.Done()
		optInCtxCancelled.Store(true)
		return tc.CheckCancelled()
	})
	bth.MustRegisterVoid(r.Registry(), nonOptIn, func(ctx context.Context, tc *bth.TaskContext) error {
		close(plainEntered)
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if ctx.Err() != nil {
				t.Errorf("non-opt-in task had context cancelled on lost lease")
				return ctx.Err()
			}
			if err := tc.CheckCancelled(); errors.Is(err, bth.ErrLeaseLost) {
				plainSawLeaseLost.Store(true)
				return err
			}
			time.Sleep(25 * time.Millisecond)
		}
		return nil
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Simulate lease takeover directly in the store for opt-in task.
	r1, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(optIn).MustBuild())
	awaitChan(t, optInEntered, 10*time.Second, "optIn entered")
	rec1, _ := env.store.Task(env.ctx, r1.ID)
	if _, err := env.store.Ack(env.ctx, rec1.ID, rec1.Revision, true, false, nil); err != nil {
		t.Fatalf("external Ack: %v", err)
	}
	waitUntil(t, 10*time.Second, "optIn context cancelled on lost lease", optInCtxCancelled.Load)

	// Simulate lease takeover for non-opt-in task: context is NOT cancelled, CheckCancelled returns ErrLeaseLost.
	r2, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(nonOptIn).MustBuild())
	awaitChan(t, plainEntered, 10*time.Second, "plain entered")
	rec2, _ := env.store.Task(env.ctx, r2.ID)
	if _, err := env.store.Ack(env.ctx, rec2.ID, rec2.Revision, true, false, nil); err != nil {
		t.Fatalf("external Ack 2: %v", err)
	}
	waitUntil(t, 10*time.Second, "plain saw ErrLeaseLost", plainSawLeaseLost.Load)
}

func testRunnerStartByAndDelayClamp(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustVoidTaskType("expire-or-clamp")
	clampType := bth.MustVoidTaskType("clamp-resched")

	r := env.newRunner()
	bth.MustRegisterVoid(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error { return nil })
	bth.MustRegisterVoid(r.Registry(), clampType, func(ctx context.Context, tc *bth.TaskContext) error {
		return bth.Reschedule(time.Duration(math.MaxInt64))
	})

	// Enqueue task with a short startBy deadline before Start, let it pass, then start the runner so maintenance expires it.
	deadline := time.Now().UTC().Add(60 * time.Millisecond)
	expRes, err := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).StartBy(deadline).MustBuild())
	if err != nil {
		t.Fatalf("Enqueue expiring: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitForState(t, r.Admin(), expRes.ID, bth.StateExpired, 10*time.Second)

	// Reschedule delay longer than 100 years is clamped to MaxTimeFromNow and succeeds.
	cRes, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(clampType).MustBuild())
	cv := waitForState(t, r.Admin(), cRes.ID, bth.StateScheduled, 10*time.Second)
	if cv.DueAt() == nil || cv.DueAt().Before(time.Now().UTC().Add(50*365*24*time.Hour)) {
		t.Fatalf("expected clamped future dueAt, got %v", cv.DueAt())
	}
}

func testRunnerNamedRetryPolicy(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustVoidTaskType("policy-task")
	var fastCalled atomic.Bool

	fast := bth.RetryPolicyFunc(func(task bth.TaskView, err error) bth.RetryDecision {
		fastCalled.Store(true)
		return bth.RetryDead("fast policy dead")
	})

	r := env.newRunner(bth.WithNamedRetryPolicy("fast-dead", fast))
	bth.MustRegisterVoid(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		return errors.New("boom")
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Known named policy ends task DEAD immediately on attempt 1.
	res1, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).MaxAttempts(5).RetryPolicy("fast-dead").MustBuild())
	v1 := waitForState(t, r.Admin(), res1.ID, bth.StateDead, 10*time.Second)
	if !fastCalled.Load() || v1.Attempts() != 1 {
		t.Fatalf("named policy: called=%v attempts=%d", fastCalled.Load(), v1.Attempts())
	}

	// Unknown named policy falls back to default policy and records IssueRetryPolicy.
	res2, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).MaxAttempts(2).RetryPolicy("missing-policy").MustBuild())
	waitForState(t, r.Admin(), res2.ID, bth.StateDead, 10*time.Second)
	var sawIssue bool
	for _, iss := range r.Issues() {
		if iss.Kind == bth.IssueRetryPolicy {
			sawIssue = true
		}
	}
	if !sawIssue {
		t.Fatalf("expected IssueRetryPolicy for unknown policy, issues=%+v", r.Issues())
	}
}

func testRunnerQueuePauseAndPolicies(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustVoidTaskType("qwork")

	var activeLow atomic.Int32
	var maxLow atomic.Int32
	var ranHigh atomic.Int32
	var ranLow atomic.Int32

	r := env.newRunner(
		bth.WithConcurrency(bth.MustFixedConcurrency(4)),
		bth.WithQueuePolicy("Q:HIGH", bth.QueuePolicy{Weight: 4}),
		bth.WithQueuePolicy("Q:LOW", bth.QueuePolicy{Weight: 1, MaxConcurrent: 1}),
	)
	bth.MustRegisterVoid(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		if tc.Task().Queue() == "Q:LOW" {
			cur := activeLow.Add(1)
			for {
				prev := maxLow.Load()
				if cur <= prev || maxLow.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(40 * time.Millisecond)
			activeLow.Add(-1)
			ranLow.Add(1)
		} else if tc.Task().Queue() == "Q:HIGH" {
			ranHigh.Add(1)
		}
		return nil
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Pause Q:MED and verify queued task waits until unpaused.
	medRes, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).Queue("Q:MED").MustBuild())
	// Ensure queue ID is registered, then pause before runner finishes or enqueue another after pause.
	waitForState(t, r.Admin(), medRes.ID, bth.StateSucceeded, 10*time.Second)
	if err := r.Admin().PauseQueue(env.ctx, "Q:MED", true); err != nil {
		t.Fatalf("PauseQueue: %v", err)
	}
	pausedRes, _ := r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).Queue("Q:MED").MustBuild())
	time.Sleep(120 * time.Millisecond)
	pv, _ := r.Admin().Task(env.ctx, pausedRes.ID)
	if pv == nil || pv.State() != bth.StateQueued {
		t.Fatalf("expected paused queue task QUEUED, got %v", pv)
	}
	if err := r.Admin().PauseQueue(env.ctx, "Q:MED", false); err != nil {
		t.Fatalf("unpause Q:MED: %v", err)
	}
	waitForState(t, r.Admin(), pausedRes.ID, bth.StateSucceeded, 10*time.Second)

	// Verify MaxConcurrent=1 cap on Q:LOW and weighted work on Q:HIGH.
	for range 5 {
		_, _ = r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).Queue("Q:LOW").MustBuild())
		_, _ = r.Client().Enqueue(env.ctx, bth.NewVoidRequest(tt).Queue("Q:HIGH").MustBuild())
	}
	waitUntil(t, 15*time.Second, "all Q:LOW and Q:HIGH done", func() bool {
		return ranLow.Load() == 5 && ranHigh.Load() == 5
	})
	if maxLow.Load() > 1 {
		t.Fatalf("Q:LOW MaxConcurrent=1 violated: observed max=%d", maxLow.Load())
	}
}

func testRunnerFixedDelaySchedule(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	okType := bth.MustVoidTaskType("fd-ok")
	failType := bth.MustVoidTaskType("fd-fail")
	var okRuns atomic.Int32
	var failRuns atomic.Int32

	r := env.newRunner(bth.WithScheduleCheckInterval(100 * time.Millisecond))
	bth.MustRegisterVoid(r.Registry(), okType, func(ctx context.Context, tc *bth.TaskContext) error {
		okRuns.Add(1)
		return nil
	})
	bth.MustRegisterVoid(r.Registry(), failType, func(ctx context.Context, tc *bth.TaskContext) error {
		failRuns.Add(1)
		return bth.Unrecoverable("stop fixed delay")
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Fixed-delay schedule fires and rearms after each success.
	def, err := bth.NewVoidFixedDelaySchedule("fd-1", okType, time.Second)
	if err != nil {
		t.Fatalf("NewVoidFixedDelaySchedule: %v", err)
	}
	pr, err := r.Client().PutSchedule(env.ctx, def)
	if err != nil || pr.Outcome != bth.PutScheduleCreated {
		t.Fatalf("PutSchedule: %+v %v", pr, err)
	}
	// Identical PutSchedule is unchanged.
	pr2, err := r.Client().PutSchedule(env.ctx, def)
	if err != nil || pr2.Outcome != bth.PutScheduleUnchanged {
		t.Fatalf("repeat PutSchedule: %+v %v", pr2, err)
	}
	waitUntil(t, 10*time.Second, "fixed-delay runs >= 2", func() bool {
		return okRuns.Load() >= 2
	})

	// Fixed-delay schedule pauses itself when an occurrence ends DEAD.
	fdef, err := bth.NewVoidFixedDelaySchedule("fd-dead", failType, time.Second)
	if err != nil {
		t.Fatalf("NewVoidFixedDelaySchedule fail: %v", err)
	}
	if _, err := r.Client().PutSchedule(env.ctx, fdef); err != nil {
		t.Fatalf("PutSchedule fail: %v", err)
	}
	waitUntil(t, 10*time.Second, "fd-dead paused after DEAD occurrence", func() bool {
		page, err := r.Admin().Schedules(env.ctx, nil, 50)
		if err != nil {
			return false
		}
		for _, s := range page.Items {
			if s.ID == "fd-dead" {
				return s.Paused
			}
		}
		return false
	})
	if failRuns.Load() != 1 {
		t.Fatalf("expected 1 run before pause, got %d", failRuns.Load())
	}
}

func testRunnerCronMisfireAndOverlap(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustVoidTaskType("cron-job")
	var runs atomic.Int32
	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})

	r := env.newRunner(bth.WithScheduleCheckInterval(100 * time.Millisecond))
	bth.MustRegisterVoid(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		runs.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		return nil
	})

	// Register a cron schedule with OverlapSkip and put its nextFireAt in the past so misfire & overlap trigger cleanly.
	def, err := bth.NewVoidCronSchedule("cron-skip", tt, "* * * * *", bth.OverlapSkip)
	if err != nil {
		t.Fatalf("NewVoidCronSchedule: %v", err)
	}
	def = def.WithMisfire(bth.MustMisfireCatchUp(2))
	if _, err := r.Client().PutSchedule(env.ctx, def); err != nil {
		t.Fatalf("PutSchedule: %v", err)
	}

	// Move nextFireAt 5 minutes into the past to trigger CatchUp(2) and OverlapSkip.
	page, err := r.Admin().Schedules(env.ctx, nil, 10)
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("Schedules: %+v %v", page, err)
	}
	past := time.Now().UTC().Add(-5 * time.Minute)
	if ok, err := env.store.SetNextFire(env.ctx, "cron-skip", page.Items[0].Revision, page.Items[0].NextFireAt, past); err != nil || !ok {
		t.Fatalf("SetNextFire: ok=%v err=%v", ok, err)
	}

	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// First occurrence runs and blocks; second catch-up fire skips due to OverlapSkip and records IssueScheduleOverlap.
	awaitChan(t, entered, 10*time.Second, "first cron occurrence")
	waitUntil(t, 10*time.Second, "schedule overlap issue recorded", func() bool {
		for _, iss := range r.Issues() {
			if iss.Kind == bth.IssueScheduleOverlap {
				return true
			}
		}
		return false
	})
	close(release)
	if runs.Load() != 1 {
		t.Fatalf("OverlapSkip should allow only 1 concurrent run, got %d", runs.Load())
	}
}

func testRunnerScheduleAdminOps(t *testing.T, cfg RunnerContractConfig) {
	env := newRunnerEnv(t, cfg)
	tt := bth.MustVoidTaskType("admin-sched")
	var runs atomic.Int32

	r := env.newRunner(bth.WithScheduleCheckInterval(100 * time.Millisecond))
	bth.MustRegisterVoid(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		runs.Add(1)
		return nil
	})
	if err := r.Start(env.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	def, err := bth.NewVoidCronSchedule("cron-admin", tt, "0 0 1 1 *", bth.OverlapAllow)
	if err != nil {
		t.Fatalf("NewVoidCronSchedule: %v", err)
	}
	if _, err := r.Client().PutSchedule(env.ctx, def); err != nil {
		t.Fatalf("PutSchedule: %v", err)
	}

	page, err := r.Admin().Schedules(env.ctx, nil, 10)
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("Schedules: %+v %v", page, err)
	}
	rev := page.Items[0].Revision

	// Pause -> Resume -> Trigger -> Delete via AdminOps.
	if out, err := r.Admin().PauseSchedule(env.ctx, "cron-admin", rev, true); err != nil || out != bth.ScheduleApplied {
		t.Fatalf("PauseSchedule(true): %v %v", out, err)
	}
	page, _ = r.Admin().Schedules(env.ctx, nil, 10)
	if !page.Items[0].Paused {
		t.Fatal("expected schedule paused")
	}
	if out, err := r.Admin().PauseSchedule(env.ctx, "cron-admin", page.Items[0].Revision, false); err != nil || out != bth.ScheduleApplied {
		t.Fatalf("PauseSchedule(false): %v %v", out, err)
	}
	page, _ = r.Admin().Schedules(env.ctx, nil, 10)
	if out, err := r.Admin().TriggerSchedule(env.ctx, "cron-admin", page.Items[0].Revision); err != nil || out != bth.ScheduleApplied {
		t.Fatalf("TriggerSchedule: %v %v", out, err)
	}
	waitUntil(t, 10*time.Second, "triggered schedule ran", func() bool {
		return runs.Load() >= 1
	})

	page, _ = r.Admin().Schedules(env.ctx, nil, 10)
	if out, err := r.Admin().DeleteSchedule(env.ctx, "cron-admin", page.Items[0].Revision); err != nil || out != bth.ScheduleApplied {
		t.Fatalf("DeleteSchedule: %v %v", out, err)
	}
	page, _ = r.Admin().Schedules(env.ctx, nil, 10)
	if len(page.Items) != 0 {
		t.Fatalf("expected schedule deleted, got %d", len(page.Items))
	}
}
