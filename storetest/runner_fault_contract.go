package storetest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"github.com/BonfireTrunk/bth4go/spi"
)

// RunnerFaultContractConfig configures RunRunnerFaultContract against a fault-injectable store.
type RunnerFaultContractConfig struct {
	// NewFaulty creates an isolated namespace with a fault-injecting store, a plain store on the
	// same backing state, and the FaultController that drives cuts/outages.
	NewFaulty func(t *testing.T, namespace string) Faulty
}

// RunRunnerFaultContract verifies BackgroundRunner and TaskClient resilience under random faults,
// renewal outages, dead runners, and lost enqueue replies/batches without silent task loss.
func RunRunnerFaultContract(t *testing.T, cfg RunnerFaultContractConfig) {
	if cfg.NewFaulty == nil {
		t.Fatal("RunnerFaultContractConfig.NewFaulty is required")
	}

	t.Run("RandomFaultsConvergeWithoutTaskLoss", func(t *testing.T) {
		testRunnerFaultRandomStorm(t, cfg, 0.04, 40)
	})
	t.Run("HeavierRandomFaultsConvergeWithoutTaskLoss", func(t *testing.T) {
		testRunnerFaultRandomStorm(t, cfg, 0.08, 80)
	})
	t.Run("RenewalOutageReclaimAndLateAckSafety", func(t *testing.T) {
		testRunnerFaultRenewalOutage(t, cfg)
	})
	t.Run("DeadRunnerTakeoverAndStaleRunnerPurge", func(t *testing.T) {
		testRunnerFaultDeadRunner(t, cfg)
	})
	t.Run("ResendAfterLostEnqueueReply", func(t *testing.T) {
		testRunnerFaultResendSingle(t, cfg, CutAfter)
	})
	t.Run("ResendAfterEnqueueNeverArrived", func(t *testing.T) {
		testRunnerFaultResendSingle(t, cfg, CutBefore)
	})
	t.Run("ResendGeneratedIDAfterLostReply", func(t *testing.T) {
		testRunnerFaultResendGeneratedID(t, cfg)
	})
	t.Run("BatchResendViaRetryRequests", func(t *testing.T) {
		testRunnerFaultBatchResend(t, cfg, 25, CutBefore)
		testRunnerFaultBatchResend(t, cfg, 25, CutAfter)
	})
	t.Run("LargeMultiChunkBatchResend", func(t *testing.T) {
		testRunnerFaultBatchResend(t, cfg, 1100, CutBefore)
		testRunnerFaultBatchResend(t, cfg, 1100, CutAfter)
	})
}

func newFaultRunner(t *testing.T, ctx context.Context, store spi.FullStore, extra ...bth.RunnerOption) *bth.BackgroundRunner {
	t.Helper()
	opts := []bth.RunnerOption{
		bth.WithQueues(testQueues()),
		bth.WithConcurrency(bth.MustFixedConcurrency(4)),
		bth.WithLeaseDuration(time.Second),
		bth.WithIdlePollInterval(25 * time.Millisecond),
		bth.WithMaintenanceCheckInterval(time.Second),
		bth.WithScheduledTaskCheckInterval(50 * time.Millisecond),
		bth.WithScheduleCheckInterval(150 * time.Millisecond),
		bth.WithPurgeInterval(time.Second),
		bth.WithShutdownTimeout(5 * time.Second),
		bth.WithRetryPolicy(fixed100ms()),
		bth.WithLogger(slog.New(slog.DiscardHandler)),
	}
	opts = append(opts, extra...)
	r, err := bth.NewRunner(ctx, store, opts...)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	t.Cleanup(func() {
		r.Stop(context.Background())
	})
	return r
}

func testRunnerFaultRandomStorm(t *testing.T, cfg RunnerFaultContractConfig, probability float64, maxFaults int) {
	ctx := context.Background()
	f := cfg.NewFaulty(t, nextNamespace("rfc"))
	plainClient, err := bth.NewClient(ctx, f.Plain,
		bth.WithClientQueues(testQueues()),
		bth.WithClientLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	plainType := bth.MustTaskType[int]("storm-plain")
	schedType := bth.MustVoidTaskType("storm-sched")

	var mu sync.Mutex
	seen := make(map[int]int)
	var schedRuns atomic.Int32

	r := newFaultRunner(t, ctx, f.Store)
	bth.MustRegister(r.Registry(), plainType, func(ctx context.Context, tc *bth.TaskContext, n int) error {
		mu.Lock()
		seen[n]++
		mu.Unlock()
		return nil
	})
	bth.MustRegisterVoid(r.Registry(), schedType, func(ctx context.Context, tc *bth.TaskContext) error {
		schedRuns.Add(1)
		return nil
	})
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Register a fixed-delay schedule and trigger it so schedule commits also experience random faults.
	def, err := bth.NewVoidFixedDelaySchedule("storm-fd", schedType, 10*time.Second)
	if err != nil {
		t.Fatalf("NewVoidFixedDelaySchedule: %v", err)
	}
	if _, err := plainClient.PutSchedule(ctx, def); err != nil {
		t.Fatalf("PutSchedule: %v", err)
	}
	page, err := plainClient.Admin().Schedules(ctx, nil, 10)
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("Schedules: %+v %v", page, err)
	}
	if _, err := plainClient.Admin().TriggerSchedule(ctx, "storm-fd", page.Items[0].Revision); err != nil {
		t.Fatalf("TriggerSchedule: %v", err)
	}

	// Arm random faults on the runner's store while enqueuing plain, delayed, and keyed tasks via plainClient.
	f.Plan.FailRandomly(uint64(maxFaults)*31+7, probability, maxFaults)

	const total = 24
	ids := make([]int64, 0, total)
	for i := range total {
		b := bth.NewRequest(plainType, i).MaxAttempts(5)
		switch i % 4 {
		case 1:
			b = b.Delay(60 * time.Millisecond)
		case 2:
			b = b.UniqueKey(fmt.Sprintf("storm-k-%d", i))
		}
		res, err := plainClient.Enqueue(ctx, b.MustBuild())
		if err != nil {
			t.Fatalf("Enqueue %d: %v", i, err)
		}
		ids = append(ids, res.ID)
		if i%4 == 2 {
			// Duplicate keyed enqueue must not create an extra task.
			dup, err := plainClient.Enqueue(ctx, bth.NewRequest(plainType, i).UniqueKey(fmt.Sprintf("storm-k-%d", i)).MustBuild())
			if err != nil {
				t.Fatalf("dup Enqueue %d: %v", i, err)
			}
			if !dup.Duplicate || dup.ID != res.ID {
				t.Fatalf("expected dup for key %d, got %+v", i, dup)
			}
		}
	}

	// Wait until enough faults have hit or all work finishes under the storm, then disarm for convergence.
	waitUntil(t, 15*time.Second, "faults injected or tasks finished", func() bool {
		if f.Plan.Faults() >= maxFaults/2 {
			return true
		}
		mu.Lock()
		n := len(seen)
		mu.Unlock()
		return n == total && schedRuns.Load() >= 1
	})
	f.Plan.Disarm()

	waitUntil(t, 20*time.Second, "all storm tasks succeeded", func() bool {
		for _, id := range ids {
			v, err := plainClient.Admin().Task(ctx, id)
			if err != nil || v == nil || v.State() != bth.StateSucceeded {
				return false
			}
		}
		return schedRuns.Load() >= 1
	})
	mu.Lock()
	defer mu.Unlock()
	for i := range total {
		if seen[i] < 1 {
			t.Fatalf("task %d never ran under random faults", i)
		}
	}
}

func testRunnerFaultRenewalOutage(t *testing.T, cfg RunnerFaultContractConfig) {
	ctx := context.Background()
	f := cfg.NewFaulty(t, nextNamespace("rfc_renew"))

	// Wrap f.Plain with a FaultyStore that cuts ONLY Renew calls while letting other ops succeed,
	// so the runner fails to renew its lease, maintenance reclaims it, and attempt 2 succeeds.
	var cutRenew atomic.Bool
	renewFaultStore := NewFaultyStoreWithDecision(f.Plain, func(method string) FaultCut {
		if method == "Renew" && cutRenew.Load() {
			return CutBefore
		}
		return CutNone
	})

	tt := bth.MustVoidTaskType("renew-outage")
	attempt1Entered := make(chan struct{})
	releaseAttempt1 := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releaseAttempt1:
		default:
			close(releaseAttempt1)
		}
	})
	var attempts atomic.Int32

	r := newFaultRunner(t, ctx, renewFaultStore, bth.WithLeaseDuration(time.Second))
	bth.MustRegisterVoid(r.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		if attempts.Add(1) == 1 {
			close(attempt1Entered)
			<-releaseAttempt1
			return nil
		}
		return nil
	})
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	res, err := r.Client().Enqueue(ctx, bth.NewVoidRequest(tt).MaxAttempts(3).MustBuild())
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	awaitChan(t, attempt1Entered, 10*time.Second, "attempt 1 entered")
	cutRenew.Store(true)

	// Lease expires (1s), maintenance reclaims it and schedules retry, attempt 2 runs and succeeds.
	waitForState(t, r.Admin(), res.ID, bth.StateSucceeded, 15*time.Second)
	if attempts.Load() < 2 {
		t.Fatalf("expected attempt 2 to succeed after renewal outage, got %d attempts", attempts.Load())
	}

	// Now let stalled attempt 1 finish and try a late Ack; task must remain SUCCEEDED with revision unchanged.
	beforeLateAck, _ := f.Plain.Task(ctx, res.ID)
	close(releaseAttempt1)
	time.Sleep(150 * time.Millisecond)
	afterLateAck, _ := f.Plain.Task(ctx, res.ID)
	if afterLateAck == nil || afterLateAck.State != spi.StateSucceeded || afterLateAck.Revision != beforeLateAck.Revision {
		t.Fatalf("late ack mutated completed task: before=%+v after=%+v", beforeLateAck, afterLateAck)
	}
}

func testRunnerFaultDeadRunner(t *testing.T, cfg RunnerFaultContractConfig) {
	ctx := context.Background()
	f := cfg.NewFaulty(t, nextNamespace("rfc_dead"))

	tt := bth.MustVoidTaskType("takeover")
	entered := make(chan struct{})
	hold := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-hold:
		default:
			close(hold)
		}
	})

	// Runner 1 uses fault-injectable store; once it claims the task, cut its store connection completely.
	r1 := newFaultRunner(t, ctx, f.Store,
		bth.WithRunnerLabel("dying-runner"),
		bth.WithLeaseDuration(time.Second),
		bth.WithShutdownTimeout(300*time.Millisecond),
	)
	bth.MustRegisterVoid(r1.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		close(entered)
		<-hold
		return nil
	})
	if err := r1.Start(ctx); err != nil {
		t.Fatalf("r1 Start: %v", err)
	}
	r1ID := r1.RunnerID()

	plainClient, err := bth.NewClient(ctx, f.Plain,
		bth.WithClientQueues(testQueues()),
		bth.WithClientLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	res, err := plainClient.Enqueue(ctx, bth.NewVoidRequest(tt).MaxAttempts(3).MustBuild())
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	awaitChan(t, entered, 10*time.Second, "r1 claimed task")

	// Simulate runner 1 losing all connectivity to the store.
	f.Plan.Down()

	// Runner 2 connects cleanly to the same backing store, reclaims the expired task, and purges stale runner 1.
	var r2Ran atomic.Bool
	r2 := newFaultRunner(t, ctx, f.Plain,
		bth.WithRunnerLabel("survivor-runner"),
		bth.WithLeaseDuration(time.Second),
		bth.WithRunnerStaleTimeout(3*time.Second),
	)
	bth.MustRegisterVoid(r2.Registry(), tt, func(ctx context.Context, tc *bth.TaskContext) error {
		r2Ran.Store(true)
		return nil
	})
	if err := r2.Start(ctx); err != nil {
		t.Fatalf("r2 Start: %v", err)
	}

	waitForState(t, r2.Admin(), res.ID, bth.StateSucceeded, 15*time.Second)
	if !r2Ran.Load() {
		t.Fatal("runner 2 did not execute reclaimed task")
	}

	waitUntil(t, 15*time.Second, "stale runner 1 purged", func() bool {
		runners, err := r2.Admin().Runners(ctx)
		if err != nil {
			return false
		}
		for _, rv := range runners {
			if rv.ID == r1ID {
				return false
			}
		}
		return true
	})
	close(hold)
}

func testRunnerFaultResendSingle(t *testing.T, cfg RunnerFaultContractConfig, mode FaultCut) {
	ctx := context.Background()
	f := cfg.NewFaulty(t, nextNamespace("rfc_resend"))
	tt := bth.MustTaskType[samplePayload]("resend-one")

	var nextCut atomic.Int32
	store := NewFaultyStoreWithDecision(f.Store, func(method string) FaultCut {
		if method != "Enqueue" && method != "EnqueueAll" {
			return CutNone
		}
		return FaultCut(nextCut.Swap(int32(CutNone)))
	})
	client, err := bth.NewClient(ctx, store,
		bth.WithClientQueues(testQueues()),
		bth.WithClientLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	id, err := client.NextID(ctx)
	if err != nil {
		t.Fatalf("NextID: %v", err)
	}
	req := bth.NewRequest(tt, samplePayload{Who: "safe", Count: 1}).ID(id).MustBuild()

	nextCut.Store(int32(mode))
	_, err = client.Enqueue(ctx, req)
	if err == nil {
		t.Fatalf("expected enqueue error on %s cut", mode)
	}
	var ef *bth.EnqueueFailedError
	if !errors.As(err, &ef) {
		t.Fatalf("expected *EnqueueFailedError, got %T: %v", err, err)
	}
	gotID, ok := ef.ID()
	if !ok || gotID != id {
		t.Fatalf("EnqueueFailedError.ID()=(%d, %v) want (%d, true)", gotID, ok, id)
	}
	stored, err := f.Plain.Task(ctx, id)
	if err != nil {
		t.Fatalf("Task(%d): %v", id, err)
	}
	if mode == CutAfter && stored == nil {
		t.Fatalf("CutAfter expected task %d stored on server", id)
	}
	if mode == CutBefore && stored != nil {
		t.Fatalf("CutBefore expected nothing stored, got %+v", stored)
	}

	// Resend with the same caller ID succeeds identically whether the first call wrote or not.
	res, err := client.Enqueue(ctx, req)
	if err != nil {
		t.Fatalf("resend Enqueue: %v", err)
	}
	if res.Duplicate || res.ID != id {
		t.Fatalf("resend result=%+v want ID=%d", res, id)
	}
	if mode == CutAfter && res.Created {
		t.Fatalf("CutAfter resend should report Created=false, got %+v", res)
	}
	if mode == CutBefore && !res.Created {
		t.Fatalf("CutBefore resend should report Created=true, got %+v", res)
	}
}

func testRunnerFaultResendGeneratedID(t *testing.T, cfg RunnerFaultContractConfig) {
	ctx := context.Background()
	f := cfg.NewFaulty(t, nextNamespace("rfc_gen"))
	tt := bth.MustTaskType[samplePayload]("resend-gen")

	var nextCut atomic.Int32
	store := NewFaultyStoreWithDecision(f.Store, func(method string) FaultCut {
		if method != "Enqueue" && method != "EnqueueAll" {
			return CutNone
		}
		return FaultCut(nextCut.Swap(int32(CutNone)))
	})
	client, err := bth.NewClient(ctx, store,
		bth.WithClientQueues(testQueues()),
		bth.WithClientLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	req := bth.NewRequest(tt, samplePayload{Who: "gen-retry", Count: 5}).MustBuild()
	nextCut.Store(int32(CutAfter))
	_, err = client.Enqueue(ctx, req)
	if err == nil {
		t.Fatal("expected error on CutAfter")
	}
	var ef *bth.EnqueueFailedError
	if !errors.As(err, &ef) {
		t.Fatalf("expected *EnqueueFailedError, got %T: %v", err, err)
	}
	genID, ok := ef.ID()
	if !ok || genID <= 0 {
		t.Fatalf("expected generated ID on EnqueueFailedError, got (%d, %v)", genID, ok)
	}

	retryReq, err := req.WithID(genID)
	if err != nil {
		t.Fatalf("WithID: %v", err)
	}
	res, err := client.Enqueue(ctx, retryReq)
	if err != nil {
		t.Fatalf("resend generated ID: %v", err)
	}
	if res.ID != genID || res.Created {
		t.Fatalf("expected idempotent match ID=%d Created=false, got %+v", genID, res)
	}
}

func testRunnerFaultBatchResend(t *testing.T, cfg RunnerFaultContractConfig, count int, mode FaultCut) {
	ctx := context.Background()
	f := cfg.NewFaulty(t, nextNamespace("rfc_batch"))
	tt := bth.MustTaskType[int]("batch-item")

	// For multi-chunk batches (>500), cut on the 2nd EnqueueAll call so chunk 1 settles and chunk 2 fails.
	targetCall := int32(1)
	if count > 500 {
		targetCall = 2
	}
	var calls atomic.Int32
	store := NewFaultyStoreWithDecision(f.Store, func(method string) FaultCut {
		if method != "EnqueueAll" {
			return CutNone
		}
		if calls.Add(1) == targetCall {
			return mode
		}
		return CutNone
	})
	client, err := bth.NewClient(ctx, store,
		bth.WithClientQueues(testQueues()),
		bth.WithClientIDBlockSize(2000),
		bth.WithClientLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	reqs := make([]*bth.TaskRequest, count)
	for i := range count {
		reqs[i] = bth.NewRequest(tt, i).MustBuild()
	}

	_, err = client.EnqueueAll(ctx, reqs)
	if err == nil {
		t.Fatalf("expected EnqueueAll error on call %d (%s)", targetCall, mode)
	}
	var ef *bth.EnqueueFailedError
	if !errors.As(err, &ef) {
		t.Fatalf("expected *EnqueueFailedError, got %T: %v", err, err)
	}
	if count > 500 && len(ef.Settled()) != 500 {
		t.Fatalf("expected 500 settled from chunk 1, got %d", len(ef.Settled()))
	}
	retryReqs, err := ef.RetryRequests(reqs)
	if err != nil {
		t.Fatalf("RetryRequests: %v", err)
	}
	settled := ef.Settled()
	rest, err := client.EnqueueAll(ctx, retryReqs)
	if err != nil {
		t.Fatalf("retry EnqueueAll: %v", err)
	}

	all := append(settled, rest...)
	if len(all) != count {
		t.Fatalf("combined results len=%d want %d", len(all), count)
	}
	distinct := make(map[int64]struct{}, count)
	var created int
	for _, r := range all {
		if r.Duplicate || r.ID <= 0 {
			t.Fatalf("unexpected batch result: %+v", r)
		}
		distinct[r.ID] = struct{}{}
		if r.Created {
			created++
		}
	}
	if len(distinct) != count {
		t.Fatalf("expected %d distinct task IDs, got %d", count, len(distinct))
	}
	wantCreated := count
	if mode == CutAfter {
		if count > 500 {
			wantCreated = count - 500
		} else {
			wantCreated = 0
		}
	}
	if created != wantCreated {
		t.Fatalf("created count=%d want %d (count=%d mode=%s)", created, wantCreated, count, mode)
	}

	counts, err := f.Plain.Counts(ctx)
	if err != nil {
		t.Fatalf("Counts: %v", err)
	}
	var totalQueued int64
	for _, sc := range counts {
		totalQueued += sc.Queued
	}
	if totalQueued != int64(count) {
		t.Fatalf("store queued count=%d want %d", totalQueued, count)
	}
}
