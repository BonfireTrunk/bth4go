package bthotel_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"github.com/BonfireTrunk/bth4go/bthtest"
	bthotel "github.com/BonfireTrunk/bth4go/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func findInt64GaugePoint(t *testing.T, metrics map[string]metricdata.Metrics, name string, want ...attribute.KeyValue) (int64, bool) {
	t.Helper()
	m, ok := metrics[name]
	if !ok {
		return 0, false
	}
	g, ok := m.Data.(metricdata.Gauge[int64])
	if !ok {
		t.Fatalf("metric %q has data type %T, want Gauge[int64]", name, m.Data)
	}
	wantSet := attribute.NewSet(want...)
	for _, dp := range g.DataPoints {
		if dp.Attributes.Equals(&wantSet) {
			return dp.Value, true
		}
	}
	return 0, false
}

func requireInt64Gauge(t *testing.T, metrics map[string]metricdata.Metrics, name string, wantVal int64, want ...attribute.KeyValue) {
	t.Helper()
	got, ok := findInt64GaugePoint(t, metrics, name, want...)
	if !ok {
		t.Fatalf("metric %q missing point with attrs %v", name, want)
	}
	if got != wantVal {
		t.Fatalf("metric %q attrs %v = %d, want %d", name, want, got, wantVal)
	}
}

func requireFloat64Gauge(t *testing.T, metrics map[string]metricdata.Metrics, name string, wantVal float64, want ...attribute.KeyValue) {
	t.Helper()
	m, ok := metrics[name]
	if !ok {
		t.Fatalf("metric %q missing", name)
	}
	g, ok := m.Data.(metricdata.Gauge[float64])
	if !ok {
		t.Fatalf("metric %q has data type %T, want Gauge[float64]", name, m.Data)
	}
	wantSet := attribute.NewSet(want...)
	for _, dp := range g.DataPoints {
		if dp.Attributes.Equals(&wantSet) {
			if dp.Value != wantVal {
				t.Fatalf("metric %q attrs %v = %v, want %v", name, want, dp.Value, wantVal)
			}
			return
		}
	}
	t.Fatalf("metric %q missing point with attrs %v", name, want)
}

type dynamicLimitExecutor struct {
	bth.Executor
	mu       sync.Mutex
	hasLimit bool
	limit    int
}

func (e *dynamicLimitExecutor) Limit() (int, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.limit, e.hasLimit
}

func (e *dynamicLimitExecutor) SetLimit(limit int, ok bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.limit = limit
	e.hasLimit = ok
}

type fakeAdminOps struct {
	bth.AdminOps // embedded nil; only Counts is called by BindAdmin
	mu           sync.Mutex
	counts       map[string]bth.StateCounts
	countsErr    error
	calls        atomic.Int64
	onCounts     func()
}

func (a *fakeAdminOps) Counts(_ context.Context) (map[string]bth.StateCounts, error) {
	a.calls.Add(1)
	a.mu.Lock()
	err := a.countsErr
	snap := a.counts
	hook := a.onCounts
	a.mu.Unlock()
	if hook != nil {
		hook()
	}
	if err != nil {
		return nil, err
	}
	return snap, nil
}

func (a *fakeAdminOps) setCounts(m map[string]bth.StateCounts) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.counts = m
}

func (a *fakeAdminOps) setError(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.countsErr = err
}

func TestBindRunnerLifecycleRunningAndUnregister(t *testing.T) {
	store := bthtest.NewInMemoryStore()
	runner, err := bth.NewRunner(
		t.Context(),
		store,
		bth.WithConcurrency(bth.MustFixedConcurrency(7)),
		bth.WithIdlePollInterval(10*time.Millisecond),
		bth.WithShutdownTimeout(5*time.Second),
		bth.WithLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	t.Cleanup(func() {
		runner.Stop(context.Background())
	})

	started := make(chan struct{})
	release := make(chan struct{})
	var closeRelease sync.Once
	t.Cleanup(func() {
		closeRelease.Do(func() { close(release) })
	})

	taskType := bth.MustVoidTaskType("work")
	if err := bth.RegisterVoid(runner.Registry(), taskType, func(_ context.Context, _ *bth.TaskContext) error {
		close(started)
		<-release
		return nil
	}); err != nil {
		t.Fatalf("RegisterVoid: %v", err)
	}

	reader, meter := newTestMeter(t)
	reg, err := bthotel.BindRunner(meter, runner)
	if err != nil {
		t.Fatalf("BindRunner: %v", err)
	}

	// Before Start: NEW -> up=0, limit=7, running=0, abandoned=0.
	got := collectMetrics(t, reader)
	requireInt64Gauge(t, got, "bth4j.runner.up", 0)
	requireInt64Gauge(t, got, "bth4j.runner.running", 0)
	requireInt64Gauge(t, got, "bth4j.runner.abandoned", 0)
	requireInt64Gauge(t, got, "bth4j.runner.concurrency.limit", 7)

	if err := runner.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	got = collectMetrics(t, reader)
	requireInt64Gauge(t, got, "bth4j.runner.up", 1)

	if _, err := runner.Client().Enqueue(t.Context(), bth.NewVoidRequest(taskType).MustBuild()); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for task to start")
	}

	got = collectMetrics(t, reader)
	requireInt64Gauge(t, got, "bth4j.runner.running", 1)

	runner.Quiet()
	got = collectMetrics(t, reader)
	requireInt64Gauge(t, got, "bth4j.runner.up", 0)

	runner.Resume()
	got = collectMetrics(t, reader)
	requireInt64Gauge(t, got, "bth4j.runner.up", 1)

	closeRelease.Do(func() { close(release) })
	if !runner.Stop(t.Context()) {
		t.Fatalf("runner did not stop cleanly")
	}

	got = collectMetrics(t, reader)
	requireInt64Gauge(t, got, "bth4j.runner.up", 0)
	requireInt64Gauge(t, got, "bth4j.runner.running", 0)

	if err := reg.Unregister(); err != nil {
		t.Fatalf("Unregister: %v", err)
	}
	got = collectMetrics(t, reader)
	if len(got) != 0 {
		t.Fatalf("expected 0 metrics after Unregister, got %d", len(got))
	}
}

func TestBindRunnerDynamicAndOptionalConcurrencyLimit(t *testing.T) {
	baseExec, err := bth.NewFixedExecutor(4)
	if err != nil {
		t.Fatalf("NewFixedExecutor: %v", err)
	}
	exec := &dynamicLimitExecutor{Executor: baseExec}
	runner, err := bth.NewRunner(t.Context(), bthtest.NewInMemoryStore(), bth.WithExecutor(exec), bth.WithLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	t.Cleanup(func() {
		runner.Stop(context.Background())
	})

	reader, meter := newTestMeter(t)
	reg, err := bthotel.BindRunner(
		meter,
		runner,
		bthotel.WithPrefix("billing"),
		bthotel.WithAttributes(attribute.String("runner", "one")),
	)
	if err != nil {
		t.Fatalf("BindRunner: %v", err)
	}
	t.Cleanup(func() {
		_ = reg.Unregister()
	})

	got := collectMetrics(t, reader)
	if _, ok := got["billing.runner.concurrency.limit"]; ok {
		t.Fatalf("concurrency.limit should not be emitted when Limit returns ok=false")
	}
	requireInt64Gauge(t, got, "billing.runner.up", 0, attribute.String("runner", "one"))

	exec.SetLimit(8, true)
	got = collectMetrics(t, reader)
	requireInt64Gauge(t, got, "billing.runner.concurrency.limit", 8, attribute.String("runner", "one"))

	exec.SetLimit(16, true)
	got = collectMetrics(t, reader)
	requireInt64Gauge(t, got, "billing.runner.concurrency.limit", 16, attribute.String("runner", "one"))
}

func TestBindRunnerAbandonedAttempts(t *testing.T) {
	store := bthtest.NewInMemoryStore()
	runner, err := bth.NewRunner(
		t.Context(),
		store,
		bth.WithLeaseDuration(time.Second),
		bth.WithDefaultMaxRunTime(50*time.Millisecond),
		bth.WithIdlePollInterval(10*time.Millisecond),
		bth.WithShutdownTimeout(5*time.Second),
		bth.WithLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	release := make(chan struct{})
	var closeRelease sync.Once
	t.Cleanup(func() {
		closeRelease.Do(func() { close(release) })
		runner.Stop(context.Background())
	})

	taskType := bth.MustVoidTaskType("stuck")
	if err := bth.RegisterVoid(runner.Registry(), taskType, func(_ context.Context, _ *bth.TaskContext) error {
		// Deliberately ignore ctx cancellation so the runner abandons this attempt.
		<-release
		return nil
	}); err != nil {
		t.Fatalf("RegisterVoid: %v", err)
	}
	if err := runner.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	reader, meter := newTestMeter(t)
	reg, err := bthotel.BindRunner(meter, runner)
	if err != nil {
		t.Fatalf("BindRunner: %v", err)
	}
	t.Cleanup(func() { _ = reg.Unregister() })

	if _, err := runner.Client().Enqueue(t.Context(), bth.NewVoidRequest(taskType).MustBuild()); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got := collectMetrics(t, reader)
		if val, ok := findInt64GaugePoint(t, got, "bth4j.runner.abandoned"); ok && val == 1 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("bth4j.runner.abandoned never reached 1")
}

func TestBindAdminStateCountsAndDisappearedQueues(t *testing.T) {
	clock := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	admin := &fakeAdminOps{}
	admin.setCounts(map[string]bth.StateCounts{
		"emails": {Queued: 3, Scheduled: 2, Leased: 1, Succeeded: 10, Dead: 4, Cancelled: 5, Expired: 6},
	})

	reader, meter := newTestMeter(t)
	reg, err := bthotel.BindAdmin(meter, admin, bthotel.WithClock(clock), bthotel.WithCacheTTL(0))
	if err != nil {
		t.Fatalf("BindAdmin: %v", err)
	}
	t.Cleanup(func() { _ = reg.Unregister() })

	got := collectMetrics(t, reader)
	wantStates := map[string]int64{
		"queued":    3,
		"scheduled": 2,
		"leased":    1,
		"succeeded": 10,
		"dead":      4,
		"cancelled": 5,
		"expired":   6,
	}
	for state, want := range wantStates {
		requireInt64Gauge(t, got, "bth4j.tasks.state", want,
			attribute.String("queue", "emails"),
			attribute.String("state", state),
		)
	}

	// Queue disappears on next read -> every state for that queue drops to 0.
	admin.setCounts(map[string]bth.StateCounts{})
	got = collectMetrics(t, reader)
	for state := range wantStates {
		requireInt64Gauge(t, got, "bth4j.tasks.state", 0,
			attribute.String("queue", "emails"),
			attribute.String("state", state),
		)
	}
}

func TestBindAdminTTLCachingAndCountsAge(t *testing.T) {
	clock := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 5, 0, time.UTC))
	admin := &fakeAdminOps{}
	admin.setCounts(map[string]bth.StateCounts{
		"emails": {Queued: 5},
	})

	reader, meter := newTestMeter(t)
	reg, err := bthotel.BindAdmin(meter, admin, bthotel.WithClock(clock), bthotel.WithCacheTTL(15*time.Second))
	if err != nil {
		t.Fatalf("BindAdmin: %v", err)
	}
	t.Cleanup(func() { _ = reg.Unregister() })

	// First collect hits the store; age is 0 with unit "s".
	got := collectMetrics(t, reader)
	if admin.calls.Load() != 1 {
		t.Fatalf("admin.Counts calls = %d, want 1", admin.calls.Load())
	}
	if got["bth4j.runner.counts.age"].Unit != "s" {
		t.Fatalf("counts.age unit = %q, want %q", got["bth4j.runner.counts.age"].Unit, "s")
	}
	requireFloat64Gauge(t, got, "bth4j.runner.counts.age", 0)
	requireInt64Gauge(t, got, "bth4j.tasks.state", 5,
		attribute.String("queue", "emails"),
		attribute.String("state", "queued"),
	)

	// Within TTL: store is not queried again; cached counts remain and age advances.
	admin.setCounts(map[string]bth.StateCounts{
		"emails": {Queued: 9},
	})
	clock.Advance(10 * time.Second)
	got = collectMetrics(t, reader)
	if admin.calls.Load() != 1 {
		t.Fatalf("admin.Counts calls within TTL = %d, want 1", admin.calls.Load())
	}
	requireFloat64Gauge(t, got, "bth4j.runner.counts.age", 10)
	requireInt64Gauge(t, got, "bth4j.tasks.state", 5,
		attribute.String("queue", "emails"),
		attribute.String("state", "queued"),
	)

	// Once TTL elapses: store is queried again; counts refresh and age resets to 0.
	clock.Advance(5 * time.Second)
	got = collectMetrics(t, reader)
	if admin.calls.Load() != 2 {
		t.Fatalf("admin.Counts calls after TTL = %d, want 2", admin.calls.Load())
	}
	requireFloat64Gauge(t, got, "bth4j.runner.counts.age", 0)
	requireInt64Gauge(t, got, "bth4j.tasks.state", 9,
		attribute.String("queue", "emails"),
		attribute.String("state", "queued"),
	)
}

func TestBindAdminCountsFailureRetainsLastValuesAndGrowsAge(t *testing.T) {
	clock := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	admin := &fakeAdminOps{}
	admin.setCounts(map[string]bth.StateCounts{
		"q": {Queued: 5},
	})

	reader, meter := newTestMeter(t)
	reg, err := bthotel.BindAdmin(meter, admin, bthotel.WithClock(clock), bthotel.WithCacheTTL(30*time.Second))
	if err != nil {
		t.Fatalf("BindAdmin: %v", err)
	}
	t.Cleanup(func() { _ = reg.Unregister() })

	got := collectMetrics(t, reader)
	requireInt64Gauge(t, got, "bth4j.tasks.state", 5, attribute.String("queue", "q"), attribute.String("state", "queued"))
	requireFloat64Gauge(t, got, "bth4j.runner.counts.age", 0)

	// Two failing refreshes keep the last values and grow counts.age.
	admin.setError(errors.New("store down"))
	clock.Advance(30 * time.Second)
	got = collectMetrics(t, reader)
	requireInt64Gauge(t, got, "bth4j.tasks.state", 5, attribute.String("queue", "q"), attribute.String("state", "queued"))
	requireFloat64Gauge(t, got, "bth4j.runner.counts.age", 30)

	clock.Advance(30 * time.Second)
	got = collectMetrics(t, reader)
	requireInt64Gauge(t, got, "bth4j.tasks.state", 5, attribute.String("queue", "q"), attribute.String("state", "queued"))
	requireFloat64Gauge(t, got, "bth4j.runner.counts.age", 60)

	// Recovery updates counts and resets age to 0.
	admin.setError(nil)
	admin.setCounts(map[string]bth.StateCounts{
		"q": {Queued: 9},
	})
	clock.Advance(30 * time.Second)
	got = collectMetrics(t, reader)
	requireInt64Gauge(t, got, "bth4j.tasks.state", 9, attribute.String("queue", "q"), attribute.String("state", "queued"))
	requireFloat64Gauge(t, got, "bth4j.runner.counts.age", 0)
}

func TestBindAdminFirstReadFailureCountsAgeFromBinding(t *testing.T) {
	clock := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 1, 0, time.UTC))
	admin := &fakeAdminOps{}
	admin.setError(errors.New("store down"))

	reader, meter := newTestMeter(t)
	reg, err := bthotel.BindAdmin(meter, admin, bthotel.WithClock(clock), bthotel.WithCacheTTL(5*time.Second))
	if err != nil {
		t.Fatalf("BindAdmin: %v", err)
	}
	t.Cleanup(func() { _ = reg.Unregister() })

	got := collectMetrics(t, reader)
	if _, ok := got["bth4j.tasks.state"]; ok {
		t.Fatalf("tasks.state should not be emitted before first successful read")
	}
	requireFloat64Gauge(t, got, "bth4j.runner.counts.age", 0)

	clock.Advance(10 * time.Second)
	got = collectMetrics(t, reader)
	requireFloat64Gauge(t, got, "bth4j.runner.counts.age", 10)
}

func TestBindAdminPrefixAttributesAndUnregister(t *testing.T) {
	clock := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	admin := &fakeAdminOps{}
	admin.setCounts(map[string]bth.StateCounts{"q": {Queued: 2}})

	reader, meter := newTestMeter(t)
	reg, err := bthotel.BindAdmin(
		meter,
		admin,
		nil,
		bthotel.WithPrefix("billing"),
		bthotel.WithAttributes(attribute.String("runner", "a")),
		bthotel.WithClock(clock),
		bthotel.WithCacheTTL(0),
	)
	if err != nil {
		t.Fatalf("BindAdmin: %v", err)
	}

	got := collectMetrics(t, reader)
	requireInt64Gauge(t, got, "billing.tasks.state", 2,
		attribute.String("runner", "a"),
		attribute.String("queue", "q"),
		attribute.String("state", "queued"),
	)
	requireFloat64Gauge(t, got, "billing.runner.counts.age", 0, attribute.String("runner", "a"))

	beforeCalls := admin.calls.Load()
	if err := reg.Unregister(); err != nil {
		t.Fatalf("Unregister: %v", err)
	}
	got = collectMetrics(t, reader)
	if len(got) != 0 {
		t.Fatalf("expected 0 metrics after Unregister, got %d", len(got))
	}
	if admin.calls.Load() != beforeCalls {
		t.Fatalf("Unregister did not stop admin.Counts calls")
	}
}

func TestBindAdminConcurrentScrapes(t *testing.T) {
	clock := bthtest.NewMutableClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	admin := &fakeAdminOps{}
	admin.setCounts(map[string]bth.StateCounts{"q": {Queued: 4}})

	reader, meter := newTestMeter(t)
	reg, err := bthotel.BindAdmin(meter, admin, bthotel.WithClock(clock), bthotel.WithCacheTTL(time.Minute))
	if err != nil {
		t.Fatalf("BindAdmin: %v", err)
	}
	t.Cleanup(func() { _ = reg.Unregister() })

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			var rm metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &rm); err != nil {
				t.Errorf("Collect: %v", err)
			}
		})
	}
	wg.Wait()

	if admin.calls.Load() != 1 {
		t.Fatalf("admin.Counts calls under concurrent scrapes = %d, want 1", admin.calls.Load())
	}
}

func TestBindValidation(t *testing.T) {
	_, meter := newTestMeter(t)
	runner, err := bth.NewRunner(t.Context(), bthtest.NewInMemoryStore(), bth.WithLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	t.Cleanup(func() { runner.Stop(context.Background()) })
	admin := &fakeAdminOps{}

	if _, err := bthotel.BindRunner(nil, runner); !errors.Is(err, bth.ErrConfiguration) {
		t.Fatalf("BindRunner(nil, runner) err = %v, want bth.ErrConfiguration", err)
	}
	if _, err := bthotel.BindRunner(meter, nil); !errors.Is(err, bth.ErrConfiguration) {
		t.Fatalf("BindRunner(meter, nil) err = %v, want bth.ErrConfiguration", err)
	}
	if _, err := bthotel.BindRunner(meter, runner, bthotel.WithPrefix("")); !errors.Is(err, bth.ErrConfiguration) {
		t.Fatalf("BindRunner blank prefix err = %v, want bth.ErrConfiguration", err)
	}

	if _, err := bthotel.BindAdmin(nil, admin); !errors.Is(err, bth.ErrConfiguration) {
		t.Fatalf("BindAdmin(nil, admin) err = %v, want bth.ErrConfiguration", err)
	}
	if _, err := bthotel.BindAdmin(meter, nil); !errors.Is(err, bth.ErrConfiguration) {
		t.Fatalf("BindAdmin(meter, nil) err = %v, want bth.ErrConfiguration", err)
	}
	if _, err := bthotel.BindAdmin(meter, admin, bthotel.WithCacheTTL(-time.Second)); !errors.Is(err, bth.ErrConfiguration) {
		t.Fatalf("BindAdmin negative cacheTTL err = %v, want bth.ErrConfiguration", err)
	}
	if _, err := bthotel.BindAdmin(meter, admin, bthotel.WithClock(nil)); !errors.Is(err, bth.ErrConfiguration) {
		t.Fatalf("BindAdmin nil clock err = %v, want bth.ErrConfiguration", err)
	}
	if _, err := bthotel.BindAdmin(meter, admin, bthotel.WithPrefix("bad.")); !errors.Is(err, bth.ErrConfiguration) {
		t.Fatalf("BindAdmin trailing dot prefix err = %v, want bth.ErrConfiguration", err)
	}
}

func TestObserverBindRunnerAndBindAdminComposeOnOneMeter(t *testing.T) {
	reader, meter := newTestMeter(t)
	obs, err := bthotel.NewTaskObserver(meter, bthotel.WithAttributes(attribute.String("app", "billing")))
	if err != nil {
		t.Fatalf("NewTaskObserver: %v", err)
	}

	store := bthtest.NewInMemoryStore()
	runner, err := bth.NewRunner(
		t.Context(),
		store,
		bth.WithObserver(obs),
		bth.WithConcurrency(bth.MustFixedConcurrency(2)),
		bth.WithIdlePollInterval(10*time.Millisecond),
		bth.WithShutdownTimeout(5*time.Second),
		bth.WithLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	t.Cleanup(func() { runner.Stop(context.Background()) })

	done := make(chan struct{})
	taskType := bth.MustVoidTaskType("charge")
	if err := bth.RegisterVoid(runner.Registry(), taskType, func(_ context.Context, _ *bth.TaskContext) error {
		close(done)
		return nil
	}); err != nil {
		t.Fatalf("RegisterVoid: %v", err)
	}
	if err := runner.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	runnerReg, err := bthotel.BindRunner(meter, runner, bthotel.WithAttributes(attribute.String("app", "billing")))
	if err != nil {
		t.Fatalf("BindRunner: %v", err)
	}
	t.Cleanup(func() { _ = runnerReg.Unregister() })

	adminReg, err := bthotel.BindAdmin(meter, runner.Admin(), bthotel.WithAttributes(attribute.String("app", "billing")), bthotel.WithCacheTTL(0))
	if err != nil {
		t.Fatalf("BindAdmin: %v", err)
	}
	t.Cleanup(func() { _ = adminReg.Unregister() })

	if _, err := runner.Client().Enqueue(t.Context(), bth.NewVoidRequest(taskType).MustBuild()); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for task completion")
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got := collectMetrics(t, reader)
		if val, ok := findInt64SumPoint(t, got, "bth4j.tasks",
			attribute.String("app", "billing"),
			attribute.String("type", "charge"),
			attribute.String("queue", "general"),
			attribute.String("result", "succeeded"),
			attribute.String("outcome", "applied"),
		); ok && val == 1 {
			requireInt64Gauge(t, got, "bth4j.runner.up", 1, attribute.String("app", "billing"))
			requireInt64Gauge(t, got, "bth4j.runner.concurrency.limit", 2, attribute.String("app", "billing"))
			requireInt64Gauge(t, got, "bth4j.tasks.state", 1,
				attribute.String("app", "billing"),
				attribute.String("queue", "general"),
				attribute.String("state", "succeeded"),
			)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("composed metrics never reported completed task")
}
