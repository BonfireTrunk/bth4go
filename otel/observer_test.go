package bthotel_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go"
	bthotel "github.com/BonfireTrunk/bth4go/otel"
	"github.com/BonfireTrunk/bth4go/spi"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func newTestMeter(t *testing.T) (*sdkmetric.ManualReader, metric.Meter) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
	})
	return reader, provider.Meter("bthotel-test")
}

func collectMetrics(t *testing.T, reader *sdkmetric.ManualReader) map[string]metricdata.Metrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	out := make(map[string]metricdata.Metrics)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			out[m.Name] = m
		}
	}
	return out
}

func findInt64SumPoint(t *testing.T, metrics map[string]metricdata.Metrics, name string, want ...attribute.KeyValue) (int64, bool) {
	t.Helper()
	m, ok := metrics[name]
	if !ok {
		return 0, false
	}
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("metric %q has data type %T, want Sum[int64]", name, m.Data)
	}
	wantSet := attribute.NewSet(want...)
	for _, dp := range sum.DataPoints {
		if dp.Attributes.Equals(&wantSet) {
			return dp.Value, true
		}
	}
	return 0, false
}

func requireInt64Sum(t *testing.T, metrics map[string]metricdata.Metrics, name string, wantVal int64, want ...attribute.KeyValue) {
	t.Helper()
	got, ok := findInt64SumPoint(t, metrics, name, want...)
	if !ok {
		t.Fatalf("metric %q missing point with attrs %v", name, want)
	}
	if got != wantVal {
		t.Fatalf("metric %q attrs %v = %d, want %d", name, want, got, wantVal)
	}
}

func sampleTask() bth.TaskView {
	return bth.NewTaskView(spi.TaskRecord{
		ID:    7,
		State: bth.StateLeased,
	}, "emails", "send")
}

func TestTaskObserverSucceededCountsAndTimes(t *testing.T) {
	reader, meter := newTestMeter(t)
	obs, err := bthotel.NewTaskObserver(meter)
	if err != nil {
		t.Fatalf("NewTaskObserver: %v", err)
	}

	obs.OnEvent(bth.EventSucceeded{
		Task:    sampleTask(),
		RunTime: 250 * time.Millisecond,
		Outcome: bth.OutcomeApplied,
	})

	got := collectMetrics(t, reader)
	requireInt64Sum(t, got, "bth4j.tasks", 1,
		attribute.String("type", "send"),
		attribute.String("queue", "emails"),
		attribute.String("result", "succeeded"),
		attribute.String("outcome", "applied"),
	)

	durMetric, ok := got["bth4j.task.duration"]
	if !ok {
		t.Fatalf("missing bth4j.task.duration metric")
	}
	if durMetric.Unit != "s" {
		t.Fatalf("bth4j.task.duration unit = %q, want %q", durMetric.Unit, "s")
	}
	hist, ok := durMetric.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("bth4j.task.duration data type = %T, want Histogram[float64]", durMetric.Data)
	}
	wantAttrs := attribute.NewSet(
		attribute.String("type", "send"),
		attribute.String("queue", "emails"),
	)
	if len(hist.DataPoints) != 1 {
		t.Fatalf("bth4j.task.duration data points = %d, want 1", len(hist.DataPoints))
	}
	dp := hist.DataPoints[0]
	if !dp.Attributes.Equals(&wantAttrs) {
		t.Fatalf("bth4j.task.duration attrs = %v, want %v", dp.Attributes, wantAttrs)
	}
	if dp.Count != 1 {
		t.Fatalf("bth4j.task.duration count = %d, want 1", dp.Count)
	}
	if dp.Sum != 0.25 {
		t.Fatalf("bth4j.task.duration sum = %v, want 0.25", dp.Sum)
	}
}

func TestTaskObserverResultKinds(t *testing.T) {
	reader, meter := newTestMeter(t)
	obs, err := bthotel.NewTaskObserver(meter)
	if err != nil {
		t.Fatalf("NewTaskObserver: %v", err)
	}

	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	obs.OnEvent(bth.EventRetrying{Task: sampleTask(), Err: errors.New("x"), RetryAt: now, Outcome: bth.OutcomeApplied})
	obs.OnEvent(bth.EventDied{Task: sampleTask(), Err: errors.New("x"), Reason: "boom", Outcome: bth.OutcomeApplied})
	obs.OnEvent(bth.EventRescheduled{Task: sampleTask(), DueAt: now, Outcome: bth.OutcomeApplied})
	obs.OnEvent(bth.EventCancelled{Task: sampleTask(), Reason: "why", Outcome: bth.OutcomeApplied})

	got := collectMetrics(t, reader)
	for _, result := range []string{"retried", "died", "rescheduled", "cancelled"} {
		requireInt64Sum(t, got, "bth4j.tasks", 1,
			attribute.String("type", "send"),
			attribute.String("queue", "emails"),
			attribute.String("result", result),
			attribute.String("outcome", "applied"),
		)
	}
}

func TestTaskObserverEveryResultTaggedWithEveryOutcome(t *testing.T) {
	reader, meter := newTestMeter(t)
	obs, err := bthotel.NewTaskObserver(meter)
	if err != nil {
		t.Fatalf("NewTaskObserver: %v", err)
	}

	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	outcomes := []bth.EventOutcome{bth.OutcomeApplied, bth.OutcomeLost, bth.OutcomeUnknown}
	for _, outcome := range outcomes {
		obs.OnEvent(bth.EventSucceeded{Task: sampleTask(), RunTime: time.Millisecond, Outcome: outcome})
		obs.OnEvent(bth.EventRetrying{Task: sampleTask(), Err: errors.New("x"), RetryAt: now, Outcome: outcome})
		obs.OnEvent(bth.EventDied{Task: sampleTask(), Err: errors.New("x"), Reason: "r", Outcome: outcome})
		obs.OnEvent(bth.EventRescheduled{Task: sampleTask(), DueAt: now, Outcome: outcome})
		obs.OnEvent(bth.EventCancelled{Task: sampleTask(), Reason: "why", Outcome: outcome})
	}

	got := collectMetrics(t, reader)
	sum := got["bth4j.tasks"].Data.(metricdata.Sum[int64])
	if len(sum.DataPoints) != 15 {
		t.Fatalf("bth4j.tasks data points = %d, want 15", len(sum.DataPoints))
	}
	for _, result := range []string{"succeeded", "retried", "died", "rescheduled", "cancelled"} {
		for _, outcome := range []string{"applied", "lost", "unknown"} {
			requireInt64Sum(t, got, "bth4j.tasks", 1,
				attribute.String("type", "send"),
				attribute.String("queue", "emails"),
				attribute.String("result", result),
				attribute.String("outcome", outcome),
			)
		}
	}
}

func TestTaskObserverLeaseExpiredAndExpired(t *testing.T) {
	reader, meter := newTestMeter(t)
	obs, err := bthotel.NewTaskObserver(meter)
	if err != nil {
		t.Fatalf("NewTaskObserver: %v", err)
	}

	obs.OnEvent(bth.EventLeaseExpired{ID: 9, Queue: "emails", Type: "send", Attempts: 1, MaxAttempts: 3, Dead: false})
	obs.OnEvent(bth.EventExpired{ID: 10, Queue: "emails", Type: "send"})
	obs.OnEvent(bth.EventExpired{ID: 11, Queue: "", Type: ""})

	got := collectMetrics(t, reader)
	requireInt64Sum(t, got, "bth4j.tasks", 1,
		attribute.String("type", "send"),
		attribute.String("queue", "emails"),
		attribute.String("result", "lease_lost"),
		attribute.String("outcome", "applied"),
	)
	requireInt64Sum(t, got, "bth4j.tasks", 1,
		attribute.String("type", "send"),
		attribute.String("queue", "emails"),
		attribute.String("result", "expired"),
		attribute.String("outcome", "applied"),
	)
	requireInt64Sum(t, got, "bth4j.tasks", 1,
		attribute.String("type", "unknown"),
		attribute.String("queue", "unknown"),
		attribute.String("result", "expired"),
		attribute.String("outcome", "applied"),
	)
}

func TestTaskObserverDeferredScheduleFiredAndPurged(t *testing.T) {
	reader, meter := newTestMeter(t)
	obs, err := bthotel.NewTaskObserver(meter)
	if err != nil {
		t.Fatalf("NewTaskObserver: %v", err)
	}

	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	obs.OnEvent(bth.EventDeferred{ID: 1, Queue: "emails", Type: "send", Reason: "no processor"})
	obs.OnEvent(bth.EventScheduleFired{ScheduleID: "nightly", TaskID: 2, FireAt: now})
	obs.OnEvent(bth.EventPurged{State: bth.StateSucceeded, Count: 5})
	obs.OnEvent(bth.EventPurged{State: bth.StateDead, Count: -1})

	got := collectMetrics(t, reader)
	requireInt64Sum(t, got, "bth4j.deferred", 1,
		attribute.String("type", "send"),
		attribute.String("queue", "emails"),
	)
	requireInt64Sum(t, got, "bth4j.schedule.fired", 1)
	requireInt64Sum(t, got, "bth4j.purged", 5,
		attribute.String("state", "succeeded"),
	)
	if _, ok := findInt64SumPoint(t, got, "bth4j.purged", attribute.String("state", "dead")); ok {
		t.Fatalf("negative purged count should not record a data point")
	}
}

func TestTaskObserverStartedAndNilRecordNothing(t *testing.T) {
	reader, meter := newTestMeter(t)
	obs, err := bthotel.NewTaskObserver(meter)
	if err != nil {
		t.Fatalf("NewTaskObserver: %v", err)
	}

	obs.OnEvent(bth.EventStarted{Task: sampleTask(), RunnerID: 1})
	obs.OnEvent(nil)
	var nilObs *bthotel.TaskObserver
	nilObs.OnEvent(bth.EventScheduleFired{ScheduleID: "s", TaskID: 1})

	got := collectMetrics(t, reader)
	if len(got) != 0 {
		t.Fatalf("expected 0 metrics, got %d: %v", len(got), got)
	}
}

func TestTaskObserverAttributesNeverCarryIDsOrMessages(t *testing.T) {
	reader, meter := newTestMeter(t)
	obs, err := bthotel.NewTaskObserver(meter)
	if err != nil {
		t.Fatalf("NewTaskObserver: %v", err)
	}

	obs.OnEvent(bth.EventDied{
		Task:    sampleTask(),
		Err:     errors.New("secret"),
		Reason:  "reason text",
		Outcome: bth.OutcomeApplied,
	})

	got := collectMetrics(t, reader)
	sum := got["bth4j.tasks"].Data.(metricdata.Sum[int64])
	if len(sum.DataPoints) != 1 {
		t.Fatalf("expected 1 data point, got %d", len(sum.DataPoints))
	}
	want := map[string]string{
		"type":    "send",
		"queue":   "emails",
		"result":  "died",
		"outcome": "applied",
	}
	iter := sum.DataPoints[0].Attributes.Iter()
	seen := make(map[string]string)
	for iter.Next() {
		kv := iter.Attribute()
		seen[string(kv.Key)] = kv.Value.AsString()
	}
	if len(seen) != len(want) {
		t.Fatalf("attributes = %v, want %v", seen, want)
	}
	for k, v := range want {
		if seen[k] != v {
			t.Fatalf("attribute %q = %q, want %q", k, seen[k], v)
		}
	}
}

func TestTaskObserverCustomPrefixAndCommonAttributes(t *testing.T) {
	reader, meter := newTestMeter(t)
	obs, err := bthotel.NewTaskObserver(
		meter,
		nil,
		bthotel.WithPrefix("bth4go"),
		bthotel.WithAttributes(attribute.String("app", "billing"), attribute.KeyValue{}),
	)
	if err != nil {
		t.Fatalf("NewTaskObserver: %v", err)
	}

	obs.OnEvent(bth.EventSucceeded{Task: sampleTask(), RunTime: 50 * time.Millisecond, Outcome: bth.OutcomeApplied})
	obs.OnEvent(bth.EventScheduleFired{ScheduleID: "s", TaskID: 1})

	got := collectMetrics(t, reader)
	if len(got) != 3 {
		t.Fatalf("expected 3 metrics, got %d", len(got))
	}
	requireInt64Sum(t, got, "bth4go.tasks", 1,
		attribute.String("app", "billing"),
		attribute.String("type", "send"),
		attribute.String("queue", "emails"),
		attribute.String("result", "succeeded"),
		attribute.String("outcome", "applied"),
	)
	requireInt64Sum(t, got, "bth4go.schedule.fired", 1,
		attribute.String("app", "billing"),
	)
	hist := got["bth4go.task.duration"].Data.(metricdata.Histogram[float64])
	if len(hist.DataPoints) != 1 {
		t.Fatalf("expected 1 histogram data point, got %d", len(hist.DataPoints))
	}
	wantAttrs := attribute.NewSet(
		attribute.String("app", "billing"),
		attribute.String("type", "send"),
		attribute.String("queue", "emails"),
	)
	if !hist.DataPoints[0].Attributes.Equals(&wantAttrs) {
		t.Fatalf("histogram attrs = %v, want %v", hist.DataPoints[0].Attributes, wantAttrs)
	}
}

type panickingMeter struct {
	metric.Meter
	panicCounter   bool
	panicHistogram bool
	errCounter     error
	counterCalls   int
	histogramCalls int
}

func (m *panickingMeter) Int64Counter(name string, opts ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	if m.errCounter != nil {
		return nil, m.errCounter
	}
	inner, err := m.Meter.Int64Counter(name, opts...)
	if err != nil {
		return nil, err
	}
	return &panickingCounter{Int64Counter: inner, parent: m}, nil
}

func (m *panickingMeter) Float64Histogram(name string, opts ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	inner, err := m.Meter.Float64Histogram(name, opts...)
	if err != nil {
		return nil, err
	}
	return &panickingHistogram{Float64Histogram: inner, parent: m}, nil
}

type panickingCounter struct {
	metric.Int64Counter
	parent *panickingMeter
}

func (c *panickingCounter) Add(ctx context.Context, incr int64, opts ...metric.AddOption) {
	c.parent.counterCalls++
	if c.parent.panicCounter {
		panic("counter meter down")
	}
	c.Int64Counter.Add(ctx, incr, opts...)
}

type panickingHistogram struct {
	metric.Float64Histogram
	parent *panickingMeter
}

func (h *panickingHistogram) Record(ctx context.Context, incr float64, opts ...metric.RecordOption) {
	h.parent.histogramCalls++
	if h.parent.panicHistogram {
		panic("histogram meter down")
	}
	h.Float64Histogram.Record(ctx, incr, opts...)
}

func TestTaskObserverPanickingCounterDoesNotPropagate(t *testing.T) {
	_, base := newTestMeter(t)
	pm := &panickingMeter{Meter: base, panicCounter: true}
	obs, err := bthotel.NewTaskObserver(pm)
	if err != nil {
		t.Fatalf("NewTaskObserver: %v", err)
	}

	obs.OnEvent(bth.EventSucceeded{Task: sampleTask(), RunTime: time.Millisecond, Outcome: bth.OutcomeApplied})
	obs.OnEvent(bth.EventPurged{State: bth.StateDead, Count: 1})

	if pm.counterCalls != 2 {
		t.Fatalf("counterCalls = %d, want 2", pm.counterCalls)
	}
}

func TestTaskObserverPanickingHistogramStillRecordsCount(t *testing.T) {
	reader, base := newTestMeter(t)
	pm := &panickingMeter{Meter: base, panicHistogram: true}
	obs, err := bthotel.NewTaskObserver(pm)
	if err != nil {
		t.Fatalf("NewTaskObserver: %v", err)
	}

	obs.OnEvent(bth.EventSucceeded{Task: sampleTask(), RunTime: time.Millisecond, Outcome: bth.OutcomeApplied})

	if pm.histogramCalls != 1 {
		t.Fatalf("histogramCalls = %d, want 1", pm.histogramCalls)
	}
	got := collectMetrics(t, reader)
	requireInt64Sum(t, got, "bth4j.tasks", 1,
		attribute.String("type", "send"),
		attribute.String("queue", "emails"),
		attribute.String("result", "succeeded"),
		attribute.String("outcome", "applied"),
	)
}

func TestNewTaskObserverValidation(t *testing.T) {
	_, meter := newTestMeter(t)

	if _, err := bthotel.NewTaskObserver(nil); !errors.Is(err, bth.ErrConfiguration) {
		t.Fatalf("NewTaskObserver(nil) err = %v, want bth.ErrConfiguration", err)
	}
	for _, badPrefix := range []string{"", "   ", ".bth", "bth.", "my app"} {
		if _, err := bthotel.NewTaskObserver(meter, bthotel.WithPrefix(badPrefix)); !errors.Is(err, bth.ErrConfiguration) {
			t.Fatalf("WithPrefix(%q) err = %v, want bth.ErrConfiguration", badPrefix, err)
		}
	}

	wantErr := errors.New("instrument failed")
	pm := &panickingMeter{Meter: meter, errCounter: wantErr}
	if _, err := bthotel.NewTaskObserver(pm); !errors.Is(err, wantErr) {
		t.Fatalf("instrument creation err = %v, want %v", err, wantErr)
	}
}
