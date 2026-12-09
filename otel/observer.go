package bthotel

import (
	"context"
	"fmt"

	"github.com/BonfireTrunk/bth4go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var _ bth.TaskObserver = (*TaskObserver)(nil)

const (
	attrType    = "type"
	attrQueue   = "queue"
	attrResult  = "result"
	attrOutcome = "outcome"
	attrState   = "state"
	unknownTag  = "unknown"
)

// TaskObserver implements bth.TaskObserver by recording OpenTelemetry counters and histograms
// for runner lifecycle events. Attributes are restricted to bounded type, queue, result, outcome,
// and state names (never task IDs or error messages).
type TaskObserver struct {
	tasks         metric.Int64Counter
	duration      metric.Float64Histogram
	deferred      metric.Int64Counter
	scheduleFired metric.Int64Counter
	purged        metric.Int64Counter

	common    []attribute.KeyValue
	commonOpt metric.MeasurementOption
}

// NewTaskObserver creates a TaskObserver backed by meter.
// By default instruments use DefaultPrefix ("bth4j"); pass WithPrefix or WithAttributes to customize.
func NewTaskObserver(meter metric.Meter, opts ...ObserverOption) (*TaskObserver, error) {
	if meter == nil {
		return nil, fmt.Errorf("%w: meter cannot be nil", bth.ErrConfiguration)
	}
	cfg := defaultObserverConfig()
	for _, opt := range opts {
		if opt != nil {
			opt.applyObserver(&cfg)
		}
	}
	if cfg.err != nil {
		return nil, cfg.err
	}

	tasks, err := meter.Int64Counter(
		metricName(cfg.prefix, "tasks"),
		metric.WithDescription("Task lifecycle outcomes"),
	)
	if err != nil {
		return nil, fmt.Errorf("create tasks counter: %w", err)
	}

	duration, err := meter.Float64Histogram(
		metricName(cfg.prefix, "task.duration"),
		metric.WithUnit("s"),
		metric.WithDescription("Run time of succeeded tasks"),
	)
	if err != nil {
		return nil, fmt.Errorf("create task duration histogram: %w", err)
	}

	deferred, err := meter.Int64Counter(
		metricName(cfg.prefix, "deferred"),
		metric.WithDescription("Claimed tasks deferred because the runner has no processor for their type"),
	)
	if err != nil {
		return nil, fmt.Errorf("create deferred counter: %w", err)
	}

	scheduleFired, err := meter.Int64Counter(
		metricName(cfg.prefix, "schedule.fired"),
		metric.WithDescription("Occurrences created from recurring schedule definitions"),
	)
	if err != nil {
		return nil, fmt.Errorf("create schedule fired counter: %w", err)
	}

	purged, err := meter.Int64Counter(
		metricName(cfg.prefix, "purged"),
		metric.WithDescription("Finished tasks removed after their retention period"),
	)
	if err != nil {
		return nil, fmt.Errorf("create purged counter: %w", err)
	}

	common := append([]attribute.KeyValue(nil), cfg.attrs...)
	return &TaskObserver{
		tasks:         tasks,
		duration:      duration,
		deferred:      deferred,
		scheduleFired: scheduleFired,
		purged:        purged,
		common:        common,
		commonOpt:     metric.WithAttributeSet(attribute.NewSet(common...)),
	}, nil
}

// OnEvent records metrics for event. Panics from underlying meter implementations are
// recovered so metric collection can never disrupt the runner.
func (o *TaskObserver) OnEvent(event bth.TaskEvent) {
	if o == nil || event == nil {
		return
	}
	// Recover from misbehaving custom meters so an observer failure never breaks task execution.
	defer func() {
		_ = recover()
	}()
	o.record(event)
}

func (o *TaskObserver) record(event bth.TaskEvent) {
	ctx := context.Background()
	switch e := event.(type) {
	case bth.EventStarted:
		// Intentionally ignored to match bth4j-micrometer; in-flight work is reported by runner.running.
	case bth.EventSucceeded:
		o.countTask(ctx, e.Task.TypeName(), e.Task.Queue(), "succeeded", e.Outcome)
		o.duration.Record(ctx, max(0.0, e.RunTime.Seconds()), o.attrsOpt(
			attribute.String(attrType, orUnknown(e.Task.TypeName())),
			attribute.String(attrQueue, orUnknown(e.Task.Queue())),
		))
	case bth.EventRetrying:
		o.countTask(ctx, e.Task.TypeName(), e.Task.Queue(), "retried", e.Outcome)
	case bth.EventDied:
		o.countTask(ctx, e.Task.TypeName(), e.Task.Queue(), "died", e.Outcome)
	case bth.EventRescheduled:
		o.countTask(ctx, e.Task.TypeName(), e.Task.Queue(), "rescheduled", e.Outcome)
	case bth.EventCancelled:
		o.countTask(ctx, e.Task.TypeName(), e.Task.Queue(), "cancelled", e.Outcome)
	case bth.EventLeaseExpired:
		o.countTask(ctx, e.Type, e.Queue, "lease_lost", bth.OutcomeApplied)
	case bth.EventExpired:
		o.countTask(ctx, e.Type, e.Queue, "expired", bth.OutcomeApplied)
	case bth.EventDeferred:
		o.deferred.Add(ctx, 1, o.attrsOpt(
			attribute.String(attrType, orUnknown(e.Type)),
			attribute.String(attrQueue, orUnknown(e.Queue)),
		))
	case bth.EventScheduleFired:
		o.scheduleFired.Add(ctx, 1, o.commonOpt)
	case bth.EventPurged:
		if e.Count < 0 {
			return
		}
		o.purged.Add(ctx, e.Count, o.attrsOpt(
			attribute.String(attrState, stateLabel(e.State)),
		))
	}
}

func (o *TaskObserver) countTask(ctx context.Context, taskType, queue, result string, outcome bth.EventOutcome) {
	o.tasks.Add(ctx, 1, o.attrsOpt(
		attribute.String(attrType, orUnknown(taskType)),
		attribute.String(attrQueue, orUnknown(queue)),
		attribute.String(attrResult, result),
		attribute.String(attrOutcome, outcomeLabel(outcome)),
	))
}

func (o *TaskObserver) attrsOpt(extra ...attribute.KeyValue) metric.MeasurementOption {
	if len(o.common) == 0 {
		return metric.WithAttributeSet(attribute.NewSet(extra...))
	}
	merged := make([]attribute.KeyValue, 0, len(o.common)+len(extra))
	merged = append(merged, o.common...)
	merged = append(merged, extra...)
	return metric.WithAttributeSet(attribute.NewSet(merged...))
}

func orUnknown(v string) string {
	if v == "" {
		return unknownTag
	}
	return v
}

func outcomeLabel(outcome bth.EventOutcome) string {
	switch outcome {
	case bth.OutcomeApplied:
		return "applied"
	case bth.OutcomeLost:
		return "lost"
	case bth.OutcomeUnknown:
		return "unknown"
	default:
		return unknownTag
	}
}

func stateLabel(state bth.TaskState) string {
	switch state {
	case bth.StateQueued:
		return "queued"
	case bth.StateScheduled:
		return "scheduled"
	case bth.StateLeased:
		return "leased"
	case bth.StateSucceeded:
		return "succeeded"
	case bth.StateDead:
		return "dead"
	case bth.StateCancelled:
		return "cancelled"
	case bth.StateExpired:
		return "expired"
	default:
		return unknownTag
	}
}
