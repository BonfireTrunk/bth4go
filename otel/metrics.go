package bthotel

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// BindRunner registers observable gauges for a BackgroundRunner's in-memory state:
// running tasks, abandoned attempts, up status (1 while RUNNING, 0 otherwise),
// and concurrency limit (observed only when the runner's executor exposes one).
//
// Call Unregister on the returned metric.Registration during shutdown.
func BindRunner(meter metric.Meter, runner *bth.BackgroundRunner, opts ...MetricsOption) (metric.Registration, error) {
	if meter == nil {
		return nil, fmt.Errorf("%w: meter cannot be nil", bth.ErrConfiguration)
	}
	if runner == nil {
		return nil, fmt.Errorf("%w: runner cannot be nil", bth.ErrConfiguration)
	}
	cfg, err := resolveMetricsConfig(opts)
	if err != nil {
		return nil, err
	}

	runningGauge, err := meter.Int64ObservableGauge(
		metricName(cfg.prefix, "runner.running"),
		metric.WithDescription("Tasks currently running in this runner"),
	)
	if err != nil {
		return nil, fmt.Errorf("create runner running gauge: %w", err)
	}

	abandonedGauge, err := meter.Int64ObservableGauge(
		metricName(cfg.prefix, "runner.abandoned"),
		metric.WithDescription("Attempts past their maximum run time that still hold a slot"),
	)
	if err != nil {
		return nil, fmt.Errorf("create runner abandoned gauge: %w", err)
	}

	upGauge, err := meter.Int64ObservableGauge(
		metricName(cfg.prefix, "runner.up"),
		metric.WithDescription("1 while the runner reports status RUNNING, otherwise 0"),
	)
	if err != nil {
		return nil, fmt.Errorf("create runner up gauge: %w", err)
	}

	limitGauge, err := meter.Int64ObservableGauge(
		metricName(cfg.prefix, "runner.concurrency.limit"),
		metric.WithDescription("Current executor concurrency limit"),
	)
	if err != nil {
		return nil, fmt.Errorf("create runner concurrency limit gauge: %w", err)
	}

	commonOpt := metric.WithAttributeSet(attribute.NewSet(cfg.attrs...))
	reg, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		health := runner.Health()
		var up int64
		if health.Status == bth.RunnerStatusRunning {
			up = 1
		}
		o.ObserveInt64(runningGauge, int64(health.RunningTasks), commonOpt)
		o.ObserveInt64(abandonedGauge, int64(health.AbandonedAttempts), commonOpt)
		o.ObserveInt64(upGauge, up, commonOpt)
		if limit, ok := runner.ConcurrencyLimit(); ok {
			o.ObserveInt64(limitGauge, int64(limit), commonOpt)
		}
		return nil
	}, runningGauge, abandonedGauge, upGauge, limitGauge)
	if err != nil {
		return nil, fmt.Errorf("register runner metrics callback: %w", err)
	}
	return reg, nil
}

type queueStateKey struct {
	queue string
	state bth.TaskState
}

// BindAdmin registers store-backed observable gauges over AdminOps:
// task counts per queue and state (<prefix>.tasks.state) and seconds since the
// last successful counts read (<prefix>.runner.counts.age, unit "s").
//
// Counts snapshots are cached for the configured TTL (DefaultCacheTTL = 15s;
// override with WithCacheTTL) using the configured clock (WithClock). If a read
// fails, the last known counts remain published while counts age keeps growing.
// A queue that disappears from subsequent snapshots drops to 0 for every state.
//
// Call Unregister on the returned metric.Registration during shutdown.
func BindAdmin(meter metric.Meter, admin bth.AdminOps, opts ...MetricsOption) (metric.Registration, error) {
	if meter == nil {
		return nil, fmt.Errorf("%w: meter cannot be nil", bth.ErrConfiguration)
	}
	if admin == nil {
		return nil, fmt.Errorf("%w: admin cannot be nil", bth.ErrConfiguration)
	}
	cfg, err := resolveMetricsConfig(opts)
	if err != nil {
		return nil, err
	}

	stateGauge, err := meter.Int64ObservableGauge(
		metricName(cfg.prefix, "tasks.state"),
		metric.WithDescription("Tasks per state and queue as of the last refresh"),
	)
	if err != nil {
		return nil, fmt.Errorf("create tasks state gauge: %w", err)
	}

	ageGauge, err := meter.Float64ObservableGauge(
		metricName(cfg.prefix, "runner.counts.age"),
		metric.WithUnit("s"),
		metric.WithDescription("Time since the task counts were last read successfully; counts from binding until the first successful read"),
	)
	if err != nil {
		return nil, fmt.Errorf("create runner counts age gauge: %w", err)
	}

	common := append([]attribute.KeyValue(nil), cfg.attrs...)
	commonOpt := metric.WithAttributeSet(attribute.NewSet(common...))
	allStates := bth.AllTaskStates()

	var (
		mu            sync.Mutex
		hasAttempted  bool
		lastAttempt   time.Time
		lastSuccess   = cfg.clock.Now()
		lastCounts    map[string]bth.StateCounts
		knownQueues   = make(map[string]struct{})
		stateAttrOpts = make(map[queueStateKey]metric.ObserveOption)
	)

	attrOptFor := func(queue string, state bth.TaskState) metric.ObserveOption {
		key := queueStateKey{queue: queue, state: state}
		if opt, ok := stateAttrOpts[key]; ok {
			return opt
		}
		attrs := make([]attribute.KeyValue, 0, len(common)+2)
		attrs = append(attrs, common...)
		attrs = append(attrs,
			attribute.String(attrState, stateLabel(state)),
			attribute.String(attrQueue, queue),
		)
		opt := metric.WithAttributeSet(attribute.NewSet(attrs...))
		stateAttrOpts[key] = opt
		return opt
	}

	reg, err := meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		mu.Lock()
		defer mu.Unlock()

		now := cfg.clock.Now()
		if !hasAttempted || cfg.cacheTTL == 0 || now.Sub(lastAttempt) >= cfg.cacheTTL {
			fresh, readErr := admin.Counts(ctx)
			now = cfg.clock.Now()
			hasAttempted = true
			lastAttempt = now
			if readErr == nil {
				for q := range fresh {
					knownQueues[q] = struct{}{}
				}
				lastCounts = maps.Clone(fresh)
				lastSuccess = now
			}
		}

		for q := range knownQueues {
			counts := lastCounts[q]
			for _, st := range allStates {
				o.ObserveInt64(stateGauge, counts.Of(st), attrOptFor(q, st))
			}
		}

		ageSeconds := max(0.0, now.Sub(lastSuccess).Seconds())
		o.ObserveFloat64(ageGauge, ageSeconds, commonOpt)
		return nil
	}, stateGauge, ageGauge)
	if err != nil {
		return nil, fmt.Errorf("register admin metrics callback: %w", err)
	}
	return reg, nil
}

func resolveMetricsConfig(opts []MetricsOption) (metricsConfig, error) {
	cfg := defaultMetricsConfig()
	for _, opt := range opts {
		if opt != nil {
			opt.applyMetrics(&cfg)
		}
	}
	if cfg.err != nil {
		return metricsConfig{}, cfg.err
	}
	return cfg, nil
}
