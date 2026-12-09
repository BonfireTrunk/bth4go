package bth

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"
)

func TestSlotGateEarlyFreeAndInFlightBound(t *testing.T) {
	t.Parallel()

	gate := newSlotGate(2)
	ctx := context.Background()

	got := gate.reserve(ctx, 5, 10*time.Millisecond)
	if got != 2 {
		t.Fatalf("reserve=%d, want 2", got)
	}
	if gate.availableSlots() != 0 || gate.availableInFlight() != 2 {
		t.Fatalf("after reserve(2): slots=%d inFlight=%d", gate.availableSlots(), gate.availableInFlight())
	}

	// Simulate two tasks freeing their execution slots while still writing outcomes (holding in-flight permits).
	releaseWrite := make(chan struct{})
	freed := make(chan struct{}, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			gate.run(func(freeSlot func()) {
				freeSlot()
				freeSlot() // idempotent
				freed <- struct{}{}
				<-releaseWrite
			})
		})
	}
	<-freed
	<-freed

	// Two slots are free again, and 2 in-flight permits remain (2x limit = 4 total).
	got2 := gate.reserve(ctx, 5, 10*time.Millisecond)
	if got2 != 2 {
		t.Fatalf("second reserve=%d, want 2", got2)
	}
	if gate.availableInFlight() != 0 {
		t.Fatalf("expected 0 in-flight permits remaining, got %d", gate.availableInFlight())
	}

	// A third task freeing its slot still cannot allow another reserve because inFlight is exhausted.
	freed3 := make(chan struct{})
	wg.Go(func() {
		gate.run(func(freeSlot func()) {
			freeSlot()
			close(freed3)
			<-releaseWrite
		})
	})
	<-freed3

	if gate.reserve(ctx, 1, 5*time.Millisecond) != 0 {
		t.Fatal("expected reserve to be blocked by 2x in-flight bound")
	}

	gate.release(1) // release unused fourth slot
	close(releaseWrite)
	wg.Wait()

	if gate.availableSlots() != 2 || gate.availableInFlight() != 4 {
		t.Fatalf("final permits: slots=%d inFlight=%d, want 2/4", gate.availableSlots(), gate.availableInFlight())
	}
}

func TestSlotGateResize(t *testing.T) {
	t.Parallel()

	gate := newSlotGate(4)
	if got := gate.reserve(context.Background(), 4, time.Millisecond); got != 4 {
		t.Fatalf("reserve=%d, want 4", got)
	}
	gate.resize(4, 2)
	if gate.availableSlots() != -2 {
		t.Fatalf("availableSlots=%d, want -2", gate.availableSlots())
	}
	gate.release(2)
	if gate.availableSlots() != 0 {
		t.Fatalf("availableSlots=%d, want 0", gate.availableSlots())
	}
	gate.resize(2, 5)
	if gate.availableSlots() != 3 {
		t.Fatalf("availableSlots=%d, want 3", gate.availableSlots())
	}
	gate.release(2)
	if gate.availableSlots() != 5 || gate.availableInFlight() != 10 {
		t.Fatalf("final slots=%d inFlight=%d, want 5/10", gate.availableSlots(), gate.availableInFlight())
	}
}

func TestFixedExecutorLifecycle(t *testing.T) {
	t.Parallel()

	if _, err := NewFixedExecutor(0); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("expected ConfigurationError for limit 0, got %v", err)
	}
	exec, err := NewFixedExecutor(2)
	if err != nil {
		t.Fatalf("NewFixedExecutor: %v", err)
	}
	lim, ok := exec.Limit()
	if !ok || lim != 2 {
		t.Fatalf("Limit=(%d, %v), want (2, true)", lim, ok)
	}

	ctx := context.Background()
	if got := exec.Reserve(ctx, 2, 10*time.Millisecond); got != 2 {
		t.Fatalf("Reserve=%d, want 2", got)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	if err := exec.ExecuteWithSlot(func(freeSlot func()) {
		close(started)
		<-release
		freeSlot()
	}); err != nil {
		t.Fatalf("ExecuteWithSlot: %v", err)
	}
	<-started
	if exec.ActiveCount() != 1 {
		t.Fatalf("ActiveCount=%d, want 1", exec.ActiveCount())
	}

	exec.Shutdown()
	if err := exec.ExecuteWithSlot(func(func()) {}); !errors.Is(err, ErrExecutorShutdown) {
		t.Fatalf("expected ErrExecutorShutdown, got %v", err)
	}
	if exec.AwaitTermination(ctx, 10*time.Millisecond) {
		t.Fatal("expected AwaitTermination to time out while task runs")
	}
	close(release)
	if !exec.AwaitTermination(ctx, time.Second) {
		t.Fatal("expected AwaitTermination to succeed after task finishes")
	}
}

func TestResourceController(t *testing.T) {
	t.Parallel()

	sec := int64(time.Second)
	cfg := MustAdaptiveConcurrency(2, 32, WithCPUTarget(0.80), WithMemoryTarget(0.80))

	t.Run("GrowthUnderDemandAndHeadroom", func(t *testing.T) {
		var now int64 = 10 * sec
		ctrl := newResourceController(cfg, now)
		ctrl.claimed(2, 2, now)

		// First fresh sample warms up freshness (fresh=1 -> hold).
		now += sec / 2
		d := ctrl.tick(ResourceSample{CPU: 0.20, Heap: 0.20, System: math.NaN()}, 2, 2, now)
		if d.limit != 2 || d.reason != "hold" {
			t.Fatalf("tick1: got %+v, want hold at 2", d)
		}

		// Second fresh sample triggers resource headroom growth (min(16, max(1, (2+3)/4)) = 1 -> 3).
		now += sec / 2
		d = ctrl.tick(ResourceSample{CPU: 0.20, Heap: 0.20, System: math.NaN()}, 2, 2, now)
		if d.limit != 3 || d.reason != "resource headroom" {
			t.Fatalf("tick2: got %+v, want grow to 3", d)
		}

		// Without another full claim, demandUsed stays true so next tick holds.
		now += sec / 2
		d = ctrl.tick(ResourceSample{CPU: 0.20, Heap: 0.20, System: math.NaN()}, 3, 3, now)
		if d.limit != 3 || d.reason != "hold" {
			t.Fatalf("tick3: got %+v, want hold at 3", d)
		}
	})

	t.Run("MemoryEmergencyAndCPUReduction", func(t *testing.T) {
		var now int64 = 10 * sec
		ctrl := newResourceController(cfg, now)
		ctrl.limit = 20

		// Sustained high CPU for >= 1s triggers 20% reduction (20 -> 16).
		ctrl.tick(ResourceSample{CPU: 0.90, Heap: 0.20, System: math.NaN()}, 20, 20, now)
		now += sec
		d := ctrl.tick(ResourceSample{CPU: 0.90, Heap: 0.20, System: math.NaN()}, 20, 20, now)
		if d.limit != 16 || d.reason != "CPU target" {
			t.Fatalf("cpu reduction: got %+v, want limit=16 CPU target", d)
		}

		// Memory >= 0.95 triggers immediate drop to min (2).
		now += sec / 2
		d = ctrl.tick(ResourceSample{CPU: 0.20, Heap: 0.96, System: math.NaN()}, 16, 16, now)
		if d.limit != 2 || d.reason != "memory emergency" {
			t.Fatalf("memory emergency: got %+v, want limit=2 memory emergency", d)
		}
	})

	t.Run("IdleDecay", func(t *testing.T) {
		var now int64 = 10 * sec
		ctrl := newResourceController(cfg, now)
		ctrl.limit = 16
		now += 30 * sec
		d := ctrl.tick(ResourceSample{CPU: 0.10, Heap: 0.10, System: math.NaN()}, 0, 0, now)
		if d.limit != 2 || d.reason != "idle" {
			t.Fatalf("idle decay: got %+v, want limit=2 idle", d)
		}
	})

	t.Run("UnknownSignalReportedOnceAndDecays", func(t *testing.T) {
		var now int64 = 10 * sec
		ctrl := newResourceController(cfg, now)
		ctrl.limit = 12
		now += 5 * sec
		d := ctrl.tick(ResourceSample{CPU: math.NaN(), Heap: 0.20, System: math.NaN()}, 12, 12, now)
		if len(d.unavailable) != 1 || d.unavailable[0] != "CPU load" {
			t.Fatalf("expected unavailable=[CPU load], got %v", d.unavailable)
		}
		if d.limit != 9 || d.reason != "unknown resource signal" {
			t.Fatalf("unknown reduction: got %+v, want limit=9", d)
		}
		// Second tick should not re-report the same unavailable signal.
		now += sec
		d2 := ctrl.tick(ResourceSample{CPU: math.NaN(), Heap: 0.20, System: math.NaN()}, 9, 9, now)
		if len(d2.unavailable) != 0 {
			t.Fatalf("expected unavailable reported only once, got %v", d2.unavailable)
		}
	})
}

func TestAdaptiveExecutorWithFakeSampler(t *testing.T) {
	t.Parallel()

	sec := int64(time.Second)
	now := 10 * sec
	sample := ResourceSample{CPU: math.NaN(), Heap: 0.20, System: math.NaN()}
	var issues []string

	cfg := MustAdaptiveConcurrency(2, 16)
	exec := newAdaptiveExecutor(
		cfg,
		ResourceSamplerFunc(func(int64) ResourceSample { return sample }),
		func() int64 { return now },
		false,
		func(detail string) { issues = append(issues, detail) },
		nil,
	)
	defer exec.Shutdown()

	now += 5 * sec
	exec.adjustThreadCount()
	if len(issues) != 1 {
		t.Fatalf("expected 1 unavailable signal issue, got %d", len(issues))
	}

	// Switch to healthy sample and grow under full reservation + demand.
	sample = ResourceSample{CPU: 0.10, Heap: 0.10, System: math.NaN()}
	reserved := exec.Reserve(context.Background(), 2, time.Millisecond)
	if reserved != 2 {
		t.Fatalf("Reserve=%d, want 2", reserved)
	}
	exec.Claimed(2, 2)
	now += sec
	exec.adjustThreadCount()
	now += sec
	exec.adjustThreadCount()
	lim, ok := exec.Limit()
	if !ok || lim <= 2 {
		t.Fatalf("expected adaptive limit to grow above 2, got (%d, %v)", lim, ok)
	}
	exec.Release(reserved)
}
