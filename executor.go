package bth

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
)

// ErrExecutorShutdown is returned by Executor.ExecuteWithSlot after Shutdown has been called.
var ErrExecutorShutdown = errors.New("executor is shut down")

// MemorySignal selects which memory readings adaptive concurrency observes.
type MemorySignal int

const (
	// MemorySignalHeap observes Go heap usage relative to GOMEMLIMIT or committed heap.
	MemorySignalHeap MemorySignal = iota
	// MemorySignalHeapAndSystem observes the greater of heap usage and host system memory usage.
	MemorySignalHeapAndSystem
)

// String returns the canonical uppercase name of the memory signal.
func (s MemorySignal) String() string {
	switch s {
	case MemorySignalHeap:
		return "HEAP"
	case MemorySignalHeapAndSystem:
		return "HEAP_AND_SYSTEM"
	default:
		return fmt.Sprintf("MemorySignal(%d)", int(s))
	}
}

// Concurrency describes how many tasks a runner executes concurrently.
type Concurrency struct {
	adaptive     bool
	limit        int
	min          int
	max          int
	cpuTarget    float64
	memoryTarget float64
	memorySignal MemorySignal
}

// AdaptiveOption customizes AdaptiveConcurrency targets and memory signal.
type AdaptiveOption func(*Concurrency)

// WithCPUTarget sets the CPU utilization target (0 < target <= 0.95).
func WithCPUTarget(target float64) AdaptiveOption {
	return func(c *Concurrency) {
		c.cpuTarget = target
	}
}

// WithMemoryTarget sets the memory utilization target (0 < target <= 0.90).
func WithMemoryTarget(target float64) AdaptiveOption {
	return func(c *Concurrency) {
		c.memoryTarget = target
	}
}

// WithMemorySignal selects whether adaptive concurrency watches heap only or heap and system memory.
func WithMemorySignal(signal MemorySignal) AdaptiveOption {
	return func(c *Concurrency) {
		c.memorySignal = signal
	}
}

const maxFixedConcurrency = 100_000

// FixedConcurrency constructs a fixed concurrency limit between 1 and 100000.
func FixedConcurrency(n int) (Concurrency, error) {
	if n < 1 || n > maxFixedConcurrency {
		return Concurrency{}, btherr.Configuration("concurrency must be 1 to 100000")
	}
	return Concurrency{limit: n}, nil
}

// MustFixedConcurrency calls FixedConcurrency and panics on invalid configuration.
func MustFixedConcurrency(n int) Concurrency {
	c, err := FixedConcurrency(n)
	if err != nil {
		panic(err)
	}
	return c
}

// AdaptiveConcurrency constructs a resource-targeted adaptive concurrency configuration bounded by min and max.
// Defaults are CPU target 0.90, memory target 0.80, and MemorySignalHeap.
func AdaptiveConcurrency(minLimit, maxLimit int, opts ...AdaptiveOption) (Concurrency, error) {
	c := Concurrency{
		adaptive:     true,
		min:          minLimit,
		max:          maxLimit,
		cpuTarget:    0.90,
		memoryTarget: 0.80,
		memorySignal: MemorySignalHeap,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&c)
		}
	}
	if c.min < 1 || c.max < c.min {
		return Concurrency{}, btherr.Configuration("adaptive concurrency needs 1 <= min <= max")
	}
	if math.IsNaN(c.cpuTarget) || math.IsInf(c.cpuTarget, 0) || c.cpuTarget <= 0 || c.cpuTarget > 0.95 {
		return Concurrency{}, btherr.Configuration("adaptive cpuTarget must be finite and 0 < cpuTarget <= 0.95")
	}
	if math.IsNaN(c.memoryTarget) || math.IsInf(c.memoryTarget, 0) || c.memoryTarget <= 0 || c.memoryTarget > 0.90 {
		return Concurrency{}, btherr.Configuration("adaptive memoryTarget must be finite and 0 < memoryTarget <= 0.90")
	}
	if c.memorySignal != MemorySignalHeap && c.memorySignal != MemorySignalHeapAndSystem {
		return Concurrency{}, btherr.Configuration("adaptive memorySignal is invalid")
	}
	return c, nil
}

// MustAdaptiveConcurrency calls AdaptiveConcurrency and panics on invalid configuration.
func MustAdaptiveConcurrency(minLimit, maxLimit int, opts ...AdaptiveOption) Concurrency {
	c, err := AdaptiveConcurrency(minLimit, maxLimit, opts...)
	if err != nil {
		panic(err)
	}
	return c
}

// DefaultConcurrency returns fixed concurrency of max(2, 2*runtime.NumCPU()).
func DefaultConcurrency() Concurrency {
	n := min(maxFixedConcurrency, max(2, runtime.NumCPU()*2))
	return Concurrency{limit: n}
}

// IsAdaptive reports whether c uses adaptive resource-targeted concurrency.
func (c Concurrency) IsAdaptive() bool { return c.adaptive }

// Limit returns the fixed concurrency limit (0 when adaptive).
func (c Concurrency) Limit() int { return c.limit }

// Min returns the adaptive minimum concurrency bound.
func (c Concurrency) Min() int { return c.min }

// Max returns the adaptive maximum concurrency bound.
func (c Concurrency) Max() int { return c.max }

// CPUTarget returns the adaptive CPU target.
func (c Concurrency) CPUTarget() float64 { return c.cpuTarget }

// MemoryTarget returns the adaptive memory target.
func (c Concurrency) MemoryTarget() float64 { return c.memoryTarget }

// MemorySignal returns the adaptive memory signal mode.
func (c Concurrency) MemorySignal() MemorySignal { return c.memorySignal }

// Executor runs claimed task attempts and bounds how many execute concurrently.
type Executor interface {
	// Limit returns the current concurrency limit and true when the executor exposes one.
	Limit() (int, bool)
	// Reserve acquires between 1 and max slots, waiting up to wait (or until ctx is cancelled) for the first.
	Reserve(ctx context.Context, max int, wait time.Duration) int
	// Release returns reserved slots that were not handed to ExecuteWithSlot.
	Release(count int)
	// Claimed reports the total reserved and claimed counts of a completed claim attempt.
	Claimed(reserved, claimed int)
	// ExecuteWithSlot runs fn in a reserved slot; calling freeSlot releases the slot early before outcome writes.
	// If execution is rejected (e.g. after Shutdown), the reserved slot is released and an error is returned.
	ExecuteWithSlot(fn func(freeSlot func())) error
	// ActiveCount returns the number of tasks currently running (including those writing outcomes).
	ActiveCount() int
	// Shutdown stops accepting new tasks while allowing already-running tasks to finish.
	Shutdown()
	// AwaitTermination waits up to timeout (or until ctx is cancelled) for running tasks to finish.
	AwaitTermination(ctx context.Context, timeout time.Duration) bool
}

type adjustableSemaphore struct {
	mu      sync.Mutex
	permits int
	notify  chan struct{}
}

func newAdjustableSemaphore(permits int) *adjustableSemaphore {
	return &adjustableSemaphore{
		permits: permits,
		notify:  make(chan struct{}),
	}
}

func (s *adjustableSemaphore) tryAcquireNow() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.permits > 0 {
		s.permits--
		return true
	}
	return false
}

func (s *adjustableSemaphore) tryAcquire(ctx context.Context, wait time.Duration) bool {
	if s.tryAcquireNow() {
		return true
	}
	if wait <= 0 {
		return false
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		s.mu.Lock()
		if s.permits > 0 {
			s.permits--
			s.mu.Unlock()
			return true
		}
		ch := s.notify
		s.mu.Unlock()

		select {
		case <-ch:
		case <-timer.C:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

func (s *adjustableSemaphore) release(n int) {
	if n <= 0 {
		return
	}
	s.mu.Lock()
	s.permits += n
	if s.permits > 0 {
		close(s.notify)
		s.notify = make(chan struct{})
	}
	s.mu.Unlock()
}

func (s *adjustableSemaphore) reducePermits(n int) {
	if n <= 0 {
		return
	}
	s.mu.Lock()
	s.permits -= n
	s.mu.Unlock()
}

func (s *adjustableSemaphore) available() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.permits
}

// slotGate pairs concurrency slots with an in-flight bound of 2x limit so tasks that freed
// their slot while writing outcomes cannot allow claims to outrun a slow store.
type slotGate struct {
	slots    *adjustableSemaphore
	inFlight *adjustableSemaphore
}

func newSlotGate(limit int) *slotGate {
	return &slotGate{
		slots:    newAdjustableSemaphore(limit),
		inFlight: newAdjustableSemaphore(inFlightFor(limit)),
	}
}

func inFlightFor(limit int) int {
	return int(min(int64(math.MaxInt32), 2*int64(limit)))
}

func (g *slotGate) reserve(ctx context.Context, maxCount int, wait time.Duration) int {
	if maxCount < 1 {
		return 0
	}
	deadline := time.Now().Add(wait)
	if !g.inFlight.tryAcquire(ctx, wait) {
		return 0
	}
	rem := time.Until(deadline)
	if wait <= 0 {
		rem = 0
	}
	if !g.slots.tryAcquire(ctx, rem) {
		g.inFlight.release(1)
		return 0
	}
	reserved := 1
	for reserved < maxCount && g.inFlight.tryAcquireNow() {
		if !g.slots.tryAcquireNow() {
			g.inFlight.release(1)
			break
		}
		reserved++
	}
	return reserved
}

func (g *slotGate) release(count int) {
	if count > 0 {
		g.slots.release(count)
		g.inFlight.release(count)
	}
}

func (g *slotGate) run(fn func(freeSlot func())) {
	var held atomic.Bool
	held.Store(true)
	freeSlot := func() {
		if held.CompareAndSwap(true, false) {
			g.slots.release(1)
		}
	}
	defer func() {
		freeSlot()
		g.inFlight.release(1)
	}()
	fn(freeSlot)
}

// resize adjusts the slot and in-flight limits. Permits already held stay held after a shrink,
// so available permits may temporarily be negative until tasks finish.
func (g *slotGate) resize(oldLimit, newLimit int) {
	if newLimit > oldLimit {
		g.slots.release(newLimit - oldLimit)
		g.inFlight.release(inFlightFor(newLimit) - inFlightFor(oldLimit))
	} else if newLimit < oldLimit {
		g.slots.reducePermits(oldLimit - newLimit)
		g.inFlight.reducePermits(inFlightFor(oldLimit) - inFlightFor(newLimit))
	}
}

func (g *slotGate) availableSlots() int {
	return g.slots.available()
}

func (g *slotGate) usable() int {
	return min(g.slots.available(), g.inFlight.available())
}

func (g *slotGate) availableInFlight() int {
	return g.inFlight.available()
}

// FixedExecutor runs each task in its own goroutine, bounded by a fixed concurrency limit.
type FixedExecutor struct {
	limit    int
	gate     *slotGate
	active   atomic.Int32
	mu       sync.Mutex
	shutdown bool
	tasks    taskWaiter
}

// NewFixedExecutor constructs a FixedExecutor with the given positive concurrency limit.
func NewFixedExecutor(limit int) (*FixedExecutor, error) {
	if limit < 1 {
		return nil, btherr.Configuration("limit must be at least 1")
	}
	return &FixedExecutor{
		limit: limit,
		gate:  newSlotGate(limit),
	}, nil
}

// Limit returns the fixed concurrency limit.
func (e *FixedExecutor) Limit() (int, bool) { return e.limit, true }

// Reserve acquires up to max slots, waiting up to wait for the first.
func (e *FixedExecutor) Reserve(ctx context.Context, max int, wait time.Duration) int {
	return e.gate.reserve(ctx, max, wait)
}

// Release returns unused reserved slots.
func (e *FixedExecutor) Release(count int) {
	e.gate.release(count)
}

// Claimed is a no-op for FixedExecutor.
func (e *FixedExecutor) Claimed(_, _ int) {}

// ExecuteWithSlot runs fn in a goroutine holding one reserved slot.
func (e *FixedExecutor) ExecuteWithSlot(fn func(freeSlot func())) error {
	e.mu.Lock()
	if e.shutdown {
		e.mu.Unlock()
		e.gate.release(1)
		return ErrExecutorShutdown
	}
	e.tasks.add()
	e.mu.Unlock()

	go func() {
		e.active.Add(1)
		defer func() {
			e.active.Add(-1)
			e.tasks.done()
		}()
		e.gate.run(fn)
	}()
	return nil
}

// ActiveCount returns the number of tasks currently running or writing outcomes.
func (e *FixedExecutor) ActiveCount() int {
	return int(e.active.Load())
}

// Shutdown stops accepting new tasks.
func (e *FixedExecutor) Shutdown() {
	e.mu.Lock()
	e.shutdown = true
	e.mu.Unlock()
}

// AwaitTermination waits up to timeout (or ctx cancellation) for all submitted tasks to finish.
func (e *FixedExecutor) AwaitTermination(ctx context.Context, timeout time.Duration) bool {
	return e.tasks.wait(ctx, timeout)
}

// taskWaiter tracks in-flight goroutines without spawning waiter goroutines on AwaitTermination,
// avoiding both goroutine leaks on repeated timeouts and scheduling races when timeout <= 0.
type taskWaiter struct {
	mu    sync.Mutex
	count int
	idle  chan struct{}
}

func (w *taskWaiter) add() {
	w.mu.Lock()
	if w.count == 0 {
		w.idle = make(chan struct{})
	}
	w.count++
	w.mu.Unlock()
}

func (w *taskWaiter) done() {
	w.mu.Lock()
	w.count--
	if w.count == 0 && w.idle != nil {
		close(w.idle)
		w.idle = nil
	}
	w.mu.Unlock()
}

func (w *taskWaiter) wait(ctx context.Context, timeout time.Duration) bool {
	w.mu.Lock()
	if w.count == 0 {
		w.mu.Unlock()
		return true
	}
	if timeout <= 0 {
		w.mu.Unlock()
		return false
	}
	ch := w.idle
	w.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return false
	case <-ctx.Done():
		return false
	}
}

// ResourceSample holds normalized resource utilization readings in [0, 1] (NaN when unavailable).
type ResourceSample struct {
	CPU    float64
	Heap   float64
	System float64
}

// Memory returns the effective memory utilization: the greater of Heap and System when both are valid.
func (s ResourceSample) Memory() float64 {
	if !validSignal(s.Heap) {
		if validSignal(s.System) {
			return s.System
		}
		return math.NaN()
	}
	if validSignal(s.System) {
		return max(s.Heap, s.System)
	}
	return s.Heap
}

func validSignal(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 && v <= 1
}

// ResourceSampler supplies CPU and memory utilization samples to AdaptiveExecutor.
type ResourceSampler interface {
	Sample(nowNanos int64) ResourceSample
}

// ResourceSamplerFunc adapts a function to ResourceSampler.
type ResourceSamplerFunc func(nowNanos int64) ResourceSample

// Sample calls f(nowNanos).
func (f ResourceSamplerFunc) Sample(nowNanos int64) ResourceSample { return f(nowNanos) }

const controllerSecond = int64(time.Second)

type signalTracker struct {
	name      string
	lastValid int64
	fresh     int
	reported  bool
}

func newSignalTracker(name string, now int64) *signalTracker {
	return &signalTracker{name: name, lastValid: now}
}

func (s *signalTracker) firstUnavailable(now int64) bool {
	if s.reported || now-s.lastValid < 5*controllerSecond {
		return false
	}
	s.reported = true
	return true
}

func (s *signalTracker) update(value float64, now int64) bool {
	if !validSignal(value) {
		s.fresh = 0
		return false
	}
	if now-s.lastValid >= 5*controllerSecond {
		s.fresh = 0
	}
	s.lastValid = now
	s.fresh = min(2, s.fresh+1)
	return true
}

type controllerDecision struct {
	limit       int
	reason      string
	smoothedCPU float64
	unavailable []string
}

type optionalTime struct {
	set bool
	val int64
}

func setTime(v int64) optionalTime { return optionalTime{set: true, val: v} }

// resourceController implements the resource-targeted adaptive concurrency control loop.
// State is confined to the caller's mutex; time and measurements are injected.
type resourceController struct {
	settings         Concurrency
	cpu              *signalTracker
	heap             *signalTracker
	system           *signalTracker
	signals          []*signalTracker
	limit            int
	demand           optionalTime
	demandUsed       bool
	probe            optionalTime
	smoothedCPU      float64
	cpuHighSince     optionalTime
	memoryHighSince  optionalTime
	cpuReduction     optionalTime
	memoryReduction  optionalTime
	unknownReduction optionalTime
	lastActivity     int64
	unavailable      []string
}

func newResourceController(settings Concurrency, now int64) *resourceController {
	cpu := newSignalTracker("CPU load", now)
	heap := newSignalTracker("heap usage", now)
	var system *signalTracker
	signals := []*signalTracker{cpu, heap}
	if settings.memorySignal == MemorySignalHeapAndSystem {
		system = newSignalTracker("system memory usage", now)
		signals = append(signals, system)
	}
	return &resourceController{
		settings:     settings,
		cpu:          cpu,
		heap:         heap,
		system:       system,
		signals:      signals,
		limit:        settings.min,
		smoothedCPU:  math.NaN(),
		lastActivity: now,
	}
}

func (c *resourceController) claimed(reserved, claimed int, now int64) {
	if reserved > 0 && claimed == reserved {
		c.demand = setTime(now)
	} else {
		c.demand = optionalTime{}
	}
	c.demandUsed = false
	if claimed > 0 {
		c.lastActivity = now
	}
}

func (c *resourceController) tick(sample ResourceSample, occupied, active int, now int64) controllerDecision {
	validCPU := c.cpu.update(sample.CPU, now)
	validHeap := c.heap.update(sample.Heap, now)
	validSystem := c.system == nil || c.system.update(sample.System, now)
	mem := sample.Memory()
	validMem := validSignal(mem)

	if validCPU {
		if math.IsNaN(c.smoothedCPU) {
			c.smoothedCPU = sample.CPU
		} else {
			c.smoothedCPU = c.smoothedCPU + 0.25*(sample.CPU-c.smoothedCPU)
		}
	}
	c.cpuHighSince = sinceTime(validCPU && c.smoothedCPU > c.settings.cpuTarget+0.03, c.cpuHighSince, now)
	c.memoryHighSince = sinceTime(validMem && mem >= c.settings.memoryTarget, c.memoryHighSince, now)
	if active > 0 {
		c.lastActivity = now
	}
	c.unavailable = c.firstUnavailable(now)

	if validMem && mem >= 0.95 {
		c.memoryReduction = setTime(now)
		return c.reduce(c.settings.min, "memory emergency")
	}
	if now-c.lastActivity >= 30*controllerSecond {
		return c.reduce(c.settings.min, "idle")
	}
	if elapsedTime(c.memoryHighSince, now, controllerSecond) && readyTime(c.memoryReduction, now, controllerSecond) {
		c.memoryReduction = setTime(now)
		return c.reduce(c.percentReduction(25), "memory target")
	}
	if elapsedTime(c.cpuHighSince, now, controllerSecond) && readyTime(c.cpuReduction, now, controllerSecond) {
		c.cpuReduction = setTime(now)
		return c.reduce(c.percentReduction(20), "CPU target")
	}
	if ((!validCPU && now-c.cpu.lastValid >= 5*controllerSecond) ||
		(!validHeap && now-c.heap.lastValid >= 5*controllerSecond) ||
		(!validSystem && now-c.system.lastValid >= 5*controllerSecond)) &&
		readyTime(c.unknownReduction, now, controllerSecond) {
		c.unknownReduction = setTime(now)
		return c.reduce(c.percentReduction(25), "unknown resource signal")
	}
	if occupied >= c.limit &&
		c.cpu.fresh >= 2 &&
		c.heap.fresh >= 2 &&
		(c.system == nil || c.system.fresh >= 2) &&
		readyTime(c.cpuReduction, now, 2*controllerSecond) &&
		readyTime(c.memoryReduction, now, 5*controllerSecond) {
		if c.demand.set && now-c.demand.val < 5*controllerSecond {
			// One step per full claim ensures slots added by the last step are filled before growing again.
			if !c.demandUsed && c.below(sample, 0.15) {
				c.demandUsed = true
				return c.grow(min(16, max(1, (int64(c.limit)+3)/4)), "resource headroom")
			}
			if !c.demandUsed && c.below(sample, 0.05) {
				c.demandUsed = true
				return c.grow(1, "near resource targets")
			}
		} else if c.below(sample, 0.05) && readyTime(c.probe, now, 5*controllerSecond) {
			c.probe = setTime(now)
			return c.grow(1, "demand probe")
		}
	}
	return c.decision("hold")
}

func (c *resourceController) firstUnavailable(now int64) []string {
	var names []string
	for _, sig := range c.signals {
		if sig.firstUnavailable(now) {
			names = append(names, sig.name)
		}
	}
	return names
}

func (c *resourceController) below(sample ResourceSample, margin float64) bool {
	cpuBand := c.settings.cpuTarget - margin*min(1.0, c.settings.cpuTarget/0.2)
	memBand := c.settings.memoryTarget - margin*min(1.0, c.settings.memoryTarget/0.2)
	return sample.CPU <= cpuBand && c.smoothedCPU <= cpuBand && sample.Memory() <= memBand
}

func (c *resourceController) percentReduction(percent int) int {
	drop := max(int64(1), int64(c.limit)*int64(percent)/100)
	return int(max(int64(c.settings.min), int64(c.limit)-drop))
}

func (c *resourceController) reduce(value int, reason string) controllerDecision {
	c.limit = value
	return c.decision(reason)
}

func (c *resourceController) grow(increment int64, reason string) controllerDecision {
	c.limit = int(min(int64(c.settings.max), int64(c.limit)+increment))
	return c.decision(reason)
}

func (c *resourceController) decision(reason string) controllerDecision {
	return controllerDecision{
		limit:       c.limit,
		reason:      reason,
		smoothedCPU: c.smoothedCPU,
		unavailable: c.unavailable,
	}
}

func sinceTime(high bool, start optionalTime, now int64) optionalTime {
	if !high {
		return optionalTime{}
	}
	if start.set {
		return start
	}
	return setTime(now)
}

func elapsedTime(start optionalTime, now, duration int64) bool {
	return start.set && now-start.val >= duration
}

func readyTime(start optionalTime, now, duration int64) bool {
	return !start.set || elapsedTime(start, now, duration)
}

// AdaptiveExecutor runs tasks in goroutines while adjusting its concurrency limit to CPU and memory targets.
type AdaptiveExecutor struct {
	maxConcurrent atomic.Int32
	gate          *slotGate
	active        atomic.Int32
	sampler       ResourceSampler
	nanoTime      func() int64
	ctrlMu        sync.Mutex
	controller    *resourceController
	onIssue       func(detail string)
	logger        *slog.Logger

	mu          sync.Mutex
	shutdown    bool
	tasks       taskWaiter
	monitorStop chan struct{}
	monitorDone chan struct{}
}

// NewAdaptiveExecutor constructs an AdaptiveExecutor using the OS resource sampler and a 500ms monitor loop.
func NewAdaptiveExecutor(settings Concurrency, onIssue func(detail string), logger *slog.Logger) (*AdaptiveExecutor, error) {
	if !settings.adaptive {
		return nil, btherr.Configuration("adaptive concurrency settings are required")
	}
	return newAdaptiveExecutor(settings, newOSResourceSampler(settings.memorySignal), monotonicNanos, true, onIssue, logger), nil
}

func newAdaptiveExecutor(
	settings Concurrency,
	sampler ResourceSampler,
	nanoTime func() int64,
	scheduleMonitor bool,
	onIssue func(detail string),
	logger *slog.Logger,
) *AdaptiveExecutor {
	if logger == nil {
		logger = slog.Default()
	}
	if onIssue == nil {
		onIssue = func(string) {}
	}
	e := &AdaptiveExecutor{
		gate:       newSlotGate(settings.min),
		sampler:    sampler,
		nanoTime:   nanoTime,
		controller: newResourceController(settings, nanoTime()),
		onIssue:    onIssue,
		logger:     logger,
	}
	e.maxConcurrent.Store(int32(settings.min))
	if scheduleMonitor {
		e.monitorStop = make(chan struct{})
		e.monitorDone = make(chan struct{})
		go e.monitorLoop()
	}
	return e
}

func (e *AdaptiveExecutor) monitorLoop() {
	defer close(e.monitorDone)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-e.monitorStop:
			return
		case <-ticker.C:
			e.safeAdjust()
		}
	}
}

func (e *AdaptiveExecutor) safeAdjust() {
	defer func() {
		if r := recover(); r != nil {
			e.logger.Error("resource monitoring panicked, next sample runs as scheduled", "panic", r)
		}
	}()
	e.adjustThreadCount()
}

func (e *AdaptiveExecutor) adjustThreadCount() {
	e.ctrlMu.Lock()
	defer e.ctrlMu.Unlock()

	now := e.nanoTime()
	sample := e.sampler.Sample(now)
	old := int(e.maxConcurrent.Load())
	// Slots held back by the in-flight bound count as occupied.
	occupied := old - e.gate.usable()
	decision := e.controller.tick(sample, occupied, e.ActiveCount(), now)
	for _, sig := range decision.unavailable {
		detail := "The " + sig + " reading is unavailable: adaptive concurrency cannot grow and decays to its minimum while it lasts"
		e.logger.Warn(detail)
		e.onIssue(detail)
	}
	next := decision.limit
	if next != old {
		e.maxConcurrent.Store(int32(next))
		e.gate.resize(old, next)
		e.logger.Debug("adaptive concurrency changed",
			"from", old, "to", next, "reason", decision.reason,
			"cpu", sample.CPU, "smoothed_cpu", decision.smoothedCPU,
			"memory", sample.Memory(), "occupied", occupied)
	}
}

// Claimed reports the reserved and claimed counts of a completed claim attempt to the controller.
func (e *AdaptiveExecutor) Claimed(reserved, claimed int) {
	e.ctrlMu.Lock()
	e.controller.claimed(reserved, claimed, e.nanoTime())
	e.ctrlMu.Unlock()
}

// Limit returns the current adaptive concurrency limit.
func (e *AdaptiveExecutor) Limit() (int, bool) {
	return int(e.maxConcurrent.Load()), true
}

// Reserve acquires up to max slots, waiting up to wait for the first.
func (e *AdaptiveExecutor) Reserve(ctx context.Context, max int, wait time.Duration) int {
	return e.gate.reserve(ctx, max, wait)
}

// Release returns unused reserved slots.
func (e *AdaptiveExecutor) Release(count int) {
	e.gate.release(count)
}

// ExecuteWithSlot runs fn in a goroutine holding one reserved slot.
func (e *AdaptiveExecutor) ExecuteWithSlot(fn func(freeSlot func())) error {
	e.mu.Lock()
	if e.shutdown {
		e.mu.Unlock()
		e.gate.release(1)
		return ErrExecutorShutdown
	}
	e.tasks.add()
	e.mu.Unlock()

	go func() {
		e.active.Add(1)
		defer func() {
			e.active.Add(-1)
			e.tasks.done()
		}()
		e.gate.run(fn)
	}()
	return nil
}

// ActiveCount returns the number of tasks currently running or writing outcomes.
func (e *AdaptiveExecutor) ActiveCount() int {
	return int(e.active.Load())
}

// Shutdown stops the resource monitor and refuses new tasks.
func (e *AdaptiveExecutor) Shutdown() {
	e.mu.Lock()
	wasShutdown := e.shutdown
	e.shutdown = true
	stop := e.monitorStop
	e.mu.Unlock()
	if !wasShutdown && stop != nil {
		close(stop)
	}
}

// AwaitTermination waits up to timeout (or ctx cancellation) for running tasks to finish.
func (e *AdaptiveExecutor) AwaitTermination(ctx context.Context, timeout time.Duration) bool {
	ok := e.tasks.wait(ctx, timeout)
	if ok && e.monitorDone != nil {
		waitChan(e.monitorDone, min(timeout, 100*time.Millisecond))
	}
	return ok
}

type sampleWindow struct {
	readings []timedReading
}

type timedReading struct {
	at    int64
	value float64
}

func (w *sampleWindow) lowest(value float64, now int64) float64 {
	cutoff := now - 2*controllerSecond
	keep := 0
	for keep < len(w.readings) && w.readings[keep].at <= cutoff {
		keep++
	}
	if keep > 0 {
		w.readings = w.readings[keep:]
	}
	// A stale low cannot hide a currently unavailable reading.
	if !validSignal(value) {
		return math.NaN()
	}
	w.readings = append(w.readings, timedReading{at: now, value: value})
	low := w.readings[0].value
	for _, r := range w.readings[1:] {
		if r.value < low {
			low = r.value
		}
	}
	return low
}

type osResourceSampler struct {
	signal       MemorySignal
	mu           sync.Mutex
	hasCPU       bool
	prevTotal    uint64
	prevIdle     uint64
	heapWindow   sampleWindow
	systemWindow sampleWindow
}

func newOSResourceSampler(signal MemorySignal) *osResourceSampler {
	s := &osResourceSampler{signal: signal}
	if total, idle, ok := readLinuxCPUStat(); ok {
		s.hasCPU = true
		s.prevTotal = total
		s.prevIdle = idle
	}
	return s
}

func (s *osResourceSampler) Sample(nowNanos int64) ResourceSample {
	s.mu.Lock()
	defer s.mu.Unlock()

	cpuVal := s.sampleCPU()
	heapVal := s.heapWindow.lowest(readGoHeapUsage(), nowNanos)
	sysVal := math.NaN()
	if s.signal == MemorySignalHeapAndSystem {
		sysVal = s.systemWindow.lowest(readLinuxSystemMemory(), nowNanos)
	}
	return ResourceSample{CPU: cpuVal, Heap: heapVal, System: sysVal}
}

func (s *osResourceSampler) sampleCPU() float64 {
	total, idle, ok := readLinuxCPUStat()
	if !ok {
		return math.NaN()
	}
	if !s.hasCPU {
		s.hasCPU = true
		s.prevTotal = total
		s.prevIdle = idle
		return math.NaN()
	}
	if total <= s.prevTotal {
		return math.NaN()
	}
	deltaTotal := total - s.prevTotal
	var deltaIdle uint64
	if idle >= s.prevIdle {
		deltaIdle = idle - s.prevIdle
	}
	s.prevTotal = total
	s.prevIdle = idle
	if deltaIdle > deltaTotal {
		deltaIdle = deltaTotal
	}
	usage := float64(deltaTotal-deltaIdle) / float64(deltaTotal)
	if !validSignal(usage) {
		return math.NaN()
	}
	return usage
}

func readGoHeapUsage() float64 {
	samples := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/memory/classes/heap/free:bytes"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/gc/gomemlimit:bytes"},
	}
	metrics.Read(samples)
	get := func(i int) (uint64, bool) {
		if samples[i].Value.Kind() == metrics.KindUint64 {
			return samples[i].Value.Uint64(), true
		}
		return 0, false
	}
	objects, okObj := get(0)
	unused, okUnused := get(1)
	free, okFree := get(2)
	total, okTotal := get(3)
	released, okReleased := get(4)
	limit, okLimit := get(5)

	if okLimit && limit > 0 && limit < math.MaxInt64 && okTotal && okReleased {
		var used uint64
		if total > released {
			used = total - released
		}
		ratio := float64(used) / float64(limit)
		if ratio > 1.0 {
			ratio = 1.0
		}
		if validSignal(ratio) {
			return ratio
		}
	}
	if okObj && okUnused && okFree {
		committed := objects + unused + free
		if committed > 0 {
			ratio := float64(objects) / float64(committed)
			if validSignal(ratio) {
				return ratio
			}
		}
	}
	return math.NaN()
}

func readLinuxCPUStat() (total, idle uint64, ok bool) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return 0, 0, false
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	if !scanner.Scan() {
		return 0, 0, false
	}
	fields := strings.Fields(scanner.Text())
	if len(fields) < 5 || fields[0] != "cpu" {
		return 0, 0, false
	}
	var vals [8]uint64
	limit := min(len(fields)-1, len(vals))
	for i := range limit {
		v, err := strconv.ParseUint(fields[i+1], 10, 64)
		if err != nil {
			return 0, 0, false
		}
		vals[i] = v
		total += v
	}
	// idle (index 3) + iowait (index 4).
	idle = vals[3] + vals[4]
	return total, idle, true
}

func readLinuxSystemMemory() float64 {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return math.NaN()
	}
	defer f.Close()
	var memTotal, memAvail, memFree uint64
	var hasTotal, hasAvail, hasFree bool
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "MemTotal:"):
			if v, ok := parseMeminfoKB(line); ok {
				memTotal, hasTotal = v, true
			}
		case strings.HasPrefix(line, "MemAvailable:"):
			if v, ok := parseMeminfoKB(line); ok {
				memAvail, hasAvail = v, true
			}
		case strings.HasPrefix(line, "MemFree:"):
			if v, ok := parseMeminfoKB(line); ok {
				memFree, hasFree = v, true
			}
		}
		if hasTotal && hasAvail {
			break
		}
	}
	if !hasTotal || memTotal == 0 {
		return math.NaN()
	}
	var avail uint64
	switch {
	case hasAvail:
		avail = memAvail
	case hasFree:
		avail = memFree
	default:
		return math.NaN()
	}
	if avail > memTotal {
		return math.NaN()
	}
	return 1.0 - float64(avail)/float64(memTotal)
}

func parseMeminfoKB(line string) (uint64, bool) {
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return 0, false
	}
	v, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

var monotonicEpoch = time.Now()

func monotonicNanos() int64 {
	return time.Since(monotonicEpoch).Nanoseconds()
}
