package bth

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
)

const (
	// DefaultQueueName is the queue used when no Queues value is configured.
	DefaultQueueName   = "general"
	maxQueueNameLength = 128
)

// Queues holds the immutable set of queue names and the default queue shared by producers and runners.
type Queues struct {
	names        []string
	defaultQueue string
}

// DefaultQueues returns a Queues containing only "general".
func DefaultQueues() Queues {
	return Queues{names: []string{DefaultQueueName}, defaultQueue: DefaultQueueName}
}

// NewQueues creates a Queues value with the first name as default.
func NewQueues(first string, more ...string) (Queues, error) {
	all := make([]string, 0, 1+len(more))
	all = append(all, first)
	all = append(all, more...)
	return NewQueuesFromSlice(all)
}

// MustQueues calls NewQueues and panics on invalid configuration.
func MustQueues(first string, more ...string) Queues {
	q, err := NewQueues(first, more...)
	if err != nil {
		panic(err)
	}
	return q
}

// NewQueuesFromSlice creates a Queues value from a non-empty list of distinct valid queue names.
func NewQueuesFromSlice(names []string) (Queues, error) {
	if len(names) == 0 {
		return Queues{}, btherr.Configuration("at least one queue name is required")
	}
	seen := make(map[string]struct{}, len(names))
	out := make([]string, 0, len(names))
	for _, n := range names {
		if err := requireQueueName(n); err != nil {
			return Queues{}, err
		}
		if _, dup := seen[n]; dup {
			return Queues{}, btherr.Configurationf("duplicate queue name: %s", n)
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	return Queues{names: out, defaultQueue: out[0]}, nil
}

// WithDefault returns a copy of q whose default queue is name.
func (q Queues) WithDefault(name string) (Queues, error) {
	if !slices.Contains(q.names, name) {
		return Queues{}, btherr.Configurationf("default queue %q is not in queues", name)
	}
	return Queues{names: slices.Clone(q.names), defaultQueue: name}, nil
}

// Names returns a copy of the queue names in declaration order.
func (q Queues) Names() []string { return slices.Clone(q.names) }

// DefaultQueue returns the default queue name.
func (q Queues) DefaultQueue() string { return q.defaultQueue }

func requireQueueName(name string) error {
	if storedtext.IsBlank(name) || storedtext.UTF16Len(name) > maxQueueNameLength {
		return btherr.Configurationf("queue names must be 1 to %d characters", maxQueueNameLength)
	}
	if !storedtext.Storable(name) {
		return btherr.Configuration("queue name contains U+0000")
	}
	return nil
}

// QueuePolicy configures weighted fair sharing and per-runner concurrency capping for one queue.
type QueuePolicy struct {
	Weight        int
	MaxConcurrent int
}

// DefaultQueuePolicy returns the default QueuePolicy: weight 1 and no concurrency cap (MaxConcurrent = 0).
func DefaultQueuePolicy() QueuePolicy {
	return QueuePolicy{Weight: 1, MaxConcurrent: 0}
}

// NewQueuePolicy validates and constructs a QueuePolicy.
func NewQueuePolicy(weight, maxConcurrent int) (QueuePolicy, error) {
	if weight < 1 {
		return QueuePolicy{}, btherr.Configuration("queue weight must be at least 1")
	}
	if maxConcurrent < 0 {
		return QueuePolicy{}, btherr.Configuration("queue maxConcurrent cannot be negative")
	}
	return QueuePolicy{Weight: weight, MaxConcurrent: maxConcurrent}, nil
}

// QueuePolicyOfWeight returns a QueuePolicy with the given weight and no concurrency cap.
func QueuePolicyOfWeight(weight int) (QueuePolicy, error) {
	return NewQueuePolicy(weight, 0)
}

// QueuePolicyOfMaxConcurrent returns a QueuePolicy with weight 1 and the given concurrency cap.
func QueuePolicyOfMaxConcurrent(maxConcurrent int) (QueuePolicy, error) {
	return NewQueuePolicy(1, maxConcurrent)
}

type queuesHolder struct {
	defaultQueue    string
	availableQueues map[string]struct{}
	queuesToProcess []string
}

func newQueuesHolder(q Queues, processQueues []string) (*queuesHolder, error) {
	if len(q.names) == 0 {
		q = DefaultQueues()
	}
	avail := make(map[string]struct{}, len(q.names))
	for _, n := range q.names {
		avail[n] = struct{}{}
	}
	var toProcess []string
	if processQueues == nil {
		toProcess = slices.Clone(q.names)
	} else {
		if len(processQueues) == 0 {
			return nil, btherr.Configuration("processQueues must not be empty")
		}
		toProcess = make([]string, len(processQueues))
		for i, n := range processQueues {
			if _, ok := avail[n]; !ok {
				return nil, btherr.Configurationf("process queue %q is not in available queues", n)
			}
			toProcess[i] = n
		}
	}
	return &queuesHolder{
		defaultQueue:    q.defaultQueue,
		availableQueues: avail,
		queuesToProcess: toProcess,
	}, nil
}

func (h *queuesHolder) validQueue(queueName *string) (string, error) {
	if queueName == nil || storedtext.IsBlank(*queueName) {
		return h.defaultQueue, nil
	}
	if _, ok := h.availableQueues[*queueName]; ok {
		return *queueName, nil
	}
	return "", btherr.Validationf("queue name is not in available list: %s", *queueName)
}

type queueReservations struct {
	mu        sync.Mutex
	held      map[*taskExecution]bool
	perQueue  map[int]int
	abandoned map[*taskExecution]struct{}
	slotFreed chan struct{}
}

func newQueueReservations() *queueReservations {
	return &queueReservations{
		held:      make(map[*taskExecution]bool),
		perQueue:  make(map[int]int),
		abandoned: make(map[*taskExecution]struct{}),
		slotFreed: make(chan struct{}, 1),
	}
}

func (r *queueReservations) reserve(exec *taskExecution, capped bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.held[exec]; !exists {
		r.held[exec] = capped
		r.perQueue[exec.queueID()]++
	}
}

func (r *queueReservations) release(exec *taskExecution) {
	r.mu.Lock()
	capped, exists := r.held[exec]
	if exists {
		delete(r.held, exec)
		r.perQueue[exec.queueID()]--
		if r.perQueue[exec.queueID()] <= 0 {
			delete(r.perQueue, exec.queueID())
		}
	}
	delete(r.abandoned, exec)
	r.mu.Unlock()
	if exists && capped {
		select {
		case r.slotFreed <- struct{}{}:
		default:
		}
	}
}

func (r *queueReservations) abandon(exec *taskExecution) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.held[exec]; !exists {
		return false
	}
	if _, already := r.abandoned[exec]; already {
		return false
	}
	r.abandoned[exec] = struct{}{}
	return true
}

func (r *queueReservations) abandonedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.abandoned)
}

func (r *queueReservations) running(queueID int) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.perQueue[queueID]
}

func (r *queueReservations) drainSignal() {
	select {
	case <-r.slotFreed:
	default:
	}
}

func (r *queueReservations) awaitSlot(stop <-chan struct{}, timeout time.Duration) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-r.slotFreed:
	case <-timer.C:
	case <-stop:
	}
}

type admission struct {
	quietFlag atomic.Bool
	claims    atomic.Int32
	mu        sync.Mutex
	attempts  map[*taskExecution]struct{}
}

func newAdmission() *admission {
	return &admission{attempts: make(map[*taskExecution]struct{})}
}

func (a *admission) quiet() bool     { return a.quietFlag.Load() }
func (a *admission) setQuiet(q bool) { a.quietFlag.Store(q) }
func (a *admission) enterClaim() bool {
	a.claims.Add(1)
	if !a.quietFlag.Load() {
		return true
	}
	a.claims.Add(-1)
	return false
}
func (a *admission) exitClaim() { a.claims.Add(-1) }

func (a *admission) started(exec *taskExecution) {
	a.mu.Lock()
	a.attempts[exec] = struct{}{}
	a.mu.Unlock()
}

func (a *admission) finished(exec *taskExecution) {
	a.mu.Lock()
	delete(a.attempts, exec)
	a.mu.Unlock()
}

func (a *admission) snapshot() []*taskExecution {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]*taskExecution, 0, len(a.attempts))
	for e := range a.attempts {
		out = append(out, e)
	}
	return out
}

func (a *admission) running() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.attempts)
}

func (a *admission) idle() bool {
	a.mu.Lock()
	empty := len(a.attempts) == 0
	a.mu.Unlock()
	return a.claims.Load() == 0 && empty
}
