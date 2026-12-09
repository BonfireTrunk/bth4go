package bth

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
	"github.com/BonfireTrunk/bth4go/internal/timeutil"
	"github.com/BonfireTrunk/bth4go/spi"
)

// RunnerOption configures a BackgroundRunner created with NewRunner.
type RunnerOption func(*runnerConfig)

type runnerConfig struct {
	registry                   *ProcessorRegistry
	jsonMapper                 JSONMapper
	clock                      Clock
	concurrency                Concurrency
	concurrencySet             bool
	executor                   Executor
	retryPolicy                RetryPolicy
	namedRetryPolicies         map[string]RetryPolicy
	queuePolicies              map[string]QueuePolicy
	runnerStaleTimeout         time.Duration
	observer                   TaskObserver
	runnerLabel                string
	succeededRetention         time.Duration
	deadRetention              time.Duration
	cancelledRetention         time.Duration
	expiredRetention           time.Duration
	keepSucceededPayload       bool
	failureDetail              FailureDetail
	purgeInterval              time.Duration
	purgeBatchSize             int
	leaseDuration              time.Duration
	defaultMaxRunTime          time.Duration
	idlePollInterval           time.Duration
	claimBatchSize             int
	shutdownTimeout            time.Duration
	serviceCheckInterval       time.Duration
	maintenanceCheckInterval   time.Duration
	scheduledTaskCheckInterval time.Duration
	scheduleCheckInterval      time.Duration
	idBlockSize                int
	defaultMaxAttempts         int
	queues                     Queues
	processQueues              []string
	logger                     *slog.Logger
	err                        error
}

func defaultRunnerLabel() string {
	host, err := os.Hostname()
	if err != nil || storedtext.IsBlank(host) {
		return fmt.Sprintf("%d@runner", os.Getpid())
	}
	label := fmt.Sprintf("%d@%s", os.Getpid(), host)
	if storedtext.UTF16Len(label) > 128 {
		return label[:128]
	}
	return label
}

func defaultRunnerConfig() *runnerConfig {
	return &runnerConfig{
		jsonMapper:                 DefaultJSONMapper(),
		clock:                      SystemClock(),
		concurrency:                DefaultConcurrency(),
		retryPolicy:                DefaultRetryPolicy(),
		namedRetryPolicies:         make(map[string]RetryPolicy),
		queuePolicies:              make(map[string]QueuePolicy),
		runnerStaleTimeout:         10 * time.Minute,
		runnerLabel:                defaultRunnerLabel(),
		succeededRetention:         10 * time.Minute,
		deadRetention:              90 * 24 * time.Hour,
		cancelledRetention:         48 * time.Hour,
		expiredRetention:           48 * time.Hour,
		keepSucceededPayload:       false,
		failureDetail:              FailureDetailFull,
		purgeInterval:              time.Minute,
		purgeBatchSize:             500,
		leaseDuration:              60 * time.Second,
		defaultMaxRunTime:          time.Hour,
		idlePollInterval:           500 * time.Millisecond,
		claimBatchSize:             32,
		shutdownTimeout:            30 * time.Second,
		serviceCheckInterval:       10 * time.Second,
		maintenanceCheckInterval:   5 * time.Second,
		scheduledTaskCheckInterval: time.Second,
		scheduleCheckInterval:      10 * time.Second,
		idBlockSize:                64,
		defaultMaxAttempts:         10,
		queues:                     DefaultQueues(),
		logger:                     slog.Default(),
	}
}

func (c *runnerConfig) setErr(err error) {
	if c.err == nil && err != nil {
		c.err = err
	}
}

func requireRunnerInterval(d, minVal time.Duration, name string) (time.Duration, error) {
	if d < minVal {
		return 0, btherr.Configurationf("%s must be at least %d ms", name, minVal.Milliseconds())
	}
	if !timeutil.FitsDuration(d) {
		return 0, btherr.Configurationf("%s must be at most %s", name, timeutil.FormatISODuration(MaxTimeFromNow))
	}
	return d, nil
}

func requireRunnerNonNegative(d time.Duration, name string) (time.Duration, error) {
	if d < 0 {
		return 0, btherr.Configuration(name + " cannot be negative")
	}
	if !timeutil.FitsDuration(d) {
		return 0, btherr.Configurationf("%s must be at most %s", name, timeutil.FormatISODuration(MaxTimeFromNow))
	}
	return d, nil
}

// WithRegistry configures the ProcessorRegistry used by the runner.
func WithRegistry(reg *ProcessorRegistry) RunnerOption {
	return func(c *runnerConfig) {
		c.registry = reg
	}
}

// WithJSONMapper configures the JSONMapper used for JSON payloads and step results (pass nil to disable).
func WithJSONMapper(m JSONMapper) RunnerOption {
	return func(c *runnerConfig) {
		c.jsonMapper = m
	}
}

// WithoutJSONMapper disables JSON mapping so only task types with custom PayloadCodecs may run.
func WithoutJSONMapper() RunnerOption {
	return func(c *runnerConfig) {
		c.jsonMapper = nil
	}
}

// WithClock sets the clock used for client timestamps, delays, and retry calculations.
func WithClock(clock Clock) RunnerOption {
	return func(c *runnerConfig) {
		if clock == nil {
			c.setErr(btherr.Configuration("clock cannot be nil"))
			return
		}
		c.clock = clock
	}
}

// WithConcurrency configures fixed or adaptive concurrency (mutually exclusive with WithExecutor).
func WithConcurrency(conc Concurrency) RunnerOption {
	return func(c *runnerConfig) {
		if !conc.adaptive && conc.limit < 1 {
			c.setErr(btherr.Configuration("concurrency must be initialized via FixedConcurrency or AdaptiveConcurrency"))
			return
		}
		c.concurrency = conc
		c.concurrencySet = true
	}
}

// WithExecutor supplies a custom Executor shut down by the runner (mutually exclusive with WithConcurrency).
func WithExecutor(exec Executor) RunnerOption {
	return func(c *runnerConfig) {
		if exec == nil {
			c.setErr(btherr.Configuration("executor cannot be nil"))
			return
		}
		c.executor = exec
	}
}

// WithRetryPolicy sets the default RetryPolicy applied when a task fails.
func WithRetryPolicy(policy RetryPolicy) RunnerOption {
	return func(c *runnerConfig) {
		if policy == nil {
			c.setErr(btherr.Configuration("retryPolicy cannot be nil"))
			return
		}
		c.retryPolicy = policy
	}
}

// WithNamedRetryPolicy registers a named RetryPolicy selectable by TaskRequest.RetryPolicy.
func WithNamedRetryPolicy(name string, policy RetryPolicy) RunnerOption {
	return func(c *runnerConfig) {
		if !isRetryPolicyName(name) {
			c.setErr(btherr.Configurationf("retry policy name must be 1 to %d characters", MaxRetryPolicyLength))
			return
		}
		if policy == nil {
			c.setErr(btherr.Configuration("retryPolicy cannot be nil"))
			return
		}
		c.namedRetryPolicies[name] = policy
	}
}

// WithQueuePolicy configures weight and per-runner concurrency cap for a processed queue.
func WithQueuePolicy(queue string, policy QueuePolicy) RunnerOption {
	return func(c *runnerConfig) {
		if storedtext.IsBlank(queue) {
			c.setErr(btherr.Configuration("queue name cannot be blank"))
			return
		}
		if policy.Weight < 1 || policy.MaxConcurrent < 0 {
			c.setErr(btherr.Configuration("invalid queue policy"))
			return
		}
		c.queuePolicies[queue] = policy
	}
}

// WithRunnerStaleTimeout sets how long stale runner rows survive before purge (default 10m, >= 3*maintenanceCheckInterval).
func WithRunnerStaleTimeout(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		if d <= 0 || !timeutil.FitsDuration(d) {
			c.setErr(btherr.Configurationf("runnerStaleTimeout must be positive and at most %s", timeutil.FormatISODuration(MaxTimeFromNow)))
			return
		}
		c.runnerStaleTimeout = d
	}
}

// WithObserver attaches a TaskObserver receiving runner lifecycle events.
func WithObserver(obs TaskObserver) RunnerOption {
	return func(c *runnerConfig) {
		c.observer = obs
	}
}

// WithRunnerLabel sets the process identifier written to the runner registry (1..128 UTF-16 code units).
func WithRunnerLabel(label string) RunnerOption {
	return func(c *runnerConfig) {
		if storedtext.IsBlank(label) || storedtext.UTF16Len(label) > 128 {
			c.setErr(btherr.Configuration("runnerLabel must be 1 to 128 characters"))
			return
		}
		if !storedtext.Storable(label) {
			c.setErr(btherr.Configuration("runnerLabel contains U+0000"))
			return
		}
		c.runnerLabel = label
	}
}

// WithSucceededRetention sets retention for succeeded tasks (0 drops immediately on ack; default 10m).
func WithSucceededRetention(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		v, err := requireRunnerNonNegative(d, "succeededRetention")
		if err != nil {
			c.setErr(err)
			return
		}
		c.succeededRetention = v
	}
}

// WithDeadRetention sets retention for dead tasks (0 drops immediately on dead transition; default 90d).
func WithDeadRetention(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		v, err := requireRunnerNonNegative(d, "deadRetention")
		if err != nil {
			c.setErr(err)
			return
		}
		c.deadRetention = v
	}
}

// WithCancelledRetention sets retention for cancelled tasks (default 48h).
func WithCancelledRetention(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		v, err := requireRunnerNonNegative(d, "cancelledRetention")
		if err != nil {
			c.setErr(err)
			return
		}
		c.cancelledRetention = v
	}
}

// WithExpiredRetention sets retention for expired tasks (default 48h).
func WithExpiredRetention(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		v, err := requireRunnerNonNegative(d, "expiredRetention")
		if err != nil {
			c.setErr(err)
			return
		}
		c.expiredRetention = v
	}
}

// WithKeepSucceededPayload preserves task payloads on succeeded tasks when true (default false).
func WithKeepSucceededPayload(keep bool) RunnerOption {
	return func(c *runnerConfig) {
		c.keepSucceededPayload = keep
	}
}

// WithFailureDetail selects whether full error details or type names only are stored and logged.
func WithFailureDetail(detail FailureDetail) RunnerOption {
	return func(c *runnerConfig) {
		if detail != FailureDetailFull && detail != FailureDetailTypeOnly {
			c.setErr(btherr.Configuration("invalid failureDetail"))
			return
		}
		c.failureDetail = detail
	}
}

// WithPurgeInterval sets the interval between purge runs (default 1m, min 1ms).
func WithPurgeInterval(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		v, err := requireRunnerInterval(d, time.Millisecond, "purgeInterval")
		if err != nil {
			c.setErr(err)
			return
		}
		c.purgeInterval = v
	}
}

// WithPurgeBatchSize sets how many rows each purge store call deletes (default 500, min 1).
func WithPurgeBatchSize(n int) RunnerOption {
	return func(c *runnerConfig) {
		if n < 1 {
			c.setErr(btherr.Configuration("purgeBatchSize must be at least 1"))
			return
		}
		c.purgeBatchSize = n
	}
}

// WithLeaseDuration sets how long a claimed task stays leased without renewal (default 60s, min 1s).
func WithLeaseDuration(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		if d < time.Second || !timeutil.FitsDuration(d) {
			c.setErr(btherr.Configurationf("leaseDuration must be at least 1 second and at most %s", timeutil.FormatISODuration(MaxTimeFromNow)))
			return
		}
		c.leaseDuration = d
	}
}

// WithDefaultMaxRunTime sets the default per-attempt run-time limit (default 1h, 1ms..MaxRunTime).
func WithDefaultMaxRunTime(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		if d <= 0 || d > MaxRunTime {
			c.setErr(btherr.Configurationf("defaultMaxRunTime must be positive and at most %s", timeutil.FormatISODuration(MaxRunTime)))
			return
		}
		c.defaultMaxRunTime = d
	}
}

// WithIdlePollInterval sets the wait after an empty claim or while waiting for a slot (default 500ms, min 10ms).
func WithIdlePollInterval(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		v, err := requireRunnerInterval(d, 10*time.Millisecond, "idlePollInterval")
		if err != nil {
			c.setErr(err)
			return
		}
		c.idlePollInterval = v
	}
}

// WithClaimBatchSize sets the maximum tasks claimed per store call (default 32, min 1).
func WithClaimBatchSize(n int) RunnerOption {
	return func(c *runnerConfig) {
		if n < 1 {
			c.setErr(btherr.Configuration("claimBatchSize must be at least 1"))
			return
		}
		c.claimBatchSize = n
	}
}

// WithShutdownTimeout sets how long Stop waits for services and running tasks (default 30s, min 0).
func WithShutdownTimeout(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		if d < 0 {
			c.setErr(btherr.Configuration("shutdownTimeout cannot be negative"))
			return
		}
		c.shutdownTimeout = d
	}
}

// WithServiceCheckInterval sets the service health check interval (default 10s, min 1ms).
func WithServiceCheckInterval(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		v, err := requireRunnerInterval(d, time.Millisecond, "serviceCheckInterval")
		if err != nil {
			c.setErr(err)
			return
		}
		c.serviceCheckInterval = v
	}
}

// WithMaintenanceCheckInterval sets how often expired leases, missed starts, and heartbeats run (default 5s, min 1s).
func WithMaintenanceCheckInterval(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		v, err := requireRunnerInterval(d, time.Second, "maintenanceCheckInterval")
		if err != nil {
			c.setErr(err)
			return
		}
		c.maintenanceCheckInterval = v
	}
}

// WithScheduledTaskCheckInterval sets the maximum sleep between scheduled task promotions (default 1s, min 10ms).
func WithScheduledTaskCheckInterval(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		v, err := requireRunnerInterval(d, 10*time.Millisecond, "scheduledTaskCheckInterval")
		if err != nil {
			c.setErr(err)
			return
		}
		c.scheduledTaskCheckInterval = v
	}
}

// WithScheduleCheckInterval sets how often recurring schedules are checked (default 10s, min 10ms).
func WithScheduleCheckInterval(d time.Duration) RunnerOption {
	return func(c *runnerConfig) {
		v, err := requireRunnerInterval(d, 10*time.Millisecond, "scheduleCheckInterval")
		if err != nil {
			c.setErr(err)
			return
		}
		c.scheduleCheckInterval = v
	}
}

// WithIDBlockSize sets how many task IDs the embedded client reserves per store call (default 64, 1..100000).
func WithIDBlockSize(n int) RunnerOption {
	return func(c *runnerConfig) {
		if n < 1 || n > 100_000 {
			c.setErr(btherr.Configuration("idBlockSize must be 1 to 100000"))
			return
		}
		c.idBlockSize = n
	}
}

// WithDefaultMaxAttempts sets the default maxAttempts for the embedded client (default 10, 1..32767).
func WithDefaultMaxAttempts(n int) RunnerOption {
	return func(c *runnerConfig) {
		if n < 1 || n > MaxAttempts {
			c.setErr(btherr.Configurationf("defaultMaxAttempts must be 1 to %d", MaxAttempts))
			return
		}
		c.defaultMaxAttempts = n
	}
}

// WithQueues sets the application queues and default queue shared with producers.
func WithQueues(q Queues) RunnerOption {
	return func(c *runnerConfig) {
		if len(q.Names()) == 0 {
			c.setErr(btherr.Configuration("queues cannot be empty"))
			return
		}
		c.queues = q
	}
}

// WithProcessQueues restricts which queues this runner claims from (in round-robin order).
func WithProcessQueues(queues ...string) RunnerOption {
	return func(c *runnerConfig) {
		if len(queues) == 0 {
			c.setErr(btherr.Configuration("queues to process cannot be empty"))
			return
		}
		c.processQueues = slices.Clone(queues)
	}
}

// WithLogger sets the slog.Logger used by the runner and its embedded client.
func WithLogger(logger *slog.Logger) RunnerOption {
	return func(c *runnerConfig) {
		if logger == nil {
			c.setErr(btherr.Configuration("logger cannot be nil"))
			return
		}
		c.logger = logger
	}
}

// BackgroundRunner claims tasks, executes registered processors, promotes scheduled tasks,
// fires recurring schedules, and runs store maintenance.
type BackgroundRunner struct {
	cfg          *runnerConfig
	store        spi.FullStore
	registry     *ProcessorRegistry
	client       *TaskClient
	names        *names
	observer     *observers
	taskExecutor Executor
	queues       *queuesHolder
	status       *runnerStatus
	policies     *retryPolicies
	admin        AdminOps

	started          atomic.Bool
	stopped          atomic.Bool
	stopRequested    atomic.Bool
	stopSequenceDone atomic.Bool
	runnerID         atomic.Int64

	// Single-token channel lock so Stop can acquire with a monotonic deadline.
	lifecycleLock chan struct{}
	admission     *admission
	reservations  *queueReservations

	svcMu         sync.Mutex
	serviceCancel context.CancelFunc
	leaseCancel   context.CancelFunc
	processor     *taskProcessorService
	scheduled     *scheduledTaskService
	recurring     *recurringTaskService
	maintenance   *maintenanceService
}

// NewRunner initializes the store schema and builds a BackgroundRunner ready for processor registration and Start.
func NewRunner(ctx context.Context, store spi.FullStore, opts ...RunnerOption) (*BackgroundRunner, error) {
	if store == nil {
		return nil, btherr.Configuration("cannot build runner without a store")
	}
	cfg := defaultRunnerConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	if cfg.err != nil {
		return nil, cfg.err
	}
	if cfg.concurrencySet && cfg.executor != nil {
		return nil, btherr.Configuration("set concurrency or executor, not both")
	}
	if cfg.runnerStaleTimeout < cfg.maintenanceCheckInterval*3 {
		return nil, btherr.Configuration("runnerStaleTimeout must be at least three times maintenanceCheckInterval")
	}
	qh, err := newQueuesHolder(cfg.queues, cfg.processQueues)
	if err != nil {
		return nil, err
	}
	for q := range cfg.queuePolicies {
		if !slices.Contains(qh.queuesToProcess, q) {
			return nil, btherr.Configurationf("queue policy for %s, which this runner does not process", q)
		}
	}

	nm := newNames(store)
	clientCfg := defaultClientConfig()
	clientCfg.queues = cfg.queues
	clientCfg.queuesHolder = qh
	clientCfg.names = nm
	clientCfg.jsonMapper = cfg.jsonMapper
	clientCfg.clock = cfg.clock
	clientCfg.idBlockSize = cfg.idBlockSize
	clientCfg.defaultMaxAttempts = cfg.defaultMaxAttempts
	clientCfg.logger = cfg.logger

	client, err := newClientWithConfig(ctx, store, clientCfg)
	if err != nil {
		return nil, err
	}

	reg := cfg.registry
	if reg == nil {
		reg = NewProcessorRegistry()
	}
	st := newRunnerStatus(cfg.clock)

	var exec Executor
	if cfg.executor != nil {
		exec = cfg.executor
	} else if cfg.concurrency.adaptive {
		exec, err = NewAdaptiveExecutor(cfg.concurrency, func(detail string) {
			st.issue(IssueResourceSignalUnavailable, detail, nil)
		}, cfg.logger)
		if err != nil {
			return nil, err
		}
	} else {
		exec, err = NewFixedExecutor(cfg.concurrency.limit)
		if err != nil {
			return nil, err
		}
	}

	lock := make(chan struct{}, 1)
	lock <- struct{}{}

	r := &BackgroundRunner{
		cfg:           cfg,
		store:         store,
		registry:      reg,
		client:        client,
		names:         nm,
		observer:      newObservers(cfg.observer, cfg.logger),
		taskExecutor:  exec,
		queues:        qh,
		status:        st,
		policies:      newRetryPolicies(cfg.retryPolicy, cfg.namedRetryPolicies),
		lifecycleLock: lock,
		admission:     newAdmission(),
		reservations:  newQueueReservations(),
	}
	r.admin = newDefaultAdminOps(store, nm, cfg.clock, r.Health, r.Issues)
	return r, nil
}

// Client returns the TaskClient sharing this runner's store, queue configuration, and name cache.
func (r *BackgroundRunner) Client() *TaskClient { return r.client }

// Registry returns the ProcessorRegistry where task processors must be registered before Start.
func (r *BackgroundRunner) Registry() *ProcessorRegistry { return r.registry }

// Admin returns operator AdminOps including this runner's Health and Issues.
func (r *BackgroundRunner) Admin() AdminOps { return r.admin }

// RunnerID returns this runner's allocated ID (0 before Start).
func (r *BackgroundRunner) RunnerID() int { return int(r.runnerID.Load()) }

// RunningTasks returns the number of tasks currently running or writing outcomes on this runner.
func (r *BackgroundRunner) RunningTasks() int { return r.admission.running() }

// AbandonedAttempts returns the count of overrunning attempts whose leases are no longer renewed.
func (r *BackgroundRunner) AbandonedAttempts() int { return r.reservations.abandonedCount() }

// ConcurrencyLimit returns the executor's current concurrency limit and true when exposed.
func (r *BackgroundRunner) ConcurrencyLimit() (int, bool) {
	if r.taskExecutor == nil {
		return 0, false
	}
	return r.taskExecutor.Limit()
}

// Health returns a point-in-time health snapshot of this runner.
func (r *BackgroundRunner) Health() RunnerHealth {
	var st RunnerHealthStatus
	switch {
	case r.stopped.Load():
		if r.ended() {
			st = RunnerStatusStopped
		} else {
			st = RunnerStatusStopping
		}
	case !r.started.Load():
		st = RunnerStatusNew
	case r.admission.quiet():
		st = RunnerStatusQuiet
	default:
		st = RunnerStatusRunning
	}
	return RunnerHealth{
		Status:            st,
		RunnerID:          r.RunnerID(),
		RunningTasks:      r.admission.running(),
		AbandonedAttempts: r.reservations.abandonedCount(),
		LastClaimAt:       r.status.lastClaim(),
		LastMaintenanceAt: r.status.lastMaintenance(),
		LastStoreErrorAt:  r.status.lastErrorAt(),
		LastStoreError:    r.status.lastErrorText(),
		IssueCount:        r.status.issueCount(),
	}
}

// Issues returns up to the last 100 operational issues noticed by this runner, oldest first.
func (r *BackgroundRunner) Issues() []Issue {
	return r.status.snapshotIssues()
}

// Start freezes the registry, registers this runner in the store, and starts all background services.
// If startup fails (for example on a transient store error), partial services are torn down so Start may be retried.
func (r *BackgroundRunner) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.requireNotStopped(); err != nil {
		return err
	}
	if r.registry.IsEmpty() {
		return btherr.Configuration("no task processor registered; register processors before Start()")
	}
	if err := r.requireMapperForJSONTypes(); err != nil {
		return err
	}
	if !r.started.CompareAndSwap(false, true) {
		return nil
	}

	<-r.lifecycleLock
	defer func() { r.lifecycleLock <- struct{}{} }()

	if r.stopRequested.Load() {
		r.started.Store(false)
		return r.requireNotStopped()
	}
	if err := r.startServices(ctx); err != nil {
		r.abandonStart()
		r.started.Store(false)
		return err
	}
	return nil
}

func (r *BackgroundRunner) startServices(ctx context.Context) error {
	r.registry.Freeze()

	queueIDs := make([]int, 0, len(r.queues.queuesToProcess))
	queueIDSet := make(map[int]struct{}, len(r.queues.queuesToProcess))
	for _, q := range r.queues.queuesToProcess {
		id, err := r.names.queueID(ctx, q)
		if err != nil {
			return err
		}
		queueIDs = append(queueIDs, id)
		queueIDSet[id] = struct{}{}
	}

	policiesByID := make(map[int]QueuePolicy, len(r.cfg.queuePolicies))
	for q, p := range r.cfg.queuePolicies {
		id, err := r.names.queueID(ctx, q)
		if err != nil {
			return err
		}
		policiesByID[id] = p
	}

	typeNames := r.registry.TypeNames()
	typeIDSet := make(map[int]struct{}, len(typeNames))
	for _, tn := range typeNames {
		id, err := r.names.typeID(ctx, tn)
		if err != nil {
			return err
		}
		typeIDSet[id] = struct{}{}
	}

	runnerID, err := r.store.AllocateRunnerID(ctx, r.cfg.runnerLabel, queueIDSet, typeIDSet)
	if err != nil {
		return err
	}
	r.runnerID.Store(int64(runnerID))

	if r.stopRequested.Load() {
		r.cfg.logger.Warn("background runner was stopped before it finished starting")
		return nil
	}

	serviceCtx, serviceCancel := context.WithCancel(context.Background())
	leaseCtx, leaseCancel := context.WithCancel(context.Background())

	keepSucceeded := r.cfg.succeededRetention > 0
	keepDead := r.cfg.deadRetention > 0
	execSettings := &executionSettings{
		store:         r.store,
		inspection:    r.store,
		names:         r.names,
		codecs:        r.client.codecs,
		registry:      r.registry,
		retryPolicies: r.policies,
		observer:      r.observer,
		clock:         r.cfg.clock,
		status:        r.status,
		keepSucceeded: keepSucceeded,
		keepPayload:   r.cfg.keepSucceededPayload,
		keepDead:      keepDead,
		failureDetail: r.cfg.failureDetail,
		acks:          newAckBatcher(r.store, keepSucceeded, r.cfg.keepSucceededPayload),
		logger:        r.cfg.logger,
	}

	serviceBatch := min(1_000_000, r.cfg.claimBatchSize*4)
	scheduled := newScheduledTaskService(r.store, r.cfg.clock, r.status, r.cfg.scheduledTaskCheckInterval, serviceBatch, r.cfg.logger)
	recurring := newRecurringTaskService(r.store, r.store, r.client.ids, r.observer, r.cfg.clock, r.status, r.cfg.scheduleCheckInterval, serviceBatch, r.cfg.logger)
	retention := map[TaskState]time.Duration{
		StateSucceeded: r.cfg.succeededRetention,
		StateDead:      r.cfg.deadRetention,
		StateCancelled: r.cfg.cancelledRetention,
		StateExpired:   r.cfg.expiredRetention,
	}
	maintenance := newMaintenanceService(
		r.store, r.names, r.policies, r.observer, r.cfg.clock, r.status,
		r.cfg.maintenanceCheckInterval, r.cfg.purgeInterval, retention,
		keepDead, r.cfg.failureDetail, serviceBatch, r.cfg.purgeBatchSize,
		runnerID, r.cfg.runnerLabel, queueIDSet, typeIDSet,
		r.admission.running, func() bool { return !r.admission.quiet() && !r.stopRequested.Load() },
		r.cfg.runnerStaleTimeout, monotonicNanos, r.cfg.logger,
	)

	r.svcMu.Lock()
	r.serviceCancel = serviceCancel
	r.leaseCancel = leaseCancel
	r.scheduled = scheduled
	r.recurring = recurring
	r.maintenance = maintenance
	r.svcMu.Unlock()

	scheduled.start(serviceCtx)
	recurring.start(serviceCtx)
	maintenance.start(leaseCtx)
	maintenance.heartbeatNow()

	if r.stopRequested.Load() {
		r.cfg.logger.Warn("background runner was stopped while starting")
		r.abandonStart()
		return nil
	}

	processor := newTaskProcessorService(
		r.taskExecutor, execSettings, queueIDs, policiesByID, typeIDSet, runnerID,
		r.cfg.leaseDuration, r.cfg.defaultMaxRunTime, r.cfg.idlePollInterval, r.cfg.claimBatchSize,
		r.admission, r.reservations, monotonicNanos, r.cfg.logger,
	)
	r.svcMu.Lock()
	r.processor = processor
	r.svcMu.Unlock()
	processor.start(serviceCtx, leaseCtx)

	info := r.store.Info()
	r.cfg.logger.Info("background runner started", "runner", runnerID, "engine", info.Engine, "schema", info.SchemaVersion)
	return nil
}

func (r *BackgroundRunner) requireNotStopped() error {
	if r.stopped.Load() {
		return btherr.IllegalState("background runner was stopped and cannot be started again; build a new runner")
	}
	return nil
}

func (r *BackgroundRunner) requireMapperForJSONTypes() error {
	if r.cfg.jsonMapper != nil {
		return nil
	}
	for _, name := range r.registry.TypeNames() {
		reg := r.registry.get(name)
		if reg != nil && reg.taskType.HasPayload() && !reg.taskType.HasCodec() {
			return btherr.Configurationf(
				"task type %s has a JSON payload and the runner has no JSONMapper; set one or give the type a codec",
				name,
			)
		}
	}
	return nil
}

func (r *BackgroundRunner) abandonStart() {
	deadline := time.Now().Add(boundedWait(r.cfg.shutdownTimeout))

	r.svcMu.Lock()
	sc := r.serviceCancel
	lc := r.leaseCancel
	proc := r.processor
	sched := r.scheduled
	rec := r.recurring
	maint := r.maintenance
	r.serviceCancel = nil
	r.leaseCancel = nil
	r.processor = nil
	r.scheduled = nil
	r.recurring = nil
	r.maintenance = nil
	r.svcMu.Unlock()

	if sc != nil {
		sc()
	}
	if maint != nil {
		maint.stop()
	}
	if proc != nil {
		proc.waitClaimDone(time.Until(deadline))
	}
	if sched != nil {
		sched.waitDone(time.Until(deadline))
	}
	if rec != nil {
		rec.waitDone(time.Until(deadline))
	}
	if maint != nil {
		maint.waitDone(time.Until(deadline))
	}
	if lc != nil {
		lc()
	}
	if proc != nil {
		proc.waitRenewDone(time.Until(deadline))
	}
	r.runnerID.Store(0)
}

// Quiet stops claiming new tasks while running tasks finish and maintenance continues.
func (r *BackgroundRunner) Quiet() {
	r.admission.setQuiet(true)
	r.svcMu.Lock()
	maint := r.maintenance
	r.svcMu.Unlock()
	if maint != nil {
		maint.heartbeatNow()
	}
	r.cfg.logger.Info("background runner is quiet")
}

// Resume resumes claiming tasks after Quiet.
func (r *BackgroundRunner) Resume() {
	r.admission.setQuiet(false)
	r.svcMu.Lock()
	maint := r.maintenance
	r.svcMu.Unlock()
	if maint != nil {
		maint.heartbeatNow()
	}
	r.cfg.logger.Info("background runner resumed")
}

// IsQuiet reports whether this runner is currently quiet.
func (r *BackgroundRunner) IsQuiet() bool {
	return r.admission.quiet()
}

// Drain quiets the runner and waits until no task or claim is in flight, or until timeout/ctx expires.
func (r *BackgroundRunner) Drain(ctx context.Context, timeout time.Duration) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	r.Quiet()
	deadline := time.Now().Add(boundedWait(timeout))
	for !r.admission.idle() {
		rem := time.Until(deadline)
		if rem <= 0 {
			return false
		}
		step := min(20*time.Millisecond, rem)
		if !sleepContext(ctx, step) {
			return r.admission.idle()
		}
	}
	return true
}

// Stop stops claiming and all background services, shuts down the executor, and waits up to shutdownTimeout
// (while continuing to renew leases of running tasks) for running tasks to finish.
// Returns true when every service, claim, and running task has exited.
func (r *BackgroundRunner) Stop(ctx context.Context) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	if !r.stopped.CompareAndSwap(false, true) {
		return r.ended()
	}
	func() {
		defer r.stopSequenceDone.Store(true)
		r.shutDown(ctx)
	}()
	return r.ended()
}

func (r *BackgroundRunner) shutDown(ctx context.Context) {
	r.cfg.logger.Info("stopping background runner")
	deadline := time.Now().Add(boundedWait(r.cfg.shutdownTimeout))
	r.stopRequested.Store(true)

	locked := r.tryAcquireLifecycleLock(ctx, time.Until(deadline))
	r.svcMu.Lock()
	sc := r.serviceCancel
	lc := r.leaseCancel
	proc := r.processor
	sched := r.scheduled
	rec := r.recurring
	maint := r.maintenance
	r.svcMu.Unlock()

	if sc != nil {
		sc()
	}
	if maint != nil {
		maint.stop()
	}
	if locked {
		r.lifecycleLock <- struct{}{}
	}

	if proc != nil {
		proc.waitClaimDone(remainingWait(ctx, deadline))
	}
	if sched != nil {
		sched.waitDone(remainingWait(ctx, deadline))
	}
	if rec != nil {
		rec.waitDone(remainingWait(ctx, deadline))
	}
	if maint != nil {
		maint.waitDone(remainingWait(ctx, deadline))
	}

	// Running tasks keep renewing leases on leaseCtx while draining up to the shutdown deadline.
	r.taskExecutor.Shutdown()
	if r.taskExecutor.AwaitTermination(ctx, remainingWait(ctx, deadline)) {
		r.cfg.logger.Info("background runner stopped")
	} else {
		r.cfg.logger.Warn("tasks still running after shutdown timeout; runner stays STOPPING until they end",
			"timeout", r.cfg.shutdownTimeout)
	}

	if lc != nil {
		lc()
	}
	if proc != nil {
		wait := max(remainingWait(ctx, deadline), 100*time.Millisecond)
		proc.waitRenewDone(wait)
	}
}

// Close stops the runner using a background context.
func (r *BackgroundRunner) Close() error {
	r.Stop(context.Background())
	return nil
}

func (r *BackgroundRunner) ended() bool {
	if !r.stopSequenceDone.Load() || !r.admission.idle() {
		return false
	}
	r.svcMu.Lock()
	proc := r.processor
	sched := r.scheduled
	rec := r.recurring
	maint := r.maintenance
	r.svcMu.Unlock()

	if proc != nil && !proc.isDone() {
		return false
	}
	if sched != nil && !sched.isDone() {
		return false
	}
	if rec != nil && !rec.isDone() {
		return false
	}
	if maint != nil && !maint.isDone() {
		return false
	}
	return true
}

func (r *BackgroundRunner) tryAcquireLifecycleLock(ctx context.Context, timeout time.Duration) bool {
	select {
	case <-r.lifecycleLock:
		return true
	default:
	}
	if timeout <= 0 {
		return false
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-r.lifecycleLock:
		return true
	case <-timer.C:
		return false
	case <-ctx.Done():
		return false
	}
}

func boundedWait(d time.Duration) time.Duration {
	if d < 0 {
		return 0
	}
	if d > MaxTimeFromNow {
		return MaxTimeFromNow
	}
	return d
}

func remainingWait(ctx context.Context, deadline time.Time) time.Duration {
	if ctx.Err() != nil {
		return 0
	}
	rem := time.Until(deadline)
	if rem < 0 {
		return 0
	}
	return rem
}
