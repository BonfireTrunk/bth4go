package bth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/cron"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
	"github.com/BonfireTrunk/bth4go/internal/timeutil"
	"github.com/BonfireTrunk/bth4go/spi"
)

const (
	enqueueChunkSize = 500
	maxIDTries       = 3
	idTakenMessage   = "generated task ids were already in use after 3 tries"
)

// ClientOption configures a TaskClient created with NewClient.
type ClientOption func(*clientConfig)

type clientConfig struct {
	queues             Queues
	queuesHolder       *queuesHolder
	names              *names
	jsonMapper         JSONMapper
	clock              Clock
	idBlockSize        int
	defaultMaxAttempts int
	retryPolicyNames   map[string]struct{}
	logger             *slog.Logger
	err                error
}

func defaultClientConfig() *clientConfig {
	return &clientConfig{
		queues:             DefaultQueues(),
		jsonMapper:         DefaultJSONMapper(),
		clock:              SystemClock(),
		idBlockSize:        64,
		defaultMaxAttempts: 10,
		retryPolicyNames:   make(map[string]struct{}),
		logger:             slog.Default(),
	}
}

func (c *clientConfig) setErr(err error) {
	if c.err == nil && err != nil {
		c.err = err
	}
}

// WithClientQueues configures the queues tasks may be enqueued to and the default queue.
func WithClientQueues(q Queues) ClientOption {
	return func(c *clientConfig) {
		if len(q.Names()) == 0 {
			c.setErr(btherr.Configuration("queues cannot be empty"))
			return
		}
		c.queues = q
	}
}

// WithClientJSONMapper sets the JSONMapper used for JSON payloads (pass nil to disable JSON mapping).
func WithClientJSONMapper(m JSONMapper) ClientOption {
	return func(c *clientConfig) {
		c.jsonMapper = m
	}
}

// WithoutClientJSONMapper disables the default JSONMapper so only custom PayloadCodecs are accepted.
func WithoutClientJSONMapper() ClientOption {
	return func(c *clientConfig) {
		c.jsonMapper = nil
	}
}

// WithClientClock sets the clock used for createdAt, delays, and schedule fire calculations.
func WithClientClock(clock Clock) ClientOption {
	return func(c *clientConfig) {
		if clock == nil {
			c.setErr(btherr.Configuration("clock cannot be nil"))
			return
		}
		c.clock = clock
	}
}

// WithClientIDBlockSize sets how many task IDs are reserved per store call (1..100000, default 64).
func WithClientIDBlockSize(size int) ClientOption {
	return func(c *clientConfig) {
		if size < 1 || size > 100_000 {
			c.setErr(btherr.Configuration("idBlockSize must be 1 to 100000"))
			return
		}
		c.idBlockSize = size
	}
}

// WithClientDefaultMaxAttempts sets the default maxAttempts for requests without an explicit value (1..32767, default 10).
func WithClientDefaultMaxAttempts(n int) ClientOption {
	return func(c *clientConfig) {
		if n < 1 || n > MaxAttempts {
			c.setErr(btherr.Configurationf("defaultMaxAttempts must be 1 to %d", MaxAttempts))
			return
		}
		c.defaultMaxAttempts = n
	}
}

// WithClientRetryPolicyNames restricts request RetryPolicy names to the configured set.
// When non-empty, requests naming any policy outside this set fail with a ValidationError.
func WithClientRetryPolicyNames(policyNames ...string) ClientOption {
	return func(c *clientConfig) {
		for _, name := range policyNames {
			if !isRetryPolicyName(name) {
				c.setErr(btherr.Configurationf("retry policy name must be 1 to %d characters", MaxRetryPolicyLength))
				return
			}
			c.retryPolicyNames[name] = struct{}{}
		}
	}
}

// WithClientLogger sets the slog.Logger used by the client.
func WithClientLogger(logger *slog.Logger) ClientOption {
	return func(c *clientConfig) {
		if logger == nil {
			c.setErr(btherr.Configuration("logger cannot be nil"))
			return
		}
		c.logger = logger
	}
}

// TaskClient is the thread-safe producer client for enqueueing tasks, managing recurring schedules, and inspecting tasks.
type TaskClient struct {
	store              spi.FullStore
	names              *names
	ids                *idAllocator
	codecs             *Codecs
	queues             *queuesHolder
	clock              Clock
	defaultMaxAttempts int
	retryPolicyNames   map[string]struct{}
	logger             *slog.Logger
	admin              AdminOps
}

// NewClient initializes the store schema and constructs a TaskClient.
func NewClient(ctx context.Context, store spi.FullStore, opts ...ClientOption) (*TaskClient, error) {
	cfg := defaultClientConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return newClientWithConfig(ctx, store, cfg)
}

func newClientWithConfig(ctx context.Context, store spi.FullStore, cfg *clientConfig) (*TaskClient, error) {
	if store == nil {
		return nil, btherr.Configuration("store is required")
	}
	if cfg.err != nil {
		return nil, cfg.err
	}
	qh := cfg.queuesHolder
	if qh == nil {
		var err error
		qh, err = newQueuesHolder(cfg.queues, nil)
		if err != nil {
			return nil, err
		}
	}
	if err := store.Init(ctx); err != nil {
		return nil, err
	}
	nm := cfg.names
	if nm == nil {
		nm = newNames(store)
	}
	client := &TaskClient{
		store:              store,
		names:              nm,
		ids:                newIDAllocator(store, cfg.idBlockSize),
		codecs:             NewCodecs(cfg.jsonMapper),
		queues:             qh,
		clock:              cfg.clock,
		defaultMaxAttempts: cfg.defaultMaxAttempts,
		retryPolicyNames:   maps.Clone(cfg.retryPolicyNames),
		logger:             cfg.logger,
	}
	client.admin = newDefaultAdminOps(store, nm, cfg.clock, nil, nil)
	return client, nil
}

// NextID reserves a positive task ID for idempotent caller-ID enqueueing via RequestBuilder.ID.
func (c *TaskClient) NextID(ctx context.Context) (int64, error) {
	return c.ids.nextID(ctx)
}

// DefaultMaxAttempts returns the client's default attempt limit for requests without an explicit MaxAttempts.
func (c *TaskClient) DefaultMaxAttempts() int {
	return c.defaultMaxAttempts
}

// Admin returns an AdminOps over this client's store (Health is nil and Issues is empty).
func (c *TaskClient) Admin() AdminOps {
	return c.admin
}

// Enqueue stores a single task. Caller-supplied IDs are validated against the store high-water mark and
// checked for matching content on resend; generated IDs retry up to three times on collision.
func (c *TaskClient) Enqueue(ctx context.Context, req *TaskRequest) (EnqueueResult, error) {
	if req == nil {
		return EnqueueResult{}, btherr.Validation("request is required")
	}
	var known []int64
	if id := req.ID(); id != nil {
		known = []int64{*id}
		if err := c.requireAllocated(ctx, *id); err != nil {
			return EnqueueResult{}, wrapEnqueueErr(known, nil, nil, err)
		}
		rec, err := c.toRecord(ctx, req, *id)
		if err != nil {
			return EnqueueResult{}, wrapEnqueueErr(known, nil, nil, err)
		}
		outcome, err := c.store.Enqueue(ctx, rec)
		if err != nil {
			return EnqueueResult{}, wrapEnqueueErr(known, nil, nil, err)
		}
		res, err := c.resolveOutcome(ctx, rec, outcome, false)
		if err != nil {
			return EnqueueResult{}, wrapEnqueueErr(known, nil, nil, err)
		}
		return res, nil
	}

	for range maxIDTries {
		id, err := c.ids.nextID(ctx)
		if err != nil {
			return EnqueueResult{}, wrapEnqueueErr(known, nil, nil, err)
		}
		rec, err := c.toRecord(ctx, req, id)
		if err != nil {
			return EnqueueResult{}, wrapEnqueueErr(known, nil, nil, err)
		}
		known = []int64{rec.ID}
		outcome, err := c.store.Enqueue(ctx, rec)
		if err != nil {
			return EnqueueResult{}, wrapEnqueueErr(known, nil, nil, err)
		}
		if outcome.Kind != spi.EnqueueExists {
			res, err := c.resolveOutcome(ctx, rec, outcome, false)
			if err != nil {
				return EnqueueResult{}, wrapEnqueueErr(known, nil, nil, err)
			}
			return res, nil
		}
		known = nil
		c.ids.abandonBlock()
		c.logger.Warn("generated task id is already in use, reserving another", "task", rec.ID)
	}
	return EnqueueResult{}, mustEnqueueFailed(known, nil, nil, btherr.Store(idTakenMessage))
}

// EnqueueAll stores a batch of tasks in chunks of 500 with caller-ID preflight verification and
// automatic replacement of colliding generated IDs.
func (c *TaskClient) EnqueueAll(ctx context.Context, reqs []*TaskRequest) ([]EnqueueResult, error) {
	if reqs == nil {
		return nil, btherr.Validation("requests are required")
	}
	for _, r := range reqs {
		if r == nil {
			return nil, btherr.Validation("requests cannot contain nil")
		}
	}
	if len(reqs) == 0 {
		return []EnqueueResult{}, nil
	}

	notStored := make(map[int]bool)
	callerIDs := make(map[int64]struct{})
	var maxCallerID int64
	hasCallerID := false
	for i, r := range reqs {
		if id := r.ID(); id == nil {
			notStored[i] = true
		} else {
			if _, dup := callerIDs[*id]; dup {
				return nil, btherr.Validationf("id %d is set on more than one request", *id)
			}
			callerIDs[*id] = struct{}{}
			if !hasCallerID || *id > maxCallerID {
				maxCallerID = *id
				hasCallerID = true
			}
		}
	}

	var nextID int64
	freshCount := len(reqs) - len(callerIDs)
	if hasCallerID {
		if err := c.requireAllocated(ctx, maxCallerID); err != nil {
			return nil, wrapEnqueueErr(nil, nil, notStored, err)
		}
	}
	if freshCount > 0 {
		var err error
		nextID, err = c.ids.nextIDs(ctx, freshCount)
		if err != nil {
			return nil, wrapEnqueueErr(nil, nil, notStored, err)
		}
	}
	for id := range callerIDs {
		if id >= nextID && id < nextID+int64(freshCount) {
			return nil, btherr.Validationf("id %d overlaps the batch's freshly allocated ids", id)
		}
	}

	ids := make([]int64, len(reqs))
	cur := nextID
	for i, r := range reqs {
		if id := r.ID(); id != nil {
			ids[i] = *id
		} else {
			ids[i] = cur
			cur++
		}
	}

	records := make([]spi.TaskRecord, len(reqs))
	verified := make(map[int64]bool)
	for i, r := range reqs {
		rec, err := c.toRecord(ctx, r, ids[i])
		if err != nil {
			return nil, wrapEnqueueErr(ids, nil, notStored, err)
		}
		records[i] = rec
	}
	for i, r := range reqs {
		if r.ID() != nil {
			matched, err := c.requireSameContent(ctx, records[i])
			if err != nil {
				return nil, wrapEnqueueErr(ids, nil, notStored, err)
			}
			if matched {
				verified[ids[i]] = true
			}
		}
	}

	results := make([]EnqueueResult, 0, len(records))
	for from := 0; from < len(records); from += enqueueChunkSize {
		to := min(len(records), from+enqueueChunkSize)
		chunkRes, err := c.writeChunk(ctx, reqs, records, ids, callerIDs, verified, notStored, from, to)
		if err != nil {
			return nil, mustEnqueueFailed(ids, results, notStored, err)
		}
		results = append(results, chunkRes...)
	}
	return results, nil
}

func (c *TaskClient) writeChunk(
	ctx context.Context,
	reqs []*TaskRequest,
	records []spi.TaskRecord,
	ids []int64,
	callerIDs map[int64]struct{},
	verified map[int64]bool,
	notStored map[int]bool,
	from, to int,
) ([]EnqueueResult, error) {
	out := make([]EnqueueResult, to-from)
	todo := make([]int, to-from)
	for i := range todo {
		todo[i] = i
	}
	for tries := 1; ; tries++ {
		sent := make([]spi.TaskRecord, len(todo))
		for k, idx := range todo {
			sent[k] = records[from+idx]
			delete(notStored, from+idx)
		}
		outcomes, err := c.store.EnqueueAll(ctx, sent)
		if err != nil {
			return nil, err
		}
		if len(outcomes) != len(sent) {
			return nil, btherr.Storef("store answered %d outcomes for %d tasks", len(outcomes), len(sent))
		}
		var taken []int
		for k, idx := range todo {
			if outcomes[k].Kind == spi.EnqueueExists && reqs[from+idx].ID() == nil {
				taken = append(taken, idx)
				notStored[from+idx] = true
			}
		}
		if len(taken) > 0 {
			c.ids.abandonBlock()
		}
		for k, idx := range todo {
			if !notStored[from+idx] {
				rec := sent[k]
				res, err := c.resolveOutcome(ctx, rec, outcomes[k], verified[rec.ID])
				if err != nil {
					return nil, err
				}
				out[idx] = res
			}
		}
		if len(taken) == 0 {
			return out, nil
		}
		if tries == maxIDTries {
			return nil, btherr.Store(idTakenMessage)
		}
		first, err := c.ids.nextIDs(ctx, len(taken))
		if err != nil {
			return nil, btherr.StoreWrap("could not replace occupied generated task ids", err)
		}
		for id := range callerIDs {
			if id >= first && id < first+int64(len(taken)) {
				return nil, btherr.Store("replacement task ids overlap a caller id")
			}
		}
		for k, idx := range taken {
			at := from + idx
			newID := first + int64(k)
			records[at].ID = newID
			ids[at] = newID
		}
		todo = taken
	}
}

// Prepare validates and encodes req into a TaskRecord with an allocated ID for callers writing directly to a store.
func (c *TaskClient) Prepare(ctx context.Context, req *TaskRequest) (spi.TaskRecord, error) {
	if req == nil {
		return spi.TaskRecord{}, btherr.Validation("request is required")
	}
	var id int64
	if callerID := req.ID(); callerID != nil {
		id = *callerID
	} else {
		var err error
		id, err = c.ids.nextID(ctx)
		if err != nil {
			return spi.TaskRecord{}, err
		}
	}
	return c.toRecord(ctx, req, id)
}

// PutSchedule creates or replaces a recurring schedule definition.
func (c *TaskClient) PutSchedule(ctx context.Context, def *ScheduleDefinition) (PutScheduleResult, error) {
	if def == nil {
		return PutScheduleResult{}, btherr.Validation("definition is required")
	}
	now := c.clock.Now().UTC()
	var next, keepUntil time.Time
	if def.IsFixedDelay() {
		next = now.Add(*def.FixedDelay())
		keepUntil = next
	} else {
		expr := *def.Cron()
		if err := cron.Validate(expr); err != nil {
			return PutScheduleResult{}, err
		}
		var ok bool
		var err error
		next, ok, err = cron.Next(expr, now, def.Zone())
		if err != nil {
			return PutScheduleResult{}, err
		}
		if !ok {
			return PutScheduleResult{}, btherr.Validation("cron expression never fires: " + expr)
		}
		var ok2 bool
		keepUntil, ok2, err = cron.Next(expr, next, def.Zone())
		if err != nil {
			return PutScheduleResult{}, err
		}
		if !ok2 {
			keepUntil = next
		}
	}

	tt := def.Type()
	typeID, err := c.names.typeID(ctx, tt.Name())
	if err != nil {
		return PutScheduleResult{}, err
	}
	qName, err := c.queues.validQueue(def.Queue())
	if err != nil {
		return PutScheduleResult{}, err
	}
	queueID, err := c.names.queueID(ctx, qName)
	if err != nil {
		return PutScheduleResult{}, err
	}
	encoded, err := tt.encodeAny(c.codecs, def.Payload())
	if err != nil {
		return PutScheduleResult{}, err
	}

	var zonePtr *string
	if z := def.Zone(); z != nil {
		zs, err := cron.CanonicalZoneID(z)
		if err != nil {
			return PutScheduleResult{}, err
		}
		if zs != "" {
			zonePtr = &zs
		}
	}
	misfireCode := def.Misfire().Code()
	catchUpMax := 0
	if def.Misfire().Kind == MisfireKindCatchUp {
		catchUpMax = def.Misfire().MaxFires
	}
	maxAttempts := c.defaultMaxAttempts
	if ma := def.MaxAttempts(); ma != nil {
		maxAttempts = *ma
	}

	stored := spi.StoredSchedule{
		ScheduleID:      def.ID(),
		TypeID:          typeID,
		PayloadVersion:  tt.PayloadVersion(),
		QueueID:         queueID,
		Account:         def.Account(),
		Cron:            def.Cron(),
		Zone:            zonePtr,
		Misfire:         &misfireCode,
		CatchUpMaxFires: catchUpMax,
		FixedDelay:      def.FixedDelay(),
		OverlapSkip:     def.Overlap() == OverlapSkip,
		EncodedPayload:  encoded,
		MaxAttempts:     maxAttempts,
		MaxRunTime:      def.MaxRunTime(),
		Paused:          false,
		Revision:        0,
	}

	res, err := c.store.PutSchedule(ctx, stored, next, keepUntil)
	if err != nil {
		return PutScheduleResult{}, err
	}
	timing := ""
	if def.IsFixedDelay() {
		timing = "every " + timeutil.FormatISODuration(*def.FixedDelay())
	} else {
		timing = *def.Cron()
	}
	if res.Outcome == PutScheduleUnchanged {
		c.logger.Debug("schedule is registered already", "schedule", def.ID(), "timing", timing)
	} else {
		verb := "changed"
		if res.Outcome == PutScheduleCreated {
			verb = "registered"
		}
		c.logger.Info("schedule "+verb, "schedule", def.ID(), "timing", timing, "next_fire_at", res.NextFireAt)
	}
	return res, nil
}

// DeleteSchedule deletes a recurring schedule by ID, returning true if it existed.
func (c *TaskClient) DeleteSchedule(ctx context.Context, id string) (bool, error) {
	if err := requirePresentText("schedule id", id); err != nil {
		return false, err
	}
	outcome, err := c.store.DeleteSchedule(ctx, id, nil)
	if err != nil {
		return false, err
	}
	return outcome == ScheduleApplied, nil
}

// NextFireTimes returns every recurring schedule ID mapped to its next fire instant.
func (c *TaskClient) NextFireTimes(ctx context.Context) (map[string]time.Time, error) {
	return c.store.NextFireTimes(ctx)
}

// Task looks up a task by ID, returning nil if it does not exist.
func (c *TaskClient) Task(ctx context.Context, id int64) (*TaskView, error) {
	rec, err := c.store.Task(ctx, id)
	if err != nil || rec == nil {
		return nil, err
	}
	v, err := c.names.view(ctx, *rec)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

// TaskByKey looks up the task currently holding unique key, returning nil if none holds it.
func (c *TaskClient) TaskByKey(ctx context.Context, key string) (*TaskView, error) {
	if err := requireLookupKey(key); err != nil {
		return nil, err
	}
	rec, err := c.store.TaskByKey(ctx, key)
	if err != nil || rec == nil {
		return nil, err
	}
	v, err := c.names.view(ctx, *rec)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

// Counts returns per-state task counts keyed by queue name.
func (c *TaskClient) Counts(ctx context.Context) (map[string]StateCounts, error) {
	raw, err := c.store.Counts(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]StateCounts, len(raw))
	for qid, counts := range raw {
		qn, err := c.names.queueName(ctx, qid)
		if err != nil {
			return nil, err
		}
		out[qn] = counts
	}
	return out, nil
}

// Tasks lists one page of tasks in state, optionally filtered to queue (nil lists all queues).
func (c *TaskClient) Tasks(ctx context.Context, state TaskState, queue *string, cursor *string, limit int) (TaskViewPage, error) {
	if err := requireListedState(state); err != nil {
		return TaskViewPage{}, err
	}
	var queueID *int
	if queue != nil {
		if storedtext.IsBlank(*queue) {
			return TaskViewPage{}, btherr.Validation("queue is required")
		}
		qName, err := c.queues.validQueue(queue)
		if err != nil {
			return TaskViewPage{}, err
		}
		id, err := c.names.queueID(ctx, qName)
		if err != nil {
			return TaskViewPage{}, err
		}
		queueID = &id
	}
	page, err := c.store.Tasks(ctx, state, queueID, cursor, limit)
	if err != nil {
		return TaskViewPage{}, err
	}
	items := make([]TaskView, 0, len(page.Items))
	for _, rec := range page.Items {
		v, err := c.names.view(ctx, rec)
		if err != nil {
			return TaskViewPage{}, err
		}
		items = append(items, v)
	}
	return TaskViewPage{Items: items, Next: page.Next}, nil
}

func (c *TaskClient) requireAllocated(ctx context.Context, id int64) error {
	if id < c.ids.knownEnd() {
		return nil
	}
	hwm, err := c.store.IDHighWaterMark(ctx)
	if err != nil {
		return err
	}
	if id >= hwm {
		return btherr.Validationf("id %d was never allocated; take ids from NextID()", id)
	}
	return nil
}

func (c *TaskClient) resolveOutcome(ctx context.Context, sent spi.TaskRecord, outcome spi.EnqueueOutcome, verified bool) (EnqueueResult, error) {
	switch outcome.Kind {
	case spi.EnqueueStored:
		return AcceptedResult(sent.ID, true), nil
	case spi.EnqueueExists:
		if !verified {
			if _, err := c.requireSameContent(ctx, sent); err != nil {
				return EnqueueResult{}, err
			}
		}
		return AcceptedResult(sent.ID, false), nil
	case spi.EnqueueDuplicateKey:
		return DuplicateResult(outcome.ExistingID), nil
	default:
		return EnqueueResult{}, btherr.Storef("unknown enqueue outcome %d", outcome.Kind)
	}
}

func (c *TaskClient) requireSameContent(ctx context.Context, sent spi.TaskRecord) (bool, error) {
	stored, err := c.store.Task(ctx, sent.ID)
	if err != nil {
		return false, err
	}
	if stored == nil {
		return false, nil
	}
	if stored.TypeID != sent.TypeID {
		return false, btherr.IDReused(sent.ID, fmt.Sprintf("task id %d is already used by another task type", sent.ID))
	}
	if stored.QueueID != sent.QueueID {
		return false, btherr.IDReused(sent.ID, fmt.Sprintf("task id %d is already used by another queue", sent.ID))
	}
	if stored.EncodedPayload != nil && !equalStrPtr(stored.EncodedPayload, sent.EncodedPayload) {
		return false, btherr.IDReused(sent.ID, fmt.Sprintf("task id %d is already used by another payload", sent.ID))
	}
	if stored.UniqueKey != nil && !equalStrPtr(stored.UniqueKey, sent.UniqueKey) {
		return false, btherr.IDReused(sent.ID, fmt.Sprintf("task id %d is already used by another unique key", sent.ID))
	}
	return true, nil
}

func (c *TaskClient) alreadyStored(ctx context.Context, req *TaskRequest) (bool, error) {
	id := req.ID()
	if id == nil {
		return false, nil
	}
	rec, err := c.store.Task(ctx, *id)
	if err != nil {
		return false, err
	}
	if rec != nil {
		return true, nil
	}
	if uk := req.UniqueKey(); uk != nil {
		return c.store.HoldsKey(ctx, *id, *uk)
	}
	return false, nil
}

func (c *TaskClient) toRecord(ctx context.Context, req *TaskRequest, id int64) (spi.TaskRecord, error) {
	tt := req.Type()
	if tt == nil || tt.Name() == "" {
		return spi.TaskRecord{}, btherr.Validation("type is required")
	}
	if err := c.requireKnownRetryPolicy(req.RetryPolicy()); err != nil {
		return spi.TaskRecord{}, err
	}
	now := c.clock.Now().UTC()
	if at := req.At(); at != nil {
		if err := timeutil.RequireInstant("at", *at, now); err != nil {
			return spi.TaskRecord{}, err
		}
	}
	if sb := req.StartBy(); sb != nil {
		if err := timeutil.RequireInstant("startBy", *sb, now); err != nil {
			return spi.TaskRecord{}, err
		}
	}
	due := req.At()
	if due == nil && req.Delay() != nil {
		t := now.Add(*req.Delay())
		due = &t
	}
	if sb := req.StartBy(); sb != nil {
		runAt := now
		if due != nil {
			runAt = *due
		}
		if sb.Before(runAt) {
			already, err := c.alreadyStored(ctx, req)
			if err != nil {
				return spi.TaskRecord{}, err
			}
			if !already {
				return spi.TaskRecord{}, btherr.Validation("startBy is before the run time")
			}
		}
	}
	qName, err := c.queues.validQueue(req.Queue())
	if err != nil {
		return spi.TaskRecord{}, err
	}
	qID, err := c.names.queueID(ctx, qName)
	if err != nil {
		return spi.TaskRecord{}, err
	}
	tID, err := c.names.typeID(ctx, tt.Name())
	if err != nil {
		return spi.TaskRecord{}, err
	}
	encoded, err := tt.encodeAny(c.codecs, req.Payload())
	if err != nil {
		return spi.TaskRecord{}, err
	}
	headers, err := validHeaders(req.Headers())
	if err != nil {
		return spi.TaskRecord{}, err
	}
	state := StateQueued
	if due != nil && due.After(now) {
		state = StateScheduled
	}
	maxAttempts := c.defaultMaxAttempts
	if ma := req.MaxAttempts(); ma != nil {
		maxAttempts = *ma
	}
	var keyKeep *time.Duration
	if req.UniqueKey() != nil {
		keyKeep = req.Uniqueness().Duration()
	}
	return spi.TaskRecord{
		ID:             id,
		Revision:       firstRevision(),
		QueueID:        qID,
		TypeID:         tID,
		PayloadVersion: tt.PayloadVersion(),
		State:          state,
		MaxAttempts:    maxAttempts,
		CreatedAt:      &now,
		DueAt:          due,
		EncodedPayload: encoded,
		Account:        req.Account(),
		Headers:        headers,
		UniqueKey:      req.UniqueKey(),
		KeyKeep:        keyKeep,
		RetryPolicy:    req.RetryPolicy(),
		StartBy:        req.StartBy(),
		MaxRunTime:     req.MaxRunTime(),
	}, nil
}

func (c *TaskClient) requireKnownRetryPolicy(name *string) error {
	if name == nil || len(c.retryPolicyNames) == 0 {
		return nil
	}
	if _, ok := c.retryPolicyNames[*name]; !ok {
		return btherr.Validationf("retry policy %s is not one of the names this client was given", *name)
	}
	return nil
}

func validHeaders(headers map[string]string) (map[string]string, error) {
	if len(headers) == 0 {
		return nil, nil
	}
	var total int64
	for k, v := range headers {
		total += int64(len(k)) + int64(len(v))
	}
	if total > MaxHeadersBytes {
		return nil, btherr.Validationf("headers exceed %d bytes", MaxHeadersBytes)
	}
	return headers, nil
}

func requireLookupKey(key string) error {
	return storedtext.Require("uniqueKey", key)
}

func requireListedState(state TaskState) error {
	if state < StateQueued || state > StateExpired {
		return btherr.Validationf("unknown task state %d", int(state))
	}
	return nil
}

func requirePresentText(field, text string) error {
	if storedtext.IsBlank(text) {
		return btherr.Validation(field + " is required")
	}
	return storedtext.Require(field, text)
}

func equalStrPtr(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func wrapEnqueueErr(ids []int64, settled []EnqueueResult, notStored map[int]bool, err error) error {
	if err == nil {
		return nil
	}
	var unreadable *UnreadableTaskError
	if errors.Is(err, ErrValidation) ||
		errors.Is(err, ErrConfiguration) ||
		errors.Is(err, ErrData) ||
		errors.Is(err, ErrIDReused) ||
		errors.As(err, &unreadable) {
		return err
	}
	return mustEnqueueFailed(ids, settled, notStored, err)
}

func mustEnqueueFailed(ids []int64, settled []EnqueueResult, notStored map[int]bool, cause error) *EnqueueFailedError {
	ef, err := NewEnqueueFailedError(ids, settled, notStored, cause)
	if err != nil {
		panic(err)
	}
	return ef
}
