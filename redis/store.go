package redis

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
	goredis "github.com/redis/go-redis/v9"
)

// SchemaVersion is the key layout version stored in the namespace meta hash.
// Init refuses any namespace with a different or missing schema version.
const SchemaVersion = 8

const (
	pageChunk = 500

	// leaseChunk caps leases per RENEW or ACK_ALL script call so Redis stays responsive.
	leaseChunk = 256

	// enqueueChunk and enqueueChunkBytes cap tasks and argument bytes per ENQUEUE_ALL call.
	enqueueChunk      = 64
	enqueueChunkBytes = 256 * 1024
)

type storeConfig struct {
	logger *slog.Logger
}

// Option configures a Store created by NewStore.
type Option func(*storeConfig)

// WithLogger sets the logger used for startup warnings such as refused INFO memory checks.
func WithLogger(logger *slog.Logger) Option {
	return func(c *storeConfig) {
		c.logger = logger
	}
}

type typeSet struct {
	ids    map[int]struct{}
	sorted []int
	digest string
}

// Store implements spi.FullStore on Redis 7.4+ or Valkey 9+ (hash field expiry is required).
// Every key carries the namespace as a hash tag ({namespace}:) so all keys of a namespace share one slot.
type Store struct {
	client  goredis.UniversalClient
	keys    keys
	scripts *scriptRunner
	logger  *slog.Logger

	regMu    sync.RWMutex
	queueIDs map[string]int
	typeIDs  map[string]int

	warnMu          sync.Mutex
	warnedSchedules map[string]struct{}
	warnedRunners   map[string]struct{}

	// lastTypeSet caches the digest of the most recent known-type set passed to Claim.
	lastTypeSet atomic.Pointer[typeSet]
}

var _ spi.FullStore = (*Store)(nil)

// NewStore creates a Redis/Valkey store for namespace using client.
// The store does not close client. Namespace must not be blank or contain '{' or '}'.
func NewStore(client goredis.UniversalClient, namespace string, opts ...Option) (*Store, error) {
	if client == nil {
		return nil, spi.Configuration("Redis client is required")
	}
	if spi.IsBlank(namespace) || strings.ContainsAny(namespace, "{}") {
		return nil, spi.Configuration("namespace cannot be blank or contain braces")
	}
	var cfg storeConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	logger := cfg.logger
	if logger == nil {
		logger = slog.Default()
	}
	k := newKeys(namespace)
	return &Store{
		client:          client,
		keys:            k,
		scripts:         newScriptRunner(client, k.meta, k.prefix),
		logger:          logger,
		queueIDs:        make(map[string]int),
		typeIDs:         make(map[string]int),
		warnedSchedules: make(map[string]struct{}),
		warnedRunners:   make(map[string]struct{}),
	}, nil
}

// String returns a diagnostic label identifying this store's namespace.
func (s *Store) String() string {
	return "RedisTaskStore[" + s.keys.namespace + "]"
}

// Info reports the store engine name and schema version.
func (s *Store) Info() spi.StoreInfo {
	return spi.StoreInfo{Engine: "redis", SchemaVersion: SchemaVersion}
}

// Init checks server requirements (noeviction policy and HPEXPIREAT support) and initializes or verifies schema v8.
func (s *Store) Init(ctx context.Context) error {
	if err := s.checkEvictionPolicy(ctx); err != nil {
		return err
	}
	if err := s.checkHashFieldExpiry(ctx); err != nil {
		return err
	}
	version := strconv.Itoa(SchemaVersion)
	raw, err := s.scripts.run(ctx, scriptInit, []string{version})
	if err != nil {
		return wrapRedisErr(err)
	}
	found, err := asString(raw)
	if err != nil {
		return err
	}
	if found == "" {
		return spi.StoreErrorf(
			"Redis namespace %s holds keys without a schema version, this library needs schema version %d",
			s.keys.namespace,
			SchemaVersion,
		)
	}
	if found != version {
		return spi.StoreErrorf(
			"Redis namespace %s has schema version %s, expected %d",
			s.keys.namespace,
			found,
			SchemaVersion,
		)
	}
	return nil
}

func (s *Store) checkEvictionPolicy(ctx context.Context) error {
	memory, err := s.client.Info(ctx, "memory").Result()
	if err != nil {
		if isRedisServerError(err) {
			s.logger.WarnContext(
				ctx,
				"Redis refused INFO memory, so init did not check that maxmemory-policy is noeviction; under any other policy Redis can evict task data and unique keys",
				"error", err.Error(),
			)
			return nil
		}
		return wrapRedisErr(err)
	}
	policy, ok := infoField(memory, "maxmemory_policy")
	if !ok {
		s.logger.WarnContext(
			ctx,
			"Redis INFO memory has no maxmemory_policy, so init did not check that it is noeviction; under any other policy Redis can evict task data and unique keys",
		)
		return nil
	}
	if policy != "noeviction" {
		return spi.Configurationf(
			"the Redis maxmemory-policy is %s and this store needs noeviction: under any other policy Redis can evict task data and the keys that hold unique-key windows when it reaches maxmemory. Set it in redis.conf, with CONFIG SET maxmemory-policy noeviction, or in the eviction setting of a managed database",
			policy,
		)
	}
	return nil
}

func (s *Store) checkHashFieldExpiry(ctx context.Context) error {
	// The probed field is never written, so this changes nothing on a server that supports HPEXPIREAT.
	_, err := s.client.HPExpireAt(ctx, s.keys.meta, time.Now(), "hash-field-expiry-check").Result()
	if err != nil {
		if isRedisServerError(err) && strings.HasPrefix(err.Error(), "ERR unknown command") {
			return spi.Configurationf(
				"the server does not know HPEXPIREAT and this store needs hash field expiry: use Redis 7.4 or newer, or Valkey 9 or newer: %v",
				err,
			)
		}
		return wrapRedisErr(err)
	}
	return nil
}

// IDHighWaterMark returns one greater than the highest allocated task ID, or 1 if none exist.
func (s *Store) IDHighWaterMark(ctx context.Context) (int64, error) {
	last, err := s.client.Get(ctx, s.keys.seqID).Result()
	if errors.Is(err, goredis.Nil) {
		return 1, nil
	}
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	n, err := strconv.ParseInt(last, 10, 64)
	if err != nil {
		return 0, spi.StoreWrap("parse id sequence", err)
	}
	return n + 1, nil
}

// AllocateIDs reserves a contiguous block of count task IDs and returns the first ID.
func (s *Store) AllocateIDs(ctx context.Context, count int) (int64, error) {
	if err := spi.RequireCount(count); err != nil {
		return 0, err
	}
	end, err := s.client.IncrBy(ctx, s.keys.seqID, int64(count)).Result()
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	return end - int64(count) + 1, nil
}

// AllocateRunnerID registers a runner with its initial coverage sets and returns its assigned ID.
func (s *Store) AllocateRunnerID(ctx context.Context, label string, queueIDs, typeIDs map[int]struct{}) (int, error) {
	args := []string{label, encodeIntSetJSON(queueIDs), encodeIntSetJSON(typeIDs)}
	raw, err := s.scripts.run(ctx, scriptRunnerRegister, args)
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	n, err := asInt64(raw)
	if err != nil {
		return 0, err
	}
	return int(n), nil
}

// QueueID returns the numeric ID for queue name, registering it on first use.
func (s *Store) QueueID(ctx context.Context, name string) (int, error) {
	return s.register(ctx, "queue", name, s.queueIDs)
}

// TypeID returns the numeric ID for task type name, registering it on first use.
func (s *Store) TypeID(ctx context.Context, name string) (int, error) {
	return s.register(ctx, "type", name, s.typeIDs)
}

func (s *Store) register(ctx context.Context, kind, name string, cache map[string]int) (int, error) {
	if err := spi.RequireName(kind, name); err != nil {
		return 0, err
	}
	s.regMu.RLock()
	cached, ok := cache[name]
	s.regMu.RUnlock()
	if ok {
		return cached, nil
	}
	raw, err := s.scripts.run(ctx, scriptRegister, []string{kind, name})
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	n, err := asInt64(raw)
	if err != nil {
		return 0, err
	}
	id := int(n)
	s.regMu.Lock()
	cache[name] = id
	s.regMu.Unlock()
	return id, nil
}

// QueueNames returns all registered queue IDs mapped to their names.
func (s *Store) QueueNames(ctx context.Context) (map[int]string, error) {
	return s.names(ctx, "queue")
}

// TypeNames returns all registered task type IDs mapped to their names.
func (s *Store) TypeNames(ctx context.Context) (map[int]string, error) {
	return s.names(ctx, "type")
}

func (s *Store) names(ctx context.Context, kind string) (map[int]string, error) {
	raw, err := s.client.HGetAll(ctx, s.keys.registry(kind)).Result()
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	out := make(map[int]string, len(raw))
	for name, idText := range raw {
		id, err := strconv.Atoi(idText)
		if err != nil {
			return nil, spi.StoreWrap("parse registry id", err)
		}
		out[id] = name
	}
	return out, nil
}

// Enqueue atomically inserts a new task or reports an existing ID or duplicate unique key.
func (s *Store) Enqueue(ctx context.Context, task spi.TaskRecord) (spi.EnqueueOutcome, error) {
	args, err := enqueueArgs(task)
	if err != nil {
		return spi.EnqueueOutcome{}, err
	}
	raw, err := s.scripts.run(ctx, scriptEnqueue, args)
	if err != nil {
		return spi.EnqueueOutcome{}, wrapRedisErr(err)
	}
	return parseEnqueueOutcome(raw)
}

// EnqueueAll inserts tasks in pipelined chunks bounded by count and byte budget.
func (s *Store) EnqueueAll(ctx context.Context, tasks []spi.TaskRecord) ([]spi.EnqueueOutcome, error) {
	if len(tasks) == 0 {
		return []spi.EnqueueOutcome{}, nil
	}
	var calls [][]string
	var call []string
	count := 0
	sizeBytes := 0
	for _, task := range tasks {
		args, err := enqueueArgs(task)
		if err != nil {
			return nil, err
		}
		taskBytes := 0
		for _, a := range args {
			taskBytes += len(a)
		}
		if call != nil && (count == enqueueChunk || sizeBytes+taskBytes > enqueueChunkBytes) {
			calls = append(calls, call)
			call = nil
			count = 0
			sizeBytes = 0
		}
		call = append(call, strconv.Itoa(len(args)))
		call = append(call, args...)
		count++
		sizeBytes += taskBytes
	}
	if call != nil {
		calls = append(calls, call)
	}
	replies, err := s.scripts.runAll(ctx, scriptEnqueueAll, calls)
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	out := make([]spi.EnqueueOutcome, 0, len(tasks))
	for _, reply := range replies {
		items, err := asSlice(reply)
		if err != nil {
			return nil, err
		}
		for _, item := range items {
			outcome, err := parseEnqueueOutcome(item)
			if err != nil {
				return nil, err
			}
			out = append(out, outcome)
		}
	}
	return out, nil
}

func enqueueArgs(t spi.TaskRecord) ([]string, error) {
	if err := spi.RequireKey(t.UniqueKey); err != nil {
		return nil, err
	}
	base, err := storeArgs(t)
	if err != nil {
		return nil, err
	}
	token, err := randomWriteToken()
	if err != nil {
		return nil, spi.StoreWrap("generate write token", err)
	}
	args := make([]string, 0, 5+len(base))
	args = append(args, strconv.FormatInt(t.ID, 10))
	args = append(args, optTimeMs(t.DueAt))
	args = append(args, optString(t.UniqueKey))
	args = append(args, base...)
	args = append(args, fWriteToken, token)
	return args, nil
}

func storeArgs(task spi.TaskRecord) ([]string, error) {
	t := task.AsNew()
	fields, err := taskFields(t)
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, 4+len(fields))
	args = append(args, strconv.Itoa(t.QueueID))
	args = append(args, optTimeMs(t.StartBy))
	if t.EncodedPayload == nil {
		args = append(args, "", "")
	} else {
		args = append(args, "1", *t.EncodedPayload)
	}
	args = append(args, fields...)
	return args, nil
}

func randomWriteToken() (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	// Decimal 64-bit integer so the Redis hash listpack stores it compactly as an integer.
	return strconv.FormatInt(int64(binary.LittleEndian.Uint64(buf[:])), 10), nil
}

func parseEnqueueOutcome(raw any) (spi.EnqueueOutcome, error) {
	items, err := asSlice(raw)
	if err != nil || len(items) < 2 {
		return spi.EnqueueOutcome{}, spi.StoreErr("malformed enqueue reply")
	}
	code, err := asInt64(items[0])
	if err != nil {
		return spi.EnqueueOutcome{}, err
	}
	switch code {
	case 1:
		return spi.OutcomeStored(), nil
	case 0:
		return spi.OutcomeExists(), nil
	default:
		holder, err := asInt64(items[1])
		if err != nil {
			return spi.EnqueueOutcome{}, err
		}
		return spi.OutcomeDuplicateKey(holder), nil
	}
}

// Claim atomically leases due QUEUED tasks across the requested queue grants.
func (s *Store) Claim(ctx context.Context, req spi.ClaimRequest) ([]spi.TaskRecord, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	if req.KnownTypeIDs != nil && len(req.KnownTypeIDs) == 0 {
		return []spi.TaskRecord{}, nil
	}
	args := make([]string, 0, 4+3*len(req.Grants))
	args = append(args,
		strconv.Itoa(req.Count),
		strconv.FormatInt(req.Lease.Milliseconds(), 10),
		strconv.Itoa(req.RunnerID),
	)
	var ts *typeSet
	if req.KnownTypeIDs != nil {
		ts = s.getTypeSet(req.KnownTypeIDs)
		args = append(args, ts.digest)
	} else {
		args = append(args, "")
	}
	for _, g := range req.Grants {
		args = append(args, strconv.Itoa(g.QueueID), strconv.Itoa(g.Share), strconv.Itoa(g.Cap))
	}
	raw, err := s.scripts.run(ctx, scriptClaim, args)
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	r, at, err := parseClaimReply(raw)
	if err != nil {
		return nil, err
	}
	if at < 0 {
		if ts == nil {
			return nil, spi.StoreErr("claim reply requested type set when none was supplied")
		}
		setArgs := make([]string, 0, len(ts.sorted)+1)
		setArgs = append(setArgs, ts.digest)
		for _, id := range ts.sorted {
			setArgs = append(setArgs, strconv.Itoa(id))
		}
		if _, err := s.scripts.run(ctx, scriptTypeSet, setArgs); err != nil {
			return nil, wrapRedisErr(err)
		}
		raw, err = s.scripts.run(ctx, scriptClaim, args)
		if err != nil {
			return nil, wrapRedisErr(err)
		}
		r, at, err = parseClaimReply(raw)
		if err != nil {
			return nil, err
		}
		if at < 0 {
			return nil, spi.StoreErrorf("Redis type set %s vanished", ts.digest)
		}
	}
	leaseUntil := at + req.Lease.Milliseconds()
	tasks := make([]spi.TaskRecord, 0, len(r)-1)
	var unreadable []string
	for _, entry := range r[1:] {
		rec, err := fromClaim(entry, at, leaseUntil, req.RunnerID)
		if err != nil {
			if unreadableErr, ok := errors.AsType[*spi.UnreadableTaskError](err); ok {
				unreadable = append(unreadable, strconv.FormatInt(unreadableErr.TaskID, 10))
				continue
			}
			return nil, err
		}
		tasks = append(tasks, rec)
	}
	if len(unreadable) > 0 {
		s.endLeases(ctx, at, req.RunnerID, unreadable)
	}
	return tasks, nil
}

func (s *Store) endLeases(ctx context.Context, claimedAt int64, runnerID int, ids []string) {
	args := make([]string, 0, len(ids)+2)
	args = append(args, strconv.FormatInt(claimedAt, 10), strconv.Itoa(runnerID))
	args = append(args, ids...)
	// Best-effort: if this fails the leases lapse on their own while readable tasks are still returned.
	_, _ = s.scripts.run(ctx, scriptEndLeases, args)
}

func parseClaimReply(reply any) ([]any, int64, error) {
	r, ok := reply.([]any)
	if !ok || len(r) == 0 {
		return nil, 0, spi.StoreErrorf("claim reply is not a list starting with the claim time: %s", describeClaimValue(reply))
	}
	switch first := r[0].(type) {
	case int64:
		return r, first, nil
	case string:
		n, err := strconv.ParseInt(first, 10, 64)
		if err != nil {
			return nil, 0, spi.StoreWrap("claim reply starts with "+first+", expected the claim time", err)
		}
		return r, n, nil
	default:
		return nil, 0, spi.StoreErrorf("claim reply is not a list starting with the claim time: %d values", len(r))
	}
}

func (s *Store) getTypeSet(ids map[int]struct{}) *typeSet {
	if last := s.lastTypeSet.Load(); last != nil && maps.Equal(last.ids, ids) {
		return last
	}
	sorted := make([]int, 0, len(ids))
	for id := range ids {
		sorted = append(sorted, id)
	}
	slices.Sort(sorted)
	parts := make([]string, len(sorted))
	for i, id := range sorted {
		parts[i] = strconv.Itoa(id)
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, ",")))
	made := &typeSet{
		ids:    maps.Clone(ids),
		sorted: sorted,
		digest: hex.EncodeToString(sum[:16]),
	}
	s.lastTypeSet.Store(made)
	return made
}

// Renew extends leases for still-owned tasks in pipelined chunks and reports ownership and cancellation status.
func (s *Store) Renew(ctx context.Context, leases []spi.LeaseRef, lease time.Duration) ([]spi.LeaseStatus, error) {
	if len(leases) == 0 {
		return []spi.LeaseStatus{}, nil
	}
	leaseMs := strconv.FormatInt(lease.Milliseconds(), 10)
	var calls [][]string
	for from := 0; from < len(leases); from += leaseChunk {
		end := min(from+leaseChunk, len(leases))
		args := make([]string, 0, 1+2*(end-from))
		args = append(args, leaseMs)
		for _, l := range leases[from:end] {
			args = append(args, strconv.FormatInt(l.ID, 10), strconv.Itoa(l.Revision))
		}
		calls = append(calls, args)
	}
	replies, err := s.scripts.runAll(ctx, scriptRenew, calls)
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	out := make([]spi.LeaseStatus, 0, len(leases))
	for c, reply := range replies {
		codes, err := asSlice(reply)
		if err != nil {
			return nil, err
		}
		for i, rawCode := range codes {
			ref := leases[c*leaseChunk+i]
			code, err := asInt64(rawCode)
			if err != nil {
				return nil, err
			}
			out = append(out, spi.LeaseStatus{
				ID:              ref.ID,
				Owned:           code > 0,
				CancelRequested: code == 2,
			})
		}
	}
	return out, nil
}

// Ack atomically completes a leased task as SUCCEEDED (or deletes it when keep is false) and applies any schedule effect.
func (s *Store) Ack(ctx context.Context, id int64, revision int, keep, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	args := []string{
		strconv.FormatInt(id, 10),
		strconv.Itoa(revision),
		boolFlag(keep),
		boolFlag(keepPayload),
	}
	args = append(args, effectArgs(effect)...)
	raw, err := s.scripts.run(ctx, scriptAck, args)
	if err != nil {
		return false, wrapRedisErr(err)
	}
	code, err := asInt64(raw)
	if err != nil {
		return false, err
	}
	return appliedEffect(effect, code), nil
}

// AckAll completes a batch of leased tasks without schedule effects in pipelined chunks.
func (s *Store) AckAll(ctx context.Context, leases []spi.LeaseRef, keep, keepPayload bool) ([]bool, error) {
	if len(leases) == 0 {
		return []bool{}, nil
	}
	keepFlag := boolFlag(keep)
	payloadFlag := boolFlag(keepPayload)
	var calls [][]string
	for from := 0; from < len(leases); from += leaseChunk {
		end := min(from+leaseChunk, len(leases))
		args := make([]string, 0, 2+2*(end-from))
		args = append(args, keepFlag, payloadFlag)
		for _, l := range leases[from:end] {
			args = append(args, strconv.FormatInt(l.ID, 10), strconv.Itoa(l.Revision))
		}
		calls = append(calls, args)
	}
	replies, err := s.scripts.runAll(ctx, scriptAckAll, calls)
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	out := make([]bool, 0, len(leases))
	for _, reply := range replies {
		codes, err := asSlice(reply)
		if err != nil {
			return nil, err
		}
		for _, rawCode := range codes {
			code, err := asInt64(rawCode)
			if err != nil {
				return nil, err
			}
			out = append(out, code == 1)
		}
	}
	return out, nil
}

// Fail records a failure on a leased task, either scheduling a retry or moving it to DEAD.
func (s *Store) Fail(ctx context.Context, id int64, revision int, failure spi.FailureInfo, retryAt *time.Time, keepDead bool, effect *spi.ScheduleEffect) (spi.FailOutcome, error) {
	return s.fail(ctx, id, revision, failure, retryAt, keepDead, false, effect)
}

// FailExpired fails a leased task only if its lease has already expired by the server clock.
func (s *Store) FailExpired(ctx context.Context, id int64, revision int, failure spi.FailureInfo, retryAt *time.Time, keepDead bool, effect *spi.ScheduleEffect) (spi.FailOutcome, error) {
	return s.fail(ctx, id, revision, failure, retryAt, keepDead, true, effect)
}

func (s *Store) fail(ctx context.Context, id int64, revision int, failure spi.FailureInfo, retryAt *time.Time, keepDead, expiredOnly bool, effect *spi.ScheduleEffect) (spi.FailOutcome, error) {
	encodedFailure, err := spi.EncodeFailure(failure)
	if err != nil {
		return 0, spi.StoreWrap("encode failure", err)
	}
	args := []string{
		strconv.FormatInt(id, 10),
		strconv.Itoa(revision),
		optTimeMs(retryAt),
		boolFlag(keepDead),
		boolFlag(expiredOnly),
		encodedFailure,
	}
	args = append(args, effectArgs(effect)...)
	raw, err := s.scripts.run(ctx, scriptFail, args)
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	answer, err := asString(raw)
	if err != nil {
		return 0, err
	}
	answer = stripEffectPlus(effect, answer)
	switch answer {
	case "RETRY":
		return spi.FailRetried, nil
	case "DEAD":
		return spi.FailDead, nil
	case "LOST":
		return spi.FailLost, nil
	default:
		return 0, spi.StoreErrorf("unexpected fail outcome %q", answer)
	}
}

// Reschedule moves a leased task back to SCHEDULED at dueAt without consuming an attempt.
func (s *Store) Reschedule(ctx context.Context, id int64, revision int, dueAt time.Time) (bool, error) {
	if err := spi.RequireDue(&dueAt); err != nil {
		return false, err
	}
	raw, err := s.scripts.run(ctx, scriptReschedule, []string{
		strconv.FormatInt(id, 10),
		strconv.Itoa(revision),
		timeMs(dueAt),
	})
	if err != nil {
		return false, wrapRedisErr(err)
	}
	code, err := asInt64(raw)
	if err != nil {
		return false, err
	}
	return code == 1, nil
}

// Unclaim returns a leased task to QUEUED at its original due time without consuming an attempt.
func (s *Store) Unclaim(ctx context.Context, id int64, revision int) (bool, error) {
	raw, err := s.scripts.run(ctx, scriptUnclaim, []string{
		strconv.FormatInt(id, 10),
		strconv.Itoa(revision),
	})
	if err != nil {
		return false, wrapRedisErr(err)
	}
	code, err := asInt64(raw)
	if err != nil {
		return false, err
	}
	return code == 1, nil
}

// SaveSteps persists completed step results on a leased task without changing its revision.
func (s *Store) SaveSteps(ctx context.Context, id int64, revision int, steps map[string]spi.StepResult) (bool, error) {
	encoded, err := spi.EncodeSteps(steps)
	if err != nil {
		return false, spi.StoreWrap("encode steps", err)
	}
	return s.writeField(ctx, id, revision, "steps", encoded)
}

// Progress updates or clears the progress string on a leased task without changing its revision.
func (s *Store) Progress(ctx context.Context, id int64, revision int, progress *string) (bool, error) {
	return s.writeField(ctx, id, revision, fProgress, progress)
}

func (s *Store) writeField(ctx context.Context, id int64, revision int, target string, value *string) (bool, error) {
	raw, err := s.scripts.run(ctx, scriptWrite, []string{
		strconv.FormatInt(id, 10),
		strconv.Itoa(revision),
		target,
		optionalText(value),
	})
	if err != nil {
		return false, wrapRedisErr(err)
	}
	code, err := asInt64(raw)
	if err != nil {
		return false, err
	}
	return code == 1, nil
}

// FinishCancelled transitions a leased task to CANCELLED and applies any schedule effect.
func (s *Store) FinishCancelled(ctx context.Context, id int64, revision int, reason *string, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	return s.finishCancelled(ctx, id, revision, reason, keepPayload, false, effect)
}

// FinishCancelledExpired transitions an expired leased task to CANCELLED and applies any schedule effect.
func (s *Store) FinishCancelledExpired(ctx context.Context, id int64, revision int, reason *string, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	return s.finishCancelled(ctx, id, revision, reason, keepPayload, true, effect)
}

func (s *Store) finishCancelled(ctx context.Context, id int64, revision int, reason *string, keepPayload, expiredOnly bool, effect *spi.ScheduleEffect) (bool, error) {
	args := []string{
		strconv.FormatInt(id, 10),
		strconv.Itoa(revision),
		optionalText(reason),
		boolFlag(keepPayload),
		boolFlag(expiredOnly),
	}
	args = append(args, effectArgs(effect)...)
	raw, err := s.scripts.run(ctx, scriptFinishCancelled, args)
	if err != nil {
		return false, wrapRedisErr(err)
	}
	code, err := asInt64(raw)
	if err != nil {
		return false, err
	}
	return appliedEffect(effect, code), nil
}

// Promote moves up to limit due SCHEDULED tasks to QUEUED and reports the earliest remaining due time.
func (s *Store) Promote(ctx context.Context, limit int) (spi.PromoteResult, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return spi.PromoteResult{}, err
	}
	raw, err := s.scripts.run(ctx, scriptPromote, []string{strconv.Itoa(limit)})
	if err != nil {
		return spi.PromoteResult{}, wrapRedisErr(err)
	}
	items, err := asSlice(raw)
	if err != nil || len(items) < 2 {
		return spi.PromoteResult{}, spi.StoreErr("malformed promote reply")
	}
	moved, err := asInt64(items[0])
	if err != nil {
		return spi.PromoteResult{}, err
	}
	next, err := asInt64(items[1])
	if err != nil {
		return spi.PromoteResult{}, err
	}
	var nextDue *time.Time
	if next >= 0 {
		t := time.UnixMilli(next).UTC()
		nextDue = &t
	}
	return spi.PromoteResult{Moved: int(moved), NextDue: nextDue}, nil
}

// Reclaim returns up to limit expired leases, removing orphaned entries and repairing corrupt revisions.
func (s *Store) Reclaim(ctx context.Context, limit int) ([]spi.ExpiredLease, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	raw, err := s.scripts.run(ctx, scriptReclaim, []string{strconv.Itoa(limit)})
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	rows, err := asSlice(raw)
	if err != nil {
		return nil, err
	}
	out := make([]spi.ExpiredLease, 0, len(rows))
	var orphans []string
	var unfenced []string
	for _, rawRow := range rows {
		row, err := asSlice(rawRow)
		if err != nil || len(row) < 1+len(reclaimFields) {
			return nil, spi.StoreErr("malformed reclaim reply row")
		}
		idText, err := asString(row[0])
		if err != nil {
			return nil, err
		}
		fields := make([]*string, len(reclaimFields))
		for i := range reclaimFields {
			if row[i+1] == nil {
				continue
			}
			txt, err := asString(row[i+1])
			if err != nil {
				return nil, err
			}
			fields[i] = &txt
		}
		if fields[0] == nil {
			orphans = append(orphans, idText)
			continue
		}
		id, err := strconv.ParseInt(idText, 10, 64)
		if err != nil {
			return nil, spi.StoreWrap("parse reclaimed task id", err)
		}
		lease, ok := parseExpiredLease(id, fields)
		if ok {
			out = append(out, lease)
		} else {
			unfenced = append(unfenced, idText)
		}
	}
	if len(orphans) > 0 {
		members := make([]any, len(orphans))
		for i, id := range orphans {
			members[i] = id
		}
		if err := s.client.ZRem(ctx, s.keys.leased, members...).Err(); err != nil {
			return nil, wrapRedisErr(err)
		}
	}
	if len(unfenced) > 0 {
		if _, err := s.scripts.run(ctx, scriptRepairRevision, unfenced); err != nil {
			return nil, wrapRedisErr(err)
		}
	}
	return out, nil
}

func parseExpiredLease(id int64, fields []*string) (spi.ExpiredLease, bool) {
	rev, err := strconv.ParseInt(*fields[0], 10, 32)
	if err != nil {
		return spi.ExpiredLease{}, false
	}
	var attempts, maxAttempts int
	if fields[1] != nil && fields[2] != nil {
		a, errA := strconv.ParseInt(*fields[1], 10, 32)
		m, errM := strconv.ParseInt(*fields[2], 10, 32)
		if errA == nil && errM == nil {
			attempts = int(a)
			maxAttempts = int(m)
		}
	}
	return spi.ExpiredLease{
		ID:              id,
		Revision:        int(rev),
		Attempts:        attempts,
		MaxAttempts:     maxAttempts,
		QueueID:         idOrZero(fields[3]),
		TypeID:          idOrZero(fields[4]),
		CancelRequested: fields[5] != nil,
	}, true
}

func idOrZero(text *string) int {
	if text == nil {
		return 0
	}
	n, err := strconv.ParseInt(*text, 10, 32)
	if err != nil {
		return 0
	}
	return int(n)
}

// Purge deletes up to limit terminal tasks older than retention.
func (s *Store) Purge(ctx context.Context, state spi.TaskState, retention time.Duration, limit int) (int64, error) {
	if err := spi.RequireTerminal(state); err != nil {
		return 0, err
	}
	if err := spi.RequireLimit(limit); err != nil {
		return 0, err
	}
	raw, err := s.scripts.run(ctx, scriptPurge, []string{
		strconv.Itoa(state.Code()),
		strconv.FormatInt(retention.Milliseconds(), 10),
		strconv.Itoa(limit),
	})
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	return asInt64(raw)
}

// ReleaseKeys is a no-op because unique key fields expire automatically via HPEXPIREAT.
func (s *Store) ReleaseKeys(_ context.Context, limit int) (int, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return 0, err
	}
	return 0, nil
}

// Expire transitions up to limit waiting tasks past their start-by deadline to EXPIRED.
func (s *Store) Expire(ctx context.Context, limit int) ([]spi.ExpiredTask, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	raw, err := s.scripts.run(ctx, scriptExpire, []string{strconv.Itoa(limit)})
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	items, err := asSlice(raw)
	if err != nil {
		return nil, err
	}
	out := make([]spi.ExpiredTask, 0, len(items)/3)
	for i := 0; i+2 < len(items); i += 3 {
		idText, err := asString(items[i])
		if err != nil {
			return nil, err
		}
		qidText, err := asString(items[i+1])
		if err != nil {
			return nil, err
		}
		tidText, err := asString(items[i+2])
		if err != nil {
			return nil, err
		}
		id, err := strconv.ParseInt(idText, 10, 64)
		if err != nil {
			return nil, spi.StoreWrap("parse expired task id", err)
		}
		out = append(out, spi.ExpiredTask{
			ID:      id,
			QueueID: idOrZero(&qidText),
			TypeID:  idOrZero(&tidText),
		})
	}
	return out, nil
}

// PurgeRunners removes runner records whose last heartbeat is older than staleAfter.
func (s *Store) PurgeRunners(ctx context.Context, staleAfter time.Duration) (int, error) {
	args := []string{
		strconv.FormatInt(staleAfter.Milliseconds(), 10),
		strconv.Itoa(purgeRunnersPage),
	}
	total := 0
	for {
		raw, err := s.scripts.run(ctx, scriptPurgeRunners, args)
		if err != nil {
			return 0, wrapRedisErr(err)
		}
		n, err := asInt64(raw)
		if err != nil {
			return 0, err
		}
		page := int(n)
		total += page
		if page != purgeRunnersPage {
			return total, nil
		}
	}
}

// PutSchedule creates or updates a recurring schedule definition.
func (s *Store) PutSchedule(ctx context.Context, def spi.StoredSchedule, nextFireAt, keepUntil time.Time) (spi.PutScheduleResult, error) {
	args := []string{
		def.ScheduleID,
		timeMs(nextFireAt),
		timeMs(keepUntil),
		fType, strconv.Itoa(def.TypeID),
		fQueue, strconv.Itoa(def.QueueID),
		fPayloadVersion, strconv.Itoa(def.PayloadVersion),
		fMaxAttempts, strconv.Itoa(def.MaxAttempts),
	}
	if def.Cron != nil {
		args = append(args, fCron, *def.Cron)
	}
	if def.Zone != nil {
		args = append(args, fZone, *def.Zone)
	}
	if def.Misfire != nil {
		args = append(args, fMisfire, *def.Misfire)
	}
	if def.CatchUpMaxFires != 0 {
		args = append(args, fCatchUp, strconv.Itoa(def.CatchUpMaxFires))
	}
	if def.FixedDelay != nil {
		args = append(args, fFixedDelay, strconv.FormatInt(def.FixedDelay.Milliseconds(), 10))
	}
	if def.MaxRunTime != nil {
		args = append(args, fMaxRunTime, strconv.FormatInt(def.MaxRunTime.Milliseconds(), 10))
	}
	if def.OverlapSkip {
		args = append(args, fOverlapSkip, "1")
	}
	if def.Paused {
		args = append(args, fPaused, "1")
	}
	if def.Account != nil {
		args = append(args, fAccount, *def.Account)
	}
	if def.EncodedPayload != nil {
		args = append(args, fData, *def.EncodedPayload)
	}
	raw, err := s.scripts.run(ctx, scriptCronPut, args)
	if err != nil {
		return spi.PutScheduleResult{}, wrapRedisErr(err)
	}
	items, err := asSlice(raw)
	if err != nil || len(items) < 2 {
		return spi.PutScheduleResult{}, spi.StoreErr("malformed put schedule reply")
	}
	outcomeStr, err := asString(items[0])
	if err != nil {
		return spi.PutScheduleResult{}, err
	}
	outcome, err := parsePutScheduleOutcome(outcomeStr)
	if err != nil {
		return spi.PutScheduleResult{}, err
	}
	nextMs, err := asInt64(items[1])
	if err != nil {
		return spi.PutScheduleResult{}, err
	}
	return spi.PutScheduleResult{
		Outcome:    outcome,
		NextFireAt: time.UnixMilli(nextMs).UTC(),
	}, nil
}

// DeleteSchedule removes a schedule definition if it matches expectedRevision (when non-nil).
func (s *Store) DeleteSchedule(ctx context.Context, scheduleID string, expectedRevision *int64) (spi.ScheduleOutcome, error) {
	raw, err := s.scripts.run(ctx, scriptCronDelete, []string{scheduleID, optRevision(expectedRevision)})
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	return parseScheduleOutcomeReply(raw)
}

// NextFireTimes returns every stored schedule ID mapped to its next fire instant.
func (s *Store) NextFireTimes(ctx context.Context) (map[string]time.Time, error) {
	ids, err := s.client.ZRange(ctx, s.keys.cronDefinitions, 0, -1).Result()
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	entries, err := s.scheduleEntries(ctx, ids, true)
	if err != nil {
		return nil, err
	}
	out := make(map[string]time.Time, len(entries))
	for _, e := range entries {
		out[e.Definition.ScheduleID] = e.NextFireAt
	}
	return out, nil
}

// unreadableScheduleError marks a damaged schedule hash without quoting the stored value.
// It unwraps ErrIllegalState (not ErrStore) because the store answered and only one record is damaged.
type unreadableScheduleError struct {
	id string
}

func (e *unreadableScheduleError) Error() string {
	return "schedule " + e.id + " has a stored value that cannot be read"
}

func (e *unreadableScheduleError) Unwrap() error {
	return spi.ErrIllegalState
}

func (s *Store) warnScheduleOnce(id string) {
	s.warnMu.Lock()
	_, seen := s.warnedSchedules[id]
	if !seen {
		s.warnedSchedules[id] = struct{}{}
	}
	s.warnMu.Unlock()
	if !seen {
		s.logger.Warn("schedule has a stored value that cannot be read and is left out", "schedule", id)
	}
}

func (s *Store) warnRunnerOnce(id string) {
	s.warnMu.Lock()
	_, seen := s.warnedRunners[id]
	if !seen {
		s.warnedRunners[id] = struct{}{}
	}
	s.warnMu.Unlock()
	if !seen {
		s.logger.Warn("runner has a stored value that cannot be read and is left out", "runner", id)
	}
}

// DueSchedules returns up to limit unpaused schedules due at or before upTo.
// Damaged schedule hashes are skipped (logging one warning per ID) while reading on behind them.
func (s *Store) DueSchedules(ctx context.Context, upTo time.Time, limit int) ([]spi.DueSchedule, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	out := make([]spi.DueSchedule, 0, min(limit, pageChunk))
	var offset int64
	for len(out) < limit {
		asked := limit - len(out)
		due, err := s.client.ZRangeByScoreWithScores(ctx, s.keys.cron, &goredis.ZRangeBy{
			Min:    "-inf",
			Max:    timeMs(upTo),
			Offset: offset,
			Count:  int64(asked),
		}).Result()
		if err != nil {
			return nil, wrapRedisErr(err)
		}
		if len(due) == 0 {
			break
		}
		pipe := s.client.Pipeline()
		cmds := make([]*goredis.MapStringStringCmd, len(due))
		ids := make([]string, len(due))
		for i, z := range due {
			id, err := asString(z.Member)
			if err != nil {
				return nil, err
			}
			ids[i] = id
			cmds[i] = pipe.HGetAll(ctx, s.keys.cronDefinition(id))
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, wrapRedisErr(err)
		}
		for i, cmd := range cmds {
			h, err := cmd.Result()
			if err != nil {
				return nil, wrapRedisErr(err)
			}
			if len(h) == 0 {
				continue
			}
			def, err := decodeDefinition(ids[i], h)
			if err != nil {
				if _, ok := errors.AsType[*unreadableScheduleError](err); ok {
					s.warnScheduleOnce(ids[i])
					continue
				}
				return nil, err
			}
			out = append(out, spi.DueSchedule{
				ScheduleID: ids[i],
				FireAt:     time.UnixMilli(int64(due[i].Score)).UTC(),
				Definition: def,
				Triggered:  h[fTriggered] == "1",
			})
		}
		if len(due) < asked {
			break
		}
		// An entry leaving the zset between pages shifts remaining offsets; any missed entry is picked up next check.
		offset += int64(len(due))
	}
	return out, nil
}

// CommitSchedule atomically persists a scheduled occurrence and advances the schedule's next fire time.
func (s *Store) CommitSchedule(ctx context.Context, due spi.DueSchedule, nextFireAt time.Time, occurrence spi.TaskRecord) (spi.CommitOutcome, error) {
	if err := spi.RequireKey(occurrence.UniqueKey); err != nil {
		return 0, err
	}
	if occurrence.ScheduleID == nil {
		sid := due.ScheduleID
		occurrence.ScheduleID = &sid
	}
	base, err := storeArgs(occurrence)
	if err != nil {
		return 0, err
	}
	args := make([]string, 0, 6+len(base))
	args = append(args,
		due.ScheduleID,
		strconv.FormatInt(due.Definition.Revision, 10),
		timeMs(due.FireAt),
		timeMs(nextFireAt),
		strconv.FormatInt(occurrence.ID, 10),
		optString(occurrence.UniqueKey),
	)
	args = append(args, base...)
	raw, err := s.scripts.run(ctx, scriptCronCommit, args)
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	code, err := asInt64(raw)
	if err != nil {
		return 0, err
	}
	switch code {
	case 1:
		return spi.CommitStored, nil
	case 2:
		return spi.CommitSkipped, nil
	default:
		return spi.CommitNotCommitted, nil
	}
}

// Schedules lists up to limit schedule definitions ordered lexicographically after afterID.
func (s *Store) Schedules(ctx context.Context, afterID *string, limit int) ([]spi.ScheduleEntry, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	page := make([]spi.ScheduleEntry, 0, min(limit, pageChunk))
	from := "-"
	if afterID != nil {
		from = "(" + *afterID
	}
	for len(page) < limit {
		asked := limit - len(page)
		ids, err := s.client.ZRangeArgs(ctx, goredis.ZRangeArgs{
			Key:    s.keys.cronDefinitions,
			Start:  from,
			Stop:   "+",
			ByLex:  true,
			Offset: 0,
			Count:  int64(asked),
		}).Result()
		if err != nil {
			return nil, wrapRedisErr(err)
		}
		entries, err := s.scheduleEntries(ctx, ids, true)
		if err != nil {
			return nil, err
		}
		page = append(page, entries...)
		if len(ids) < asked {
			break
		}
		from = "(" + ids[len(ids)-1]
	}
	return page, nil
}

// UpcomingSchedules returns up to limit unpaused schedules ordered by next fire time.
// Damaged schedule hashes are skipped (logging one warning per ID) while reading on behind them.
func (s *Store) UpcomingSchedules(ctx context.Context, limit int) ([]spi.ScheduleEntry, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return nil, err
	}
	page := make([]spi.ScheduleEntry, 0, min(limit, pageChunk))
	var offset int64
	for len(page) < limit {
		asked := limit - len(page)
		ids, err := s.client.ZRange(ctx, s.keys.cron, offset, offset+int64(asked)-1).Result()
		if err != nil {
			return nil, wrapRedisErr(err)
		}
		entries, err := s.scheduleEntries(ctx, ids, true)
		if err != nil {
			return nil, err
		}
		page = append(page, entries...)
		if len(ids) < asked {
			break
		}
		offset += int64(len(ids))
	}
	return page, nil
}

// Schedule returns the schedule entry for scheduleID, or nil if it does not exist.
// A damaged schedule hash returns an ErrIllegalState error naming scheduleID without quoting stored values.
func (s *Store) Schedule(ctx context.Context, scheduleID string) (*spi.ScheduleEntry, error) {
	entries, err := s.scheduleEntries(ctx, []string{scheduleID}, false)
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, nil
	}
	return &entries[0], nil
}

func (s *Store) scheduleEntries(ctx context.Context, ids []string, skipUnreadable bool) ([]spi.ScheduleEntry, error) {
	if len(ids) == 0 {
		return []spi.ScheduleEntry{}, nil
	}
	pipe := s.client.Pipeline()
	cmds := make([]*goredis.MapStringStringCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.HGetAll(ctx, s.keys.cronDefinition(id))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, wrapRedisErr(err)
	}
	out := make([]spi.ScheduleEntry, 0, len(ids))
	for i, cmd := range cmds {
		h, err := cmd.Result()
		if err != nil {
			return nil, wrapRedisErr(err)
		}
		if len(h) == 0 {
			continue
		}
		entry, err := decodeScheduleEntry(ids[i], h)
		if err != nil {
			if _, ok := errors.AsType[*unreadableScheduleError](err); ok && skipUnreadable {
				s.warnScheduleOnce(ids[i])
				continue
			}
			return nil, err
		}
		out = append(out, entry)
	}
	return out, nil
}

// PauseSchedule pauses scheduleID if it matches expectedRevision (when non-nil).
func (s *Store) PauseSchedule(ctx context.Context, scheduleID string, expectedRevision *int64) (spi.ScheduleOutcome, error) {
	raw, err := s.scripts.run(ctx, scriptCronPause, []string{scheduleID, optRevision(expectedRevision)})
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	return parseScheduleOutcomeReply(raw)
}

// ResumeSchedule resumes a paused schedule, optionally updating its next fire time.
func (s *Store) ResumeSchedule(ctx context.Context, scheduleID string, expectedRevision *int64, nextFireAt *time.Time) (spi.ScheduleOutcome, error) {
	raw, err := s.scripts.run(ctx, scriptCronResume, []string{
		scheduleID,
		optRevision(expectedRevision),
		optTimeMs(nextFireAt),
	})
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	return parseScheduleOutcomeReply(raw)
}

// TriggerSchedule schedules an immediate or specified fire time for scheduleID under a new revision.
func (s *Store) TriggerSchedule(ctx context.Context, scheduleID string, expectedRevision *int64, fireAt time.Time) (spi.ScheduleOutcome, error) {
	raw, err := s.scripts.run(ctx, scriptCronTrigger, []string{
		scheduleID,
		optRevision(expectedRevision),
		timeMs(fireAt),
	})
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	return parseScheduleOutcomeReply(raw)
}

// SetNextFire advances a schedule's next fire time if its revision, unpaused state, and expectedFire match.
func (s *Store) SetNextFire(ctx context.Context, scheduleID string, revision int64, expectedFire, nextFireAt time.Time) (bool, error) {
	raw, err := s.scripts.run(ctx, scriptCronAdvance, []string{
		scheduleID,
		strconv.FormatInt(revision, 10),
		timeMs(expectedFire),
		timeMs(nextFireAt),
	})
	if err != nil {
		return false, wrapRedisErr(err)
	}
	code, err := asInt64(raw)
	if err != nil {
		return false, err
	}
	return code == 1, nil
}

// Task returns the task with id, or nil if no such task exists.
func (s *Store) Task(ctx context.Context, id int64) (*spi.TaskRecord, error) {
	found, err := s.load(ctx, []int64{id}, false)
	if err != nil {
		return nil, err
	}
	if len(found) == 0 {
		return nil, nil
	}
	return &found[0], nil
}

// TaskByKey returns the task currently holding unique key, or nil if none holds it.
func (s *Store) TaskByKey(ctx context.Context, key string) (*spi.TaskRecord, error) {
	var named string
	hasNamed := false
	for range 2 {
		holder, err := s.client.Get(ctx, s.keys.uniqueKey(key)).Result()
		if errors.Is(err, goredis.Nil) {
			return nil, nil
		}
		if err != nil {
			return nil, wrapRedisErr(err)
		}
		if hasNamed && holder == named {
			return nil, nil
		}
		named = holder
		hasNamed = true
		id, err := strconv.ParseInt(holder, 10, 64)
		if err != nil {
			return nil, nil
		}
		rec, err := s.Task(ctx, id)
		if err != nil {
			return nil, err
		}
		if rec != nil && recordHoldsKey(*rec, key) {
			return rec, nil
		}
	}
	return nil, nil
}

// HoldsKey reports whether task id currently owns unique key.
func (s *Store) HoldsKey(ctx context.Context, id int64, key string) (bool, error) {
	holder, err := s.client.Get(ctx, s.keys.uniqueKey(key)).Result()
	if errors.Is(err, goredis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, wrapRedisErr(err)
	}
	return holder == strconv.FormatInt(id, 10), nil
}

func recordHoldsKey(rec spi.TaskRecord, key string) bool {
	return rec.UniqueKey != nil && *rec.UniqueKey == key && (!rec.State.IsTerminal() || rec.KeyUntil != nil)
}

func (s *Store) load(ctx context.Context, ids []int64, skipUnreadable bool) ([]spi.TaskRecord, error) {
	if len(ids) == 0 {
		return []spi.TaskRecord{}, nil
	}
	pipe := s.client.Pipeline()
	hashes := make([]*goredis.MapStringStringCmd, len(ids))
	dataCmds := make([]*goredis.StringCmd, len(ids))
	stepsCmds := make([]*goredis.StringCmd, len(ids))
	failureCmds := make([]*goredis.StringSliceCmd, len(ids))
	for i, id := range ids {
		hashes[i] = pipe.HGetAll(ctx, s.keys.task(id))
		dataCmds[i] = pipe.Get(ctx, s.keys.data(id))
		stepsCmds[i] = pipe.Get(ctx, s.keys.steps(id))
		failureCmds[i] = pipe.LRange(ctx, s.keys.failures(id), 0, -1)
	}
	// Missing payload or steps keys return goredis.Nil, so inspect each command individually.
	_, execErr := pipe.Exec(ctx)
	for i := range ids {
		if err := hashes[i].Err(); err != nil {
			return nil, wrapRedisErr(err)
		}
		if err := dataCmds[i].Err(); err != nil && !errors.Is(err, goredis.Nil) {
			return nil, wrapRedisErr(err)
		}
		if err := stepsCmds[i].Err(); err != nil && !errors.Is(err, goredis.Nil) {
			return nil, wrapRedisErr(err)
		}
		if err := failureCmds[i].Err(); err != nil {
			return nil, wrapRedisErr(err)
		}
	}
	if execErr != nil && !errors.Is(execErr, goredis.Nil) {
		return nil, wrapRedisErr(execErr)
	}

	out := make([]spi.TaskRecord, 0, len(ids))
	for i, id := range ids {
		h := hashes[i].Val()
		if len(h) == 0 {
			continue
		}
		var payload *string
		if dataCmds[i].Err() == nil {
			v := dataCmds[i].Val()
			payload = &v
		}
		var steps *string
		if stepsCmds[i].Err() == nil {
			v := stepsCmds[i].Val()
			steps = &v
		}
		rec, err := fromHash(id, h, payload, steps, failureCmds[i].Val())
		if err != nil {
			var unreadable *spi.UnreadableTaskError
			if skipUnreadable && errors.As(err, &unreadable) {
				continue
			}
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}

// Counts returns per-queue task counts across all seven states from one atomic script read.
func (s *Store) Counts(ctx context.Context) (map[int]spi.StateCounts, error) {
	raw, err := s.scripts.run(ctx, scriptCounts, nil)
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	rows, err := asSlice(raw)
	if err != nil {
		return nil, err
	}
	out := make(map[int]spi.StateCounts, len(rows))
	for _, rawRow := range rows {
		row, err := asSlice(rawRow)
		if err != nil || len(row) < 8 {
			return nil, spi.StoreErr("malformed counts reply row")
		}
		nums := make([]int64, 8)
		for i := range 8 {
			n, err := asInt64(row[i])
			if err != nil {
				return nil, err
			}
			nums[i] = n
		}
		out[int(nums[0])] = spi.StateCounts{
			Queued:    nums[1],
			Scheduled: nums[2],
			Leased:    nums[3],
			Succeeded: nums[4],
			Dead:      nums[5],
			Cancelled: nums[6],
			Expired:   nums[7],
		}
	}
	return out, nil
}

// QueuedByType returns queued task counts per queue ID and task type ID.
func (s *Store) QueuedByType(ctx context.Context) (map[int]map[int]int64, error) {
	raw, err := s.scripts.run(ctx, scriptQueuedByType, nil)
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	rows, err := asSlice(raw)
	if err != nil {
		return nil, err
	}
	out := make(map[int]map[int]int64, len(rows))
	for _, rawRow := range rows {
		row, err := asSlice(rawRow)
		if err != nil || len(row) < 2 {
			return nil, spi.StoreErr("malformed queued-by-type reply row")
		}
		qid, err := asInt64(row[0])
		if err != nil {
			return nil, err
		}
		pairs, err := asSlice(row[1])
		if err != nil {
			return nil, err
		}
		counts := make(map[int]int64, len(pairs))
		for _, rawPair := range pairs {
			pair, err := asSlice(rawPair)
			if err != nil || len(pair) < 2 {
				return nil, spi.StoreErr("malformed queued-by-type pair")
			}
			tid, err := asInt64(pair[0])
			if err != nil {
				return nil, err
			}
			cnt, err := asInt64(pair[1])
			if err != nil {
				return nil, err
			}
			counts[int(tid)] = cnt
		}
		out[int(qid)] = counts
	}
	return out, nil
}

type zsetEntry struct {
	score  float64
	member string
}

// Tasks returns one cursor-paged slice of tasks in state, optionally filtered to queueID.
func (s *Store) Tasks(ctx context.Context, state spi.TaskState, queueID *int, cursor *string, limit int) (spi.TaskPage, error) {
	if err := spi.RequireLimit(limit); err != nil {
		return spi.TaskPage{}, err
	}
	var pos *zsetEntry
	if cursor != nil {
		decoded, err := decodeCursor(*cursor)
		if err != nil {
			return spi.TaskPage{}, err
		}
		pos = &decoded
	}
	probe := limit + 1
	if limit == math.MaxInt {
		probe = math.MaxInt
	}
	found, err := s.listing(ctx, state, queueID, pos, probe)
	if err != nil {
		return spi.TaskPage{}, err
	}
	entries := found[:min(limit, len(found))]
	ids := make([]int64, len(entries))
	for i, e := range entries {
		id, err := strconv.ParseInt(e.member, 10, 64)
		if err != nil {
			return spi.TaskPage{}, spi.StoreWrap("parse listed task id", err)
		}
		ids[i] = id
	}
	loaded, err := s.load(ctx, ids, true)
	if err != nil {
		return spi.TaskPage{}, err
	}
	// A task can transition to another state between reading zset IDs and loading its hash.
	items := make([]spi.TaskRecord, 0, len(loaded))
	for _, rec := range loaded {
		if rec.State == state {
			items = append(items, rec)
		}
	}
	var next *string
	if len(found) > limit {
		last := entries[len(entries)-1]
		token := strconv.FormatInt(int64(last.score), 10) + ":" + last.member
		next = &token
	}
	return spi.TaskPage{Items: items, Next: next}, nil
}

func decodeCursor(cursor string) (zsetEntry, error) {
	colon := strings.IndexByte(cursor, ':')
	if colon <= 0 {
		return zsetEntry{}, spi.Validation("malformed cursor")
	}
	score, err := strconv.ParseInt(cursor[:colon], 10, 64)
	if err != nil {
		return zsetEntry{}, spi.Validation("malformed cursor")
	}
	id, err := strconv.ParseInt(cursor[colon+1:], 10, 64)
	if err != nil {
		return zsetEntry{}, spi.Validation("malformed cursor")
	}
	return zsetEntry{
		score:  float64(score),
		member: strconv.FormatInt(id, 10),
	}, nil
}

func (s *Store) listing(ctx context.Context, state spi.TaskState, queueID *int, after *zsetEntry, limit int) ([]zsetEntry, error) {
	out := make([]zsetEntry, 0, min(limit, pageChunk))
	pos := after
	for len(out) < limit {
		size := min(pageChunk, limit-len(out))
		chunk, err := s.listPage(ctx, state, queueID, pos, size)
		if err != nil {
			return nil, err
		}
		out = append(out, chunk...)
		if len(chunk) < size {
			break
		}
		last := out[len(out)-1]
		pos = &last
	}
	return out, nil
}

func (s *Store) listPage(ctx context.Context, state spi.TaskState, queueID *int, after *zsetEntry, size int) ([]zsetEntry, error) {
	mode := "i"
	switch state {
	case spi.StateQueued:
		mode = "q"
	case spi.StateScheduled:
		mode = "s"
	}
	cscore := ""
	cmember := ""
	if after != nil {
		cscore = strconv.FormatInt(int64(after.score), 10)
		cmember = after.member
	}
	args := []string{mode, strconv.Itoa(state.Code()), cscore, cmember, strconv.Itoa(size)}
	if queueID != nil {
		args = append(args, strconv.Itoa(*queueID))
	}
	raw, err := s.scripts.run(ctx, scriptList, args)
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	items, err := asSlice(raw)
	if err != nil {
		return nil, err
	}
	out := make([]zsetEntry, 0, len(items)/2)
	for i := 0; i+1 < len(items); i += 2 {
		member, err := asString(items[i])
		if err != nil {
			return nil, err
		}
		scoreText, err := asString(items[i+1])
		if err != nil {
			return nil, err
		}
		score, err := strconv.ParseFloat(scoreText, 64)
		if err != nil {
			return nil, spi.StoreWrap("parse zset score", err)
		}
		out = append(out, zsetEntry{score: score, member: member})
	}
	return out, nil
}

// Cancel cancels a waiting task immediately or records a cancel request on a leased task.
func (s *Store) Cancel(ctx context.Context, id int64, revision int, reason *string, effect *spi.ScheduleEffect) (spi.CancelOutcome, error) {
	args := []string{
		strconv.FormatInt(id, 10),
		strconv.Itoa(revision),
		optionalText(reason),
	}
	args = append(args, effectArgs(effect)...)
	raw, err := s.scripts.run(ctx, scriptCancel, args)
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	answer, err := asString(raw)
	if err != nil {
		return 0, err
	}
	switch stripEffectPlus(effect, answer) {
	case "CANCELLED":
		return spi.CancelCancelled, nil
	case "REQUESTED":
		return spi.CancelRequested, nil
	case "NOT_FOUND":
		return spi.CancelNotFound, nil
	case "STALE":
		return spi.CancelStale, nil
	case "FINISHED":
		return spi.CancelFinished, nil
	default:
		return 0, spi.StoreErrorf("unexpected cancel outcome %q", answer)
	}
}

// Retry moves a DEAD, CANCELLED, or EXPIRED task back to QUEUED.
func (s *Store) Retry(ctx context.Context, id int64, revision int) (spi.RetryOutcome, error) {
	raw, err := s.scripts.run(ctx, scriptRetry, []string{
		strconv.FormatInt(id, 10),
		strconv.Itoa(revision),
	})
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	answer, err := asString(raw)
	if err != nil {
		return 0, err
	}
	switch answer {
	case "KEY_HELD":
		return 0, spi.StoreErrorf("Cannot retry task %d: its unique key is held by another task", id)
	case "RETRIED":
		return spi.RetryRetried, nil
	case "NOT_FOUND":
		return spi.RetryNotFound, nil
	case "STALE":
		return spi.RetryStale, nil
	case "NOT_RETRYABLE":
		return spi.RetryNotRetryable, nil
	default:
		return 0, spi.StoreErrorf("unexpected retry outcome %q", answer)
	}
}

// Delete removes a task in any non-leased state and applies any schedule effect.
func (s *Store) Delete(ctx context.Context, id int64, revision int, effect *spi.ScheduleEffect) (spi.DeleteOutcome, error) {
	args := []string{
		strconv.FormatInt(id, 10),
		strconv.Itoa(revision),
	}
	args = append(args, effectArgs(effect)...)
	raw, err := s.scripts.run(ctx, scriptDelete, args)
	if err != nil {
		return 0, wrapRedisErr(err)
	}
	answer, err := asString(raw)
	if err != nil {
		return 0, err
	}
	switch stripEffectPlus(effect, answer) {
	case "DELETED":
		return spi.DeleteDeleted, nil
	case "NOT_FOUND":
		return spi.DeleteNotFound, nil
	case "STALE":
		return spi.DeleteStale, nil
	case "LEASED":
		return spi.DeleteLeased, nil
	default:
		return 0, spi.StoreErrorf("unexpected delete outcome %q", answer)
	}
}

// PauseQueue pauses or unpauses a registered queue so Claim skips or resumes it.
func (s *Store) PauseQueue(ctx context.Context, queueID int, paused bool) error {
	qid := strconv.Itoa(queueID)
	if paused {
		if _, err := s.scripts.run(ctx, scriptPauseQueue, []string{qid}); err != nil {
			return wrapRedisErr(err)
		}
		return nil
	}
	if err := s.client.SRem(ctx, s.keys.paused, qid).Err(); err != nil {
		return wrapRedisErr(err)
	}
	return nil
}

// Queues returns all registered queues ordered by ID together with their paused state.
func (s *Store) Queues(ctx context.Context) ([]spi.QueueInfo, error) {
	pausedList, err := s.client.SMembers(ctx, s.keys.paused).Result()
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	paused := make(map[string]struct{}, len(pausedList))
	for _, q := range pausedList {
		paused[q] = struct{}{}
	}
	names, err := s.names(ctx, "queue")
	if err != nil {
		return nil, err
	}
	ids := make([]int, 0, len(names))
	for id := range names {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]spi.QueueInfo, len(ids))
	for i, id := range ids {
		_, isPaused := paused[strconv.Itoa(id)]
		out[i] = spi.QueueInfo{
			ID:     id,
			Name:   names[id],
			Paused: isPaused,
		}
	}
	return out, nil
}

// Heartbeat updates a runner's last-seen timestamp, running count, and accepting flag.
func (s *Store) Heartbeat(ctx context.Context, runnerID int, label string, queueIDs, typeIDs map[int]struct{}, running int, accepting bool) error {
	_, err := s.scripts.run(ctx, scriptHeartbeat, []string{
		strconv.Itoa(runnerID),
		strconv.Itoa(running),
		boolFlag(accepting),
		label,
		encodeIntSetJSON(queueIDs),
		encodeIntSetJSON(typeIDs),
	})
	if err != nil {
		return wrapRedisErr(err)
	}
	return nil
}

// Runners returns all registered runner records ordered by runner ID.
// Damaged runner records are skipped with one warning per runner ID.
func (s *Store) Runners(ctx context.Context) ([]spi.RunnerRecord, error) {
	rawIDs, err := s.client.ZRange(ctx, s.keys.runners, 0, -1).Result()
	if err != nil {
		return nil, wrapRedisErr(err)
	}
	if len(rawIDs) == 0 {
		return []spi.RunnerRecord{}, nil
	}
	ids := make([]int, 0, len(rawIDs))
	for _, rawID := range rawIDs {
		id, err := strconv.Atoi(rawID)
		if err != nil {
			s.warnRunnerOnce(rawID)
			continue
		}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return []spi.RunnerRecord{}, nil
	}
	slices.Sort(ids)

	pipe := s.client.Pipeline()
	cmds := make([]*goredis.MapStringStringCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.HGetAll(ctx, s.keys.runner(id))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, wrapRedisErr(err)
	}
	out := make([]spi.RunnerRecord, 0, len(ids))
	for i, cmd := range cmds {
		h, err := cmd.Result()
		if err != nil {
			return nil, wrapRedisErr(err)
		}
		if len(h) == 0 {
			continue
		}
		rec, ok := decodeRunnerRecord(ids[i], h)
		if !ok {
			s.warnRunnerOnce(strconv.Itoa(ids[i]))
			continue
		}
		out = append(out, rec)
	}
	return out, nil
}

func decodeRunnerRecord(id int, h map[string]string) (spi.RunnerRecord, bool) {
	startedMs, err := strconv.ParseInt(h[fStarted], 10, 64)
	if err != nil {
		return spi.RunnerRecord{}, false
	}
	seenMs, err := strconv.ParseInt(h[fSeen], 10, 64)
	if err != nil {
		return spi.RunnerRecord{}, false
	}
	running := 0
	if rawRunning, ok := h[fRunning]; ok {
		running, err = strconv.Atoi(rawRunning)
		if err != nil {
			return spi.RunnerRecord{}, false
		}
	}
	qIDs, err := decodeIntSetJSON(h[fQueues])
	if err != nil {
		return spi.RunnerRecord{}, false
	}
	tIDs, err := decodeIntSetJSON(h[fTypes])
	if err != nil {
		return spi.RunnerRecord{}, false
	}
	return spi.RunnerRecord{
		ID:         id,
		Label:      h[fLabel],
		StartedAt:  time.UnixMilli(startedMs).UTC(),
		LastSeenAt: time.UnixMilli(seenMs).UTC(),
		Running:    running,
		Accepting:  h[fAccepting] == "1",
		QueueIDs:   qIDs,
		TypeIDs:    tIDs,
	}, true
}

func decodeScheduleEntry(id string, h map[string]string) (spi.ScheduleEntry, error) {
	def, err := decodeDefinition(id, h)
	if err != nil {
		return spi.ScheduleEntry{}, err
	}
	nextMs, err := strconv.ParseInt(h[fNext], 10, 64)
	if err != nil {
		return spi.ScheduleEntry{}, &unreadableScheduleError{id: id}
	}
	return spi.ScheduleEntry{
		Definition: def,
		NextFireAt: time.UnixMilli(nextMs).UTC(),
	}, nil
}

func decodeDefinition(id string, h map[string]string) (spi.StoredSchedule, error) {
	typeID, err := strconv.Atoi(h[fType])
	if err != nil {
		return spi.StoredSchedule{}, &unreadableScheduleError{id: id}
	}
	payloadVersion, err := strconv.Atoi(h[fPayloadVersion])
	if err != nil {
		return spi.StoredSchedule{}, &unreadableScheduleError{id: id}
	}
	queueID, err := strconv.Atoi(h[fQueue])
	if err != nil {
		return spi.StoredSchedule{}, &unreadableScheduleError{id: id}
	}
	maxAttempts, err := strconv.Atoi(h[fMaxAttempts])
	if err != nil {
		return spi.StoredSchedule{}, &unreadableScheduleError{id: id}
	}
	revision, err := strconv.ParseInt(h[fRevision], 10, 64)
	if err != nil {
		return spi.StoredSchedule{}, &unreadableScheduleError{id: id}
	}
	var catchUp int
	if raw, ok := h[fCatchUp]; ok {
		catchUp, err = strconv.Atoi(raw)
		if err != nil {
			return spi.StoredSchedule{}, &unreadableScheduleError{id: id}
		}
	}
	var fixedDelay *time.Duration
	if raw, ok := h[fFixedDelay]; ok {
		ms, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return spi.StoredSchedule{}, &unreadableScheduleError{id: id}
		}
		d := time.Duration(ms) * time.Millisecond
		fixedDelay = &d
	}
	var maxRunTime *time.Duration
	if raw, ok := h[fMaxRunTime]; ok {
		ms, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return spi.StoredSchedule{}, &unreadableScheduleError{id: id}
		}
		d := time.Duration(ms) * time.Millisecond
		maxRunTime = &d
	}
	return spi.StoredSchedule{
		ScheduleID:      id,
		TypeID:          typeID,
		PayloadVersion:  payloadVersion,
		QueueID:         queueID,
		Account:         mapOptString(h, fAccount),
		Cron:            mapOptString(h, fCron),
		Zone:            mapOptString(h, fZone),
		Misfire:         mapOptString(h, fMisfire),
		CatchUpMaxFires: catchUp,
		FixedDelay:      fixedDelay,
		OverlapSkip:     h[fOverlapSkip] == "1",
		EncodedPayload:  mapOptString(h, fData),
		MaxAttempts:     maxAttempts,
		MaxRunTime:      maxRunTime,
		Paused:          h[fPaused] == "1",
		Revision:        revision,
	}, nil
}

func mapOptString(m map[string]string, key string) *string {
	v, ok := m[key]
	if !ok {
		return nil
	}
	return &v
}

func appliedEffect(effect *spi.ScheduleEffect, code int64) bool {
	if code == 2 && effect != nil {
		effect.MarkApplied()
	}
	return code >= 1
}

func stripEffectPlus(effect *spi.ScheduleEffect, answer string) string {
	if !strings.HasSuffix(answer, "+") {
		return answer
	}
	if effect != nil {
		effect.MarkApplied()
	}
	return answer[:len(answer)-1]
}

func effectArgs(effect *spi.ScheduleEffect) []string {
	if effect == nil {
		return []string{"", "", ""}
	}
	next := ""
	if !effect.IsPause() {
		next = timeMs(*effect.NextFireAt())
	}
	return []string{
		effect.ScheduleID(),
		strconv.FormatInt(effect.OccurrenceID(), 10),
		next,
	}
}

// optionalText encodes nil as "" and non-nil s as "=" + s so scripts distinguish unset from empty string.
func optionalText(text *string) string {
	if text == nil {
		return ""
	}
	return "=" + *text
}

func optString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func optRevision(rev *int64) string {
	if rev == nil {
		return ""
	}
	return strconv.FormatInt(*rev, 10)
}

func timeMs(t time.Time) string {
	return strconv.FormatInt(t.UnixMilli(), 10)
}

func optTimeMs(t *time.Time) string {
	if t == nil {
		return ""
	}
	return timeMs(*t)
}

func boolFlag(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

func encodeIntSetJSON(ids map[int]struct{}) string {
	list := make([]int, 0, len(ids))
	for id := range ids {
		list = append(list, id)
	}
	slices.Sort(list)
	b, _ := json.Marshal(list)
	return string(b)
}

func decodeIntSetJSON(text string) (map[int]struct{}, error) {
	if text == "" {
		return map[int]struct{}{}, nil
	}
	var list []int
	if err := json.Unmarshal([]byte(text), &list); err != nil {
		return nil, err
	}
	out := make(map[int]struct{}, len(list))
	for _, id := range list {
		out[id] = struct{}{}
	}
	return out, nil
}

func parsePutScheduleOutcome(s string) (spi.PutScheduleOutcome, error) {
	switch s {
	case "CREATED":
		return spi.PutScheduleCreated, nil
	case "CHANGED":
		return spi.PutScheduleChanged, nil
	case "UNCHANGED":
		return spi.PutScheduleUnchanged, nil
	default:
		return 0, spi.StoreErrorf("unexpected put schedule outcome %q", s)
	}
}

func parseScheduleOutcomeReply(raw any) (spi.ScheduleOutcome, error) {
	s, err := asString(raw)
	if err != nil {
		return 0, err
	}
	switch s {
	case "APPLIED":
		return spi.ScheduleApplied, nil
	case "NOT_FOUND":
		return spi.ScheduleNotFound, nil
	case "STALE":
		return spi.ScheduleStale, nil
	default:
		return 0, spi.StoreErrorf("unexpected schedule outcome %q", s)
	}
}

func infoField(info, name string) (string, bool) {
	prefix := name + ":"
	for line := range strings.SplitSeq(info, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if val, ok := strings.CutPrefix(line, prefix); ok {
			return strings.TrimSpace(val), true
		}
	}
	return "", false
}

func isRedisServerError(err error) bool {
	if err == nil || errors.Is(err, goredis.Nil) {
		return false
	}
	var redisErr goredis.Error
	return errors.As(err, &redisErr)
}

func wrapRedisErr(err error) error {
	if err == nil {
		return nil
	}
	return spi.StoreWrap("Redis call failed", err)
}

func asInt64(v any) (int64, error) {
	switch n := v.(type) {
	case int64:
		return n, nil
	case int:
		return int64(n), nil
	case string:
		parsed, err := strconv.ParseInt(n, 10, 64)
		if err != nil {
			return 0, spi.StoreWrap("parse Redis integer reply", err)
		}
		return parsed, nil
	default:
		return 0, spi.StoreErrorf("unexpected Redis reply type %T, expected integer", v)
	}
}

func asString(v any) (string, error) {
	s, ok := v.(string)
	if !ok {
		return "", spi.StoreErrorf("unexpected Redis reply type %T, expected string", v)
	}
	return s, nil
}

func asSlice(v any) ([]any, error) {
	list, ok := v.([]any)
	if !ok {
		return nil, spi.StoreErrorf("unexpected Redis reply type %T, expected array", v)
	}
	return list, nil
}
