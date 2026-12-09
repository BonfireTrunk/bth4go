// Package sqlite provides a SQLite-backed implementation of spi.FullStore using database/sql.
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

const (
	// SchemaVersion is the schema version stored in the meta table and required by Init.
	SchemaVersion = 2

	// MinBusyTimeoutMs is the smallest SQLite busy_timeout, in milliseconds, that Init accepts.
	MinBusyTimeoutMs = 1000

	maxFailures   = 20
	maxRegistryID = math.MaxInt16
	failedMsg     = "SQLite task store operation failed"

	nextTaskID      = "next_task_id"
	nextRunnerID    = "next_worker_id"
	nextQueueID     = "next_queue_id"
	nextTypeID      = "next_type_id"
	nextScheduleRev = "next_schedule_rev"

	// keyOnlyState marks a task removed while its unique key's keep window is still open.
	// The row keeps id, queue, type, unique_key, and key_until so the unique index enforces
	// uniqueness until key_until passes; all reads ignore it.
	keyOnlyState = 7

	keyReleaseSQL = " unique_key = CASE WHEN key_keep_ms IS NULL THEN NULL ELSE unique_key END," +
		" key_until = CASE WHEN key_keep_ms IS NULL OR unique_key IS NULL THEN NULL ELSE ?1 + key_keep_ms END"

	toKeyOnlySQL = " state = 7, state_changed = ?1, data = NULL," +
		" account = NULL, headers = NULL, retry_policy = NULL, schedule_id = NULL, retry_of = NULL," +
		" start_by = NULL, max_run_ms = NULL, cancel_requested_at = NULL, cancel_reason = NULL," +
		" progress = NULL, steps = NULL, failures = NULL, worker_id = NULL, lease_until = NULL," +
		" claimed_at = NULL"

	keyWindowSQL = " key_until = ?1 + key_keep_ms"

	fenceSQL = " WHERE id = ?2 AND revision = ?3 AND state = 2"

	taskColumns = "id, revision, queue_id, type_id, payload_version, state, attempts, max_attempts," +
		" created, due, state_changed, data, worker_id, lease_until, claimed_at, account," +
		" headers, unique_key, key_keep_ms, key_until, retry_policy, schedule_id, retry_of," +
		" start_by, max_run_ms, cancel_requested_at, cancel_reason, progress, steps, failures"

	scheduleColumns = "id, type_id, payload_version, queue_id, account, cron, zone," +
		" misfire, catch_up_max, fixed_delay_ms, overlap_skip, data, max_attempts, max_run_ms, paused, rev," +
		" next_fire, occurrence_id, triggered"
)

var namespacePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,40}$`)

var _ spi.FullStore = (*Store)(nil)

// ExecQueryer is the subset of *sql.Tx and *sql.Conn used by Store.EnqueueTx.
type ExecQueryer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Option configures a Store created by NewStore.
type Option func(*storeConfig)

type storeConfig struct {
	clock spi.Clock
}

// WithClock sets the time source used for due times, leases, retention, and key windows.
func WithClock(clock spi.Clock) Option {
	return func(c *storeConfig) {
		c.clock = clock
	}
}

// Store implements spi.FullStore on SQLite (3.45 or newer in WAL mode) via database/sql.
type Store struct {
	db        *sql.DB
	clock     spi.Clock
	writeMu   sync.Mutex
	namespace string

	meta     string
	queue    string
	typeTbl  string
	runner   string
	task     string
	schedule string

	insertSQL                 string
	commitInsertSQL           string
	renewSQL                  string
	finishCancelledSQL        string
	finishCancelledExpiredSQL string
	ackDeleteSQL              string
	ackKeyOnlySQL             string
	ackKeepSQL                string
	failLockSQL               string
	rescheduleSQL             string
	unclaimSQL                string
	saveStepsSQL              string
	progressSQL               string
	nextDueSQL                string
	reclaimSQL                string
	endLeasesSQL              string
}

// NewStore constructs a SQLite task store for namespace using db.
// The store does not close db.
func NewStore(db *sql.DB, namespace string, opts ...Option) (*Store, error) {
	if db == nil {
		return nil, spi.Configuration("db is required")
	}
	if !namespacePattern.MatchString(namespace) {
		return nil, spi.Configurationf("namespace must match %s", namespacePattern.String())
	}
	if namespace == "sqlite" || strings.HasPrefix(namespace, "sqlite_") {
		return nil, spi.Configurationf(
			"namespace %s would make table names starting with sqlite_, which SQLite reserves for itself",
			namespace,
		)
	}
	cfg := storeConfig{clock: spi.SystemClock()}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.clock == nil {
		return nil, spi.Configuration("clock is required")
	}

	taskTbl := namespace + "_task"
	finishCancelled := "UPDATE " + taskTbl + " SET state = 5, revision = revision + 1, state_changed = ?1," +
		" cancel_reason = ?4, cancel_requested_at = COALESCE(cancel_requested_at, ?1)," +
		" lease_until = NULL, data = CASE WHEN ?5 <> 0 THEN data ELSE NULL END," + keyReleaseSQL + fenceSQL

	return &Store{
		db:        db,
		clock:     cfg.clock,
		namespace: namespace,
		meta:      namespace + "_meta",
		queue:     namespace + "_queue",
		typeTbl:   namespace + "_type",
		runner:    namespace + "_worker",
		task:      taskTbl,
		schedule:  namespace + "_schedule",

		insertSQL: "INSERT INTO " + taskTbl +
			" (id, revision, queue_id, type_id, payload_version, state, attempts, max_attempts, created," +
			" due, state_changed, data, account, headers, unique_key, key_keep_ms, retry_policy, schedule_id," +
			" retry_of, start_by, max_run_ms)" +
			" VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)" +
			" ON CONFLICT DO NOTHING",
		commitInsertSQL: "INSERT INTO " + taskTbl +
			" (id, revision, queue_id, type_id, payload_version, state, attempts, max_attempts, created," +
			" due, state_changed, data, account, headers, retry_policy, schedule_id, unique_key, key_keep_ms," +
			" start_by, max_run_ms, retry_of)" +
			" VALUES (?, ?, ?, ?, ?, 1, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)" +
			" ON CONFLICT DO NOTHING",
		renewSQL: "UPDATE " + taskTbl + " SET lease_until = ?1 + ?2 WHERE id = ?3 AND revision = ?4 AND state = 2" +
			" AND lease_until > ?1 RETURNING cancel_requested_at IS NOT NULL",
		finishCancelledSQL:        finishCancelled,
		finishCancelledExpiredSQL: finishCancelled + " AND lease_until <= ?1",
		ackDeleteSQL: "DELETE FROM " + taskTbl + " WHERE id = ?1 AND revision = ?2 AND state = 2" +
			" AND (key_keep_ms IS NULL OR unique_key IS NULL)",
		ackKeyOnlySQL: "UPDATE " + taskTbl + " SET" + toKeyOnlySQL + ", revision = revision + 1," + keyWindowSQL + fenceSQL +
			" AND key_keep_ms IS NOT NULL AND unique_key IS NOT NULL",
		ackKeepSQL: "UPDATE " + taskTbl + " SET state = 3, revision = revision + 1, state_changed = ?1," +
			" lease_until = NULL, data = CASE WHEN ?4 <> 0 THEN data ELSE NULL END," + keyReleaseSQL + fenceSQL,
		failLockSQL: "SELECT attempts, max_attempts, failures," +
			" key_keep_ms IS NOT NULL AND unique_key IS NOT NULL, lease_until <= ?1" +
			" FROM " + taskTbl + fenceSQL,
		rescheduleSQL: "UPDATE " + taskTbl + " SET state = 1, due = ?4, attempts = attempts - 1," +
			" revision = revision + 1, state_changed = ?1, lease_until = NULL, worker_id = NULL" + fenceSQL,
		unclaimSQL: "UPDATE " + taskTbl + " SET state = 0, attempts = attempts - 1," +
			" revision = revision + 1, state_changed = ?1, lease_until = NULL, worker_id = NULL" + fenceSQL,
		saveStepsSQL: "UPDATE " + taskTbl + " SET steps = ?1" + fenceSQL,
		progressSQL:  "UPDATE " + taskTbl + " SET progress = ?1" + fenceSQL,
		nextDueSQL:   "SELECT min(due) FROM " + taskTbl + " WHERE state = 1",
		reclaimSQL: "SELECT id, revision, attempts, max_attempts, queue_id, type_id, cancel_requested_at IS NOT NULL FROM " +
			taskTbl + " WHERE state = 2 AND lease_until <= ? ORDER BY lease_until, id LIMIT ?",
		endLeasesSQL: "UPDATE " + taskTbl + " SET lease_until = claimed_at" +
			" WHERE id IN (SELECT value FROM json_each(?)) AND state = 2 AND worker_id = ?",
	}, nil
}

// Info returns the store engine identifier and schema version.
func (s *Store) Info() spi.StoreInfo {
	return spi.StoreInfo{Engine: "sqlite", SchemaVersion: SchemaVersion}
}

// String returns a concise diagnostic description of the store.
func (s *Store) String() string {
	return "sqlite.Store[" + s.namespace + "]"
}

// SchemaStatements returns the idempotent DDL statements for this store's namespace.
func (s *Store) SchemaStatements() []string {
	return []string{
		"CREATE TABLE IF NOT EXISTS " + s.meta +
			" (key TEXT NOT NULL PRIMARY KEY, value INTEGER NOT NULL) STRICT",
		"CREATE TABLE IF NOT EXISTS " + s.queue + " (" +
			" id INTEGER PRIMARY KEY," +
			" name TEXT NOT NULL UNIQUE," +
			" paused INTEGER NOT NULL) STRICT",
		"CREATE TABLE IF NOT EXISTS " + s.typeTbl +
			" (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE) STRICT",
		"CREATE TABLE IF NOT EXISTS " + s.runner + " (" +
			" id INTEGER PRIMARY KEY," +
			" label TEXT NOT NULL," +
			" started_at INTEGER NOT NULL," +
			" last_seen INTEGER NOT NULL," +
			" running INTEGER NOT NULL," +
			" accepting INTEGER NOT NULL," +
			" queue_ids TEXT NOT NULL," +
			" type_ids TEXT NOT NULL) STRICT",
		"CREATE TABLE IF NOT EXISTS " + s.task + " (" +
			" id INTEGER PRIMARY KEY," +
			" revision INTEGER NOT NULL," +
			" queue_id INTEGER NOT NULL," +
			" type_id INTEGER NOT NULL," +
			" payload_version INTEGER NOT NULL," +
			" state INTEGER NOT NULL," +
			" attempts INTEGER NOT NULL," +
			" max_attempts INTEGER NOT NULL," +
			" created INTEGER NOT NULL," +
			" due INTEGER NOT NULL," +
			" state_changed INTEGER NOT NULL," +
			" data TEXT," +
			" worker_id INTEGER," +
			" lease_until INTEGER," +
			" claimed_at INTEGER," +
			" account TEXT," +
			" headers TEXT," +
			" unique_key TEXT," +
			" key_keep_ms INTEGER," +
			" key_until INTEGER," +
			" retry_policy TEXT," +
			" schedule_id TEXT," +
			" retry_of INTEGER," +
			" start_by INTEGER," +
			" max_run_ms INTEGER," +
			" cancel_requested_at INTEGER," +
			" cancel_reason TEXT," +
			" progress TEXT," +
			" steps TEXT," +
			" failures TEXT) STRICT",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_queued ON " + s.task +
			" (queue_id, due, id, type_id) WHERE state = 0",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_scheduled ON " + s.task +
			" (due) WHERE state = 1",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_leased ON " + s.task +
			" (lease_until) WHERE state = 2",
		// OR of the four terminal codes lets SQLite match single-state queries against this partial index.
		"CREATE INDEX IF NOT EXISTS " + s.task + "_finished ON " + s.task +
			" (state, state_changed, id) WHERE state = 3 OR state = 4 OR state = 5 OR state = 6",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_finished_queue ON " + s.task +
			" (queue_id, state, state_changed, id) WHERE state = 3 OR state = 4 OR state = 5 OR state = 6",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_counts ON " + s.task +
			" (queue_id, state) WHERE state < " + strconv.Itoa(keyOnlyState),
		"CREATE UNIQUE INDEX IF NOT EXISTS " + s.task + "_unique_key ON " + s.task +
			" (unique_key) WHERE unique_key IS NOT NULL",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_key_until ON " + s.task +
			" (key_until) WHERE key_until IS NOT NULL",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_start_by ON " + s.task +
			" (start_by) WHERE start_by IS NOT NULL AND state < 2",
		"CREATE TABLE IF NOT EXISTS " + s.schedule + " (" +
			" id TEXT NOT NULL PRIMARY KEY," +
			" type_id INTEGER NOT NULL," +
			" payload_version INTEGER NOT NULL," +
			" queue_id INTEGER NOT NULL," +
			" account TEXT," +
			" cron TEXT," +
			" zone TEXT," +
			" misfire TEXT," +
			" catch_up_max INTEGER," +
			" fixed_delay_ms INTEGER," +
			" overlap_skip INTEGER NOT NULL," +
			" data TEXT," +
			" max_attempts INTEGER NOT NULL," +
			" max_run_ms INTEGER," +
			" paused INTEGER NOT NULL," +
			" rev INTEGER NOT NULL," +
			" occurrence_id INTEGER," +
			" next_fire INTEGER NOT NULL," +
			" triggered INTEGER NOT NULL) STRICT",
		"CREATE INDEX IF NOT EXISTS " + s.schedule + "_due ON " + s.schedule +
			" (next_fire, id) WHERE paused = 0",
		"INSERT INTO " + s.meta + " (key, value) VALUES ('schema_version', " + strconv.Itoa(SchemaVersion) + ")," +
			" ('" + nextTaskID + "', 1), ('" + nextRunnerID + "', 1), ('" + nextQueueID +
			"', 1), ('" + nextTypeID + "', 1), ('" + nextScheduleRev + "', 1)" +
			" ON CONFLICT (key) DO NOTHING",
	}
}

// Init checks connection settings (WAL mode and busy_timeout >= MinBusyTimeoutMs) and verifies
// or creates the schema for this store's namespace. A matching schema runs no DDL and takes no
// SQLite write lock.
func (s *Store) Init(ctx context.Context) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	return s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		if err := checkConnectionSettings(ctx, conn); err != nil {
			return err
		}
		present, err := s.schemaPresent(ctx, conn)
		if err != nil || present {
			return err
		}
		return s.inside(ctx, conn, "BEGIN IMMEDIATE", func(ctx context.Context, tx *sql.Conn) error {
			present, err := s.schemaPresent(ctx, tx)
			if err != nil || present {
				return err
			}
			for _, stmt := range s.SchemaStatements() {
				if _, err := tx.ExecContext(ctx, stmt); err != nil {
					return err
				}
			}
			return nil
		})
	})
}

func checkConnectionSettings(ctx context.Context, conn *sql.Conn) error {
	mode, err := readPragma(ctx, conn, "journal_mode")
	if err != nil {
		return err
	}
	if !strings.EqualFold(mode, "wal") {
		return spi.Configurationf(
			"the SQLite journal_mode is %s and this store needs wal. Set it on every connection, for example with _pragma=journal_mode(WAL) in the DSN",
			mode,
		)
	}
	timeout, err := readPragma(ctx, conn, "busy_timeout")
	if err != nil {
		return err
	}
	millis, parseErr := strconv.ParseInt(timeout, 10, 64)
	if parseErr != nil {
		millis = 0
	}
	if millis < MinBusyTimeoutMs {
		return spi.Configurationf(
			"the SQLite busy_timeout is %s ms and this store needs at least %d ms, so that a writer waits for the write lock. Set it on every connection, for example with _pragma=busy_timeout(5000) in the DSN",
			timeout,
			MinBusyTimeoutMs,
		)
	}
	return nil
}

func readPragma(ctx context.Context, conn *sql.Conn, name string) (string, error) {
	var val sql.NullString
	err := conn.QueryRowContext(ctx, "PRAGMA "+name).Scan(&val)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return val.String, nil
}

func (s *Store) schemaPresent(ctx context.Context, conn *sql.Conn) (bool, error) {
	hasMeta, err := tableExists(ctx, conn, s.meta)
	if err != nil {
		return false, err
	}
	if !hasMeta {
		hasTask, err := tableExists(ctx, conn, s.task)
		if err != nil {
			return false, err
		}
		if hasTask {
			return false, spi.StoreErrorf(
				"table %s exists without %s, this library needs schema version %d",
				s.task,
				s.meta,
				SchemaVersion,
			)
		}
		return false, nil
	}
	var version int64
	err = conn.QueryRowContext(ctx, "SELECT value FROM "+s.meta+" WHERE key = 'schema_version'").Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return false, spi.StoreErrorf(
			"namespace %s has schema version null, this library needs %d and does not migrate another one",
			s.namespace,
			SchemaVersion,
		)
	}
	if err != nil {
		return false, err
	}
	if version != SchemaVersion {
		return false, spi.StoreErrorf(
			"namespace %s has schema version %d, this library needs %d and does not migrate another one",
			s.namespace,
			version,
			SchemaVersion,
		)
	}
	return true, nil
}

func tableExists(ctx context.Context, conn *sql.Conn, name string) (bool, error) {
	var one int
	err := conn.QueryRowContext(ctx, "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", name).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// AllocateIDs reserves count contiguous task IDs and returns the first ID.
func (s *Store) AllocateIDs(ctx context.Context, count int) (int64, error) {
	if err := spi.RequireCount(count); err != nil {
		return 0, err
	}
	var first int64
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		v, err := s.nextValue(ctx, conn, nextTaskID, count)
		if err != nil {
			return err
		}
		first = v
		return nil
	})
	return first, err
}

func (s *Store) nextValue(ctx context.Context, conn *sql.Conn, key string, count int) (int64, error) {
	var first int64
	err := conn.QueryRowContext(
		ctx,
		"UPDATE "+s.meta+" SET value = value + ?1 WHERE key = ?2 RETURNING value - ?1",
		int64(count),
		key,
	).Scan(&first)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, spi.StoreErrorf("counter %s is missing from %s", key, s.meta)
	}
	if err != nil {
		return 0, err
	}
	return first, nil
}

// IDHighWaterMark returns the next unallocated task ID from the meta counter.
func (s *Store) IDHighWaterMark(ctx context.Context) (int64, error) {
	var next int64
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		err := conn.QueryRowContext(ctx, "SELECT value FROM "+s.meta+" WHERE key = ?", nextTaskID).Scan(&next)
		if errors.Is(err, sql.ErrNoRows) {
			return spi.StoreErrorf("counter %s is missing from %s", nextTaskID, s.meta)
		}
		return err
	})
	return next, err
}

// AllocateRunnerID registers a new runner and returns its unique ID.
func (s *Store) AllocateRunnerID(ctx context.Context, label string, queueIDs, typeIDs map[int]struct{}) (int, error) {
	queues := intSetJSON(queueIDs)
	types := intSetJSON(typeIDs)
	var id int
	err := s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		now := s.nowMillis()
		next, err := s.nextValue(ctx, conn, nextRunnerID, 1)
		if err != nil {
			return err
		}
		if _, err := conn.ExecContext(
			ctx,
			"INSERT INTO "+s.runner+" (id, label, started_at, last_seen, running, accepting, queue_ids, type_ids)"+
				" VALUES (?1, ?2, ?3, ?3, 0, 1, ?4, ?5)",
			next,
			label,
			now,
			queues,
			types,
		); err != nil {
			return err
		}
		id = int(next)
		return nil
	})
	return id, err
}

// QueueID returns the numeric ID for queue name, registering it on first sight.
func (s *Store) QueueID(ctx context.Context, name string) (int, error) {
	return s.registryID(ctx, s.queue, nextQueueID, "queue", name)
}

// TypeID returns the numeric ID for task type name, registering it on first sight.
func (s *Store) TypeID(ctx context.Context, name string) (int, error) {
	return s.registryID(ctx, s.typeTbl, nextTypeID, "type", name)
}

func (s *Store) registryID(ctx context.Context, table, counter, kind, name string) (int, error) {
	if err := spi.RequireName(kind, name); err != nil {
		return 0, err
	}
	var found int
	var ok bool
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		var err error
		found, ok, err = registryLookup(ctx, conn, table, name)
		return err
	})
	if err != nil {
		return 0, err
	}
	if ok {
		return found, nil
	}

	var id int
	err = s.inTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		again, ok, err := registryLookup(ctx, conn, table, name)
		if err != nil {
			return err
		}
		if ok {
			id = again
			return nil
		}
		next, err := s.nextValue(ctx, conn, counter, 1)
		if err != nil {
			return err
		}
		if next > maxRegistryID {
			return spi.StoreErrorf("the %s registry is full (%d names)", kind, maxRegistryID)
		}
		if table == s.queue {
			_, err = conn.ExecContext(ctx, "INSERT INTO "+table+" (id, name, paused) VALUES (?, ?, 0)", next, name)
		} else {
			_, err = conn.ExecContext(ctx, "INSERT INTO "+table+" (id, name) VALUES (?, ?)", next, name)
		}
		if err != nil {
			return err
		}
		id = int(next)
		return nil
	})
	return id, err
}

func registryLookup(ctx context.Context, conn *sql.Conn, table, name string) (int, bool, error) {
	var id int
	err := conn.QueryRowContext(ctx, "SELECT id FROM "+table+" WHERE name = ?", name).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return id, true, nil
}

// QueueNames returns all registered queue IDs mapped to their names.
func (s *Store) QueueNames(ctx context.Context) (map[int]string, error) {
	return s.names(ctx, s.queue)
}

// TypeNames returns all registered task type IDs mapped to their names.
func (s *Store) TypeNames(ctx context.Context) (map[int]string, error) {
	return s.names(ctx, s.typeTbl)
}

func (s *Store) names(ctx context.Context, table string) (map[int]string, error) {
	result := make(map[int]string)
	err := s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, "SELECT id, name FROM "+table)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id int
			var name string
			if err := rows.Scan(&id, &name); err != nil {
				return err
			}
			result[id] = name
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Store) nowMillis() int64 {
	return s.clock.Now().UnixMilli()
}

func (s *Store) withConn(ctx context.Context, fn func(context.Context, *sql.Conn) error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return wrapErr(err)
	}
	defer conn.Close()
	return wrapErr(fn(ctx, conn))
}

// inTx serializes writers of this Store instance in-process before pinning a connection and
// starting a BEGIN IMMEDIATE transaction. That prevents threads of one process from polling
// SQLite's busy handler against each other while cross-process writers wait up to busy_timeout.
func (s *Store) inTx(ctx context.Context, fn func(context.Context, *sql.Conn) error) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	return s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		return s.inside(ctx, conn, "BEGIN IMMEDIATE", fn)
	})
}

func (s *Store) snapshot(ctx context.Context, fn func(context.Context, *sql.Conn) error) error {
	return s.withConn(ctx, func(ctx context.Context, conn *sql.Conn) error {
		return s.inside(ctx, conn, "BEGIN", fn)
	})
}

func (s *Store) inside(
	ctx context.Context,
	conn *sql.Conn,
	begin string,
	fn func(context.Context, *sql.Conn) error,
) (retErr error) {
	if _, err := conn.ExecContext(ctx, begin); err != nil {
		return wrapErr(err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		// Roll back with a non-cancelled context so a cancelled caller cannot leave an open
		// transaction on a pooled connection.
		rbCtx := context.WithoutCancel(ctx)
		if p := recover(); p != nil {
			_, _ = conn.ExecContext(rbCtx, "ROLLBACK")
			panic(p)
		}
		if _, rbErr := conn.ExecContext(rbCtx, "ROLLBACK"); rbErr != nil {
			if retErr != nil {
				retErr = errors.Join(retErr, rbErr)
			} else {
				retErr = wrapErr(rbErr)
			}
		}
	}()
	if err := fn(ctx, conn); err != nil {
		return wrapErr(err)
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return wrapErr(err)
	}
	committed = true
	return nil
}

func wrapErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, spi.ErrValidation) || errors.Is(err, spi.ErrConfiguration) || errors.Is(err, spi.ErrStore) {
		return err
	}
	if _, ok := errors.AsType[*spi.UnreadableTaskError](err); ok {
		return err
	}
	return spi.StoreWrap(failedMsg, err)
}

func execRows(ctx context.Context, eq ExecQueryer, query string, args ...any) (int64, error) {
	res, err := eq.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func strArg(p *string) any {
	if p == nil {
		return nil
	}
	return *p
}

func int64Arg(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

func epochMillisPtr(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UnixMilli()
}

func durationMillisPtr(d *time.Duration) any {
	if d == nil {
		return nil
	}
	return d.Milliseconds()
}

func int64SliceJSON(ids []int64) string {
	if len(ids) == 0 {
		return "[]"
	}
	cp := slices.Clone(ids)
	slices.Sort(cp)
	cp = slices.Compact(cp)
	b, err := json.Marshal(cp)
	if err != nil {
		panic(fmt.Sprintf("marshal int64 slice: %v", err))
	}
	return string(b)
}

func intSliceJSON(ids []int) string {
	if len(ids) == 0 {
		return "[]"
	}
	cp := slices.Clone(ids)
	slices.Sort(cp)
	cp = slices.Compact(cp)
	b, err := json.Marshal(cp)
	if err != nil {
		panic(fmt.Sprintf("marshal int slice: %v", err))
	}
	return string(b)
}

func intSetJSON(ids map[int]struct{}) string {
	if len(ids) == 0 {
		return "[]"
	}
	list := make([]int, 0, len(ids))
	for id := range ids {
		list = append(list, id)
	}
	slices.Sort(list)
	b, err := json.Marshal(list)
	if err != nil {
		panic(fmt.Sprintf("marshal int set: %v", err))
	}
	return string(b)
}

func parseIntSet(raw string) (map[int]struct{}, error) {
	var list []int
	if err := json.Unmarshal([]byte(raw), &list); err != nil {
		return nil, err
	}
	out := make(map[int]struct{}, len(list))
	for _, id := range list {
		out[id] = struct{}{}
	}
	return out, nil
}

func nullTimeUTC(v sql.NullInt64) *time.Time {
	if !v.Valid {
		return nil
	}
	t := time.UnixMilli(v.Int64).UTC()
	return &t
}

func nullDuration(v sql.NullInt64) *time.Duration {
	if !v.Valid {
		return nil
	}
	d := time.Duration(v.Int64) * time.Millisecond
	return &d
}

func nullString(v sql.NullString) *string {
	if !v.Valid {
		return nil
	}
	s := v.String
	return &s
}

func nullInt(v sql.NullInt64) *int {
	if !v.Valid {
		return nil
	}
	n := int(v.Int64)
	return &n
}

func nullInt64(v sql.NullInt64) *int64 {
	if !v.Valid {
		return nil
	}
	n := v.Int64
	return &n
}
