package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/BonfireTrunk/bth4go/spi"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// SchemaStatements returns the idempotent DDL statements for this namespace.
func (s *Store) SchemaStatements() []string {
	return []string{
		"CREATE TABLE IF NOT EXISTS " + s.meta + " (key text PRIMARY KEY, value text NOT NULL)",
		"CREATE TABLE IF NOT EXISTS " + s.queue + " (" +
			" id smallserial PRIMARY KEY," +
			" name text NOT NULL UNIQUE," +
			" paused boolean NOT NULL DEFAULT false)",
		"CREATE TABLE IF NOT EXISTS " + s.typeTable + " (id smallserial PRIMARY KEY, name text NOT NULL UNIQUE)",
		"CREATE TABLE IF NOT EXISTS " + s.runner + " (" +
			" id serial PRIMARY KEY," +
			" label text NOT NULL," +
			" started_at timestamptz(3) NOT NULL," +
			" last_seen timestamptz(3) NOT NULL," +
			" running integer NOT NULL DEFAULT 0," +
			" accepting boolean NOT NULL," +
			" queue_ids smallint[] NOT NULL," +
			" type_ids smallint[] NOT NULL)",
		"CREATE TABLE IF NOT EXISTS " + s.task + " (" +
			" id bigint PRIMARY KEY," +
			" revision integer NOT NULL," +
			" queue_id smallint NOT NULL," +
			" type_id smallint NOT NULL," +
			" payload_version integer NOT NULL," +
			" state smallint NOT NULL," +
			" attempts smallint NOT NULL," +
			" max_attempts smallint NOT NULL," +
			" created timestamptz(3) NOT NULL," +
			" due timestamptz(3) NOT NULL," +
			" state_changed timestamptz(3) NOT NULL," +
			" data text," +
			" worker_id integer," +
			" lease_until timestamptz(3)," +
			" claimed_at timestamptz(3)," +
			" account text," +
			" headers jsonb," +
			" unique_key text," +
			" key_keep_ms bigint," +
			" key_until timestamptz(3)," +
			" retry_policy text," +
			" schedule_id text," +
			" retry_of bigint," +
			" start_by timestamptz(3)," +
			" max_run_ms integer," +
			" cancel_requested_at timestamptz(3)," +
			" cancel_reason text," +
			" progress text," +
			" steps jsonb," +
			" failures jsonb)",
		"CREATE SEQUENCE IF NOT EXISTS " + s.taskIDSeq,
		"CREATE INDEX IF NOT EXISTS " + s.task + "_queued ON " + s.task +
			" (queue_id, due, id, type_id) WHERE state = 0",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_scheduled ON " + s.task + " (due) WHERE state = 1",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_leased ON " + s.task + " (lease_until) WHERE state = 2",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_finished ON " + s.task +
			" (state, state_changed, id) WHERE state BETWEEN 3 AND 6",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_finished_queue ON " + s.task +
			" (queue_id, state, state_changed, id) WHERE state BETWEEN 3 AND 6",
		// Omit state 0 so the claim planner stays on _queued, which is ordered for claims.
		"CREATE INDEX IF NOT EXISTS " + s.task + "_counts ON " + s.task +
			" (queue_id, state) WHERE state BETWEEN 1 AND 6",
		"CREATE UNIQUE INDEX IF NOT EXISTS " + s.task + "_unique_key ON " + s.task +
			" (unique_key) WHERE unique_key IS NOT NULL",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_key_until ON " + s.task +
			" (key_until) WHERE key_until IS NOT NULL",
		"CREATE INDEX IF NOT EXISTS " + s.task + "_start_by ON " + s.task +
			" (start_by) WHERE start_by IS NOT NULL AND state < 2",
		"CREATE TABLE IF NOT EXISTS " + s.schedule + " (" +
			` id text COLLATE "C" PRIMARY KEY,` +
			" type_id smallint NOT NULL," +
			" payload_version integer NOT NULL," +
			" queue_id smallint NOT NULL," +
			" account text," +
			" cron text," +
			" zone text," +
			" misfire text," +
			" catch_up_max integer," +
			" fixed_delay_ms bigint," +
			" overlap_skip boolean NOT NULL DEFAULT false," +
			" data text," +
			" max_attempts smallint NOT NULL," +
			" max_run_ms integer," +
			" paused boolean NOT NULL DEFAULT false," +
			" rev bigint NOT NULL," +
			" occurrence_id bigint," +
			" next_fire timestamptz(3) NOT NULL," +
			" triggered boolean NOT NULL DEFAULT false)",
		"CREATE SEQUENCE IF NOT EXISTS " + s.scheduleSeq,
		"CREATE INDEX IF NOT EXISTS " + s.schedule + "_due ON " + s.schedule + " (next_fire, id) WHERE NOT paused",
		"INSERT INTO " + s.meta + " (key, value) VALUES ('schema_version', '" + strconv.Itoa(SchemaVersion) + "')" +
			" ON CONFLICT (key) DO NOTHING",
	}
}

// Init checks the schema version and creates tables, indexes, and sequences when absent.
// When a matching schema already exists, Init executes no DDL so data-only roles can start.
func (s *Store) Init(ctx context.Context) error {
	return s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", "bth4j:"+s.namespace); err != nil {
			return err
		}
		var hasMeta, hasTask bool
		if err := tx.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL, to_regclass($2) IS NOT NULL", s.meta, s.task).
			Scan(&hasMeta, &hasTask); err != nil {
			return err
		}
		if !hasMeta && hasTask {
			return spi.StoreErrorf("table %s exists without %s, this library needs schema version %d", s.task, s.meta, SchemaVersion)
		}
		if hasMeta {
			var version string
			err := tx.QueryRow(ctx, "SELECT value FROM "+s.meta+" WHERE key = 'schema_version'").Scan(&version)
			if errors.Is(err, pgx.ErrNoRows) {
				return spi.StoreErrorf("namespace %s has schema version null, this library needs %d and does not migrate another one", s.namespace, SchemaVersion)
			}
			if err != nil {
				return err
			}
			if version != strconv.Itoa(SchemaVersion) {
				return spi.StoreErrorf("namespace %s has schema version %s, this library needs %d and does not migrate another one", s.namespace, version, SchemaVersion)
			}
			return nil
		}
		for _, stmt := range s.SchemaStatements() {
			if _, err := tx.Exec(ctx, stmt); err != nil {
				return err
			}
		}
		return nil
	})
}

// AllocateIDs reserves a contiguous block of count task IDs from the task ID sequence.
func (s *Store) AllocateIDs(ctx context.Context, count int) (int64, error) {
	if err := spi.RequireCount(count); err != nil {
		return 0, err
	}
	var first int64
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		// Serializing on the meta row keeps concurrent multi-ID allocations contiguous.
		if _, err := tx.Exec(ctx, "SELECT 1 FROM "+s.meta+" WHERE key = 'schema_version' FOR UPDATE"); err != nil {
			return err
		}
		return tx.QueryRow(ctx,
			"SELECT min(v) FROM (SELECT nextval('"+s.taskIDSeq+"') AS v FROM generate_series(1, $1)) s",
			count,
		).Scan(&first)
	})
	if err != nil {
		return 0, err
	}
	return first, nil
}

// AllocateRunnerID registers a runner and returns its newly allocated ID.
func (s *Store) AllocateRunnerID(ctx context.Context, label string, queueIDs, typeIDs map[int]struct{}) (int, error) {
	var id int
	err := s.db.QueryRow(ctx,
		"INSERT INTO "+s.runner+
			" (label, started_at, last_seen, accepting, queue_ids, type_ids)"+
			" VALUES ($1, "+nowExpr+", "+nowExpr+", true, $2, $3) RETURNING id",
		label,
		toSmallIntSlice(queueIDs),
		toSmallIntSlice(typeIDs),
	).Scan(&id)
	if err != nil {
		return 0, wrapErr(err)
	}
	return id, nil
}

// QueueID returns the persistent smallint ID for queue name, creating it if absent.
func (s *Store) QueueID(ctx context.Context, name string) (int, error) {
	return s.registryID(ctx, s.queue, "queue", name)
}

// TypeID returns the persistent smallint ID for task type name, creating it if absent.
func (s *Store) TypeID(ctx context.Context, name string) (int, error) {
	return s.registryID(ctx, s.typeTable, "type", name)
}

// Reads before inserting so repeated lookups do not burn smallint sequence values on conflict.
func (s *Store) registryID(ctx context.Context, table, kind, name string) (int, error) {
	if err := spi.RequireName(kind, name); err != nil {
		return 0, err
	}
	if id, ok, err := s.registryLookup(ctx, table, name); err != nil {
		return 0, wrapErr(err)
	} else if ok {
		return id, nil
	}

	var id int
	err := s.db.QueryRow(ctx,
		"INSERT INTO "+table+" (name) VALUES ($1) ON CONFLICT (name) DO NOTHING RETURNING id",
		name,
	).Scan(&id)
	if err == nil {
		return id, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.SQLState() == sequenceLimitSQLState {
			return 0, spi.StoreWrap(fmt.Sprintf("the %s registry is full (%d names)", kind, maxRegistryID), err)
		}
		return 0, wrapErr(err)
	}

	id, ok, err := s.registryLookup(ctx, table, name)
	if err != nil {
		return 0, wrapErr(err)
	}
	if !ok {
		return 0, spi.StoreErrorf("could not register %s %s", kind, name)
	}
	return id, nil
}

func (s *Store) registryLookup(ctx context.Context, table, name string) (int, bool, error) {
	var id int
	err := s.db.QueryRow(ctx, "SELECT id FROM "+table+" WHERE name = $1", name).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return id, true, nil
}

// QueueNames returns all registered queue IDs mapped to their names.
func (s *Store) QueueNames(ctx context.Context) (map[int]string, error) {
	return s.registryNames(ctx, s.queue)
}

// TypeNames returns all registered task type IDs mapped to their names.
func (s *Store) TypeNames(ctx context.Context) (map[int]string, error) {
	return s.registryNames(ctx, s.typeTable)
}

func (s *Store) registryNames(ctx context.Context, table string) (map[int]string, error) {
	rows, err := s.db.Query(ctx, "SELECT id, name FROM "+table)
	if err != nil {
		return nil, wrapErr(err)
	}
	defer rows.Close()

	result := make(map[int]string)
	for rows.Next() {
		var id int
		var name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, wrapErr(err)
		}
		result[id] = name
	}
	if err := rows.Err(); err != nil {
		return nil, wrapErr(err)
	}
	return result, nil
}
