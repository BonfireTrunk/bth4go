package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/postgres"
	"github.com/BonfireTrunk/bth4go/spi"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type queryCall struct {
	op   string
	sql  string
	args []any
}

type fakeRow struct {
	values []any
	err    error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	return assignValues(r.values, dest)
}

type fakeRows struct {
	pgx.Rows
	rows   [][]any
	idx    int
	err    error
	closed bool
}

func (r *fakeRows) Close()                                       { r.closed = true }
func (r *fakeRows) Err() error                                   { return r.err }
func (r *fakeRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakeRows) Next() bool {
	if r.closed || r.idx >= len(r.rows) {
		return false
	}
	r.idx++
	return true
}
func (r *fakeRows) Scan(dest ...any) error {
	return assignValues(r.rows[r.idx-1], dest)
}
func (r *fakeRows) Values() ([]any, error) { return r.rows[r.idx-1], nil }
func (r *fakeRows) RawValues() [][]byte    { return nil }
func (r *fakeRows) Conn() *pgx.Conn        { return nil }

func assignValues(src []any, dest []any) error {
	if len(src) != len(dest) {
		return fmt.Errorf("scan count mismatch: got %d values for %d dests", len(src), len(dest))
	}
	for i := range src {
		dv := reflect.ValueOf(dest[i])
		if dv.Kind() != reflect.Pointer || dv.IsNil() {
			return fmt.Errorf("dest[%d] is not a non-nil pointer", i)
		}
		target := dv.Elem()
		if src[i] == nil {
			target.SetZero()
			continue
		}
		sv := reflect.ValueOf(src[i])
		if sv.Type().AssignableTo(target.Type()) {
			target.Set(sv)
			continue
		}
		if target.Kind() == reflect.Pointer && sv.Type().AssignableTo(target.Type().Elem()) {
			ptr := reflect.New(target.Type().Elem())
			ptr.Elem().Set(sv)
			target.Set(ptr)
			continue
		}
		return fmt.Errorf("cannot assign %T to %s at column %d", src[i], target.Type(), i)
	}
	return nil
}

type fakeDB struct {
	calls        []queryCall
	onQuery      func(sql string, args ...any) (pgx.Rows, error)
	onQueryRow   func(sql string, args ...any) pgx.Row
	onExec       func(sql string, args ...any) (pgconn.CommandTag, error)
	onBegin      func() (pgx.Tx, error)
	txs          []*fakeTx
	commitErr    error
	rollbackErr  error
	beginErrOnce error
}

func (db *fakeDB) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	db.calls = append(db.calls, queryCall{op: "query", sql: sql, args: args})
	if db.onQuery != nil {
		return db.onQuery(sql, args...)
	}
	return &fakeRows{}, nil
}

func (db *fakeDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	db.calls = append(db.calls, queryCall{op: "queryRow", sql: sql, args: args})
	if db.onQueryRow != nil {
		return db.onQueryRow(sql, args...)
	}
	return fakeRow{err: pgx.ErrNoRows}
}

func (db *fakeDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	db.calls = append(db.calls, queryCall{op: "exec", sql: sql, args: args})
	if db.onExec != nil {
		return db.onExec(sql, args...)
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func (db *fakeDB) Begin(_ context.Context) (pgx.Tx, error) {
	db.calls = append(db.calls, queryCall{op: "begin"})
	if db.beginErrOnce != nil {
		err := db.beginErrOnce
		db.beginErrOnce = nil
		return nil, err
	}
	if db.onBegin != nil {
		return db.onBegin()
	}
	tx := &fakeTx{db: db, commitErr: db.commitErr, rollbackErr: db.rollbackErr}
	db.txs = append(db.txs, tx)
	return tx, nil
}

type fakeTx struct {
	db          *fakeDB
	committed   bool
	rolledBack  bool
	commitErr   error
	rollbackErr error
}

func (tx *fakeTx) Begin(context.Context) (pgx.Tx, error) {
	return nil, errors.New("nested tx unsupported")
}

func (tx *fakeTx) Commit(context.Context) error {
	tx.db.calls = append(tx.db.calls, queryCall{op: "commit"})
	if tx.committed || tx.rolledBack {
		return pgx.ErrTxClosed
	}
	tx.committed = true
	return tx.commitErr
}

func (tx *fakeTx) Rollback(context.Context) error {
	tx.db.calls = append(tx.db.calls, queryCall{op: "rollback"})
	if tx.committed || tx.rolledBack {
		return pgx.ErrTxClosed
	}
	tx.rolledBack = true
	return tx.rollbackErr
}

func (tx *fakeTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, errors.New("unsupported")
}

func (tx *fakeTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults { return nil }
func (tx *fakeTx) LargeObjects() pgx.LargeObjects                         { return pgx.LargeObjects{} }
func (tx *fakeTx) Prepare(context.Context, string, string) (*pgconn.StatementDescription, error) {
	return nil, errors.New("unsupported")
}

func (tx *fakeTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if tx.committed || tx.rolledBack {
		return pgconn.CommandTag{}, pgx.ErrTxClosed
	}
	return tx.db.Exec(ctx, sql, args...)
}

func (tx *fakeTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if tx.committed || tx.rolledBack {
		return nil, pgx.ErrTxClosed
	}
	return tx.db.Query(ctx, sql, args...)
}

func (tx *fakeTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if tx.committed || tx.rolledBack {
		return fakeRow{err: pgx.ErrTxClosed}
	}
	return tx.db.QueryRow(ctx, sql, args...)
}

func (tx *fakeTx) Conn() *pgx.Conn { return nil }

func TestConstructorValidation(t *testing.T) {
	if _, err := postgres.NewStore(nil, "bth"); !errors.Is(err, spi.ErrConfiguration) {
		t.Fatalf("NewStore(nil, ...) = %v, want ErrConfiguration", err)
	}
	if _, err := postgres.NewStoreWithDB(nil, "bth"); !errors.Is(err, spi.ErrConfiguration) {
		t.Fatalf("NewStoreWithDB(nil, ...) = %v, want ErrConfiguration", err)
	}
	var typedNilPool *pgxpool.Pool
	if _, err := postgres.NewStoreWithDB(typedNilPool, "bth"); !errors.Is(err, spi.ErrConfiguration) {
		t.Fatalf("NewStoreWithDB(typedNil, ...) = %v, want ErrConfiguration", err)
	}

	db := &fakeDB{}
	badNamespaces := []string{
		"",
		"Bth",
		"1bth",
		"_bth",
		"bth-tasks",
		"bth tasks",
		"a;drop",
		strings.Repeat("a", 42),
	}
	for _, ns := range badNamespaces {
		if _, err := postgres.NewStoreWithDB(db, ns); !errors.Is(err, spi.ErrConfiguration) {
			t.Errorf("namespace %q: got %v, want ErrConfiguration", ns, err)
		}
	}

	for _, ns := range []string{"a", "bth_2", strings.Repeat("a", 41)} {
		store, err := postgres.NewStoreWithDB(db, ns)
		if err != nil {
			t.Fatalf("valid namespace %q failed: %v", ns, err)
		}
		info := store.Info()
		if info.Engine != "postgresql" || info.SchemaVersion != postgres.SchemaVersion || postgres.SchemaVersion != 4 {
			t.Fatalf("Info() = %+v, want postgresql v4", info)
		}
		if got := store.String(); got != "PostgresTaskStore["+ns+"]" {
			t.Fatalf("String() = %q, want %q", got, "PostgresTaskStore["+ns+"]")
		}
	}
}

func TestSchemaStatementsInvariants(t *testing.T) {
	store, err := postgres.NewStoreWithDB(&fakeDB{}, "app")
	if err != nil {
		t.Fatalf("NewStoreWithDB: %v", err)
	}
	stmts := store.SchemaStatements()
	if len(stmts) != 19 {
		t.Fatalf("len(SchemaStatements) = %d, want 19", len(stmts))
	}
	if !strings.HasPrefix(stmts[0], "CREATE TABLE IF NOT EXISTS app_meta (") {
		t.Fatalf("first statement = %q", stmts[0])
	}
	if !strings.HasPrefix(stmts[len(stmts)-1], "INSERT INTO app_meta") || !strings.Contains(stmts[len(stmts)-1], "'4'") {
		t.Fatalf("last statement = %q", stmts[len(stmts)-1])
	}

	var foundType, foundQueued, foundWorker, foundTask, foundSchedule bool
	for _, stmt := range stmts {
		if !strings.Contains(stmt, "app_") {
			t.Errorf("statement missing namespace prefix: %s", stmt)
		}
		upper := strings.ToUpper(stmt)
		if strings.Contains(upper, "REFERENCES") {
			t.Errorf("statement must not contain foreign keys: %s", stmt)
		}
		if strings.Contains(upper, "ALTER") {
			t.Errorf("statement must not contain ALTER: %s", stmt)
		}
		if strings.Contains(stmt, "event") {
			t.Errorf("statement must not mention event: %s", stmt)
		}
		if stmt == "CREATE TABLE IF NOT EXISTS app_type (id smallserial PRIMARY KEY, name text NOT NULL UNIQUE)" {
			foundType = true
		}
		if stmt == "CREATE INDEX IF NOT EXISTS app_task_queued ON app_task (queue_id, due, id, type_id) WHERE state = 0" {
			foundQueued = true
		}
		if strings.HasPrefix(stmt, "CREATE TABLE IF NOT EXISTS app_worker") {
			foundWorker = true
			for _, want := range []string{"accepting boolean NOT NULL", "queue_ids smallint[] NOT NULL", "type_ids smallint[] NOT NULL", "timestamptz(3)"} {
				if !strings.Contains(stmt, want) {
					t.Errorf("worker DDL missing %q: %s", want, stmt)
				}
			}
		}
		if strings.HasPrefix(stmt, "CREATE TABLE IF NOT EXISTS app_task (") {
			foundTask = true
			if !strings.Contains(stmt, "type_id smallint NOT NULL") || !strings.Contains(stmt, "timestamptz(3)") {
				t.Errorf("task DDL missing expected column types: %s", stmt)
			}
		}
		if strings.HasPrefix(stmt, "CREATE TABLE IF NOT EXISTS app_schedule (") {
			foundSchedule = true
			if !strings.Contains(stmt, `id text COLLATE "C" PRIMARY KEY`) || !strings.Contains(stmt, "type_id smallint NOT NULL") {
				t.Errorf("schedule DDL missing expected collation or type_id: %s", stmt)
			}
		}
	}
	if !foundType || !foundQueued || !foundWorker || !foundTask || !foundSchedule {
		t.Fatalf("missing expected DDL statements: type=%v queued=%v worker=%v task=%v schedule=%v",
			foundType, foundQueued, foundWorker, foundTask, foundSchedule)
	}
}

func TestNoOpCallsDoNotTouchDB(t *testing.T) {
	db := &fakeDB{}
	store, err := postgres.NewStoreWithDB(db, "app")
	if err != nil {
		t.Fatalf("NewStoreWithDB: %v", err)
	}
	ctx := t.Context()

	grants := []spi.QueueGrant{{QueueID: 1, Share: 1, Cap: 2}}
	if claimed, err := store.Claim(ctx, spi.ClaimRequest{Grants: grants, Count: 0, Lease: 30 * time.Second, RunnerID: 1}); err != nil || len(claimed) != 0 {
		t.Fatalf("Claim(count=0) = %v, %v", claimed, err)
	}
	if claimed, err := store.Claim(ctx, spi.ClaimRequest{Grants: grants, Count: 1, Lease: 30 * time.Second, RunnerID: 1, KnownTypeIDs: map[int]struct{}{}}); err != nil || len(claimed) != 0 {
		t.Fatalf("Claim(empty types) = %v, %v", claimed, err)
	}
	if claimed, err := store.Claim(ctx, spi.ClaimRequest{Count: 1, Lease: 30 * time.Second, RunnerID: 1}); err != nil || len(claimed) != 0 {
		t.Fatalf("Claim(empty grants) = %v, %v", claimed, err)
	}
	if outcomes, err := store.EnqueueAll(ctx, nil); err != nil || len(outcomes) != 0 {
		t.Fatalf("EnqueueAll(nil) = %v, %v", outcomes, err)
	}
	if statuses, err := store.Renew(ctx, nil, 30*time.Second); err != nil || len(statuses) != 0 {
		t.Fatalf("Renew(nil) = %v, %v", statuses, err)
	}
	if acked, err := store.AckAll(ctx, nil, false, false); err != nil || len(acked) != 0 {
		t.Fatalf("AckAll(nil) = %v, %v", acked, err)
	}
	if len(db.calls) != 0 {
		t.Fatalf("expected 0 DB calls, got %d: %+v", len(db.calls), db.calls)
	}
}

func TestArgumentValidationBeforeDB(t *testing.T) {
	db := &fakeDB{}
	store, err := postgres.NewStoreWithDB(db, "app")
	if err != nil {
		t.Fatalf("NewStoreWithDB: %v", err)
	}
	ctx := t.Context()

	checks := []struct {
		name string
		err  error
	}{
		{"AllocateIDs(0)", func() error { _, e := store.AllocateIDs(ctx, 0); return e }()},
		{"QueueID(blank)", func() error { _, e := store.QueueID(ctx, "   "); return e }()},
		{"TypeID(empty)", func() error { _, e := store.TypeID(ctx, ""); return e }()},
		{"Enqueue(empty key)", func() error { _, e := store.Enqueue(ctx, spi.TaskRecord{UniqueKey: new("")}); return e }()},
		{"EnqueueTx(nil tx)", func() error { _, e := store.EnqueueTx(ctx, nil, spi.TaskRecord{}); return e }()},
		{"Reschedule(zero due)", func() error { _, e := store.Reschedule(ctx, 1, 1, time.Time{}); return e }()},
		{"Promote(0)", func() error { _, e := store.Promote(ctx, 0); return e }()},
		{"Reclaim(0)", func() error { _, e := store.Reclaim(ctx, 0); return e }()},
		{"Purge(non-terminal)", func() error { _, e := store.Purge(ctx, spi.StateQueued, time.Minute, 10); return e }()},
		{"Purge(0)", func() error { _, e := store.Purge(ctx, spi.StateDead, time.Minute, 0); return e }()},
		{"ReleaseKeys(0)", func() error { _, e := store.ReleaseKeys(ctx, 0); return e }()},
		{"Expire(0)", func() error { _, e := store.Expire(ctx, 0); return e }()},
		{"DueSchedules(0)", func() error { _, e := store.DueSchedules(ctx, time.Now(), 0); return e }()},
		{"Schedules(0)", func() error { _, e := store.Schedules(ctx, nil, 0); return e }()},
		{"UpcomingSchedules(0)", func() error { _, e := store.UpcomingSchedules(ctx, 0); return e }()},
		{"CommitSchedule(empty key)", func() error {
			_, e := store.CommitSchedule(ctx, spi.DueSchedule{}, time.Now(), spi.TaskRecord{UniqueKey: new("")})
			return e
		}()},
		{"Tasks(0)", func() error { _, e := store.Tasks(ctx, spi.StateQueued, nil, nil, 0); return e }()},
	}
	for _, tc := range checks {
		if !errors.Is(tc.err, spi.ErrValidation) {
			t.Errorf("%s: got %v, want ErrValidation", tc.name, tc.err)
		}
	}
	if len(db.calls) != 0 {
		t.Fatalf("expected 0 DB calls after validation failures, got %d", len(db.calls))
	}
}

func TestTasksCursorValidationAndPaging(t *testing.T) {
	db := &fakeDB{}
	store, err := postgres.NewStoreWithDB(db, "app")
	if err != nil {
		t.Fatalf("NewStoreWithDB: %v", err)
	}
	ctx := t.Context()

	badCursors := []string{
		"",
		":1",
		"123:",
		"abc:1",
		"123:abc",
		"9223372036854776:1",
		"-9223372036854776:1",
	}
	for _, c := range badCursors {
		if _, err := store.Tasks(ctx, spi.StateQueued, nil, &c, 10); !errors.Is(err, spi.ErrValidation) {
			t.Errorf("cursor %q: got %v, want ErrValidation", c, err)
		}
	}
	if len(db.calls) != 0 {
		t.Fatalf("bad cursors touched DB: %+v", db.calls)
	}

	due1 := time.UnixMilli(1700000001000).UTC()
	due2 := time.UnixMilli(1700000002000).UTC()
	due3 := time.UnixMilli(1700000003000).UTC()
	var capturedSQL string
	var capturedArgs []any
	db.onQuery = func(sql string, args ...any) (pgx.Rows, error) {
		capturedSQL = sql
		capturedArgs = args
		// Row 1 is valid, row 2 has corrupt headers (omitted from items, still positions cursor),
		// row 3 signals another page exists.
		return &fakeRows{rows: [][]any{
			makeRawTaskSlice(10, 0, due1, due1, nil),
			makeRawTaskSlice(11, 0, due2, due2, new("not-json")),
			makeRawTaskSlice(12, 0, due3, due3, nil),
		}}, nil
	}

	inCursor := "1700000000500:5"
	page, err := store.Tasks(ctx, spi.StateQueued, nil, &inCursor, 2)
	if err != nil {
		t.Fatalf("Tasks: %v", err)
	}
	if !strings.Contains(capturedSQL, "CROSS JOIN LATERAL") {
		t.Fatalf("expected multi-queue LATERAL query for QUEUED across all queues, got: %s", capturedSQL)
	}
	if len(capturedArgs) != 3 {
		t.Fatalf("capturedArgs = %v, want 3 args (at, id, limit+1)", capturedArgs)
	}
	if gotAt, ok := capturedArgs[0].(time.Time); !ok || !gotAt.Equal(time.UnixMilli(1700000000500).UTC()) {
		t.Fatalf("cursor time arg = %v, want 1700000000500", capturedArgs[0])
	}
	if capturedArgs[1] != int64(5) || capturedArgs[2] != int64(3) {
		t.Fatalf("cursor id/limit args = %v, want [5, 3]", capturedArgs[1:])
	}
	if len(page.Items) != 1 || page.Items[0].ID != 10 {
		t.Fatalf("page.Items = %+v, want only task 10", page.Items)
	}
	wantNext := "1700000002000:11"
	if page.Next == nil || *page.Next != wantNext {
		t.Fatalf("page.Next = %v, want %q", page.Next, wantNext)
	}
}

func makeRawTaskSlice(id int64, stateCode int, due, stateChanged time.Time, headers *string) []any {
	return []any{
		id,           // id
		1,            // revision
		1,            // queue_id
		1,            // type_id
		1,            // payload_version
		stateCode,    // state
		0,            // attempts
		3,            // max_attempts
		due,          // created
		due,          // due
		stateChanged, // state_changed
		nil,          // data
		nil,          // worker_id
		nil,          // lease_until
		nil,          // claimed_at
		nil,          // account
		headers,      // headers::text
		nil,          // unique_key
		nil,          // key_keep_ms
		nil,          // key_until
		nil,          // retry_policy
		nil,          // schedule_id
		nil,          // retry_of
		nil,          // start_by
		nil,          // max_run_ms
		nil,          // cancel_requested_at
		nil,          // cancel_reason
		nil,          // progress
		nil,          // steps::text
		nil,          // failures::text
	}
}

func TestInitBehavior(t *testing.T) {
	t.Run("existing matching schema runs no DDL", func(t *testing.T) {
		db := &fakeDB{}
		db.onQueryRow = func(sql string, args ...any) pgx.Row {
			if strings.Contains(sql, "to_regclass") {
				return fakeRow{values: []any{true, true}}
			}
			if strings.Contains(sql, "schema_version") {
				return fakeRow{values: []any{"4"}}
			}
			return fakeRow{err: fmt.Errorf("unexpected queryRow: %s", sql)}
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		if err := store.Init(t.Context()); err != nil {
			t.Fatalf("Init: %v", err)
		}
		for _, c := range db.calls {
			if strings.Contains(c.sql, "CREATE ") {
				t.Fatalf("Init executed DDL on matching schema: %s", c.sql)
			}
		}
		if len(db.txs) != 1 || !db.txs[0].committed || db.txs[0].rolledBack {
			t.Fatalf("expected committed tx, got %+v", db.txs)
		}
	})

	t.Run("missing schema runs all 19 DDL statements", func(t *testing.T) {
		db := &fakeDB{}
		db.onQueryRow = func(sql string, args ...any) pgx.Row {
			if strings.Contains(sql, "to_regclass") {
				return fakeRow{values: []any{false, false}}
			}
			return fakeRow{err: fmt.Errorf("unexpected queryRow: %s", sql)}
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		if err := store.Init(t.Context()); err != nil {
			t.Fatalf("Init: %v", err)
		}
		var execCount int
		for _, c := range db.calls {
			if c.op == "exec" && !strings.Contains(c.sql, "pg_advisory_xact_lock") {
				execCount++
			}
		}
		if execCount != 19 {
			t.Fatalf("executed %d DDL statements, want 19", execCount)
		}
	})

	t.Run("task table without meta returns StoreError and rolls back", func(t *testing.T) {
		db := &fakeDB{}
		db.onQueryRow = func(sql string, args ...any) pgx.Row {
			if strings.Contains(sql, "to_regclass") {
				return fakeRow{values: []any{false, true}}
			}
			return fakeRow{err: pgx.ErrNoRows}
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		err = store.Init(t.Context())
		if !errors.Is(err, spi.ErrStore) {
			t.Fatalf("Init err = %v, want ErrStore", err)
		}
		if len(db.txs) != 1 || !db.txs[0].rolledBack || db.txs[0].committed {
			t.Fatalf("expected rolled back tx, got %+v", db.txs)
		}
	})

	t.Run("version mismatch returns StoreError and rolls back", func(t *testing.T) {
		db := &fakeDB{}
		db.onQueryRow = func(sql string, args ...any) pgx.Row {
			if strings.Contains(sql, "to_regclass") {
				return fakeRow{values: []any{true, true}}
			}
			return fakeRow{values: []any{"3"}}
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		err = store.Init(t.Context())
		if !errors.Is(err, spi.ErrStore) {
			t.Fatalf("Init err = %v, want ErrStore", err)
		}
		if len(db.txs) != 1 || !db.txs[0].rolledBack {
			t.Fatalf("expected rolled back tx, got %+v", db.txs)
		}
	})
}

func TestFaultInjectionAndTransactionSemantics(t *testing.T) {
	t.Run("query error rolls back tx and does not mark effect applied", func(t *testing.T) {
		injected := errors.New("connection reset")
		db := &fakeDB{
			onQueryRow: func(sql string, args ...any) pgx.Row {
				return fakeRow{err: injected}
			},
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		effect := spi.PauseEffect("sched-1", 42)
		acked, err := store.Ack(t.Context(), 42, 1, false, false, effect)
		if acked || !errors.Is(err, spi.ErrStore) || !errors.Is(err, injected) {
			t.Fatalf("Ack = (%v, %v), want (false, StoreError wrapping injected)", acked, err)
		}
		if effect.IsApplied() {
			t.Fatalf("effect should not be marked applied on failure")
		}
		if len(db.txs) != 1 || !db.txs[0].rolledBack || db.txs[0].committed {
			t.Fatalf("expected rolled back tx, got %+v", db.txs)
		}
	})

	t.Run("commit failure prevents ScheduleEffect.MarkApplied", func(t *testing.T) {
		commitErr := errors.New("commit failed")
		db := &fakeDB{
			commitErr: commitErr,
			onQueryRow: func(sql string, args ...any) pgx.Row {
				if strings.Contains(sql, "FOR UPDATE") {
					return fakeRow{values: []any{int64(1)}}
				}
				return fakeRow{values: []any{int64(1)}}
			},
			onExec: func(sql string, args ...any) (pgconn.CommandTag, error) {
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		effect := spi.PauseEffect("sched-1", 42)
		acked, err := store.Ack(t.Context(), 42, 1, false, false, effect)
		if acked || !errors.Is(err, spi.ErrStore) || !errors.Is(err, commitErr) {
			t.Fatalf("Ack = (%v, %v), want StoreError wrapping commitErr", acked, err)
		}
		if effect.IsApplied() {
			t.Fatalf("effect must not be marked applied when commit fails")
		}
	})

	t.Run("commit success marks ScheduleEffect applied", func(t *testing.T) {
		db := &fakeDB{
			onQueryRow: func(sql string, args ...any) pgx.Row {
				return fakeRow{values: []any{int64(1)}}
			},
			onExec: func(sql string, args ...any) (pgconn.CommandTag, error) {
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		effect := spi.RearmEffect("sched-1", 42, time.UnixMilli(1700000010000).UTC())
		acked, err := store.Ack(t.Context(), 42, 1, false, false, effect)
		if err != nil || !acked {
			t.Fatalf("Ack = (%v, %v), want (true, nil)", acked, err)
		}
		if !effect.IsApplied() {
			t.Fatalf("expected effect to be marked applied after commit")
		}
	})

	t.Run("failed rollback preserves both errors", func(t *testing.T) {
		queryErr := errors.New("boom")
		rbErr := errors.New("rollback lost")
		db := &fakeDB{
			rollbackErr: rbErr,
			onQueryRow: func(sql string, args ...any) pgx.Row {
				return fakeRow{err: queryErr}
			},
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		_, err = store.Ack(t.Context(), 1, 1, false, false, spi.PauseEffect("s", 1))
		if !errors.Is(err, spi.ErrStore) || !errors.Is(err, queryErr) || !errors.Is(err, rbErr) {
			t.Fatalf("err = %v, want StoreError joining queryErr and rbErr", err)
		}
	})
}

func TestRegistrySequenceLimitAndUnreadableTask(t *testing.T) {
	t.Run("SQLSTATE 2200H maps to StoreError with registry full message", func(t *testing.T) {
		db := &fakeDB{
			onQueryRow: func(sql string, args ...any) pgx.Row {
				if strings.HasPrefix(sql, "SELECT id FROM") {
					return fakeRow{err: pgx.ErrNoRows}
				}
				return fakeRow{err: &pgconn.PgError{Code: "2200H", Message: "nextval: reached maximum value"}}
			},
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		_, err = store.QueueID(t.Context(), "overflow")
		if !errors.Is(err, spi.ErrStore) || !strings.Contains(err.Error(), "registry is full") {
			t.Fatalf("QueueID err = %v, want StoreError mentioning registry is full", err)
		}
	})

	t.Run("Task returns UnreadableTaskError for corrupt row", func(t *testing.T) {
		now := time.UnixMilli(1700000000000).UTC()
		db := &fakeDB{
			onQueryRow: func(sql string, args ...any) pgx.Row {
				return fakeRow{values: makeRawTaskSlice(99, 0, now, now, new("{bad json"))}
			},
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		_, err = store.Task(t.Context(), 99)
		ue, ok := errors.AsType[*spi.UnreadableTaskError](err)
		if !ok || ue.TaskID != 99 {
			t.Fatalf("Task err = %v, want UnreadableTaskError for 99", err)
		}
		if errors.Is(err, spi.ErrStore) {
			t.Fatalf("UnreadableTaskError must not unwrap ErrStore")
		}
	})

	t.Run("Claim omits unreadable row and ends its lease", func(t *testing.T) {
		now := time.UnixMilli(1700000000000).UTC()
		var endLeaseSQL string
		var endLeaseArgs []any
		db := &fakeDB{
			onQuery: func(sql string, args ...any) (pgx.Rows, error) {
				return &fakeRows{rows: [][]any{
					makeRawTaskSlice(10, 2, now, now, nil),
					makeRawTaskSlice(11, 2, now, now, new("not-json")),
				}}, nil
			},
			onExec: func(sql string, args ...any) (pgconn.CommandTag, error) {
				endLeaseSQL = sql
				endLeaseArgs = args
				return pgconn.NewCommandTag("UPDATE 1"), nil
			},
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		claimed, err := store.Claim(t.Context(), spi.ClaimRequest{
			Grants:   []spi.QueueGrant{{QueueID: 1, Share: 2, Cap: 2}},
			Count:    2,
			Lease:    30 * time.Second,
			RunnerID: 7,
		})
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if len(claimed) != 1 || claimed[0].ID != 10 {
			t.Fatalf("claimed = %+v, want [10]", claimed)
		}
		if !strings.Contains(endLeaseSQL, "SET lease_until = claimed_at") {
			t.Fatalf("endLeaseSQL = %q", endLeaseSQL)
		}
		if len(endLeaseArgs) != 2 || !reflect.DeepEqual(endLeaseArgs[0], []int64{11}) || endLeaseArgs[1] != 7 {
			t.Fatalf("endLeaseArgs = %#v, want [[]int64{11}, 7]", endLeaseArgs)
		}
	})

	t.Run("IDHighWaterMark handles NULL and non-NULL sequence value", func(t *testing.T) {
		var seqVal any
		db := &fakeDB{
			onQueryRow: func(sql string, args ...any) pgx.Row {
				return fakeRow{values: []any{seqVal}}
			},
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		if hwm, err := store.IDHighWaterMark(t.Context()); err != nil || hwm != 1 {
			t.Fatalf("IDHighWaterMark(nil) = (%d, %v), want (1, nil)", hwm, err)
		}
		seqVal = int64(41)
		if hwm, err := store.IDHighWaterMark(t.Context()); err != nil || hwm != 42 {
			t.Fatalf("IDHighWaterMark(41) = (%d, %v), want (42, nil)", hwm, err)
		}
	})

	t.Run("CommitSchedule opens a fresh tx after rollback on expired key holder", func(t *testing.T) {
		attempt := 0
		db := &fakeDB{
			onQueryRow: func(sql string, args ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "WITH adv AS"):
					attempt++
					if attempt == 1 {
						return fakeRow{values: []any{int64(1), int64(0)}}
					}
					return fakeRow{values: []any{int64(1), int64(1)}}
				case strings.Contains(sql, "SELECT 1 FROM app_task WHERE id = $1"):
					return fakeRow{err: pgx.ErrNoRows}
				case strings.Contains(sql, "COALESCE(key_until <="):
					return fakeRow{values: []any{true}}
				case strings.Contains(sql, "unique_key = ANY"):
					return fakeRow{values: []any{int64(1)}}
				default:
					return fakeRow{err: fmt.Errorf("unexpected queryRow: %s", sql)}
				}
			},
		}
		store, err := postgres.NewStoreWithDB(db, "app")
		if err != nil {
			t.Fatalf("NewStoreWithDB: %v", err)
		}
		now := time.UnixMilli(1700000000000).UTC()
		due := spi.DueSchedule{
			ScheduleID: "s1",
			FireAt:     now,
			Definition: spi.StoredSchedule{ScheduleID: "s1", Revision: 1},
		}
		occ := spi.TaskRecord{
			ID:        100,
			Revision:  1,
			QueueID:   1,
			TypeID:    1,
			UniqueKey: new("k1"),
		}
		outcome, err := store.CommitSchedule(t.Context(), due, now.Add(time.Minute), occ)
		if err != nil || outcome != spi.CommitStored {
			t.Fatalf("CommitSchedule = (%v, %v), want (STORED, nil)", outcome, err)
		}
		if len(db.txs) != 2 || !db.txs[0].rolledBack || !db.txs[1].committed {
			t.Fatalf("expected 2 txs (first rolled back, second committed), got %+v", db.txs)
		}
	})
}
