package sqlite_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
	"github.com/BonfireTrunk/bth4go/sqlite"
	_ "modernc.org/sqlite"
)

type mutableClock struct {
	mu  sync.Mutex
	now time.Time
}

func newClock(t time.Time) *mutableClock {
	return &mutableClock{now: t.UTC()}
}

func (c *mutableClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *mutableClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func dsn(path string, params ...string) string {
	base := "file:" + filepath.ToSlash(path)
	if len(params) == 0 {
		return base
	}
	return base + "?" + strings.Join(params, "&")
}

func openDB(t *testing.T, path string, params ...string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dsn(path, params...))
	if err != nil {
		t.Fatalf("open sqlite db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func openWALDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	// busy_timeout must precede journal_mode(WAL) in modernc.org/sqlite DSNs because
	// _pragma parameters execute in URL order; switching a fresh file to WAL takes a write lock.
	return openDB(t, path, "_pragma=busy_timeout(5000)", "_pragma=journal_mode(WAL)")
}

func mustNewStore(t *testing.T, db *sql.DB, namespace string, opts ...sqlite.Option) *sqlite.Store {
	t.Helper()
	st, err := sqlite.NewStore(db, namespace, opts...)
	if err != nil {
		t.Fatalf("NewStore(%q): %v", namespace, err)
	}
	return st
}

func mustInitStore(t *testing.T, db *sql.DB, namespace string, clk spi.Clock) *sqlite.Store {
	t.Helper()
	st := mustNewStore(t, db, namespace, sqlite.WithClock(clk))
	if err := st.Init(t.Context()); err != nil {
		t.Fatalf("Init(%q): %v", namespace, err)
	}
	return st
}

func makeTask(id int64, queueID, typeID int, now time.Time) spi.TaskRecord {
	payload := fmt.Sprintf("payload-%d", id)
	return spi.TaskRecord{
		ID:             id,
		QueueID:        queueID,
		TypeID:         typeID,
		PayloadVersion: 1,
		MaxAttempts:    3,
		CreatedAt:      new(now),
		EncodedPayload: &payload,
	}
}

func execSQL(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func queryScalarInt64(t *testing.T, db *sql.DB, query string, args ...any) int64 {
	t.Helper()
	var v int64
	if err := db.QueryRowContext(t.Context(), query, args...).Scan(&v); err != nil {
		t.Fatalf("query scalar %q: %v", query, err)
	}
	return v
}

func listTables(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan table name: %v", err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	return names
}

type rawRow struct {
	state    int
	attempts int
	revision int
}

func readRawRow(t *testing.T, db *sql.DB, prefix string, id int64) rawRow {
	t.Helper()
	var r rawRow
	err := db.QueryRowContext(
		t.Context(),
		"SELECT state, attempts, revision FROM "+prefix+"_task WHERE id = ?",
		id,
	).Scan(&r.state, &r.attempts, &r.revision)
	if err != nil {
		t.Fatalf("read raw row %d: %v", id, err)
	}
	return r
}

func installBoomTrigger(t *testing.T, db *sql.DB, prefix, event, table, condition string) {
	t.Helper()
	execSQL(
		t,
		db,
		"CREATE TRIGGER "+prefix+"_boom BEFORE "+event+" ON "+prefix+"_"+table+
			" WHEN "+condition+" BEGIN SELECT RAISE(ABORT, 'injected failure'); END",
	)
}

func dropBoomTrigger(t *testing.T, db *sql.DB, prefix string) {
	t.Helper()
	execSQL(t, db, "DROP TRIGGER IF EXISTS "+prefix+"_boom")
}

// recordingConnector is a minimal driver.Connector for verifying transaction control statements
// and verifying that empty claims never open a connection.
type recordingConnector struct {
	mu           sync.Mutex
	connectCalls int
	execs        []string
	failExec     func(query string) error
}

func (c *recordingConnector) Connect(_ context.Context) (driver.Conn, error) {
	c.mu.Lock()
	c.connectCalls++
	c.mu.Unlock()
	return &recordingConn{parent: c}, nil
}

func (c *recordingConnector) Driver() driver.Driver { return recordingDriver{} }

func (c *recordingConnector) recordedExecs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.execs)
}

func (c *recordingConnector) connects() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connectCalls
}

type recordingDriver struct{}

func (recordingDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("unused")
}

type recordingConn struct {
	parent *recordingConnector
}

func (c *recordingConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *recordingConn) Close() error                        { return nil }
func (c *recordingConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }

func (c *recordingConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.parent.mu.Lock()
	c.parent.execs = append(c.parent.execs, query)
	fail := c.parent.failExec
	c.parent.mu.Unlock()
	if fail != nil {
		if err := fail(query); err != nil {
			return nil, err
		}
	}
	return driver.RowsAffected(1), nil
}

// --- SqliteTaskStoreTest ports ---

func TestNewStoreValidation(t *testing.T) {
	db := openWALDB(t, filepath.Join(t.TempDir(), "val.db"))

	if _, err := sqlite.NewStore(nil, "bth"); !errors.Is(err, spi.ErrConfiguration) {
		t.Fatalf("expected ErrConfiguration for nil db, got %v", err)
	}
	if _, err := sqlite.NewStore(db, "bth", sqlite.WithClock(nil)); !errors.Is(err, spi.ErrConfiguration) {
		t.Fatalf("expected ErrConfiguration for nil clock, got %v", err)
	}

	for _, bad := range []string{"", "Bth", "1bth", "bth-tasks", "bth tasks", strings.Repeat("a", 42)} {
		if _, err := sqlite.NewStore(db, bad); !errors.Is(err, spi.ErrConfiguration) {
			t.Errorf("namespace %q: expected ErrConfiguration, got %v", bad, err)
		}
	}
	for _, good := range []string{"bth_2", strings.Repeat("a", 41), "sqlitex", "my_sqlite"} {
		if _, err := sqlite.NewStore(db, good); err != nil {
			t.Errorf("namespace %q: unexpected error %v", good, err)
		}
	}
	for _, reserved := range []string{"sqlite", "sqlite_", "sqlite_app"} {
		_, err := sqlite.NewStore(db, reserved)
		if !errors.Is(err, spi.ErrConfiguration) {
			t.Errorf("namespace %q: expected ErrConfiguration, got %v", reserved, err)
		} else if !strings.Contains(err.Error(), "reserves") {
			t.Errorf("namespace %q: expected reserved message, got %v", reserved, err)
		}
	}
}

func TestInfoAndSchemaStatements(t *testing.T) {
	db := openWALDB(t, filepath.Join(t.TempDir(), "schema.db"))
	st := mustNewStore(t, db, "app")

	info := st.Info()
	if info.Engine != "sqlite" || info.SchemaVersion != sqlite.SchemaVersion || sqlite.SchemaVersion != 2 {
		t.Fatalf("unexpected StoreInfo: %+v", info)
	}

	stmts := st.SchemaStatements()
	if len(stmts) != 17 {
		t.Fatalf("expected 17 DDL statements, got %d", len(stmts))
	}
	if !strings.HasPrefix(stmts[0], "CREATE TABLE IF NOT EXISTS app_meta (") {
		t.Fatalf("unexpected first statement: %s", stmts[0])
	}
	forbidden := regexp.MustCompile(`(?i)\b(REFERENCES|CHECK|DEFAULT|TRIGGER|ALTER|AUTOINCREMENT)\b`)
	tables := 0
	for _, stmt := range stmts {
		if !strings.Contains(stmt, "app_") {
			t.Errorf("statement missing namespace prefix: %s", stmt)
		}
		if forbidden.MatchString(stmt) {
			t.Errorf("statement violates house rules: %s", stmt)
		}
		if strings.HasPrefix(stmt, "CREATE TABLE") {
			tables++
			if !strings.HasSuffix(stmt, ") STRICT") {
				t.Errorf("table not STRICT: %s", stmt)
			}
		}
	}
	if tables != 6 {
		t.Fatalf("expected 6 tables, got %d", tables)
	}
	last := stmts[len(stmts)-1]
	if !strings.HasPrefix(last, "INSERT INTO app_meta") || !strings.Contains(last, "'schema_version', 2") {
		t.Fatalf("unexpected last statement: %s", last)
	}
}

func TestEmptyClaimsDoNotOpenConnection(t *testing.T) {
	conn := &recordingConnector{}
	db := sql.OpenDB(conn)
	defer db.Close()

	st := mustNewStore(t, db, "app")
	grants := []spi.QueueGrant{{QueueID: 1, Share: 1, Cap: 2}}

	claimed, err := st.Claim(t.Context(), spi.ClaimRequest{
		Grants:   grants,
		Count:    0,
		Lease:    30 * time.Second,
		RunnerID: 1,
	})
	if err != nil || len(claimed) != 0 {
		t.Fatalf("count=0: got (%v, %v)", claimed, err)
	}
	claimed, err = st.Claim(t.Context(), spi.ClaimRequest{
		Grants:       grants,
		Count:        1,
		Lease:        30 * time.Second,
		RunnerID:     1,
		KnownTypeIDs: map[int]struct{}{},
	})
	if err != nil || len(claimed) != 0 {
		t.Fatalf("empty known types: got (%v, %v)", claimed, err)
	}
	if conn.connects() != 0 {
		t.Fatalf("expected 0 DB connections opened, got %d", conn.connects())
	}
}

func TestTransactionControlAndErrorWrapping(t *testing.T) {
	t.Run("failed statement rolls back and wraps ErrStore", func(t *testing.T) {
		cause := errors.New("disk I/O error")
		conn := &recordingConnector{
			failExec: func(q string) error {
				if strings.HasPrefix(q, "DELETE") {
					return cause
				}
				return nil
			},
		}
		db := sql.OpenDB(conn)
		defer db.Close()
		st := mustNewStore(t, db, "app")

		_, err := st.Ack(t.Context(), 1, 1, false, false, nil)
		if !errors.Is(err, spi.ErrStore) || !errors.Is(err, cause) {
			t.Fatalf("expected StoreError wrapping cause, got %v", err)
		}
		execs := conn.recordedExecs()
		if len(execs) != 3 || execs[0] != "BEGIN IMMEDIATE" || !strings.HasPrefix(execs[1], "DELETE") || execs[2] != "ROLLBACK" {
			t.Fatalf("unexpected statements: %v", execs)
		}
	})

	t.Run("failed commit rolls back", func(t *testing.T) {
		busy := errors.New("database is locked")
		conn := &recordingConnector{
			failExec: func(q string) error {
				if q == "COMMIT" {
					return busy
				}
				return nil
			},
		}
		db := sql.OpenDB(conn)
		defer db.Close()
		st := mustNewStore(t, db, "app")

		_, err := st.Ack(t.Context(), 1, 1, false, false, nil)
		if !errors.Is(err, spi.ErrStore) || !errors.Is(err, busy) {
			t.Fatalf("expected StoreError wrapping busy, got %v", err)
		}
		execs := conn.recordedExecs()
		if len(execs) != 4 || execs[0] != "BEGIN IMMEDIATE" || execs[2] != "COMMIT" || execs[3] != "ROLLBACK" {
			t.Fatalf("unexpected statements: %v", execs)
		}
	})

	t.Run("failed rollback preserves both errors", func(t *testing.T) {
		orig := errors.New("statement failed")
		rbErr := errors.New("connection lost")
		conn := &recordingConnector{
			failExec: func(q string) error {
				if strings.HasPrefix(q, "DELETE") {
					return orig
				}
				if q == "ROLLBACK" {
					return rbErr
				}
				return nil
			},
		}
		db := sql.OpenDB(conn)
		defer db.Close()
		st := mustNewStore(t, db, "app")

		_, err := st.Ack(t.Context(), 1, 1, false, false, nil)
		if !errors.Is(err, spi.ErrStore) || !errors.Is(err, orig) || !errors.Is(err, rbErr) {
			t.Fatalf("expected error matching ErrStore, orig, and rbErr; got %v", err)
		}
	})
}

// --- SqliteInitTest ports ---

func TestInitRequirementsAndBehavior(t *testing.T) {
	t.Run("driver provides SQLite >= 3.45", func(t *testing.T) {
		db := openWALDB(t, filepath.Join(t.TempDir(), "ver.db"))
		var ver string
		if err := db.QueryRowContext(t.Context(), "SELECT sqlite_version()").Scan(&ver); err != nil {
			t.Fatalf("sqlite_version: %v", err)
		}
		parts := strings.Split(ver, ".")
		major, _ := strconv.Atoi(parts[0])
		minor, _ := strconv.Atoi(parts[1])
		if major*1000+minor < 3*1000+45 {
			t.Fatalf("expected SQLite >= 3.45, got %s", ver)
		}
	})

	t.Run("refuses non-WAL connection", func(t *testing.T) {
		db := openDB(t, filepath.Join(t.TempDir(), "nowal.db"), "_pragma=busy_timeout(5000)")
		st := mustNewStore(t, db, "app")
		err := st.Init(t.Context())
		if !errors.Is(err, spi.ErrConfiguration) || !strings.Contains(err.Error(), "journal_mode is delete") {
			t.Fatalf("expected WAL configuration error, got %v", err)
		}
		if tables := listTables(t, db); len(tables) != 0 {
			t.Fatalf("expected no tables created, got %v", tables)
		}
	})

	t.Run("refuses busy_timeout below 1000ms", func(t *testing.T) {
		for _, timeout := range []string{"0", "1", "999"} {
			db := openDB(
				t,
				filepath.Join(t.TempDir(), "bt"+timeout+".db"),
				"_pragma=journal_mode(WAL)",
				"_pragma=busy_timeout("+timeout+")",
			)
			st := mustNewStore(t, db, "app")
			err := st.Init(t.Context())
			if !errors.Is(err, spi.ErrConfiguration) || !strings.Contains(err.Error(), "busy_timeout is "+timeout+" ms") {
				t.Fatalf("timeout %s: expected configuration error, got %v", timeout, err)
			}
			if tables := listTables(t, db); len(tables) != 0 {
				t.Fatalf("timeout %s: expected no tables, got %v", timeout, tables)
			}
		}
	})

	t.Run("accepts WAL and busy_timeout == MinBusyTimeoutMs", func(t *testing.T) {
		db := openDB(
			t,
			filepath.Join(t.TempDir(), "exact.db"),
			"_pragma=journal_mode(WAL)",
			fmt.Sprintf("_pragma=busy_timeout(%d)", sqlite.MinBusyTimeoutMs),
		)
		st := mustNewStore(t, db, "app")
		if err := st.Init(t.Context()); err != nil {
			t.Fatalf("Init failed: %v", err)
		}
		if err := st.Init(t.Context()); err != nil {
			t.Fatalf("second Init failed: %v", err)
		}
		got := listTables(t, db)
		want := []string{"app_meta", "app_queue", "app_schedule", "app_task", "app_type", "app_worker"}
		if !slices.Equal(got, want) {
			t.Fatalf("tables = %v, want %v", got, want)
		}
		if v := queryScalarInt64(t, db, "SELECT value FROM app_meta WHERE key = 'schema_version'"); v != sqlite.SchemaVersion {
			t.Fatalf("schema_version = %d", v)
		}
		if n := queryScalarInt64(t, db, "SELECT count(*) FROM app_meta"); n != 6 {
			t.Fatalf("meta rows = %d, want 6", n)
		}
		hwm, err := st.IDHighWaterMark(t.Context())
		if err != nil || hwm != 1 {
			t.Fatalf("IDHighWaterMark = (%d, %v), want (1, nil)", hwm, err)
		}
	})

	t.Run("refuses wrong schema version and leaves it untouched", func(t *testing.T) {
		db := openWALDB(t, filepath.Join(t.TempDir(), "wrongver.db"))
		st := mustInitStore(t, db, "app", spi.SystemClock())
		execSQL(t, db, "UPDATE app_meta SET value = 99 WHERE key = 'schema_version'")

		err := st.Init(t.Context())
		if !errors.Is(err, spi.ErrStore) || !strings.Contains(err.Error(), "schema version 99") {
			t.Fatalf("expected schema version error, got %v", err)
		}
		if v := queryScalarInt64(t, db, "SELECT value FROM app_meta WHERE key = 'schema_version'"); v != 99 {
			t.Fatalf("schema_version modified to %d", v)
		}
	})

	t.Run("refuses meta table without schema_version", func(t *testing.T) {
		db := openWALDB(t, filepath.Join(t.TempDir(), "nover.db"))
		st := mustInitStore(t, db, "app", spi.SystemClock())
		execSQL(t, db, "DELETE FROM app_meta WHERE key = 'schema_version'")

		err := st.Init(t.Context())
		if !errors.Is(err, spi.ErrStore) || !strings.Contains(err.Error(), "schema version null") {
			t.Fatalf("expected missing schema version error, got %v", err)
		}
	})

	t.Run("refuses task table without meta", func(t *testing.T) {
		db := openWALDB(t, filepath.Join(t.TempDir(), "nometa.db"))
		execSQL(t, db, "CREATE TABLE app_task (id INTEGER PRIMARY KEY)")
		st := mustNewStore(t, db, "app")

		err := st.Init(t.Context())
		if !errors.Is(err, spi.ErrStore) || !strings.Contains(err.Error(), "app_task exists without app_meta") {
			t.Fatalf("expected missing meta error, got %v", err)
		}
		if tables := listTables(t, db); !slices.Equal(tables, []string{"app_task"}) {
			t.Fatalf("unexpected tables %v", tables)
		}
	})

	t.Run("matching schema runs no DDL on read-only connection", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "ro.db")
		writable := openWALDB(t, path)
		mustInitStore(t, writable, "app", spi.SystemClock())

		ro := openDB(t, path, "mode=ro", "_pragma=busy_timeout(1000)")
		if _, err := ro.ExecContext(t.Context(), "CREATE TABLE other (x INTEGER)"); err == nil {
			t.Fatal("expected read-only DB to refuse CREATE TABLE")
		}
		if err := mustNewStore(t, ro, "app").Init(t.Context()); err != nil {
			t.Fatalf("Init on read-only matching schema failed: %v", err)
		}
	})

	t.Run("matching schema does not wait for write lock", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "lock.db")
		holder := openWALDB(t, path)
		mustInitStore(t, holder, "app", spi.SystemClock())
		starter := openDB(t, path, "_pragma=journal_mode(WAL)", "_pragma=busy_timeout(1000)")

		conn, err := holder.Conn(t.Context())
		if err != nil {
			t.Fatalf("holder.Conn: %v", err)
		}
		defer conn.Close()
		if _, err := conn.ExecContext(t.Context(), "BEGIN IMMEDIATE"); err != nil {
			t.Fatalf("BEGIN IMMEDIATE: %v", err)
		}
		defer func() { _, _ = conn.ExecContext(context.Background(), "ROLLBACK") }()

		if err := mustNewStore(t, starter, "app").Init(t.Context()); err != nil {
			t.Fatalf("Init waited on write lock: %v", err)
		}
	})

	t.Run("concurrent init on fresh file all succeed", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "raceinit.db")
		const stores = 4
		start := make(chan struct{})
		errs := make(chan error, stores)
		var wg sync.WaitGroup
		for range stores {
			db := openWALDB(t, path)
			// Establish each pool's initial connection before racing Init, matching HikariCP's
			// eager pool creation; concurrent PRAGMA journal_mode(WAL) on an unopened file can
			// deadlock on SHARED->EXCLUSIVE header upgrade before Init even runs.
			if err := db.PingContext(t.Context()); err != nil {
				t.Fatalf("PingContext: %v", err)
			}
			st := mustNewStore(t, db, "app")
			wg.Go(func() {
				<-start
				errs <- st.Init(t.Context())
			})
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent Init error: %v", err)
			}
		}
		verify := openWALDB(t, path)
		if got := listTables(t, verify); len(got) != 6 {
			t.Fatalf("expected 6 tables, got %v", got)
		}
		if n := queryScalarInt64(t, verify, "SELECT count(*) FROM app_meta"); n != 6 {
			t.Fatalf("meta count = %d, want 6", n)
		}
	})
}

// --- SqliteTransactionTest ports ---

func TestTransactionsAtomicityAndSemantics(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "tx.db")
	db := openWALDB(t, path)
	var nsSeq atomic.Int32

	setup := func(t *testing.T) (*mutableClock, *sqlite.Store, string, int, int, int) {
		t.Helper()
		ns := fmt.Sprintf("tx%d", nsSeq.Add(1))
		clk := newClock(time.Date(2100, 6, 15, 12, 0, 0, 123_000_000, time.UTC))
		st := mustInitStore(t, db, ns, clk)
		q, err := st.QueueID(ctx, "default")
		if err != nil {
			t.Fatalf("QueueID: %v", err)
		}
		tp, err := st.TypeID(ctx, "send-mail")
		if err != nil {
			t.Fatalf("TypeID: %v", err)
		}
		r, err := st.AllocateRunnerID(ctx, "host:1", nil, nil)
		if err != nil {
			t.Fatalf("AllocateRunnerID: %v", err)
		}
		return clk, st, ns, q, tp, r
	}

	assertNoWriteLockHeld := func(t *testing.T) {
		t.Helper()
		probe := openDB(t, path, "_pragma=busy_timeout(100)")
		defer probe.Close()
		conn, err := probe.Conn(ctx)
		if err != nil {
			t.Fatalf("probe.Conn: %v", err)
		}
		defer conn.Close()
		if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
			t.Fatalf("write lock still held: %v", err)
		}
		if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
			t.Fatalf("probe COMMIT: %v", err)
		}
	}

	t.Run("failed write rolls back and leaves pooled connection usable", func(t *testing.T) {
		clk, _, ns, q, tp, r := setup(t)
		pool := openWALDB(t, path)
		pool.SetMaxOpenConns(1)
		pooled := mustNewStore(t, pool, ns, sqlite.WithClock(clk))

		idA, _ := pooled.AllocateIDs(ctx, 1)
		idB, _ := pooled.AllocateIDs(ctx, 1)
		a := makeTask(idA, q, tp, clk.Now())
		b := makeTask(idB, q, tp, clk.Now())
		outcomes, err := pooled.EnqueueAll(ctx, []spi.TaskRecord{a, b})
		if err != nil || len(outcomes) != 2 || outcomes[0].Kind != spi.EnqueueStored || outcomes[1].Kind != spi.EnqueueStored {
			t.Fatalf("EnqueueAll = (%v, %v)", outcomes, err)
		}

		req := spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: q, Share: 5, Cap: 5}}, Count: 5, Lease: 30 * time.Second, RunnerID: r}
		installBoomTrigger(t, db, ns, "UPDATE", "task", fmt.Sprintf("NEW.id = %d", b.ID))
		_, err = pooled.Claim(ctx, req)
		dropBoomTrigger(t, db, ns)
		if !errors.Is(err, spi.ErrStore) {
			t.Fatalf("expected StoreError on trigger failure, got %v", err)
		}

		if got := readRawRow(t, db, ns, a.ID); got != (rawRow{0, 0, a.Revision}) {
			t.Fatalf("task a changed on rollback: %+v", got)
		}
		if got := readRawRow(t, db, ns, b.ID); got != (rawRow{0, 0, b.Revision}) {
			t.Fatalf("task b changed on rollback: %+v", got)
		}
		claimed, err := pooled.Claim(ctx, req)
		if err != nil || len(claimed) != 2 {
			t.Fatalf("claim after rollback = (%d, %v)", len(claimed), err)
		}
		assertNoWriteLockHeld(t)
	})

	t.Run("batch enqueue is all-or-nothing", func(t *testing.T) {
		clk, st, ns, q, tp, _ := setup(t)
		firstID, _ := st.AllocateIDs(ctx, 5)
		batch := make([]spi.TaskRecord, 5)
		for i := range 5 {
			batch[i] = makeTask(firstID+int64(i), q, tp, clk.Now())
		}
		installBoomTrigger(t, db, ns, "INSERT", "task", fmt.Sprintf("NEW.id = %d", batch[3].ID))
		_, err := st.EnqueueAll(ctx, batch)
		dropBoomTrigger(t, db, ns)
		if !errors.Is(err, spi.ErrStore) {
			t.Fatalf("expected StoreError, got %v", err)
		}
		for _, task := range batch {
			got, err := st.Task(ctx, task.ID)
			if err != nil || got != nil {
				t.Fatalf("task %d leaked after rollback: (%v, %v)", task.ID, got, err)
			}
		}
		outcomes, err := st.EnqueueAll(ctx, batch)
		if err != nil || len(outcomes) != 5 {
			t.Fatalf("retry EnqueueAll = (%v, %v)", outcomes, err)
		}
	})

	t.Run("claim failure after first statement leaves nothing leased", func(t *testing.T) {
		clk, st, ns, q, tp, r := setup(t)
		idBad, _ := st.AllocateIDs(ctx, 1)
		idGood, _ := st.AllocateIDs(ctx, 1)
		bad := makeTask(idBad, q, tp, clk.Now())
		good := makeTask(idGood, q, tp, clk.Now())
		if _, err := st.EnqueueAll(ctx, []spi.TaskRecord{bad, good}); err != nil {
			t.Fatalf("EnqueueAll: %v", err)
		}
		execSQL(t, db, `UPDATE `+ns+`_task SET headers = '{"a":null}' WHERE id = ?`, bad.ID)

		req := spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: q, Share: 10, Cap: 10}}, Count: 10, Lease: 30 * time.Second, RunnerID: r}
		installBoomTrigger(t, db, ns, "UPDATE", "task", "NEW.lease_until = NEW.claimed_at")
		_, err := st.Claim(ctx, req)
		dropBoomTrigger(t, db, ns)
		if !errors.Is(err, spi.ErrStore) {
			t.Fatalf("expected StoreError, got %v", err)
		}
		if got := readRawRow(t, db, ns, good.ID); got != (rawRow{0, 0, good.Revision}) {
			t.Fatalf("good task changed: %+v", got)
		}
		if got := readRawRow(t, db, ns, bad.ID); got != (rawRow{0, 0, bad.Revision}) {
			t.Fatalf("bad task changed: %+v", got)
		}
		claimed, err := st.Claim(ctx, req)
		if err != nil || len(claimed) != 1 || claimed[0].ID != good.ID {
			t.Fatalf("expected only good task claimed, got (%v, %v)", claimed, err)
		}
		expired, err := st.Reclaim(ctx, 10)
		if err != nil || len(expired) != 1 || expired[0].ID != bad.ID {
			t.Fatalf("expected bad task immediately reclaimable, got (%v, %v)", expired, err)
		}
		// Unreadable task can still be failed DEAD.
		failOut, err := st.FailExpired(ctx, bad.ID, expired[0].Revision, spi.FailureInfo{Attempt: 1, At: new(clk.Now())}, nil, true, nil)
		if err != nil || failOut != spi.FailDead {
			t.Fatalf("FailExpired unreadable task = (%v, %v), want DEAD", failOut, err)
		}
	})

	t.Run("ack, fail, and commitSchedule are atomic with schedule updates", func(t *testing.T) {
		clk, st, ns, q, tp, r := setup(t)
		fixedDef := func(id string, delayMs int64) spi.StoredSchedule {
			return spi.StoredSchedule{
				ScheduleID:     id,
				TypeID:         tp,
				PayloadVersion: 1,
				QueueID:        q,
				FixedDelay:     new(time.Duration(delayMs) * time.Millisecond),
				MaxAttempts:    1,
			}
		}
		occurrenceOf := func(schedID string) *int64 {
			var v sql.NullInt64
			if err := db.QueryRowContext(ctx, "SELECT occurrence_id FROM "+ns+"_schedule WHERE id = ?", schedID).Scan(&v); err != nil {
				t.Fatalf("occurrenceOf: %v", err)
			}
			if !v.Valid {
				return nil
			}
			return &v.Int64
		}
		leaseOccurrence := func(schedID string) (time.Time, spi.TaskRecord) {
			fireAt := clk.Now().Add(-10 * time.Second)
			if _, err := st.PutSchedule(ctx, fixedDef(schedID, 60_000), fireAt, fireAt); err != nil {
				t.Fatalf("PutSchedule: %v", err)
			}
			dues, err := st.DueSchedules(ctx, clk.Now(), 10)
			if err != nil || len(dues) == 0 {
				t.Fatalf("DueSchedules: (%v, %v)", dues, err)
			}
			var due spi.DueSchedule
			for _, d := range dues {
				if d.ScheduleID == schedID {
					due = d
				}
			}
			id, _ := st.AllocateIDs(ctx, 1)
			out, err := st.CommitSchedule(ctx, due, fireAt.Add(time.Second), makeTask(id, q, tp, clk.Now()))
			if err != nil || out != spi.CommitStored {
				t.Fatalf("CommitSchedule: (%v, %v)", out, err)
			}
			prom, err := st.Promote(ctx, 10)
			if err != nil || prom.Moved != 1 {
				t.Fatalf("Promote: (%+v, %v)", prom, err)
			}
			claimed, err := st.Claim(ctx, spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: q, Share: 1, Cap: 1}}, Count: 1, Lease: 30 * time.Second, RunnerID: r})
			if err != nil || len(claimed) != 1 {
				t.Fatalf("Claim: (%v, %v)", claimed, err)
			}
			return fireAt, claimed[0]
		}

		// Ack + schedule rearm atomicity.
		fireAt, leased := leaseOccurrence("ack")
		rearm := spi.RearmEffect("ack", leased.ID, fireAt.Add(500*time.Second))
		installBoomTrigger(t, db, ns, "UPDATE", "schedule", "OLD.occurrence_id IS NOT NULL AND NEW.occurrence_id IS NULL")
		_, err := st.Ack(ctx, leased.ID, leased.Revision, true, true, rearm)
		dropBoomTrigger(t, db, ns)
		if !errors.Is(err, spi.ErrStore) {
			t.Fatalf("expected StoreError on ack schedule failure, got %v", err)
		}
		if rearm.IsApplied() {
			t.Fatal("effect should not be applied after rollback")
		}
		if rec, _ := st.Task(ctx, leased.ID); rec.State != spi.StateLeased {
			t.Fatalf("task state changed after rollback: %v", rec.State)
		}
		if occ := occurrenceOf("ack"); occ == nil || *occ != leased.ID {
			t.Fatalf("occurrence_id changed after rollback: %v", occ)
		}
		if ok, err := st.Ack(ctx, leased.ID, leased.Revision, true, true, rearm); err != nil || !ok || !rearm.IsApplied() {
			t.Fatalf("retry Ack = (%v, %v, applied=%v)", ok, err, rearm.IsApplied())
		}
		if occ := occurrenceOf("ack"); occ != nil {
			t.Fatalf("expected occurrence_id cleared, got %d", *occ)
		}

		// Fail + schedule pause atomicity.
		_, leasedFail := leaseOccurrence("dies")
		pauseEff := spi.PauseEffect("dies", leasedFail.ID)
		installBoomTrigger(t, db, ns, "UPDATE", "schedule", "OLD.occurrence_id IS NOT NULL AND NEW.occurrence_id IS NULL")
		_, err = st.Fail(ctx, leasedFail.ID, leasedFail.Revision, spi.FailureInfo{Attempt: 1, At: new(clk.Now())}, nil, true, pauseEff)
		dropBoomTrigger(t, db, ns)
		if !errors.Is(err, spi.ErrStore) || pauseEff.IsApplied() {
			t.Fatalf("expected StoreError and unapplied pause effect, got (%v, applied=%v)", err, pauseEff.IsApplied())
		}
		if rec, _ := st.Task(ctx, leasedFail.ID); rec.State != spi.StateLeased || len(rec.Failures) != 0 {
			t.Fatalf("task mutated on rollback: %+v", rec)
		}
		if out, err := st.Fail(ctx, leasedFail.ID, leasedFail.Revision, spi.FailureInfo{Attempt: 1, At: new(clk.Now())}, nil, true, pauseEff); err != nil || out != spi.FailDead || !pauseEff.IsApplied() {
			t.Fatalf("retry Fail = (%v, %v, applied=%v)", out, err, pauseEff.IsApplied())
		}
		entry, err := st.Schedule(ctx, "dies")
		if err != nil || entry == nil || !entry.Definition.Paused {
			t.Fatalf("expected paused schedule, got (%+v, %v)", entry, err)
		}

		// CommitSchedule atomicity.
		cFire := clk.Now().Add(-10 * time.Second)
		_, _ = st.PutSchedule(ctx, fixedDef("commit", 60_000), cFire, cFire)
		dues, _ := st.DueSchedules(ctx, clk.Now(), 10)
		var commitDue spi.DueSchedule
		for _, d := range dues {
			if d.ScheduleID == "commit" {
				commitDue = d
			}
		}
		occID, _ := st.AllocateIDs(ctx, 1)
		occTask := makeTask(occID, q, tp, clk.Now())
		installBoomTrigger(t, db, ns, "UPDATE", "schedule", "NEW.occurrence_id IS NOT NULL AND OLD.occurrence_id IS NOT NEW.occurrence_id")
		_, err = st.CommitSchedule(ctx, commitDue, cFire.Add(time.Second), occTask)
		dropBoomTrigger(t, db, ns)
		if !errors.Is(err, spi.ErrStore) {
			t.Fatalf("expected StoreError on CommitSchedule rollback, got %v", err)
		}
		if got, _ := st.Task(ctx, occID); got != nil {
			t.Fatalf("occurrence leaked after rollback: %+v", got)
		}
		if occ := occurrenceOf("commit"); occ != nil {
			t.Fatalf("occurrence_id leaked: %d", *occ)
		}
		if out, err := st.CommitSchedule(ctx, commitDue, cFire.Add(time.Second), occTask); err != nil || out != spi.CommitStored {
			t.Fatalf("retry CommitSchedule = (%v, %v)", out, err)
		}
	})

	t.Run("EnqueueTx follows caller transaction and validates nil exec", func(t *testing.T) {
		clk, st, _, q, tp, _ := setup(t)
		id1, _ := st.AllocateIDs(ctx, 1)
		id2, _ := st.AllocateIDs(ctx, 1)
		id3, _ := st.AllocateIDs(ctx, 1)
		rolledBack := makeTask(id1, q, tp, clk.Now())
		committed := makeTask(id2, q, tp, clk.Now())
		committed.UniqueKey = new("tx")
		other := makeTask(id3, q, tp, clk.Now())
		other.UniqueKey = new("tx")

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		if out, err := st.EnqueueTx(ctx, tx, rolledBack); err != nil || out.Kind != spi.EnqueueStored {
			t.Fatalf("EnqueueTx rolledBack = (%+v, %v)", out, err)
		}
		if got, _ := st.Task(ctx, rolledBack.ID); got != nil {
			t.Fatal("uncommitted task visible outside tx")
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("Rollback: %v", err)
		}
		if got, _ := st.Task(ctx, rolledBack.ID); got != nil {
			t.Fatal("rolled-back task persisted")
		}

		tx2, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx 2: %v", err)
		}
		if out, err := st.EnqueueTx(ctx, tx2, committed); err != nil || out.Kind != spi.EnqueueStored {
			t.Fatalf("EnqueueTx committed = (%+v, %v)", out, err)
		}
		if out, err := st.EnqueueTx(ctx, tx2, committed); err != nil || out.Kind != spi.EnqueueExists {
			t.Fatalf("EnqueueTx exists = (%+v, %v)", out, err)
		}
		if out, err := st.EnqueueTx(ctx, tx2, other); err != nil || out.Kind != spi.EnqueueDuplicateKey || out.ExistingID != committed.ID {
			t.Fatalf("EnqueueTx dup = (%+v, %v)", out, err)
		}
		if got, _ := st.Task(ctx, committed.ID); got != nil {
			t.Fatal("uncommitted task visible before commit")
		}
		if err := tx2.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		if got, err := st.Task(ctx, committed.ID); err != nil || got == nil || got.State != spi.StateQueued {
			t.Fatalf("committed task = (%+v, %v)", got, err)
		}

		if _, err := st.EnqueueTx(ctx, nil, rolledBack); !errors.Is(err, spi.ErrValidation) {
			t.Fatalf("expected ErrValidation for nil exec, got %v", err)
		}
	})

	t.Run("keyed EnqueueTx on caller deferred tx waits for write lock", func(t *testing.T) {
		clk, st, _, q, tp, _ := setup(t)
		id, _ := st.AllocateIDs(ctx, 1)
		keyed := makeTask(id, q, tp, clk.Now())
		keyed.UniqueKey = new("waits")

		holder, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("holder.Conn: %v", err)
		}
		defer holder.Close()
		if _, err := holder.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
			t.Fatalf("BEGIN IMMEDIATE: %v", err)
		}

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			_, _ = holder.ExecContext(ctx, "ROLLBACK")
			t.Fatalf("BeginTx: %v", err)
		}

		done := make(chan struct {
			out spi.EnqueueOutcome
			err error
		}, 1)
		go func() {
			out, err := st.EnqueueTx(ctx, tx, keyed)
			done <- struct {
				out spi.EnqueueOutcome
				err error
			}{out, err}
		}()

		select {
		case res := <-done:
			_, _ = holder.ExecContext(ctx, "ROLLBACK")
			_ = tx.Rollback()
			t.Fatalf("EnqueueTx did not wait for write lock: %+v", res)
		case <-time.After(150 * time.Millisecond):
		}

		if _, err := holder.ExecContext(ctx, "COMMIT"); err != nil {
			t.Fatalf("holder COMMIT: %v", err)
		}
		res := <-done
		if res.err != nil || res.out.Kind != spi.EnqueueStored {
			_ = tx.Rollback()
			t.Fatalf("EnqueueTx after lock release = (%+v, %v)", res.out, res.err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("tx Commit: %v", err)
		}
		if got, err := st.Task(ctx, keyed.ID); err != nil || got == nil || got.State != spi.StateQueued {
			t.Fatalf("stored keyed task = (%+v, %v)", got, err)
		}
	})

	t.Run("insert ignored without conflict retries up to three rounds", func(t *testing.T) {
		clk, st, ns, q, tp, _ := setup(t)
		execSQL(t, db, "CREATE TABLE "+ns+"_skips (n INTEGER) STRICT")
		execSQL(t, db, "CREATE TRIGGER "+ns+"_boom BEFORE INSERT ON "+ns+"_task WHEN (SELECT count(*) FROM "+ns+"_skips) < 2 BEGIN INSERT INTO "+ns+"_skips VALUES (1); SELECT RAISE(IGNORE); END")

		id1, _ := st.AllocateIDs(ctx, 1)
		third := makeTask(id1, q, tp, clk.Now())
		third.UniqueKey = new("third")
		if out, err := st.Enqueue(ctx, third); err != nil || out.Kind != spi.EnqueueStored {
			t.Fatalf("expected third round to succeed, got (%+v, %v)", out, err)
		}
		if n := queryScalarInt64(t, db, "SELECT count(*) FROM "+ns+"_skips"); n != 2 {
			t.Fatalf("skips = %d, want 2", n)
		}

		dropBoomTrigger(t, db, ns)
		execSQL(t, db, "CREATE TRIGGER "+ns+"_boom BEFORE INSERT ON "+ns+"_task BEGIN SELECT RAISE(IGNORE); END")
		id2, _ := st.AllocateIDs(ctx, 1)
		never := makeTask(id2, q, tp, clk.Now())
		_, err := st.Enqueue(ctx, never)
		dropBoomTrigger(t, db, ns)
		if !errors.Is(err, spi.ErrStore) || !strings.Contains(err.Error(), "did not settle") {
			t.Fatalf("expected did not settle StoreError, got %v", err)
		}
	})

	t.Run("empty claims and idle maintenance do not wait for write lock", func(t *testing.T) {
		clk, _, ns, q, tp, r := setup(t)
		quickDB := openDB(t, path, "_pragma=journal_mode(WAL)", "_pragma=busy_timeout(1000)")
		quick := mustNewStore(t, quickDB, ns, sqlite.WithClock(clk))

		holder, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("holder.Conn: %v", err)
		}
		defer holder.Close()
		if _, err := holder.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
			t.Fatalf("BEGIN IMMEDIATE: %v", err)
		}
		defer func() { _, _ = holder.ExecContext(context.Background(), "ROLLBACK") }()

		if got, err := quick.Claim(ctx, spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: q, Share: 5, Cap: 5}}, Count: 5, Lease: 30 * time.Second, RunnerID: r}); err != nil || len(got) != 0 {
			t.Fatalf("idle Claim = (%v, %v)", got, err)
		}
		if prom, err := quick.Promote(ctx, 10); err != nil || prom.Moved != 0 {
			t.Fatalf("idle Promote = (%+v, %v)", prom, err)
		}
		if rec, err := quick.Reclaim(ctx, 10); err != nil || len(rec) != 0 {
			t.Fatalf("idle Reclaim = (%v, %v)", rec, err)
		}
		if n, err := quick.Purge(ctx, spi.StateDead, 0, 10); err != nil || n != 0 {
			t.Fatalf("idle Purge DEAD = (%d, %v)", n, err)
		}
		if n, err := quick.Purge(ctx, spi.StateCancelled, 0, 10); err != nil || n != 0 {
			t.Fatalf("idle Purge CANCELLED = (%d, %v)", n, err)
		}
		if n, err := quick.ReleaseKeys(ctx, 10); err != nil || n != 0 {
			t.Fatalf("idle ReleaseKeys = (%d, %v)", n, err)
		}
		if exp, err := quick.Expire(ctx, 10); err != nil || len(exp) != 0 {
			t.Fatalf("idle Expire = (%v, %v)", exp, err)
		}
		if n, err := quick.PurgeRunners(ctx, 24*time.Hour); err != nil || n != 0 {
			t.Fatalf("idle PurgeRunners = (%d, %v)", n, err)
		}
		if gotQ, err := quick.QueueID(ctx, "default"); err != nil || gotQ != q {
			t.Fatalf("QueueID = (%d, %v)", gotQ, err)
		}
		if gotT, err := quick.TypeID(ctx, "send-mail"); err != nil || gotT != tp {
			t.Fatalf("TypeID = (%d, %v)", gotT, err)
		}
		if counts, err := quick.Counts(ctx); err != nil || len(counts) == 0 {
			t.Fatalf("Counts = (%v, %v)", counts, err)
		}
		if _, err := quick.AllocateIDs(ctx, 1); !errors.Is(err, spi.ErrStore) {
			t.Fatalf("expected write to fail while lock held, got %v", err)
		}
	})

	t.Run("every timestamp comes from store clock and PutSchedule truncates to whole ms", func(t *testing.T) {
		clk, st, _, q, tp, r := setup(t)
		now := clk.Now()
		id, _ := st.AllocateIDs(ctx, 1)
		task := spi.TaskRecord{
			ID:             id,
			QueueID:        q,
			TypeID:         tp,
			PayloadVersion: 1,
			MaxAttempts:    3,
			UniqueKey:      new("k"),
			KeyKeep:        new(time.Minute),
		}
		if _, err := st.Enqueue(ctx, task); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		claimed, err := st.Claim(ctx, spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: q, Share: 1, Cap: 1}}, Count: 1, Lease: 30 * time.Second, RunnerID: r})
		if err != nil || len(claimed) != 1 {
			t.Fatalf("Claim: (%v, %v)", claimed, err)
		}
		c := claimed[0]
		if !c.CreatedAt.Equal(now) || !c.DueAt.Equal(now) || !c.StateChangedAt.Equal(now) || !c.ClaimedAt.Equal(now) || !c.LeaseUntil.Equal(now.Add(30*time.Second)) {
			t.Fatalf("timestamps did not match store clock: %+v", c)
		}

		clk.Advance(5 * time.Second)
		later := clk.Now()
		if err := st.Heartbeat(ctx, r, "host:1", nil, nil, 1, true); err != nil {
			t.Fatalf("Heartbeat: %v", err)
		}
		statuses, err := st.Renew(ctx, []spi.LeaseRef{{ID: c.ID, Revision: c.Revision}}, 30*time.Second)
		if err != nil || len(statuses) != 1 || !statuses[0].Owned {
			t.Fatalf("Renew = (%+v, %v)", statuses, err)
		}
		got, _ := st.Task(ctx, c.ID)
		if !got.LeaseUntil.Equal(later.Add(30 * time.Second)) {
			t.Fatalf("LeaseUntil = %v, want %v", got.LeaseUntil, later.Add(30*time.Second))
		}
		runners, _ := st.Runners(ctx)
		if len(runners) != 1 || !runners[0].StartedAt.Equal(now) || !runners[0].LastSeenAt.Equal(later) {
			t.Fatalf("Runners = %+v", runners)
		}

		if ok, err := st.Ack(ctx, c.ID, c.Revision, true, true, nil); err != nil || !ok {
			t.Fatalf("Ack = (%v, %v)", ok, err)
		}
		done, _ := st.Task(ctx, c.ID)
		if !done.StateChangedAt.Equal(later) || !done.KeyUntil.Equal(later.Add(time.Minute)) {
			t.Fatalf("done timestamps: %+v", done)
		}

		// Sub-millisecond truncation on PutSchedule.
		subMs := time.Date(2100, 6, 15, 12, 1, 0, 123_456_789, time.UTC)
		created, err := st.PutSchedule(ctx, spi.StoredSchedule{
			ScheduleID: "sub-ms", TypeID: tp, PayloadVersion: 1, QueueID: q,
			FixedDelay: new(time.Minute), MaxAttempts: 1,
		}, subMs, clk.Now())
		if err != nil || created.Outcome != spi.PutScheduleCreated || !created.NextFireAt.Equal(time.Date(2100, 6, 15, 12, 1, 0, 123_000_000, time.UTC)) {
			t.Fatalf("PutSchedule created = (%+v, %v)", created, err)
		}
	})

	t.Run("runner IDs never reused after purge and full registry preserves counter", func(t *testing.T) {
		clk, st, ns, q, tp, _ := setup(t)
		first, err := st.AllocateRunnerID(ctx, "host:2", nil, nil)
		if err != nil {
			t.Fatalf("AllocateRunnerID: %v", err)
		}
		clk.Advance(time.Hour)
		if purged, err := st.PurgeRunners(ctx, 30*time.Minute); err != nil || purged != 2 {
			t.Fatalf("PurgeRunners = (%d, %v), want 2", purged, err)
		}
		next, err := st.AllocateRunnerID(ctx, "host:3", nil, nil)
		if err != nil || next <= first {
			t.Fatalf("next runner id = %d, first = %d, err = %v", next, first, err)
		}

		// Registry lookup does not burn IDs.
		for range 10 {
			if got, err := st.QueueID(ctx, "default"); err != nil || got != q {
				t.Fatalf("QueueID = (%d, %v)", got, err)
			}
		}
		other, err := st.QueueID(ctx, "other")
		if err != nil || other != q+1 {
			t.Fatalf("other queue id = (%d, %v), want %d", other, err, q+1)
		}
		if _, err := st.QueueID(ctx, " "); !errors.Is(err, spi.ErrValidation) {
			t.Fatalf("expected ErrValidation for blank queue name, got %v", err)
		}
		if _, err := st.TypeID(ctx, ""); !errors.Is(err, spi.ErrValidation) {
			t.Fatalf("expected ErrValidation for empty type name, got %v", err)
		}

		// Full registry preserves counter.
		execSQL(t, db, "UPDATE "+ns+"_meta SET value = 32768 WHERE key = 'next_type_id'")
		if _, err := st.TypeID(ctx, "one-too-many"); !errors.Is(err, spi.ErrStore) || !strings.Contains(err.Error(), "type registry is full") {
			t.Fatalf("expected full registry StoreError, got %v", err)
		}
		if v := queryScalarInt64(t, db, "SELECT value FROM "+ns+"_meta WHERE key = 'next_type_id'"); v != 32768 {
			t.Fatalf("counter changed to %d", v)
		}
		if names, _ := st.TypeNames(ctx); len(names) != 1 || names[tp] != "send-mail" {
			t.Fatalf("unexpected type names: %v", names)
		}
	})

	t.Run("special unique keys, 5000 known types, and key-only rows", func(t *testing.T) {
		clk, st, ns, q, tp, r := setup(t)
		specialKey := "a\"b\\c\né😀<>&'; DROP TABLE x; --"
		id1, _ := st.AllocateIDs(ctx, 1)
		t1 := makeTask(id1, q, tp, clk.Now())
		t1.UniqueKey = &specialKey
		t1.KeyKeep = new(time.Second)
		if _, err := st.Enqueue(ctx, t1); err != nil {
			t.Fatalf("Enqueue specialKey: %v", err)
		}
		claimed, _ := st.Claim(ctx, spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: q, Share: 1, Cap: 1}}, Count: 1, Lease: 30 * time.Second, RunnerID: r})
		if ok, err := st.Ack(ctx, claimed[0].ID, claimed[0].Revision, false, false, nil); err != nil || !ok {
			t.Fatalf("Ack key-only: (%v, %v)", ok, err)
		}

		raw := readRawRow(t, db, ns, t1.ID)
		if raw.state != 7 {
			t.Fatalf("expected key-only state 7, got %d", raw.state)
		}
		if got, err := st.Task(ctx, t1.ID); err != nil || got != nil {
			t.Fatalf("key-only task should be invisible to Task: (%+v, %v)", got, err)
		}
		if got, err := st.TaskByKey(ctx, specialKey); err != nil || got != nil {
			t.Fatalf("key-only task should be invisible to TaskByKey: (%+v, %v)", got, err)
		}
		if holds, err := st.HoldsKey(ctx, t1.ID, specialKey); err != nil || !holds {
			t.Fatalf("HoldsKey = (%v, %v), want true", holds, err)
		}
		if out, err := st.Delete(ctx, t1.ID, raw.revision, nil); err != nil || out != spi.DeleteNotFound {
			t.Fatalf("Delete key-only = (%v, %v), want NOT_FOUND", out, err)
		}
		if out, err := st.Cancel(ctx, t1.ID, raw.revision, new("no"), nil); err != nil || out != spi.CancelNotFound {
			t.Fatalf("Cancel key-only = (%v, %v), want NOT_FOUND", out, err)
		}
		if out, err := st.Retry(ctx, t1.ID, raw.revision); err != nil || out != spi.RetryNotFound {
			t.Fatalf("Retry key-only = (%v, %v), want NOT_FOUND", out, err)
		}

		idDup, _ := st.AllocateIDs(ctx, 1)
		dup := makeTask(idDup, q, tp, clk.Now())
		dup.UniqueKey = &specialKey
		if out, err := st.Enqueue(ctx, dup); err != nil || out.Kind != spi.EnqueueDuplicateKey || out.ExistingID != t1.ID {
			t.Fatalf("dup enqueue = (%+v, %v)", out, err)
		}

		clk.Advance(1100 * time.Millisecond)
		if out, err := st.Enqueue(ctx, dup); err != nil || out.Kind != spi.EnqueueStored {
			t.Fatalf("enqueue after expiry = (%+v, %v)", out, err)
		}
		if n := queryScalarInt64(t, db, "SELECT count(*) FROM "+ns+"_task WHERE id = ?", t1.ID); n != 0 {
			t.Fatalf("expired key-only row not deleted, count=%d", n)
		}

		// Claim with 5000 known types.
		idUnk, _ := st.AllocateIDs(ctx, 1)
		unk := makeTask(idUnk, q, 9000, clk.Now())
		if _, err := st.Enqueue(ctx, unk); err != nil {
			t.Fatalf("Enqueue unknown type: %v", err)
		}
		types := make(map[int]struct{}, 5000)
		for i := 1; i <= 5000; i++ {
			types[i] = struct{}{}
		}
		gotClaimed, err := st.Claim(ctx, spi.ClaimRequest{
			Grants:       []spi.QueueGrant{{QueueID: q, Share: 10, Cap: 10}},
			Count:        10,
			Lease:        30 * time.Second,
			RunnerID:     r,
			KnownTypeIDs: types,
		})
		if err != nil || len(gotClaimed) != 1 || gotClaimed[0].ID != dup.ID {
			t.Fatalf("5000 known types claim = (%v, %v)", gotClaimed, err)
		}
	})
}

// --- SqliteSharedFileTest ports ---

func TestSharedFileAcrossTwoInstances(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "shared.db")
	dbA := openWALDB(t, path)
	dbB := openWALDB(t, path)
	clk := newClock(time.Date(2100, 6, 15, 12, 0, 0, 0, time.UTC))

	first := mustInitStore(t, dbA, "shared", clk)
	second := mustInitStore(t, dbB, "shared", clk)
	q, err := first.QueueID(ctx, "default")
	if err != nil {
		t.Fatalf("QueueID: %v", err)
	}
	tp, err := first.TypeID(ctx, "send-mail")
	if err != nil {
		t.Fatalf("TypeID: %v", err)
	}

	t.Run("two instances share 400 tasks without duplicates", func(t *testing.T) {
		const total = 400
		startID, err := first.AllocateIDs(ctx, total)
		if err != nil {
			t.Fatalf("AllocateIDs: %v", err)
		}
		tasks := make([]spi.TaskRecord, total)
		wantIDs := make([]int64, total)
		for i := range total {
			id := startID + int64(i)
			tasks[i] = makeTask(id, q, tp, clk.Now())
			wantIDs[i] = id
		}
		if _, err := first.EnqueueAll(ctx, tasks); err != nil {
			t.Fatalf("EnqueueAll: %v", err)
		}

		var mu sync.Mutex
		var claimedIDs []int64
		var claimErr error
		var wg sync.WaitGroup
		for si, st := range []*sqlite.Store{first, second} {
			for ci := range 4 {
				runnerID, err := st.AllocateRunnerID(ctx, fmt.Sprintf("claimer-%d-%d", si, ci), map[int]struct{}{q: {}}, map[int]struct{}{tp: {}})
				if err != nil {
					t.Fatalf("AllocateRunnerID: %v", err)
				}
				wg.Go(func() {
					for {
						batch, err := st.Claim(ctx, spi.ClaimRequest{
							Grants:   []spi.QueueGrant{{QueueID: q, Share: 5, Cap: 5}},
							Count:    5,
							Lease:    5 * time.Minute,
							RunnerID: runnerID,
						})
						if err != nil {
							mu.Lock()
							if claimErr == nil {
								claimErr = err
							}
							mu.Unlock()
							return
						}
						if len(batch) == 0 {
							return
						}
						mu.Lock()
						for _, rec := range batch {
							claimedIDs = append(claimedIDs, rec.ID)
						}
						mu.Unlock()
					}
				})
			}
		}
		wg.Wait()
		if claimErr != nil {
			t.Fatalf("concurrent Claim failed: %v", claimErr)
		}
		slices.Sort(claimedIDs)
		if !slices.Equal(claimedIDs, wantIDs) {
			t.Fatalf("claimed %d unique tasks, want %d", len(claimedIDs), total)
		}
	})

	t.Run("cross-instance fencing and expired lease reclaim", func(t *testing.T) {
		rA, _ := first.AllocateRunnerID(ctx, "a", map[int]struct{}{q: {}}, map[int]struct{}{tp: {}})
		rB, _ := second.AllocateRunnerID(ctx, "b", map[int]struct{}{q: {}}, map[int]struct{}{tp: {}})
		if rA == rB {
			t.Fatalf("expected distinct runner IDs, got %d", rA)
		}
		id, _ := first.AllocateIDs(ctx, 1)
		if _, err := first.Enqueue(ctx, makeTask(id, q, tp, clk.Now())); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		claimed, err := first.Claim(ctx, spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: q, Share: 1, Cap: 1}}, Count: 1, Lease: 5 * time.Minute, RunnerID: rA})
		if err != nil || len(claimed) != 1 {
			t.Fatalf("Claim: (%v, %v)", claimed, err)
		}
		c := claimed[0]
		if ok, err := second.Ack(ctx, c.ID, c.Revision+1, true, true, nil); err != nil || ok {
			t.Fatalf("stale Ack should return false, got (%v, %v)", ok, err)
		}

		clk.Advance(5*time.Minute + time.Second)
		expired, err := second.Reclaim(ctx, 500)
		if err != nil {
			t.Fatalf("Reclaim: %v", err)
		}
		found := false
		for _, e := range expired {
			if e.ID == c.ID {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected task %d in expired leases", c.ID)
		}
		out, err := second.FailExpired(ctx, c.ID, c.Revision, spi.FailureInfo{Attempt: 1, At: new(clk.Now())}, new(clk.Now()), true, nil)
		if err != nil || out != spi.FailRetried {
			t.Fatalf("FailExpired = (%v, %v), want RETRIED", out, err)
		}
		if ok, err := first.Ack(ctx, c.ID, c.Revision, true, true, nil); err != nil || ok {
			t.Fatalf("old owner Ack after FailExpired = (%v, %v), want false", ok, err)
		}
	})
}

// --- SqliteWriteQueueTest port ---

func TestWriteQueuePreventsSqliteBusyInProcess(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "writeq.db")
	initDB := openWALDB(t, path)
	mustInitStore(t, initDB, "queued", spi.SystemClock())

	// busy_timeout=1ms ensures any concurrent writer that bypassed writeMu would hit SQLITE_BUSY.
	db := openDB(t, path, "_pragma=journal_mode(WAL)", "_pragma=busy_timeout(1)")
	db.SetMaxOpenConns(8)
	st := mustNewStore(t, db, "queued")

	before, err := st.IDHighWaterMark(ctx)
	if err != nil {
		t.Fatalf("IDHighWaterMark: %v", err)
	}

	const writers = 8
	const writes = 200
	start := make(chan struct{})
	var failed atomic.Int64
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			<-start
			for range writes {
				if _, err := st.AllocateIDs(ctx, 1); err != nil {
					failed.Add(1)
				}
			}
		})
	}
	close(start)
	wg.Wait()

	if n := failed.Load(); n != 0 {
		t.Fatalf("writes failed on SQLite lock: %d", n)
	}
	after, err := st.IDHighWaterMark(ctx)
	if err != nil || after-before != writers*writes {
		t.Fatalf("high water delta = %d, want %d (err=%v)", after-before, writers*writes, err)
	}
}

// --- Additional FullStore coverage (lifecycle, paging, schedules, queues, fault connector) ---

func TestAdditionalFullStoreOperations(t *testing.T) {
	ctx := t.Context()
	db := openWALDB(t, filepath.Join(t.TempDir(), "ops.db"))
	clk := newClock(time.Date(2100, 6, 15, 12, 0, 0, 0, time.UTC))
	st := mustInitStore(t, db, "ops", clk)

	q1, _ := st.QueueID(ctx, "q1")
	q2, _ := st.QueueID(ctx, "q2")
	tp, _ := st.TypeID(ctx, "work")
	r, _ := st.AllocateRunnerID(ctx, "r1", map[int]struct{}{q1: {}, q2: {}}, map[int]struct{}{tp: {}})

	// PauseQueue & Queues & QueuedByType & multi-queue Tasks cursor paging.
	id1, _ := st.AllocateIDs(ctx, 3)
	t1 := makeTask(id1, q1, tp, clk.Now())
	t2 := makeTask(id1+1, q2, tp, clk.Now())
	t3 := makeTask(id1+2, q1, tp, clk.Now())
	if _, err := st.EnqueueAll(ctx, []spi.TaskRecord{t1, t2, t3}); err != nil {
		t.Fatalf("EnqueueAll: %v", err)
	}
	qbt, err := st.QueuedByType(ctx)
	if err != nil || qbt[q1][tp] != 2 || qbt[q2][tp] != 1 {
		t.Fatalf("QueuedByType = (%v, %v)", qbt, err)
	}
	page1, err := st.Tasks(ctx, spi.StateQueued, nil, nil, 2)
	if err != nil || len(page1.Items) != 2 || page1.Next == nil {
		t.Fatalf("Tasks page1 = (%+v, %v)", page1, err)
	}
	page2, err := st.Tasks(ctx, spi.StateQueued, nil, page1.Next, 2)
	if err != nil || len(page2.Items) != 1 || page2.Next != nil {
		t.Fatalf("Tasks page2 = (%+v, %v)", page2, err)
	}
	if _, err := st.Tasks(ctx, spi.StateQueued, nil, new("bad"), 2); !errors.Is(err, spi.ErrValidation) {
		t.Fatalf("expected ErrValidation for bad cursor, got %v", err)
	}

	if err := st.PauseQueue(ctx, q1, true); err != nil {
		t.Fatalf("PauseQueue: %v", err)
	}
	queues, err := st.Queues(ctx)
	if err != nil || len(queues) != 2 || !queues[0].Paused || queues[1].Paused {
		t.Fatalf("Queues = (%+v, %v)", queues, err)
	}

	// Claim skips paused q1 and claims from q2.
	claimed, err := st.Claim(ctx, spi.ClaimRequest{
		Grants:   []spi.QueueGrant{{QueueID: q1, Share: 2, Cap: 2}, {QueueID: q2, Share: 2, Cap: 2}},
		Count:    5,
		Lease:    time.Minute,
		RunnerID: r,
	})
	if err != nil || len(claimed) != 1 || claimed[0].ID != t2.ID {
		t.Fatalf("Claim with paused q1 = (%v, %v)", claimed, err)
	}
	c := claimed[0]

	// SaveSteps, Progress, Unclaim, Reschedule, FinishCancelled, Retry, Delete.
	steps := map[string]spi.StepResult{"step1": {At: clk.Now(), Result: new("ok")}}
	if ok, err := st.SaveSteps(ctx, c.ID, c.Revision, steps); err != nil || !ok {
		t.Fatalf("SaveSteps = (%v, %v)", ok, err)
	}
	if ok, err := st.Progress(ctx, c.ID, c.Revision, new("50%")); err != nil || !ok {
		t.Fatalf("Progress = (%v, %v)", ok, err)
	}
	rec, _ := st.Task(ctx, c.ID)
	if rec.Progress == nil || *rec.Progress != "50%" || rec.Steps["step1"].Result == nil || *rec.Steps["step1"].Result != "ok" {
		t.Fatalf("steps/progress not saved: %+v", rec)
	}
	if ok, err := st.Unclaim(ctx, c.ID, c.Revision); err != nil || !ok {
		t.Fatalf("Unclaim = (%v, %v)", ok, err)
	}
	claimed, _ = st.Claim(ctx, spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: q2, Share: 1, Cap: 1}}, Count: 1, Lease: time.Minute, RunnerID: r})
	c = claimed[0]
	if ok, err := st.Reschedule(ctx, c.ID, c.Revision, clk.Now().Add(time.Minute)); err != nil || !ok {
		t.Fatalf("Reschedule = (%v, %v)", ok, err)
	}
	clk.Advance(2 * time.Minute)
	if prom, err := st.Promote(ctx, 10); err != nil || prom.Moved != 1 {
		t.Fatalf("Promote = (%+v, %v)", prom, err)
	}
	claimed, _ = st.Claim(ctx, spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: q2, Share: 1, Cap: 1}}, Count: 1, Lease: time.Minute, RunnerID: r})
	c = claimed[0]
	if out, err := st.Cancel(ctx, c.ID, c.Revision, new("stop"), nil); err != nil || out != spi.CancelRequested {
		t.Fatalf("Cancel leased = (%v, %v)", out, err)
	}
	if ok, err := st.FinishCancelled(ctx, c.ID, c.Revision, new("stopped"), true, nil); err != nil || !ok {
		t.Fatalf("FinishCancelled = (%v, %v)", ok, err)
	}
	rec, _ = st.Task(ctx, c.ID)
	if rec.State != spi.StateCancelled || rec.CancelReason == nil || *rec.CancelReason != "stopped" {
		t.Fatalf("after FinishCancelled: %+v", rec)
	}
	if out, err := st.Retry(ctx, rec.ID, rec.Revision); err != nil || out != spi.RetryRetried {
		t.Fatalf("Retry = (%v, %v)", out, err)
	}
	rec, _ = st.Task(ctx, rec.ID)
	if out, err := st.Delete(ctx, rec.ID, rec.Revision, nil); err != nil || out != spi.DeleteDeleted {
		t.Fatalf("Delete = (%v, %v)", out, err)
	}

	// Expire and Purge with key-only transition.
	idExp, _ := st.AllocateIDs(ctx, 1)
	expTask := makeTask(idExp, q2, tp, clk.Now())
	expTask.StartBy = new(clk.Now().Add(5 * time.Second))
	expTask.UniqueKey = new("exp-key")
	expTask.KeyKeep = new(time.Hour)
	if _, err := st.Enqueue(ctx, expTask); err != nil {
		t.Fatalf("Enqueue expTask: %v", err)
	}
	clk.Advance(10 * time.Second)
	expired, err := st.Expire(ctx, 10)
	if err != nil || len(expired) != 1 || expired[0].ID != idExp {
		t.Fatalf("Expire = (%+v, %v)", expired, err)
	}
	clk.Advance(time.Minute)
	if purged, err := st.Purge(ctx, spi.StateExpired, 30*time.Second, 10); err != nil || purged != 1 {
		t.Fatalf("Purge = (%d, %v)", purged, err)
	}
	if holds, err := st.HoldsKey(ctx, idExp, "exp-key"); err != nil || !holds {
		t.Fatalf("expected purged expired task to remain key-only, HoldsKey=(%v, %v)", holds, err)
	}
	clk.Advance(2 * time.Hour)
	if rel, err := st.ReleaseKeys(ctx, 10); err != nil || rel != 1 {
		t.Fatalf("ReleaseKeys = (%d, %v)", rel, err)
	}

	// Schedule controls: Schedules, UpcomingSchedules, PauseSchedule, ResumeSchedule, TriggerSchedule, SetNextFire, DeleteSchedule.
	fire1 := clk.Now().Add(time.Minute)
	def := spi.StoredSchedule{ScheduleID: "s1", TypeID: tp, PayloadVersion: 1, QueueID: q1, FixedDelay: new(time.Minute), MaxAttempts: 1}
	if _, err := st.PutSchedule(ctx, def, fire1, clk.Now()); err != nil {
		t.Fatalf("PutSchedule: %v", err)
	}
	entry, err := st.Schedule(ctx, "s1")
	if err != nil || entry == nil {
		t.Fatalf("Schedule: (%+v, %v)", entry, err)
	}
	if list, err := st.Schedules(ctx, nil, 10); err != nil || len(list) != 1 {
		t.Fatalf("Schedules: (%+v, %v)", list, err)
	}
	if up, err := st.UpcomingSchedules(ctx, 10); err != nil || len(up) != 1 {
		t.Fatalf("UpcomingSchedules: (%+v, %v)", up, err)
	}
	rev := entry.Definition.Revision
	if out, err := st.PauseSchedule(ctx, "s1", &rev); err != nil || out != spi.ScheduleApplied {
		t.Fatalf("PauseSchedule: (%v, %v)", out, err)
	}
	fire2 := clk.Now().Add(2 * time.Minute)
	if out, err := st.ResumeSchedule(ctx, "s1", &rev, &fire2); err != nil || out != spi.ScheduleApplied {
		t.Fatalf("ResumeSchedule: (%v, %v)", out, err)
	}
	entry, _ = st.Schedule(ctx, "s1")
	rev = entry.Definition.Revision
	fire3 := clk.Now().Add(3 * time.Minute)
	if ok, err := st.SetNextFire(ctx, "s1", rev, fire2, fire3); err != nil || !ok {
		t.Fatalf("SetNextFire: (%v, %v)", ok, err)
	}
	fire4 := clk.Now().Add(4 * time.Minute)
	if out, err := st.TriggerSchedule(ctx, "s1", &rev, fire4); err != nil || out != spi.ScheduleApplied {
		t.Fatalf("TriggerSchedule: (%v, %v)", out, err)
	}
	entry, _ = st.Schedule(ctx, "s1")
	rev = entry.Definition.Revision
	if out, err := st.DeleteSchedule(ctx, "s1", &rev); err != nil || out != spi.ScheduleApplied {
		t.Fatalf("DeleteSchedule: (%v, %v)", out, err)
	}
	if entry, err := st.Schedule(ctx, "s1"); err != nil || entry != nil {
		t.Fatalf("expected nil after DeleteSchedule, got (%+v, %v)", entry, err)
	}

	// AckAll.
	if err := st.PauseQueue(ctx, q1, false); err != nil {
		t.Fatalf("unpause q1: %v", err)
	}
	claimed, _ = st.Claim(ctx, spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: q1, Share: 5, Cap: 5}}, Count: 5, Lease: time.Minute, RunnerID: r})
	if len(claimed) != 2 {
		t.Fatalf("expected 2 claimed from q1, got %d", len(claimed))
	}
	refs := []spi.LeaseRef{
		{ID: claimed[0].ID, Revision: claimed[0].Revision},
		{ID: claimed[0].ID, Revision: claimed[0].Revision},
		{ID: claimed[1].ID, Revision: claimed[1].Revision},
	}
	acks, err := st.AckAll(ctx, refs, false, false)
	if err != nil || !slices.Equal(acks, []bool{true, false, true}) {
		t.Fatalf("AckAll = (%v, %v), want [true false true]", acks, err)
	}
}

func TestFaultConnectorCutsAndRecovers(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "fault.db")
	plainDB := openWALDB(t, path)
	clk := newClock(time.Date(2100, 6, 15, 12, 0, 0, 0, time.UTC))
	plain := mustInitStore(t, plainDB, "fault", clk)

	plan := &FaultPlan{}
	faultDB := sql.OpenDB(NewFaultConnector(dsn(path, "_pragma=journal_mode(WAL)", "_pragma=busy_timeout(5000)"), plan))
	defer faultDB.Close()
	faulty := mustNewStore(t, faultDB, "fault", sqlite.WithClock(clk))

	// Count fault points for AllocateIDs (BEGIN IMMEDIATE, UPDATE RETURNING, COMMIT = 3).
	plan.Count()
	if _, err := faulty.AllocateIDs(ctx, 1); err != nil {
		t.Fatalf("AllocateIDs count: %v", err)
	}
	plan.Disarm()
	if plan.Reached() < 3 {
		t.Fatalf("expected >= 3 fault points, got %d", plan.Reached())
	}

	// Cut BEFORE COMMIT: transaction must roll back and counter must not advance.
	before, _ := plain.IDHighWaterMark(ctx)
	plan.CutAt(plan.Reached(), CutBefore)
	_, err := faulty.AllocateIDs(ctx, 1)
	plan.Disarm()
	if !errors.Is(err, spi.ErrStore) || !plan.Fired() {
		t.Fatalf("expected StoreError with fired=true, got (%v, fired=%v)", err, plan.Fired())
	}
	if after, _ := plain.IDHighWaterMark(ctx); after != before {
		t.Fatalf("counter advanced despite cut before commit: %d -> %d", before, after)
	}

	// Cut AFTER COMMIT: commit succeeded before cut, so counter advanced AND caller got error.
	plan.CutAt(3, CutAfter)
	_, err = faulty.AllocateIDs(ctx, 1)
	plan.Disarm()
	if !errors.Is(err, spi.ErrStore) || !plan.Fired() {
		t.Fatalf("expected StoreError with fired=true, got (%v, fired=%v)", err, plan.Fired())
	}
	if after, _ := plain.IDHighWaterMark(ctx); after != before+1 {
		t.Fatalf("expected counter to advance on cut after commit: %d -> %d", before, after)
	}

	// Pool recovers cleanly after aborted connections.
	next, err := faulty.AllocateIDs(ctx, 1)
	if err != nil || next != before+1 {
		t.Fatalf("AllocateIDs after recovery = (%d, %v), want %d", next, err, before+1)
	}
}
