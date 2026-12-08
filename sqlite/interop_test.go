package sqlite_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"regexp"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"github.com/BonfireTrunk/bth4go/bthtest"
	"github.com/BonfireTrunk/bth4go/sqlite"
)

// TestJavaToGoAndBackStoreSwap seeds raw SQLite schema v2 rows exactly as bth4j v5.0.1
// writes them, runs bth4go's BackgroundRunner against that store, and verifies that every
// row written back by Go satisfies bth4j v5.0.1's reader expectations.
func TestJavaToGoAndBackStoreSwap(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "interop.db")
	dsn := "file:" + path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	now := time.Date(2026, 6, 15, 10, 0, 0, 100_000_000, time.UTC)
	clk := bthtest.NewMutableClock(now)

	store, err := sqlite.NewStore(db, "app", sqlite.WithClock(clk))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}

	// Seed rows directly in bth4j v5.0.1 SQLite schema v2 wire format.
	nowMs := now.UnixMilli()
	pastMs := now.Add(-2 * time.Minute).UnixMilli()
	futureMs := now.Add(time.Hour).UnixMilli()
	parkedMs := now.Add(365 * 100 * 24 * time.Hour).UnixMilli()

	seedSQL := []struct {
		query string
		args  []any
	}{
		// Registries and sequences advanced past Java's seeded IDs.
		{"INSERT INTO app_queue (id, name, paused) VALUES (1, 'general', 0)", nil},
		{"INSERT INTO app_type (id, name) VALUES (1, 'order-fulfill'), (2, 'java-cron'), (3, 'java-fixed-delay')", nil},
		{"UPDATE app_meta SET value = 200 WHERE key = 'next_task_id'", nil},
		{"UPDATE app_meta SET value = 10 WHERE key = 'next_queue_id'", nil},
		{"UPDATE app_meta SET value = 10 WHERE key = 'next_type_id'", nil},
		{"UPDATE app_meta SET value = 10 WHERE key = 'next_schedule_rev'", nil},
		// 1. Queued JSON task enqueued by bth4j.
		{
			`INSERT INTO app_task (
				id, revision, queue_id, type_id, payload_version, state, attempts, max_attempts,
				created, due, state_changed, data, headers
			) VALUES (100, 0, 1, 1, 1, 0, 0, 3, ?, ?, ?, ?, ?)`,
			[]any{pastMs, pastMs, pastMs, `{"orderId":42,"customer":"alice"}`, `{"origin":"java"}`},
		},
		// 2. Expired leased task mid-flight from Java with completed step "charge" and a Java failure entry.
		{
			`INSERT INTO app_task (
				id, revision, queue_id, type_id, payload_version, state, attempts, max_attempts,
				created, due, state_changed, data, worker_id, lease_until, claimed_at, steps, failures
			) VALUES (101, 2, 1, 1, 1, 2, 1, 3, ?, ?, ?, ?, 99, ?, ?, ?, ?)`,
			[]any{
				pastMs, pastMs, pastMs,
				`{"orderId":77,"customer":"bob"}`,
				pastMs, pastMs,
				`{"charge":{"at":"2026-06-15T09:58:00.100Z","result":"{\"tx\":\"jv-99\"}"}}`,
				`[{"attempt":1,"at":"2026-06-15T09:57:00Z","type":"java.io.IOException","message":"timeout"}]`,
			},
		},
		// 3. Key-only retention row (state = 7) left behind after a Java task was purged while its keep window remained open.
		{
			`INSERT INTO app_task (
				id, revision, queue_id, type_id, payload_version, state, attempts, max_attempts,
				created, due, state_changed, unique_key, key_keep_ms, key_until
			) VALUES (102, 3, 1, 1, 1, 7, 1, 1, ?, ?, ?, 'dedup-java', 3600000, ?)`,
			[]any{pastMs, pastMs, pastMs, futureMs},
		},
		// 4. Two due cron schedules using java.time.ZoneId offset forms ("Z" from ZoneOffset.UTC and "+05:30").
		{
			`INSERT INTO app_schedule (
				id, type_id, payload_version, queue_id, cron, zone, misfire, catch_up_max,
				fixed_delay_ms, overlap_skip, data, max_attempts, max_run_ms, paused, rev, occurrence_id, next_fire, triggered
			) VALUES
				('cron-z', 2, 1, 1, '*/5 * * * *', 'Z', 'FIRE_ONCE_NOW', NULL, NULL, 0, NULL, 3, NULL, 0, 1, NULL, ?, 0),
				('cron-ist', 2, 1, 1, '*/5 * * * *', '+05:30', 'FIRE_ONCE_NOW', NULL, NULL, 0, NULL, 3, NULL, 0, 1, NULL, ?, 0)`,
			[]any{nowMs, nowMs},
		},
		// 5. Parked fixed-delay schedule + its in-flight occurrence created by Java (bth4j.fixed-delay header + sched: key).
		{
			`INSERT INTO app_schedule (
				id, type_id, payload_version, queue_id, cron, zone, misfire, catch_up_max,
				fixed_delay_ms, overlap_skip, data, max_attempts, max_run_ms, paused, rev, occurrence_id, next_fire, triggered
			) VALUES ('fd-java', 3, 1, 1, NULL, NULL, 'FIRE_ONCE_NOW', NULL, 5000, 0, NULL, 3, NULL, 0, 2, 103, ?, 0)`,
			[]any{parkedMs},
		},
		{
			`INSERT INTO app_task (
				id, revision, queue_id, type_id, payload_version, state, attempts, max_attempts,
				created, due, state_changed, headers, unique_key, schedule_id
			) VALUES (103, 0, 1, 3, 1, 0, 0, 3, ?, ?, ?, '{"bth4j.fixed-delay":"PT5S"}', 'sched:fd-java', 'fd-java')`,
			[]any{nowMs, nowMs, nowMs},
		},
	}
	for _, stmt := range seedSQL {
		if _, err := db.ExecContext(ctx, stmt.query, stmt.args...); err != nil {
			t.Fatalf("seed %q: %v", stmt.query, err)
		}
	}

	type orderPayload struct {
		OrderID  int    `json:"orderId"`
		Customer string `json:"customer"`
	}
	type chargeReceipt struct {
		Tx string `json:"tx"`
	}

	orderType := bth.MustTaskType[orderPayload]("order-fulfill")
	cronType := bth.MustVoidTaskType("java-cron")
	fixedDelayType := bth.MustVoidTaskType("java-fixed-delay")

	var chargeCalls, shipCalls, cronRuns, fixedDelayRuns atomic.Int32
	var replayedTx atomic.Value

	reg := bth.NewProcessorRegistry()
	bth.MustRegister(reg, orderType, func(ctx context.Context, tc *bth.TaskContext, p orderPayload) error {
		receipt, err := bth.Step(ctx, tc, "charge", func(context.Context) (chargeReceipt, error) {
			chargeCalls.Add(1)
			return chargeReceipt{Tx: "go-new"}, nil
		})
		if err != nil {
			return err
		}
		if p.OrderID == 77 {
			replayedTx.Store(receipt.Tx)
		}
		return tc.StepRun(ctx, "ship", func(context.Context) error {
			shipCalls.Add(1)
			return nil
		})
	})
	bth.MustRegisterVoid(reg, cronType, func(ctx context.Context, tc *bth.TaskContext) error {
		cronRuns.Add(1)
		return nil
	})
	bth.MustRegisterVoid(reg, fixedDelayType, func(ctx context.Context, tc *bth.TaskContext) error {
		fixedDelayRuns.Add(1)
		return nil
	})

	runner, err := bth.NewRunner(ctx, store,
		bth.WithRegistry(reg),
		bth.WithClock(clk),
		bth.WithConcurrency(bth.MustFixedConcurrency(4)),
		bth.WithRetryPolicy(mustFixedDelay(t, 0)),
		bth.WithIdlePollInterval(25*time.Millisecond),
		bth.WithMaintenanceCheckInterval(time.Second),
		bth.WithScheduledTaskCheckInterval(50*time.Millisecond),
		bth.WithScheduleCheckInterval(150*time.Millisecond),
		bth.WithKeepSucceededPayload(true),
		bth.WithShutdownTimeout(3*time.Second),
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer runner.Stop(context.Background())

	// Enqueuing a Go task with Java's state=7 unique key must deduplicate against row 102.
	dup, err := bth.Enqueue(ctx, runner.Client(), orderType, orderPayload{OrderID: 99, Customer: "carol"},
		bth.WithUniqueKey("dedup-java"),
	)
	if err != nil || !dup.Duplicate || dup.ID != 102 {
		t.Fatalf("dedup against Java state=7 row = (%+v, %v), want Duplicate=true ID=102", dup, err)
	}

	// Wait for all Java-seeded tasks (100, reclaimed 101, 103) and both Java cron schedules ("Z", "+05:30") to execute.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		v100, _ := runner.Admin().Task(ctx, 100)
		v101, _ := runner.Admin().Task(ctx, 101)
		v103, _ := runner.Admin().Task(ctx, 103)
		if v100 != nil && v100.State() == bth.StateSucceeded &&
			v101 != nil && v101.State() == bth.StateSucceeded &&
			v103 != nil && v103.State() == bth.StateSucceeded &&
			cronRuns.Load() >= 2 && fixedDelayRuns.Load() == 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Verify Java step checkpoint on task 101 was replayed without re-running "charge".
	if got := replayedTx.Load(); got != "jv-99" {
		t.Fatalf("task 101 replayed tx = %v, want jv-99", got)
	}
	if chargeCalls.Load() != 1 {
		t.Fatalf("chargeCalls = %d, want 1 (only task 100 should run charge; task 101 must replay Java step)", chargeCalls.Load())
	}
	if shipCalls.Load() != 2 {
		t.Fatalf("shipCalls = %d, want 2", shipCalls.Load())
	}
	if cronRuns.Load() < 2 {
		t.Fatalf("cronRuns = %d, want >= 2 (Java 'Z' and '+05:30' schedules)", cronRuns.Load())
	}
	for _, issue := range runner.Issues() {
		if issue.Kind == bth.IssueScheduleBroken {
			t.Fatalf("unexpected SCHEDULE_BROKEN issue on Java schedules: %+v", issue)
		}
	}

	// Verify Java's fixed-delay schedule was atomically re-armed to now + 5s when task 103 succeeded.
	var rearmedNext int64
	var rearmedPaused int
	if err := db.QueryRowContext(ctx, "SELECT next_fire, paused FROM app_schedule WHERE id = 'fd-java'").Scan(&rearmedNext, &rearmedPaused); err != nil {
		t.Fatalf("query fd-java: %v", err)
	}
	if rearmedPaused != 0 || rearmedNext != now.Add(5*time.Second).UnixMilli() {
		t.Fatalf("fd-java after Go completion: next_fire=%d paused=%d, want next_fire=%d paused=0",
			rearmedNext, rearmedPaused, now.Add(5*time.Second).UnixMilli())
	}

	// Verify Go-written rows satisfy bth4j v5.0.1 wire formats for swapping back to Java.
	var stepsJSON string
	if err := db.QueryRowContext(ctx, "SELECT steps FROM app_task WHERE id = 101").Scan(&stepsJSON); err != nil {
		t.Fatalf("query task 101 steps: %v", err)
	}
	var parsedSteps map[string]map[string]any
	if err := json.Unmarshal([]byte(stepsJSON), &parsedSteps); err != nil {
		t.Fatalf("invalid steps JSON %q: %v", stepsJSON, err)
	}
	shipAt, ok := parsedSteps["ship"]["at"].(string)
	if !ok {
		t.Fatalf("missing ship.at in %q", stepsJSON)
	}
	// Java Instant.toString() uses 0, 3, 6, or 9 fractional digits.
	javaInstantRE := regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{3}|\.\d{6}|\.\d{9})?Z$`)
	if !javaInstantRE.MatchString(shipAt) {
		t.Fatalf("Go step timestamp %q does not match Java Instant.toString() 3-digit grouping", shipAt)
	}
	if _, hasResult := parsedSteps["ship"]["result"]; hasResult {
		t.Fatalf("void StepRun should omit 'result' field to match bth4j RecordJson: %q", stepsJSON)
	}

	// Verify cursor emitted by Go matches bth4j's "<epochMillis>:<id>" format.
	page, err := runner.Admin().Tasks(ctx, bth.StateSucceeded, nil, nil, 1)
	if err != nil || page.Next == nil {
		t.Fatalf("Admin.Tasks page = (%+v, %v), want non-nil Next cursor", page, err)
	}
	if !regexp.MustCompile(`^\d+:\d+$`).MatchString(*page.Next) {
		t.Fatalf("Go cursor %q does not match bth4j '<epochMillis>:<id>' format", *page.Next)
	}
}

func mustFixedDelay(t *testing.T, d time.Duration) bth.RetryPolicy {
	t.Helper()
	p, err := bth.FixedRetry(d)
	if err != nil {
		t.Fatalf("FixedRetry: %v", err)
	}
	return p
}
