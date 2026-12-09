# Go Port Differences from bth4j v5.0.2

`bth4go` is designed for **100% store and wire compatibility** with `bth4j` v5.0.2 so Go and Java
processes can share the same PostgreSQL, SQLite, or Redis/Valkey store and the same static operator
dashboard. Public APIs follow idiomatic Go 1.27 conventions rather than Java builder/exception patterns.

## Wire & Store Compatibility (Identical to bth4j v5.0.2)

- **SQLite** (`sqlite`): Schema v2 (`STRICT` tables, key-only state `7`, `busy_timeout >= 1000ms`, WAL mode, `BEGIN IMMEDIATE` serialized writes).
- **PostgreSQL** (`postgres`): Schema v4 (19 DDL statements, `timestamptz(3)`, `text COLLATE "C"` schedule IDs, `smallint[]` runner coverage, `FOR UPDATE SKIP LOCKED` 2-pass claim, `pg_advisory_xact_lock` init).
- **Redis / Valkey** (`redis`): Schema v8 (`{<namespace>}:*` hash-tagged keys, all 37 Lua scripts including `PAUSE_QUEUE`, damaged schedule/runner hash isolation, `HPEXPIREAT` & `maxmemory_policy == noeviction` checks).
- **Admin HTTP (`/api/v1`)**: `Content-Type: application/json` required on request bodies (`415`), `Sec-Fetch-Site` cross-site sign-in check (`403`), `WithClientTimeout` (10s default, per-phase via `http.ResponseController` without timing store calls) and `WithMaxConcurrentRequests` (64 default), `Referrer-Policy: no-referrer`, and no HSTS header (RFC 6797 port-scope safety).
- **JSON records & API**: Identical JSON field names for headers, durable steps, failure histories (capped at 20), RFC 3339 millisecond UTC timestamps, ISO-8601 `PT...` durations, and `/api/v1` endpoints.
- **Dashboard**: `dashboard/` is reused verbatim from `bth4j` and embedded via `dashboard.FS()`.
- **Metrics**: `bth4go/otel` defaults to the `bth4j` metric prefix and attribute keys (`type`, `queue`, `result`, `outcome`, `state`) so existing dashboards and alerts carry over directly.

## Idiomatic Go Differences

| Area | bth4j (Java) | bth4go (Go 1.27) |
|---|---|---|
| Context & cancellation | Blocking methods + thread interrupts | `ctx context.Context` first parameter on all I/O and processor functions |
| Error & signal handling | Checked/runtime exceptions (`RetryableException`, `UnrecoverableException`, `RescheduleException`, `TaskCancelledException`) | Explicit `error` return values and sentinel/typed signal helpers (`bth.Unrecoverable`, `bth.Reschedule`, `bth.ErrTaskCancelled`, `errors.Is`/`errors.As`) |
| Cooperative vs forced cancel | `TaskType.withInterruptOnCancel()` interrupts the worker thread | `TaskType.WithCancelContext()` cancels the processor's `context.Context` on cancel, `MaxRunTime` overrun, or lease loss (and discards late attempt outcome on lease-loss cancel) |
| Generics & registration | `TaskType<T>` with `Class<T>` / `TypeReference<T>` | Go generics: `bth.TaskType[T]`, `bth.Register[T](reg, tt, fn)`, `bth.RegisterVoid(reg, tt, fn)` |
| Configuration & enqueuing | Fluent builders (`BackgroundRunner.builder()`, `TaskRequest.of(...).build()`) | Functional options everywhere: `bth.NewRunner(ctx, store, ...)`, 1-line `bth.Enqueue(ctx, client, tt, payload, bth.WithDelay(...), bth.WithUniqueKey(...))`, and `bth.Request(...)` (fluent `NewRequest` builder remains available when preferred) |
| Schedule zones | `java.time.ZoneId` (`ZoneOffset.UTC` `"Z"`, `"+05:30"`, `"Asia/Kolkata"`) | `WithZoneName("Asia/Kolkata")` / `WithZoneName("+05:30")` or `WithZone(loc)`. Reads all `java.time.ZoneId` offset forms (`"Z"`, `"+05:30"`, `"UTC+2"`, `"GMT-04:00"`, `"UT"`) and rejects non-portable `time.Local` / custom `FixedZone` labels before writing |
| JSON codec | Pluggable `JsonMapper` (Jackson / Gson) | Default `encoding/json` mapper (`bth.DefaultJSONMapper()`), overridable via `bth.JSONMapper` interface |
| Logging | SLF4J | `log/slog` (`*slog.Logger`, defaults to `slog.Default()`) |
| Metrics | `bth4j-micrometer` (Micrometer) | `github.com/BonfireTrunk/bth4go/otel` (`package bthotel`, OpenTelemetry Go `metric.Meter`) |
| SQLite driver | JDBC `DataSource` (e.g. `sqlite-jdbc`) | `database/sql` (`*sql.DB`) with zero production driver imports; tested with `modernc.org/sqlite` |
| Static dashboard serving | Filesystem directory only | Supports both `adminhttp.WithStaticFS(dashboard.FS())` and `adminhttp.WithStaticDir(dir)` (confined via `os.OpenRoot`) |
| Module layout | Maven multi-module POM | Single root module `github.com/BonfireTrunk/bth4go` with per-store/adapter packages (`sqlite`, `postgres`, `redis`, `otel`, `adminhttp`, `dashboard`, `bthtest`, `storetest`); Go links only imported packages |

## Swapping or Co-Running Java (`bth4j`) and Go (`bth4go`) on the Same Store

Because schemas, task state codes (`0..7`), JSON metadata (`headers`, `steps`, `failures`), fixed-delay
headers (`bth4j.fixed-delay`), overlap keys (`sched:<id>`), pagination cursors (`<epochMillis>:<id>`),
and schedule `zone` IDs match `bth4j` v5.0.2, you can migrate or run mixed Java + Go fleets against the
exact same SQLite, PostgreSQL, or Redis/Valkey namespace without migrating any rows. Keep these
application-level details aligned:

1. **Task type, queue, and named retry policy names**: Register the exact same string names (and `namespace`) on both Java and Go processes.
2. **Payload & step result JSON keys**: Match Go `json:"..."` struct tags to your Java record/POJO property names (for example `json:"orderId"`).
3. **Time zones on schedules**: Use IANA names (`"Asia/Kolkata"`, `"Europe/Berlin"`, `"UTC"`) or ISO offsets (`"Z"`, `"+05:30"`). Go rejects `time.Local` and custom `time.FixedZone` labels that Java's `ZoneId.of` cannot parse.
4. **Failure detail & error type names**: In `failures[].type`, Java writes Java class names (`java.io.IOException`) while Go writes Go package-qualified error type names; both stores and the dashboard treat `type` as an opaque string.
5. **Verified by test**: See [sqlite/interop_test.go](../sqlite/interop_test.go) for an end-to-end test that seeds raw `bth4j` v5.0.2 rows (including Java step checkpoints, `state = 7` key retention, `"Z"` / `"+05:30"` cron schedules, and `"bth4j.fixed-delay"` occurrences), runs `bth4go` over them, and validates Go's output against `bth4j` reader formats.
