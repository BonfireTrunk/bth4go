# bth4go Feature Index

Features ported from `bth4j` v5.0.2.

| Area | Package | Status | Key Capabilities |
|---|---|---|---|
| Core runtime & client | `bth` (root) | Implemented & tested | `TaskClient`, `BackgroundRunner`, `ProcessorRegistry`, `TaskType[T]`, `TaskRequest`, `TaskContext`, durable `Step[R]`, `Progress`, `Cancel`/`WithCancelContext`, `FixedExecutor` & `AdaptiveExecutor`, `AckBatcher`, `QueuePolicy` (weighted/capped), `RetryPolicy` (exponential/jitter/named), cron & fixed-delay recurring schedules, misfire policies, `AdminOps`, `Health`/`Issues`, dual-context graceful `Stop`/`Drain` |
| Store SPI & codecs | `spi` | Implemented & tested | `FullStore`, `TaskRecord`, `ScheduleRecord`, `ScheduleEffect`, JSON codecs for headers/steps/failures, strict argument validation, typed errors (`ErrValidation`, `ErrConfiguration`, `ErrStore`, `ErrIDReused`, `ErrData`, `UnreadableTaskError`, `ErrIllegalState`) |
| Cron engine | `internal/cron` | Implemented & tested | Pure-Go 5-field Unix cron parser, 256-entry LRU cache, IANA timezone DST gap/overlap handling via `time.Time.ZoneBounds` |
| In-memory test double | `bthtest` | Implemented & tested | `InMemoryStore` implementing `spi.FullStore`, `MutableClock`, passes all 4 contract suites |
| Contract & fault suites | `storetest` | Implemented & tested | `RunStoreContract`, `RunRunnerContract`, `RunFaultContract`, `RunRunnerFaultContract`, `FaultyStore`, `FaultPlan` |
| SQLite store | `sqlite` | Implemented & tested | Schema v2, `STRICT` tables, `database/sql` (zero prod driver deps), `writeMu` + pinned `*sql.Conn` `BEGIN IMMEDIATE`, `EnqueueTx`, passes unit + all 4 contracts + real SQLite fault driver cuts |
| PostgreSQL store | `postgres` | Implemented & tested | Schema v4, `pgx/v5`, `DB` interface, advisory-lock `Init`, `unnest` batch enqueue, `FOR UPDATE SKIP LOCKED` 2-pass claim, `EnqueueTx`, unit tests + `//go:build integration` contract/fault suite |
| Redis / Valkey store | `redis` | Implemented & tested | Schema v8, `go-redis/v9`, 37 verbatim Lua scripts (including `PAUSE_QUEUE`), damaged schedule/runner hash isolation, non-numeric key holder handling, `EVALSHA`/`NOSCRIPT` fallback, `HPEXPIREAT` & `noeviction` checks, unit tests + loopback `FaultyRedisProxy` + `//go:build integration` contract/fault suite |
| Admin HTTP API | `adminhttp` | Implemented & tested | Zero external deps, `/api/v1` endpoints, salted SHA3-384 + constant-time auth, `bth4j_session` cookie + `X-CSRF-Token`, `415 Content-Type: application/json` request body check, `Sec-Fetch-Site` sign-in check (`403`), `WithClientTimeout` & `WithMaxConcurrentRequests`, dual IP/user `LoginThrottle`, right-to-left `X-Forwarded-For`, `os.OpenRoot` & `fs.FS` static serving with `ETag`/`304`, security headers |
| Operator dashboard | `dashboard` | Reused as-is | Static Vue 3 ES-module UI copied from `bth4j` + `dashboard.FS()` via `//go:embed` |
| OpenTelemetry metrics | `otel` (`bthotel`) | Implemented & tested | `TaskObserver` counters/histograms (`bth4j.*`), `BindRunner` in-memory gauges, `BindAdmin` TTL-cached store gauges |
