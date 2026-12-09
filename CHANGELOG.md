# Changelog

Every release has one section here, titled `## [X.Y.Z] - YYYY-MM-DD`. The
release workflow publishes that section as the release notes and refuses a
release without it.

## [0.1.0] - 2026-12-09

- Initial Go 1.27 port of `bth4j` 5.0.2, schema- and wire-compatible across
  SQLite (schema v2), PostgreSQL (schema v4), Redis/Valkey (schema v8),
  `/api/v1` admin HTTP and OpenTelemetry metrics.
- Core runtime and SPI (`bth`, `spi`, `internal/*`): `TaskClient`,
  `BackgroundRunner`, `ProcessorRegistry`, generic `TaskType[T]` and durable
  `Step[R]`, functional `Enqueue`/`Request` options, `FixedExecutor` and
  `AdaptiveExecutor`, batched task acknowledgements, weighted/capped `QueuePolicy`, exponential
  and named `RetryPolicy`, 5-field DST-aware Unix cron and fixed-delay
  schedules with portable `ZoneId` parsing, and `AdminOps`.
- Stores: `sqlite` (`database/sql`, zero runtime driver lock-in, `EnqueueTx`),
  `postgres` (`pgx/v5`, advisory-lock `Init`, `FOR UPDATE SKIP LOCKED` claims,
  `EnqueueTx`), and `redis` (`go-redis/v9`, 37 Lua scripts including atomic
  `PAUSE_QUEUE`, damaged schedule and runner hash isolation, non-numeric key
  holder handling).
- Test doubles and contract suites (`bthtest`, `storetest`): `InMemoryStore`,
  `MutableClock`, `StoreContract`, `RunnerContract`, `FaultContract` and
  `RunnerFaultContract`.
- Admin HTTP and dashboard (`adminhttp`, `dashboard`): `/api/v1` server on
  `net/http` with salted SHA3-384 session and bearer authentication,
  `X-CSRF-Token`, `Content-Type: application/json` request body enforcement
  (`415`), `Sec-Fetch-Site` cross-site sign-in checks (`403`), dual
  IP/username login throttling, per-phase `WithClientTimeout` (10s default)
  and `WithMaxConcurrentRequests` (64 default), `Referrer-Policy: no-referrer`,
  and embedded static Vue 3 operator dashboard (`dashboard.FS()`).
- OpenTelemetry metrics (`otel`, package `bthotel`): `TaskObserver` counters
  and histograms plus `BindRunner` and TTL-cached `BindAdmin` gauges.
