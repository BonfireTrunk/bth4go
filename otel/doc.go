// Package bthotel exports OpenTelemetry metrics for bth4go runners and stores.
//
// By default every instrument uses the "bth4j" prefix (DefaultPrefix) and the
// same attribute keys as bth4j-micrometer so existing dashboards and alerts
// carry over unchanged. Use WithPrefix to override the prefix and
// WithAttributes to attach common attributes to every measurement.
//
// TaskObserver (created with NewTaskObserver) records event-driven instruments:
//   - <prefix>.tasks (Int64Counter): attributes type, queue, result, outcome
//   - <prefix>.task.duration (Float64Histogram, unit "s"): attributes type, queue
//   - <prefix>.deferred (Int64Counter): attributes type, queue
//   - <prefix>.schedule.fired (Int64Counter)
//   - <prefix>.purged (Int64Counter): attribute state
//
// BindRunner registers in-memory observable gauges for one BackgroundRunner:
//   - <prefix>.runner.running (Int64ObservableGauge)
//   - <prefix>.runner.abandoned (Int64ObservableGauge)
//   - <prefix>.runner.up (Int64ObservableGauge): 1 while RUNNING, otherwise 0
//   - <prefix>.runner.concurrency.limit (Int64ObservableGauge): observed when exposed
//
// BindAdmin registers store-backed observable gauges over AdminOps with TTL
// caching so frequent metric scrapes do not overload the store:
//   - <prefix>.tasks.state (Int64ObservableGauge): attributes state, queue
//   - <prefix>.runner.counts.age (Float64ObservableGauge, unit "s")
package bthotel
