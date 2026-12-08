# bth4go Agent Guide

## Layout
- Root module `github.com/BonfireTrunk/bth4go` (`go 1.27.0`), package `bth`, zero external dependencies.
  - `/` (`package bth`): core runner, client, admin ops, task types, executors, events, views.
  - `/spi`: store SPI interfaces, records, JSON codecs, argument validation, shared leaf enums/types.
  - `/bthtest`: `InMemoryStore` and `MutableClock`.
  - `/storetest`: `StoreContract`, `RunnerContract`, `FaultContract`, `RunnerFaultContract`.
  - `/adminhttp`: JSON admin API over `AdminOps` on `net/http` with auth, sessions, CSRF, throttling, static serving.
  - `/dashboard`: static Vue 3 operator dashboard (zero build step) plus `embed.go`.
  - `/internal/*`: shared internal packages (`btherr`, `storedtext`, `timeutil`, `jsonutil`, `cron`).
- Nested sub-modules (each with `replace github.com/BonfireTrunk/bth4go => ..` until first release tag):
  - `/sqlite`: `database/sql` SQLite store (schema v2), tested with `modernc.org/sqlite`.
  - `/postgres`: `pgx/v5` PostgreSQL store (schema v4).
  - `/redis`: `go-redis/v9` Redis/Valkey store (schema v8).
  - `/otel`: OpenTelemetry metrics observer and runner gauges.

## Dependency direction
`internal/*` -> `spi` -> `bth` -> `bthtest` / `storetest` / `adminhttp` / sub-modules.
Never introduce an import cycle between `spi` and `bth`. Never commit `go.work` or `go.work.sum`.

## Code and comment rules
- Follow idiomatic Go 1.27: explicit `if err != nil`, `ctx context.Context` first parameter on all I/O, no mutable package globals.
- Every exported identifier gets a Go doc comment starting with its name.
- Line/block comments explain *why*, invariants, or concurrency reasoning—never restate code or add section banners.
- Keep unit tests fast and deterministic with injected clocks; never bind test servers to `0.0.0.0` (always `127.0.0.1`).

## Quality gates
Run in each module (`.`, `./sqlite`, `./postgres`, `./redis`, `./otel`):
```bash
gofmt -l .
go vet ./...
go fix -diff ./...
go test -race -timeout=5m ./...
go mod tidy
```
Integration suites for `postgres` and `redis`:
```bash
go test -race -tags=integration -timeout=10m ./...
```
