# Background Task Handler for Go (bth4go)

A Go 1.27 port of [bth4j](https://github.com/BonfireTrunk/bth4j) (v5.0.2) — a background task library with
at-least-once delivery. Tasks live in a shared store, multiple runner instances share the work through that
store, and every state transition is atomic and guarded by a revision so a runner that lost its lease cannot
overwrite a task.

`bth4go` is wire- and schema-compatible with `bth4j` v5.0.2:

- **PostgreSQL** schema v4 (`pgx/v5`)
- **SQLite** schema v2 (`database/sql`, zero driver lock-in)
- **Redis / Valkey** schema v8 (`go-redis/v9`, 37 Lua scripts)
- **Admin HTTP `/api/v1`** JSON API and static Vue 3 operator dashboard (`dashboard/` reused as-is and embeddable via `dashboard.FS()`)
- **OpenTelemetry** metrics matching `bth4j-micrometer` names and attributes (`bth4j.*` default prefix)

## Package Layout

All packages live in the single root module `github.com/BonfireTrunk/bth4go`; Go only compiles and links the packages your application imports.

| Package | Import Path | External Deps | Purpose |
|---|---|---|---|
| Core (`package bth`) | `github.com/BonfireTrunk/bth4go` | None | Runner, client, admin ops, task types, executors, events |
| SPI (`package spi`) | `github.com/BonfireTrunk/bth4go/spi` | None | Store interfaces, records, JSON codecs, argument validation |
| Test helpers (`package bthtest`) | `github.com/BonfireTrunk/bth4go/bthtest` | None | `InMemoryStore` and `MutableClock` |
| Contracts (`package storetest`) | `github.com/BonfireTrunk/bth4go/storetest` | None | `StoreContract`, `RunnerContract`, `FaultContract`, `RunnerFaultContract` |
| Admin HTTP (`package adminhttp`) | `github.com/BonfireTrunk/bth4go/adminhttp` | None | `/api/v1` JSON API on `net/http` with auth, sessions, CSRF, throttling |
| Dashboard (`package dashboard`) | `github.com/BonfireTrunk/bth4go/dashboard` | None | Embedded static Vue 3 operator dashboard (`dashboard.FS()`) |
| SQLite store (`package sqlite`) | `github.com/BonfireTrunk/bth4go/sqlite` | `modernc.org/sqlite` (tests only) | `database/sql` SQLite store (schema v2) |
| Postgres store (`package postgres`) | `github.com/BonfireTrunk/bth4go/postgres` | `github.com/jackc/pgx/v5` | PostgreSQL store (schema v4) |
| Redis store (`package redis`) | `github.com/BonfireTrunk/bth4go/redis` | `github.com/redis/go-redis/v9` | Redis / Valkey store (schema v8) |
| OpenTelemetry (`package bthotel`) | `github.com/BonfireTrunk/bth4go/otel` | `go.opentelemetry.io/otel` | Task observer counters/histograms and runner/admin gauges |

The root module package name is `bth` (distinct from the repo suffix `bth4go`):

```go
import "github.com/BonfireTrunk/bth4go"

// used as bth.NewRunner, bth.NewClient, bth.TaskType, ...
```

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"github.com/BonfireTrunk/bth4go/bthtest"
)

type EmailPayload struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
}

func main() {
	ctx := context.Background()
	store := bthtest.NewInMemoryStore()
	if err := store.Init(ctx); err != nil {
		log.Fatal(err)
	}

	sendEmail := bth.MustTaskType[EmailPayload]("send-email")

	reg := bth.NewProcessorRegistry()
	bth.MustRegister(reg, sendEmail, func(ctx context.Context, tc *bth.TaskContext, p EmailPayload) error {
		fmt.Printf("sending %q to %s (attempt %d)\n", p.Subject, p.To, tc.AttemptNumber())
		return nil
	})

	runner, err := bth.NewRunner(ctx, store,
		bth.WithRegistry(reg),
		bth.WithConcurrency(bth.MustFixedConcurrency(4)),
	)
	if err != nil {
		log.Fatal(err)
	}
	if err := runner.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer runner.Stop(context.Background())

	if _, err := bth.Enqueue(ctx, runner.Client(), sendEmail, EmailPayload{
		To:      "ops@example.com",
		Subject: "Hello from bth4go",
	}, bth.WithUniqueKey("welcome-ops")); err != nil {
		log.Fatal(err)
	}

	runner.Drain(ctx, 5*time.Second)
}
```

## Admin HTTP & Embedded Dashboard

```go
srv, err := adminhttp.NewServer(runner.Admin(),
	adminhttp.WithAddr("127.0.0.1:8787"),
	adminhttp.WithUser("admin", "replace-me", adminhttp.RoleAdmin),
	adminhttp.WithStaticFS(dashboard.FS()),
)
if err != nil {
	log.Fatal(err)
}
if err := srv.Start(ctx); err != nil {
	log.Fatal(err)
}
defer srv.Close()
```

You can also mount `srv.Handler()` onto an existing `http.ServeMux` or `http.Server`.

## OpenTelemetry Metrics

```go
obs, err := bthotel.NewTaskObserver(meter)
if err != nil {
	log.Fatal(err)
}
// Pass bth.WithObserver(obs) to bth.NewRunner, then register gauges:
runnerReg, err := bthotel.BindRunner(meter, runner)
adminReg, err := bthotel.BindAdmin(meter, runner.Admin())
```

## Documentation

- [docs/go-differences.md](docs/go-differences.md) — Wire compatibility and Go-specific API differences from `bth4j` v5.0.2.
- [docs/requirements/README.md](docs/requirements/README.md) — Feature index across core, stores, admin HTTP, dashboard, and metrics.

## Verification

Run quality gates from the repository root:

```bash
gofmt -l .
go vet ./...
go fix -diff ./...
go test -race -timeout=5m ./...
```

Integration suites against live PostgreSQL (`BTH_POSTGRES_URL`) and Redis/Valkey (`BTH_REDIS_ADDR`):

```bash
BTH_POSTGRES_URL="postgres://..." BTH_REDIS_ADDR="127.0.0.1:6379" \
  go test -race -tags=integration -timeout=10m ./postgres ./redis
```

## License

MPL-2.0 — see [LICENSE](LICENSE).
