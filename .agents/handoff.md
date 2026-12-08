# Handoff

- **Branch**: `feat/go-port`
- **State**: Full Go 1.27 port of `bth4j` v5.0.2 completed and verified across all 5 modules (`.`, `sqlite`, `postgres`, `redis`, `otel`), including 5.0.2 `adminhttp` hardening (`WithClientTimeout`, `WithMaxConcurrentRequests`, `415` JSON body rule, `Sec-Fetch-Site` sign-in rule, no HSTS) and `redis` 5.0.2 hardening (`PAUSE_QUEUE` Lua script, damaged schedule/runner hash isolation, `TaskByKey` non-numeric holder handling).
  - `gofmt -l`, `go vet ./...`, `go fix -diff ./...`, `go mod tidy`, and uncached `go test -race -count=1 ./...` pass across all 5 modules.
  - All 4 contract & fault suites (`StoreContract`, `RunnerContract`, `FaultContract`, `RunnerFaultContract`) pass under `-race` on `bthtest.InMemoryStore`, `sqlite.Store`, live Docker `postgres:19-alpine`, and live Docker `valkey/valkey:9.2.1-alpine`.
  - Fresh-context code & security review completed; all 6 `Important` findings and low-risk `Nit` items resolved and re-verified.
