# Handoff

- **Branch**: `feat/go-port`
- **State**: Full Go 1.27 port of `bth4j` v5.0.2 consolidated into a single root Go module (`github.com/BonfireTrunk/bth4go`) with `.github/workflows/{cla,build,release}.yml` and `CHANGELOG.md` (`## [Unreleased]`).
  - Core packages (`bth`, `spi`, `bthtest`, `storetest`, `adminhttp`, `dashboard`, `sqlite`, `internal/*`) have zero third-party runtime imports; adapter packages (`postgres`, `redis`, `otel`) import only their driver/API dependencies.
  - Includes 5.0.2 `adminhttp` hardening (`WithClientTimeout`, `WithMaxConcurrentRequests`, `415` JSON body rule, `Sec-Fetch-Site` sign-in rule, no HSTS) and `redis` 5.0.2 hardening (`PAUSE_QUEUE` Lua script, damaged schedule/runner hash isolation, `TaskByKey` non-numeric holder handling).
  - Ready for PR 1 (`feat/go-port` -> `prime`); after merge, PR 2 (`Release 0.1.0`) will date `CHANGELOG.md` on `prime`.
