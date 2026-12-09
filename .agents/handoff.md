# Handoff

- **Branch**: `release-1.0.0` (off `prime` at `bb57412`)
- **State**: The Go port is merged into `prime`. The first release is prepared as v1.0.0: `CHANGELOG.md` has the dated `## [1.0.0] - 2026-12-09` section, and `QuietResumeDrainStopAndHealth` in `storetest/runner_contract.go` runs on a single-slot runner so no in-flight claim races with `Quiet()`.
