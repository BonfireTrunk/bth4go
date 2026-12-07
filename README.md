# Background Task Handler for Go (bth4go)

A Go port of [bth4j](https://github.com/BonfireTrunk/bth4j), the Java library for background tasks with
at-least-once delivery. Tasks live in a store, several instances share the work through that store, and every
state change is one atomic transition guarded by a revision, so a runner that lost its task cannot change it.

## Status

The port has not started yet. Nothing here is usable.

## Module and package

| What | Name |
|---|---|
| Module | `github.com/BonfireTrunk/bth4go` |
| Package | `bth` |

The package name differs from the last part of the import path, so code imports the module and calls it as `bth`:

```go
import "github.com/BonfireTrunk/bth4go"

// used as bth.Xxx
```
