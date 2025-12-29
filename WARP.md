# WARP.md

This file provides guidance to WARP (warp.dev) when working with code in this repository.

## Overview

This repository implements a high-performance Bitcask-style key–value storage engine in Go (`module github.com/aixiasang/bitcask`). It exposes:

- An embedded Go API (package `bitcask`)
- An HTTP REST server (`cmd/bitcask-server`, `http/server`)
- A Redis protocol–compatible server (`cmd/redis-server`, `redis/server`, `redis/*`)
- A simple HTTP/Redis CLI client (`cmd/bitcask-cli`, `http/client`)

Core engine concerns (storage, indexing, merge/compaction, options) live in the root package and `data/`, `index/`, `fio/`, and `utils/`.

Key usage examples and basic server invocation commands are documented in `README.md`; prefer to keep that file as the primary user-facing reference.

## Common Commands

All commands assume the repo root as the working directory.

### Dependencies and environment

- Go modules are used (`go.mod`). Make sure a recent Go toolchain matching `go.mod` is installed.
- No custom Makefile or task runner is present; use `go` subcommands directly.

### Build binaries

- Build HTTP server:
  - `go build -o bin/bitcask-server ./cmd/bitcask-server`
- Build Redis server:
  - `go build -o bin/redis-server ./cmd/redis-server`
- Build CLI client:
  - `go build -o bin/bitcask-cli ./cmd/bitcask-cli`

On Windows, the `-o` paths will produce `.exe` binaries when invoked via `go build` in PowerShell.

### Run servers (development)

These mirror the examples in `README.md`.

- HTTP server (Bitcask KV + HTTP + HTTP-Redis bridge):
  - `go run ./cmd/bitcask-server -dir ./data -http :8080`
- Redis protocol server:
  - `go run ./cmd/redis-server -dir ./redis-data -addr :6379`
- HTTP/Redis CLI (talks to HTTP server):
  - `go run ./cmd/bitcask-cli -server http://localhost:8080`

HTTP server exposes:

- Core KV endpoints under `/api/v1/kv/{key}`
- Key listing and stats under `/api/v1/keys` and `/api/v1/stat`
- Batch operations at `/api/v1/batch`
- Merge trigger at `/api/v1/merge`
- Redis-over-HTTP at `/api/v1/redis/`

Redis server supports a broad subset of Redis commands across Strings, Hashes, Lists, Sets, ZSets, and key/server commands. It is intended to work with `redis-cli`:

- Example: `redis-cli -p 6379` then run standard commands like `SET`, `GET`, `HSET`, `LPUSH`, `ZADD`, etc.

### Tests

Standard Go tooling is used; there is no custom test runner.

- Run all tests:
  - `go test ./...`
- Run tests for a specific package:
  - `go test ./data`
  - `go test ./index`
  - `go test ./redis/...`
- Run a single test (by regex on test name):
  - `go test ./... -run TestNameSubstring`
  - Example: `go test ./... -run TestDB_PutGet`
- Run benchmarks (there are `*_test.go` benchmarks such as `benchmark_test.go`):
  - `go test -bench=. -benchmem ./...`

### Linting and formatting

There is no dedicated lint configuration in this repo. Use standard Go tools:

- Format all Go files:
  - `gofmt -w .`
- Optionally run `go vet` for basic static checks:
  - `go vet ./...`

## High-Level Architecture

### Core storage engine (`bitcask` root package)

- `db.go`: Main `DB` type and public API for basic KV operations (`Open`, `Put`, `Get`, `Delete`, `ListKeys`, `Fold`, metrics and cache/bloom stats, merge state access). It:
  - Manages active vs. older data files (`data.DataFile`)
  - Maintains an in-memory index (`index.Indexer`) of key → position
  - Tracks reclaimable space and coordinates compaction/merge
  - Integrates optional LRU cache, Bloom filter, and metrics collector
- `options.go`: Configuration types and defaults:
  - `Options` for engine-level settings (data dir, file size, sync behavior, index type, IO type, cache/bloom/metrics toggles)
  - `IteratorOptions`, `WriteBatchOptions`, `MergeOptions`
  - Validation helpers and fluent `WithXxx` option builders
- `merge.go`: Compaction/merge subsystem:
  - Implements merge strategies (`MergeStrategyRatio`, `MergeStrategyFileCount`, `MergeStrategyManual`)
  - Performs on-disk merge into a separate `-merge` directory and atomically swaps in compacted files
  - Maintains `MergeState` with progress and statistics and supports background periodic merge via `BackgroundMerge`
- `batch.go`, `iterator.go`, `metrics.go`, `merge.go`, and related files (not all listed here) provide batch write, iteration, and observability primitives used by both the embedded API and the higher-level servers.

### Data file layer (`data/`)

- `data_file.go` and friends implement the on-disk log structure:
  - Fixed header + key + value encoding (`Entry`, header encoding/decoding, CRC via `GetCRC`)
  - Sequential append-only `Write` with tracked write offset
  - Position encoding/decoding (`EntryPos`, `EncodeEntryPos`, `DecodeEntryPos`)
  - Separate hint file and merge metadata:
    - `HintFileName`, `MergeFinishedFileName`, `SeqNoFileName`
    - `OpenHintFile`, `OpenMergeFinishedFile`, `OpenSeqNoFile` used by merge and recovery logic
- The DB uses this layer to read/write log entries and to reconstruct the index at startup from data files and/or hint files.

### Index layer (`index/`)

- `index.go` defines the `Indexer` interface (Put/Get/Delete/Iterator/Range/PrefixScan) and `Iterator` abstraction over in-memory indexes.
- `btree.go` implements `BTreeIndex` using `github.com/google/btree` with RW locks for concurrency.
- `skiplist.go` (not shown here but present) implements a Skip List–based index.
- `NewIndexer` in `index.go` selects the concrete implementation based on `Options.IndexType`, allowing the storage core to remain decoupled from any specific index data structure.

### IO abstraction (`fio/`)

- `fio.go`, `file_io.go`, `mmap.go`, `file_lock.go` provide a small IO abstraction:
  - `IOManager` interface over OS file IO vs. memory-mapped IO
  - `NewIOManager` factory
  - File-based locking (`FileLock`) used by `DB.Open` to prevent concurrent process access to the same data directory
- `disk_unix.go` / `disk_windows.go` encapsulate platform-specific disk space querying used by merge logic.

### Utilities (`utils/`)

- `bloom.go`: Bloom filter implementation used to quickly reject missing keys and reduce disk IO.
- `lru.go`: LRU cache keyed by stringified keys, used as a read-through cache when `Options.EnableCache` is on.
- `compress.go`, `file.go`, `pool.go`, `rand_kv.go` and similar helpers are used across tests and core code without being top-level concepts themselves.

### HTTP layer (`http/` and `cmd/bitcask-server`)

- `http/server/server.go` exposes the Bitcask API over HTTP:
  - Core KV endpoints: `handleKV` for `/api/v1/kv/{key}` (supports GET/PUT/DELETE and raw value streaming)
  - Key listing and stats: `handleKeys`, `handleStat`
  - Batch writes via `handleBatch` using `DB.NewWriteBatch`
  - Merge trigger via `handleMerge` calling `DB.Merge`
  - Health check at `/health`
  - Redis-over-HTTP via `redis.HTTPHandler` at `/api/v1/redis/`
  - Common middleware: simple logging and permissive CORS
- `cmd/bitcask-server/main.go` wires flags, opens the DB using `DefaultOptions`, instantiates the HTTP server, and handles graceful shutdown on SIGINT/SIGTERM.
- `http/client` implements a small client wrapper around the HTTP API used by `cmd/bitcask-cli`.

### Redis protocol layer (`redis/` and `cmd/redis-server`)

- `redis/server/server.go` uses `github.com/tidwall/redcon` to speak the Redis RESP protocol:
  - Dispatches commands to type-specific handlers: `StringsHandler`, `ListHandler`, `HashHandler`, `SetHandler`, `ZSetHandler`, and `GenericHandler` in `redis/*`.
  - Runs a background goroutine (`expireCleanup`) that scans metadata keys and deletes expired entries based on TTL metadata.
  - Handles connection lifecycle callbacks and maps a broad set of Redis commands to operations on top of the Bitcask key–value store.
- `redis/http_handler.go` exposes a subset of Redis operations over HTTP on top of the same handler set.
- `cmd/redis-server/main.go` wires flags, opens the DB, starts the Redis server, and handles graceful shutdown.

### Testing and benchmarks

- Unit and integration tests exist across multiple packages (`*_test.go` in the root, `data/`, `index/`, `fio/`, `http/server`, `redis`, `utils/`).
- `integration_test.go` exercises end-to-end behavior of the storage engine.
- `benchmark_test.go` contains performance benchmarks; use `go test -bench=.` as described above.

## Notes for Future Warp Agents

- Prefer using the existing option structs (`Options`, `WriteBatchOptions`, `MergeOptions`, etc.) when adding new configuration points rather than introducing ad hoc globals.
- When extending HTTP or Redis APIs, route additions should go through the existing server wiring (`http/server.Server` or `redis/server.Server`) and re-use existing handler abstractions (batch, Redis handlers) instead of directly accessing the DB in new binaries.
- Any changes that affect on-disk formats (log entry encoding, hint/merge metadata) must keep backward compatibility in mind and be reflected in `data/` and `DB` startup/merge logic (`loadDataFiles`, `loadIndexFromHintFile`, `loadIndexFromDataFiles`, merge path handling).