# Source and algorithm provenance

[Documentation](README.md) · [Stability](status.md)

This page traces VibeDB's Go module dependencies, incorporated code,
derived algorithms, and license notices. When auditing a build, inspect
the dependency graph of the specific module you intend to ship, since
test harnesses and nested modules can import packages that the engine
itself never links.

```sh
go list -m all            # the root module's build list
go mod why -m go.etcd.io/raft/v3
```

## License status

VibeDB has no published project-wide license. The files below record
the terms for specific dependencies and incorporated code:

| Notice | Scope |
| --- | --- |
| `LICENSE-ETCD-RAFT` | `go.etcd.io/raft/v3` and the derived core in `internal/raftcore` |
| `LICENSE-PROTOBUF`, `PATENTS-PROTOBUF` | `google.golang.org/protobuf` |
| `LICENSE-ROARING` | Roaring-derived bitmap containers (`ALGO-ROARING-001`) |
| `LICENSE-XXHASH` | `github.com/cespare/xxhash/v2` |
| `x/vitessroute/LICENSE-VITESS` | Vitess-derived routing (`ALGO-VITESS-XXHASH-001`, `ALGO-VITESS-MULTICOL-001`) |

## Raft source and upgrades

`internal/raftmodel` wraps a private adaptation of the
[etcd/raft v3.7.0](https://github.com/etcd-io/raft/tree/v3.7.0) state
machine and `RawNode`. The derived files in `internal/raftcore` retain
their Apache notices, with `compat.go` bridging upstream types,
`workspace.go` managing reusable read and heartbeat storage, and
`rawnode.go` comparing hard-state fields before constructing a new
state.

Updating `go.etcd.io/raft/v3` in `go.mod` alone does not update this
private core. When porting upstream fixes, review them against the
copied files, verify [message lifetimes](design/replication.md), and
run `go test ./internal/raftcore` (whose differential test replays the
same events against both implementations and compares `Ready` output).
Run the partition matrix before deploying any change.

## Module dependencies

The [root manifest](../go.mod) pins the following direct dependencies:

- `github.com/cespare/xxhash/v2` — placement hashing and planner statistics.
- `github.com/pierrec/lz4/v4` — exact primary pack compression (BSD; no root `LICENSE-LZ4` yet).
- `github.com/thesyncim/vibejson` — JSON parsing, canonical cells, `x/jsoncmp`, and `x/keyhash` (ships its own `LICENSE-GO` / `LICENSE-SIMDJSON`).
- `go.etcd.io/raft/v3` — Raft types, storage interfaces, quorum, membership, and progress tracking.
- `golang.org/x/sys` — OS syscalls.
- `google.golang.org/protobuf` — deterministic Raft and bootstrap encoding.

Optional tools keep their dependencies in separate nested manifests:

- `bench/competitive` (bbolt, Badger, Pebble, SQLite)
- `integration/pgclient` (`pgx/v5`, `lib/pq`, `uptrace/bun`)
- `integration/pgcompat` (fetches pinned PostgreSQL 18.6 corpus)
- `x/vitessroute` (`vitess.io/vitess` v0.24.2, imported **only in tests** as a differential oracle).
- External optional runtime: `github.com/thesyncim/vibedb-wasm` (`wazero`-backed WebAssembly UDF runtime for [guest functions](https://github.com/thesyncim/vibedb-wasm/tree/main/guest), registered via `sql/driver.RegisterWASMRuntime`).

## Derived algorithms

| ID | Upstream | Location | Notice |
| --- | --- | --- | --- |
| `ALGO-ROARING-001` | Roaring chunked bitmaps & `advanceUntil` | [query/candidates_mask.go](../query/candidates_mask.go), [store/store_index_exact.go](../store/store_index_exact.go) | `LICENSE-ROARING` |
| `ALGO-BLOOM-BLOCKED-001` | Cache-blocked 32-byte Bloom filter | [query/join_bloom.go](../query/join_bloom.go) | — |
| `ALGO-VITESS-XXHASH-001` | Vitess `xxhash` keyspace ID | [x/vitessroute/xxhash.go](../x/vitessroute/xxhash.go) | `x/vitessroute/LICENSE-VITESS` |
| `ALGO-VITESS-MULTICOL-001` | Vitess `multicol`/`cfc` prefix ranges | [x/vitessroute/multicol.go](../x/vitessroute/multicol.go) | `x/vitessroute/LICENSE-VITESS` |

`internal/tin` implements PlanetScale TIN query syntax and normalization
using only the Go standard library.

## Maintenance rules

1. Record the upstream revision and license, and preserve required notices.
2. Keep dependencies used only by optional tools inside nested modules.
3. Assign each derived algorithm an `ALGO-*` identifier, cite it beside the implementation, and list it in the table above.
4. Preserve known input/output pairs or compare against an independent reference implementation.

For Vitess routing, run the differential check manually from the
repository root:

```sh
(cd x/vitessroute && GOEXPERIMENT=simd go test ./...)
```
