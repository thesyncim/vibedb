# Source and algorithm provenance

[Documentation](README.md) · [Stability](status.md)

Where did this code come from, and under what terms? Use this page to
trace a dependency or algorithm back to its source. For an audit, check
the module you intend to build and follow its dependency graph. A test
harness may import packages the engine never links.

```sh
go list -m all            # the root module's build list
go mod why -m go.etcd.io/raft/v3
```

## License status

VibeDB has no published project-wide license. These files record the
terms for specific dependencies or incorporated code.

| Notice | Scope |
| --- | --- |
| `LICENSE-ETCD-RAFT` | `go.etcd.io/raft/v3` and the derived core in `internal/raftcore` |
| `LICENSE-PROTOBUF`, `PATENTS-PROTOBUF` | `google.golang.org/protobuf` |
| `LICENSE-ROARING` | Roaring-derived bitmap containers (`ALGO-ROARING-001`) |
| `LICENSE-XXHASH` | `github.com/cespare/xxhash/v2` |
| `x/vitessroute/LICENSE-VITESS` | Vitess-derived routing (`ALGO-VITESS-XXHASH-001`, `ALGO-VITESS-MULTICOL-001`) |

## Raft source and upgrades

`internal/raftmodel` uses a private adaptation of the
[etcd/raft v3.7.0](https://github.com/etcd-io/raft/tree/v3.7.0) state
machine and RawNode. The derived files in `internal/raftcore` retain
their Apache notices. `compat.go` connects the core to upstream types.
`workspace.go` manages reusable read and heartbeat storage.
`rawnode.go` compares hard-state fields before building a changed state.

Updating the Go dependency alone leaves the private core unchanged.
Review upstream fixes against the copied files, check the
[message lifetimes](design/replication.md) and run
`go test ./internal/raftcore`. Its differential test feeds the same
events to both implementations and compares Ready output. Run the
partition matrix before deploying a change.

## Module dependencies

The [root manifest](../go.mod) pins direct dependencies. Each serves a distinct part of the engine.

- `github.com/cespare/xxhash/v2` — placement hashing and planner statistics.
- `github.com/pierrec/lz4/v4` — exact primary pack compression (BSD, no root `LICENSE-LZ4` yet).
- `github.com/tetratelabs/wazero` — WebAssembly runtime for [guest functions](../sdk/wasmext/README.md).
- `github.com/thesyncim/vibejson` — JSON parsing, canonical cells, `x/jsoncmp`, `x/keyhash` (ships its own `LICENSE-GO` / `LICENSE-SIMDJSON`).
- `go.etcd.io/raft/v3` — Raft types, storage interfaces, quorum, membership and progress tracking.
- `golang.org/x/sys` — OS syscalls.
- `google.golang.org/protobuf` — deterministic Raft & bootstrap encoding.

For optional tools, check the corresponding manifest.

- `bench/competitive` (bbolt, Badger, Pebble, SQLite)
- `integration/pgclient` (`pgx/v5`, `lib/pq`, `uptrace/bun`)
- `integration/pgcompat` (fetches pinned PostgreSQL 18.6 corpus)
- `x/vitessroute` (`vitess.io/vitess` v0.24.2 imported **only in tests** as a
differential oracle).

## Derived algorithms

| ID | Upstream | Location | Notice |
| --- | --- | --- | --- |
| `ALGO-ROARING-001` | Roaring chunked bitmaps & `advanceUntil` | [query/candidates_mask.go](../query/candidates_mask.go), [store/store_index_exact.go](../store/store_index_exact.go) | `LICENSE-ROARING` |
| `ALGO-BLOOM-BLOCKED-001` | Cache-blocked 32-byte Bloom filter | [query/join_bloom.go](../query/join_bloom.go) | — |
| `ALGO-VITESS-XXHASH-001` | Vitess `xxhash` keyspace ID | [x/vitessroute/xxhash.go](../x/vitessroute/xxhash.go) | `x/vitessroute/LICENSE-VITESS` |
| `ALGO-VITESS-MULTICOL-001` | Vitess `multicol`/`cfc` prefix ranges | [x/vitessroute/multicol.go](../x/vitessroute/multicol.go) | `x/vitessroute/LICENSE-VITESS` |

`internal/tin` implements PlanetScale TIN query syntax and normalization using
only the Go standard library.

## Maintenance rules

1. Record the upstream revision and license. Preserve required notices.
2. Keep dependencies used only by optional tools in a nested module.
3. Give derived code an `ALGO-*` ID. Cite it beside the implementation and add a row above.
4. Save known input and output pairs or compare against an independent implementation.

For Vitess routing, run the comparison manually from the repository root.

```sh
(cd x/vitessroute && GOEXPERIMENT=simd go test ./...)
```
