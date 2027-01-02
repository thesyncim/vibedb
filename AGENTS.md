# Agent engineering and workspace guidance

All worktrees and agents in this repository use the standard Go build cache
reported by `go env GOCACHE`. Do not set a task-specific `GOCACHE`, and do not
create a build cache inside a worktree. When sandbox permissions prevent using
the standard cache, request the normal authorized escalation for the Go
command.

## Pre-release policy: zero legacy, zero dead code

- VibeDB is unreleased. Do not add backward-compatibility shims, `v2` wrappers,
  dual format readers, migration adapters, or speculative unwired prototypes.
  Break wire, on-disk, and internal APIs cleanly when simplifying.
- Every new format, codec, helper, or package must have a live production
  caller in the same change.
- When retiring a feature or format, remove its production code, tests,
  benchmarks, and documentation references in the same PR.
- Keep `staticcheck -checks=U1000,SA4*` clean. Do not leave unused functions,
  dead branches, redundant wrappers, or test-only helpers in production files.

## Owned dependency repositories (`github.com/thesyncim/*`)

- **Fix and improve upstream in the dependency repo, never work around it in VibeDB:**
  When a bug, missing primitive, allocation, SIMD opportunity, or API gap lives
  in a companion `github.com/thesyncim/*` dependency (`vibejson`, `vibemem`,
  `vibekit`, `vibetin`, `vibegraph`, `vibedb-ext`, or any future extracted
  module), implement, test, document, and release the improvement directly in
  that dependency repository first, then bump `go.mod` in VibeDB.
- **No local forks, vendored copies, or wrapper shims:** Do not copy-paste
  helpers out of an owned dependency repo back into `internal/*`, and do not
  layer workaround adapters in VibeDB to compensate for a missing method or
  suboptimal signature in an owned dependency.
- **SOTA repo standard for every standalone repo:** Every companion
  `github.com/thesyncim/*` repository must ship with a source-verified
  `README.md` (with measured benchmarks), `docs/` (`README.md`,
  `architecture.md`, `api.md`, `testing.md`), runnable `Example*` doc tests,
  `-race` + `GOEXPERIMENT=simd` + fuzz/sanitizer tests, and green GitHub
  Actions CI before tagging and bumping in VibeDB.

## Zero-allocation design and memory lifecycle

These rules cover the entire library and its dependencies, including
storage, execution, codecs, drivers and wire protocols. Follow ownership
across package boundaries. Fix allocation and lifetime defects in owned
dependencies upstream. Account for costs inside external APIs explicitly.

- **Every operation has a lifetime contract.** Identify the owner of inputs,
  outputs, scratch and retained state, the last permitted use of every borrow,
  and the exact release point on success, error, cancellation and shutdown.
  Document these boundaries at APIs and handoffs, including callbacks,
  goroutines, publication, eviction and concurrent readers. An eviction drops
  only the cache's ownership. Reuse starts after the last reader releases.
- **No internal per-operation allocation.** This applies to every operation,
  including cold misses, fallback paths, retries and failure handling. Pass
  explicitly owned storage through the call chain. Reserve bounded capacity
  at the owner's setup boundary and reuse it through the memory library.
  Make growth, exhaustion and returned-result ownership explicit in the API.
  Account for setup and growth separately in measurements. Do not hide costs
  in an unmeasured helper, a global pool or a move from heap to mmap.
- **Measure collection with GC enabled.** Report process-wide heap and GC
  deltas over a fixed workload alongside lease turnover and retained bytes.
  Verify release at shutdown. Scope zero-cycle claims to the measured run.
- **Memory safety is mandatory.** Never trade validation or ownership for a
  zero count. Do not recycle live views, retain borrowed buffers, race a
  release, access unmapped bytes or use unchecked casts. Prove the lifetime
  with tests for reuse, failures, concurrent access and teardown. Check
  allocations on cold and warm paths and run the race detector separately.
- **Zero-alloc by design:** Hot paths accept caller-owned buffers and scratch
  (`dst []byte`, `*Into`, `Cursor`, `Scratch`, arenas) so warm operations run
  at `0 B/op, 0 allocs/op`. Never return freshly allocated slices when a
  caller-supplied buffer can be reused.
- **No unnecessary `memmove` / double copies:** Never `bytes.Clone` or
  `append([]byte(nil), ...)` into a temporary buffer only for the caller to
  copy the bytes again into an arena or scratch buffer. Thread caller-owned
  scratch (`*Into`, `ScanScratch`, arenas) through the call chain so bytes are
  copied at most once, or parsed in place from borrowed/slab buffers.
- **Fix `string` APIs instead of converting callers:** If an internal, storage,
  or table API accepts `string` while callers hold `[]byte`, change the API
  to accept `[]byte` directly rather than adding `string(b)` conversions or
  `byteview.String(b)` workarounds. Do not keep parallel `*String`/`*Bytes`
  dual-API shims unless required by a stdlib interface.
- **Low `string` and `map[string]` usage:** Avoid internal `string`,
  `[]string`, and `map[string]T` on hot and internal state paths. Prefer
  `[]byte`, `internal/bytemap`, open-addressed pointer-free tables, or compact
  typed slices. Avoid `string(b)` conversions that escape to the heap.
- **Pointer-free (`noscan`) and compact layouts:** Minimize heap pointers in
  long-lived data structures, indexes, views, and pooled scratch to keep GC
  scanning flat and keep storage ready for explicit arena / off-heap
  allocators. Respect struct-density gates (for example,
  `TestSQLPathComparisonColdScalarLayoutGate` in
  [sql_path_comparison_test.go](query/sql_path_comparison_test.go), including
  embedded `tin.TextScratch`).
- **Bounded reuse without wiping hot scratch:** Use `internal/memlife`
  (`Pool[T]`, `BytePool`, `OffHeapSlab`, `TieredSlab`, `ByteVec`) instead of raw
  `sync.Pool`. Separate `Clear()` (drop borrowed references, keep warm capacity
  across calls) from `ResetBounded(maxBytes)` (drop only individual oversized
  buffers on pool return); never call an unconditional full-struct `Reset()`
  inside a hot per-scan or per-page defer.
- **Zero raw `sync.Pool` in production code (`maxRawSyncPool = 0`, enforced by
  `internal/buildgate/ratchet_test.go`).** Prefer caller-owned scratch (`*Into`,
  `conn`/`Exec`/owner scratch) first; when pooling across goroutines is
  genuinely needed, use `github.com/thesyncim/vibemem/scratchlease.Pool[T]` or
  `github.com/thesyncim/vibemem/memlife` with explicit reset and capacity
  bounds. Never introduce `sync.Pool` in non-test code.

## Canonical zero-cost abstractions and complexity rules

Reuse these canonical pure-Go, zero-`unsafe` packages instead of hand-rolling
duplicated containers, probing loops, or slab wrappers:

- **Byte/string-keyed tables:** Use `internal/bytemap` (`Table[V]`,
  `BytesTable`, `Set`, `OrderedSlab`). Do not write bespoke byte/string hash
  tables.
- **Integer-keyed maps and sets:** Use `internal/flatmap` (`Table[K, V]`,
  `Set[K]`, `SmallSet[K]`). Do not write bespoke open-addressed probing loops.
  Use `SmallSet[K]` when common cardinality is `<= 8` to stay stack-allocated
  with transparent spill to `Set[K]`.
- **Off-heap buffers, packed vectors, and bounded pools:**
  - Use `internal/memlife.TieredSlab` + value-typed `SlabLease` for transient
    off-heap buffers (`>= 64 KiB`) with size-classed slabs, automatic mmap spill,
    and safe Go-heap fallback.
  - Use `internal/memlife.ByteVec` for pointer-free packed byte vectors instead
    of `[][]byte` or `[]string`.
  - Use `internal/memlife.Pool[T]` for bounded `sync.Pool` reuse.
  - Use `internal/scratchlease.Pool[T]` for cache-line-padded lock-free
    fixed-slot leases.
- **Multi-phase operation decomposition:** Decompose complex multi-phase
  operations (commit, DDL lowering, B-tree topology/relocation, binary container
  decoding) into explicit stack-allocated phase helpers (`<= ~120` lines per
  phase) with zero heap-escaping closures and zero interface boxing.
- **Clear memory lifecycle and reuse:** Every buffer, arena, scratch struct,
  and borrowed view must have one clear owner, an explicit `Reset` / `Release`
  / `Close` boundary, and a bounded retention cap checked before growing:
  - Clip borrowed slices (`buf[lo:hi:hi]`) so callers cannot overwrite adjacent
    memory.
  - Clear caller-owned slice or pointer references before returning scratch to
    a pool so pools never retain caller memory or leak.
  - Drop oversized scratch buffers past their retention cap instead of pinning
    peak memory in a pool.
- **Profile hot-path changes:** Verify warm allocation and escape behavior with
  `-memprofilerate=1` / `pprof`, `testing.AllocsPerRun`, `-gcflags=-m`, and
  `-run "ZeroAlloc|DoNotAllocate"` — not only `testing.AllocsPerRun`.

## Scheduler-friendly concurrency and reactor discipline

- **No `runtime.Gosched()` in spin/CAS loops:** `runtime.Gosched()` pushes the
  goroutine onto the global run queue (`sched.lock` contention and cross-core
  migration). Use `internal/cpuwait.Backoff` for bounded local-core
  `PAUSE`/`YIELD` backoff before falling back to `runtime.Gosched()`.
- **Lock-free core handoffs and cooperative yielding:** Prefer
  `internal/coremesh` (`SPSC`/`MPSC`/`Mesh`) over `chan` on hot reactor and
  worker boundaries, `internal/runtimeopt` for core pinning and GC tuning,
  `internal/storeio` `io_uring` reactor ops on Linux, and
  `query.CooperativeYield` / `ContinuationQueue` at morsel boundaries.

## Code structure and idiomatic Go

- **Methods over free functions:** When a function operates on a package-local
  struct, make it a method (`func (s *T) op(...)`) instead of a free function
  taking `*T` as its first parameter. Drop redundant type-name prefixes from
  method names when the receiver already names the type. Reserve free functions
  for constructors (`New*`, `Open*`), symmetric binary comparators, generic
  functions, and pure stateless utilities.
- **Single source of truth (KISS / DRY):** Consolidate shared primitives
  (encoding, validation, locking, retry, pooling, scans) rather than
  copy-pasting per package or maintaining parallel execution paths.
- **Cohesive file sizes:** Keep production files focused (target `< 800` lines;
  avoid `>= 1,000` lines). Split by responsibility, and never split an existing
  `unsafe`-importing file into additional `unsafe` files.

## Correctness, durability, portability, and `unsafe`

- **Fail-closed decoding:** Verify magic, version, flags, zero reserved bytes,
  section bounds, integer overflows, and CRC32C / SHA-256 checksums before
  allocating buffers or interpreting payload bytes.
- **Durability and replication:** Never weaken fsync, WAL, quorum, or epoch
  fencing checks. Never swallow errors or wire `VACUUM` / `CompactOnline` on
  RF3 tables. Follow error, fencing, and retry contracts in
  [coding conventions](docs/development/conventions.md).
- **Pure Go, minimal dependencies, strict `unsafe`:** Zero CGO (`import "C"` is
  forbidden) and no casual external dependencies. Avoid adding new
  `unsafe`-importing files; whenever the set of `unsafe` files changes, update
  [UNSAFE.md](UNSAFE.md) via
  `go test ./internal/unsafeaudit -run TestUnsafeFileListMatchesSource -update`.
- **Cross-platform and SIMD parity:** Every SIMD kernel requires a portable
  scalar fallback tested for exact parity. Preserve default,
  `GOEXPERIMENT=simd`, `linux/386`, and Windows cross-builds.

## Documentation and verification

- Write direct, declarative technical prose without rhetorical opening
  questions or narrative filler (see [documentation style](docs/STYLE.md)).
- Always keep documentation and Markdown files strictly in sync with the
  current live codebase. Do not keep changelogs, superseded specs, migration
  narratives, historical commentary, or filler; update or remove stale docs in
  the same change.
- Keep [the internals manual](docs/formats/README.md) in sync whenever wire or
  on-disk formats change or are retired.
- Format Go files with `"$(go env GOROOT)/bin/gofmt"` and leave zero temporary
  files, virtual environments, or untracked artifacts in the worktree.
- Before committing, run the applicable verification gates:
  - `gofmt -l`, `go build ./...`, `GOEXPERIMENT=simd go build ./...`, `go vet`
  - `staticcheck -checks=U1000,SA4*` on changed packages
  - Scoped tests (`-count=1`, `-race` for concurrency) and
    `-run "ZeroAlloc|DoNotAllocate"`
  - Repository gates: `go test -count=1 ./internal/unsafeaudit ./internal/buildgate`
  - Benchmark gate on hot-path changes: `GOEXPERIMENT=simd go -C bench run ./gate -base <sha>`
  - Documentation check on Markdown edits or deleted/moved linked Go files:
    `make docs-check` (must report `no errors.`)
  - `git diff --check`
