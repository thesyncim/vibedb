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

## Zero-allocation design and memory lifecycle

- **Zero-alloc by design:** Hot paths accept caller-owned buffers and scratch
  (`dst []byte`, `*Into`, `Cursor`, `Scratch`, arenas) so warm operations run
  at `0 B/op, 0 allocs/op`. Never return freshly allocated slices when a
  caller-supplied buffer can be reused.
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
- **Clear memory lifecycle and reuse:** Every buffer, arena, scratch struct,
  and borrowed view must have one clear owner, an explicit `Reset` / `Release`
  / `Close` boundary, and a bounded retention cap checked before growing:
  - Clip borrowed slices (`buf[lo:hi:hi]`) so callers cannot overwrite adjacent
    memory.
  - Clear caller-owned slice or pointer references before returning scratch to
    a pool so pools never retain caller memory or leak.
  - Drop oversized scratch buffers past their retention cap instead of pinning
    peak memory in a pool.
- Verify hot-path allocation and escape behavior with `testing.AllocsPerRun`,
  `-gcflags=-m`, and `-run "ZeroAlloc|DoNotAllocate"`.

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
- Keep [the internals manual](docs/formats/README.md) in sync whenever wire or
  on-disk formats change or are retired.
- Format Go files with `"$(go env GOROOT)/bin/gofmt"` and leave zero temporary
  files, virtual environments, or untracked artifacts in the worktree.
- Before committing, run the applicable verification gates:
  - `gofmt -l`, `go build ./...`, `GOEXPERIMENT=simd go build ./...`, `go vet`
  - `staticcheck -checks=U1000,SA4*` on changed packages
  - Scoped tests (`-count=1`, `-race` for concurrency) and
    `-run "ZeroAlloc|DoNotAllocate"`
  - Repository gates: `go test -count=1 ./internal/unsafeaudit ./internal/buildgate ./internal/featurestate`
  - Benchmark gate on hot-path changes: `GOEXPERIMENT=simd go run ./bench/gate -base <sha>`
  - Documentation check on Markdown edits or deleted/moved linked Go files:
    `make docs-check` (must report `no errors.`)
  - `git diff --check`
