# Contributing to VibeDB

Start with the behavior a user can observe. Add a test that would fail
without the change and update the guide that shows that behavior. If a
format changes, include the codec, fixtures and generated documentation
in the same review.

For a docs-only change, run the [Markdown checks](docs/STYLE.md#verify-changes)
and execute any changed examples. See the [package map](docs/development/repository-map.md)
to find the tests that own a claim.

## Build, test, and benchmark

Use Go 1.27 or later. Make enables the SIMD experiment by default.
Run a portable build too when changing a platform-specific path.

```sh
make build
make vet
make test PACKAGES=./internal/conformance TEST_FLAGS='-count=1'
make test PACKAGES=./distribution TEST_FLAGS='-race -count=1'
make test GOEXPERIMENT=nosimd PACKAGES='./distribution ./internal/rangesplit ./sql/driver'
```

For full root runs use `make test TEST_FLAGS='-p=1 -timeout=25m'`, or run CI
shards directly (`scripts/ci/test-shard.sh <shard>`). Process qualifications
skip unless their `VIBEDB_*_E2E=1` gate is set (most are Linux-only; always use
`-count=1`). See [build and test](docs/development/build-and-test.md).

## Nested modules

`go test ./...` at the root does not test nested modules. Run them directly when
affected:

```sh
(cd bench/competitive && GOEXPERIMENT=simd go test ./...)
(cd integration/pgclient && GOEXPERIMENT=simd go test -timeout=2m ./...)
(cd integration/pgcompat && GOEXPERIMENT=simd go test ./...)
(cd x/vitessroute && GOEXPERIMENT=simd go test ./...) # not run by CI
```

## Match evidence to the change

| Change | Required evidence |
| --- | --- |
| Codec / disk format | Golden round trip, truncation, semantic corruption, bound checks; update `internal/storeio/testdata/format0` and [format.md](docs/format.md) |
| Journal / root ordering | Fault injection before/after each write/barrier/sync + reopen |
| Snapshot / cache | Held generation, pressure, release, retry, and `-race` tests |
| Index / query / SQL | Recheck, reopen, heap vs durable differential, budget & cancellation tests |
| Distributed protocol | Stale fence, authz, byte bounds, unknown outcome, exact-identity retry |
| Optimized / `unsafe` | Portable oracle, `testing.AllocsPerRun`, `-race`/`checkptr` |

## Generated contracts

Never hand-edit generated blocks (`docs/capabilities.md`,
`docs/distributed-feature-state.md`, `bench/competitive/COVERAGE.md`,
`UNSAFE.md`). Regenerate from source. CI `repository contracts` rejects a stale
`docs/distributed-feature-state.md` or `COVERAGE.md`; the
`internal/conformance` and `internal/unsafeaudit` package tests reject a stale
`docs/capabilities.md` or `UNSAFE.md`:

```sh
go generate ./internal/featurestate ./internal/conformance
(cd bench/competitive && go generate .)
go test ./internal/buildgate ./internal/featurestate ./internal/conformance
go test ./internal/unsafeaudit -run TestUnsafeFileListMatchesSource -update
```

`internal/buildgate` derives its grammar identities at package initialization
from `internal/buildgate/manifest/current.txt` and the request-ledger semantics
digest; edit the manifest and nothing else.

## Allocation gate and documentation checks

```sh
go run ./bench/gate                                      # allocs/op & B/op vs base
make docs-check                                          # links, anchors, structure
python3 -m unittest discover -s scripts/docs -p 'test_*.py'
git diff --check
```

Follow [docs/STYLE.md](docs/STYLE.md#verify-changes) when editing docs. Before
pushing, verify `git status --short` contains no caches, credentials, or
stray artifacts.
