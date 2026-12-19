# Contributing to VibeDB

[Overview](README.md) · [Documentation](docs/README.md) · [Development guides](docs/development/README.md)

Show what changes for the caller. Include the smallest failing example,
the expected result and the result after your change. For a bug fix, turn
that example into a regression test. Update the guide where a reader
would first encounter the behavior.

A first change usually takes five steps.

1. Reproduce the behavior in the smallest program or SQL you can.
2. Find the [owning package](docs/development/repository-map.md).
3. Write the test that fails, then the change that makes it pass.
4. Run the [targeted checks](#build-test-and-benchmark) for what you touched.
5. Update the page that describes the behavior and [check the docs](docs/STYLE.md#verify-changes).

- For a documentation change, run the examples and [check the links](docs/STYLE.md#verify-changes).
- For a change to a program under [examples](examples/README.md), update its `main_test.go` and every page that quotes its output, then run `go test ./examples/... -count=1`.
- For a code change, find the [owning package](docs/development/repository-map.md) and choose [tests](#match-evidence-to-the-change) for the risks.
- For a suspected vulnerability, follow the [private reporting process](SECURITY.md#supported-versions-and-reporting).

## Build, test, and benchmark

Install Go 1.27 or later. Run these examples from the root, replacing the
package names with the ones you changed. Make enables SIMD by default.
For platform-specific code, include the portable build.

```sh
make build
make vet
make test PACKAGES=./internal/conformance TEST_FLAGS='-count=1'
make test PACKAGES=./distribution TEST_FLAGS='-race -count=1'
make test GOEXPERIMENT=nosimd PACKAGES='./distribution ./internal/rangesplit ./sql/driver'
```

Run all root packages with `make test TEST_FLAGS='-p=1 -timeout=25m -count=1'`.
To reproduce a single CI job or enable Linux process tests, follow
[Build and test](docs/development/build-and-test.md). Report skipped
tests alongside passes.

## Nested modules

`go test ./...` at the root does not test nested modules. Run each affected module from its own directory.

```sh
(cd bench/competitive && GOEXPERIMENT=simd go test ./...)
(cd integration/pgclient && GOEXPERIMENT=simd go test -timeout=2m ./...)
(cd integration/pgcompat && GOEXPERIMENT=simd go test ./...)
(cd x/vitessroute && GOEXPERIMENT=simd go test ./...) # not run by CI
```

## Match evidence to the change

Include commands and results in the pull request. For performance claims,
give the base revision, machine, data size and warmup conditions. Separate
the cost of opening a session from the cost of using it repeatedly.

| Change | Required evidence |
| --- | --- |
| Codec / disk format | Round-trip golden bytes and reject truncation, semantic corruption and invalid lengths. Update `internal/storeio/testdata/format0` and [format.md](docs/format.md) |
| Journal / root ordering | Fault injection before/after each write/barrier/sync + reopen |
| Snapshot / cache | Held generation, pressure, release, retry, and `-race` tests |
| Index / query / SQL | Recheck, reopen, heap vs durable differential, budget & cancellation tests |
| Distributed protocol | Stale fence, authz, byte bounds, unknown outcome, exact-identity retry |
| Optimized / `unsafe` | Portable oracle, `testing.AllocsPerRun`, `-race`/`checkptr` |

## Generated contracts

Change the source manifest or generator and review the resulting diff.
The repository contract checks verify `docs/distributed-feature-state.md`
and `bench/competitive/COVERAGE.md`. Package tests verify
`docs/capabilities.md` and `UNSAFE.md`. Run the relevant commands below.
See the [page-to-command map](docs/STYLE.md#generated-documents).

```sh
export GOEXPERIMENT=simd
go generate ./internal/featurestate ./internal/conformance
(cd bench/competitive && go generate .)
go test ./internal/buildgate ./internal/featurestate ./internal/conformance
go test ./internal/unsafeaudit -run TestUnsafeFileListMatchesSource -update
```

`internal/buildgate` derives its grammar identities at package initialization
from `internal/buildgate/manifest/current.txt` and the request-ledger semantics
digest. For a grammar change, edit the manifest and let the package derive the identities.

## Allocation gate and documentation checks

The [allocation gate](bench/gate/README.md) compares your branch with its
merge base against local `main`. Run it on the same host as the baseline.
Install the [documentation dependencies](docs/STYLE.md#verify-changes)
before running the Python checks.

```sh
GOEXPERIMENT=simd go run ./bench/gate                                      # allocs/op & B/op vs base
make docs-check                                          # links, anchors, structure
python3 -m unittest discover -s scripts/docs -p 'test_*.py'
git diff --check
```

Follow [docs/STYLE.md](docs/STYLE.md#verify-changes) when editing docs. Before
pushing, verify `git status --short` contains no caches, credentials, or
stray artifacts.
