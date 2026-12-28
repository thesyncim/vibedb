# Build and test

[Documentation](../README.md) / [Developer guide](README.md)

All commands on this page assume Go 1.27 or later and are run from the
repository root. When iterating on a specific package, pass `-count=1 -v`
so cached results do not hide failures and skipped tests remain visible:

```sh
make test PACKAGES=./distribution TEST_FLAGS='-count=1 -v'
```

Verify that the output lists the expected test names followed by `ok`. If Go
reports `[no tests to run]`, check your `-run` filter, build tags, and target
platform.

## Make targets

Targets in the [Makefile](../../Makefile) forward `TEST_FLAGS` to `go test`
and default to `GOEXPERIMENT=simd`. Override `GOEXPERIMENT` with `nosimd` on
the same package list to exercise the portable fallback implementation.

| Goal | Command |
| --- | --- |
| Build the root module | `make build` |
| Run static checks | `make vet` |
| Exercise portable fallbacks | `make test GOEXPERIMENT=nosimd PACKAGES=./distribution TEST_FLAGS='-short -count=1'` |
| Run all root packages serially | `make test TEST_FLAGS='-p=1 -timeout=25m -count=1'` |
| Run selected single-CPU benchmarks | `make bench` |
| Validate documentation | Install the [docs dependencies](../STYLE.md#verify-changes), then run `make docs-check`. |

Root `make` targets do not traverse
[nested modules](../../CONTRIBUTING.md#nested-modules).

## CI shards and race lanes

When reproducing a CI failure, start by printing the exact package list for
the failing shard. The `sql` shard covers `query`, `store`, `pgwire`, and
subpackages of `sql`, while the top-level `sql` package belongs to `core`
(which also runs `go vet`). The `process` shard owns the gateway runtime tests
along with the shard and gateway commands.

```sh
scripts/ci/test-shard.sh sql --list
scripts/ci/test-shard.sh sql
```

Tests in `store/durable` are partitioned across four shards—`durable`,
`durable-compact`, `durable-churn`, and `durable-large-cache`—each running a
distinct subset of the same package. Use the commands below to reproduce
race detector runs, 32-bit cross-compilation checks (which compile tests
without executing them), or CI script self-tests:

```sh
scripts/ci/storage-race.sh all                                   # storage race lanes: storeio, durable-heavy, durable-rest
GOEXPERIMENT=simd go test -race -p=4 -count=1 -timeout=30m \
  ./gateway ./internal/multiraft ./internal/snapshottransfer \
  ./internal/raftservice ./internal/replicatedstate              # distributed race
GOEXPERIMENT=simd go test -race -count=1 -timeout=25m \
  ./cmd/vibedb-shard                                             # process race
CGO_ENABLED=0 GOOS=windows GOARCH=386 GOEXPERIMENT=simd \
  go test -run '^$' -exec=true ./...                             # 32-bit cross-compile
python3 -m unittest discover -s scripts/ci -p '*_test.py'        # CI script self-tests
```

## Linux-only and process qualification gates

Tests that rely on `fallocate`, `/proc`, or Linux-specific build tags must
run on Linux. If a gate variable is unset, the test skips and its package
still reports `ok`, so enable only the variables required for the scenario
under investigation. Each row below lists the primary package for those
variables, though a few are shared across packages—for example,
`VIBEDB_RF3_QUORUM_QUALIFICATION` also gates tests in `gateway` and
`shardservice`. Run the node memory qualification test inside a
memory-limited container.

| Package | Set the relevant variable to `1` |
| --- | --- |
| `internal/raftservice` | `VIBEDB_DURABLE_SQL_RF3_E2E`, `VIBEDB_RF3_QUORUM_QUALIFICATION` |
| `internal/gatewayruntime` | `VIBEDB_REPLICA_REPLACEMENT_E2E`, `VIBEDB_HOT_SHARD_MUTATION_E2E`, `VIBEDB_DEV_HOT_SPLIT_CUSTOM_TABLE_E2E` |
| `internal/gatewayruntime` | `VIBEDB_DURABLE_RF3_PROCESS_E2E`, `VIBEDB_READ_BATCH_RF3_PROCESS_E2E`, `VIBEDB_DURABLE_RF3_MULTIRELATION_E2E` |
| `internal/gatewayruntime` | `VIBEDB_FUSED_RF3_PROCESS_E2E`, `VIBEDB_STALE_READ_RF3_PROCESS_E2E`, `VIBEDB_NODE_MEMORY_PROCESS_E2E`, `VIBEDB_SEAMLESS_SCALE_E2E` |
| `cmd/vibedb-shard` | `VIBEDB_WAL_RETENTION_E2E`, `VIBEDB_RESTORE_RF3_PROCESS_E2E` |
| `internal/clusterrestore` | `VIBEDB_RESTORE_ACTIVATION_E2E` |
| `gateway` | `VIBEDB_AUTH_TRANSPORT_PROCESS_E2E` |
| `internal/replicatedstate` | `VIBEDB_APPLY_10M` |
| `integration/pgclient` | `VIBEDB_TEST_PSQL` |

Always include `-count=1 -v` and confirm that every required test printed
`PASS` rather than `SKIP`.

## Reproduce Linux CI from macOS

The command below runs the hot-shard mutation test against real processes in
a Linux container. It mounts the repository read-only and stores temporary
files and Go caches in named Docker volumes so the test runs on a native
Linux filesystem capable of strict allocation:

```sh
docker run --rm \
  -v "$PWD":/src:ro -w /src \
  -e GOEXPERIMENT=simd -e GOFLAGS=-buildvcs=false -e TMPDIR=/work \
  -v vibedb-gomod:/go/pkg/mod \
  -v vibedb-gocache:/root/.cache/go-build \
  -v vibedb-work:/work \
  -e VIBEDB_HOT_SHARD_MUTATION_E2E=1 \
  golang:1.27.0 \
  go test -count=1 -timeout=6m -run '^TestGatewayHotShardMutationProcesses$' -v ./internal/gatewayruntime
```

Verify that `TestGatewayHotShardMutationProcesses` reports `PASS`. Docker
removes the container on exit while retaining the named volumes for reuse in
subsequent runs.

## Pre-push checklist

After committing your changes, run the checks below to confirm formatting,
static analysis, allocation budgets, generated files, and documentation all
pass cleanly:

```sh
export GOEXPERIMENT=simd
git diff --check
go vet ./...
go run ./bench/gate
go generate ./internal/featurestate && git diff --exit-code
make docs-check
```

For full CI job definitions and documentation verification steps, see
[qualification workflows](../qualification/README.md) and
[STYLE.md](../STYLE.md#verify-changes).

## Source map

- [Makefile](../../Makefile) · [scripts/ci/test-shard.sh](../../scripts/ci/test-shard.sh) · [storage-race.sh](../../scripts/ci/storage-race.sh) · [.github/workflows/ci.yml](../../.github/workflows/ci.yml)
