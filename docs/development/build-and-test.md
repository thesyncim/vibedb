# Build and test

[Documentation](../README.md) / [Developer guide](README.md)

Use Go 1.27 or later. Run these commands from the repository root.
For a first check, choose a package and force a fresh execution.

```sh
make test PACKAGES=./distribution TEST_FLAGS='-count=1 -v'
```

Look for the expected test names and a final `ok`. If you see
`[no tests to run]`, check your filter, build tags and platform.

## Make targets

The [Makefile](../../Makefile) passes `TEST_FLAGS` to Go and defaults to
`GOEXPERIMENT=simd`. Use the same package list with `nosimd` to check the
portable implementation.

| Goal | Command |
| --- | --- |
| Build the root module | `make build` |
| Check for common Go mistakes | `make vet` |
| Exercise portable code | `make test GOEXPERIMENT=nosimd PACKAGES=./distribution TEST_FLAGS='-short -count=1'` |
| Run all root packages serially | `make test TEST_FLAGS='-p=1 -timeout=25m -count=1'` |
| Measure selected operations on one CPU | `make bench` |
| Check documentation | Install the [docs dependencies](../STYLE.md#verify-changes), then run `make docs-check`. |

Root commands skip [nested modules](../../CONTRIBUTING.md#nested-modules).

## CI shards and race lanes

List the packages first when reproducing a CI failure. The `sql` shard
includes `query`, `store`, `pgwire` and subpackages of `sql`. The top-level
`sql` package is in `core`, which also runs vet. The `process` shard owns
gateway runtime tests and the shard and gateway commands.

```sh
scripts/ci/test-shard.sh sql --list
scripts/ci/test-shard.sh sql
```

For `store/durable`, choose `durable`, `durable-compact`, `durable-churn`
or `durable-large-cache`. These jobs run different tests in the same
package. For a race, platform or CI script failure, run the matching check.
The Windows command compiles tests without executing them.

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

Use Linux for tests that depend on `fallocate`, `/proc` or a Linux build
tag. Without its variable a gated test skips, and the package still
reports `ok`. Enable only the tests you need. Each row names the package
whose process tests the variables gate. A few are also read elsewhere:
`VIBEDB_RF3_QUORUM_QUALIFICATION` gates tests in `gateway` and
`shardservice` too. Use a memory-limited container for the node memory test.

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

Use `-count=1 -v` and confirm each required test passed without skipping.

## Reproduce Linux CI from macOS

This example runs a hot-shard mutation against real processes. The
source mount is read-only. Named volumes keep temporary files and caches
on the Linux filesystem so the test can request strict allocation.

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

Expect `PASS` for `TestGatewayHotShardMutationProcesses`. Docker removes
the container on exit. Named volumes persist for future runs.

## Pre-push checklist

After committing your intended changes, verify that regeneration leaves
the working tree clean.

```sh
export GOEXPERIMENT=simd
git diff --check
go vet ./...
go run ./bench/gate
go generate ./internal/featurestate && git diff --exit-code
make docs-check
```

See [qualification workflows](../qualification/README.md) and
[STYLE.md](../STYLE.md#verify-changes).

## Source map

- [Makefile](../../Makefile) · [scripts/ci/test-shard.sh](../../scripts/ci/test-shard.sh) · [storage-race.sh](../../scripts/ci/storage-race.sh) · [.github/workflows/ci.yml](../../.github/workflows/ci.yml)
