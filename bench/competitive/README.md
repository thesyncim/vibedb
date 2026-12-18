# Compare storage engines

[Performance guide](../../docs/performance.md) · [Results registry](RESULTS.md) · [Coverage matrix](COVERAGE.md)

Start with one question. Does a third index change the cost of updates?
How much disk space remains after churn? The same corpus can answer both
questions, but the commands and units differ.

## Verify harness

This directory has a separate [Go module](go.mod). From the repository
root, run the tests and measure one VibeDB workload.

```sh
cd bench/competitive
GOEXPERIMENT=simd go test -count=1 ./...
GOEXPERIMENT=simd go run ./cmd/mixed -engine=vibedb -workload=churn \
  -corpus=10000 -warmup=2000 -operations=20000 -clients=1 \
  -durability=buffered-visible -cardinality=low -header
```

Read the header and result together. The run measures 20,000 operations
after warmup with buffered visibility. To test the effect of indexing,
repeat with `-exact-indexes=3`, keeping the other arguments unchanged.
For a cross-engine comparison use `mixedsuite` to rotate the order of the
engines and keep the raw rows for each repetition.

## Commands

Use `go run ./cmd/mixed -list` to see engine and workload names. For an
individual runner, use `-h`. The [coverage matrix](COVERAGE.md) includes
complete commands to run from the repository root.

| Question | Tool in `cmd/` |
| --- | --- |
| What does a workload cost in isolation or across repeated runs? | `mixed` or `mixedsuite` |
| How much heap, RSS and disk space does it use? | `footprint` |
| How much disk does a fixed live set consume after updates? | `churndisk` |
| When does throughput stop growing with client count? | `saturation` |
| How expensive is a pinned snapshot? | `snapshotpressure` |
| What does the SQL or PostgreSQL interface add? | `sqlsurface` |
| How long do open, recovery, verification and repack take? | `lifecycle` |
| Can a streaming workload exceed RAM? | `outofram` |
| How can I inspect one VibeDB path or a Raft group? | `speedprobe` or `rf3-diagnostic` |
| How can I export the corpus as typed ClickHouse JSONEachRow records? | `clickhousefixture` |
| How do I rebuild the matrix or validate a run? | `coveragegen` or `publishcheck` |

## Adapter and metric boundaries

Run each engine in its own process. Match document shape, index count,
durability, client count and warmup. The three exact index paths are
`country`, `tier` and `region`.

| Adapter | Exact JSON indexes | Available durability modes |
| --- | --- | --- |
| VibeDB | 0–3 | `buffered-visible`, `async-stable-in-flight`, `ordinary-sync`, `power-safe` |
| SQLite (one connection) | 0–3 | `buffered-visible`, `ordinary-sync`, `power-safe` |
| Badger, bbolt (mmap), Pebble | none | `buffered-visible`, `ordinary-sync` |

`BenchmarkScan` touches one byte per document. Use `BenchmarkScanAllBytes`
to measure full reads. Linux `/proc/self/io` reports `write_bytes` at
the storage layer. Physical media writes can differ.

## Evidence levels

1. **Coverage.** Run `go generate .` here to refresh the matrix of cases
   and their correctness checks.
2. **CI check.** `competitive-evidence.yml` exercises a bounded workload
   to catch broken commands and output.
3. **Candidate.** On a dedicated Linux host, run
   `scripts/bench/run-publishable-evidence.sh <abs-dir> <OUT_OF_RAM_DOCS>`
   from the repository root. Keep the raw files with the
   `VALIDATED.tsv` receipt from `publishcheck`.
4. **Publication.** A reviewer checks the comparison and links the
   approved summary to immutable evidence in the [registry](RESULTS.md).
