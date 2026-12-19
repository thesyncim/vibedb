# RF3 external fault qualification

[Documentation](../../docs/README.md) · [Benchmark recipes](../../docs/benchmarks/README.md) · [Evidence levels](../competitive/README.md#evidence-levels)

Choose the external harness to test what happens when a Linux process
stops answering or dies. Choose the soak test below to exercise transfers,
splits and backups during a sustained workload. Neither setup measures a
partition between physical hosts.

## Run

Use a Linux machine with `/proc`, process signals and support for WAL
allocation. The output must be a new absolute path. Start with one
repetition to check the environment.

```sh
dir=$(mktemp -d)
go run ./bench/rf3chaos -output "$dir/check.tsv" -runs 1 -timeout 5m
go run ./bench/rf3chaos -output "$dir/evidence.tsv" -runs 9 -timeout 5m
```

The runner builds and hashes the test binary once, then starts a fresh
process per repetition. Keep the TSV and build identity together.
`-runs` accepts 1–1,024. Publication evidence needs at least nine.
A platform skip supplies no fault evidence.

## Checks per repetition

| Fault | What the test checks |
| --- | --- |
| Pause the leader with `SIGSTOP` | A quorum elects a successor. On resume the old leader rejects a stale linearizable read fence. |
| Kill the leader before proposal or around a lost or unread reply | Recovery returns identical bytes. |
| Interrupt traffic in one direction through proxies | Two partition, restart and heal cycles between leader and follower complete. |
| Run four waves of 64 waiters and restart all three replicas | Child RSS and WAL allocation stay bounded. Durable acknowledgments survive the restart. |

Elapsed time includes the whole run. Report it separately from failover
latency. This harness excludes gateways and horizontal scaling.

## Soak across many ranges (`soak`)

The soak transfers money across `accounts`, `ledger_entries` and
`customers`, checking that the total stays constant. A gateway coordinates
two-phase commits across three nodes using mutual TLS, all inside one
process. During the run the harness splits ranges, moves leadership,
restarts crashed nodes, fails over gateways and injects latency,
cancellations and disk pressure. It also takes live backups at a common
hybrid timestamp and verifies a separate restore.

Check the setup with a 20-second run. This one also runs on macOS.

```sh
out=$(mktemp -d)
GOEXPERIMENT=simd go run ./bench/rf3chaos soak --duration=20s --ranges=8 --workers=4 \
  --report-json="$out/soak.json" --report-md="$out/soak.md"
```

The Markdown report goes to standard output as well. An invariant
violation, a recovery timeout, or growth past a heap, goroutine or disk
limit makes the command exit with status 1. The report opens like this
(from a passing run on darwin/arm64; your counts will differ):

```text
# VibeDB RF3 Multi-Range Chaos & Soak Report (PASS)

## Summary

| Metric | Value |
|---|---|
| Verdict | **PASS** |
| Seed | `0x51a7f00d12345678` (5883935377113503352) |
| Duration | `36655ms` (configured `20s`) |
| Ranges | `8` -> `9` |
| Workers | `4` |
```

| Report section | What to check |
| --- | --- |
| Summary | The seed, the range count before and after splits, committed transfers and the retriable aborts by cause. |
| Operation & Error Breakdown | Counts per operation and per error class. |
| Invariant Checks (Zero-Tolerance) | `Total / Expected` must match in every row and `Pending Intents` must be 0 at the end. |
| Resource table | Goroutine and heap growth against `--max-goroutine-growth` and `--max-heap-growth-mb`. Open file descriptors are informational. |
| Space-Amplification & Reclamation Watchdog | Disk growth against `--max-disk-growth-mb`, with the bytes per file kind. |
| ENOSPC & Torn-WAL Durability Survivability | Disk-pressure cycles recovered and `53100` rejections. A 20-second run is too short to schedule one, so these read `0/0`. |

For a longer run, set the limits explicitly. The weekly
[soak workflow](../../.github/workflows/rf3-soak.yml) defaults to 5m, 50
ranges, a 12s fault interval and looser limits (768 MiB of heap growth
and 256 goroutines).

```sh
GOEXPERIMENT=simd go run ./bench/rf3chaos soak \
  --duration=10m \
  --ranges=64 \
  --workers=8 \
  --seed=0x51a7f00d12345678 \
  --fault-interval=15s \
  --backup-interval=60s \
  --max-heap-growth-mb=256 \
  --max-goroutine-growth=64 \
  --report-json=soak-report.json \
  --report-md=soak-report.md
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--duration` | 5m | Total soak time. |
| `--ranges` | 16 | Initial range count across the three tables, 3 to 512. |
| `--max-ranges` | automatic | Cap on the range count after live splits, at most 1,024. |
| `--workers` | 8 | Concurrent worker goroutines, 1 to 256. |
| `--seed` | `0x51a7f00d12345678` | Seed for the generated workload, decimal or `0x` hex. Record it to repeat a run. |
| `--fault-interval` | 15s | Time between scheduled faults. |
| `--split-interval` | 45s | Time between dedicated live splits. 0 turns the timer off. |
| `--backup-interval` | 90s | Time between live backup and restore checks. 0 turns the timer off. |
| `--invariant-interval` | 20s | Time between conservation checks. |
| `--recovery-timeout` | 20s | Longest allowed quorum recovery after a fault. |
| `--max-heap-growth-mb` | 256 | Limit on live heap growth after GC. |
| `--max-disk-growth-mb` | 512 | Limit on disk growth across the node data directories. |
| `--max-goroutine-growth` | 64 | Limit on goroutine growth after the workload quiesces. |
| `--enable-enospc-fault` | true | Inject disk pressure. If you turn it off, record that with the results. |
| `--fail-fast` | true | Stop at the first invariant or recovery failure. |
| `--data-dir` | a temporary directory | Where the nodes store data. |
