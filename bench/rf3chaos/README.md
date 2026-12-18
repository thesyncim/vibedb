# RF3 external fault qualification

[Performance guide](../../docs/performance.md) · [Evidence levels](../competitive/README.md#evidence-levels)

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

## Multi-Range Chaos & Endurance Soak (`soak` / `--mode=soak`)

The soak transfers money across `accounts`, `ledger_entries` and
`customers`, checking that the total stays constant. A gateway coordinates
two-phase commits across three nodes using mutual TLS. Choose 3–512
initial ranges with `--ranges` (default 16). Set `--max-ranges` to cap
growth from splits.

Record the seed to repeat the generated workload. During the run the
harness splits ranges, moves leadership, restarts crashed nodes, fails
over gateways and injects latency, cancellations and disk pressure.
It also takes live backups at a common hybrid timestamp and verifies
a separate restore.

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


Review the JSON and Markdown reports for invariant failures, recovery
errors and growth in heap, goroutines and disk usage. By default the
runner stops on the first failure. If you disable disk pressure with
`--enable-enospc-fault=false`, record that exclusion with the results.
