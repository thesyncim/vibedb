# RF3 external fault qualification

[Performance guide](../../docs/performance.md) · [Evidence levels](../competitive/README.md#evidence-levels)

Run this Linux harness to check recovery across process faults. Each
repetition starts a fresh process with the same hashed binary and writes
a TSV record. Keep the build identity and records together.

The harness uses Linux `/proc` counters, process signals and WAL allocation
support. A skipped run on another platform supplies no fault evidence.

## Run

```sh
go run ./bench/rf3chaos -output "$(pwd)/rf3-chaos.tsv" -runs 9 -timeout 5m
```

`-output` must be an absent absolute path; `-runs` is 1–1,024 (1 for local
feedback; ≥9 for publication evidence). The test binary is built and hashed
once, then run in a fresh process per repetition.

## Checks per repetition

- Quorum election while leader is `SIGSTOP`ped; stale linearizable read fence
  rejection on resume.
- Leader `SIGKILL` before proposal and in lost-response/unread-response windows
  with byte-identical recovery.
- Two asymmetric leader↔follower partition/restart/heal loops via directional
  proxies.
- Four waves of 64 waiters with bounded child-RSS and WAL allocation growth,
  plus durable ACK survival after full 3-replica restart.

Elapsed time covers the whole harness (not isolated failover latency) and does
not test gateway processes, horizontal scaling, or multi-host networks.

## Multi-Range Chaos & Endurance Soak (`soak` / `--mode=soak`)

Runs a deterministic, PCG-seeded multi-range RF3 soak across `accounts`,
`ledger_entries`, and `customers` (16–128+ ranges on 3 physical `NodeStore` +
`ExecutionLanes` + mTLS `shardservice` nodes behind a live `gateway` 2PC stack)
with continuous conservation-of-money verification, live range splits, leader
transfers, ungraceful node crash/restarts, gateway failovers, live HLC-consistent
backup + out-of-band restore verification, latency/cancel storms, and goroutine
& heap leak watchdogs:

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
