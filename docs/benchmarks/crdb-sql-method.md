# RF3 SQL comparison method

[Benchmark methods](README.md)

Run the same SQL workload against VibeDB RF3 and CockroachDB on a shared
native volume. The script pins the CockroachDB image by digest. Both runs
use loopback SQL and inter-node TLS inside a Linux container with 12 CPUs
and 24 GiB of memory.

Inspect the launch arguments and sync settings before reporting a durability
comparison. The manifest records the intended settings without verifying
the effective configuration.

## Run

```sh
python3 scripts/bench/run-crdb-sql-comparison.py /abs/new/evidence-dir
python3 scripts/bench/run-crdb-sql-comparison.py /abs/new/indexed-evidence \
  --indexes pack-leading --rows 10000000 --timeout 4h --no-verify-every-trial
```

Use `--order crdb-first` to reverse engine order.

## Engine configuration

Both engines share the container's 12 CPUs and 24 GiB `--memory` limit and
run one after the other.

- **CockroachDB:** three `cockroach start` processes, each with
  `--cache=512MiB --max-sql-memory=512MiB`. The script changes one cluster
  setting (host-based authentication) and no storage or sync setting.
- **VibeDB:** `vibedb cluster dev --root /data/vibe --replicas 3
  --pg-listen 127.0.0.1:5432 --diagnostics-on-exit`, plus `--node-log` when
  the runner is given `--node-log`. The script passes no cache, memory, or
  sync flag and sets no `GOMEMLIMIT`, so every process runs with its default
  memory admission and Go soft limit, which derive from the container's
  cgroup limit ([limits](../reference/limits.md#process-memory-and-file-descriptors)),
  and every durable store with its default resident page cache.
- The script sets no flag or cluster setting that disables or relaxes sync
  on either engine.

## Workloads and verification

- **Schema:** PK-only (`id`, `bucket`, `score`, 256-byte `payload`; default
  8,192 rows, up to 10M) or `--indexes pack-leading|pack-nonleading` adding
  `shared`/`a`/`b` and two compound indexes. CockroachDB runs `ANALYZE` and
  verifies RF3 ranges before timing.
- **Closed-loop workloads (C1 & C8, 3 reps):** PK hit, PK miss, 64-row range,
  16-group count/sum aggregate, and `update_existing` (20k point/update ops,
  2k range/group ops, 1k warmup) via unnamed PostgreSQL extended
  Parse/Bind/Execute.
- **`update_existing`:** each client increments `score` on its own row
  (`id = client`) for every operation, so the rows are disjoint across
  clients but each client updates a single row. At one client the workload
  is single-key serialization: 21,000 increments of one row, each waiting for
  the previous one's commit. At eight clients it is eight such chains on
  eight rows. It measures commit latency on a hot row, not throughput across
  the key space (`update_uniform` spreads keys).
- **Verification:** Checks every returned row and verifies full table contents
  after each trial (`--no-verify-every-trial` verifies once after all trials);
  never discards failed trials or retries unknown writes. Each verification
  opens its own connection, so no connection waits idle across a trial and a
  server's idle-session limit cannot fail one.
- **Host contention:** each measured trial records the container's cgroup v2
  `cpu.stat` throttling (`nr_throttled`, `throttled_usec`) and the
  `cpu.pressure` and `io.pressure` stall totals as `host_contention`. A trial
  is contended when the container was CPU-throttled during it; the summary
  marks such a rate with `*` and lists the trials, and the runner prints the
  count per engine. A host without cgroup v2 (such as a macOS host running
  the client outside Docker) is reported as not measured, never as quiet.
  Single-host diagnostic baseline only (not multi-host or scale-out proof).
