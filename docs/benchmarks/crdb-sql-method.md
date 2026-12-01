# RF3 SQL comparison method

[Benchmark methods](README.md)

`scripts/bench/run-crdb-sql-comparison.py` compares VibeDB RF3 against
CockroachDB v26.3.1 (pinned by digest) inside a single 12-CPU / 24 GiB Linux
Docker container on the same native volume with loopback SQL and inter-node TLS
enabled. The run manifest's method string says no durability setting is
disabled; the script records that, it does not check it.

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
  16-group count/sum aggregate, and disjoint-key computed updates (20k
  point/update ops, 2k range/group ops, 1k warmup) via unnamed PostgreSQL
  extended Parse/Bind/Execute.
- **Verification:** Checks every returned row and verifies full table contents
  after each trial (`--no-verify-every-trial` verifies once after all trials);
  never discards failed trials or retries unknown writes.
  Single-host diagnostic baseline only (not multi-host or scale-out proof).
