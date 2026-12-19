# Compare replicated SQL on one host

[Documentation](../README.md) / [Benchmark recipes](README.md) · [Runner](../../scripts/bench/run-crdb-sql-comparison.py)

This comparison measures a SQL client talking to two three-replica
clusters in turn. Both use a shared native volume, loopback SQL and
inter-node TLS in a Linux container with 12 CPUs and 24 GiB of RAM.
It cannot predict performance across hosts.

## Run

You need Docker, Python 3 and Go 1.27. The runner creates one uniquely
named container and volume, removes both when it ends, and contacts no
database on the host. It pulls a CockroachDB image pinned by digest
(`v26.3.1`) and a `golang:1.27-bookworm` image.

Choose a fresh absolute output directory for each run. Start with the
small workload. The indexed example loads ten million rows and allows
four hours.

```sh
python3 scripts/bench/run-crdb-sql-comparison.py /abs/new/evidence-dir
python3 scripts/bench/run-crdb-sql-comparison.py /abs/new/indexed-evidence \
  --indexes pack-leading --rows 10000000 --timeout 4h --no-verify-every-trial
```

Use `--order crdb-first` to reverse engine order. The runner exits with
status 0 only if both engines finished without a failure.

## What a run leaves behind

| File in the output directory | Contents |
| --- | --- |
| `manifest.json` | What the runner requested: images, limits (12 CPUs, 24 GiB), workloads, clients and flags. |
| `raw/vibedb.json`, `raw/cockroachdb.json` | One record per trial, including `host_contention`. |
| `vibedb-client.log`, `cockroachdb-client.log` | The client's raw output for each engine. |
| `raw/<engine>-storage.txt`, `raw/<engine>-storage-detail.txt` | `du` of each engine's data after its run. |
| `raw/<engine>-processes.txt`, `raw/platform.txt` | The processes that ran, the kernel, the volume's filesystem type and the cgroup limits. |
| `exit-codes.json` | Each engine's client exit status. A missing engine or a nonzero value means the run failed. |

On the terminal, each engine prints `exit=<status>` and one line about
contention: `no CPU throttling in <n> measured trials`, `<k> of <n>
trials contended (CPU-throttled): ...` or `host contention not measured`.

## Engine configuration

Check the effective sync settings and launch arguments before reporting
a durability comparison. The manifest records what the runner requested.
It leaves storage synchronization at the default for both engines.

| Engine | What the runner starts |
| --- | --- |
| CockroachDB | A digest-pinned image with three `cockroach start` processes. Each gets `--cache=512MiB --max-sql-memory=512MiB`. Only host-based authentication changes. |
| VibeDB | `vibedb cluster dev --root /data/vibe --replicas 3 --pg-listen 127.0.0.1:5432 --diagnostics-on-exit`. Pass `--node-log` to enable a shared node log. |

VibeDB uses the default resident page cache. Each process derives
[memory admission and its Go soft limit](../reference/limits.md#process-memory-and-file-descriptors)
from the container cgroup. The runner sets no `GOMEMLIMIT`.

## Workloads and verification

The default table has 8,192 rows with `id`, `bucket`, `score` and a
256-byte `payload`. Set `--rows` up to 10 million. The `pack-leading`
and `pack-nonleading` index options add `shared`, `a`, `b` and two
compound indexes. CockroachDB runs `ANALYZE` and verifies three replicas
per range before timing.

Each client waits for a response before issuing its next request through
PostgreSQL's unnamed Parse/Bind/Execute protocol. Run three repetitions
at one and eight clients, with 1,000 warmups.

| Query | Measured operations |
| --- | ---: |
| Primary-key hit or miss | 20,000 each |
| Range returning 64 rows | 2,000 |
| Count and sum over 16 groups | 2,000 |
| Increment one existing score | 20,000 |

**Interpret updates by key distribution.** In `update_existing`, client
`i` increments row `i`. One client serializes 21,000 increments including
warmup. Eight clients repeat that pattern on eight disjoint rows.
Choose `update_uniform` to spread writes across the key space.

The client checks every returned row. A new connection verifies the
entire table after each trial, avoiding idle-session expiry. With
`--no-verify-every-trial` the full check runs once at the end. Keep
failed trials and never retry writes with unknown outcomes.

## Read the contention report

A star beside a rate means cgroup v2 reported CPU throttling during
a trial. Find the affected trials in the summary, then inspect
`host_contention` for `cpu.stat` deltas (`nr_throttled` and
`throttled_usec`) and stall totals from `cpu.pressure` and `io.pressure`.
When cgroup v2 is unavailable the report says so. Treat contention as
unknown in that case.
