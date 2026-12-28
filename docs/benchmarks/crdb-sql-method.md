# Compare replicated SQL on one host

[Documentation](../README.md) / [Benchmark recipes](README.md) · [Runner](../../scripts/bench/run-crdb-sql-comparison.py)

This harness runs the same SQL client sequentially against two three-replica
clusters inside a single Linux container provisioned with 12 CPUs and 24 GiB
of RAM. Both clusters share a native volume, communicate with the client over
loopback SQL, and use inter-node TLS. Because all replicas execute on one host,
the results reflect single-host replication overhead rather than cross-host
network latency.

## Run

Running the harness requires Docker, Python 3, and Go 1.27. The runner creates
one uniquely named container and volume, cleans up both on exit, and never
contacts any database on the host. It pulls a digest-pinned CockroachDB image
(`v26.3.1`) alongside `golang:1.27-bookworm`.

Pass a fresh absolute output directory for each invocation. Start with the
default workload before running the indexed variant, which loads ten million
rows and allows up to four hours.

```sh
python3 scripts/bench/run-crdb-sql-comparison.py /abs/new/evidence-dir
python3 scripts/bench/run-crdb-sql-comparison.py /abs/new/indexed-evidence \
  --indexes pack-leading --rows 10000000 --timeout 4h --no-verify-every-trial
```

Pass `--order crdb-first` to run CockroachDB before VibeDB. The runner exits
with status 0 only when both engines complete without failure.

## Output artifacts

| File in the output directory | Contents |
| --- | --- |
| `manifest.json` | Requested images, resource limits (12 CPUs, 24 GiB), workloads, client counts, and flags. |
| `raw/vibedb.json`, `raw/cockroachdb.json` | Per-trial records, including `host_contention` metrics. |
| `vibedb-client.log`, `cockroachdb-client.log` | Raw client stdout and stderr for each engine. |
| `raw/<engine>-storage.txt`, `raw/<engine>-storage-detail.txt` | `du` output for each engine's data directory after completion. |
| `raw/<engine>-processes.txt`, `raw/platform.txt` | Process lists, kernel version, volume filesystem type, and cgroup limits. |
| `exit-codes.json` | Client exit status for each engine; a missing entry or nonzero value indicates failure. |

For each engine, the terminal summary prints `exit=<status>` followed by a
contention line: `no CPU throttling in <n> measured trials`, `<k> of <n>
trials contended (CPU-throttled): ...`, or `host contention not measured`.

## Engine configuration

Verify effective sync settings and launch arguments before publishing a
durability comparison. The manifest records what the runner requested, leaving
storage synchronization at each engine's default.

| Engine | Launch configuration |
| --- | --- |
| CockroachDB | Digest-pinned image running three `cockroach start` processes, each with `--cache=512MiB --max-sql-memory=512MiB`. Only host-based authentication is modified. |
| VibeDB | `vibedb cluster dev --root /data/vibe --replicas 3 --pg-listen 127.0.0.1:5432 --diagnostics-on-exit`. Pass `--node-log` to enable a shared node log. |

VibeDB runs with its default resident page cache and no explicit `GOMEMLIMIT`,
deriving [memory admission and its Go soft limit](../reference/limits.md#process-memory-and-file-descriptors)
directly from the container cgroup.

## Workloads and verification

The default table contains 8,192 rows with `id`, `bucket`, `score`, and a
256-byte `payload`, and `--rows` scales the load up to 10 million rows. The
`pack-leading` and `pack-nonleading` index options add columns `shared`, `a`,
and `b` together with two compound indexes. Before timing begins, CockroachDB
runs `ANALYZE` and verifies that every range has three replicas.

Each client executes synchronously over PostgreSQL's unnamed
Parse/Bind/Execute protocol, running three repetitions at one and eight
clients after 1,000 warmup operations.

| Query | Measured operations |
| --- | ---: |
| Primary-key hit or miss | 20,000 each |
| Range returning 64 rows | 2,000 |
| Count and sum over 16 groups | 2,000 |
| Increment one existing score | 20,000 |

**Account for key distribution when interpreting updates.** In
`update_existing`, client `i` repeatedly increments row `i`, so one client
serializes 21,000 increments including warmup while eight clients repeat that
pattern on eight disjoint rows. Use `update_uniform` to distribute writes
across the full key space instead.

The client validates every returned row, and a fresh connection verifies the
entire table after each trial so idle-session expiry cannot interfere. Passing
`--no-verify-every-trial` defers that full verification until the end of the
run. Retain failed trials in the output directory and never retry writes whose
outcome is unknown.

## Reading the contention report

An asterisk next to a reported rate indicates that cgroup v2 recorded CPU
throttling during that trial. Identify the affected trials in the summary and
inspect their `host_contention` objects for `cpu.stat` deltas (`nr_throttled`
and `throttled_usec`) along with stall totals from `cpu.pressure` and
`io.pressure`. When cgroup v2 metrics are unavailable, the summary reports
that explicitly and contention should be treated as unknown.
