# Compare two builds on physical nodes

[Documentation](../README.md) / [Benchmark recipes](README.md) · [Runner](../../scripts/bench/run-fused-node-comparison.py)

Use this harness to evaluate changes affecting how a single node hosts multiple
replica groups. It runs the same workload with each VibeDB revision going first
in turn, and it also includes a pinned CockroachDB image by default.

| Setting | Configuration |
| --- | --- |
| Containers | Separate runs with 12 CPUs, 24 GiB of RAM, and swap disabled. |
| VibeDB | Three replicas with a shared node log; the candidate can run on three or six physical nodes. |
| Memory | VibeDB derives defaults from the [cgroup limit](../reference/limits.md). CockroachDB receives 512 MiB for cache and 512 MiB for SQL memory per node. |
| Overrides | `--parent-arg` and `--candidate-arg` append flags to the matching server command. |

The script adjusts CockroachDB host authentication only and leaves storage and
synchronization settings at their defaults for both engines.

## Run

Running the comparison requires Docker, Python 3, and Go 1.27. The runner
checks out a detached worktree for each revision, builds all server and client
binaries before the first timed run, and isolates every engine, order, and case
on a fresh Docker volume. Because all processes share one host, a six-node
configuration represents six processes on one machine rather than six physical
hosts.

Set `parent` and `candidate` to the two commits under test (the example below
compares the previous commit with `HEAD`), and write the base and expanded
matrices to separate evidence directories.

```sh
parent=$(git rev-parse HEAD^)
candidate=$(git rev-parse HEAD)
out=$(mktemp -d)

python3 scripts/bench/run-fused-node-comparison.py "$out/base" \
  --parent-ref "$parent" --candidate-ref "$candidate" --matrix base \
  --vibedb-sql-ports 5432 --order both
```

The expanded matrix runs across three and six physical nodes with four tables,
comparing uniform and skewed traffic sent through either a single endpoint or
one endpoint per node.

```sh
python3 scripts/bench/run-fused-node-comparison.py "$out/full" \
  --parent-ref "$parent" --candidate-ref "$candidate" --matrix all \
  --physical-nodes 3,6 --groups 4 --distributions uniform,skewed \
  --endpoint-modes single,per-node --multigroup-workloads mixed_read_update \
  --multigroup-clients 8 --vibedb-sql-ports 5432,5433,5434,5435,5436,5437 \
  --order both
```

## Protocol and gate

The [base workloads](crdb-sql-method.md#workloads-and-verification) measure
point hits, misses, ordered ranges, aggregates, and updates at one and eight
clients, while the expanded matrix adds `mixed_read_update`. The shared
`rf3-sqlbench` client in `integration/pgclient` validates every returned field
and verifies the full table after each trial.

Before attributing differences to the candidate build, inspect `server_argv` in
both reports and review the candidate's `SIGUSR1` diagnostics in
`rf3-diagnostics.json`. To summarize a pair of JSON reports directly, pass the
VibeDB file first:

```sh
python3 scripts/bench/summarize-crdb-sql.py vibedb.json cockroachdb.json
```

**A zero exit status only confirms that the matrix completed.** The runner
exits nonzero on failures or incomplete runs, and it records `not_evaluated` in
`manifest.json` for the performance gate. Evaluate the criteria below
separately across both run orders.

| Criterion | Required result |
| --- | --- |
| Geometric mean throughput | At least 1.25 times the parent |
| Throughput per case | No more than 5% lower |
| p99 latency per case | No more than 10% higher |
