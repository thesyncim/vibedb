# Compare two builds on physical nodes

[Documentation](../README.md) / [Benchmark recipes](README.md) · [Runner](../../scripts/bench/run-fused-node-comparison.py)

Use this test when a change affects how a node hosts several replica
groups. Run the same workload with each revision first in turn. The
runner also includes a pinned CockroachDB image by default.

| Setting | Configuration |
| --- | --- |
| Containers | Separate runs with 12 CPUs, 24 GiB of RAM and swap disabled |
| VibeDB | Three replicas and a shared node log. The candidate selects three or six physical nodes. |
| Memory | VibeDB derives defaults from the [cgroup limit](../reference/limits.md). CockroachDB gets 512 MiB each for cache and SQL memory per node. |
| Overrides | `--parent-arg` and `--candidate-arg` append flags to the corresponding command. |

The script changes CockroachDB host authentication and leaves storage
and sync settings at their defaults.

## Run

You need Docker, Python 3 and Go 1.27. The runner creates a detached
worktree for each revision, builds every server and client binary before
the first timed run, and gives each engine, order and case a fresh Docker
volume. All processes share one host: six nodes here are six processes,
not six machines.

Set `parent` and `candidate` to the two commits you want to compare.
These examples use the previous commit and the current checkout's
commit. Keep the two evidence directories separate.

```sh
parent=$(git rev-parse HEAD^)
candidate=$(git rev-parse HEAD)
out=$(mktemp -d)

python3 scripts/bench/run-fused-node-comparison.py "$out/base" \
  --parent-ref "$parent" --candidate-ref "$candidate" --matrix base \
  --vibedb-sql-ports 5432 --order both
```

Expand to three and six physical nodes with four tables. Compare uniform
and skewed traffic through a single endpoint and through one endpoint
per node.

```sh
python3 scripts/bench/run-fused-node-comparison.py "$out/full" \
  --parent-ref "$parent" --candidate-ref "$candidate" --matrix all \
  --physical-nodes 3,6 --groups 4 --distributions uniform,skewed \
  --endpoint-modes single,per-node --multigroup-workloads mixed_read_update \
  --multigroup-clients 8 --vibedb-sql-ports 5432,5433,5434,5435,5436,5437 \
  --order both
```

## Protocol and gate

The [base workloads](crdb-sql-method.md#workloads-and-verification)
measure hits, misses, ordered ranges, aggregates and updates with one
and eight clients. The expanded run adds `mixed_read_update`.
The shared `rf3-sqlbench` client in `integration/pgclient` checks every
returned field and verifies the table after each trial.

Inspect `server_argv` in both reports and the candidate's `SIGUSR1`
diagnostics in `rf3-diagnostics.json` before attributing changes to
the new build. To compare a pair of reports, pass the VibeDB file first.

```sh
python3 scripts/bench/summarize-crdb-sql.py vibedb.json cockroachdb.json
```

**A successful exit means the matrix completed.** The runner exits
nonzero on failure or incomplete runs. It records `not_evaluated` in
`manifest.json` for the performance criteria. Evaluate them separately
using both orders.

| Criterion | Required result |
| --- | --- |
| Geometric mean throughput | At least 1.25 times the parent |
| Throughput per case | No more than 5% lower |
| p99 latency per case | No more than 10% higher |
