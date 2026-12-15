# Fused-node SQL comparison method

[Benchmark methods](README.md)

Compare `--parent-ref` and `--candidate-ref` with the same workload.
The script also runs a pinned CockroachDB image. Inspect `server_argv`
in each report before attributing a difference to the code change.

| Setting | Configuration |
| --- | --- |
| Containers | Separate runs with 12 CPUs, 24 GiB of RAM and swap disabled |
| VibeDB | Three replicas and a shared node log. The candidate selects three or six physical nodes. |
| Memory | VibeDB derives defaults from the [cgroup limit](../reference/limits.md). CockroachDB gets 512 MiB each for cache and SQL memory per node. |
| Overrides | `--parent-arg` and `--candidate-arg` append flags to the corresponding command. |

The script changes CockroachDB host authentication and leaves storage
and sync settings at their defaults.

## Run

```sh
# Base 5-workload C1/C8 matrix (both orderings):
python3 scripts/bench/run-fused-node-comparison.py /abs/new/evidence \
  --candidate-ref <commit> --matrix base --vibedb-sql-ports 5432 --order both

# Full 3/6-node, 4-table, uniform/skewed, single/per-node endpoint matrix:
python3 scripts/bench/run-fused-node-comparison.py /abs/new/evidence \
  --candidate-ref <commit> --matrix all --physical-nodes 3,6 \
  --groups 4 --distributions uniform,skewed --endpoint-modes single,per-node \
  --multigroup-workloads mixed_read_update --multigroup-clients 8 \
  --vibedb-sql-ports 5432,5433,5434,5435,5436,5437 --order both

# Summarize a VibeDB report against a CockroachDB report:
python3 scripts/bench/summarize-crdb-sql.py <vibedb.json> <cockroachdb.json>
```

## Protocol and gate

- **Workloads:** PK hit, PK miss, ordered 64-row range, 16-group aggregate,
  existing-row update, and `mixed_read_update` (defaults: 8,192 rows, 20k
  point/update ops, 2k range/group ops, 1k warmup, 3 reps, C1/C8).
- **Verification:** Shared `rf3-sqlbench` binary (`integration/pgclient`)
  checks every returned field and full table contents after each trial;
  candidates capture `SIGUSR1` `rf3-diagnostics.json` deltas around each trial.
- **Promotion gate:** `manifest.json` records the thresholds (≥1.25× parent
  geomean throughput, ≤5% per-cell throughput regression, ≤10% per-cell p99
  regression, both orderings required) with status `not_evaluated`; the runner
  does not apply them. It exits non-zero when any run fails or is incomplete.
