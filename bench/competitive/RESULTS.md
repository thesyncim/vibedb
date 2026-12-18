# Competitive results

[Harness](README.md) · [Methods](../../docs/benchmarks/README.md)

## Registry status: no endorsed entries

No cross-engine comparison has completed publication review. The
[coverage matrix](COVERAGE.md) lists experiments you can run today.
PR artifacts are temporary and can help diagnose a regression. Rerun
the experiment on the exact revision you plan to describe.

## Admission contract for a future result

A reviewer should be able to start with a single summary row, find the
raw measurements and repeat the run. Keep these records together.

| Record | Include |
| --- | --- |
| Build | Clean commit, pinned dependencies and tools, complete command line |
| Host | Architecture, kernel, filesystem, device and cache controls |
| Data | Corpus, seed, document shape, cardinality and indexes |
| Workload | Operations, client count, warmup, conditioning, checkpoints, durability and storage profile |
| Deployment | Process, node, shard, Raft group and replica placement, plus network topology |
| Measurement | All limits and diagnostic flags, repetition count, summary method and raw machine-readable rows |
| Validation | Immutable artifact bundle and matching `VALIDATED.tsv` from `cmd/publishcheck` |

Report latency and throughput separately. For storage, distinguish
logical data, apparent file size, allocated blocks and process write
traffic. For memory, report process RSS separately from the Go heap.

The validator checks inventory, provenance, selected row fields and
digests. A reviewer still needs to compare flags and decide whether
the engines did equivalent work. The RF3 case runs one group in one
process. A scaling claim requires a separate multi-node experiment.
