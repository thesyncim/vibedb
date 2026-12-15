# Competitive results

[Harness](README.md) · [Methods](../../docs/benchmarks/README.md)

## Registry status: no endorsed entries

No comparison has an approved publication bundle. The [coverage table](COVERAGE.md)
lists available measurements. Pull request artifacts help diagnose regressions
and expire with CI retention. Neither supplies a result for a new revision.

Rerun the comparison on the revision you intend to describe. Keep the raw
files with the validation receipt so a reviewer can trace each number.

## Admission contract for a future result

A result belongs here only when a reviewer can reproduce the claim from:

1. a clean, exact VibeDB revision and the pinned tool/dependency graph;
2. the complete command line and raw machine-readable rows;
3. host, kernel, architecture, filesystem, storage device, and cache-control
   metadata;
4. workload, corpus, seed, document shape, cardinality, index, durability,
   storage-profile, client, warmup, operation, conditioning, and checkpoint
   configuration;
5. process/node/replica/group/shard placement and network topology for
   distributed evidence;
6. all hard-bound and diagnostic/non-publishable flags;
7. repetition count and summary method; and
8. an immutable `VALIDATED.tsv` receipt from `cmd/publishcheck`, with the raw
   artifact bundle it digests.

Keep latency, throughput, logical bytes, allocated filesystem bytes, apparent
bytes, RSS, Go heap, and process-write units separate. Link every summary row to
its raw inputs.

A validator receipt is necessary but not sufficient for a claim. The current
validator checks a fixed inventory, provenance, selected row contracts, and
digests; it does not independently verify every runner flag or establish
cross-engine equivalence. The present RF3 matrix is a single in-process group
and cannot support a horizontal-scaling claim.

See [the harness reference](README.md) for the evidence levels and current
limitations.
