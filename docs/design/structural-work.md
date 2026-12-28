# Engine restructuring

[Documentation](../README.md) / [Design](README.md) / Engine restructuring

This document tracks planned engine changes and the verification required to
mark them complete; current behavior and limitations are documented in
[stability](../status.md). The guiding constraint is that embedded callers
should bypass networking, consensus, and durability overhead completely, while
format compatibility and crash guarantees stay explicit at every boundary.

## P0

| Change | Implemented | Evidence needed to finish |
| --- | --- | --- |
| Share commit validation and application | Journal preparation and checkpointing share the same bounded workers; replicated admission and synchronous apply reuse intent storage. | Replay identical mutations in memory, on disk, and through replication, comparing rows, indexes, and errors after restart. Measure heap usage through splits and checkpoints. |
| Reclaim immutable storage roots by reader epoch | Single-table and multi-table snapshots bind a generation under the same gate and detach references before releasing leases. Synchronous columnar journal and physical writes share three records so one snapshot can stay pinned. Point reads pin an epoch before dereferencing reusable records, and a stable tablet rotates between the live and previous router after older leases drain. `TestColumnarPhysicalPublicationLifetime` checks snapshot and epoch retention; `TestColumnarPhysicalPublicationOwners` checks durability and checkpoint ownership. | Extend reuse beyond single-table columnar writes. Writers leave up to eight replaced pages eligible for cache hits while a snapshot holds the outgoing root, while older readers reload from disk. Measure read amplification on wide tablets with multiple long-lived readers. |
| Rotate journals and persist replication cursors | A [publisher checkpoint](live-snapshots.md#restart-a-local-publisher) resumes across subsequent standalone commits, journal growth, and multiple transaction groups after a checkpointed columnar split, including across multiple rotations. The source retains unpublished rows across an explicitly checkpointed close, and process crash tests recover unread row and columnar commits even when later writes overwrite them after restart. Explicit checkpoints persist the source positions needed for retention, and oversized groups borrow ordinary journal ranges and replay pinned spills outside writer locks. | Restart both ends at each acknowledgment and verify zero skipped or duplicate commits when the source restarts between splits. |
| Unify ownership and recovery decisions | Direct retries and abort recovery follow the same certified split lineage, and a catalog change invalidates in-flight receipt lookups. | Partition the coordinator, split and transfer targets, remove the original group, and verify a single outcome using surviving voters. |
| Share SQL execution across modes | Local cursors, replicated sessions, and the gateway share the grouped output decision. | Compare types, nulls, ordering, errors, cancellation, and transaction visibility for identical queries across modes. |

## P1

| Change | Implemented | Evidence needed to finish |
| --- | --- | --- |
| Pointer-free execution arenas | Regex queues, capture offsets, and traversal stacks reuse three scalar buffers. | Measure live and scannable heap during wide queries, under concurrency, and after sessions go idle. |
| Common batches for rows, columns, and graphs | Fixed-width column windows copy in bulk, and SQL graph exports stream neighbor IDs through a bounded file writer. | Compare scalar and vector results for filters, projections, and partial batches; measure variable-width copies and high-degree index masks. |
| Adaptive compact secondary indexes | Tile history stores each ID once per chain, live maps grow on new tiles, and splits reuse term workspaces. | Measure disk usage and fragmentation across ordered and shuffled inserts, deletes, ranges, and rebuilds. |
| Bounded streaming operators | Grouping and duplicate removal spill to ordered runs and apply pagination after merging. | Run joins, windows, sorts, aggregates, set operations, and recursive plans beyond RAM, verifying cancellation removes spills. |
| Shared durable job lifecycle | Cleanup and resumption fence stale workers with a distinct attempt per claim. | Kill the coordinator at each transition across separate hosts and verify takeover, cancellation, rollback, and visibility from every node. |
| Shared binary codecs and validators | Trigram and range indexes share a buffered CRC32C reader. | Round-trip all supported format versions, rejecting corruption, truncation, and invalid lengths before publication. |
| Automated performance budgets | CI tracks unrounded whole-batch heap totals for split retention and journaled indexed replacements. | Gate steady-state heap bytes through checkpoints and replication; track latency distributions, throughput, RSS, and disk on reproducible fixtures. |

## Measuring oversized captures

Run `go test ./sql/driver -run '^$' -bench BenchmarkJournalOverflowReplay -benchmem -count=3`.
The fixture contains two 12,615,680-byte journals. The full benchmark includes
the compression check and replay into a counting writer while excluding lock
acquisition, WAL writes, sync, and network transfer; the stage-only variant
isolates freezing the ranges. Each case warms buffers and triggers two garbage
collections before timing, so use the full case to catch heap regressions.

Keep cold and steady-state measurements separate and account for checkpoints,
spill, and recovery. No path should depend on periodic background compaction
to stay within its space budget.
