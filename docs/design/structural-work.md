# Engine restructuring

This is a work plan. For current behavior and limitations see [stability](../status.md).
A shared path should let an embedded caller skip networking, consensus and durability
work entirely. Keep format compatibility and crash guarantees explicit at each boundary.

## P0

| Change | Implemented | Evidence needed to finish |
| --- | --- | --- |
| Share commit validation and application | Journal preparation and checkpointing use the same bounded workers. Replicated admission and synchronous apply reuse intent storage. | Replay identical mutations in memory, on disk and through replication. Compare rows, indexes and errors after restart. Measure heap through splits and checkpoints. |
| Reclaim immutable storage roots by reader epoch | Single-table and multi-table snapshots bind a generation under the same gate and detach references before releasing their leases. Synchronous columnar journal and physical writes share three records so one snapshot can remain pinned. Point reads pin an epoch before dereferencing a reusable record. A stable tablet can rotate between the live and previous router after older leases drain. `TestColumnarPhysicalPublicationLifetime` checks snapshot and epoch retention. `TestColumnarPhysicalPublicationOwners` checks durability and checkpoint ownership. | Extend reuse beyond single-table columnar writes. The writer leaves up to eight replaced pages eligible for cache hits when a snapshot holds the outgoing root. Older readers can reload from disk. Measure read amplification on wide tablets with multiple long-lived readers. |
| Rotate journals and persist replication cursors | A [publisher checkpoint](live-snapshots.md#restart-a-local-publisher) can resume through subsequent standalone commits, journal growth and multiple transaction groups after a checkpointed columnar split. A running proof covers multiple rotations. The source retains unpublished rows across an explicitly checkpointed publisher close. Process crash tests recover unread row and columnar commits even when newer writes overwrite unpublished rows after restart. An explicit checkpoint saves the source positions needed for retention. Oversized groups can borrow ordinary journal ranges and replay pinned spills outside writer locks. | Restart both ends at each acknowledgment. Verify no skipped or duplicate commits when the source process restarts between splits. |
| Unify ownership and recovery decisions | Direct retries and abort recovery follow the same certified split lineage. A changed catalog invalidates an in-flight receipt lookup. | Partition the coordinator. Split and transfer targets, remove the original group and verify exactly one outcome using surviving voters. |
| Share SQL execution across modes | Local cursors, replicated sessions and the gateway share the grouped output decision. | Compare types, nulls, order, errors, cancellation and transaction visibility for the same queries across modes. |

## P1

| Change | Implemented | Evidence needed to finish |
| --- | --- | --- |
| Pointer-free execution arenas | Regex queues, capture offsets and traversal stacks use three reusable scalar buffers. | Measure live and scannable heap during wide queries, under concurrency and after sessions go idle. |
| Common batches for rows, columns and graphs | Fixed-width column windows copy in bulk. SQL graph exports stream neighbor IDs through a bounded file writer. | Compare scalar and vector results for filters, projections and partial batches. Measure variable-width copies and high-degree index masks. |
| Adaptive compact secondary indexes | Tile history stores the ID once per chain. Live maps grow on new tiles, and splits reuse term workspaces. | Measure disk usage and fragmentation through ordered and shuffled inserts, deletes, ranges and rebuilds. |
| Bounded streaming operators | Grouping and duplicate removal can spill to ordered runs and apply pagination after merging. | Run joins, windows, sorts, aggregates, set operations and recursive plans beyond RAM. Verify cancellation removes spills. |
| Shared durable job lifecycle | Cleanup and resumption fence stale workers with a separate attempt for each claim. | Kill the coordinator at each transition on separate hosts. Verify takeover, cancellation, rollback and visibility from every node. |
| Shared binary codecs and validators | Trigram and range indexes share a buffered CRC32C reader. | Round-trip supported versions of each format. Reject corruption, truncation and invalid lengths before publication. |
| Automated performance budgets | CI checks unrounded whole-batch heap totals for split retention and journaled indexed replacements. | Gate steady-state heap bytes through checkpoints and replication. Track latency distributions, throughput, RSS and disk on reproducible fixtures. |

## Measuring oversized captures

Run `go test ./sql/driver -run '^$' -bench BenchmarkJournalOverflowReplay -benchmem -count=3`.
The fixture has two journals of 12,615,680 bytes each. The full case includes
the compression check and replay into a counting writer. It excludes lock
acquisition, WAL writes, sync and network transfer. Each case warms the buffers
and forces two garbage collections before timing. Use the full case for heap
regressions. The stage-only case isolates the work of freezing the ranges.

Keep cold and steady-state measurements separate. Include the cost of checkpoints,
spill and recovery. No path should require periodic background compaction to meet
its space budget.
