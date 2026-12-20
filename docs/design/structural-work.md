# Engine restructuring

This is a work plan. For current behavior and limitations see [stability](../status.md).
A shared path should let an embedded caller skip networking, consensus and durability
work entirely. Keep format compatibility and crash guarantees explicit at each boundary.

## P0

| Change | Evidence needed to finish |
| --- | --- |
| Share commit validation and application | Replay the same mutations through memory, durable storage and replication. Compare rows, index entries and errors after restart. Measure heap bytes over many commits, including occasional growth. |
| Reclaim immutable storage roots by reader epoch | Hold old snapshots through publication and retirement. Verify that readers never see reused storage and that memory falls after the last reader leaves. |
| Rotate journals and persist replication cursors | Keep writes running beyond several journal capacities. Restart both ends at every acknowledgment boundary and check for skipped or duplicate commits. |
| Unify ownership and recovery decisions | Partition a coordinator, split and transfer its targets, remove the original group and recover from surviving voters. Verify exactly one outcome. |
| Share SQL execution across modes | Run the same queries and error cases locally and across shards. Compare types, nulls, order, cancellation and transaction visibility. |

## P1

| Change | Evidence needed to finish |
| --- | --- |
| Pointer-free execution arenas | Measure live and scannable heap for wide statements, concurrent sessions and idle sessions after a burst. |
| Common batches for rows, columns and graphs | Check scalar and vector results for filters, projections and partial batches. Measure conversion and copying costs. |
| Adaptive compact secondary indexes | Compare ordered and shuffled inserts, deletes, ranges and rebuilds. Measure disk use including fragmentation. |
| Bounded streaming operators | Run joins, windows, sorts and aggregates beyond RAM. Check cancellation releases spills. |
| Shared durable job lifecycle | Kill the coordinator at each transition. Verify takeover, cancellation, rollback and visibility from every node. |
| Shared binary codecs and validators | Round-trip supported versions and reject truncation, corruption and invalid lengths before publication. |
| Automated performance budgets | Gate steady-state heap bytes and allocations. Track latency distributions, throughput, RSS and disk on reproducible fixtures. |

Keep cold and steady-state measurements separate. Include the cost of checkpoints,
spill and recovery. No path should require periodic background compaction to meet
its space budget.
