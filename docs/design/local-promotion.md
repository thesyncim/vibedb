# Backups, mirrors and promotion

[Documentation](../README.md) / [Design](README.md)

A **backup** produces an independent copy for later restore, a **mirror** keeps
a replica repository up to date over time, and a **handoff** or **promotion**
transfers write ownership while permanently fencing the original writer.

## Choose a destination

| Operation | Design note | Main constraint |
| --- | --- | --- |
| <a id="capture-a-live-session"></a>Local copy while the application runs | [Save a live session](live-snapshots.md) | Writers can pause while files are copied. |
| <a id="save-sync-and-restore-offline"></a>Save or restore a closed database | [Save a version](mirror-snapshots.md) | Repeated saves read the full source. |
| <a id="mirror-across-hosts"></a>Copy completed versions over HTTPS | [Mirror snapshots](mirror-snapshots.md#mirror-across-hosts) | Polls can skip intermediate versions. |
| <a id="follow-a-durable-database"></a>Recover points between snapshots | [Follow the journal](live-snapshots.md#follow-a-durable-database) | The mirror can lag committed writes. |
| <a id="transfer-a-live-database-between-hosts"></a>Move write access to another standalone host | [Transfer the writer](writer-handoff.md) | Requires an independent control ledger. |
| <a id="bootstrap-rf3-from-a-live-publisher"></a>Bootstrap three replicas from a live database | [Promote online](online-promotion.md) | Clients must reconnect at cutover. |
| <a id="promote-a-database"></a>Bootstrap three replicas during downtime | [Promote offline](offline-promotion.md) | The source remains closed during preparation. |

For an existing RF3 cluster, use the
[cluster backup procedure](../operations/backup-restore.md) to recover all
groups together. A portable SQL export omits placement, users, grants, and job
history.

## Check before you move

- **Schema.** Promotion accepts durable tables with primary keys, local exact
  indexes, `CHECK` constraints, `DEFAULT` and generated columns, and foreign
  keys referencing a promoted table's primary key. The source must contain at
  least one table and no views, materialized views, sequences, roles, or
  grants. Unique indexes, indexes with a method such as `USING tin`, and
  unfinished local jobs each block promotion. The
  [offline snapshot](mirror-snapshots.md#save-sync-and-restore-offline) runs
  the same check and lists the exact error for each refusal; see also
  [how procedures and triggers move](offline-promotion.md#how-procedures-and-triggers-move).
- **Persistent property graphs.** Standalone snapshots preserve graph
  definitions, whereas RF3 promotion transfers only the underlying tables and
  cannot migrate graph bindings. Both promotion paths reject catalogs that
  contain persistent graphs before fencing the source. Save the original
  [graph declarations](../api/sql-graph.md) and a verified backup; if a gap in
  graph access is acceptable, drop the bindings before promotion and recreate
  them on the cluster.
- **Columnar tables.** Include `USING columnar` in each matching table
  declaration. During [online promotion](online-promotion.md), ordinary writes
  stream incrementally from the first insert, opening the stream creates files
  for all empty tables, and direct inserts can span batches and cross verified
  leaf splits. A missing journal window or an untracked physical rewrite still
  requires a new image.
- **Declarations.** Each supplied `CREATE TABLE` statement must match the
  source table's exact rules. Promotion compares `CHECK` constraints, foreign
  keys, and each column's `DEFAULT`, generated expression, identity, and
  `JSON`, `JSONB`, or timestamp type before preparing any replica, refusing
  additions, omissions, or changes with
  `declared column "<name>" differs from the source in DEFAULT, GENERATED, identity or type`.
- **Failure domains.** All three replicas share one host by default. Online
  promotion supports [placing voters on separate hosts](promotion-voters.md);
  keep a verified backup off-host as well.
- **Recovery.** Run the same build throughout promotion. Once the source is
  fenced, preserve the winning disk and resume the existing job rather than
  replacing the fence with an earlier catalog.
- **Retired source.** Opening an offline promotion's retired source returns
  `ErrDirectWriteFenced` and names the promotion job, while a damaged catalog
  envelope still returns `ErrCatalogCorrupt`. Never strip the fence to resume
  local writes.

## Recovery shortcuts

| Problem | Next step |
| --- | --- |
| Restore an earlier copy | [Pick a journal position](live-snapshots.md#pick-a-restore-point) or [restore a saved version](mirror-snapshots.md#restore-a-particular-version) |
| <a id="coordinate-mirrors-on-independent-disks"></a>Mirror worker stopped | [Restart on the same disk](mirror-snapshots.md#standby-on-the-same-disk) or [coordinate separate disks](mirror-snapshots.md#coordinate-mirrors-on-independent-disks) |
| <a id="verify-handoff-under-a-network-partition"></a>Standalone transfer stalled | [Check the ledger and source fence](writer-handoff.md#recover-a-stalled-handoff) |
| Online promotion stopped | [Resume the candidate](online-promotion.md#resume-an-interrupted-online-promotion) or [recover the publisher](online-promotion.md#recover-the-fenced-publisher) |
| <a id="recover-an-interrupted-promotion"></a>Offline promotion stopped | [Inspect the destination job](offline-promotion.md#recover-an-interrupted-promotion) |

## Tests that pin the schema check

| Claim | Test |
| --- | --- |
| A declaration that drops or changes a DEFAULT, a CHECK or a foreign-key action, or adds a rule, is refused. | `TestPromotionDeclarationParity` in [promotion_parity_test.go](../../clusterdriver/promotion_parity_test.go) |
| A declaration without the source's CHECK fails and leaves no table manifest. The promoted cluster then enforces the CHECK, the foreign key, the DEFAULT and `ON DELETE CASCADE`. | `TestPromotionConstraints` in [promotion_constraints_test.go](../../cmd/vibedb/promotion_constraints_test.go) |
| An offline promotion runs end to end. | `TestPromotion` in [promotion_test.go](../../cmd/vibedb/promotion_test.go) |

`TestPromotionConstraints` requires a built shard binary and `psql`, and skips
when either is unavailable.
