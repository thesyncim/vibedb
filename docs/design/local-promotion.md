# Backups, mirrors and promotion

[Documentation](../README.md) / [Design](README.md)

A **backup** gives you a copy you can restore. A **mirror** keeps that
copy up to date. A **handoff** or **promotion** moves write access and
permanently disables the original writer.

## Choose a destination

| I want to… | Start here | Main constraint |
| --- | --- | --- |
| <a id="capture-a-live-session"></a>Make a local copy while the app runs | [Save a live session](live-snapshots.md) | Writers can pause while files are copied. |
| <a id="save-sync-and-restore-offline"></a>Save or restore a closed database | [Save a version](mirror-snapshots.md) | Repeated saves read the full source. |
| <a id="mirror-across-hosts"></a>Copy completed versions over HTTPS | [Mirror snapshots](mirror-snapshots.md#mirror-across-hosts) | Polls can skip versions. |
| <a id="follow-a-durable-database"></a>Recover between snapshots | [Follow the journal](live-snapshots.md#follow-a-durable-database) | The mirror can lag committed writes. |
| <a id="transfer-a-live-database-between-hosts"></a>Switch to another standalone host | [Transfer the writer](writer-handoff.md) | Requires an independent control ledger. |
| <a id="bootstrap-rf3-from-a-live-publisher"></a>Start three replicas from a live database | [Promote online](online-promotion.md) | Clients must reconnect at cutover. |
| <a id="promote-a-database"></a>Start three replicas during downtime | [Promote offline](offline-promotion.md) | The source stays closed during preparation. |

Already running a cluster? Use the [cluster backup procedure](../operations/backup-restore.md)
to recover the whole cluster. A portable SQL export leaves out placement,
users, grants and job history.

## Check before you move

- **Schema.** Promotion accepts durable tables with primary keys, local
  exact indexes, CHECK constraints, DEFAULT and generated columns, and
  foreign keys that reference a promoted table's primary key. The source
  must hold at least one table and no view, materialized view, sequence,
  role or grant. A unique index, an index with a method
  such as `USING tin`, and an unfinished local job each block this path.
  The [offline snapshot](mirror-snapshots.md#save-sync-and-restore-offline)
  runs the same check and lists the message for each refusal.
  [Check how procedures and triggers move](offline-promotion.md#how-procedures-and-triggers-move).
- **Persistent property graphs.** Standalone snapshots preserve graph
  definitions. RF3 promotion currently transfers the tables but cannot
  transfer the graph bindings. Both promotion paths reject a catalog
  with persistent graphs before fencing the source. Save the original
  [graph declarations](../api/sql-graph.md) and a verified backup.
  If a temporary gap in graph access is acceptable, drop the bindings
  before starting promotion and recreate them on the cluster.
- **Columnar tables.** Include `USING columnar` in the matching
  declaration. During [online promotion](online-promotion.md), ordinary
  writes stream incrementally from the first insert. Opening the stream
  creates files for empty columnar tables. Direct inserts can span batches
  and continue across a verified leaf split. A missing journal window
  or an untracked physical rewrite still requires a new image.
- **Declarations.** Each `CREATE TABLE` you pass must state exactly the
  rules of the source table. Promotion compares CHECK constraints, foreign
  keys and each column's DEFAULT, generated expression, identity and
  `JSON`, `JSONB` or timestamp type, and refuses a declaration that adds,
  omits or changes one before it prepares any replica:
  `declared column "<name>" differs from the source in DEFAULT, GENERATED,
  identity or type`.
- **Failure domains.** By default all three replicas share a host. For online
  promotion you can [place voters on separate hosts](promotion-voters.md).
  Keep a verified backup elsewhere.
- **Recovery.** Use the same build throughout. After fencing, preserve
  the winning disk and resume the existing job. Never replace the fence
  with a previous catalog.
- **The source afterwards.** Opening an offline promotion's retired
  source returns `ErrDirectWriteFenced` and identifies the promotion job.
  A damaged catalog envelope still returns `ErrCatalogCorrupt`. Never
  strip the fence to resume local writes.

## Recovery shortcuts

| Problem | Next step |
| --- | --- |
| Need an earlier copy | [Pick a journal position](live-snapshots.md#pick-a-restore-point) or [restore a saved version](mirror-snapshots.md#restore-a-particular-version) |
| <a id="coordinate-mirrors-on-independent-disks"></a>Mirror worker stopped | [Restart on the same disk](mirror-snapshots.md#standby-on-the-same-disk) or [coordinate separate disks](mirror-snapshots.md#coordinate-mirrors-on-independent-disks) |
| <a id="verify-handoff-under-a-network-partition"></a>Standalone transfer stalled | [Check the ledger and source fence](writer-handoff.md#recover-a-stalled-handoff) |
| Online promotion stopped | [Resume the candidate](online-promotion.md#resume-an-interrupted-online-promotion) or [recover the publisher](online-promotion.md#recover-the-fenced-publisher) |
| <a id="recover-an-interrupted-promotion"></a>Offline promotion stopped | [Inspect the destination job](offline-promotion.md#recover-an-interrupted-promotion) |

## Tests that pin the schema check

| Claim | Test |
| --- | --- |
| A declaration that drops or changes a DEFAULT, a CHECK or a foreign-key action, or adds a rule, is refused. | `TestPromotionDeclarationParity` in [promotion_parity_test.go](../../sql/driver/promotion_parity_test.go) |
| A declaration without the source's CHECK fails and leaves no table manifest. The promoted cluster then enforces the CHECK, the foreign key, the DEFAULT and `ON DELETE CASCADE`. | `TestPromotionConstraints` in [promotion_constraints_test.go](../../cmd/vibedb/promotion_constraints_test.go) |
| An offline promotion runs end to end. | `TestPromotion` in [promotion_test.go](../../cmd/vibedb/promotion_test.go) |

`TestPromotionConstraints` needs a built shard binary and `psql`, and
skips without them.
