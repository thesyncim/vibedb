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
  foreign keys that reference a promoted table's primary key. Each
  declaration must state exactly the rules of the source table; promotion
  refuses a declaration that adds or omits one. Views, sequences, roles,
  columnar tables and unique secondary indexes block this path.
  [Check how procedures and triggers move](offline-promotion.md#how-procedures-and-triggers-move).
- **Failure domains.** Promotion starts three processes on one host. Losing
  that host can take all three offline. Keep a verified backup elsewhere.
- **Recovery.** Use the same build throughout. After fencing, preserve
  the winning disk and resume the existing job. Never replace the fence
  with a previous catalog.

## Recovery shortcuts

| Problem | Next step |
| --- | --- |
| Need an earlier copy | [Pick a journal position](live-snapshots.md#pick-a-restore-point) or [restore a saved version](mirror-snapshots.md#restore-a-particular-version) |
| <a id="coordinate-mirrors-on-independent-disks"></a>Mirror worker stopped | [Restart on the same disk](mirror-snapshots.md#standby-on-the-same-disk) or [coordinate separate disks](mirror-snapshots.md#coordinate-mirrors-on-independent-disks) |
| <a id="verify-handoff-under-a-network-partition"></a>Standalone transfer stalled | [Check the ledger and source fence](writer-handoff.md#recover-a-stalled-handoff) |
| Online promotion stopped | [Resume the candidate](online-promotion.md#resume-an-interrupted-online-promotion) or [recover the publisher](online-promotion.md#recover-the-fenced-publisher) |
| <a id="recover-an-interrupted-promotion"></a>Offline promotion stopped | [Inspect the destination job](offline-promotion.md#recover-an-interrupted-promotion) |
