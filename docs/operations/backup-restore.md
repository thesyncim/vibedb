# Back up and restore RF3 data

[Documentation](../README.md) / [Operations](README.md) / Backup and restore

Export a running RF3 cluster as a certified **vector of per-group Raft cuts**
(not a global point-in-time snapshot), and restore it into a fresh cluster with
brand-new identities. Same-build only: every backup certificate records the
writing build's wire and disk grammar identities (`internal/buildgate`), and
restore compares both with the running build before it reads any artifact,
refusing a mismatch with `clusterbackup: backup was written by a different
build` followed by both identities. See
[backup internals](../design/backup-restore.md) for protocol design.

## Configure live backup

Requires a replicated-catalog mTLS gateway with `-replica-control-manifest` and
a server-local absolute repository (configured automatically on node 1 by
`vibedb cluster dev` at `<root>/backups`):

```sh
vibedb-gateway serve <replicated-catalog-and-TLS-options> \
  -replica-control-manifest /etc/vibedb/replica-control.vibejson \
  -backup-repository /var/lib/vibedb/backups \
  -backup-max-backups 16 \
  -backup-max-artifacts 4096 \
  -backup-max-artifact-bytes 68719476736 \
  -backup-max-disk-bytes 274877906944
```

## Start and inspect a backup

Send canonical newline-delimited JSON over the gateway mTLS listener with a
`backup`-capable principal (`backup_id` is a 64-hex idempotency key; always
reuse the **same** ID on retry):

```json
{"op":"backup","backup_id":"0101010101010101010101010101010101010101010101010101010101010101"}
{"op":"backup_status","backup_id":"0101010101010101010101010101010101010101010101010101010101010101"}
```

Each group leader takes a `ReadIndex` cut and streams a two-pass artifact
(`backup_scan_bytes = 2 × backup_logical_bytes`). Before certifying, the
gateway requires every group's cut to carry exactly the ownership epoch, owned
key range, and schema generation of the catalog route it certifies, and
re-reads the catalog to confirm its generation and digest are unchanged. A
split, merge, move, or schema change committed during collection discards that
collection (nothing is published or recorded) and starts again from a fresh
inventory; after 3 attempts the request fails with
`gateway: catalog changed during backup collection`. Retry later with the
same `backup_id`. A `backup_id` whose collection was already recorded against
an inventory the catalog has since replaced fails with the same error; use a
new ID. The repository publishes the
**certificate last**; orphan drafts before certificate publication have no
authority, and replay after certificate publication is idempotent. Never delete
repository files by hand.

## List and release backups

The repository is bounded (`-backup-max-*`); a full repository refuses new
backups. Release one with the same `backup`-capable principal:

```json
{"op":"backup_list"}
{"op":"backup_release","backup_id":"0101010101010101010101010101010101010101010101010101010101010101"}
```

`backup_list` returns `backups`, one entry per published backup with its
`backup_id`, `backup_proof` (certificate digest), `catalog_generation`,
`groups`, and `bytes`. `backup_release` answers `"backup_released":true` and
the released `backup_proof`. Release is crash-safe: the certificate is renamed
to a deletion marker and synced before any artifact is unlinked, and opening
the repository finishes an interrupted release. The catalog keeps the backup
operation record; retrying `backup` with a released `backup_id` fails, so use a
new ID.

Releasing a backup that a restore is reading is safe. An artifact a restore
already opened keeps its bytes (release unlinks names and never truncates an
open file), and restore activation reads only its own verified staging copy,
which release never touches. A restore that has not yet opened an artifact
fails with `clusterbackup: backup not found`.

With the gateway stopped, the same operations run offline against the
repository directory; the repository's writer lock refuses them while a
gateway holds it:

```sh
vibedb-gateway backup-repository list -repository /var/lib/vibedb/backups
vibedb-gateway backup-repository release -repository /var/lib/vibedb/backups \
  -backup-id 0101010101010101010101010101010101010101010101010101010101010101
```

Pass the gateway's `-backup-max-*` values as `-max-backups`, `-max-artifacts`,
`-max-artifact-bytes`, and `-max-disk-bytes` when they differ from the
defaults.

## Restore into fresh identities

Restore requires a target trust domain whose cluster id and cluster
incarnation pair differs from the source's: artifact admission and staging
refuse a target that matches both, so a target may keep the source cluster id
with a new incarnation. Every target group must differ from its source group,
and no target group may reuse any source shard incarnation or group id; target
members, nodes, and stores are fresh and unique within the operation. Source
serving authority is never reused. A restore does not fence the source cluster:
it keeps running, and the restored cluster is an independent fork in a
different trust domain. Build the sealed operation and schema
set via `internal/clusterrestore`, then run:

1. **Materialize each group ordinal (0..N-1):**

   ```sh
   vibedb-operator restore-group \
     -root /abs/private/restore \
     -template /abs/private/restore-schema.vibejson \
     -operation /abs/private/restore-operation.bin \
     -artifact /abs/private/certified-artifact \
     -group-ordinal 0
   ```

2. **Adopt each restored replica** (after provisioning fresh TLS/WAL keys):

   ```sh
   vibedb-operator adopt-restore -manifest /abs/private/prepare-restored-member.vibejson
   ```

3. **Start all `serve-rf3` processes** (they start **closed** to traffic), then
   **activate** with a `restore_activate`-capable gateway:

   ```sh
   vibedb-gateway restore-activate -manifest /abs/private/restore-activation.vibejson
   ```

Before it installs any group root itself, opens a target-catalog session,
publishes the activation witness, or grants serving, `restore-activate` audits
every global index
the sealed target catalog declares against the certified artifacts: the stored
index entries must equal exactly the entries the base rows imply, across all
groups. A disagreement (a base row without its entry, an orphan entry, a stale
locator, a foreign fence marker) or a global-index relation the catalog does
not declare as a ready index refuses activation with
`gateway: restored global index disagrees with its base relation`, naming the
index, its relation, its base table, and up to 16 keys. The audit reads every
artifact once more (twice when it must name keys). Roots already built by
`vibedb-operator restore-group` stay closed when the audit refuses. Local exact
indexes are not copied: restore rebuilds them from the restored rows.

Activation writes one activation witness into the target catalog RF3 group,
confirms it via a separate `ReadIndex` read, and installs process-local serving
grants (a restarted replica re-observes before serving). On interruption, rerun
the byte-identical manifest and journals.

## Raft log archiving and WAL export

`serve-node` and `serve-rf3` archive every committed Raft log entry of every
group the node hosts when `-pitr-archive-dir` or `-pitr-s3-bucket` is set.
`internal/pitr` writes SHA-256-chained `VPIT` segments to a local filesystem
(`store_file.go`) or an S3-compatible bucket signed with SigV4 (`store_s3.go`).
Legacy `vibedb-shard serve` has no Raft log and refuses these flags.

The archive holds raw Raft entry bytes keyed by group and index. It is **not**
a database backup. Its only base is a metadata-only genesis manifest, so data
written before archiving began is absent, and no code replays entries into a
store. `vibedb cluster pitr export` writes verified records to a directory
(`wal_export.vpit`, `export_manifest.vibejson`, `base/`); it cannot rebuild a
database. Use the live backup above to recover data
([CLI](../reference/cli.md#pki-policy-and-version)).

- **One prefix per node.** An archiver claims its directory or S3 prefix for
  the identity `cluster-<id>/node-<id>` from its peer certificate. A second
  identity is refused at startup (`ErrArchiveOwnedByOther`), so give every
  node its own directory or `-pitr-s3-prefix`.
- **Group set.** Each flush reconciles the archived groups with the node log's
  group catalog, so placements, split children, and reloaded groups are
  archived without a restart and retired groups are dropped. Per-group WAL
  groups (manifests without `node_log`) are registered at startup and on
  `SIGHUP` reload.
- **Gaps are recorded.** Every committed index is archived, including entries
  without data. When entries left the log before they were archived, the
  archiver writes a gap record for the missing range, logs it, and counts it.
  `status` then prints `continuous=false` with one `gap` line per range, and
  `export` to a target after a gap fails with `ErrArchiveGap` unless a base
  backup newer than the gap exists; the archiver writes no base after the
  genesis manifest, so a gap blocks every later target. The first archived index of a group is
  its range start: a group that joins from a snapshot starts there, without a
  gap.
- **Checkpoint hold.** Once the archiver has started, the node checkpoint
  that truncates a node-log group's log waits until the archiver's durable
  cursor has passed the checkpoint index; a held checkpoint wakes the
  archiver. While flushes succeed the hold always resolves this way. After a
  failed flush (each background flush is bounded by `max(10 × -pitr-interval,
  1m)`), held checkpoints proceed once the retained log bytes of all archived
  node-log groups on the node exceed `-pitr-retention-ceiling-bytes` (default
  1 GiB), and the truncated entries become gaps. The ceiling is per node
  because the node log is shared: a held group also delays reclaim of
  segments other groups use. Keep it below the node log's free disk margin.
  Per-group WAL groups are not held. A follower that installs a leader
  snapshot skips entries it never received; that gap cannot be prevented,
  only recorded.
- **Timestamps are archived-by times.** A record's timestamp is the node's
  wall clock when the archiver read the entry as committed, never earlier
  than the previous record's. The entry committed at or before that time.
  While archiving is healthy the difference is at most one `-pitr-interval`
  plus the flush duration; after a failed flush or an archiver outage the
  entries are re-read and the difference grows by the outage length.
  `--to-timestamp` selects records archived by that time, a time after the
  last record fails with `ErrTargetOutOfRange` naming the latest recoverable
  time, and `export` prints the LSN and time it exported through.
- **Metrics.** `serve-node` exports archive lag, flush failures, gaps, and
  ceiling state on `/metrics` ([observability](observability.md)); flush
  errors and gaps are also logged to stderr.

## Rules and limitations

- A learner snapshot or live filesystem copy is **not** a backup.
- Group cuts are taken one after another, so a multi-group transaction that
  commits during a backup can be present in some groups and missing from
  others after restore. Restore refuses that state only when it breaks a
  global index.
- Copying live RF3 backups off-host, scheduling, and target plan assembly remain
  operator-provided. No RPO/RTO or cross-build restore is provided.
- Point-in-time database restore does not exist. It would need base snapshots
  taken at known archive positions and a replay of archived entries into a
  store; the Raft log archive provides neither.

## Source map

- Backup: [internal/clusterbackup/repository.go](../../internal/clusterbackup/repository.go), [gateway/backup_operation.go](../../gateway/backup_operation.go), [internal/gatewayruntime/serve_backup.go](../../internal/gatewayruntime/serve_backup.go)
- Raft log archive: [cmd/vibedb-shard/pitr_archiver.go](../../cmd/vibedb-shard/pitr_archiver.go), [internal/pitr/continuity.go](../../internal/pitr/continuity.go), [internal/pitr/pitr.go](../../internal/pitr/pitr.go), [internal/pitr/ops.go](../../internal/pitr/ops.go), [internal/pitr/store_s3.go](../../internal/pitr/store_s3.go), checkpoint hold [internal/raftmember/node_checkpoint.go](../../internal/raftmember/node_checkpoint.go)
- Restore: [internal/clusterrestore/controller.go](../../internal/clusterrestore/controller.go), [cmd/vibedb-shard/adopt_restored_rf3.go](../../cmd/vibedb-shard/adopt_restored_rf3.go)
- CI gate: [`restore-rf3-external.yml`](../../.github/workflows/restore-rf3-external.yml)
