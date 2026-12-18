# Back up and restore RF3 data

[Documentation](../README.md) / [Operations](README.md) / Backup and restore

A cluster backup is **consistent by default**: every group exports its
state at one shared timestamp. An order and its payment can live in
different groups, and a backup taken while their transaction commits
restores both or neither.

| Goal | Use | Check |
| --- | --- | --- |
| Recover the cluster at a shared time | `cluster backup create` | The response and certificate metadata report `consistent=true` and the snapshot timestamp. |
| Save each group independently | `cluster backup create --allow-partial-transactions` | Reports `consistent=false`. A transaction spanning groups can appear in only some of the restored groups. |
| Replay archived entries for one group | [Archive restore](#raft-log-archiving-and-wal-export) | Inspect the final group index and any gaps. |

Restore into fresh identities with the original build. Restore checks both
wire and disk grammar identities before reading artifacts. See the
[backup protocol](../design/backup-restore.md) for the publication rules.

## Configure live backup

Use a replicated-catalog gateway with mutual TLS and replica control.
Choose an absolute repository path on the gateway host. The development
launcher already creates `<root>/backups` on node 1.

Append the following options to your existing `vibedb-gateway serve`
configuration. This example allows 16 backups, 4,096 artifacts, 64 GiB per
artifact and 256 GiB total.

```sh
-replica-control-manifest /etc/vibedb/replica-control.vibejson \
  -backup-repository /var/lib/vibedb/backups \
  -backup-max-backups 16 \
  -backup-max-artifacts 4096 \
  -backup-max-artifact-bytes 68719476736 \
  -backup-max-disk-bytes 274877906944
```

## Start and inspect a backup

Set `profile` to an operator profile with the `backup` capability.
Generate a fresh 64-digit lowercase hexadecimal ID once and save it.
If the connection drops, run `status` with that ID before retrying.

```sh
id=$(openssl rand -hex 32)
printf '%s\n' "$id"
```

```sh
vibedb cluster backup create --profile "$profile" --backup-id "$id" --json
vibedb cluster backup status --profile "$profile" --backup-id "$id" --json
vibedb cluster backup list --profile "$profile" --json
```

Check the backup ID, proof, group count, `consistent` flag and timestamp.
The coordinator selects the time: the highest commit clock across groups.
To specify it, pass `--snapshot-timestamp` in Unix nanoseconds and optionally
`--snapshot-logical` for the hybrid logical clock (HLC) tick.

Groups keep accepting writes. Each one exports its latest snapshot rewound
to the shared time by the
[backup reader](../design/as-of-reads.md#backup-at-a-timestamp). A
transaction still prepared at that time, or committed after it, is absent
from every group. A group refuses only when its closed timestamp has not
reached the time or its before-image history no longer covers it. For a
coordinator-chosen time the gateway discards the attempt and retries at a
fresh time, up to four times. An explicit time is never moved.

| Refusal | Recovery |
| --- | --- |
| `consistent snapshot timestamp not closed` | A prepared transaction holds a group's closure. Resolve it, then retry with the same ID. |
| `consistent snapshot history unavailable` | The time is below a group's history floor, which is about six seconds back. Choose a later time, or omit it. |
| A retry fails with `inconsistent HLC snapshot timestamp` | The ID was first used with `--allow-partial-transactions` or another `--snapshot-timestamp`. Use a new ID. |

Do not switch to `--allow-partial-transactions` to get past a refusal.

### Backup over the gateway protocol

Send canonical newline-delimited JSON over the gateway mTLS listener with a
`backup`-capable principal (`backup_id` is a 64-hex idempotency key; always
reuse the **same** ID on retry). Fields must appear in this order:

```json
{"op":"backup","backup_id":"0101010101010101010101010101010101010101010101010101010101010101"}
{"op":"backup","backup_id":"0101010101010101010101010101010101010101010101010101010101010101","snapshot_timestamp":1700000000000000000,"snapshot_logical":3}
{"op":"backup","backup_id":"0101010101010101010101010101010101010101010101010101010101010101","allow_partial_transactions":true}
{"op":"backup_status","backup_id":"0101010101010101010101010101010101010101010101010101010101010101"}
```

The first two lines take a consistent cut. The third is the explicit
per-group opt-out, and `"allow_partial_transactions":true` is its only
accepted spelling.

Each leader uses a `ReadIndex` barrier and scans its data twice
(`backup_scan_bytes = 2 × backup_logical_bytes`). The gateway compares
the ownership epoch, key range and schema generation of each group with
the catalog. It then reads the catalog again and checks its generation
and digest.

A split, merge, move or schema change can invalidate that inventory.
The gateway discards the unpublished collection and starts again.
After three attempts it reports `gateway: catalog changed during backup collection`.

| What happened | Recovery |
| --- | --- |
| The collection was never recorded | Wait for topology changes to finish. Retry with the same ID. |
| A recorded collection refers to a superseded inventory | Start a new backup with a fresh ID. |
| The certificate was published but the reply was lost | Retry with the same ID to retrieve the published outcome. |

Publication ends with the certificate. Drafts alone cannot authorize
a restore. Never delete repository files by hand.

## List and release backups

When the repository reaches a `-backup-max-*` limit, new backups fail.
List the published backups and match the proof to the copy you intend to
retire. **Release deletes that recovery point.** Keep a verified alternative.
Set `retired_id` explicitly before running the release command.

```sh
vibedb cluster backup list --profile "$profile" --json
vibedb cluster backup release --profile "$profile" --backup-id "${retired_id:?}" --json
vibedb cluster backup list --profile "$profile" --json
```

Confirm that the selected ID disappeared. The equivalent gateway requests
use a principal with the same `backup` capability.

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

**Isolate the target.** Restore creates an independent cluster and leaves
the source running. Plan how you will stop writes to the source before
switching clients.

Prepare the sealed operation and schema set with
[`internal/clusterrestore`](../../internal/clusterrestore/). Before staging
any data, check the identities.

- Change the cluster ID or its incarnation. Admission rejects an exact
  match of both fields.
- Never reuse any source group ID or shard incarnation on the target.
- Give target members, nodes and stores fresh, unique identities.
  Restore cannot transfer serving authority from the source.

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

Activation first checks every global index in the sealed catalog against
the base rows across all certified artifacts. Budget one extra read of
every artifact and a second read if the audit needs to identify keys.
Local exact indexes are rebuilt from restored rows.

A missing entry, orphan, stale locator, foreign fence marker or undeclared
global index can produce `gateway: restored global index disagrees with its base relation`.
Save the index, relation, table and up to 16 reported keys. The gateway
stops before installing roots itself, opening a catalog session, publishing
a witness or granting service. Any roots built earlier stay closed.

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

Run `status` first. Pick a group and an index inside a continuous range.
Set `out` to a fresh output directory. Use `export` to inspect archived
entries or `restore` to replay them.

```sh
vibedb cluster pitr status --archive "$archive" --json
vibedb cluster pitr restore --archive "$archive" --group-id "$group" \
  --until-index "$index" --output-dir "$out" --json
```

Inspect `restore_manifest.vibejson` for `group`, `final_index`, `applied_count`
and `stopped_before_gap`. Check the restored data before using it. The
[replay code](../../internal/pitr/replay.go) writes results for one group.
This command cannot activate a replacement cluster or supply data that
predates the archive without a suitable base.

For time selection, use `--until-time` with an RFC3339 timestamp. Archive
time measures when the node observed the committed entry. It can lag the
commit, especially after an outage.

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
- Backups with `--allow-partial-transactions` can split a multi-group
  transaction. The restore audit detects a broken global index but cannot
  detect every partial transaction. Default backups cannot split one.
- Keep a verified copy off the source host. Rehearse restore and measure
  recovery time with your own data.

## Source map

- Backup: [internal/clusterbackup/repository.go](../../internal/clusterbackup/repository.go), [gateway/backup_operation.go](../../gateway/backup_operation.go), [internal/gatewayruntime/serve_backup.go](../../internal/gatewayruntime/serve_backup.go)
- Raft log archive: [cmd/vibedb-shard/pitr_archiver.go](../../cmd/vibedb-shard/pitr_archiver.go), [internal/pitr/continuity.go](../../internal/pitr/continuity.go), [internal/pitr/pitr.go](../../internal/pitr/pitr.go), [internal/pitr/ops.go](../../internal/pitr/ops.go), [internal/pitr/store_s3.go](../../internal/pitr/store_s3.go), checkpoint hold [internal/raftmember/node_checkpoint.go](../../internal/raftmember/node_checkpoint.go)
- Restore: [internal/clusterrestore/controller.go](../../internal/clusterrestore/controller.go), [cmd/vibedb-shard/adopt_restored_rf3.go](../../cmd/vibedb-shard/adopt_restored_rf3.go)
- CI gate: [`restore-rf3-external.yml`](../../.github/workflows/restore-rf3-external.yml)
