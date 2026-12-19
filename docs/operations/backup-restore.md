# Back up and restore RF3 data

[Documentation](../README.md) / [Operations](README.md) / Backup and restore

Use this page to take a cluster backup, retire an old one, restore a backup
into a new cluster, or replay one group from the Raft log archive.

A cluster backup is **consistent by default**: every group exports its
state at one shared timestamp. An order and its payment can live in
different groups, and a backup taken while their transaction commits
restores both or neither. The [backup protocol](../design/backup-restore.md)
explains why.

| Goal | Use | Check |
| --- | --- | --- |
| Recover the cluster at a shared time | `cluster backup create` | The reply carries `consistent=true` and `snapshot_timestamp`. |
| Save each group independently | `cluster backup create --allow-partial-transactions` | `create` prints `consistent=false` and `list` shows it for that backup. With `--json`, `create` and `status` leave the `consistent` key out. A transaction spanning groups can appear in only some of the restored groups. |
| Replay archived entries for one group | [Archive restore](#raft-log-archiving-and-wal-export) | Inspect the final group index and any gaps. |

Restore into fresh identities with the build that wrote the backup. Restore
compares the wire and disk format identities before it reads an artifact.

## Configure live backup

The gateway that takes backups needs a replicated catalog, mutual TLS, a
replica-control manifest and an absolute repository path on its own host.
The [development launcher](local-cluster.md) creates `<root>/backups` on
node 1.

Append these options to your `vibedb-gateway serve` command. The four
limits shown are the defaults: 16 backups, 4,096 artifacts, 64 GiB per
artifact and 256 GiB in total.

```sh
-replica-control-manifest /etc/vibedb/replica-control.vibejson \
  -backup-repository /var/lib/vibedb/backups \
  -backup-max-backups 16 \
  -backup-max-artifacts 4096 \
  -backup-max-artifact-bytes 68719476736 \
  -backup-max-disk-bytes 274877906944
```

## Start and inspect a backup

You need an operator profile whose identity holds the `backup` capability
in the [authorization policy](../design/security.md). Set `profile` to its
path.

1. Generate a backup ID once and save it. It is 64 lowercase hexadecimal
   digits and names this backup on every retry.

   ```sh
   id=$(openssl rand -hex 32)
   printf '%s\n' "$id"
   ```

2. Create the backup. The command waits up to `--timeout` (default one
   minute) for the reply.

   ```sh
   vibedb cluster backup create --profile "$profile" --backup-id "$id"
   ```

   ```text
   backup_id=<64 hex> backup_stage=<n> backup_proof=<64 hex> consistent=true snapshot_timestamp=<unix nanoseconds>
   ```

   `backup_proof` is the digest of the published certificate. Record it
   with the ID. The CLI rejects a create reply with the wrong ID,
   an incomplete export, a missing proof or a different snapshot mode
   or timestamp. This check also applies to JSON output.

3. If the connection dropped, ask for the outcome before you retry. A
   retry with the same ID, mode and timestamp on the same repository
   can finish a published backup even if the gateway crashed before it
   recorded the certificate in the catalog and a shard has since split.

   ```sh
   vibedb cluster backup status --profile "$profile" --backup-id "$id"
   ```

4. Confirm the backup is listed with the proof you recorded.

   ```sh
   vibedb cluster backup list --profile "$profile"
   ```

   ```text
   backup_id=<64 hex> backup_proof=<64 hex> catalog_generation=<n> groups=<n> bytes=<n> consistent=true snapshot_timestamp=<unix nanoseconds>
   ```

   An empty repository prints `backups=0`.

Add `--json` to any of these commands to print the gateway's reply line
unchanged.

The gateway chooses the shared time: the highest commit clock among the
groups. Groups keep accepting writes while each one exports its latest
snapshot [rewound to that time](../design/as-of-reads.md#backup-at-a-timestamp).
A transaction still prepared at that time, or committed after it, is absent
from every group. Each leader reads its data twice, so budget two scans of
the logical data.
A shard process streams at most `max_source_concurrent` groups at once
(the prepare commands write 2). Further groups on that node wait for a
slot, so a node leading many groups lengthens the backup instead of
failing it; set `--timeout` accordingly.

`--snapshot-timestamp <unix nanoseconds>`, with an optional
`--snapshot-logical <tick>`, names the time yourself. Prefer the default.
A group can rewind only as far as its before-image history reaches. The
gateway probes every group first, which starts that history where it was
not running, and checks the time you named against each group's history
floor before exporting anything. A time below a floor is refused with
`consistent snapshot history unavailable: snapshot timestamp T is below
group N's retained history floor F; the earliest timestamp every group
retains is E`. The gateway does not move a time you named: pick one at or
above `E` and not ahead of the cluster's clock.

### If the backup is refused

A failed command prints `cluster backup create: <reason>` on standard error
and exits with status 1. A refusal during collection is one line and
starts with the cause; context such as the group or the number of
attempts follows in parentheses.

| Reason contains | Cause | Recovery |
| --- | --- | --- |
| `consistent snapshot timestamp not closed` | A prepared transaction holds a group's closed timestamp below the backup time. The gateway already tried four times, 20, 40 and 80 ms apart. | Resolve the transaction, then retry with the same ID. |
| `consistent snapshot history unavailable` | The time is older than a group's before-image history. | For a default backup, retry with the same ID. If it keeps failing, see the [history limit](../design/backup-restore.md#limitations). For `--snapshot-timestamp`, choose a time at or above the earliest timestamp the message names, or omit the flag. |
| `backup ID was published in the other mode` | The ID already published a backup in the other mode: consistent, or with `--allow-partial-transactions`. Either retry is refused. | Retry in the mode the message names, or use a new ID. |
| `inconsistent HLC snapshot timestamp: published snapshot timestamp ... differs from requested` | The ID already published a backup at another `--snapshot-timestamp`. | Use a new ID. |
| `gateway: catalog changed during backup collection: 3 attempts exhausted` | A split, merge, move or schema change kept invalidating the list of groups. Nothing was recorded. | Wait for the topology change to finish. Retry with the same ID. |
| `was submitted at catalog generation N, now M; use a new backup_id` | The ID is recorded against an older catalog. | Start a new backup with a new ID. |
| `clusterbackup: repository bound` | The repository reached a `-backup-max-*` limit. | [Release](#list-and-release-backups) a backup you no longer need. |
| `vibedb-gateway: backup operator unavailable` | The gateway has no backup repository, or it rejected the request. | Check the `-backup-repository` options and the profile's capability. |

When the gateway chose the time, the first two reasons end with
`(4 timestamps refused)`.

Do not switch to `--allow-partial-transactions` to get past a refusal. The
gateway never falls back to independent cuts on its own.

Publication ends with the certificate. Draft files without one cannot
authorize a restore. Never delete repository files by hand.

### Backup over the gateway protocol

A client with a `backup`-capable identity can send the same requests as
canonical newline-delimited JSON over the gateway's mutual-TLS listener.
Fields must appear in this order, and a request is at most 256 bytes.

```json
{"op":"backup","backup_id":"0101010101010101010101010101010101010101010101010101010101010101"}
{"op":"backup","backup_id":"0101010101010101010101010101010101010101010101010101010101010101","snapshot_timestamp":1700000000000000000,"snapshot_logical":3}
{"op":"backup","backup_id":"0101010101010101010101010101010101010101010101010101010101010101","allow_partial_transactions":true}
{"op":"backup_status","backup_id":"0101010101010101010101010101010101010101010101010101010101010101"}
```

The first two lines take a consistent cut. The third is the per-group
opt-out. `"allow_partial_transactions":true` is its only accepted spelling,
and it cannot be combined with a timestamp. Reuse the same `backup_id` on
every retry.

## List and release backups

When the repository reaches a `-backup-max-*` limit, new backups fail with
`clusterbackup: repository bound`. Release one to make room.

**Release deletes that recovery point.** Keep a verified alternative, and
copy the ID from the `list` output instead of typing it.

1. List the backups and choose the one to retire by its proof.

   ```sh
   vibedb cluster backup list --profile "$profile"
   ```

2. Release it.

   ```sh
   vibedb cluster backup release --profile "$profile" --backup-id "${retired_id:?}"
   ```

   ```text
   backup_id=<64 hex> backup_proof=<64 hex> backup_released=true
   ```

3. List again and confirm that the ID is gone.

| Reason | Cause |
| --- | --- |
| `clusterbackup: backup not found` | No published backup has that ID. |
| `clusterbackup: backup has dependent incremental backups` | Another backup builds on this one. Release that one first. |

The catalog keeps the operation record of a released backup, so a new
`create` with the same ID fails. Use a new ID.

The gateway requests take no ID for `backup_list` and one for
`backup_release`:

```json
{"op":"backup_list"}
{"op":"backup_release","backup_id":"0101010101010101010101010101010101010101010101010101010101010101"}
```

Each `backups` entry of the `backup_list` reply has `backup_id`,
`backup_proof`, `catalog_generation`, `groups`, `bytes` and `consistent`,
plus `snapshot_timestamp` and `snapshot_logical` for a consistent backup.
`backup_release` answers `"backup_released":true` and the released
`backup_proof`.

Releasing a backup that a restore is reading is safe. An artifact the
restore already opened keeps its bytes, because release unlinks names and
never truncates a file. Restore activation reads only its own verified
staging copy. A restore that has not opened an artifact yet fails with
`clusterbackup: backup not found`. The
[design page](../design/backup-restore.md#backup-certificate-last-cut-vector)
covers what a crash during release leaves behind.

### Work on a repository while the gateway is stopped

The same operations run against the repository directory. They need the
repository's writer lock, which a running gateway holds.

```sh
vibedb-gateway backup-repository list -repository /var/lib/vibedb/backups
vibedb-gateway backup-repository verify -repository /var/lib/vibedb/backups
vibedb-gateway backup-repository release -repository /var/lib/vibedb/backups \
  -backup-id 0101010101010101010101010101010101010101010101010101010101010101
```

Each prints one JSON reply line. `verify` checks the consistency
certificate of every backup, or of the one named by `-backup-id`, and
reports `consistent` from that check. Pass the gateway's `-backup-max-*`
values as `-max-backups`, `-max-artifacts`, `-max-artifact-bytes` and
`-max-disk-bytes` when they differ from the defaults.

## Restore into fresh identities

**Isolate the target.** Restore creates an independent cluster and leaves
the source running and writable. Decide how you will stop writes to the
source before you point clients at the target.

No single command restores a cluster. The steps below follow the
[external-process restore test](../../cmd/vibedb-shard/restore_rf3_process_test.go),
which builds roots with the code behind `restore-group` and runs the
shipped `restore-activate`. `vibedb-operator` is the tool of the
[Kubernetes test lane](kubernetes.md). Its `adopt-restore` runs
`vibedb-shard adopt-restored-rf3`, so `vibedb-shard` must be on `PATH`.

Prepare the sealed operation and the schema set with
[`internal/clusterrestore`](../../internal/clusterrestore/). Before staging
any data, check the identities:

- Change the cluster ID or its incarnation. Admission rejects a target
  that matches the source in both.
- Never reuse a source group ID or shard incarnation on the target.
- Give target members, nodes and stores fresh, unique identities.
  Restore cannot transfer serving authority from the source.

1. **Build the replica roots of each group**, ordinals `0` to `N-1`:

   ```sh
   vibedb-operator restore-group \
     -root /abs/private/restore \
     -template /abs/private/restore-schema.vibejson \
     -operation /abs/private/restore-operation.bin \
     -artifact /abs/private/certified-artifact \
     -group-ordinal 0
   ```

   It prints one JSON line with `target_group`, `artifact_manifest`,
   `sanitized_image_digest`, `genesis_proof`, three `replica_roots`,
   `snapshot_index` and `snapshot_term`. A failure prints
   `vibedb-operator: <reason>` and exits with status 2.

2. **Adopt each restored replica**, after you provision fresh TLS and WAL
   keys for it:

   ```sh
   vibedb-operator adopt-restore -manifest /abs/private/prepare-restored-member.vibejson
   ```

   Success logs `vibedb-shard restored RF3 member prepared root="..."
   manifest=".../serve-rf3.vibejson"`.

3. **Start every `serve-rf3` process.** They start closed to traffic.

4. **Activate** from a gateway whose operator identity holds both
   `restore_activate` and `topology`:

   ```sh
   vibedb-gateway restore-activate -manifest /abs/private/restore-activation.vibejson
   ```

   ```json
   {"operation":"<64 hex>","groups":3,"catalog_witness":"<64 hex>"}
   ```

Activation first checks every global index in the sealed catalog against
the base rows of all certified artifacts. Budget one extra read of every
artifact, and a second if the audit has to identify keys. It then writes
an activation witness to the target catalog, confirms it with a separate
`ReadIndex` read, and installs a serving grant on every node. A grant
lives in process memory, so a restarted replica waits for it again before
it serves. If activation is interrupted, rerun it with the byte-identical
manifest and journals.

A failed activation prints `restore activation failed: <reason>` and exits
with status 1.

| Reason starts with | Cause | Recovery |
| --- | --- | --- |
| `operator capabilities:` | The identity lacks `restore_activate` or `topology`. | Grant both in the target's policy. |
| `global index audit: gateway: restored global index disagrees with its base relation` | An index entry is missing, orphaned, stale, carries a foreign fence marker, or belongs to an index the catalog does not declare. | Save the index, relation, table and the reported keys (at most 16). The gateway stopped before installing roots, opening a catalog session, publishing a witness or granting service. Roots built in step 1 stay closed, and this backup cannot be activated. |
| `sealed policy digest:`, `sealed policy generation:`, `target trust domain:`, `sealed target catalog:` | The manifest does not match the sealed operation or the target's identity. | Rebuild the manifest from the sealed operation. |

## Raft log archiving and WAL export

`serve-node` and `serve-rf3` archive every committed Raft log entry of every
group the node hosts when `-pitr-archive-dir` or `-pitr-s3-bucket` is set.
`internal/pitr` writes SHA-256-chained `VPIT` segments to a local filesystem
(`store_file.go`) or an S3-compatible bucket signed with SigV4 (`store_s3.go`).
Legacy `vibedb-shard serve` has no Raft log. With either flag it exits
with status 2 and `pitr: archiving is not supported by vibedb-shard serve`.

The archive replays one group at a time. It cannot activate a replacement
cluster, and it cannot supply data from before the archive started.

1. Check the archive. Set `archive` to the directory or `s3://` location.

   ```sh
   vibedb cluster pitr status --archive "$archive"
   ```

   ```text
   chain_verified=true continuous=true gaps=0 backups=<n> segments=<n> total_records=<n> total_bytes=<n> lsn_range=<first>..<last>
   owner identity=cluster-<id>/node-<id>
   group name=<group> raft_index_range=<first>..<last> entries=<n>
   ```

   `continuous=false` comes with one `gap group=<group>
   missing_raft_indexes=<from>..<to>` line per missing range. Choose a
   group and an index before its first gap.

2. Replay the group into a fresh output directory.

   ```sh
   vibedb cluster pitr restore --archive "$archive" --group-id "$group" \
     --until-index "$index" --output-dir "$out"
   ```

   ```text
   group=<group> applied_count=<n> final_index=<n> final_lsn=<n> final_time=<RFC 3339> restored_keys=<n> db=<path> manifest=<path>
   ```

   To stop at a time instead, pass `--until-time` with an RFC 3339
   timestamp. Archive time is when the node observed the committed entry.
   It can lag the commit, especially after an outage.

3. Read `restore_manifest.vibejson` in the output directory. Check
   `final_index`, `applied_count` and `stopped_before_gap`, then check the
   restored data before you use it.

| Reason | Cause |
| --- | --- |
| `pitr: recovery target out of range: target index N exceeds highest continuous archived index M for group "G"` | The index lies after the archive's last continuous entry for that group. Choose an index up to `M`. |
| `group "G" not found in archive` | The archive holds no entries for that group. Check the `group name=` lines of `status`. |
| `cluster pitr restore: --archive and --archive-dir disagree` | Both spellings of the archive location were given with different values. |

Add `--json` to either command for one JSON document.

### Export or prune the archive

`export` copies a verified slice of the archive to a directory: the base
artifacts under `base/`, the records as `wal_export.vpit` and an
`export_manifest.vibejson`. Name exactly one target.

```sh
vibedb cluster pitr export --archive "$archive" --latest --out "$out"
vibedb cluster pitr export --archive "$archive" --to-lsn "$lsn" --out "$out"
vibedb cluster pitr export --archive "$archive" \
  --to-timestamp 2026-12-19T08:00:00Z --out "$out"
```

```text
exported_through_lsn=<n> exported_through_time=<RFC 3339> records=<n> base_id=<id> base_lsn=<n> manifest=<path>
note: this is an export of archived Raft log entries; it is not a database and cannot be restored into one
```

`prune` deletes what is not needed to recover to the cutoff or later:
older base backups, artifacts no retained backup references, and segments
at or before the oldest retained base. **It cannot be undone.** Run
`status` first and keep its output.

```sh
vibedb cluster pitr prune --archive "$archive" --before "$lsn"
vibedb cluster pitr prune --archive "$archive" --before 2026-12-01T00:00:00Z
```

```text
cutoff_lsn=<n> deleted_backups=<n> deleted_blobs=<n> deleted_segments=<n> retained_backups=<n>
```

| Message | Cause |
| --- | --- |
| `cluster pitr export: specify exactly one of --to-timestamp, --to-lsn, or --latest`, then the usage text, status 2 | No target, or more than one. |
| `cluster pitr export: pitr: recovery target out of range: no base backups in archive` | The archive holds no base backup to export from. An empty directory answers this way. |
| `cluster pitr prune: invalid --before "yesterday" (expected RFC3339 timestamp or uint64 LSN)` | The cutoff is neither a timestamp nor a number. |

The messages and the `prune` line are from runs against an empty archive
directory, where `prune --before 1` printed `cutoff_lsn=1` and four
zeros. The `export` success lines are the command's format strings; no
export of a populated archive was run for this page.

### How the archive behaves

- **One prefix per node.** An archiver claims its directory or S3 prefix for
  the identity `cluster-<id>/node-<id>` from its peer certificate. A second
  identity is refused at startup with `pitr: archive prefix is owned by
  another archiver identity`, so give every node its own directory or
  `-pitr-s3-prefix`.
- **Group set.** Each flush reconciles the archived groups with the node log's
  group catalog, so placements, split children, and reloaded groups are
  archived without a restart and retired groups are dropped. Per-group WAL
  groups (manifests without `node_log`) are registered at startup and on
  `SIGHUP` reload.
- **Gaps are recorded.** Every committed index is archived, including entries
  without data. When entries left the log before they were archived, the
  archiver writes a gap record for the missing range, logs it, and counts it.
  `status` then prints `continuous=false` with one `gap` line per range, and
  `export` to a target after a gap fails with `pitr: archive is not
  continuous` and the missing index range, unless a base backup newer than
  the gap exists; the archiver writes no base after the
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
  last record fails with `pitr: recovery target out of range` and the latest
  recoverable time, and `export` prints the LSN and time it exported through.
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
