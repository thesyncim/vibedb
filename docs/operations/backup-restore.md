# Back up and restore RF3 data

[Documentation](../README.md) / [Operations](README.md) / Backup and restore

This runbook covers creating and retiring cluster backups, restoring a backup into a fresh RF3 cluster, and replaying individual groups from the Raft log archive.

Cluster backups are **consistent by default**: every group exports its state at a single shared timestamp, so a cross-group transaction (such as an order and its payment written in different groups while the backup runs) is restored either completely or not at all. See the [backup protocol](../design/backup-restore.md) for the underlying guarantee.

| Goal | Use | Check |
| --- | --- | --- |
| Recover the cluster at a shared time | `cluster backup create` | The reply carries `consistent=true` and `snapshot_timestamp`. |
| Save each group independently | `cluster backup create --allow-partial-transactions` | `create` prints `consistent=false` and `list` shows it for that backup. With `--json`, `create` and `status` leave the `consistent` key out. A transaction spanning groups can appear in only some of the restored groups. |
| Replay archived entries for one group | [Archive restore](#raft-log-archiving-and-wal-export) | Inspect the final group index and any gaps. |

Always restore into fresh cluster identities using the same build that produced the backup; restore validates the wire and disk format identities before reading any artifact.

## Configure live backup

A gateway serving live backups requires a replicated catalog, mutual TLS, a replica-control manifest, and an absolute repository path on its local host. The [development launcher](local-cluster.md) automatically provisions `<root>/backups` on node 1.

Append the options below to your `vibedb-gateway serve` invocation. The four numeric bounds shown are the defaults: 16 backups, 4,096 artifacts, 64 GiB per artifact, and 256 GiB total repository size.

```sh
-replica-control-manifest /etc/vibedb/replica-control.vibejson \
  -backup-repository /var/lib/vibedb/backups \
  -backup-max-backups 16 \
  -backup-max-artifacts 4096 \
  -backup-max-artifact-bytes 68719476736 \
  -backup-max-disk-bytes 274877906944
```

## Start and inspect a backup

Backups require an operator profile whose identity holds the `backup` capability in the [authorization policy](../design/security.md). Set `profile` to that profile's path.

1. Generate and save a backup ID once. This 64-character lowercase hexadecimal string identifies the backup across all retries.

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

   `backup_proof` is the digest of the published certificate; record it alongside the ID. The CLI rejects any `create` response (in text or JSON mode) with a mismatched ID, incomplete export, missing proof, or altered snapshot mode or timestamp.

3. If the connection drops, query the backup's status before retrying. Retrying with the same ID, mode, and timestamp against the same repository can finish publishing a backup even if the gateway crashed after writing artifacts but before recording the certificate in the catalog, and even if a shard has split in the meantime.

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

The gateway selects the highest commit clock across all groups as the shared snapshot time. Groups continue serving writes while each exports its latest snapshot [rewound to that time](../design/as-of-reads.md#backup-at-a-timestamp), excluding any transaction still prepared at or committed after it. Because each leader reads its data twice, budget two full scans of the logical dataset. A shard process streams at most `max_source_concurrent` groups simultaneously (prepare commands write `2`); additional groups on the same node wait for a slot rather than failing, so a node leading many groups increases total runtime and may require a larger `--timeout`.

You can supply `--snapshot-timestamp <unix nanoseconds>` (and optionally `--snapshot-logical <tick>`) explicitly, though the default is preferred. Each group can rewind only as far as its retained before-image history allows. Before exporting any data, the gateway probes every group (which initializes history tracking where it was not already active) and checks the requested timestamp against each group's history floor. If the timestamp precedes any group's floor, the request fails with `consistent snapshot history unavailable: snapshot timestamp T is below group N's retained history floor F; the earliest timestamp every group retains is E`. The gateway never adjusts an explicit timestamp automatically, so choose a value at or above `E` and not ahead of the cluster clock.

### If the backup is refused

When a backup fails, the command prints `cluster backup create: <reason>` to standard error and exits with status `1`. Refusals during collection appear on a single line beginning with the cause, followed in parentheses by context such as the group ID or attempt count.

| Reason contains | Cause | Recovery |
| --- | --- | --- |
| `consistent snapshot timestamp not closed` | A prepared transaction holds a group's closed timestamp below the backup time. The gateway already tried four times, 20, 40 and 80 ms apart. | Resolve the transaction, then retry with the same ID. |
| `consistent snapshot history unavailable` | The time is older than a group's before-image history. | For a default backup, retry with the same ID. If it keeps failing, see the [history limit](../design/backup-restore.md#limitations). For `--snapshot-timestamp`, choose a time at or above the earliest timestamp the message names, or omit the flag. |
| `backup ID was published in the other mode` | The ID already published a backup in the other mode: consistent, or with `--allow-partial-transactions`. Either retry is refused. | Retry in the mode the message names, or use a new ID. |
| `inconsistent HLC snapshot timestamp: published snapshot timestamp ... differs from requested` | The ID already published a backup at another `--snapshot-timestamp`. | Use a new ID. |
| `gateway: catalog changed during backup collection: <detail> (3 attempts exhausted)` | A split, merge, move or schema change kept invalidating the list of groups. Nothing was recorded. | Wait for the topology change to finish. Retry with the same ID. |
| `was submitted at catalog generation N, now M; use a new backup_id` | The ID is recorded against an older catalog. | Start a new backup with a new ID. |
| `clusterbackup: repository bound` | The repository reached a `-backup-max-*` limit. | [Release](#list-and-release-backups) a backup you no longer need. |
| `vibedb-gateway: backup operator unavailable` | The gateway has no backup repository, or it rejected the request. | Check the `-backup-repository` options and the profile's capability. |

When the gateway selects the timestamp automatically, the first two refusal messages end with `(4 timestamps refused)`. Do not switch to `--allow-partial-transactions` to work around a refusal; the gateway never falls back to independent per-group cuts on its own.

A backup is published only once its certificate is written; draft files without a certificate cannot authorize a restore. Never delete files from the repository directory by hand.

### Backup over the gateway protocol

Any client with a `backup`-capable identity can submit the same operations as canonical newline-delimited JSON over the gateway's mutual-TLS listener. Fields must appear in the exact order shown below, and each request is limited to 256 bytes.

```json
{"op":"backup","backup_id":"0101010101010101010101010101010101010101010101010101010101010101"}
{"op":"backup","backup_id":"0101010101010101010101010101010101010101010101010101010101010101","snapshot_timestamp":1700000000000000000,"snapshot_logical":3}
{"op":"backup","backup_id":"0101010101010101010101010101010101010101010101010101010101010101","allow_partial_transactions":true}
{"op":"backup_status","backup_id":"0101010101010101010101010101010101010101010101010101010101010101"}
```

The first two lines request a consistent snapshot cut, whereas the third opts into independent per-group exports. `"allow_partial_transactions":true` is the only accepted spelling and cannot be combined with an explicit timestamp. Always reuse the original `backup_id` on retries.

## List and release backups

Once the repository reaches a `-backup-max-*` bound, new backups fail with `clusterbackup: repository bound` until an existing backup is released.

**Releasing a backup permanently deletes that recovery point.** Confirm that a verified alternative exists before proceeding, and copy the ID directly from `list` output rather than transcribing it manually.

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

Releasing a backup while a restore is actively reading it is safe: artifacts already opened by the restore keep their bytes because release unlinks directory entries without truncating files, and restore activation reads only its own verified staging copy. A restore that has not yet opened a needed artifact fails with `clusterbackup: backup not found`. See the [design page](../design/backup-restore.md#backup-certificate-last-cut-vector) for what remains on disk if a crash interrupts release.

### Work on a repository while the gateway is stopped

The offline subcommands operate directly on the repository directory and acquire the repository's writer lock, which a running gateway holds continuously.

```sh
vibedb-gateway backup-repository list -repository /var/lib/vibedb/backups
vibedb-gateway backup-repository verify -repository /var/lib/vibedb/backups
vibedb-gateway backup-repository release -repository /var/lib/vibedb/backups \
  -backup-id 0101010101010101010101010101010101010101010101010101010101010101
```

Each subcommand emits a single JSON line. `verify` validates the consistency certificate for every backup (or for the single backup specified by `-backup-id`) and derives `consistent` from that check. Pass the gateway's `-backup-max-*` settings via `-max-backups`, `-max-artifacts`, `-max-artifact-bytes`, and `-max-disk-bytes` whenever they differ from the defaults.

## Restore into fresh identities

**Isolate the target cluster.** Restore creates an independent cluster while leaving the source running and writable, so decide how you will halt writes to the source before redirecting clients to the target.

No single CLI command performs an end-to-end cluster restore. The sequence below follows the [external-process restore test](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/restore_rf3_process_test.go), constructing replica roots with the logic behind `restore-group` and completing cutover with `restore-activate`. `vibedb-operator` (used by the [Kubernetes test lane](kubernetes.md)) delegates `adopt-restore` to `vibedb-shard adopt-restored-rf3`, so `vibedb-shard` must be available on `PATH`.

Prepare the sealed operation and schema set with [`internal/clusterrestore`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterrestore). Before staging any data, verify that every target identity is fresh:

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

Activation begins by auditing every global index in the sealed catalog against the base rows across all certified artifacts (budget one full extra read of every artifact, plus a second pass if the audit needs to enumerate offending keys). It then writes an activation witness to the target catalog, confirms that witness with a separate `ReadIndex` read, and installs an in-memory serving grant on every node. Because grants reside only in process memory, a restarted replica waits for a grant again before serving traffic. If activation is interrupted, rerun it with the byte-identical manifest and journals.

A failed activation prints `restore activation failed: <reason>` and exits
with status 1.

| Reason starts with | Cause | Recovery |
| --- | --- | --- |
| `operator capabilities:` | The identity lacks `restore_activate` or `topology`. | Grant both in the target's policy. |
| `global index audit: gateway: restored global index disagrees with its base relation` | An index entry is missing, orphaned, stale, carries a foreign fence marker, or belongs to an index the catalog does not declare. | Save the index, relation, table and the reported keys (at most 16). The gateway stopped before installing roots, opening a catalog session, publishing a witness or granting service. Roots built in step 1 stay closed, and this backup cannot be activated. |
| `sealed policy digest:`, `sealed policy generation:`, `target trust domain:`, `sealed target catalog:` | The manifest does not match the sealed operation or the target's identity. | Rebuild the manifest from the sealed operation. |

## Raft log archiving and WAL export

When `-pitr-archive-dir` or `-pitr-s3-bucket` is configured, `serve-node` and `serve-rf3` archive every committed Raft log entry across all hosted groups as SHA-256-chained `VPIT` segments via `internal/pitr`, writing either to a local filesystem (`store_file.go`) or to an S3-compatible bucket signed with SigV4 (`store_s3.go`). Legacy `vibedb-shard serve` maintains no Raft log and exits with status `2` and `pitr: archiving is not supported by vibedb-shard serve` if either flag is passed.

Archive replay operates on one group at a time; it cannot activate a replacement cluster or recover data written before archiving began.

| `serve-node` / `serve-rf3` flag | Default | Meaning |
| --- | --- | --- |
| `-pitr-archive-dir` | unset | Local archive directory. Cannot be combined with `-pitr-s3-bucket`. |
| `-pitr-s3-bucket`, `-pitr-s3-prefix` | unset | S3-compatible destination. |
| `-pitr-s3-endpoint`, `-pitr-s3-region`, `-pitr-s3-path-style` | unset | Endpoint, region and addressing overrides. |
| `-pitr-interval` | `5s` | Background flush interval. |
| `-pitr-max-segment-records` | `4096` | Records per segment. |
| `-pitr-retention-ceiling-bytes` | 1 GiB | Retained log above which a failing archive no longer holds checkpoints ([checkpoint hold](#how-the-archive-behaves)). |

1. Check the archive. Set `archive` to the directory or `s3://` location.

   ```sh
   vibedb cluster pitr status --archive "$archive"
   ```

   ```text
   chain_verified=true continuous=true gaps=0 backups=<n> segments=<n> total_records=<n> total_bytes=<n> lsn_range=<first>..<last>
   owner identity=cluster-<id>/node-<id>
   group name=<group> raft_index_range=<first>..<last> entries=<n>
   gap group=<group> missing_raft_indexes=<from>..<to> lsn=<n> recorded=<bool> timestamp=<RFC 3339>
   timestamp_range=<first>..<last>
   backup id=<id> base_lsn=<n> timestamp=<RFC 3339> artifacts=<n> bytes=<n>
   segment id=<n> lsn=<first>..<last> records=<n> compression=<name> bytes=<n> uncompressed=<n> min_ts=<RFC 3339> max_ts=<RFC 3339> sha256=<hex>
   ```

   The `owner`, `group`, `gap`, `backup` and `segment` lines repeat, one per
   item. `continuous=false` comes with one `gap` line per missing range.
   Choose a group and an index before its first gap.

2. Replay the group into a fresh output directory. `--group-id` may be omitted
   when the archive holds one group.

   ```sh
   vibedb cluster pitr restore --archive "$archive" --group-id "$group" \
     --until-index "$index" --output-dir "$out"
   ```

   ```text
   group=<group> applied_count=<n> final_index=<n> final_lsn=<n> final_time=<RFC 3339> restored_keys=<n> db=<path> manifest=<path>
   ```

   To stop at a wall-clock timestamp instead, pass `--until-time` with an RFC 3339 value. Note that archive timestamps record when the node observed the entry as committed and can lag the actual commit time, particularly after an outage.

3. Inspect `restore_manifest.vibejson` in the output directory, checking `final_index`, `applied_count`, and `stopped_before_gap`, and validate the restored data before putting it into use.

| Reason | Cause |
| --- | --- |
| `pitr: recovery target out of range: target index N exceeds highest continuous archived index M for group "G"` | The index lies after the archive's last continuous entry for that group. Choose an index up to `M`. |
| `group "G" not found in archive` | The archive holds no entries for that group. Check the `group name=` lines of `status`. |
| `cluster pitr restore: --archive and --archive-dir disagree` | Both spellings of the archive location were given with different values. |

Add `--json` to either command for one JSON document.

### Export or prune the archive

`export` copies a verified slice of the archive to an output directory containing the base artifacts under `base/`, the log records in `wal_export.vpit`, and an `export_manifest.vibejson`. Specify exactly one target flag.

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

`prune` deletes everything not required to recover to the cutoff or later: older base backups, unreferenced artifacts, and segments at or before the oldest retained base. **Pruning cannot be undone.** Run `status` first and archive its output before running `prune`.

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

The error messages and `prune` output above come from runs against an empty archive directory (where `prune --before 1` printed `cutoff_lsn=1` and four zeros), while the `export` success lines reflect the command's format strings rather than an export of a populated archive.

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

- Backup: [internal/clusterbackup/repository.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/repository.go), [gateway/backup_operation.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/backup_operation.go), [internal/gatewayruntime/serve_backup.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/serve_backup.go)
- Raft log archive: [cmd/vibedb-shard/pitr_archiver.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/pitr_archiver.go), [internal/pitr/continuity.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pitr/continuity.go), [internal/pitr/pitr.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pitr/pitr.go), [internal/pitr/ops.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pitr/ops.go), [internal/pitr/store_s3.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pitr/store_s3.go), checkpoint hold [internal/raftmember/node_checkpoint.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftmember/node_checkpoint.go)
- Restore: [internal/clusterrestore/controller.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterrestore/controller.go), [cmd/vibedb-shard/adopt_restored_rf3.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/adopt_restored_rf3.go)
- CI gate: `restore-rf3-external.yml`
