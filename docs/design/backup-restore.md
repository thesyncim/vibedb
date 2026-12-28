# Backup and restore internals

[Documentation](../README.md) / [Design](README.md) / Backup and restore

Independent per-group snapshots can each be internally complete yet still
violate cross-group atomicity. If a distributed transaction updates an order
row on one shard and its payment row on another, independent exports can capture
the order after commit while the payment is still prepared. Because restore
discards prepared state, a successful index audit alone cannot detect this
partial transaction. Default cluster backups therefore cut every Raft group at
a single hybrid logical timestamp `T`.

**Invariant.** A published default backup contains each distributed transaction
in every participating group's artifact or in none. The gateway publishes a
backup only when every group returns an artifact at the same `T` and neither
the catalog generation nor its digest changed during collection.

| Mode | Guarantee verified by the repository |
| --- | --- |
| Default | The [coordinator](../../internal/gatewayruntime/backup_operator.go) selects one hybrid logical timestamp `T` for every group and binds all cuts to it with a companion certificate. |
| `--allow-partial-transactions` | Every group exports a valid snapshot under the same catalog, but each group chooses its own cut independently. |

### Shared-timestamp consistency

A distributed transaction commits at a single timestamp `s` across every
participating group. Because each group's closed timestamp remains strictly
below the prepare timestamp of any transaction it still holds prepared, a group
admits a backup cut at `T` only after every transaction with `s <= T` has
applied there. Conversely, the [backup reader](as-of-reads.md#backup-at-a-timestamp)
pins the latest snapshot and rewinds each user relation back to `T` using the
before-image window, so any transaction with `s > T` is undone even on groups
that have already applied it. Every transaction therefore appears in either all
participating artifacts or none.

For a transaction writing an order in group A and a payment in group B with
commit timestamp `s = 105`, a backup cut at `T = 100` rewinds the order on A
even if A already applied the commit. On B, if the payment is still prepared
with a prepare timestamp at or below 100, B refuses the cut until the decision
arrives; otherwise B's state at 100 also predates the commit. In either case
both artifacts exclude the transaction. At `T = 110`, B refuses until it has
applied the commit, so both artifacts include it.

A group refuses `T` whenever its closed timestamp is held below `T` or its
history floor has advanced above `T`. When the coordinator chose `T` itself,
the gateway discards the unsubmitted drafts and probes a fresh timestamp,
making at most four attempts with 20 ms, 40 ms, and 80 ms backoff between them;
it never falls back to independent cuts. An operator-supplied `T` is neither
shifted nor retried.

Operational commands live in the [backup runbook](../operations/backup-restore.md).
The sections below describe how publication and restore distinguish committed
artifacts from interrupted exports.

## Backup: certificate-last cut vector

```mermaid
flowchart LR
    Cat[Catalog RF3 inventory] --> Ctl[Backup controller]
    Ctl -->|per group| L["Group leader<br/>ReadIndex + pinned snapshot"]
    L -->|two-pass stream| Repo[(Backup repository)]
    Repo -->|all drafts fsynced| Cert[Publish certificate last]
```

1. Read the catalog's complete list of groups, covering the catalog itself, the
   request ledger, and all data shards.
2. Probe each leader's clock and select the highest commit clock as `T` unless
   the operator supplied one. The probe also arms before-image recording on each
   group so writes above `T` can be undone during export. Explicit timestamps
   are probed as well: if `T` falls below any group's retained floor, the
   backup is refused before any data streams and reports the earliest retained
   timestamp across all groups. The controller then requests a snapshot from
   each leader over `vibedb-shard-control` at a `ReadIndex` cut rewound to `T`.
   The first pass computes the size and hash, and the second streams the exact
   same bytes into a draft file.
3. Verify each cut's ownership epoch, key range, and schema generation against
   its route. Re-read the catalog and compare both its generation and digest so
   a concurrent split, move, or schema change invalidates the inventory. On
   mismatch, discard the drafts and restart collection; three failed attempts
   return `gateway.ErrBackupCatalogDrift` (`gateway: catalog changed during
   backup collection`).
4. Submit the catalog operation only after that check succeeds, freezing its
   inventory. Verify and sync all draft files, publish the certificate last,
   and advance the catalog operation.

The certificate records the writer's `buildgate` wire and disk format
identities. Export requires the `backup` capability and needs no restore
target.

| Last durable change before a crash | Recovery action |
| --- | --- |
| Drafts only | Remove orphaned files; without a certificate the backup holds no publication authority. |
| Submitted catalog intent without a certificate | Recollect only if the original catalog inventory still matches; otherwise start under a new backup ID. |
| Certificate published while catalog remains in collecting state | Retry against the same repository. The gateway validates the certificate against the original inventory, mode, and timestamp before advancing the catalog, without contacting old shard leaders even after a split. |
| Certificate renamed to a deletion marker and synced | Finish releasing the backup; only this marker authorizes unlinking the artifacts. |

## Restore: fresh identities and gated activation

**Restore creates an independent fork while the source cluster remains
writable.** Keep client traffic away from the target until ownership is
decided.

### Validate inputs

Artifact verification, admission, staging, sealing, and reopening all verify
format build identities before reading artifact data, returning
`clusterbackup.ErrBuildIdentity` on mismatch. Once verified, the staging
directory is self-contained and restore can proceed without the original
repository.

A staged retry must match the complete permit, including the destination
cluster ID and incarnation. Because older staged proofs cover only the restore
ID and certificate, this build refuses to resume them; in-flight restores must
finish before upgrading, though backup files and staging permits retain their
existing encoding.

The sealed operation fixes the certificate, artifacts, destination schemas,
policy, and generation-1 catalog. The destination must supply a distinct
`(cluster ID, incarnation)` pair (reusing the cluster ID with a new incarnation
is valid) along with fresh group, shard-incarnation, member, node, and store
IDs. The target starts closed with fresh catalog genesis, head, and policy
rows.

### Check indexes

Local writes rebuild exact indexes on demand, whereas global indexes travel as
rows in their own relations. Before installing any group or opening a catalog
session, `restore-activate` audits every ready global index:

1. Stream all artifacts and derive the expected index entry key and locator
   from each base row using the gateway's index program.
2. Compare expected and stored entries (including duplicates) across 1,024
   buckets of additive SHA-256 digests per index.
3. Rescan any mismatched buckets while retaining at most 4,096 candidates per
   side, reporting up to 16 differing keys. Reject any index relation lacking a
   corresponding ready index in the target catalog.

Activation requires `gateway.RestoreIndexAudit`; any disagreement between base
rows and global index entries blocks activation even if every artifact passed
its checksum.

### Open the target

`restore-activate` records an activation witness in the three-replica target
catalog and confirms it with a separate `ReadIndex`. The gateway then installs
an in-memory serving grant on every node; because grants are not persisted, a
restarted replica requires a fresh grant before serving requests.

## Limitations

- The target accepts only ready global indexes, so a backup captured during an
  index build cannot restore that in-progress index.
- Restore cannot migrate schemas or cross incompatible build identities.
- Each export scans logical data twice, and no required CI test combines live
  export, foreground load, and leader loss.
- Writes above `T` must remain inside each group's before-image window
  (approximately six seconds, drawn from a per-process 64 MiB shared pool for
  records and indexes). Because each group pins its history only when its own
  export begins, and because the gateway runs at most eight concurrent exports
  while each shard process streams `max_source_concurrent` of them (2 by
  default), a busy group queued behind earlier streams can age past six seconds
  and refuse `T`. Coordinator-chosen backups retry at a fresh `T` within the
  four-attempt bound; pinning every group before streaming any is not
  implemented.
- Recording starts only when a group is probed or receives an `AS OF` read, so
  an explicit `T` predating the first probe on an idle cluster is refused. An
  explicit `T` ahead of the groups' commit clocks must close within the shard's
  500 ms wait or fail as not closed; because explicit timestamps are never
  retried, callers should choose a `T` at or slightly below current time and
  above the reported floor.
- A shard process admits up to `max_source_concurrent` concurrent backup streams
  from its replica-control manifest (prepare commands write 2). Requests past
  that limit receive a typed busy refusal before any artifact byte streams, and
  the gateway retries with jittered backoff (2 ms doubling to 250 ms) bounded
  only by the request timeout, so high group counts slow backups rather than
  failing them.

## Tests that pin this design

| Test | What it asserts |
| --- | --- |
| [`TestGatewayBackupIsConsistentByDefault`](../../internal/gatewayruntime/serve_backup_test.go) | A `backup` request without the opt-out takes the shared-timestamp path. |
| [`TestCollectConsistentLiveCoordinatesSharedHLCSnapshot`](../../internal/clusterbackup/consistent_test.go) | Every group's cut is certified at one timestamp under one companion certificate. |
| [`TestAsOfArtifactCapturesCrossGroupTransactionAllOrNone`](../../internal/replicatedstate/as_of_artifact_test.go) | A transaction across groups is in every rewound artifact or in none. |
| [`TestRF3ExplicitTimestampBackupArmsHistory`](../../cmd/vibedb-shard/rf3_backup_explicit_timestamp_test.go) | An explicit timestamp starts each group's history itself and is refused up front, naming the floor, only when it is below retained history. |
| [`TestRF3BackupWaitsForTheShardsStreamSlots`](../../cmd/vibedb-shard/rf3_backup_source_busy_test.go) | Three groups on one shard that admits two streams still back up: the third export waits for a slot. |
| [`TestGatewayConsistentBackupRetriesTransientRefusalsAtAFreshTimestamp`](../../internal/gatewayruntime/backup_consistent_test.go) | A refused timestamp is discarded and a fresh one is probed, within the retry bound. |
| [`TestBackupCatalogDriftExhaustsBudgetWithNamedError`](../../internal/gatewayruntime/backup_drift_test.go) | Catalog drift discards the drafts, and three attempts end with the named error. |
| [`TestRepositoryCrashBoundariesNeverExposePartialPublicationOrReleasedBackup`](../../internal/clusterbackup/repository_test.go) | A crash at each durable step leaves either no backup, a published one or a finished release. |
| [`TestServiceAsOfFailsClosedOnPrunedHistoryMissingHookAndLaggingCut`](../../internal/clusterbackupservice/service_test.go) | The shard service refuses a timestamp it cannot rewind to. |
| [`TestRestoreRefusesBackupFromAnotherBuildBeforeReadingArtifacts`](../../internal/clusterbackup/build_identity_test.go) | Restore rejects another build's backup before reading artifact data. |
| [`TestRestoreIndexAuditProvesGlobalIndexesAcrossGroups`](../../gateway/restore_index_audit_test.go) | The audit accepts matching index and base rows and reports a mismatch. |
| [`TestRestoreActivationRequiresIndependentTargetCapabilityBeforeEffects`](../../gateway/restore_activation_test.go) | Activation checks the operator's capabilities before it changes anything. |
| [`TestRestoredRF3ExternalProcessServingAndFailover`](../../cmd/vibedb-shard/restore_rf3_process_test.go) | Real restored processes serve only after the activation witness is committed to the target catalog and read back, and keep serving across a failover. It is the CI gate below. |

No test currently drives the shard's own backup reader
([rf3_backup_consistent.go](../../cmd/vibedb-shard/rf3_backup_consistent.go))
through a live export; the service tests substitute a stub reader.

## Source map

- Backup: [internal/clusterbackup/certificate.go](../../internal/clusterbackup/certificate.go), [consistent.go](../../internal/clusterbackup/consistent.go), [repository.go](../../internal/clusterbackup/repository.go), [gateway/backup_operation.go](../../gateway/backup_operation.go), [cmd/vibedb-shard/rf3_backup_consistent.go](../../cmd/vibedb-shard/rf3_backup_consistent.go), [internal/replicatedstate/as_of_artifact.go](../../internal/replicatedstate/as_of_artifact.go)
- Restore: [gateway/restore_index_audit.go](../../gateway/restore_index_audit.go), [internal/clusterrestore/operation.go](../../internal/clusterrestore/operation.go), [serving_grant.go](../../internal/clusterrestore/serving_grant.go), [internal/restoreservice/installer.go](../../internal/restoreservice/installer.go)
- CI gate: [`restore-rf3-external.yml`](../../.github/workflows/restore-rf3-external.yml)
