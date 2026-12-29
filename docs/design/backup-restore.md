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
backup only when every group returns an artifact at the same `T`, every cut
matches its catalog route, and neither the catalog generation nor its digest
changed during collection.

| Mode | Guarantee verified by the repository |
| --- | --- |
| Default | The [coordinator](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/backup_operator.go) selects one hybrid logical timestamp `T` for every group and binds all cuts to it with a companion certificate. |
| `--allow-partial-transactions` | Every group exports a valid snapshot under the same catalog, but each group chooses its own cut independently. |

A repository remembers which mode published an operation. Repeating a backup ID
under the other mode fails with `ErrBackupMode` rather than reinterpreting the
published cuts.

Operational commands live in the [backup runbook](../operations/backup-restore.md).
The sections below describe how publication and restore distinguish committed
artifacts from interrupted exports.

## Component ownership

| Component | Owns | Does not decide |
| --- | --- | --- |
| Gateway coordinator | The catalog inventory, `T`, retries, and the catalog operation record | Whether a group can still reconstruct `T` |
| Shard backup reader | The pinned snapshot and the rewind to `T` for one group | Which groups belong to the backup |
| Backup repository | Drafts, artifacts, the consistency sidecar, and the certificate that makes a backup exist | Whether the catalog changed during collection |
| Catalog Raft group | The durable stage of each backup operation | Artifact contents |
| Restore controller | The sealed operation, fresh identities, and the activation witness | Whether the source cluster should stop accepting writes |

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

## Backup: certificate-last cut vector

```mermaid
sequenceDiagram
    participant G as Gateway coordinator
    participant C as Catalog group
    participant S as Group leaders
    participant R as Backup repository
    G->>C: Read inventory (generation, digest)
    G->>S: Probe clocks, arm windows
    G->>S: Export at T
    S-->>R: Stream artifacts into fsynced drafts
    G->>G: Check cut fences against routes
    G->>C: Reread generation and digest
    G->>C: Submit operation (collecting)
    G->>R: Rename drafts, write sidecar, sync directory
    G->>R: Rename certificate (commit point), sync directory
    G->>C: Advance operation (certified, exported)
```

1. **Read the inventory.** Read the catalog's complete list of groups, covering
   the catalog itself, the request ledger, and all data shards.
2. **Choose `T`.** Probe each leader's clock and select the highest commit clock
   as `T` unless the operator supplied one. The probe also arms before-image
   recording on each group so writes above `T` can be undone during export.
   Explicit timestamps are probed as well: if `T` falls below any group's
   retained floor, the backup is refused before any data streams and reports
   the earliest retained timestamp across all groups.
3. **Export.** Request a snapshot from each leader over `vibedb-shard-control`,
   at a `ReadIndex` cut rewound to `T`, with at most eight groups streaming at
   once. The shard reads the pinned cut twice: the first pass computes the size
   and hash that precede the body, and the second must reproduce the same bytes.
   The gateway hashes the stream independently, compares it with the shard's
   evidence, and syncs each draft file.
4. **Certify the inventory.** Verify each cut's ownership epoch, key range, and
   schema generation against its route, then reread the catalog and compare
   both its generation and digest. A concurrent split, move, or schema change
   therefore invalidates the inventory: the gateway discards the drafts and
   restarts collection, and three failed attempts return
   `gateway.ErrBackupCatalogDrift` (`gateway: catalog changed during backup
   collection`).
5. **Submit the catalog operation.** Only a certified inventory is submitted,
   because the operation's intent binds that inventory and never changes.
6. **Publish.** Rename the drafts to their artifact names, write and sync the
   `consistent-<digest>.cert` sidecar that binds every cut to `T`, and sync the
   repository directory. Then write and sync the certificate under a temporary
   name, rename it, and sync the directory again. The certificate rename is the
   only commit point; everything a certificate refers to is durable before it
   exists.
7. **Advance the catalog operation** from collecting to certified and exported.

The repository reserves the certificate and sidecar bytes before the first
export begins, so a disk quota that admits the artifacts cannot run out while
publishing them. The certificate records the writer's `buildgate` wire and disk
format identities. Export requires the `backup` capability and needs no restore
target.

| Last durable change before a crash | Recovery action |
| --- | --- |
| Drafts, artifacts, or a sidecar without a certificate | Remove the orphaned files when the repository next opens; without a certificate the backup does not exist. |
| Submitted catalog intent without a certificate | Recollect only if the original catalog inventory still matches; otherwise the gateway returns `ErrBackupCatalogDrift` and the backup needs a new ID. |
| Certificate published while the catalog remains in the collecting state | Retry against the same repository. The gateway validates the certificate against the original inventory, mode, and timestamp before advancing the catalog, without contacting old shard leaders even after a split. |
| Certificate renamed to a deletion marker and synced | Finish releasing the backup; only this marker authorizes unlinking the artifacts. |

A client that loses the reply to a backup request repeats the same backup ID.
The outcome is decided by the repository and the catalog operation, so the
retry either finds the published certificate or collects again; it never
publishes a second backup under that ID.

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

A 184-byte staging permit names the restore ID, the certificate, and the
destination cluster ID and incarnation, and it is written only after every
artifact is durable. A retry resumes the staging directory only when its permit
is byte-identical to the one the retry would write; any difference refuses the
directory instead of merging two restores.

The sealed operation fixes the certificate, artifacts, destination schemas,
policy, and generation-1 catalog. The destination must supply a distinct
`(cluster ID, incarnation)` pair (reusing the cluster ID with a new incarnation
is valid) along with fresh group, shard-incarnation, member, node, and store
IDs. The target starts closed with fresh catalog genesis, head, and policy
rows.

### Check indexes

Local exact indexes are never copied: the destination rebuilds them from the
restored rows through its ordinary durable writes. Global indexes, by contrast,
travel as rows in their own relations. Before installing any group or opening a
catalog session, `restore-activate` audits every ready global index:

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

`ActivateRestore` opens the target in a fixed order, and a crash between steps
repeats from the first one because each step recognizes its own completed work:

1. Check the operator's restore capability on the independent target.
2. Check that the index audit covers this operation and this target catalog.
3. Install every group on its three fresh replica roots.
4. Commit the activation witness to the three-replica target catalog.
5. Observe the witness with a separate `ReadIndex`.
6. Install a serving grant on every member.

The grant is held in memory and is not persisted, so a restarted replica
requires a fresh grant before serving requests. A replica that never receives
one stays closed, which makes a partially activated target unavailable rather
than inconsistent.

## Limitations

- The target accepts only ready global indexes, so a backup captured during an
  index build cannot restore that in-progress index.
- Restore cannot migrate schemas or cross incompatible build identities.
- Each export scans logical data twice, and no required CI test combines live
  export, foreground load, and leader loss.
- The gateway always collects complete artifacts and releases backups one at a
  time. The repository also implements incremental collection and policy-based
  pruning (`CollectConsistentIncrementalLive`, `PruneRepository`), but no
  gateway request or command invokes them.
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
- A shard process admits up to `max_source_concurrent` concurrent backup
  requests, clock probes included, from its replica-control manifest (prepare
  commands write 2). Requests past that limit receive a typed busy refusal
  before any artifact byte streams, and the gateway retries with jittered
  backoff (2 ms doubling to 250 ms) bounded only by the request timeout, so
  high group counts slow backups rather than failing them.

## Tests that pin this design

| Test | What it asserts |
| --- | --- |
| [`TestGatewayBackupIsConsistentByDefault`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/serve_backup_test.go) | A `backup` request without the opt-out takes the shared-timestamp path. |
| [`TestCollectConsistentLiveCoordinatesSharedHLCSnapshot`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/consistent_test.go) | Every group's cut is certified at one timestamp under one companion certificate. |
| [`TestAsOfArtifactCapturesCrossGroupTransactionAllOrNone`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/as_of_artifact_test.go) | A transaction across groups is in every rewound artifact or in none. |
| [`TestRF3BackupAsOfSnapshotReaderCutsAtTheRequestedTimestamp`](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_backup_consistent_test.go) | The shard's own reader cuts exactly at the requested timestamp. |
| [`TestRF3BackupAsOfSnapshotReaderWaitsForAnIdleGroupToClose`](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_backup_consistent_test.go) | An idle group is nudged until its closed timestamp reaches the cut. |
| [`TestRF3ExplicitTimestampBackupArmsHistory`](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_backup_explicit_timestamp_test.go) | An explicit timestamp starts each group's history itself and is refused up front, naming the floor, only when it is below retained history. The test connects the shard readers, the wire service, and the repository. |
| [`TestRF3BackupWaitsForTheShardsStreamSlots`](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_backup_source_busy_test.go) | Three groups on one shard that admits two streams still back up: the third export waits for a slot. |
| [`TestGatewayConsistentBackupRetriesTransientRefusalsAtAFreshTimestamp`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/backup_consistent_test.go) | A refused timestamp is discarded and a fresh one is probed, within the retry bound. |
| [`TestBackupCatalogDriftExhaustsBudgetWithNamedError`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/backup_drift_test.go) | Catalog drift discards the drafts, and three attempts end with the named error. |
| [`TestCollectConsistentLiveCrashPointsNeverWedgeAndRecoverCleanly`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/consistent_test.go) | A crash around the sidecar and certificate leaves a repository that reopens and accepts a retry. |
| [`TestRepositoryCrashBoundariesNeverExposePartialPublicationOrReleasedBackup`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/repository_test.go) | A crash at each durable step leaves either no backup, a published one or a finished release. |
| [`TestServiceAsOfFailsClosedOnPrunedHistoryMissingHookAndLaggingCut`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackupservice/service_test.go) | The shard service refuses a timestamp it cannot rewind to. |
| [`TestRestoreRefusesBackupFromAnotherBuildBeforeReadingArtifacts`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/build_identity_test.go) | Restore rejects another build's backup before reading artifact data. |
| [`TestRestoreStagingRootPublishesPermitLastAndReopensExactArtifacts`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/staging_root_test.go) | The staging permit is written after the artifacts, and a reopened directory must match it. |
| [`TestReplicatedRestoreRebuildsLocalExactIndexes`](https://github.com/thesyncim/vibedb-cluster/blob/main/clusterdriver/replicated_restore_local_index_test.go) | Every local index posting on the target is implied by a restored row. |
| [`TestRestoreIndexAuditProvesGlobalIndexesAcrossGroups`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/restore_index_audit_test.go) | The audit accepts matching index and base rows and reports a mismatch. |
| [`TestRestoreActivationRequiresIndependentTargetCapabilityBeforeEffects`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/restore_activation_test.go) | Activation checks the operator's capabilities before it changes anything. |
| [`TestRestoredRF3ExternalProcessServingAndFailover`](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/restore_rf3_process_test.go) | Real restored processes serve only after the activation witness is committed to the target catalog and read back, and keep serving across a failover. It is the CI gate below. |

## Source map

- Backup: [internal/clusterbackup/certificate.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/certificate.go), [consistent.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/consistent.go), [live_collect.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/live_collect.go), [repository.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/repository.go), [gateway/backup_operation.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/backup_operation.go), [internal/gatewayruntime/backup_operator.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/backup_operator.go), [cmd/vibedb-shard/rf3_backup_consistent.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_backup_consistent.go), [internal/replicatedstate/as_of_artifact.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/as_of_artifact.go)
- Restore: [internal/clusterbackup/staging_root.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/staging_root.go), [gateway/restore_index_audit.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/restore_index_audit.go), [gateway/restore_activation.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/restore_activation.go), [internal/clusterrestore/operation.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterrestore/operation.go), [serving_grant.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterrestore/serving_grant.go), [internal/restoreservice/installer.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/restoreservice/installer.go)
- CI gate: `restore-rf3-external.yml`
