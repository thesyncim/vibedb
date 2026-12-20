# Backup and restore internals

[Documentation](../README.md) / [Design](README.md) / Backup and restore

A backup can be complete and still capture different points in time.
Consider an order and its payment on separate shards. An export can see
the order after commit and the payment while it is still prepared.
Restore drops prepared state. A successful index audit cannot rule out
this kind of partial transaction, so the default backup cuts every group
at one timestamp.

**Invariant.** A published default backup contains each distributed
transaction in every participating group's artifact or in none. The
gateway publishes only when every group returned an artifact at the same
`T` and the catalog's generation and digest did not change during the
collection.

| Mode | What the repository verifies |
| --- | --- |
| Default | The [coordinator](../../internal/gatewayruntime/backup_operator.go) requests one hybrid logical timestamp `T` for every group. A companion certificate binds the cuts to it. |
| `--allow-partial-transactions` | Each group exported a valid snapshot under the same catalog. Each group chooses its own position, called a cut. |

### Why one timestamp captures a transaction whole

A distributed transaction commits at one timestamp `s` on every
participant. A group's closed timestamp stays below the prepare timestamp
of every transaction it still holds prepared, so a group admits `T` only
after every transaction with `s <= T` is applied there. The
[backup reader](as-of-reads.md#backup-at-a-timestamp) pins the latest
snapshot and rewinds each user relation to `T` with the before-image
window, so a transaction with `s > T` is absent even where it was
already applied. Each transaction is therefore in every group's artifact
or in none.

For example, an order row lives in group A and its payment row in group
B, and their transaction commits at `s = 105`. With `T = 100`, group A may
already have applied the order when its export starts. Its reader rewinds
the order row to the value it had at 100, so the order is absent. Group B
may still hold the payment prepared. If the prepare timestamp is at or
below 100, B refuses the cut until the decision arrives. Either way the
payment was not committed at 100, so B's artifact has no payment. With
`T = 110`, group B refuses until it has applied the commit, and then both
rows are present.

A group refuses `T` when its closure is held below it or its history
floor is above it. With a coordinator-chosen `T` the gateway discards
the drafts, which were never submitted, and probes a fresh `T`. It tries
at most four timestamps, waiting 20, 40 and 80 ms between them. It never
falls back to independent cuts. An explicit `T` is never moved or retried.

Use the [backup runbook](../operations/backup-restore.md) for commands.
The rest of this page explains how to distinguish a published backup from
an interrupted export.

## Backup: certificate-last cut vector

```mermaid
flowchart LR
    Cat[Catalog RF3 inventory] --> Ctl[Backup controller]
    Ctl -->|per group| L["Group leader<br/>ReadIndex + pinned snapshot"]
    L -->|two-pass stream| Repo[(Backup repository)]
    Repo -->|all drafts fsynced| Cert[Publish certificate last]
```

1. Read the catalog's list of groups, including the catalog itself,
   the request ledger and the data shards.
2. Probe each leader's clock and choose the highest commit clock as `T`,
   unless the operator gave one. The probe also makes each group start
   recording before-images, so changes above `T` can be undone later. An
   explicit `T` is probed too: it must be at or above every group's
   retained history floor, or the backup is refused before any export
   with the earliest time every group retains. Ask each leader over `vibedb-shard-control` for a snapshot at
   a `ReadIndex` cut, rewound to `T`. One pass computes the size and
   hash. A second streams the same bytes into a draft file.
3. Check each cut's ownership epoch, range and schema generation against
   its route. Read the catalog again and compare both generation and digest.
   A split, move or schema change can invalidate the inventory. Discard
   those drafts and start again. Three failed attempts return
   `gateway.ErrBackupCatalogDrift`, which reads `gateway: catalog changed
   during backup collection`.
4. Submit the catalog operation only after this check. Its inventory
   becomes immutable. Verify and sync all drafts, publish the certificate
   and then advance the operation.

The certificate includes the writer's `buildgate` identities for the wire
and disk formats. Export requires `backup` and needs no restore target.

| Last durable change before a crash | What recovery can do |
| --- | --- |
| Drafts only | Remove orphaned files. The backup has no publication authority. |
| Submitted catalog intent without a certificate | Recollect only if the original catalog inventory still matches. Otherwise use a new ID. |
| Certificate published but catalog still collecting | Retry on the same repository. The gateway checks the certificate against the original inventory, requested mode and timestamp before advancing the catalog. No old shard leaders are needed, even after a split. |
| Certificate renamed to a deletion marker and synced | Finish releasing the backup. Only this marker permits unlinking the artifacts. |

## Restore: fresh identities and gated activation

**Restore creates a fork. The source remains writable.** Keep client traffic
away from the target until you have decided which cluster should own it.

### Validate the inputs

Artifact verification, admission, staging, sealing and reopening all check
the format identities before reading artifact data. A mismatch returns
`clusterbackup.ErrBuildIdentity`. Once verified, the staging directory
is an independent repository. Restore can continue without the original.

A staged retry must match the complete permit, including the destination
cluster and incarnation. Finish in-flight restores before upgrading.
Older staged proofs cover only the restore ID and certificate, so this
build refuses to continue those operations. Backup files and staging
permits keep their existing encoding.

The sealed operation fixes the certificate, artifacts, destination schemas,
policy and generation-1 catalog. The destination needs a different pair of
cluster ID and incarnation. Reusing the cluster ID with a new incarnation
is valid. Choose fresh group, shard-incarnation, member, node and store IDs.
The target starts closed with fresh catalog genesis, head and policy rows.

### Check the indexes

Local writes rebuild exact indexes. Global indexes travel as rows in their
own relations. Before installing any group or opening a catalog session,
`restore-activate` checks every ready global index.

1. Stream all artifacts. Derive the expected entry key and locator from
   each base row with the gateway's own index program.
2. Compare expected and stored entries, including duplicates, using 1,024
   buckets of additive SHA-256 digests per index.
3. Rescan mismatched buckets, keeping at most 4,096 candidates per side.
   Report up to 16 keys. Reject an index relation without a corresponding
   ready index in the target catalog.

Activation requires `gateway.RestoreIndexAudit`. A row and its index
disagreeing blocks activation, even if both files passed their checksums.

### Open the target

`restore-activate` records an activation witness in the three-replica target
catalog. A separate `ReadIndex` confirms the write. The gateway then
installs a serving grant on every node. A grant lives in process memory,
so a restarted replica needs one again before taking requests.

## Limitations

- The target accepts only ready global indexes. A backup taken during
  an index build cannot restore that index.
- Restore cannot migrate schemas or cross incompatible build identities.
- Each export reads the logical data twice. No required CI test combines
  live export, foreground load and leader loss.
- Changes above `T` must still be in the group's before-image window,
  which keeps about six seconds. All groups of a process share one 64 MiB
  budget for the records and their indexes. Each group pins that history
  only when its own export starts. The gateway runs at most eight exports
  at once, and each shard process streams only `max_source_concurrent`
  of them (2 by default), so a node leading several groups starts its
  later ones only as earlier streams finish. A busy group whose export
  starts more than about six seconds after `T` is refused; the
  coordinator then retries at a fresh `T` within its four-attempt bound.
  Pinning every group before streaming any is not implemented.
- A group keeps history only from when recording started. An explicit `T`
  older than that, for example one before the first backup or `AS OF` read
  on an idle cluster, is refused. A `T` ahead of the groups' commit clocks
  must close within the shard's 500 ms wait, or it is refused as not
  closed; an explicit `T` is never retried, so pick one at or slightly
  below the current time and above the reported floor.
- A shard process admits as many concurrent backup streams as its
  replica-control manifest's `max_source_concurrent` allows, and the
  prepare commands write 2. A request beyond that gets a typed busy
  refusal before any artifact byte, and the gateway waits for a slot with
  jittered backoff (2 ms doubling to 250 ms) bounded only by the request
  timeout, so a node leading many exported groups slows the backup
  instead of failing it.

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

No test drives the shard's own backup reader
([rf3_backup_consistent.go](../../cmd/vibedb-shard/rf3_backup_consistent.go))
through a live export. The service tests substitute their own reader.

## Source map

- Backup: [internal/clusterbackup/certificate.go](../../internal/clusterbackup/certificate.go), [consistent.go](../../internal/clusterbackup/consistent.go), [repository.go](../../internal/clusterbackup/repository.go), [gateway/backup_operation.go](../../gateway/backup_operation.go), [cmd/vibedb-shard/rf3_backup_consistent.go](../../cmd/vibedb-shard/rf3_backup_consistent.go), [internal/replicatedstate/as_of_artifact.go](../../internal/replicatedstate/as_of_artifact.go)
- Restore: [gateway/restore_index_audit.go](../../gateway/restore_index_audit.go), [internal/clusterrestore/operation.go](../../internal/clusterrestore/operation.go), [serving_grant.go](../../internal/clusterrestore/serving_grant.go), [internal/restoreservice/installer.go](../../internal/restoreservice/installer.go)
- CI gate: [`restore-rf3-external.yml`](../../.github/workflows/restore-rf3-external.yml)
