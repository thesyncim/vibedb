# Backup and restore internals

[Documentation](../README.md) / [Design](README.md) / Backup and restore

A backup can be complete and still capture different points in time.
Consider an order and its payment on separate shards. An export can see
the order after commit and the payment while it is still prepared.
Restore drops prepared state. A successful index audit cannot rule out
this kind of partial transaction.

| Mode | What the repository verifies |
| --- | --- |
| Default | Each group exported a valid snapshot under the same catalog. Each group chooses its own position, called a cut. |
| `--consistent` | The [coordinator](../../internal/gatewayruntime/backup_operator.go) requests one hybrid logical timestamp for every shard. A companion certificate binds the cuts to it. A shard can [refuse that time](as-of-reads.md#backup-at-a-timestamp). |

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
2. Ask each leader over `vibedb-shard-control` for a snapshot at a
   `ReadIndex` cut. One pass computes the size and hash. A second streams
   the bytes into a draft file.
3. Check each cut's ownership epoch, range and schema generation against
   its route. Read the catalog again and compare both generation and digest.
   A split, move or schema change can invalidate the inventory. Discard
   those drafts and start again. Three failed attempts return
   `gateway.ErrBackupCatalogDrift`.
4. Submit the catalog operation only after this check. Its inventory
   becomes immutable. Verify and sync all drafts, publish the certificate
   and then advance the operation.

The certificate includes the writer's `buildgate` identities for the wire
and disk formats. Export requires `backup` and needs no restore target.

| Last durable change before a crash | What recovery can do |
| --- | --- |
| Drafts only | Remove orphaned files. The backup has no publication authority. |
| Certificate published | Replay publication safely. |
| Certificate renamed to a deletion marker and synced | Finish releasing the backup. Only this marker permits unlinking the artifacts. |

## Restore: fresh identities and gated activation

**Restore creates a fork. The source remains writable.** Keep client traffic
away from the target until you have decided which cluster should own it.

### Validate the inputs

Artifact verification, admission, staging, sealing and reopening all check
the format identities before reading artifact data. A mismatch returns
`clusterbackup.ErrBuildIdentity`. Once verified, the staging directory
is an independent repository. Restore can continue without the original.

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
catalog. A separate `ReadIndex` confirms the write. Each process then
installs its serving grant. A restarted replica must observe the witness
again before taking requests.

## Limitations

- The target accepts only ready global indexes. A backup taken during
  an index build cannot restore that index.
- Restore cannot migrate schemas or cross incompatible build identities.
- Each export reads the logical data twice. No required CI test combines
  live export, foreground load and leader loss.

## Source map

- Backup: [internal/clusterbackup/certificate.go](../../internal/clusterbackup/certificate.go), [repository.go](../../internal/clusterbackup/repository.go), [gateway/backup_operation.go](../../gateway/backup_operation.go)
- Restore: [gateway/restore_index_audit.go](../../gateway/restore_index_audit.go), [internal/clusterrestore/operation.go](../../internal/clusterrestore/operation.go), [serving_grant.go](../../internal/clusterrestore/serving_grant.go), [internal/restoreservice/installer.go](../../internal/restoreservice/installer.go)
- CI gate: [`restore-rf3-external.yml`](../../.github/workflows/restore-rf3-external.yml)
