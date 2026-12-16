# Backup and restore internals

[Documentation](../README.md) / [Design](README.md) / Backup and restore

A certificate ties every exported group to the catalog that owned it.
Restore verifies that evidence before a fresh cluster can serve requests.
A certificate alone says nothing about whether all groups used one time.

The default protocol below collects independent cuts. With `--consistent`,
the [coordinator](../../internal/gatewayruntime/backup_operator.go) requests
one hybrid logical timestamp and the repository verifies a companion
certificate. Each shard can [refuse the requested time](as-of-reads.md#backup-at-a-timestamp).
See the [operator procedure](../operations/backup-restore.md).

## Backup: certificate-last cut vector

```mermaid
flowchart LR
    Cat[Catalog RF3 inventory] --> Ctl[Backup controller]
    Ctl -->|per group| L["Group leader<br/>ReadIndex + pinned snapshot"]
    L -->|two-pass stream| Repo[(Backup repository)]
    Repo -->|all drafts fsynced| Cert[Publish certificate last]
```

1. Read the immutable group inventory (catalog, request ledger, data shards).
2. For each group, contact the leader over `vibedb-shard-control`, take a
   `ReadIndex` cut, and stream a two-pass (size/hash + data) artifact straight
   into a repository draft file.
3. Before certifying, compare every group cut's ownership epoch, owned range,
   and schema generation with its catalog route, and re-read the catalog: an
   unchanged generation and digest prove no split, move, or schema change
   committed during collection. A mismatch discards the drafts and retries
   from a fresh inventory (at most 3 attempts, then
   `gateway.ErrBackupCatalogDrift`). The catalog operation record is submitted
   only after this check, because its intent binds the inventory and cannot
   change.
4. After every draft is verified and fsynced, publish the **certificate last**
   and advance the catalog operation.

The certificate also records the writing build's `buildgate` wire and disk
grammar identities. Only the certificate grants publication authority (orphan drafts are cleaned on
recovery; replay after certificate is idempotent). Export is target-free and
requires only the `backup` capability. Release reverses publication in the same
order: the certificate is renamed to a deletion marker and synced before any
artifact is unlinked, and repository recovery completes a marked release.
Restore never depends on the source repository after staging: the verified
staging root is a separate repository.

## Restore: fresh identities and gated activation

1. A sealed restore operation binds the certificate, artifact vector, target
   schemas, fresh generation-1 catalog, and policy. Artifact verification,
   admission, staging, and operation sealing and opening each compare the
   certificate's grammar identities with the running build first and refuse
   any difference (`clusterbackup.ErrBuildIdentity`), so no artifact byte from
   another build is read.
2. Each target root builds non-serving under a target trust domain whose
   cluster id and incarnation pair differs from the source's (a matching pair is
   refused; a new incarnation of the source cluster id is admitted), with group,
   shard-incarnation, member, node, and store IDs that no source group uses; catalog import installs only fresh genesis/head/
   policy rows.
3. Restore copies user relation rows verbatim, global-index relations
   included, so before it installs any group, opens a target-catalog session,
   or publishes the catalog witness, `restore-activate` audits derived state: for every ready global index of the sealed target catalog it streams
   all artifacts, derives each base row's entry key and locator with the
   gateway's own index program, and compares that multiset with the stored
   entries through a fixed 1024-bucket additive SHA-256 digest per index.
   Disagreeing buckets are rescanned, retaining at most 4096 rows per side, to
   name up to 16 keys. Activation requires the resulting proof
   (`gateway.RestoreIndexAudit`). An artifact carrying a global-index relation
   no ready catalog index describes is refused. Local exact indexes are rebuilt
   by the ordinary durable writes that materialize restored rows.
4. Restored replicas start **closed**. `restore-activate` writes an activation
   witness through the target catalog RF3 group, confirms it via a separate
   `ReadIndex` read, and installs process-local serving grants (a restarted
   replica re-observes before serving).

## Limitations

- Default backups can capture a committed update on one group while another
  group still holds its prepare. Restore discards staged state. A mismatch
  between a row and its global index blocks activation. Other partial
  transactions can pass that check.

- Restore does not fence the source cluster; the restored cluster is a fork
  in a separate trust domain.
- Cross-build restore is refused; schema migration during restore is
  unsupported.
- A restore target catalog may declare only ready global indexes; a backup
  taken while an index was building cannot be restored with that index.
- Every export pays 2× logical scan reads; no mandatory CI gate yet combines
  live backup with foreground load and leader loss.

## Source map

- Backup: [internal/clusterbackup/certificate.go](../../internal/clusterbackup/certificate.go), [repository.go](../../internal/clusterbackup/repository.go), [gateway/backup_operation.go](../../gateway/backup_operation.go)
- Restore: [gateway/restore_index_audit.go](../../gateway/restore_index_audit.go), [internal/clusterrestore/operation.go](../../internal/clusterrestore/operation.go), [serving_grant.go](../../internal/clusterrestore/serving_grant.go), [internal/restoreservice/installer.go](../../internal/restoreservice/installer.go)
- CI gate: [`restore-rf3-external.yml`](../../.github/workflows/restore-rf3-external.yml)
