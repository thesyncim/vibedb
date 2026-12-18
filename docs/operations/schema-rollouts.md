# Roll out one RF3 schema generation

[Documentation](../README.md) / [Operations](README.md) / Schema rollouts

For application DDL or an online index build, use the
[SQL endpoint](../api/pgwire.md#cluster-schema-changes). Use this runbook
when installing an already sealed successor catalog with
`vibedb-gateway schema-rollout`.

**Decide whether to proceed before the operation reaches `Running`.**
After that point the only recovery is to finish the rollout. Keep every
bundle and the original plan until all replicas have drained.

## Prerequisites and plan

- Run one build across all participants. Authenticate the RF3 catalog
  and shards over TLS. The gateway needs `schema` permission and a
  replica-control manifest.
- Verify that the target is the immediate successor of the current
  catalog. Provide one SQL catalog bundle per replica, at most 64 MiB each.
- Save a canonical `vibejson` plan of at most 4 MiB. Include the 64-hex
  operation ID, absolute target catalog path and each replica's node ID,
  member ID, bundle path and apply-contract digest.

In Bash, set `catalog_options` to an array of the replicated catalog
session and TLS arguments from your gateway configuration.

```bash
vibedb-gateway schema-rollout \
  "${catalog_options[@]}" \
  -replica-control-manifest /etc/vibedb/replica-control.vibejson \
  -schema-rollout-plan /var/lib/vibedb/rollouts/catalog-next.vibejson
```

## Protocol and state machines

1. Validate base/target catalogs and prepare every replica bundle off-path
   (`Prepared`).
2. Fold 3 replica receipts per changed group and record catalog operation
   `Planned` (cancellable before `Running`).
3. Advance catalog operation to `Running` (**point of no return**—rollback is
   refused).
4. Authorize replicas (`Authorized`), commit the RF3 transition, and activate
   locally (`Active`).
5. Publish the target global catalog (`Complete`), then prove old execution
   pins released (`Drained`) before reclaiming predecessor artifacts.

## Recover an interrupted rollout

Rerun the exact same command with byte-identical plan, operation ID, catalog
session identity, and durable journals. Never delete `.schema-*` lineage or
journal files manually.

- Before `Running`, the plan may be cancelled.
- At or after `Running`, finish forward. A replica that crashed after RF3
  commit completes local publication automatically on startup.
- Wait for `Complete` and full replica `Drained` before planning another
  `N+1 → N+2` rollout.

## Limits

| Resource | Maximum |
| --- | ---: |
| Concurrent replica operations per gateway | 64 |
| Concurrent installer operations per shard | 8 |
| Bundle size | 64 MiB |
| Retained artifacts | 256, up to 1 GiB total |
| Shard rollout journal records | 256 |

## Source map

- [gateway/schema_rollout.go](../../gateway/schema_rollout.go) · [schema_rollout_controller.go](../../gateway/schema_rollout_controller.go)
- [internal/schemainstall/installer.go](../../internal/schemainstall/installer.go) · [cmd/vibedb-shard/schema_install_rf3.go](../../cmd/vibedb-shard/schema_install_rf3.go)
