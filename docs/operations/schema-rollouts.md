# Roll out one RF3 schema generation

[Documentation](../README.md) / [Operations](README.md) / Schema rollouts

For application DDL or an online index build, use the
[SQL endpoint](../api/pgwire.md#cluster-schema-changes). It prepares,
activates and drains a schema change for you.

Use this runbook only to install one catalog successor that was sealed
outside SQL, with `vibedb-gateway schema-rollout`. The command is
experimental. It publishes one exact successor and stops there: it does
not drain the previous generation, and it is not a lifecycle for repeated
rollouts.

**The command cannot be paused or cancelled once started.** It runs
straight from preparation through the point of no return. Check the plan
before you run it. After a failure the only way on is to
[run the same command again](#recover-an-interrupted-rollout). Keep every
bundle and the original plan.

## Prerequisites

- One build across all participants.
- A complete, authenticated `vibedb-gateway serve` configuration: the
  replicated catalog and its session, TLS certificate, key and roots, the
  authorization policy and a replica-control manifest. `schema-rollout` is
  `serve` with one extra step, and it opens the gateway runtime before it
  reads the plan.
- The `schema` permission for the gateway's identity on every shard.
- One SQL catalog bundle per replica, at most 64 MiB each.
- A target catalog built from the catalog that is live when the rollout
  starts. If the live catalog has moved on, the rollout is refused as a
  conflict.

## 1. Write the plan

The plan is a canonical `vibejson` file of at most 4 MiB. It is compared
byte for byte with its canonical form, so generate it with a tool. Do not
edit it by hand.

| Key | Value |
| --- | --- |
| `operation` | The operation ID, 64 hex digits. Choose it once and keep it: the same ID resumes the same rollout. |
| `target_catalog` | Path of the target catalog snapshot. |
| `replicas` | 1 to 4096 entries, one per replica. |
| `replicas[].node` | Node ID, 32 hex digits. |
| `replicas[].member` | The replica's member ID in its group. |
| `replicas[].apply_contract` | Apply-contract digest, 64 hex digits. |
| `replicas[].bundle` | Path of that replica's catalog bundle. |

## 2. Run the rollout

In Bash, set `serve_options` to an array holding your gateway's
authenticated `serve` arguments.

```bash
vibedb-gateway schema-rollout \
  "${serve_options[@]}" \
  -replica-control-manifest /etc/vibedb/replica-control.vibejson \
  -schema-rollout-plan /var/lib/vibedb/rollouts/catalog-next.vibejson
```

Success prints one line on standard output and the process exits:

```text
schema rollout complete: catalog-generation=<n> operation-revision=<n> elapsed=<duration>
```

The command prints nothing while it works, and there is no status command
for a rollout. What it does, in order:

1. Validates the base and target catalogs and prepares every replica's
   bundle off the serving path.
2. Folds the three replica receipts of each changed group and records the
   catalog operation as planned.
3. Advances the operation to running. **This is the point of no return.**
   If this step fails before it takes effect, the command cancels the
   planned operation itself so that it does not block later DDL.
4. Authorizes each replica, commits the RF3 transition and activates the
   new generation locally.
5. Publishes the target catalog and reports success.

The replicas are then active on the new generation. The previous
generation's artifacts stay on each shard and count against the
[limits](#limits) below.

## If the command fails

| Message | Cause | What to do |
| --- | --- | --- |
| `gateway: schema rollout requires replicated catalog and authenticated replica-control manifest`, exit status 2 | `-replica-control-manifest` is missing, or a development flag such as `-dev-static-catalog` or `-dev-plaintext-loopback` is present. | Use the authenticated serve configuration. |
| `schema rollout: ... gateway: replicated schema rollout conflict` | The operation ID belongs to another target, the operation was cancelled, or the live catalog is no longer the plan's base. The SQLSTATE is `40001`. | Check the target and the operation ID. Build a new target and plan if the catalog moved. |
| `schema rollout: ... gateway: invalid replicated schema rollout` | The plan's replicas do not match the changes between the two catalogs. | Regenerate the plan. |
| `schema rollout: schema rollout prepare member <n>: ...` | A replica refused or could not store its bundle. Nothing was planned. | Fix the cause in the message and rerun. |
| `schema rollout: schema rollout aggregate receipts: ...` or `... publish prepared intent: ...` | The replica receipts could not be combined, or the catalog refused the plan. | Read the cause in the message, correct the plan or bundles, then rerun. |
| `schema rollout: schema rollout authorize intent: ...` | The catalog did not record the running state. The command cancelled the planned operation unless the outcome was still pending. | Rerun the same command. If it now reports a conflict, the operation was cancelled: write a new plan with a new operation ID. |
| `schema rollout: schema rollout authorize member <n>: ...`, `... commit transition member <n>: ...` or `... commit catalog: ...` | A step after the point of no return failed. | Restore the replica or the catalog quorum, then rerun the same command until it reports success. |

## Recover an interrupted rollout

Rerun the exact same command with the byte-identical plan, operation ID,
catalog session identity and durable journals. An operation with the same
ID and target resumes where it stopped, and every replica step is safe to
repeat. A different target under the same ID, or an ID whose operation
was cancelled, is refused as a conflict.

A replica that crashed after the RF3 commit finishes its local publication
when it starts.

Never delete a shard's `schema-rollout-journal` file or
`schema-rollout-artifacts/` directory, or any `.schema-*` file beside a
catalog.

## Limits

| Resource | Maximum |
| --- | ---: |
| Concurrent replica operations per gateway | 64, or the replica-control manifest's connection bound if lower |
| Concurrent installer operations per shard | 8 |
| Bundle size | 64 MiB |
| Plan size | 4 MiB, 4096 replicas |
| Retained artifacts per shard | 256, up to 1 GiB total |
| Shard rollout journal records | 256 |

## Tests that pin this behaviour

| Claim | Test |
| --- | --- |
| A rollout interrupted after the running state was published completes on restart. | `TestSchemaRolloutRestartCompletesPublishedRunningCut` in [schema_rollout_test.go](../../gateway/schema_rollout_test.go) |
| Cancelling is safe only before the running state. | `TestSchemaRolloutAbortIsSafeOnlyBeforeActivationBoundary` |
| A plan that is not canonical is refused. | `TestGatewaySchemaRolloutManifestRequiresCanonicalVibeJSON` in [schema_rollout_admin_test.go](../../internal/gatewayruntime/schema_rollout_admin_test.go) |

## Source map

- [gateway/schema_rollout.go](../../gateway/schema_rollout.go) · [schema_rollout_controller.go](../../gateway/schema_rollout_controller.go)
- [internal/gatewayruntime/schema_rollout_admin.go](../../internal/gatewayruntime/schema_rollout_admin.go) reads the plan and prints the result.
- [internal/schemainstall/installer.go](../../internal/schemainstall/installer.go) · [cmd/vibedb-shard/schema_install_rf3.go](../../cmd/vibedb-shard/schema_install_rf3.go)
