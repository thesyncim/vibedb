# Roll out one RF3 schema generation

[Documentation](../README.md) / [Operations](README.md) / Schema rollouts

For routine application DDL or online index builds, use the [SQL endpoint](../api/pgwire.md#cluster-schema-changes), which prepares, activates, and drains schema changes automatically.

This runbook applies only when installing a single catalog successor sealed outside SQL using the experimental `vibedb-gateway schema-rollout` command. It publishes one exact successor and stops there; it neither drains the previous generation nor manages repeated rollouts.

**Once started, a rollout cannot be paused or cancelled.** Execution runs straight from preparation past the point of no return, so validate the plan carefully beforehand. After any failure, the only recovery path is to [rerun the exact same command](#recover-an-interrupted-rollout); preserve every bundle and the original plan until completion.

## Prerequisites

- Run a single build across every participant.
- Provide a complete, authenticated `vibedb-gateway serve` configuration containing the replicated catalog and its session, TLS certificate, key, and CA roots, the authorization policy, and a replica-control manifest. Because `schema-rollout` wraps `serve` with one additional step, it opens the full gateway runtime before reading the plan.
- Grant the `schema` capability to the gateway's identity on every shard.
- Supply one SQL catalog bundle per replica, each at most 64 MiB.
- Build the target catalog directly from the catalog that is live when the rollout begins; if the live catalog has already advanced, the rollout is refused with a conflict.

## 1. Write the plan

The rollout plan is a canonical `vibejson` file of at most 4 MiB. Because it is compared byte-for-byte against its canonical encoding, generate it programmatically rather than editing it by hand.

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

```sh
vibedb-gateway schema-rollout \
  "${serve_options[@]}" \
  -replica-control-manifest /etc/vibedb/replica-control.vibejson \
  -schema-rollout-plan /var/lib/vibedb/rollouts/catalog-next.vibejson
```

Success prints one line on standard output and the process exits:

```text
schema rollout complete: catalog-generation=<n> operation-revision=<n> elapsed=<duration>
```

No progress output is printed while the command runs, and there is no status subcommand for rollouts. Execution proceeds through five ordered phases:

1. Validate the base and target catalogs and prepare every replica's bundle off the serving path.
2. Aggregate the three replica receipts for each modified group and record the catalog operation as planned.
3. Advance the operation to running. **This is the point of no return**; if this step fails before taking effect, the command cancels the planned operation so it does not block subsequent DDL.
4. Authorize each replica, commit the RF3 transition, and activate the new generation locally.
5. Publish the target catalog and report completion.

Once complete, replicas serve the new generation while the previous generation's artifacts remain on each shard and continue counting toward the [limits](#limits) below.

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

Rerun the exact same command with the byte-identical plan, operation ID, catalog session identity, and durable journals. Reusing the same ID and target resumes execution from the last completed step because every replica operation is idempotent; supplying a different target under that ID, or reusing an ID whose operation was cancelled, is refused as a conflict. Any replica that crashed after the RF3 commit finishes local publication automatically on restart.

Never delete a shard's `schema-rollout-journal` file, its `schema-rollout-artifacts/` directory, or any `.schema-*` file alongside a catalog.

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
| A rollout interrupted after the running state was published completes on restart. | `TestSchemaRolloutRestartCompletesPublishedRunningCut` in [schema_rollout_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/schema_rollout_test.go) |
| Cancelling is safe only before the running state. | `TestSchemaRolloutAbortIsSafeOnlyBeforeActivationBoundary` |
| A plan that is not canonical is refused. | `TestGatewaySchemaRolloutManifestRequiresCanonicalVibeJSON` in [schema_rollout_admin_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/schema_rollout_admin_test.go) |

## Source map

- [gateway/schema_rollout.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/schema_rollout.go) · [schema_rollout_controller.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/schema_rollout_controller.go)
- [internal/gatewayruntime/schema_rollout_admin.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/schema_rollout_admin.go) reads the plan and prints the result.
- [internal/schemainstall/installer.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/schemainstall/installer.go) · [cmd/vibedb-shard/schema_install_rf3.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/schema_install_rf3.go)
