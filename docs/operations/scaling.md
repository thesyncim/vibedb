# Scale out, rebalance, and decommission nodes

[Documentation](../README.md) / [Operations](README.md) / Scaling

This runbook covers adding a storage node to a live cluster, rebalancing replicas across nodes, and retiring a node without losing replica quorum. Because a node can join successfully without immediately receiving replicas, track membership, placement, and retirement as three separate outcomes:

| Goal | Evidence before proceeding |
| --- | --- |
| Add capacity | `cluster nodes` lists the new ID as `active`. |
| Spread traffic | Check moved-group counts and any [placement advisories](#failure-domains). |
| Stop a process | Confirm `state=decommissioned`, `safe_to_stop=true` and no `blocker=` line. |

Submit every command against a surviving frontend. Scaling operations cannot be cancelled or rolled back, so record each request ID before submitting and [reuse that ID](#retry-and-exit-rules) after any disconnect. The [Linux scale-in/out benchmark](../benchmarks/seamless-scale-in-out-method.md) exercises adding a fourth node and returning to three under load.

## Prerequisites: bootstrap operator and node credentials

Run the same build across every node and CLI, replacing the example paths and loopback addresses with your environment's values and setting `gateway_id` to the 32-hex ID of the surviving frontend. The first two commands consume the CA key and update the authorization policy, so keep the generated private material restricted to trusted hosts; start `serve-node` in its own terminal.

```sh
# 1. Mint operator cert + operator-profile.vibejson and grant membership+topology
vibedb cluster init-operator --ca-cert /abs/ca.pem --ca-key /abs/ca.key \
  --trust-domain-from /abs/node-1/node-cert.pem \
  --address 127.0.0.1:17400 --server-node "${gateway_id:?}" \
  --out-dir /abs/operator --policy /abs/authorization-policy.vibejson --update-policy

# 2. Mint empty node cert, prepare-node.vibejson & public node-descriptor.vibejson
vibedb cluster init-node --ca-cert /abs/ca.pem --ca-key /abs/ca.key \
  --trust-domain-from /abs/node-1/node-cert.pem \
  --root /abs/node-4/data --out-dir /abs/node-4/init \
  --policy /abs/authorization-policy.vibejson --update-policy \
  --failure-domain rack-4 --peer 127.0.0.1:18401 --native 127.0.0.1:18402 \
  --snapshot 127.0.0.1:18403 --control 127.0.0.1:18404 \
  --grant-node "${gateway_id:?}"

# 3. Prepare and start the empty node
vibedb-shard prepare-node-rf3 -manifest /abs/node-4/init/prepare-node.vibejson
vibedb-shard serve-node -manifest /abs/node-4/data/serve-rf3.vibejson -reload-prepared-groups
```

`--grant-node` is required and accepts repeated flags or a comma-separated list naming every controller or frontend node authorized to drive the new node; omitting it causes `init-node` to print the missing flags and usage text and exit with status `2`.

Each step reports what it wrote:

| Step | Output that means success |
| --- | --- |
| `init-operator` | `operator_node=<id>`, `profile=<path>`, `certificate=<path>`, `key=<path>` on standard output |
| `init-node` | `node=<id>`, `incarnation=<n>`, `service_key_digest=<hex>`, `prepare_manifest=<path>`, `node_descriptor=<path>` |
| `prepare-node-rf3` | `RF3 node prepared manifest="<root>/serve-rf3.vibejson"` on standard error |
| `serve-node` | The process keeps running. The controller probes the node during `join`, and reports `target_not_ready` with the probe error until it answers. |

Repeating `init-operator` or `init-node` with `--update-policy` for an
identity the policy already holds fails with `update policy: principal
<id> already exists in <policy>`.

## List nodes

```sh
vibedb cluster nodes --profile /abs/operator/operator-profile.vibejson
```

```text
op=cluster_nodes ok=true request_id=<64 hex> catalog_generation=<n> directory_revision=<n> safe_to_stop=false
node=<32 hex> incarnation=<n> lifecycle=active revision=<n> catalog_generation=<n> safe_to_stop=false
```

`lifecycle` is one of `joining`, `active`, `draining`, or `decommissioned`. Record each node's 32-hex ID and `incarnation`, both of which are required by `decommission`.

## Add a node (`join`)

Generate a 64-hex request ID once and save the operation ID returned by `join` as `operation` for subsequent status polling:

```sh
req_id=$(openssl rand -hex 32)
printf '%s\n' "$req_id"
vibedb cluster join --profile /abs/operator/operator-profile.vibejson \
  --node-file /abs/node-4/init/node-descriptor.vibejson \
  --request-id "$req_id" --wait 10m --json

vibedb cluster status --profile /abs/operator/operator-profile.vibejson \
  --operation "${operation:?}" --wait 5m --json
```

**Success:** `state=complete`, zero blockers, and the new node listed as `active` in `cluster nodes`. Without `--wait`, mutating commands return immediately with `state=reserved` and must be tracked with `status`.

| Error | Cause |
| --- | --- |
| `node <id> incarnation <n> is already registered with a different public identity` | The descriptor's ID and incarnation belong to another certificate. Run `init-node` again for a new ID. |
| `request ID was already used for a different scaling intent` | A saved request ID was reused for a different command. Generate a new one. |
| `cluster join: load node descriptor: clustercontrol: invalid node descriptor` | `--node-file` is not the `node-descriptor.vibejson` that `init-node` wrote. |

### Failure domains

`--failure-domain` is a free-form operator label (a rack, host, or zone name).
Labels need not be unique: two nodes in one rack share a label. Placement never
puts two replicas of one group in one failure domain, so a replica stays on its
current node when every node that could receive it already serves that group
(`existing-member`) or shares a failure domain with another replica of the group
(`failure-domain`).

A `join` or `rebalance` is not considered stuck when placement constraints apply: once no further replicas can move, the operation completes and reports the stationary replicas as advisories rather than blockers:

```text
op=cluster_status ok=true request_id=<64 hex> operation_id=<64 hex> state=complete catalog_generation=<n> directory_revision=<n> safe_to_stop=false
advisory=unplaced_failure_domain replicas=2 detail=completed with 2 replicas not movable to the requested target: failure-domain (its failure domain is already used by another replica of the group); they remain on their current nodes
```

For `rebalance`, the target phrase reads `any other storage node`. JSON output exposes the same information under `advisories` (`code`, `replicas`, and `detail`). If every replica is constrained, the newly joined node becomes `active` without receiving any replicas; joining a node whose label matches existing storage nodes also emits `advisory=shared_failure_domain` on submission without rejecting the join. Decommission has no equivalent advisory path: because every replica must vacate the retiring node, a decommission with no admissible target stays blocked.

## Rebalance

Generate and save the request ID once, reusing it across retries:

```sh
rebalance_id=$(openssl rand -hex 32)
printf '%s\n' "$rebalance_id"
vibedb cluster rebalance --profile /abs/operator/operator-profile.vibejson \
  --desired-node-count 4 --max-moves 32 --max-migration-bytes 67108864 \
  --request-id "$rebalance_id" --wait 10m --json
```

Flags: `--desired-node-count` (≤4096), `--max-moves` (default and maximum 4096), `--max-migration-bytes` (default 1 GiB), and `--hysteresis-ppm` (default 0, at most 1000000). Move and byte budgets span the full lifetime of the durable operation, including across restarts; supplying a count above 4096 prints that limit with usage text and exits with status `2`.

## Decommission a node

Read `retiring_id` and `incarnation` from the saved `cluster nodes` output and confirm that the node is not the sole designated controller. Generate and save the request ID once so retries remain idempotent:

```sh
decommission_id=$(openssl rand -hex 32)
printf '%s\n' "$decommission_id"
vibedb cluster decommission --profile /abs/operator/operator-profile.vibejson \
  --node "${retiring_id:?}" --incarnation "${incarnation:?}" \
  --request-id "$decommission_id" --wait 10m --json
```

Do not stop the process until `cluster status --operation <id>` reports `state=decommissioned` and `safe_to_stop=true` with no `blocker=` lines. A decommission never transitions to `state=complete`; its reported state tracks the node's lifecycle from `draining` to `decommissioned`. In `--json` output, `"safe_to_stop":true` is always included, whereas `blockers` and `retiring_references` are omitted once empty or zero. Open client sessions on the retiring frontend hold the `gateway_sessions` blocker until clients disconnect (or until `-frontend-drain-grace-period` closes them), and attempting to retire the sole designated controller raises `sole_designated_controller`.

## Read blockers

| Blocker | Meaning | Action |
| --- | --- | --- |
| `serving_replicas`, `learner_replicas`, `outstanding_moves`, `enrolled_targets`, `catalog_voters`, `control_voters` | Replicas or moves still reference the node | Wait; inspect migration pacing |
| `gateway_sessions` | Active client sessions on retiring frontend | Disconnect clients (or wait for drain grace period) |
| `retirement_fence`, `frontend_drain_terminal_ack_pending` | Final scan or drain ACK not yet durable | Keep polling; do not stop node |
| `evacuation_pending` (`decommission references remain after this placement cut`) | A decommission found no move to plan in this pass while replicas still reference the node | Keep polling; if it persists, look for a placement blocker below |
| `move_execution` | A move is waiting at a step or failed; the detail gives the step and cause | Check node health/logs; `gateway: replica move controller: operation <id> waits at advance-ownership: source_transactions_active` with `vibedb_move_barriers_total{reason="source_transactions_active"}` rising means the group holds an open transaction ([transaction barriers](../design/topology-changes.md#transaction-barriers)); `waits at transfer-leader: leader_transfer_not_effective` means the retiring replica still leads after a transfer, and the node's `RF3 leader transfer ... result=not_effective` lines name the target that did not take over ([leader transfer](../design/topology-changes.md#leader-transfer)) |
| `sole_designated_controller` | Node runs the only controller | Fail over / retire another node |
| `target_not_ready`, `target_not_verified` | Joining node failed readiness probe | Check node process, listeners, TLS |
| `placement_blocked`, `target-capacity`, `target-pressure`, `no-safe-target` | No admissible target | Add capacity |
| `replica_not_up_to_date` | Retiring this replica would leave a minority of the group's replicas up to date, or the voter reserved as snapshot source has fallen behind. The detail names the lagging member, its node and its log position | Bring that replica back, or move the lagging replica itself. A join or rebalance picks a stuck replica first. The operation continues by itself once a majority is up to date |
| `no-improvement` | No move improves the balance by more than `--hysteresis-ppm` | Nothing to do, or lower `--hysteresis-ppm` |
| `controller_error` | The controller's last pass failed; the detail is the error text | Read the detail and the gateway log |
| `failure-domain`, `existing-member` on a decommission | Every remaining node already serves the group or shares a failure domain with another of its replicas | Join a node in another failure domain |

Advisories (`advisory=` lines, `advisories` in JSON) never hold an operation
open. `unplaced_failure_domain` and `unplaced_existing_member` on a completed
`join` or `rebalance` count replicas left in place (see
[failure domains](#failure-domains)); `shared_failure_domain` on a `join`
response warns that the new node's label is already in use.

## Retry and exit rules

- `--wait` accepts durations up to `24h` (longer values print `--wait exceeds the 24-hour bound` and exit with status `2`) and never cancels the operation on timeout. Waiting returns as soon as the operation completes, becomes safe to stop, or reports any blocker; because a decommission emits its progress as blockers, `decommission --wait 10m` typically returns immediately and should be followed by a `status` polling loop.
- Exit status `0` indicates `ok=true` (still inspect blockers), `1` indicates `ok=false` or a transport failure, and `2` indicates a usage error. Pass `--json` to inspect full phase, budget, and moved-group counts.
- `status` lists every active group enrollment (`enrollment group=... ordinal=... state=... target=... move_operation_id=...`, or `enrollments` in JSON), pinpointing the row state and move ID of any stalled transfer.
- `nodes` and `status` report per-node migration throttling (`throttled_calls` and `throttled_bytes`, printed only when non-zero) alongside a cluster-wide `budget` sum in `--json` output. Because these are process-lifetime counters that reset on restart and vanish once a node retires, the cluster sum can decrease; to measure throttling for a single operation, diff each node's values (keyed by node ID and incarnation) against a baseline captured beforehand.

## Limitations

- No cancel or rollback command for an in-flight scaling operation.
- Scaling commands do not repartition the request ledger. That requires
  [separate enrollment](../design/exactly-once-writes.md#moving-a-request-ledger-range).

## Source map

- cmd/vibedb/cluster_control.go · cluster_scale_init.go · [internal/clustercontrol/control.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clustercontrol/control.go)
- [internal/gatewayruntime/cluster_control.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/cluster_control.go) · [scaling_controller.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/scaling_controller.go)
