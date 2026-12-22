# Scale out, rebalance, and decommission nodes

[Documentation](../README.md) / [Operations](README.md) / Scaling

Use this page to add a storage node to a running cluster, spread replicas
across nodes, or retire a node without losing a replica. A node can join
successfully without receiving a replica. Track membership, placement and
retirement as three separate outcomes.

| Goal | Evidence before proceeding |
| --- | --- |
| Add capacity | `cluster nodes` lists the new ID as `active`. |
| Spread traffic | Check moved-group counts and any [placement advisories](#failure-domains). |
| Stop a process | Confirm `state=decommissioned`, `safe_to_stop=true` and no `blocker=` line. |

Use a surviving frontend for every command. There is no cancellation or
rollback command. Save each request ID before submitting the change.
[Reuse the ID](#retry-and-exit-rules) after a disconnect. The
[Linux test](../benchmarks/seamless-scale-in-out-method.md) adds a fourth
node and returns to three under load.

## Prerequisites: bootstrap operator and node credentials

Use the same build for every node and CLI. Replace the sample paths and
loopback addresses with your own. Set `gateway_id` to the 32-hex ID of
the surviving frontend. The first two commands use the CA key and update
authorization policy. Keep the resulting private material off public hosts.
Run `serve-node` in its own terminal.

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

`--grant-node` is required. It names each controller or frontend node
allowed to drive the new node, and repeats or takes a comma-separated
list. Without it `init-node` names the missing flags, prints its usage
and exits with status 2.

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

`lifecycle` is `joining`, `active`, `draining` or `decommissioned`. Record
each node's 32-hex ID and `incarnation` (required by `decommission`).

## Add a node (`join`)

Generate a 64-hex ID once. Save the operation ID returned by `join`
as `operation` for later status checks.

```sh
req_id=$(openssl rand -hex 32)
printf '%s\n' "$req_id"
vibedb cluster join --profile /abs/operator/operator-profile.vibejson \
  --node-file /abs/node-4/init/node-descriptor.vibejson \
  --request-id "$req_id" --wait 10m --json

vibedb cluster status --profile /abs/operator/operator-profile.vibejson \
  --operation "${operation:?}" --wait 5m --json
```

**Success:** `state=complete`, no blockers, node `active` in `cluster nodes`.
Without `--wait` a mutating command returns at once with `state=reserved`,
and you follow it with `status`.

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

A `join` or `rebalance` is not stuck in that case. When nothing else can move,
it completes and reports the replicas it left in place as advisories, not
blockers:

```text
op=cluster_status ok=true request_id=<64 hex> operation_id=<64 hex> state=complete catalog_generation=<n> directory_revision=<n> safe_to_stop=false
advisory=unplaced_failure_domain replicas=2 detail=completed with 2 replicas not movable to the requested target: failure-domain (its failure domain is already used by another replica of the group); they remain on their current nodes
```

A rebalance words the target as `any other storage node`.

`--json` carries the same data in `advisories` (`code`, `replicas`, `detail`).
If every replica is constrained, the joined node is `active` and receives no
replica. A `join` whose node shares its label with existing storage nodes also
returns `advisory=shared_failure_domain` when it is submitted; the join is still
admitted. Decommission has no such exception: the retiring node's replicas must
leave, so a decommission with no admissible target stays blocked.

## Rebalance

Generate the ID once and record it. For a retry, reuse the saved value.

```sh
rebalance_id=$(openssl rand -hex 32)
printf '%s\n' "$rebalance_id"
vibedb cluster rebalance --profile /abs/operator/operator-profile.vibejson \
  --desired-node-count 4 --max-moves 32 --max-migration-bytes 67108864 \
  --request-id "$rebalance_id" --wait 10m --json
```

Flags: `--desired-node-count` (≤4096), `--max-moves` (default and maximum
4096), `--max-migration-bytes` (default 1 GiB), `--hysteresis-ppm` (default
0, at most 1000000). Move and byte budgets apply across the entire durable
operation (including restarts). A count above 4096 prints that limit and
the usage line, and exits with status 2.

## Decommission a node

Set `retiring_id` and `incarnation` from the saved `cluster nodes` output.
Confirm the node is not the sole designated controller. Generate and save
the request ID once. Reuse it for retries.

```sh
decommission_id=$(openssl rand -hex 32)
printf '%s\n' "$decommission_id"
vibedb cluster decommission --profile /abs/operator/operator-profile.vibejson \
  --node "${retiring_id:?}" --incarnation "${incarnation:?}" \
  --request-id "$decommission_id" --wait 10m --json
```

Poll `cluster status --operation <id>` until the first line reads
`state=decommissioned` and `safe_to_stop=true` and no `blocker=` line
follows. Only then stop the process. A decommission never reports
`state=complete`: its state is the node's lifecycle, `draining` and then
`decommissioned`. With `--json`, `"safe_to_stop":true` is always present,
while `blockers` and `retiring_references` are left out once they are
empty or zero.
Open client sessions on the retiring frontend hold blocker `gateway_sessions`
until they disconnect (or until `-frontend-drain-grace-period` force-closes
them). Do not retire a sole designated controller
(`sole_designated_controller`).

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

- `--wait` holds up to `24h` without cancelling the operation on timeout.
  A longer value prints `--wait exceeds the 24-hour bound` and exits with
  status 2. The wait ends as soon as the operation completes, is safe to
  stop or reports any blocker. A decommission reports its progress as
  blockers, so `decommission --wait 10m` usually returns at once. Poll
  `status` in a loop instead.
- Exit `0` means `ok=true` (still inspect blockers); exit `1` is `ok=false` or
  transport error; exit `2` is usage error. Use `--json` for full phase,
  budget, and moved-group counts.
- `status` lists each active group enrollment of the operation
  (`enrollment group=... ordinal=... state=... target=... move_operation_id=...`;
  `enrollments` in JSON), so a stalled move names its row state and move.
- `nodes` and `status` report migration throttling per node
  (`throttled_calls`, `throttled_bytes`, printed only when non-zero) and,
  with `--json`, as a cluster `budget` sum. Both
  are process-lifetime counters: a process restart resets a node's values and
  a retired node stops reporting, so the cluster sum can drop. To measure the
  throttling of one operation, compare each node's values against a reading
  taken before it, per node and incarnation.

## Limitations

- No cancel or rollback command for an in-flight scaling operation.
- Scaling commands do not repartition the request ledger. That requires
  [separate enrollment](../design/exactly-once-writes.md#moving-a-request-ledger-range).

## Source map

- [cmd/vibedb/cluster_control.go](../../cmd/vibedb/cluster_control.go) · [cluster_scale_init.go](../../cmd/vibedb/cluster_scale_init.go) · [internal/clustercontrol/control.go](../../internal/clustercontrol/control.go)
- [internal/gatewayruntime/cluster_control.go](../../internal/gatewayruntime/cluster_control.go) · [scaling_controller.go](../../internal/gatewayruntime/scaling_controller.go)
