# Security model

[Documentation](../README.md) / [Design](README.md) / Security model

A request passes two checks. The listener establishes an identity. The
service decides whether that identity can perform this operation. For
example, a gateway that can read user data still needs a separate grant
to export a backup.

| Entry point | Who controls access? |
| --- | --- |
| Embedded database | The application and the operating system protect the files. |
| PostgreSQL endpoint | The listener authenticates clients. Check its TLS and login settings. |
| Internal cluster service | Mutual TLS identifies the peer. The receiving service enforces its capabilities. |

**Invariant.** A cluster service runs an operation only when the peer's
certificate proves a listed node identity and the policy grants the
capability that operation requires: to the peer itself for its own work,
or to the user it forwards for, in which case the peer must also hold
`delegate`. Neither a network position nor a valid certificate without a
grant is enough.

For deployment precautions and private reporting see [Security](../../SECURITY.md).

## Trust model and transport (`servicetls`)

**Trust every member with replication authority.** Raft handles crashes and
partitions. A compromised member can send messages that appear to come
from a leader.

Peers prove a 16-byte NodeID, cluster ID and incarnation in a critical X.509
extension. DNS names and certificate common names grant no privileges.
`NodeAuthorizer` publishes the allowlist atomically. Removing a peer blocks
new handshakes. Existing streams can finish their current handler.

A peer also negotiates an application protocol (ALPN) during the handshake.
Each listener accepts its own protocol so a stream for one service cannot
be reused for another.

| Service | Protocols |
| --- | --- |
| Raft | `vibedb-raft-ordinary`, `vibedb-raft-snapshot` |
| Shard | `vibedb-shard-native`, `vibedb-shard-sql`, `vibedb-shard-control` |
| Gateway | `vibedb-gateway-client`, `vibedb-gateway-control` |

## Capabilities and delegation (`serviceauthz`)

For a forwarded statement the replica checks the gateway's `delegate`
grant, then checks the user's NodeID and required capability against
the exact policy generation. An invalid statement cannot authorize an
action. For its own recovery and ledger work, the gateway presents its
service identity.

| Capability | Grants |
| --- | --- |
| `data_read`, `data_write`, `schema` | Read rows, modify rows or change a schema according to the parsed operation |
| `delegate` | Forward a user's NodeID and policy generation |
| `membership` | Change replica membership or transfer leadership under an approved plan |
| `topology` | Publish catalog changes and coordinate splits and moves |
| `transaction_recovery` | Inspect transaction decisions for recovery |
| `request_ledger` | Access durable request records |
| `execution_pin` | Manage catalog records that protect work in progress |
| `backup` | Export or stage a restore while the target remains closed |
| `restore_activate` | Activate a prepared cluster once |

### Read a policy

`vibedb cluster policy show` prints the generation and one line per
principal. This is the policy `vibedb cluster dev` wrote for a three-node
cluster, with the node IDs shortened:

```console
$ vibedb cluster policy show --policy <root>/authorization-policy.vibejson
generation=1 principals=7
03c0… data_read,data_write,delegate,execution_pin,request_ledger,schema,topology,transaction_recovery
1775… data_read,data_write
52b5… data_read,data_write
6278… data_read,data_write
72ca… backup,data_read,data_write,delegate,execution_pin,membership,request_ledger,schema,topology,transaction_recovery
9e1f… data_read,data_write
bc83… data_read,data_write,delegate,execution_pin,request_ledger,schema,topology,transaction_recovery
```

The three storage identities and the client hold only data access. Two
gateways can delegate and recover requests. One gateway, the controller,
also holds `membership` and `backup`. No principal holds
`restore_activate`.

The file is a strict format. Keys, their order and the order of the
capability names are fixed, and a file that departs from them is refused
whole with `serviceauthz: invalid policy`. Capabilities must appear in
this order: `data_read`, `data_write`, `schema`, `delegate`, `membership`,
`topology`, `transaction_recovery`, `request_ledger`, `execution_pin`,
`backup`, `restore_activate`.

`policy grant` and `policy revoke --capabilities` write the names in
this order, whatever order you pass them in, and refuse an unknown name
without changing the file.

### Example permissions

A backup worker with `backup` can stage a restore while the target is
closed. Opening that target requires a separate `restore_activate` grant.
Likewise, `data_write` alone cannot publish topology changes even though
the catalog itself lives in a replicated table.

## At-rest and client authentication

**Storage.** Per-group write-ahead logs and shared node logs use
AES-256-GCM. A digest chain binds each log to its group or node. Protect
other files, backup repositories and private keys separately.

**PostgreSQL.** For remote clients use `pgwire.RequireTLS` and
`pgwire.SCRAM`. The client negotiates TLS with `SSLRequest` and proves
its password with `SCRAM-SHA-256`. Reserve `Trust` for loopback. It runs
each connection under the configured frontend principal.

**Credential rotation.** Use the [cluster CLI](../reference/cli.md) with
your CA. `init-operator` and `init-node` issue credentials. Inspect and
change grants with `policy show`, `policy grant` and `policy revoke`.
`cluster dev` generates disposable credentials.

During renewal keep the identity and leaf key fixed. Run `rotate-cert
--reuse-key` and send `SIGHUP` to publish the chain and roots together
without closing streams. Peers pin the key digest for each incarnation.
Replacing the key requires a new physical peer record.

## Roles on several gateways

A gateway decides by the roles it holds in memory, for at most one second
after it asked the catalog group for the current generation. That is its
lease. Statements renew it: one that finds more than half of it used starts a
linearizable read of a small catalog record and does not wait. A gateway that
was idle for a second waits for that read. There is no background renewal.

`REVOKE`, `DROP ROLE`, `ALTER ROLE`, `DROP VIEW` and a `CREATE OR REPLACE VIEW`
that replaces a view reply 1.05 seconds after they commit. Every lease that
started before the commit has then ended. They need no list of gateways and
write nothing to the shards. A transaction that changes several views waits
once, at `COMMIT`. The wait holds no lock and starts after the outcome is
decided, so cancelling it does not turn a committed change into an error. A
client that disconnects during the wait gets no reply, as with any commit.
Repeating the statement is safe, and it waits again.

A script of 100 `REVOKE` statements on one session takes about 105 seconds.
One statement can name several tables and roles and waits once. Statements on
several sessions wait at the same time.

Other changes reply at once, such as `GRANT`, `CREATE ROLE`, `CREATE VIEW` and
`ALTER ROLE ... SET`. A refused statement reads the catalog again before it
fails, so a new grant works at once everywhere.

A lease is timed from before the catalog read is sent, on a clock that also
runs while the machine sleeps (`CLOCK_BOOTTIME` on Linux,
`CLOCK_MONOTONIC_RAW` on macOS). The read is linearizable.

When a lease has ended and the catalog group does not answer for three
seconds, these fail with `57P03`: statements of a session that has a role, new
logins, and statements that name a view. Sessions without a role keep running
their other statements.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A principal holding only `backup` is denied every serving, delegation, membership and topology capability. | `TestBackupCapabilityCannotAcquireServingOrTopologyAuthority` in [policy_test.go](../../internal/serviceauthz/policy_test.go) |
| After a role or view change returns, another gateway refuses the old grant, login, membership and view. | `TestRevokedAuthorizationOnAnotherGateway`, `TestChangedLoginOnAnotherGateway` and `TestPreparedStatementFollowsAuthorizationAndViews` in [authorization_freshness_test.go](../../gateway/authorization_freshness_test.go) |
| A gateway that cannot reach the catalog refuses statements that depend on a role. | `TestAuthorizationFailsClosedWithoutCatalog` in the same file |
| `restore_activate` is independent of the other capabilities. | `TestRestoreActivationCapabilityIsIndependent` |
| The loader accepts a policy written in the fixed order, including `backup` and `restore_activate` on their own. | `TestLoadVibeJSONBoundsAndCanonicalPolicy` in [load_test.go](../../internal/serviceauthz/load_test.go) |
| `policy show`, `grant` and `revoke` on the cases the test covers. It does not cover the ordering defect above. | `TestClusterPolicyShowGrantRevoke` in [cluster_pki_policy_test.go](../../cmd/vibedb/cluster_pki_policy_test.go) |

## Limitations

- Operators manage the CA, distribute secrets across hosts and supply any
  external key management or hardware security module.
- Cluster capabilities apply across the cluster for each principal. Embedded
  SQL has separate durable roles and table permissions through `CREATE ROLE`,
  `ALTER ROLE`, `DROP ROLE`, `GRANT`, `REVOKE` and `SET ROLE`. Readers use
  immutable permission snapshots. Row-level access rules are unavailable.
- On a cluster, roles, grants and `ALTER ROLE ... SET` defaults live in
  the replicated catalog. Once `REVOKE`, `DROP ROLE` or `ALTER ROLE` has
  returned, no gateway starts a statement or a login under the old state.
  See [Roles on several gateways](#roles-on-several-gateways). Statements
  and cursors already running continue, as in PostgreSQL.
- Revocation alone leaves open streams connected.

## Source map

- Identity, TLS & authorizer: [internal/rafttransport/identity.go](../../internal/rafttransport/identity.go), [internal/servicetls/server.go](../../internal/servicetls/server.go)
- Policies & delegation: [internal/serviceauthz/policy.go](../../internal/serviceauthz/policy.go), [shardservice/replicated_dispatch.go](../../shardservice/replicated_dispatch.go)
- WAL encryption: [internal/raftstore/codec.go](../../internal/raftstore/codec.go)
