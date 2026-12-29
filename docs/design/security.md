# Security model

[Documentation](../README.md) / [Design](README.md) / Security model

Cluster authorization separates identity from permission in two checks: the
listener authenticates the caller, and the receiving service verifies that the
authenticated identity holds the capability required for the requested
operation (for example, a gateway authorized to read user rows still requires
`backup` to export a backup).

| Entry point | Access control boundary |
| --- | --- |
| Embedded database | Application code and operating-system file permissions protect database files. |
| PostgreSQL endpoint | The listener authenticates clients according to its TLS and login configuration. |
| Internal cluster service | Mutual TLS authenticates the peer, and the receiving service enforces capabilities. |

**Invariant.** A cluster service executes an operation only when the peer's
certificate proves a listed node identity and the policy grants the required
capability—either directly to the peer for its own work or to the forwarded
user when the peer also holds `delegate`. Neither network placement nor a valid
certificate lacking the required grant suffices.

Deployment guidance and private vulnerability reporting live in
[Security](../../SECURITY.md).

## Trust model and transport (`servicetls`)

**Every member holding replication authority must be trusted.** Raft
tolerates crashes and network partitions, not Byzantine members; a compromised
replica can forge messages that appear to originate from a leader.

Peers prove a 16-byte `NodeID`, cluster ID, and incarnation via a critical
X.509 extension (DNS names and common names carry no authority).
`NodeAuthorizer` publishes the allowlist atomically: removing a peer blocks new
handshakes immediately while allowing existing streams to finish their current
handler. Peers also negotiate a per-service ALPN protocol during the handshake
so a stream opened for one service cannot be replayed against another:

| Service | Protocols |
| --- | --- |
| Raft | `vibedb-raft-ordinary`, `vibedb-raft-snapshot` |
| Shard | `vibedb-shard-native`, `vibedb-shard-sql`, `vibedb-shard-control` |
| Gateway | `vibedb-gateway-client`, `vibedb-gateway-control` |

## Capabilities and delegation (`serviceauthz`)

For forwarded statements, replicas verify both the gateway's `delegate` grant
and the user's `NodeID` and required capability against the exact policy
generation (invalid statements cannot authorize actions). For recovery and
ledger work of its own, the gateway authenticates under its service identity.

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

`vibedb cluster policy show` prints the policy generation and one line per
principal. The following output comes from the policy written by
`vibedb cluster dev` for a three-node cluster (with node IDs shortened):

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

Here, the three storage identities and client hold only data access, two
gateways can delegate and recover requests, and the controller gateway
additionally holds `membership` and `backup`; no principal holds
`restore_activate`.

The policy format fixes key names, key order, and capability order, rejecting
any non-canonical file whole with `serviceauthz: invalid policy`. Capabilities
must appear in the order: `data_read`, `data_write`, `schema`, `delegate`,
`membership`, `topology`, `transaction_recovery`, `request_ledger`,
`execution_pin`, `backup`, `restore_activate`. Both `policy grant` and
`policy revoke --capabilities` emit names in canonical order regardless of
input order and reject unknown names without modifying the file.

### Example permissions

A backup worker holding `backup` may stage a restore onto a closed target,
whereas opening that target requires a separate `restore_activate` grant.
Similarly, `data_write` alone cannot publish topology changes even though the
catalog itself is stored in a replicated table.

## At-rest and client authentication

**Storage.** Per-group write-ahead logs and shared node logs encrypt records
with AES-256-GCM and bind each log to its group or node with a digest chain.
Database table files, backup repositories, and private keys must be protected
separately.

**PostgreSQL.** Remote deployments should enable `pgwire.RequireTLS` and
`pgwire.SCRAM`, negotiating TLS via `SSLRequest` and authenticating passwords
with `SCRAM-SHA-256`. Reserve `Trust` for loopback only, where connections run
under the configured frontend principal.

**Credential rotation.** Use the [cluster CLI](../reference/cli.md) with your
CA (`init-operator` and `init-node` issue credentials, and `policy show`,
`policy grant`, and `policy revoke` manage grants; `cluster dev` generates
disposable credentials). When renewing certificates, preserve the identity and
leaf key with `rotate-cert --reuse-key` and send `SIGHUP` to publish the
updated chain and roots atomically without dropping streams; peers pin the key
digest per incarnation, so replacing the key requires a new physical peer
record.

## Roles on several gateways

Each gateway caches catalog roles in memory under a one-second lease measured
from before the linearizable catalog read is sent, using a clock that continues
advancing during sleep (`CLOCK_BOOTTIME` on Linux, `CLOCK_MONOTONIC_RAW` on
macOS). There is no background renewal: any statement observing more than half
the lease elapsed kicks off an asynchronous linearizable read of a small
catalog record without waiting, while a gateway idle past one second blocks on
that read.

`REVOKE`, `DROP ROLE`, `ALTER ROLE`, `DROP VIEW`, and view-replacing
`CREATE OR REPLACE VIEW` statements wait 1.05 seconds after committing before
replying so every lease started before the commit has expired—requiring neither
a gateway list nor writes to data shards. A transaction modifying multiple
views waits once at `COMMIT`. Because the wait holds no lock and begins only
after the outcome is decided, cancelling it does not convert a committed change
into an error (a client disconnecting during the wait observes no reply, as on
any commit, and replaying the statement waits again). A script issuing 100
sequential `REVOKE` statements on one session therefore takes roughly 105
seconds, though one statement can name multiple tables and roles and wait once,
and concurrent sessions wait in parallel.

Additive changes—`GRANT`, `CREATE ROLE`, `CREATE VIEW`, and
`ALTER ROLE ... SET`—reply immediately; any refused statement re-reads the
catalog once before failing so new grants take effect everywhere immediately.
When a lease expires and the catalog group fails to answer for three seconds,
statements on sessions with a role, new logins, and statements referencing a
view fail closed with `57P03`, while roleless sessions continue serving other
statements.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A principal holding only `backup` is denied every serving, delegation, membership and topology capability. | `TestBackupCapabilityCannotAcquireServingOrTopologyAuthority` in [policy_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/serviceauthz/policy_test.go) |
| After a role or view change returns, another gateway refuses the old grant, login, membership and view. | `TestRevokedAuthorizationOnAnotherGateway`, `TestChangedLoginOnAnotherGateway` and `TestPreparedStatementFollowsAuthorizationAndViews` in [authorization_freshness_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/authorization_freshness_test.go) |
| A gateway that cannot reach the catalog refuses statements that depend on a role. | `TestAuthorizationFailsClosedWithoutCatalog` in the same file |
| `restore_activate` is independent of the other capabilities. | `TestRestoreActivationCapabilityIsIndependent` |
| The loader accepts a policy written in the fixed order, including `backup` and `restore_activate` on their own. | `TestLoadVibeJSONBoundsAndCanonicalPolicy` in [load_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/serviceauthz/load_test.go) |
| `policy show`, `grant` and `revoke` on the cases the test covers. It does not cover the ordering defect above. | `TestClusterPolicyShowGrantRevoke` in cluster_pki_policy_test.go |

## Limitations

- Operators manage the CA, distribute secrets across hosts, and supply any
  external key management or hardware security module.
- Cluster capabilities apply cluster-wide per principal. Embedded SQL provides
  separate durable roles and table permissions via `CREATE ROLE`, `ALTER ROLE`,
  `DROP ROLE`, `GRANT`, `REVOKE`, and `SET ROLE` backed by immutable permission
  snapshots; row-level security is unavailable.
- On a cluster, roles, grants, and `ALTER ROLE ... SET` defaults reside in the
  replicated catalog. Once `REVOKE`, `DROP ROLE`, or `ALTER ROLE` returns, no
  gateway starts a new statement or login under the old state (see
  [Roles on several gateways](#roles-on-several-gateways)), while already
  running statements and cursors finish as in PostgreSQL.
- Revocation alone does not close already open streams.

## Source map

- Identity, TLS & authorizer: [internal/rafttransport/identity.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/identity.go), [internal/servicetls/server.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/servicetls/server.go)
- Policies & delegation: [internal/serviceauthz/policy.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/serviceauthz/policy.go), [shardservice/replicated_dispatch.go](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_dispatch.go)
- WAL encryption: [internal/raftstore/codec.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/codec.go)
