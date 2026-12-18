# Connect two Go processes

[API guides](README.md) / [Go sessions](sql.md)

The [native wire protocol](../reference/native-wire.md) needs a
dedicated connection. Both peers must support the same protocol version.
Use the [PostgreSQL endpoint](pgwire.md) for clients that speak PostgreSQL.

**Authenticate before calling `ServeRemote`.** The protocol supplies
neither encryption nor identity checks. Across hosts, require verified
client certificates and verify the server name on the client. Derive
the identity from the authenticated peer. Never accept a client’s own
claim about its permissions.

On the server, give `ServeRemote` ownership of both the connection and
the authorized session. The example uses a gateway. An embedded server
can supply a dedicated `*vibedb.Session` instead.

```go
func serve(ctx context.Context, conn net.Conn, backend *gateway.PostgreSQLBackend,
    identity pgwire.SessionIdentity) error {
    db, err := backend.OpenSession(ctx, identity)
    if err != nil {
        conn.Close()
        return err
    }
    return vibedb.ServeRemote(ctx, conn, db)
}
```

On the client, use a TLS configuration that trusts the server and
presents the correct client certificate.

```go
func connect(ctx context.Context, address string, config *tls.Config) (vibedb.DB, error) {
    dialer := tls.Dialer{Config: config}
    conn, err := dialer.DialContext(ctx, "tcp", address)
    if err != nil {
        return nil, err
    }
    return vibedb.OpenRemote(ctx, conn)
}
```

`Prepare` and `PrepareInsert` keep plans on the server until statement
or session close. Each execution takes one round trip. A direct `Exec`
or `QueryInto` sends SQL in one round trip. Prepare again after reconnecting.

| Per connection or request | Limit |
| --- | ---: |
| Open statements | 1,024 |
| Bound parameters per call | 65,535 |
| Frame payload | 16 MiB |
| Cells per result | 1,048,576 |

Results must fit both the frame and cell limits. Request bounded pages
for large results. A graph can exceed these limits because traversal
runs on the server and only the result crosses the wire.

## Handle a lost reply

Cancellation before dispatch leaves the session usable. In-flight
cancellation closes the connection. The server may finish a write
before it detects the disconnect. If `errors.Is(err, vibedb.ErrRemoteOutcomeUnknown)`,
reconnect and reconcile the write or commit before retrying. The client
never reconnects or retries automatically. Cancel the server context
to stop an idle session.

## Embed the gateway

Inside a coordinator, call `backend.OpenSession(ctx, identity)` on a
configured `*gateway.PostgreSQLBackend`. Authenticate the caller before
creating its `pgwire.SessionIdentity`. The backend authorizes each session.
Configure the executor for replicated reads, a write path for mutations
and the distributed transaction coordinator for explicit multi-shard writes.

When embedding the [gateway](../../gateway/distributed_tx_session.go),
use `BeginDistributedTx` for managed storage or `BeginDistributedTxInto`
with a separate `gateway.DistributedTxWorkspace` per active transaction.
Copies share one transaction. Close cursors, commit or roll back and
release all references before reusing the workspace. Calling `Txn()`
exposes the raw transaction and disables pooling for that handle.
