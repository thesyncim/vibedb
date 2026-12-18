# Connect two Go processes

[API guides](README.md) / [Go sessions](sql.md)

The [native wire protocol](../reference/native-wire.md) needs a
dedicated connection. Both peers must support the same protocol version.
Use the [PostgreSQL endpoint](pgwire.md) for clients that speak PostgreSQL.

## Try it on loopback

This program is both ends in one process. The server gives each accepted
connection its own session. The client gets a `vibedb.DB`, the same
interface an embedded session has. It prints the destination it stored
and then the server's exit status.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"

	"github.com/thesyncim/vibedb"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()

	// Server: one dedicated session per accepted connection.
	served := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			served <- err
			return
		}
		served <- vibedb.ServeRemote(ctx, conn, vibedb.OpenMemory())
	}()

	// Client: the same vibedb.DB interface as an embedded session.
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		return err
	}
	db, err := vibedb.OpenRemote(ctx, conn)
	if err != nil {
		return errors.Join(err, conn.Close())
	}
	if _, err := db.Exec(ctx, "CREATE TABLE trains (id INTEGER PRIMARY KEY, destination TEXT)"); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, "INSERT INTO trains VALUES (?, ?)", 7, "Lisbon"); err != nil {
		return err
	}
	var rows vibedb.Cursor
	if err := db.QueryInto(ctx, "SELECT destination FROM trains WHERE id = ?", []any{7}, &rows); err != nil {
		return err
	}
	for rows.Next() {
		destination, _ := rows.Cell(0).Text()
		fmt.Println(destination)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := db.Close(); err != nil {
		return err
	}
	fmt.Println("server:", <-served)
	return nil
}
```

```text
Lisbon
server: <nil>
```

Closing the client ends `ServeRemote` with a nil error. The loopback
socket here has no TLS, which is acceptable only when both ends are one
process. Everything below is about real deployments.

## Secure both ends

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
    db, err := vibedb.OpenRemote(ctx, conn)
    if err != nil {
        return nil, err
    }
    return db, nil
}
```

`OpenRemote` owns the connection and closes it when the handshake fails.
Return a plain `nil` on error as shown. Returning the `*vibedb.Remote`
result directly would hand the caller a non-nil `vibedb.DB` that holds
a nil pointer.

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

When embedding the gateway, call
[`BeginDistributedTx`](../../gateway/distributed_tx_handle.go) on the
`*gateway.Executor` for managed storage. It returns a
`gateway.DistributedTx` handle. Copies of the handle refer to one
transaction, and a commit or rollback invalidates every copy. Calling
`Txn()` on the handle exposes the raw transaction and stops its storage
from being recycled.

To control storage yourself, call
[`BeginDistributedTxInto`](../../gateway/distributed_tx_session.go) with
a separate `gateway.DistributedTxWorkspace` per active transaction.
Never copy a workspace after its first use. Close cursors, commit or
roll back and release all references before reusing it.
