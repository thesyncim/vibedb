# Connect two Go processes

[Documentation](../README.md) / [API guides](README.md) · [Go sessions](sql.md)

The [native wire protocol](../reference/native-wire.md) runs over a dedicated stream connection and requires both peers to support the same protocol version. For PostgreSQL-compatible clients and drivers, use the [PostgreSQL endpoint](pgwire.md) instead.

## Try it on loopback

The program below runs both ends of a native TCP connection in a single process. The server assigns each accepted connection its own session, and the client obtains a `vibedb.DB` matching the embedded session interface. It inserts a row, queries it back, closes both ends, and prints the server's exit status.

```go
package main

import (
	"context"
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
		return err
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

Closing the client terminates `ServeRemote` with a `nil` error. Plain TCP without TLS is acceptable only for single-process loopback tests like this one.

## Secure both ends

**Authenticate before calling `ServeRemote`.** The native wire protocol provides neither transport encryption nor peer authentication. Across hosts, require verified client certificates on the server and verify the server hostname on the client. Derive the session identity solely from the authenticated peer rather than trusting any claim sent by the client.

On the server side, `ServeRemote` takes ownership of both the connection and the authorized session. The snippet below opens a gateway session; an embedded server can pass a dedicated `*vibedb.Session` instead.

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

On the client side, dial with a TLS configuration that verifies the server certificate and presents the client's identity certificate:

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

`OpenRemote` takes ownership of `conn` and closes it if the handshake fails. Return an untyped `nil` on error as shown above; returning a typed `nil` `*vibedb.Remote` pointer directly would yield a non-nil `vibedb.DB` interface value.

`Prepare` and `PrepareInsert` retain compiled plans on the server until the statement or session closes, executing in a single round trip per call. Direct `Exec` and `QueryInto` calls likewise send SQL in one round trip. Statements must be prepared again after reconnecting.

| Per connection or request | Limit |
| --- | ---: |
| Open statements | 1,024 |
| Bound parameters per call | 65,535 |
| Frame payload | 16 MiB |
| Cells per result | 1,048,576 |

Returned results must satisfy both the frame payload limit and the cell count limit, so request bounded pages for large result sets. Graph traversals can inspect graphs larger than these limits because traversal executes on the server and only the final result crosses the wire.

## Handle a lost reply

Canceling a context before dispatch leaves the session usable, whereas canceling an in-flight request closes the underlying connection. Because the server may finish executing a write before it detects the disconnect, an error matching `errors.Is(err, vibedb.ErrRemoteOutcomeUnknown)` means the caller must reconnect and reconcile the write or commit outcome before retrying. The client never reconnects or retries automatically. Cancel the server context to terminate an idle session.

## Embed the gateway

Inside a coordinator process, call `backend.OpenSession(ctx, identity)` on a configured `*gateway.PostgreSQLBackend` after authenticating the caller and constructing its `pgwire.SessionIdentity`. The backend handles per-session authorization, while the executor configuration supplies replicated reads, a write path for mutations, and the distributed transaction coordinator for explicit multi-shard writes.

When embedding the gateway, call [`BeginDistributedTx`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_tx_handle.go) on `*gateway.Executor` for managed transaction storage. It returns a `gateway.DistributedTx` handle whose copies all refer to the same transaction; committing or rolling back invalidates every copy. Calling `Txn()` exposes the raw transaction object and disables recycling of its backing storage.

To manage backing storage explicitly, call [`BeginDistributedTxInto`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_tx_session.go) with a dedicated `gateway.DistributedTxWorkspace` per active transaction. Do not copy a workspace after its first use. Before reusing a workspace, close all cursors, commit or roll back the transaction, and drop every reference to it.
