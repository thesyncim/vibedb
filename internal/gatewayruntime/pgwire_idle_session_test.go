package gatewayruntime

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

func startGatewayPostgreSQLWithOptions(
	ctx context.Context,
	opts PGEndpointOptions,
	executor *gateway.Executor,
	authority serviceauthz.Authority,
	write func(context.Context, serviceauthz.Authority, gateway.Query) (*gateway.Result, error),
	logf func(string, ...any),
) (*pgwire.Server, error) {
	server, err := preparePGServer(ctx, opts, executor, authority, write)
	if err != nil {
		return nil, err
	}
	return servePGServer(ctx, server, opts, logf, nil, nil)
}

// The cluster's PostgreSQL endpoint never closes a session for being idle:
// idle_session_timeout starts at zero, and a session that waits between
// statements is still served afterwards.
func TestGatewayPostgreSQLEndpointHasNoIdleClose(t *testing.T) {
	snap, err := gateway.LoadSnapshot(runtimeLifecycleCatalog(t))
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	replicatedExec, err := gateway.NewReplicatedExecutor(noopRoundTripper{}, 1, time.Second)
	if err != nil {
		t.Fatalf("NewReplicatedExecutor: %v", err)
	}
	exec := gateway.NewExecutor(&gateway.ReplicatedSQLTransport{Executor: replicatedExec},
		gateway.NewCatalogHolder(snap), gateway.Options{})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 7
	var address string
	logf := func(format string, args ...any) {
		// The endpoint logs its bound address, synchronously, as the first
		// argument. Later lines come from the serving goroutine and may
		// outlive the test, so they are not forwarded to t.
		if strings.Contains(format, "PostgreSQL RF3 endpoint") && len(args) > 0 {
			address = fmt.Sprint(args[0])
		}
	}
	server, err := startGatewayPostgreSQLWithOptions(ctx, PGEndpointOptions{Address: "127.0.0.1:0"},
		exec, authority, nil, logf)
	if err != nil {
		t.Fatalf("start PostgreSQL endpoint: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	if address == "" {
		t.Fatal("the endpoint did not report its address")
	}

	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	r := bufio.NewReader(conn)
	startup := binary.BigEndian.AppendUint32(nil, 3<<16)
	startup = append(startup, "user\x00local\x00database\x00vibedb\x00\x00"...)
	if _, err := conn.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(startup)+4)), startup...)); err != nil {
		t.Fatal(err)
	}
	readUntilReady(t, conn, r)

	show := func() string {
		t.Helper()
		query := append([]byte("SHOW idle_session_timeout"), 0)
		msg := append([]byte{'Q'}, binary.BigEndian.AppendUint32(nil, uint32(len(query)+4))...)
		if _, err := conn.Write(append(msg, query...)); err != nil {
			t.Fatal(err)
		}
		return readUntilReady(t, conn, r)
	}
	if got := show(); !strings.Contains(got, "D:0") {
		t.Fatalf("SHOW idle_session_timeout = %q, want 0", got)
	}
	time.Sleep(500 * time.Millisecond)
	if got := show(); !strings.Contains(got, "D:0") {
		t.Fatalf("SHOW after an idle wait = %q, want the session still served", got)
	}
}

// readUntilReady reads backend messages through ReadyForQuery and returns the
// tags it saw, with the first column of each DataRow as "D:<value>".
func readUntilReady(t *testing.T, conn net.Conn, r *bufio.Reader) string {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	var seen strings.Builder
	for {
		var head [5]byte
		if _, err := io.ReadFull(r, head[:]); err != nil {
			t.Fatalf("read backend message after %q: %v", seen.String(), err)
		}
		body := make([]byte, int(binary.BigEndian.Uint32(head[1:]))-4)
		if _, err := io.ReadFull(r, body); err != nil {
			t.Fatalf("read backend message body: %v", err)
		}
		switch head[0] {
		case 'E':
			t.Fatalf("ErrorResponse: %q", body)
		case 'D':
			if len(body) >= 6 {
				n := int(int32(binary.BigEndian.Uint32(body[2:6])))
				if n >= 0 && 6+n <= len(body) {
					seen.WriteString("D:" + string(body[6:6+n]) + " ")
					continue
				}
			}
		}
		seen.WriteByte(head[0])
		seen.WriteByte(' ')
		if head[0] == 'Z' {
			return seen.String()
		}
	}
}
