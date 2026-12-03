package gatewayruntime

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// postgresLeaderlessIssuerStub cannot open its issuer lane because the
// request-ledger group has no reachable leader: nothing is published.
type postgresLeaderlessIssuerStub struct{ postgresWriteServiceStub }

func (*postgresLeaderlessIssuerStub) OpenIssuer(context.Context, serviceauthz.Authority, gateway.ReplicatedIssuerOpen) (gateway.ReplicatedIssuerLaneGrant, error) {
	return gateway.ReplicatedIssuerLaneGrant{}, gateway.ErrReplicatedLeader
}

// postgresLeaderlessExecStub refuses every execution before admission
// because the data group has no reachable leader.
type postgresLeaderlessExecStub struct{ postgresWriteServiceStub }

func (s *postgresLeaderlessExecStub) ExecBatch(_ context.Context, _ serviceauthz.Authority, id durableExecBatchIdentity, q []gateway.Query) (durableExecBatchExecuteResult, error) {
	s.writes++
	s.identity, s.queries = id, q
	return durableExecBatchExecuteResult{}, errors.Join(gateway.ErrDurableSQLNotAdmitted, gateway.ErrReplicatedLeader)
}

// postgresLeaderlessAfterAdmissionStub loses its leader after the request
// was sent: the error carries no proof that nothing was admitted, and every
// replay of the same identity finds no leader either.
type postgresLeaderlessAfterAdmissionStub struct{ postgresWriteServiceStub }

func (s *postgresLeaderlessAfterAdmissionStub) ExecBatch(_ context.Context, _ serviceauthz.Authority, id durableExecBatchIdentity, q []gateway.Query) (durableExecBatchExecuteResult, error) {
	s.writes++
	s.identity, s.queries = id, q
	return durableExecBatchExecuteResult{}, gateway.ErrReplicatedLeader
}

func (s *postgresLeaderlessAfterAdmissionStub) ReplayBatch(context.Context, serviceauthz.Authority, durableExecBatchIdentity, []gateway.Query) (durableExecBatchExecuteResult, bool, error) {
	s.replays++
	return durableExecBatchExecuteResult{}, false, gateway.ErrReplicatedLeader
}

// A cluster write is 40001 only with proof that nothing was admitted: the
// issuer lane is opened before the statement exists in the ledger, and an
// execution refused before admission says so. A leader lost after the
// request was sent may have applied it, so it is 40003, as is any unknown
// outcome. None is ever XX000.
func TestPostgreSQLWriteAvailabilityFailureSQLState(t *testing.T) {
	for _, tc := range []struct {
		name    string
		service postgresDurableService
		code    string
	}{
		{"issuer lane leaderless", &postgresLeaderlessIssuerStub{}, "40001"},
		{"execution refused before admission", &postgresLeaderlessExecStub{}, "40001"},
		{"outcome unknown", &postgresWriteServiceStub{unknown: true}, "40003"},
		{"leader lost after the request was sent", &postgresLeaderlessAfterAdmissionStub{}, "40003"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			authority := serviceauthz.Authority{Generation: 1}
			authority.Node[0] = 7
			writer, err := openPostgresDurableWriter(filepath.Join(t.TempDir(), "writes"), authority, tc.service)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = writer.Close() })
			conn, r := startAvailabilityTestEndpoint(t, authority, writer.Write)
			fields := simpleQueryError(t, conn, r, `INSERT INTO messages (tenant_id, id) VALUES ('t', 'a')`)
			if fields['C'] != tc.code {
				t.Fatalf("%s: error fields=%q, want SQLSTATE %s", tc.name, fields, tc.code)
			}
		})
	}
}

func startAvailabilityTestEndpoint(
	t *testing.T, authority serviceauthz.Authority,
	write func(context.Context, serviceauthz.Authority, gateway.Query) (*gateway.Result, error),
) (net.Conn, *bufio.Reader) {
	t.Helper()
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
	var address string
	logf := func(format string, args ...any) {
		if strings.Contains(format, "PostgreSQL RF3 endpoint") && len(args) > 0 {
			address = fmt.Sprint(args[0])
		}
	}
	server, err := startGatewayPostgreSQLWithOptions(ctx, PGEndpointOptions{Address: "127.0.0.1:0"},
		exec, authority, write, logf, nil)
	if err != nil {
		t.Fatalf("start PostgreSQL endpoint: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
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
	if fields := readErrorUntilReady(t, conn, r); fields != nil {
		t.Fatalf("startup failed: %q", fields)
	}
	return conn, r
}

// simpleQueryError runs one simple query and returns its ErrorResponse fields.
func simpleQueryError(t *testing.T, conn net.Conn, r *bufio.Reader, sql string) map[byte]string {
	t.Helper()
	query := append([]byte(sql), 0)
	msg := append([]byte{'Q'}, binary.BigEndian.AppendUint32(nil, uint32(len(query)+4))...)
	if _, err := conn.Write(append(msg, query...)); err != nil {
		t.Fatal(err)
	}
	fields := readErrorUntilReady(t, conn, r)
	if fields == nil {
		t.Fatalf("%s succeeded, want an error", sql)
	}
	return fields
}

// readErrorUntilReady reads through ReadyForQuery and returns the fields of
// the ErrorResponse it saw, or nil.
func readErrorUntilReady(t *testing.T, conn net.Conn, r *bufio.Reader) map[byte]string {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	var fields map[byte]string
	for {
		var head [5]byte
		if _, err := io.ReadFull(r, head[:]); err != nil {
			t.Fatalf("read backend message: %v", err)
		}
		body := make([]byte, int(binary.BigEndian.Uint32(head[1:]))-4)
		if _, err := io.ReadFull(r, body); err != nil {
			t.Fatalf("read backend message body: %v", err)
		}
		switch head[0] {
		case 'E':
			fields = map[byte]string{}
			for _, field := range strings.Split(string(body), "\x00") {
				if len(field) > 1 {
					fields[field[0]] = field[1:]
				}
			}
		case 'Z':
			return fields
		}
	}
}
