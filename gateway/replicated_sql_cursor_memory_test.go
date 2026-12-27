package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

type cursorMemWireResult struct {
	tag, code, message string
	rows               int
}

func cursorMemWireQuery(conn net.Conn, reader *bufio.Reader, sql string) (cursorMemWireResult, error) {
	var result cursorMemWireResult
	if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return result, err
	}
	var packet []byte
	frame := func(tag byte, payload []byte) {
		packet = append(packet, tag)
		packet = binary.BigEndian.AppendUint32(packet, uint32(len(payload)+4))
		packet = append(packet, payload...)
	}
	parse := append([]byte{0}, sql...)
	frame('P', append(parse, 0, 0, 0))
	frame('B', []byte{0, 0, 0, 0, 0, 0, 0, 0})
	frame('D', []byte{'P', 0})
	frame('E', []byte{0, 0, 0, 0, 0})
	frame('S', nil)
	if _, err := conn.Write(packet); err != nil {
		return result, err
	}
	var payload []byte
	for {
		var header [5]byte
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			return result, err
		}
		size := int(binary.BigEndian.Uint32(header[1:])) - 4
		if size < 0 || size > 64<<20 {
			return result, fmt.Errorf("invalid PostgreSQL message size %d", size)
		}
		if cap(payload) < size {
			payload = make([]byte, size)
		}
		payload = payload[:size]
		if _, err := io.ReadFull(reader, payload); err != nil {
			return result, err
		}
		switch header[0] {
		case 'Z':
			return result, nil
		case 'D':
			result.rows++
		case 'C':
			result.tag = strings.TrimSuffix(string(payload), "\x00")
		case 'E':
			for fields := payload; len(fields) > 1; {
				end := bytes.IndexByte(fields[1:], 0)
				if end < 0 {
					return result, errors.New("invalid PostgreSQL ErrorResponse")
				}
				switch fields[0] {
				case 'C':
					result.code = string(fields[1 : 1+end])
				case 'M':
					result.message = string(fields[1 : 1+end])
				}
				fields = fields[end+2:]
			}
		}
	}
}

// Regression test for single-shard cursor streams: releasePlan zeroes
// plan.inlineScopes after Executor.single returns, so cursorStream must own
// its AccessScopes slice. Otherwise every SQLCursorNext and SQLCursorClose
// fails ValidateRequest and leaks the shard cursor and its node query share
// charge (exhausting the 281,857,205-byte share of a 768 MiB bound within ~66
// executions of SELECT id, v FROM nm01 ORDER BY v DESC).
func TestSingleShardCursorOwnsAccessScopesAndReleasesNodeMemory(t *testing.T) {
	ledger := nodemem.NewLedger(nodemem.PlanFor(768 << 20))
	nodemem.Install(ledger)
	defer nodemem.Install(nil)

	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{41, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{51, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x51}
	userNode := rafttransport.NodeID{0x61}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	createSQL := `CREATE TABLE nm01 (id TEXT PRIMARY KEY, v TEXT NOT NULL)`

	nmGroup := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist:          "nm01-data",
		shard:         "all",
		allocGen:      1,
		keyRange:      fullRange,
		baseTable:     "nm01",
		baseCreateSQL: createSQL,
		nodeBase:      0x40,
		groupSalt:     0x41,
		endpointPref:  "nm01",
	})
	manifest, err := distribution.NewManifest("nm01-data", 17, []distribution.Shard{{
		ID: "all", AllocationGeneration: 1, Epoch: 11,
		Leaders: []distribution.EndpointID{"nm01-a", "nm01-b", "nm01-c"},
		Range:   fullRange,
	}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: "nm01-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion}},
		Placements:    []distribution.TablePlacement{{Table: "nm01", Distribution: "nm01-data", Columns: []string{"/id"}}},
		Manifests:     []*distribution.Manifest{manifest},
	}
	endpoints := map[distribution.EndpointID]string{
		"nm01-a": "127.0.0.1:37001", "nm01-b": "127.0.0.1:37002", "nm01-c": "127.0.0.1:37003",
		"nm01-native-a": nmGroup.rpcAddrs[0], "nm01-native-b": nmGroup.rpcAddrs[1], "nm01-native-c": nmGroup.rpcAddrs[2],
		"nm01-control-a": "127.0.0.1:37201", "nm01-control-b": "127.0.0.1:37202", "nm01-control-c": "127.0.0.1:37203",
	}
	snap, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, nil, nil,
		[]ReplicatedShardDescriptor{nmGroup.descriptor},
		[]ReplicatedTableProfile{nmGroup.profile},
		[]ReplicatedTableDeclaration{{Table: "nm01", CreateTable: createSQL}},
	)
	if err != nil {
		t.Fatal(err)
	}
	holder := NewCatalogHolder(snap)
	gatewayProfile := tlsAuth.profile(t, rafttransport.PeerIdentity{TrustDomain: domain, Node: gatewayNode})
	dialer := &net.Dialer{}
	muxClient, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS:                      gatewayProfile,
		Dial:                     func(ctx context.Context, addr string) (net.Conn, error) { return dialer.DialContext(ctx, "tcp", addr) },
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           16,
		MaxPerEndpoint:           2,
		MaxIdlePerEndpoint:       2,
		MaxHandshakes:            8,
		MaxWaiters:               32,
		MaxIdleAge:               time.Minute,
		MaxLifetime:              time.Hour,
		MaxInFlightPerConnection: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = muxClient.Close() })
	repExec, err := NewReplicatedExecutor(muxClient, 5, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	exec := NewExecutor(&ReplicatedSQLTransport{Executor: repExec}, holder, Options{})
	participants, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:           holder,
		Executor:          repExec,
		Authority:         userAuth,
		RecoveryAuthority: serviceauthz.Authority{Node: liveRF3InternalNode, Generation: 1},
		Tenant:            []byte("nm-tenant"),
	})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Participants: participants,
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}

	writeServer, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor:       exec,
		Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return userAuth, nil },
		DistributedTxn: coord,
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writeServer.Close() })
	writer := openSQLDiagnosticWireSession(t, writeServer)
	payload := strings.Repeat("x", 6<<10)
	for batch := range 5 {
		var values strings.Builder
		for row := range 50 {
			if row > 0 {
				values.WriteByte(',')
			}
			fmt.Fprintf(&values, "('%03d-%02d', '%s%03d%02d')", batch, row, payload, 999-batch, row)
		}
		wireRequireOK(t, writer.query(t, "INSERT INTO nm01 (id, v) VALUES "+values.String()), 'I')
	}

	readServer, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor:       exec,
		Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return userAuth, nil },
		DistributedTxn: coord,
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			return nil, errors.New("read only")
		},
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = readServer.Close() })

	const iterations = 80
	var startPages uint64
	for _, srv := range nmGroup.servers {
		startPages += srv.SQLCursorPages()
	}
	for i := range iterations {
		client, backend := net.Pipe()
		done := make(chan struct{})
		go func() {
			defer close(done)
			readServer.ServeConn(backend)
		}()
		reader := bufio.NewReader(client)
		typedProtocolStartup(t, client, reader)
		res, qErr := cursorMemWireQuery(client, reader, "SELECT id, v FROM nm01 ORDER BY v DESC")
		_ = client.Close()
		<-done
		if qErr != nil {
			t.Fatalf("attempt %d transport err: %v", i, qErr)
		}
		if res.code != "" {
			t.Fatalf("attempt %d failed: code=%s msg=%s queryUsed=%d limit=%d",
				i, res.code, res.message, ledger.Query.Used(), ledger.Query.Limit())
		}
		if res.rows != 250 {
			t.Fatalf("attempt %d rows=%d, want 250", i, res.rows)
		}
		if used := ledger.Query.Used(); used != 0 {
			t.Fatalf("attempt %d leaked query memory: used=%d limit=%d", i, used, ledger.Query.Limit())
		}
	}
	var endPages uint64
	for _, srv := range nmGroup.servers {
		endPages += srv.SQLCursorPages()
		if c := srv.SQLCursorCount(); c != 0 {
			t.Fatalf("shard left %d open cursors", c)
		}
	}
	if got := endPages - startPages; got < iterations {
		t.Fatalf("served %d continuation pages across %d queries; expected multi-page single-shard cursor", got, iterations)
	}

	// Verify early close sends a valid SQLCursorClose after releasePlan zeroes inlineScopes.
	ctx, err := serviceauthz.WithAuthority(t.Context(), userAuth)
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Query(withSQLStreamRequest(ctx), Query{SQL: "SELECT id, v FROM nm01 ORDER BY v DESC", Class: ClassBatch})
	if err != nil || res.stream == nil {
		t.Fatalf("early close stream open: %v (stream=%v)", err, res != nil && res.stream != nil)
	}
	if err := res.stream.Close(); err != nil {
		t.Fatalf("early close: %v", err)
	}
	for _, srv := range nmGroup.servers {
		if c := srv.SQLCursorCount(); c != 0 {
			t.Fatalf("early close left %d open cursors", c)
		}
	}
	if stats := ledger.Stats(); stats.Charged[nodemem.ShareQuery] != 0 || stats.RegisteredStatements != 0 || stats.Refused[nodemem.ShareQuery] != 0 {
		t.Fatalf("unexpected ledger stats after queries: %+v", stats)
	}
}
