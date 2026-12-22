package gateway

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"runtime/pprof"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
)

type liveRF3ReadBenchCluster struct {
	pgAddr string
	client *AuthenticatedReplicatedClient
	keys   []string
}

func startLiveRF3ReadBenchCluster(b *testing.B, rowCount int) *liveRF3ReadBenchCluster {
	b.Helper()
	keys := make([]string, rowCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%08d", i)
	}
	cluster := startLiveRF3BenchCluster(b, 1, nil, "id, n", rowCount, func(q []byte, i int) []byte {
		return fmt.Appendf(q, "('%s',%d)", keys[i], i)
	})
	cluster.keys = keys
	return cluster
}

// startLiveRF3BenchCluster serves the table messages from one or two RF3
// shards behind a gateway. Shard goroutines carry the profiler label
// side=shard and gateway goroutines side=gateway. wrap, if set, wraps every
// connection the gateway opens to a shard.
func startLiveRF3BenchCluster(
	b *testing.B, shards int, wrap func(net.Conn) net.Conn,
	columns string, rowCount int, appendRow func([]byte, int) []byte,
) *liveRF3ReadBenchCluster {
	b.Helper()
	tlsAuth := newGatewayTLSAuthority(b)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x50}
	userNode := rafttransport.NodeID{0x60}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}

	ranges := []distribution.KeyRange{{End: distribution.KeyspaceEnd{Max: true}}}
	if shards == 2 {
		boundary := distribution.KeyspacePoint{0x80}
		ranges = []distribution.KeyRange{
			{End: distribution.KeyspaceEnd{Point: boundary}},
			{Start: boundary, End: distribution.KeyspaceEnd{Max: true}},
		}
	}
	endpoints := map[distribution.EndpointID]string{}
	var (
		specs       []distribution.Shard
		descriptors []ReplicatedShardDescriptor
		profiles    []ReplicatedTableProfile
	)
	for i, keyRange := range ranges {
		id := distribution.ShardID(fmt.Sprintf("s%d", i))
		var shard *liveRF3ShardGroup
		pprof.Do(context.Background(), pprof.Labels("side", "shard"), func(context.Context) {
			shard = startLiveRF3ShardGroup(b, tlsAuth, domain, gatewayNode, userNode, id, uint64(i+1), keyRange, byte(0x10*(i+1)), byte(i+1))
		})
		spec := distribution.Shard{ID: id, AllocationGeneration: distribution.ShardAllocationGeneration(i + 1), Epoch: 11, Range: keyRange}
		for member, name := range []string{"a", "b", "c"} {
			leader := distribution.EndpointID(fmt.Sprintf("%s-%s", id, name))
			spec.Leaders = append(spec.Leaders, leader)
			endpoints[leader] = fmt.Sprintf("127.0.0.1:%d", 17001+10*i+member)
			endpoints[distribution.EndpointID(fmt.Sprintf("%s-native-%s", id, name))] = shard.rpcAddrs[member]
			endpoints[distribution.EndpointID(fmt.Sprintf("%s-control-%s", id, name))] = fmt.Sprintf("127.0.0.1:%d", 17201+10*i+member)
		}
		specs = append(specs, spec)
		descriptors = append(descriptors, shard.descriptor)
		profiles = []ReplicatedTableProfile{shard.profile}
	}
	defer pprof.SetGoroutineLabels(context.Background())
	pprof.SetGoroutineLabels(pprof.WithLabels(context.Background(), pprof.Labels("side", "gateway")))

	manifest, err := distribution.NewManifest("data", 17, specs)
	if err != nil {
		b.Fatal(err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{
			Name: "data", Arity: 1, MapperVersion: distribution.NativeMapperVersion,
		}},
		Placements: []distribution.TablePlacement{{
			Table: "messages", Distribution: "data", Columns: []string{"/id"},
		}},
		Manifests: []*distribution.Manifest{manifest},
	}
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, nil, nil,
		descriptors,
		profiles,
	)
	if err != nil {
		b.Fatal(err)
	}
	holder := NewCatalogHolder(snapshot)

	gatewayProfile := tlsAuth.profile(b, rafttransport.PeerIdentity{
		TrustDomain: domain, Node: gatewayNode,
	})
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	muxClient, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS: gatewayProfile,
		Dial: func(ctx context.Context, addr string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, "tcp", addr)
			if err == nil && wrap != nil {
				conn = wrap(conn)
			}
			return conn, err
		},
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           64,
		MaxPerEndpoint:           16,
		MaxIdlePerEndpoint:       16,
		MaxHandshakes:            16,
		MaxWaiters:               256,
		MaxIdleAge:               time.Minute,
		MaxLifetime:              time.Hour,
		MaxInFlightPerConnection: shardservice.DefaultReplicatedMuxMaxInFlight,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = muxClient.Close() })

	replicatedExec, err := NewReplicatedExecutor(muxClient, 5, 5*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	exec := NewExecutor(&ReplicatedSQLTransport{Executor: replicatedExec}, holder, Options{})

	// Seed rows via a temporary DistributedTxn PGWire session, then serve
	// autocommit reads on the production direct-read PostgreSQLBackend path.
	partStore, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:   holder,
		Executor:  replicatedExec,
		Authority: userAuth,
	})
	if err != nil {
		b.Fatal(err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: partStore,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		b.Fatal(err)
	}
	seedSrv, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: exec,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return userAuth, nil
			},
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		b.Fatal(err)
	}
	seedLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	seedServeDone := make(chan struct{})
	go func() {
		defer close(seedServeDone)
		_ = seedSrv.Serve(seedLn)
	}()
	seedConn := openBenchPGWireConn(b, seedLn.Addr().String())
	const batch = 64
	for start := 0; start < rowCount; start += batch {
		end := min(start+batch, rowCount)
		var q []byte
		q = append(q, "INSERT INTO messages ("...)
		q = append(q, columns...)
		q = append(q, ") VALUES "...)
		for i := start; i < end; i++ {
			if i > start {
				q = append(q, ',')
			}
			q = appendRow(q, i)
		}
		if err := seedConn.simpleQuery(string(q)); err != nil {
			b.Fatalf("seed batch %d: %v", start, err)
		}
	}
	seedConn.close()
	_ = seedLn.Close()
	_ = seedSrv.Close()
	<-seedServeDone

	srv, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: exec,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return userAuth, nil
			},
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		b.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(ln)
	}()
	b.Cleanup(func() {
		_ = ln.Close()
		_ = srv.Close()
		<-serveDone
	})

	return &liveRF3ReadBenchCluster{
		pgAddr: ln.Addr().String(),
		client: muxClient,
	}
}

type benchPGWireConn struct {
	conn   net.Conn
	reader *bufio.Reader
	out    []byte
	in     []byte
}

func openBenchPGWireConn(tb testing.TB, addr string) *benchPGWireConn {
	tb.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		tb.Fatal(err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c := &benchPGWireConn{
		conn:   conn,
		reader: bufio.NewReaderSize(conn, 32<<10),
		out:    make([]byte, 0, 512),
		in:     make([]byte, 0, 4096),
	}
	// PGWire v3.0 startup packet
	var body []byte
	body = binary.BigEndian.AppendUint32(body, 196608)
	body = append(body, "user\x00bench\x00database\x00app\x00\x00"...)
	pkt := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(pkt[:4], uint32(len(pkt)))
	copy(pkt[4:], body)
	if _, err := conn.Write(pkt); err != nil {
		tb.Fatal(err)
	}
	if _, err := c.drainUntilReady(); err != nil {
		tb.Fatal(err)
	}
	return c
}

func (c *benchPGWireConn) close() {
	_ = c.conn.Close()
}

func (c *benchPGWireConn) simpleQuery(sql string) error {
	_, err := c.simpleQueryRows(sql)
	return err
}

func (c *benchPGWireConn) simpleQueryRows(sql string) (int, error) {
	c.out = c.out[:0]
	c.out = append(c.out, 'Q', 0, 0, 0, 0)
	c.out = append(c.out, sql...)
	c.out = append(c.out, 0)
	binary.BigEndian.PutUint32(c.out[1:5], uint32(len(c.out)-1))
	if _, err := c.conn.Write(c.out); err != nil {
		return 0, err
	}
	return c.drainUntilReady()
}

// execParams matches pgx/v5 pgconn.ExecParams: Parse("") + Bind("","") + Describe('P',"") + Execute("",0) + Sync.
func (c *benchPGWireConn) execParams(sql string, param string) (int, error) {
	c.out = c.out[:0]
	// Parse: name="" + sql + numTypes(1) + oid(25=text)
	pStart := len(c.out)
	c.out = append(c.out, 'P', 0, 0, 0, 0)
	c.out = append(c.out, 0) // unnamed stmt
	c.out = append(c.out, sql...)
	c.out = append(c.out, 0)
	c.out = binary.BigEndian.AppendUint16(c.out, 1)
	c.out = binary.BigEndian.AppendUint32(c.out, 25)
	binary.BigEndian.PutUint32(c.out[pStart+1:pStart+5], uint32(len(c.out)-pStart-1))

	// Bind: portal="" + stmt="" + 0 param formats + 1 param + 0 result formats
	bStart := len(c.out)
	c.out = append(c.out, 'B', 0, 0, 0, 0)
	c.out = append(c.out, 0, 0) // portal="", stmt=""
	c.out = binary.BigEndian.AppendUint16(c.out, 0)
	c.out = binary.BigEndian.AppendUint16(c.out, 1)
	c.out = binary.BigEndian.AppendUint32(c.out, uint32(len(param)))
	c.out = append(c.out, param...)
	c.out = binary.BigEndian.AppendUint16(c.out, 0)
	binary.BigEndian.PutUint32(c.out[bStart+1:bStart+5], uint32(len(c.out)-bStart-1))

	// Describe Portal ""
	dStart := len(c.out)
	c.out = append(c.out, 'D', 0, 0, 0, 0, 'P', 0)
	binary.BigEndian.PutUint32(c.out[dStart+1:dStart+5], uint32(len(c.out)-dStart-1))

	// Execute Portal "" maxRows=0
	eStart := len(c.out)
	c.out = append(c.out, 'E', 0, 0, 0, 0, 0, 0, 0, 0, 0)
	binary.BigEndian.PutUint32(c.out[eStart+1:eStart+5], uint32(len(c.out)-eStart-1))

	// Sync
	c.out = append(c.out, 'S', 0, 0, 0, 4)

	if _, err := c.conn.Write(c.out); err != nil {
		return 0, err
	}
	return c.drainUntilReady()
}

func (c *benchPGWireConn) drainUntilReady() (int, error) {
	rows := 0
	var hdr [5]byte
	var errMsg string
	for {
		if _, err := io.ReadFull(c.reader, hdr[:]); err != nil {
			return rows, err
		}
		typ := hdr[0]
		length := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
		if length < 0 {
			return rows, fmt.Errorf("negative pgwire frame len %d", length)
		}
		if cap(c.in) < length {
			c.in = make([]byte, length)
		} else {
			c.in = c.in[:length]
		}
		if _, err := io.ReadFull(c.reader, c.in); err != nil {
			return rows, err
		}
		switch typ {
		case 'D':
			rows++
		case 'E':
			errMsg = string(c.in)
		case 'Z':
			if errMsg != "" {
				return rows, fmt.Errorf("pgwire error: %s", errMsg)
			}
			return rows, nil
		}
	}
}

func BenchmarkLiveRF3ReadThroughput(b *testing.B) {
	const rowCount = 256
	cluster := startLiveRF3ReadBenchCluster(b, rowCount)

	workloads := []struct {
		name     string
		sql      string
		wantRows int
		paramFor func(i int) string
	}{
		{
			name:     "point_hit",
			sql:      "SELECT id, n FROM messages WHERE id = $1",
			wantRows: 1,
			paramFor: func(i int) string { return cluster.keys[i%rowCount] },
		},
		{
			name:     "point_miss",
			sql:      "SELECT id, n FROM messages WHERE id = $1",
			wantRows: 0,
			paramFor: func(i int) string { return fmt.Sprintf("m%08d", i%rowCount) },
		},
		{
			name:     "range_64",
			sql:      "SELECT id, n FROM messages WHERE id >= $1 ORDER BY id LIMIT 64",
			wantRows: 64,
			paramFor: func(i int) string { return cluster.keys[(i*17)%(rowCount-64)] },
		},
	}

	for _, wl := range workloads {
		for _, clients := range []int{1, 8} {
			b.Run(fmt.Sprintf("%s/C%d", wl.name, clients), func(b *testing.B) {
				conns := make([]*benchPGWireConn, clients)
				for i := range conns {
					conns[i] = openBenchPGWireConn(b, cluster.pgAddr)
					defer conns[i].close()
					// Warmup each session.
					for w := 0; w < 8; w++ {
						rows, err := conns[i].execParams(wl.sql, wl.paramFor(w))
						if err != nil {
							b.Fatalf("warmup: %v", err)
						}
						if rows != wl.wantRows {
							b.Fatalf("warmup rows=%d want %d", rows, wl.wantRows)
						}
					}
				}

				var remaining atomic.Int64
				remaining.Store(int64(b.N))
				latencies := make([][]int64, clients)
				for i := range latencies {
					latencies[i] = make([]int64, 0, b.N/clients+64)
				}
				var firstErr atomic.Value
				var wg sync.WaitGroup

				b.ResetTimer()
				start := time.Now()
				for c := 0; c < clients; c++ {
					wg.Add(1)
					go func(cid int) {
						defer wg.Done()
						conn := conns[cid]
						lats := latencies[cid]
						idx := cid * 31
						for {
							if remaining.Add(-1) < 0 {
								break
							}
							t0 := time.Now()
							rows, err := conn.execParams(wl.sql, wl.paramFor(idx))
							dt := time.Since(t0).Nanoseconds()
							idx++
							if err != nil {
								firstErr.CompareAndSwap(nil, err)
								return
							}
							if rows != wl.wantRows {
								firstErr.CompareAndSwap(nil, fmt.Errorf("rows=%d want %d", rows, wl.wantRows))
								return
							}
							lats = append(lats, dt)
						}
						latencies[cid] = lats
					}(c)
				}
				wg.Wait()
				elapsed := time.Since(start)
				b.StopTimer()

				if v := firstErr.Load(); v != nil {
					b.Fatal(v.(error))
				}
				all := make([]int64, 0, b.N)
				for _, l := range latencies {
					all = append(all, l...)
				}
				slices.Sort(all)
				p99Us := 0.0
				if len(all) > 0 {
					p99Us = float64(all[(len(all)*99)/100]) / 1000.0
				}
				opsPerSec := float64(b.N) / elapsed.Seconds()
				b.ReportMetric(opsPerSec, "ops/s")
				b.ReportMetric(p99Us, "p99-us")
			})
		}
	}
}
