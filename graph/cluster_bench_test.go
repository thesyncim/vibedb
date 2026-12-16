package graph

import (
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/sql/driver"
)

// Each vertex connects to its next 512 neighbors. Even targets have
// three parallel edges, odd targets one. The two extra edges cost more.
// A shortest path to n-1 takes n/512 hops. At equilibrium even and odd
// ranks are (1 +/- damping/2)/n since every window has equal parity.
type clusterRing uint32

const clusterReach = 512

func (d clusterRing) NodeCount() uint32  { return uint32(d) }
func (d clusterRing) Generation() uint64 { return 1 }
func (d clusterRing) OutEdgesInto(u NodeID, _ EdgeFilter, dst []Edge) []Edge {
	return d.row(u, false, dst)
}
func (d clusterRing) InEdgesInto(u NodeID, _ EdgeFilter, dst []Edge) []Edge {
	return d.row(u, true, dst)
}
func (d clusterRing) row(u NodeID, in bool, dst []Edge) []Edge {
	v := u + 1
	if in {
		v = (u + NodeID(d) - clusterReach) % NodeID(d)
	}
	dst = slices.Grow(dst, 3*clusterReach)
	for range clusterReach {
		if v >= NodeID(d) {
			v = 0
		}
		target := v
		if in {
			target = u
		}
		dst = append(dst, Edge{Target: v, Span: InvalidSpanID})
		if target%2 == 0 {
			e := Edge{Target: v, Span: InvalidSpanID, Type: 1}
			dst = append(dst, e, e)
		}
		v++
	}
	return dst
}

func clusterSize(t testing.TB) NodeID {
	t.Helper()
	n, err := strconv.ParseUint(os.Getenv("VIBEDB_CLUSTER_NODES"), 10, 31)
	if err != nil || n < 4096 || n%2048 != 0 {
		t.Fatal("VIBEDB_CLUSTER_NODES must be a multiple of 2048 >= 4096")
	}
	return NodeID(n)
}

func clusterMemory(t testing.TB) {
	for _, file := range []string{"memory.max", "memory.swap.max", "memory.peak", "memory.events"} {
		data, err := os.ReadFile("/sys/fs/cgroup/" + file)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s = %s", file, data)
		if file == "memory.max" && string(data) == "max\n" || file == "memory.swap.max" && string(data) != "0\n" {
			t.Fatal("benchmark requires a cgroup memory limit without swap")
		}
	}
}

type measuredShard struct {
	*FileTraversalShard
	calls uint64
	start runtime.MemStats
}

func (s *measuredShard) Expand(q *Expansion, p *ExpansionPage) error {
	if s.calls == 1 {
		runtime.ReadMemStats(&s.start)
	}
	s.calls++
	return s.FileTraversalShard.Expand(q, p)
}

// TestGraphShardNode is a single-client test service on the isolated
// Docker network created by scripts/bench/run-graph-cluster.sh.
func TestGraphShardNode(t *testing.T) {
	id := os.Getenv("VIBEDB_CLUSTER_SHARD")
	if id == "" {
		t.Skip("requires cluster benchmark")
	}
	i, err := strconv.Atoi(id)
	if err != nil || i < 0 || i >= 4 {
		t.Fatal(id)
	}
	n := clusterSize(t)
	started := time.Now()
	s := fileShard(t, t.TempDir(), clusterRing(n), NodeID(i)*(n/4), NodeID(i+1)*(n/4))
	ln, err := net.Listen("tcp4", ":9746")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	t.Logf("ready shard=%d bytes=%d build=%s", i, 16*len(s.state.shard.edges)+8*len(s.state.shard.offsets), time.Since(started))
	c, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	m := &measuredShard{FileTraversalShard: s}
	err = serveTraversal(m, c)
	var end runtime.MemStats
	runtime.ReadMemStats(&end)
	if !errors.Is(err, io.EOF) || m.calls < 2 {
		t.Fatal(err, m.calls)
	}
	t.Logf("shard=%d requests=%d process_allocs_after_first_request=%d bytes=%d", i, m.calls, end.Mallocs-m.start.Mallocs, end.TotalAlloc-m.start.TotalAlloc)
	clusterMemory(t)
}

type countedConn struct {
	net.Conn
	received *uint64
}

func (c *countedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	*c.received += uint64(n)
	return n, err
}

func clusterWeight(e Edge) uint64 { return 1 + uint64(e.Type) }
func BenchmarkGraphCluster(b *testing.B) {
	if os.Getenv("VIBEDB_CLUSTER_CLIENT") != "1" {
		b.Skip("requires cluster benchmark")
	}
	n := clusterSize(b)
	var routes []TraversalRoute
	var calls [4]uint64
	var received uint64
	for i := range 4 {
		addr := fmt.Sprintf("shard%d:9746", i)
		deadline := time.Now().Add(20 * time.Minute)
		var conn net.Conn
		for {
			c, err := net.DialTimeout("tcp4", addr, 3*time.Second)
			if err == nil {
				conn = c
				break
			}
			if time.Now().After(deadline) {
				b.Fatal(err)
			}
			time.Sleep(time.Second)
		}
		b.Cleanup(func() { conn.Close() })
		if err := conn.SetDeadline(time.Now().Add(time.Hour)); err != nil {
			b.Fatal(err)
		}
		client := NewTraversalClient(&countedConn{conn, &received})
		routes = append(routes, TraversalRoute{TraversalRange{1, NodeID(i) * (n / 4), NodeID(i+1) * (n / 4)}, expandFunc(func(q *Expansion, p *ExpansionPage) error {
			calls[i]++
			return client.Expand(q, p)
		})})
	}
	d, err := NewDistributedTraversal(1, uint32(n), routes)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("SQLDistance", func(b *testing.B) {
		reader := d.DistanceReader()
		reader.BulkPages = true
		reader.ScanPages = os.Getenv("GRAPH_PAGE_MODE") == "scan"
		if err := reader.UseFile(b.TempDir()); err != nil {
			b.Fatal(err)
		}
		defer reader.Close()
		db := driver.NewMemorySession()
		defer db.Close()
		if err := db.BindGraph(reader); err != nil {
			b.Fatal(err)
		}
		var rows driver.Cursor
		args := []any{0, 0}
		read := func(want int64) {
			if err := db.QueryInto(b.Context(), "SELECT graph_distance(?, ?)", args, &rows); err != nil {
				b.Fatal(err)
			}
			if !rows.Next() {
				b.Fatal("no graph result")
			}
			if v, ok := rows.Cell(0).Int64(); !ok || v != want {
				b.Fatal(v, want)
			}
			if err := rows.Close(); err != nil {
				b.Fatal(err)
			}
		}
		for _, route := range routes {
			args[0], args[1] = int(route.Range.Start), int(route.Range.Start+clusterReach+1)
			read(2)
		}
		reader.pages.ReservePages()
		args[0], args[1] = 0, int(n-1)
		clear(calls[:])
		received = 0
		b.ReportAllocs()
		for b.Loop() {
			read(int64(n / clusterReach))
		}
		for i, c := range calls {
			if c == 0 {
				b.Fatalf("shard %d unused", i)
			}
		}
		b.ReportMetric(float64(received)/float64(b.N), "response-bytes/op")
		clusterMemory(b)
	})
	w := fileWork(b, uint32(n))
	w.Analysis.BulkPages = true
	w.Analysis.ScanPages = os.Getenv("GRAPH_PAGE_MODE") == "scan"
	b.Logf("nodes=%d directed_edges=%d shard_bytes=%d", n, uint64(n)*1024, uint64(n)*32784+32)
	for _, op := range []string{"Shortest", "Weighted", "PageRank"} {
		b.Run(op, func(b *testing.B) {
			ctx := b.Context()
			var weight func(Edge) uint64
			if op == "Weighted" {
				weight = clusterWeight
			}
			// Prime all client connections, page slots and the lazy bitmap before
			// timing. Do not warm the full disk image.
			for _, route := range routes {
				start := route.Range.Start
				if _, _, ok, err := d.ShortestPathInto(ctx, start, start+clusterReach+1, DirOut, EdgeFilter{}, weight, &w.Analysis, w.Nodes); err != nil || !ok {
					b.Fatal(err, ok)
				}
			}
			w.Analysis.ReservePages()
			clear(calls[:])
			received = 0
			var before, after runtime.MemStats
			threads, _ := runtime.ThreadCreateProfile(nil)
			runtime.ReadMemStats(&before)
			b.ReportAllocs()
			for b.Loop() {
				if op == "PageRank" {
					scores, stats, err := d.PageRank(ctx, PageRankConfig{}, &w.Analysis)
					if err != nil || !stats.Converged || stats.Iterations != 2 || len(scores) != int(n) {
						b.Fatal(err, stats, len(scores))
					}
					for i, v := range scores {
						want := 1 + .85/2
						if i%2 != 0 {
							want = 1 - .85/2
						}
						if math.Abs(v*float64(n)-want) > 1e-10 || math.IsNaN(v) {
							b.Fatal(i, v)
						}
					}
				} else {
					path, cost, ok, err := d.ShortestPathInto(ctx, 0, n-1, DirOut, EdgeFilter{}, weight, &w.Analysis, w.Nodes)
					if err != nil || !ok || cost != uint64(n/clusterReach) || len(path) != int(cost)+1 || path[0] != 0 || path[len(path)-1] != n-1 {
						b.Fatal(err, ok, cost, len(path))
					}
					for j := 1; j < len(path); j++ {
						if path[j] <= path[j-1] || path[j]-path[j-1] > clusterReach {
							b.Fatal(j, path[j])
						}
					}
				}
			}
			runtime.ReadMemStats(&after)
			endThreads, _ := runtime.ThreadCreateProfile(nil)
			b.ReportMetric(float64(endThreads-threads), "thread-delta")
			b.ReportMetric(float64(received)/float64(b.N), "response-bytes/op")
			b.ReportMetric(float64(after.NumGC-before.NumGC), "gc-cycles")
			// Integer allocs/op truncates rare events on repeated runs.
			b.ReportMetric(float64(after.Mallocs-before.Mallocs), "total-allocs")
			if after.Mallocs != before.Mallocs {
				b.Logf("interval bytes=%d", after.TotalAlloc-before.TotalAlloc)
				for i, c := range after.BySize {
					if n := c.Mallocs - before.BySize[i].Mallocs; n > 0 {
						b.Logf("size class=%d allocations=%d", c.Size, n)
					}
				}
			}
			var total uint64
			for _, count := range calls {
				if count == 0 {
					b.Fatal("unused shard", calls)
				}
				total += count
			}
			b.ReportMetric(float64(total)/float64(b.N), "requests/op")
			b.ReportMetric(float64(w.Analysis.WorkingBytes()), "array-bytes")
		})
	}
	clusterMemory(b)
}

// Compare both page modes on the same files and streams. This smaller
// fixture fits in cache, separating transport cost from disk pressure.
func BenchmarkDenseTCP(b *testing.B) {
	const n = 4096
	var routes []TraversalRoute
	for i := range 4 {
		shard := fileShard(b, b.TempDir(), clusterRing(n), NodeID(i*n/4), NodeID((i+1)*n/4))
		routes = append(routes, TraversalRoute{shard.Range(), shard})
	}
	d, err := NewDistributedTraversal(1, n, routes)
	if err != nil {
		b.Fatal(err)
	}
	tcpTraversal(b, d)
	var calls uint64
	for i, route := range d.routes {
		d.routes[i].Client = expandFunc(func(q *Expansion, p *ExpansionPage) error {
			calls++
			return route.Client.Expand(q, p)
		})
	}
	for _, op := range []string{"Shortest", "Weighted", "PageRank"} {
		for _, mode := range []string{"bulk", "scan"} {
			b.Run(op+"/"+mode, func(b *testing.B) {
				ctx := b.Context()
				w := fileWork(b, n)
				w.Analysis.BulkPages = true
				w.Analysis.ScanPages = mode == "scan"
				var weight func(Edge) uint64
				if op == "Weighted" {
					weight = clusterWeight
				}
				run := func() {
					if op == "PageRank" {
						_, stats, err := d.PageRank(ctx, PageRankConfig{}, &w.Analysis)
						if err != nil || stats.Iterations != 2 || !stats.Converged {
							b.Fatal(stats, err)
						}
					} else {
						_, cost, ok, err := d.ShortestPathInto(ctx, 0, n-1, DirOut, EdgeFilter{}, weight, &w.Analysis, w.Nodes)
						if err != nil || !ok || cost != n/clusterReach {
							b.Fatal(cost, err)
						}
					}
				}
				run()
				calls = 0
				b.ReportAllocs()
				for b.Loop() {
					run()
				}
				b.ReportMetric(float64(calls)/float64(b.N), "requests/op")
				b.ReportMetric(float64(w.Analysis.WorkingBytes()), "array-bytes")
			})
		}
	}
}
