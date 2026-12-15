package graph

import (
	"os"
	"slices"
	"strconv"
	"testing"
	"time"
)

// A directed circulant graph. Every row crosses the ring by one through
// expansionPage steps. Generate both directions independently, in order.
type diskRing uint32

func (d diskRing) NodeCount() uint32  { return uint32(d) }
func (d diskRing) Generation() uint64 { return 1 }
func (d diskRing) OutEdgesInto(u NodeID, _ EdgeFilter, dst []Edge) []Edge {
	return d.row(u+1, dst)
}
func (d diskRing) InEdgesInto(u NodeID, _ EdgeFilter, dst []Edge) []Edge {
	if u < expansionPage {
		u += NodeID(d)
	}
	return d.row(u-expansionPage, dst)
}
func (d diskRing) row(v NodeID, dst []Edge) []Edge {
	start := len(dst)
	dst = slices.Grow(dst, expansionPage)[:start+expansionPage]
	for i := range expansionPage {
		if v >= NodeID(d) {
			v -= NodeID(d)
		}
		dst[start+i] = Edge{Target: v, Span: InvalidSpanID}
		v++
	}
	return dst
}

// BenchmarkDiskGraph is opt-in. The edge records alone occupy 32 KiB per
// node. Use -benchtime=1x on a disk with enough free space for both directions.
func BenchmarkDiskGraph(b *testing.B) {
	text := os.Getenv("VIBEDB_DISK_GRAPH_NODES")
	if text == "" {
		b.Skip("set VIBEDB_DISK_GRAPH_NODES to enable")
	}
	n, err := strconv.ParseUint(text, 10, 31)
	if err != nil || n <= expansionPage || n%4 != 0 {
		b.Fatal("use a multiple of 4 larger than 1024")
	}
	src := diskRing(n)
	dir := b.TempDir()
	started := time.Now()
	var routes []TraversalRoute
	var bytes uint64
	for i := range 4 {
		s, err := NewFileTraversalShard(b.Context(), dir, src, NodeID(uint64(i)*n/4), NodeID(uint64(i+1)*n/4))
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() {
			if err := s.Close(); err != nil {
				b.Error(err)
			}
		})
		bytes += 8*uint64(len(s.state.shard.offsets)) + 16*uint64(len(s.state.shard.edges))
		routes = append(routes, TraversalRoute{s.Range(), s})
		b.Logf("shard %d built after %s", i, time.Since(started))
	}
	build := time.Since(started)
	d, err := NewDistributedTraversal(src.Generation(), src.NodeCount(), routes)
	if err != nil {
		b.Fatal(err)
	}
	tcpTraversal(b, d)
	w := fileWork(b, src.NodeCount())
	ctx := b.Context()
	// Prime the one reusable page and all four streams, not the graph.
	r, err := d.begin(ctx, &w.Analysis, DirOut, EdgeFilter{}, false, 8)
	if err != nil {
		b.Fatal(err)
	}
	r.access = sequentialPages
	for _, route := range routes {
		if _, _, err := r.row(route.Range.Start, 0); err != nil {
			b.Fatal(err)
		}
	}
	var requests, words uint64
	for i, route := range d.routes {
		d.routes[i].Client = expandFunc(func(q *Expansion, p *ExpansionPage) error {
			err := route.Client.Expand(q, p)
			requests++
			words += uint64(len(p.IDs))
			return err
		})
	}
	b.ReportAllocs()
	for b.Loop() {
		m, o, err := d.WeaklyConnectedComponentsInto(ctx, EdgeFilter{}, &w.Analysis, w.Nodes, w.Offsets)
		if err != nil || len(m) != int(n) || len(o) != 2 || o[0] != 0 || o[1] != uint32(n) {
			b.Fatal(len(m), o, err)
		}
		for i, id := range m {
			if id != NodeID(i) {
				b.Fatalf("member %d = %d", i, id)
			}
		}
	}
	if words != uint64(b.N)*n*(expansionPage+1) {
		b.Fatal("incomplete scan", words)
	}
	b.ReportMetric(float64(requests)/float64(b.N), "requests/op")
	b.ReportMetric(float64(bytes), "graph-bytes")
	b.ReportMetric(build.Seconds(), "build-sec")
	b.ReportMetric(float64(n*expansionPage)*float64(b.N)/b.Elapsed().Seconds(), "edges/sec")
	for _, name := range []string{"memory.max", "memory.peak", "memory.swap.max", "memory.events"} {
		if data, err := os.ReadFile("/sys/fs/cgroup/" + name); err == nil {
			b.Logf("%s: %s", name, data)
		}
	}
}

// BenchmarkFileShardBuild includes writing, syncing, mapping and closing
// each partition. Exclude these setup costs from hot traversal benchmarks.
func BenchmarkFileShardBuild(b *testing.B) {
	for _, rows := range []NodeID{64, 1024} {
		b.Run(strconv.Itoa(int(rows)), func(b *testing.B) {
			dir := b.TempDir()
			src := diskRing(4096)
			b.SetBytes(int64(rows)*(2*expansionPage*16+16) + 8)
			b.ReportAllocs()
			for b.Loop() {
				s, err := NewFileTraversalShard(b.Context(), dir, src, 0, rows)
				if err != nil {
					b.Fatal(err)
				}
				if err := s.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
