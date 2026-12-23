package index

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"
)

func genBenchGraph(numV, numE int) [][2]uint32 {
	edges := make([][2]uint32, numE)
	x := uint64(0x9e3779b97f4a7c15)
	next := func() uint64 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		return x
	}
	// Mix 20% hub attachments (triggers Beamer bottom-up & galloping) with 80% random edges.
	hubCount := max(1, numV/500)
	for i := range numE {
		u := uint32(next() % uint64(numV))
		var v uint32
		if i%5 == 0 {
			v = uint32(next() % uint64(hubCount))
		} else {
			v = uint32(next() % uint64(numV))
		}
		edges[i] = [2]uint32{u, v}
	}
	return edges
}

func naiveQueueBFS(g *GraphCSR, src uint32, dst []int32, q []uint32) []int32 {
	v := int(g.numVertices)
	dst = dst[:v]
	for i := range dst {
		dst[i] = -1
	}
	dst[src] = 0
	q = append(q[:0], src)
	for head := 0; head < len(q); head++ {
		u := q[head]
		nd := dst[u] + 1
		for _, w := range g.Neighbors(u) {
			if dst[w] == -1 {
				dst[w] = nd
				q = append(q, w)
			}
		}
	}
	return dst
}

func naiveCountTriangles(g *GraphCSR) uint64 {
	var tri uint64
	for u := uint32(0); u < g.numVertices; u++ {
		adjU := g.Neighbors(u)
		for _, v := range adjU {
			if v <= u {
				continue
			}
			adjV := g.Neighbors(v)
			i, j := 0, 0
			for i < len(adjU) && j < len(adjV) {
				if adjU[i] == adjV[j] {
					if adjU[i] > v {
						tri++
					}
					i++
					j++
				} else if adjU[i] < adjV[j] {
					i++
				} else {
					j++
				}
			}
		}
	}
	return tri
}

func TestGCR1BFSAndTriangleParity(t *testing.T) {
	// Undirected graph with known K4 clique (4 triangles) + tail chain + isolated node.
	edges := [][2]uint32{
		{0, 1}, {0, 2}, {0, 3}, {1, 2}, {1, 3}, {2, 3}, // K4
		{3, 4}, {4, 5}, {5, 6}, {6, 4}, // extra triangle {4,5,6}
		{0, 0}, {1, 2}, // self-loop and duplicate stripped
	}
	g, err := BuildGraphCSR(8, edges, true)
	if err != nil {
		t.Fatal(err)
	}
	tri, err := g.CountTriangles()
	if err != nil || tri != 5 {
		t.Fatalf("CountTriangles = (%d,%v), want (5,nil)", tri, err)
	}
	var sc GraphScratch
	dist, err := g.BFSInto(0, -1, nil, &sc)
	if err != nil {
		t.Fatal(err)
	}
	want := []int32{0, 1, 1, 1, 2, 3, 3, -1}
	for i := range want {
		if dist[i] != want[i] {
			t.Fatalf("dist[%d] = %d, want %d", i, dist[i], want[i])
		}
	}
	khop, err := g.KHopCountInto(0, 2, &sc)
	if err != nil || khop != 5 {
		t.Fatalf("KHopCountInto(0,2) = (%d,%v), want (5,nil)", khop, err)
	}

	// Random undirected graph triggering Beamer push/pull switching vs naive queue BFS.
	randEdges := genBenchGraph(2_000, 15_000)
	rg, err := BuildGraphCSR(2_000, randEdges, true)
	if err != nil {
		t.Fatal(err)
	}
	gotDist, err := rg.BFSInto(0, -1, nil, &sc)
	if err != nil {
		t.Fatal(err)
	}
	wantDist := naiveQueueBFS(rg, 0, make([]int32, rg.NumVertices()), make([]uint32, 0, rg.NumVertices()))
	for i := range wantDist {
		if gotDist[i] != wantDist[i] {
			t.Fatalf("Beamer BFS mismatch at v=%d: got=%d want=%d", i, gotDist[i], wantDist[i])
		}
	}
	gotTri, err := rg.CountTriangles()
	if err != nil {
		t.Fatal(err)
	}
	wantTri := naiveCountTriangles(rg)
	if gotTri != wantTri {
		t.Fatalf("CountTriangles mismatch: got=%d want=%d", gotTri, wantTri)
	}
}

func TestGCR1DirectedBFS(t *testing.T) {
	edges := [][2]uint32{{0, 1}, {1, 2}, {2, 3}, {1, 3}, {3, 0}}
	g, err := BuildGraphCSR(5, edges, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.CountTriangles(); !errors.Is(err, ErrGraphInvalid) {
		t.Fatalf("expected ErrGraphInvalid on directed CountTriangles, got %v", err)
	}
	var sc GraphScratch
	dist, err := g.BFSInto(0, -1, nil, &sc)
	if err != nil {
		t.Fatal(err)
	}
	want := []int32{0, 1, 2, 2, -1}
	for i := range want {
		if dist[i] != want[i] {
			t.Fatalf("directed dist[%d] = %d, want %d", i, dist[i], want[i])
		}
	}
}

func TestGCR1SerializationFailClosed(t *testing.T) {
	g, err := BuildGraphCSR(100, genBenchGraph(100, 600), true)
	if err != nil {
		t.Fatal(err)
	}
	raw := g.MarshalInto(nil)
	got, err := OpenGCR1(raw)
	if err != nil {
		t.Fatal(err)
	}
	triA, _ := g.CountTriangles()
	triB, _ := got.CountTriangles()
	if got.NumVertices() != g.NumVertices() || got.NumEdges() != g.NumEdges() || triA != triB {
		t.Fatalf("round-trip mismatch")
	}

	reCRC := func(b []byte) []byte {
		cp := append([]byte(nil), b...)
		binary.LittleEndian.PutUint32(cp[len(cp)-4:], crc32.Checksum(cp[:len(cp)-4], gcrCRCTable))
		return cp
	}
	cases := []struct {
		name string
		cor  func([]byte) []byte
	}{
		{"bad_magic", func(b []byte) []byte { c := append([]byte(nil), b...); c[0] = 'X'; return c }},
		{"bad_version", func(b []byte) []byte { c := append([]byte(nil), b...); c[4] = 9; return reCRC(c) }},
		{"bad_flags", func(b []byte) []byte { c := append([]byte(nil), b...); c[5] = 0x02; return reCRC(c) }},
		{"truncated", func(b []byte) []byte { return b[:len(b)-5] }},
		{"trailing", func(b []byte) []byte { return append(append([]byte(nil), b...), 0x77) }},
		{"bitflip_crc", func(b []byte) []byte { c := append([]byte(nil), b...); c[gcrHdrLen+1] ^= 1; return c }},
		{"bad_offset_start", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint32(c[gcrHdrLen:gcrHdrLen+4], 1)
			return reCRC(c)
		}},
		{"edge_oob", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			edgeOff := gcrHdrLen + (int(g.NumVertices())+1)*4
			binary.LittleEndian.PutUint32(c[edgeOff:edgeOff+4], g.NumVertices()+5)
			return reCRC(c)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := OpenGCR1(tc.cor(raw)); !errors.Is(err, ErrGraphCorrupt) {
				t.Fatalf("%s: got %v, want ErrGraphCorrupt", tc.name, err)
			}
		})
	}
}

func TestGCR1ZeroAllocsWarm(t *testing.T) {
	g, err := BuildGraphCSR(1_000, genBenchGraph(1_000, 8_000), true)
	if err != nil {
		t.Fatal(err)
	}
	var sc GraphScratch
	dst := make([]int32, g.NumVertices())
	sc.Ensure(g)
	if a := testing.AllocsPerRun(100, func() {
		var berr error
		dst, berr = g.BFSInto(0, -1, dst, &sc)
		if berr != nil {
			t.Fatal(berr)
		}
	}); a != 0 {
		t.Fatalf("BFSInto allocs/run = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		if _, kerr := g.KHopCountInto(0, 3, &sc); kerr != nil {
			t.Fatal(kerr)
		}
	}); a != 0 {
		t.Fatalf("KHopCountInto allocs/run = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		if _, terr := g.CountTriangles(); terr != nil {
			t.Fatal(terr)
		}
	}); a != 0 {
		t.Fatalf("CountTriangles allocs/run = %.2f, want 0", a)
	}
}

func BenchmarkGCR1Graph100k1M(b *testing.B) {
	const (
		numV = 100_000
		numE = 1_000_000
	)
	rawEdges := genBenchGraph(numV, numE)
	g, err := BuildGraphCSR(numV, rawEdges, true)
	if err != nil {
		b.Fatal(err)
	}
	var sc GraphScratch
	dst := make([]int32, numV)
	q := make([]uint32, 0, numV)
	sc.Ensure(g)
	idxBytes := float64(g.SerializedSize())

	b.Run("BeamerBFS", func(b *testing.B) {
		b.ReportMetric(idxBytes, "idxB")
		b.ReportAllocs()
		for range b.N {
			dst, err = g.BFSInto(0, -1, dst, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("NaiveQueueBFS", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			dst = naiveQueueBFS(g, 0, dst, q)
		}
	})
	b.Run("KHop3", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := g.KHopCountInto(0, 3, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("CountTriangles", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := g.CountTriangles(); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(g.NumEdges())*float64(b.N)/(b.Elapsed().Seconds()*1e6), "Medges/s")
	})
}
