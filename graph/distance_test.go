package graph

import "testing"

func TestDistanceReaderParity(t *testing.T) {
	v, d := mappedGraph(t, 257)
	local, remote := NewDistanceReader(v), d.DistanceReader()
	defer local.Close()
	defer remote.Close()
	if err := remote.UseFile(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	var scratch ShortestPathScratch
	for i := range 160 {
		a, b := NodeID((i*37)%257), NodeID((i*73+1)%257)
		_, want, found := v.ShortestPathInto(a, b, DirOut, EdgeFilter{}, nil, &scratch, nil)
		for _, r := range []*DistanceReader{local, remote} {
			got, ok, err := r.Distance(t.Context(), uint32(a), uint32(b))
			if err != nil || ok != found || uint64(got) != want {
				t.Fatalf("%d -> %d got %d,%v,%v want %d,%v", a, b, got, ok, err, want, found)
			}
		}
	}
	if err := remote.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := remote.Distance(t.Context(), 0, 1); err == nil {
		t.Fatal("read after close")
	}
}

// A virtual chain exercises graph-sized budgets without constructing edges.
type distanceChain struct {
	View
	n uint32
}

func (v distanceChain) NodeCount() uint32 { return v.n }
func (v distanceChain) ForEachOutWithPayload(id NodeID, _ EdgeTypeMask, _ Day, f func(Edge, []byte) bool) {
	if uint32(id)+1 < v.n {
		f(Edge{Target: id + 1}, nil)
	}
}
func BenchmarkDistanceColdNearby(b *testing.B) {
	v := distanceChain{n: 1 << 20}
	b.ReportAllocs()
	for b.Loop() {
		r := NewDistanceReader(v)
		if d, ok, err := r.Distance(b.Context(), 42, 45); err != nil || !ok || d != 3 {
			b.Fatal(d, ok, err)
		}
		r.Close()
	}
}
func BenchmarkDistanceWarmChain(b *testing.B) {
	r := NewDistanceReader(distanceChain{n: 1 << 16})
	defer r.Close()
	if _, _, err := r.Distance(b.Context(), 0, 65535); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if d, ok, err := r.Distance(b.Context(), 0, 65535); err != nil || !ok || d != 65535 {
			b.Fatal(d, ok, err)
		}
	}
}

func TestDistanceQueuePromotion(t *testing.T) {
	const n = 1 << 20
	v := distanceChain{n: n}
	for _, mapped := range []bool{false, true} {
		r := NewDistanceReader(v)
		if mapped {
			if err := r.UseFile(t.TempDir()); err != nil {
				t.Fatal(err)
			}
		}
		for i, dst := range []uint32{distanceQueuePage, distanceQueuePage + 1, n - 1, 2, n - 1} {
			d, ok, err := r.Distance(t.Context(), 0, dst)
			if err != nil || !ok || d != dst {
				t.Fatal(d, ok, err)
			}
			want := n
			if !mapped && i < 2 {
				want = distanceQueuePage << i
			}
			if cap(r.queue) != want {
				t.Fatal(mapped, i, cap(r.queue), want)
			}
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
