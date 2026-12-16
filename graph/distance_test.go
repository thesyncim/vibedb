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
