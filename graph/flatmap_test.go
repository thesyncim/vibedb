package graph

import "testing"

func TestMemoryHashIndexZeroAllocsAndEdgeCases(t *testing.T) {
	b := NewMemoryBuilder(1)
	for i := range 200 {
		id, err := b.AddNode(NodeMeta{KeyHash: uint64(i + 1)})
		if err != nil || id != NodeID(i) {
			t.Fatalf("AddNode(%d): id=%d err=%v", i, id, err)
		}
	}
	r, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if id, ok := r.LookupByHash(1); !ok || id != 0 {
		t.Fatalf("LookupByHash(1) = (%d, %v), want (0, true)", id, ok)
	}
	if _, ok := r.LookupByHash(9999); ok {
		t.Fatal("unexpected hit for missing hash")
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if id, ok := r.LookupByHash(123); !ok || id != 122 {
			t.Fatalf("LookupByHash(123) = (%d, %v)", id, ok)
		}
	}); allocs != 0 {
		t.Fatalf("LookupByHash allocs/run = %v, want 0", allocs)
	}
}
