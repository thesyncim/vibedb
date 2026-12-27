package vgraph

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

func TestFlatMapZeroAllocsAndEdgeCases(t *testing.T) {
	var m64 idxutil.FlatMap
	m64.Set(0, 0)
	m64.Set(42, 7)
	m64.Set(0, 9)
	if v, ok := m64.Get(0); !ok || v != 9 {
		t.Fatalf("idxutil.FlatMap.Get(0) = (%d, %v), want (9, true)", v, ok)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if _, ok := m64.Get(42); !ok {
			t.Fatal("missing key 42")
		}
	}); allocs != 0 {
		t.Fatalf("idxutil.FlatMap.get allocs = %v, want 0", allocs)
	}

	m32 := newU32U64Map(16)
	m32.set(0, 0)
	m32.inc(0)
	m32.inc(0)
	m32.set(17, 999)
	for i := uint32(1); i < 100; i++ {
		m32.inc(i)
	}
	if got := m32.get(0); got != 2 {
		t.Fatalf("u32U64Map.get(0) = %d, want 2", got)
	}
	if got := m32.get(17); got != 1000 {
		t.Fatalf("u32U64Map.get(17) = %d, want 1000", got)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if got := m32.get(17); got != 1000 {
			t.Fatalf("got %d, want 1000", got)
		}
	}); allocs != 0 {
		t.Fatalf("u32U64Map.get allocs = %v, want 0", allocs)
	}
}
