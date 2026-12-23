package sparsevec

import (
	"testing"
)

func TestFlatMapZeroAllocsAndEdgeCases(t *testing.T) {
	var m32 u32Int32Map
	m32.init(64)
	m32.set(0, 0)
	m32.set(5, 19)
	if v, ok := m32.get(0); !ok || v != 0 {
		t.Fatalf("u32Int32Map.get(0) = (%d, %v), want (0, true)", v, ok)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if _, ok := m32.get(5); !ok {
			t.Fatal("missing key 5")
		}
	}); allocs != 0 {
		t.Fatalf("u32Int32Map.get allocs = %v, want 0", allocs)
	}

	m64 := newU64U32Map(16)
	for i := uint64(0); i < 200; i++ {
		m64.set(i, uint32(i))
	}
	for i := uint64(0); i < 200; i += 2 {
		m64.del(i)
	}
	for i := uint64(0); i < 200; i++ {
		v, ok := m64.get(i)
		if i%2 == 0 {
			if ok {
				t.Fatalf("u64U32Map.get(%d) found after delete", i)
			}
		} else if !ok || v != uint32(i) {
			t.Fatalf("u64U32Map.get(%d) = (%d, %v), want (%d, true)", i, v, ok, i)
		}
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if _, ok := m64.get(199); !ok {
			t.Fatal("missing key 199")
		}
	}); allocs != 0 {
		t.Fatalf("u64U32Map.get allocs = %v, want 0", allocs)
	}
}
