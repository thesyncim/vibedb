package trgm

import (
	"testing"
)

func TestFlatMapZeroAllocsAndEdgeCases(t *testing.T) {
	m32 := newU32Map(64)
	m32.set(0, 0)
	m32.set(1, 42)
	m32.set(0, 7)
	if v, ok := m32.get(0); !ok || v != 7 {
		t.Fatalf("u32Map.get(0) = (%d, %v), want (7, true)", v, ok)
	}
	if v, ok := m32.get(1); !ok || v != 42 {
		t.Fatalf("u32Map.get(1) = (%d, %v), want (42, true)", v, ok)
	}
	if _, ok := m32.get(99); ok {
		t.Fatal("u32Map.get(99) unexpectedly found")
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if _, ok := m32.get(1); !ok {
			t.Fatal("missing key 1")
		}
	}); allocs != 0 {
		t.Fatalf("u32Map.get allocs = %v, want 0", allocs)
	}

	m64 := newU64Map(16)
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
				t.Fatalf("u64Map.get(%d) found after delete", i)
			}
		} else if !ok || v != uint32(i) {
			t.Fatalf("u64Map.get(%d) = (%d, %v), want (%d, true)", i, v, ok, i)
		}
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if _, ok := m64.get(199); !ok {
			t.Fatal("missing key 199")
		}
	}); allocs != 0 {
		t.Fatalf("u64Map.get allocs = %v, want 0", allocs)
	}
}
