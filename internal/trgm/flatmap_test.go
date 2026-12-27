package trgm

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

func TestFlatMapZeroAllocsAndEdgeCases(t *testing.T) {
	m32 := idxutil.NewTermMap(64)
	m32.Set(0, 0)
	m32.Set(1, 42)
	m32.Set(0, 7)
	if v, ok := m32.Get(0); !ok || v != 7 {
		t.Fatalf("idxutil.TermMap.Get(0) = (%d, %v), want (7, true)", v, ok)
	}
	if v, ok := m32.Get(1); !ok || v != 42 {
		t.Fatalf("idxutil.TermMap.Get(1) = (%d, %v), want (42, true)", v, ok)
	}
	if _, ok := m32.Get(99); ok {
		t.Fatal("idxutil.TermMap.Get(99) unexpectedly found")
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if _, ok := m32.Get(1); !ok {
			t.Fatal("missing key 1")
		}
	}); allocs != 0 {
		t.Fatalf("idxutil.TermMap.get allocs = %v, want 0", allocs)
	}

	m64 := idxutil.NewFlatMap(16)
	for i := uint64(0); i < 200; i++ {
		m64.Set(i, uint32(i))
	}
	for i := uint64(0); i < 200; i += 2 {
		m64.Delete(i)
	}
	for i := uint64(0); i < 200; i++ {
		v, ok := m64.Get(i)
		if i%2 == 0 {
			if ok {
				t.Fatalf("idxutil.FlatMap.Get(%d) found after delete", i)
			}
		} else if !ok || v != uint32(i) {
			t.Fatalf("idxutil.FlatMap.Get(%d) = (%d, %v), want (%d, true)", i, v, ok, i)
		}
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if _, ok := m64.Get(199); !ok {
			t.Fatal("missing key 199")
		}
	}); allocs != 0 {
		t.Fatalf("idxutil.FlatMap.get allocs = %v, want 0", allocs)
	}
}
