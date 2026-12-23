package rangeidx

import (
	"testing"
)

func TestFlatMapZeroAllocsAndEdgeCases(t *testing.T) {
	m := newU64U64Map(16)
	for i := uint64(0); i < 200; i++ {
		m.set(i, i*3)
	}
	if m.len() != 200 {
		t.Fatalf("len = %d, want 200", m.len())
	}
	for i := uint64(0); i < 200; i += 2 {
		m.del(i)
	}
	if m.len() != 100 {
		t.Fatalf("len after del = %d, want 100", m.len())
	}
	for i := uint64(0); i < 200; i++ {
		v, ok := m.get(i)
		if i%2 == 0 {
			if ok {
				t.Fatalf("get(%d) found after del", i)
			}
		} else if !ok || v != i*3 {
			t.Fatalf("get(%d) = (%d, %v), want (%d, true)", i, v, ok, i*3)
		}
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if _, ok := m.get(199); !ok {
			t.Fatal("missing key 199")
		}
	}); allocs != 0 {
		t.Fatalf("u64U64Map.get allocs = %v, want 0", allocs)
	}

	s := newU64Set(16)
	for i := uint64(0); i < 200; i++ {
		s.add(i)
	}
	for i := uint64(0); i < 200; i += 2 {
		s.del(i)
	}
	for i := uint64(0); i < 200; i++ {
		if s.has(i) != (i%2 != 0) {
			t.Fatalf("set.has(%d) = %v, want %v", i, s.has(i), i%2 != 0)
		}
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if !s.has(199) {
			t.Fatal("missing key 199")
		}
	}); allocs != 0 {
		t.Fatalf("u64Set.has allocs = %v, want 0", allocs)
	}
}
