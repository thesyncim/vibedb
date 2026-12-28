package tin

import (
	"math"
	"testing"
)

func TestU64MapOperationsAndEdgeKeys(t *testing.T) {
	var m u64Map[uint32]
	if _, ok := m.Get(0); ok || m.Has(0) || m.Delete(0) {
		t.Fatal("empty map reported key 0 present")
	}
	m.Reset()

	edgeKeys := []uint64{0, 1, 1 << 32, 1 << 40, math.MaxUint64 - 1, math.MaxUint64}
	for i, k := range edgeKeys {
		if !m.Set(k, uint32(i+10)) {
			t.Fatalf("Set(%#x) reported existing", k)
		}
	}
	if m.Len() != len(edgeKeys) {
		t.Fatalf("len=%d, want %d", m.Len(), len(edgeKeys))
	}
	for i, k := range edgeKeys {
		if m.Set(k, uint32(i+100)) {
			t.Fatalf("overwrite Set(%#x) reported new", k)
		}
		if v, ok := m.Get(k); !ok || v != uint32(i+100) {
			t.Fatalf("Get(%#x) = (%d, %v), want (%d, true)", k, v, ok, i+100)
		}
	}

	cp := m.Clone()
	m.Delete(0)
	if !cp.Has(0) {
		t.Fatal("Clone shared mutation with source")
	}
	if m.Has(0) {
		t.Fatal("Delete(0) failed")
	}

	// Stress inserts, updates, deletes, and tombstone reuse across rehashes.
	ref := make(map[uint64]uint32, 1024)
	var s u64Map[uint32]
	for i := uint64(0); i < 2000; i++ {
		k := i * 2654435761
		v := uint32(i + 1)
		s.Set(k, v)
		ref[k] = v
		if i%3 == 0 {
			dk := (i - (i % 3)) * 2654435761
			if s.Delete(dk) != (ref[dk] != 0) {
				t.Fatalf("delete mismatch at %d", i)
			}
			delete(ref, dk)
		}
		// Churn deleted slots at fixed size to exercise tombstone reuse.
		if i > 100 && i%5 == 0 {
			old := (i - 100) * 2654435761
			s.Delete(old)
			delete(ref, old)
			nk := old ^ (1 << 50)
			s.Set(nk, v+7)
			ref[nk] = v + 7
		}
	}
	if s.Len() != len(ref) {
		t.Fatalf("stress len=%d, want %d", s.Len(), len(ref))
	}
	for k, want := range ref {
		if got, ok := s.Get(k); !ok || got != want {
			t.Fatalf("stress Get(%#x) = (%d, %v), want (%d, true)", k, got, ok, want)
		}
	}
	// Reset keeps capacity for zero-alloc warm reuse.
	s.Reset()
	if s.Len() != 0 {
		t.Fatalf("len after Reset = %d, want 0", s.Len())
	}
	if allocs := testing.AllocsPerRun(100, func() {
		s.Set(42, 7)
		if v, ok := s.Get(42); !ok || v != 7 {
			t.Fatalf("warm Get = (%d, %v)", v, ok)
		}
		if !s.Delete(42) {
			t.Fatal("warm Delete failed")
		}
		s.Reset()
	}); allocs != 0 {
		t.Fatalf("warm Set/Get/Delete/Reset allocs = %v, want 0", allocs)
	}
}
