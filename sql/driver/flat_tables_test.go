package driver

import "testing"

func TestUint64SetDeleteCollisions(t *testing.T) {
	var s uint64Set
	const n = 200
	for i := uint64(0); i < n; i++ {
		if !s.add(i) {
			t.Fatalf("add(%d) returned false", i)
		}
	}
	if s.len() != n {
		t.Fatalf("len = %d, want %d", s.len(), n)
	}
	for i := uint64(0); i < n; i++ {
		if !s.delete(i) {
			t.Fatalf("delete(%d) returned false", i)
		}
		for j := i + 1; j < n; j++ {
			if !s.has(j) {
				t.Fatalf("after deleting %d, missing %d", i, j)
			}
		}
	}
	if s.len() != 0 {
		t.Fatalf("len = %d, want 0", s.len())
	}
}
