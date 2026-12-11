package tin

import (
	"slices"
	"testing"
)

func TestMergeTermSets(t *testing.T) {
	if got := mergeTermSets(nil, []uint64{1, 2}); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("empty a: got %v, want [1 2]", got)
	}
	if got := mergeTermSets([]uint64{3, 4}, nil); !slices.Equal(got, []uint64{3, 4}) {
		t.Fatalf("empty b: got %v, want [3 4]", got)
	}
	if got := mergeTermSets([]uint64{1, 2, 2, 3}, []uint64{2, 4, 3, 5, 4}); !slices.Equal(got, []uint64{1, 2, 3, 4, 5}) {
		t.Fatalf("overlap+dups: got %v, want [1 2 3 4 5]", got)
	}

	// Large merge should execute in linear time without O(N^2) blowup.
	const n = 20000
	a := make([]uint64, n)
	b := make([]uint64, n)
	for i := range n {
		a[i] = uint64(i)
		b[i] = uint64(i + n/2)
	}
	got := mergeTermSets(a, b)
	wantLen := n + n/2
	if len(got) != wantLen {
		t.Fatalf("large merge len = %d, want %d", len(got), wantLen)
	}
	seen := make(map[uint64]struct{}, len(got))
	for _, h := range got {
		if _, dup := seen[h]; dup {
			t.Fatalf("duplicate hash %d in merged set", h)
		}
		seen[h] = struct{}{}
	}
}
