package durable

import (
	"testing"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

func TestWideClusterScratchResetBoundedElementCount(t *testing.T) {
	const maxElems = (storeio.ColumnarWideMaxStripeBytes / 4) / 4
	s := wideClusterScratch{
		ranks: [][]uint32{
			make([]uint32, 0, maxElems+1),
			make([]uint32, 0, maxElems/2),
			make([]uint32, 0, maxElems/2+1),
		},
	}
	s.resetBounded()

	ranks := s.ranks[:cap(s.ranks)]
	var totalElems int
	for _, r := range ranks {
		totalElems += cap(r)
	}
	if totalElems > maxElems {
		t.Fatalf("retained uint32 elements = %d, want <= %d (byte budget %d)", totalElems, maxElems, storeio.ColumnarWideMaxStripeBytes/4)
	}
	if cap(ranks[0]) != 0 {
		t.Fatalf("oversized ranks[0] cap = %d, want 0", cap(ranks[0]))
	}
	if cap(ranks[1]) != maxElems/2 {
		t.Fatalf("within-budget ranks[1] cap = %d, want %d", cap(ranks[1]), maxElems/2)
	}
	if cap(ranks[2]) != 0 {
		t.Fatalf("over-remaining-budget ranks[2] cap = %d, want 0", cap(ranks[2]))
	}
}
