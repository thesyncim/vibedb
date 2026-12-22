package tin

import (
	"testing"
)

func TestSealedBlkCacheInlineZeroAllocs(t *testing.T) {
	var sc queryScratch
	s := &sealedPostings{
		first: []uint64{10},
		blk:   []sealedBlock{{rows: 8, idW: 0, cntW: 0, baseW: 0}},
	}
	var ix Index
	// Warm once.
	ids, cnt, base := ix.sealedBlock(&sc, s, 0)
	if len(ids) != 8 || len(cnt) != 8 || len(base) != 8 {
		t.Fatalf("lens=%d/%d/%d", len(ids), len(cnt), len(base))
	}
	// Reset slot tag and confirm fresh decode allocates 0 times.
	if a := testing.AllocsPerRun(100, func() {
		sc.blk[0].src = nil
		ids, cnt, base = ix.sealedBlock(&sc, s, 0)
		if len(ids) != 8 {
			t.Fatal("bad ids")
		}
	}); a != 0 {
		t.Fatalf("sealedBlock inline decode allocated %v times, want 0", a)
	}
}
