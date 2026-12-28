package tin

import "testing"

func TestSortPostingsAlreadySortedZeroAllocs(t *testing.T) {
	const n = 4096
	p := &postings{
		ids: make([]DocID, n),
		off: make([]uint32, n+1),
		pos: make([]uint32, n),
	}
	for i := 0; i < n; i++ {
		p.ids[i] = DocID(i + 1)
		p.off[i] = uint32(i)
		p.pos[i] = uint32(i * 3)
	}
	p.off[n] = n

	// Verify already-sorted fast path makes 0 allocations.
	allocs := testing.AllocsPerRun(20, func() {
		p.sort(&postingSortScratch{})
	})
	if allocs != 0 {
		t.Fatalf("sort(already sorted) allocs = %v, want 0", allocs)
	}
}

func TestSortPostingsInterleavedLargeNLogN(t *testing.T) {
	// Two interleaved ascending runs (e.g., multi-tier bulk ingest):
	// O(n log n) orders 100k interleaved postings cleanly without quadratic blowup.
	const n = 100000
	p := &postings{
		ids: make([]DocID, 0, n),
		off: make([]uint32, 0, n+1),
		pos: make([]uint32, 0, n*2),
	}
	addDoc := func(id DocID, p0, p1 uint32) {
		p.ids = append(p.ids, id)
		p.off = append(p.off, uint32(len(p.pos)))
		p.pos = append(p.pos, p0, p1)
	}
	for i := 0; i < n; i += 2 {
		addDoc(DocID(i), uint32(i), uint32(i+1))
	}
	for i := 1; i < n; i += 2 {
		addDoc(DocID(i), uint32(i), uint32(i+1))
	}
	p.off = append(p.off, uint32(len(p.pos)))

	var s postingSortScratch
	p.sort(&s)
	scratch := s.ord
	if len(scratch) != n {
		t.Fatalf("returned scratch len = %d, want %d", len(scratch), n)
	}
	if len(p.ids) != n || len(p.off) != n+1 || len(p.pos) != n*2 {
		t.Fatalf("unexpected lengths: ids=%d off=%d pos=%d", len(p.ids), len(p.off), len(p.pos))
	}
	for i := 0; i < n; i++ {
		if p.ids[i] != DocID(i) {
			t.Fatalf("ids[%d] = %d, want %d", i, p.ids[i], i)
		}
		lo, hi := p.off[i], p.off[i+1]
		if hi-lo != 2 || p.pos[lo] != uint32(i) || p.pos[lo+1] != uint32(i+1) {
			t.Fatalf("positions mismatch at doc %d: [%d:%d] -> %v", i, lo, hi, p.pos[lo:hi])
		}
	}
}

func TestSortPostingsStaleScratchReuseAndStability(t *testing.T) {
	// Pass a larger pre-populated stale scratch slice into a smaller unsorted posting list
	// containing duplicate IDs, verifying no stale indices leak and stability is preserved.
	staleScratch := make([]int, 16, 64)
	for i := range staleScratch {
		staleScratch[i] = 9999 - i
	}
	p := &postings{
		ids: []DocID{5, 2, 5, 1, 2},
		off: []uint32{0, 1, 2, 3, 4, 5},
		pos: []uint32{10, 20, 30, 40, 50},
	}
	s := postingSortScratch{ord: staleScratch}
	p.sort(&s)
	outScratch := s.ord
	if len(outScratch) != len(p.ids) || cap(outScratch) != 64 {
		t.Fatalf("scratch reuse failed: len=%d cap=%d, want len=%d cap=64", len(outScratch), cap(outScratch), len(p.ids))
	}

	wantIDs := []DocID{1, 2, 2, 5, 5}
	wantPos := []uint32{40, 20, 50, 10, 30}
	for i := range wantIDs {
		if p.ids[i] != wantIDs[i] {
			t.Fatalf("ids[%d] = %d, want %d", i, p.ids[i], wantIDs[i])
		}
		if p.pos[i] != wantPos[i] {
			t.Fatalf("pos[%d] = %d, want %d", i, p.pos[i], wantPos[i])
		}
	}
}
