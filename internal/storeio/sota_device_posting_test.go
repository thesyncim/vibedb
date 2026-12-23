package storeio

import (
	"testing"
)

func sotaPostingPageFixture(t testing.TB) (PostingPageHeader, []PostingSegment, []byte) {
	t.Helper()
	var storeID [16]byte
	storeID[0] = 7
	header := PostingPageHeader{
		StoreID:    storeID,
		Generation: 3,
		LogicalID:  42,
		PageSize:   4096,
		IndexID:    1,
	}
	entries := make([]PostingEntry, 64)
	for i := range entries {
		bits := uint64(1) << (i % 64)
		if i%5 == 0 {
			bits |= uint64(1) << ((i + 7) % 64)
		}
		entries[i] = PostingEntry{Chunk: uint32(i * 2), Bits: bits}
	}
	segs := []PostingSegment{
		{StreamID: 10, TupleHash: 0x1111, Entries: entries[:32]},
		{StreamID: 20, TupleHash: 0x2222, Entries: entries[32:]},
	}
	buf := make([]byte, header.PageSize)
	return header, segs, buf
}

func TestSOTADeviceMmapPostingZeroAllocs(t *testing.T) {
	header, segs, buf := sotaPostingPageFixture(t)
	page, err := EncodePostingPage(buf, header, segs, 100, 10)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if _, e := EncodePostingPage(buf, header, segs, 100, 10); e != nil {
			panic(e)
		}
	}); allocs != 0 {
		t.Fatalf("EncodePostingPage allocs = %.1f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		view, e := OpenPostingPage(page, 100, 10)
		if e != nil {
			panic(e)
		}
		seg, ok := view.Lookup(20)
		if !ok {
			panic("missing segment 20")
		}
		it := seg.Iterator()
		n := 0
		for _, ok := it.Next(); ok; _, ok = it.Next() {
			n++
		}
		if n != 32 {
			panic("unexpected entry count")
		}
	}); allocs != 0 {
		t.Fatalf("OpenPostingPage+Lookup+Iter allocs = %.1f, want 0", allocs)
	}

	// sealedSectionSeen handles <= 32 unique IDs with zero heap allocations
	// and falls back seamlessly beyond 32 IDs.
	var seen sealedSectionSeen
	if allocs := testing.AllocsPerRun(200, func() {
		seen = sealedSectionSeen{}
		for id := uint32(1); id <= 32; id++ {
			if !seen.add(id) {
				panic("unexpected dup")
			}
		}
		if seen.add(17) {
			panic("missed dup")
		}
		if seen.m != nil {
			panic("unexpected map fallback")
		}
	}); allocs != 0 {
		t.Fatalf("sealedSectionSeen(32) allocs = %.1f, want 0", allocs)
	}
	var grown sealedSectionSeen
	for id := uint32(1); id <= 64; id++ {
		if !grown.add(id) {
			t.Fatalf("unexpected dup %d", id)
		}
	}
	if grown.add(1) || grown.add(32) || grown.add(64) {
		t.Fatal("missed duplicate after map fallback")
	}

	// rootVectorIdentityCommitment allocates nothing.
	members := make([]RootVectorMember, 4)
	for i := range members {
		members[i].NameDigest[0] = byte(i + 1)
		members[i].StoreID[0] = byte(i + 10)
		members[i].JournalID[0] = byte(i + 20)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if rootVectorIdentityCommitment(members) == ([32]byte{}) {
			panic("zero commitment")
		}
	}); allocs != 0 {
		t.Fatalf("rootVectorIdentityCommitment allocs = %.1f, want 0", allocs)
	}
}

func BenchmarkPostingPageEncodeOpenIter(b *testing.B) {
	header, segs, buf := sotaPostingPageFixture(b)
	page, err := EncodePostingPage(buf, header, segs, 100, 10)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.Run("encode", func(b *testing.B) {
		for b.Loop() {
			if _, e := EncodePostingPage(buf, header, segs, 100, 10); e != nil {
				b.Fatal(e)
			}
		}
	})
	b.Run("open_lookup_iter", func(b *testing.B) {
		for b.Loop() {
			view, e := OpenPostingPage(page, 100, 10)
			if e != nil {
				b.Fatal(e)
			}
			seg, ok := view.Lookup(20)
			if !ok {
				b.Fatal("missing segment")
			}
			it := seg.Iterator()
			for _, ok := it.Next(); ok; _, ok = it.Next() {
			}
		}
	})
}

func BenchmarkRootVectorIdentityCommitment(b *testing.B) {
	members := make([]RootVectorMember, 4)
	for i := range members {
		members[i].NameDigest[0] = byte(i + 1)
		members[i].StoreID[0] = byte(i + 10)
		members[i].JournalID[0] = byte(i + 20)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if rootVectorIdentityCommitment(members) == ([32]byte{}) {
			b.Fatal("zero")
		}
	}
}
