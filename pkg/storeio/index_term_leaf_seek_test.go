package storeio

import (
	"bytes"
	"fmt"
	"math/bits"
	"math/rand/v2"
	"testing"
)

// Seek must land where stepping with Next lands, for every block encoding.
func TestIndexTermLeafSeekMatchesNext(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 5))
	storeID, key := indexTermLeafTestStoreID(), mustIndexTermLeafKey(t, "seek")
	for round := range 300 {
		count := 1 + rng.IntN(700)
		gap := 1 + rng.IntN(1+round%40)
		postings := make([]IndexTermLeafPosting, count)
		live := [TermPostingTileChunks]uint64{^uint64(0)}
		tile := uint32(rng.IntN(50))
		for i := range postings {
			mask := uint64(1) << rng.IntN(64)
			if round%3 != 0 {
				mask = rng.Uint64() | 1
			}
			postings[i] = IndexTermLeafPosting{
				Posting: IndexTermPosting{TileID: tile, Rows: uint16(bits.OnesCount64(mask))},
				Live:    &live, Chunk0Bits: mask, Chunk0Only: true,
			}
			tile += 1 + uint32(rng.IntN(gap))
		}
		encoded, err := AppendIndexTermLeaf(nil, storeID, []IndexTermLeafTerm{{Key: key, Postings: postings}})
		if err != nil {
			t.Fatal(err)
		}
		view, err := OpenIndexTermLeaf(encoded, storeID, func(uint32) *[TermPostingTileChunks]uint64 {
			return &live
		})
		if err != nil {
			t.Fatal(err)
		}
		match, found := view.LookupRecord(key)
		if !found {
			t.Fatal("term not found")
		}
		want, got := match.MaskIterator(), match.MaskIterator()
		for target := uint32(0); ; target += uint32(rng.IntN(5*gap*(1+rng.IntN(20)))) + 1 {
			wantTile, wantMask, wantOK := want.Next()
			for wantOK && wantTile < target {
				wantTile, wantMask, wantOK = want.Next()
			}
			gotTile, gotMask, gotOK := got.Seek(target)
			if gotOK != wantOK || gotOK && (gotTile != wantTile || gotMask != wantMask) {
				t.Fatalf("round %d: Seek(%d) = %d %v %v, want %d %v %v",
					round, target, gotTile, gotMask, gotOK, wantTile, wantMask, wantOK)
			}
			if !wantOK {
				break
			}
			target = max(target, wantTile)
		}
	}
}

func TestIndexTermLeafIteratorIncrementalPrefixAndZeroAllocs(t *testing.T) {
	storeID := indexTermLeafTestStoreID()
	live := [TermPostingTileChunks]uint64{^uint64(0)}
	liveLookup := func(uint32) *[TermPostingTileChunks]uint64 { return &live }

	makeTerms := func(name string, keys []string, dense bool) []IndexTermLeafTerm {
		terms := make([]IndexTermLeafTerm, len(keys))
		for i, s := range keys {
			var p []IndexTermLeafPosting
			if dense {
				p = []IndexTermLeafPosting{{
					Posting: IndexTermPosting{TileID: uint32(i), Rows: 1},
					Live:    &live, Chunk0Bits: uint64(1) << (i % 64), Chunk0Only: true,
				}}
			} else {
				mask := uint64(1) << (i % 64)
				if i%5 == 0 {
					mask |= uint64(1) << ((i + 7) % 64)
				}
				p = []IndexTermLeafPosting{{
					Posting: IndexTermPosting{TileID: uint32(i * 2), Rows: uint16(bits.OnesCount64(mask))},
					Live:    &live, Chunk0Bits: mask, Chunk0Only: true,
				}}
			}
			terms[i] = IndexTermLeafTerm{Key: mustIndexTermLeafKey(t, s), Postings: p}
		}
		return terms
	}

	verifyView := func(name string, terms []IndexTermLeafTerm) {
		t.Helper()
		encoded, err := AppendIndexTermLeaf(nil, storeID, terms)
		if err != nil {
			t.Fatalf("%s: AppendIndexTermLeaf: %v", name, err)
		}
		view, err := OpenIndexTermLeaf(encoded, storeID, liveLookup)
		if err != nil {
			t.Fatalf("%s: OpenIndexTermLeaf: %v", name, err)
		}
		var wantBuf [IndexTermMaxKeyBytes]byte
		for _, sub := range []struct {
			lo, hi int
		}{
			{0, len(terms)},
			{1, len(terms) - 1},
			{IndexTermLeafRestartInterval - 1, len(terms)},
			{IndexTermLeafRestartInterval + 2, len(terms) - 2},
		} {
			if sub.lo >= sub.hi {
				continue
			}
			var loKey, hiKey []byte
			if sub.lo > 0 {
				loKey = terms[sub.lo].Key.Canonical
			}
			if sub.hi < len(terms) {
				hiKey = terms[sub.hi].Key.Canonical
			}
			it := view.Range(loKey, hiKey)
			if sub.lo == 0 && sub.hi == len(terms) {
				it = view.Ordered()
			}
			for i := sub.lo; i < sub.hi; i++ {
				gotKey, gotMatch, ok := it.Next()
				if !ok {
					t.Fatalf("%s [%d,%d): early EOF at %d", name, sub.lo, sub.hi, i)
				}
				wantKey, wantOK := view.AppendKeyAt(i, wantBuf[:0])
				if !wantOK || !bytes.Equal(gotKey, wantKey) {
					t.Fatalf("%s [%d,%d) idx %d: key=%x want=%x", name, sub.lo, sub.hi, i, gotKey, wantKey)
				}
				wantMatch, matchOK := view.Lookup(wantKey)
				if !matchOK || gotMatch.Len() != wantMatch.Len() {
					t.Fatalf("%s [%d,%d) idx %d: match=%+v want=%+v", name, sub.lo, sub.hi, i, gotMatch, wantMatch)
				}
			}
			if _, _, ok := it.Next(); ok {
				t.Fatalf("%s [%d,%d): expected EOF", name, sub.lo, sub.hi)
			}
		}
		allocs := testing.AllocsPerRun(50, func() {
			it := view.Ordered()
			for {
				_, m, ok := it.Next()
				if !ok {
					break
				}
				mi := m.MaskIterator()
				for {
					_, _, ok2 := mi.Next()
					if !ok2 {
						break
					}
				}
			}
		})
		if allocs != 0 {
			t.Fatalf("%s: allocs/run = %.2f, want 0", name, allocs)
		}
	}

	// Non-dense leaf spanning multiple restart blocks with shrinking/growing shared prefixes.
	var nonDenseKeys []string
	for i := range 30 {
		prefix := "tenant-1/alpha/"
		if i >= 12 {
			prefix = "tenant-1/beta/"
		}
		if i >= 22 {
			prefix = "tenant-2/gamma/deep/"
		}
		nonDenseKeys = append(nonDenseKeys, fmt.Sprintf("%sk-%04d", prefix, i))
	}
	verifyView("non-dense", makeTerms("non-dense", nonDenseKeys, false))

	// Dense radix contiguous leaf (same length, sequential digit ordinals).
	var denseContigKeys []string
	for i := range 32 {
		denseContigKeys = append(denseContigKeys, fmt.Sprintf("evt-%06d", i))
	}
	verifyView("dense-radix-contig", makeTerms("dense-radix-contig", denseContigKeys, true))

	// Dense radix bitmap leaf (gaps in digit ordinals).
	var denseBitmapKeys []string
	for i := range 32 {
		denseBitmapKeys = append(denseBitmapKeys, fmt.Sprintf("evt-%06d", i*3))
	}
	verifyView("dense-radix-bitmap", makeTerms("dense-radix-bitmap", denseBitmapKeys, true))

	// Dense raw middle leaf (non-radix varying middle bytes, strictly sorted).
	var denseRawKeys []string
	for i := range 24 {
		denseRawKeys = append(denseRawKeys, fmt.Sprintf("row-%c%c-end", 'a'+(i/6), 'a'+((i%6)*4)))
	}
	verifyView("dense-raw", makeTerms("dense-raw", denseRawKeys, true))
}

func TestIndexTermLeafVisitRangeMasksParityAndZeroAllocs(t *testing.T) {
	type maskTuple struct {
		tile uint32
		ch   uint8
		bits uint64
	}
	checkView := func(t *testing.T, name string, view IndexTermLeafView, terms []IndexTermLeafTerm) {
		t.Helper()
		ranges := [][2][]byte{
			{nil, nil},
			{terms[0].Key.Canonical, nil},
			{nil, terms[len(terms)-1].Key.Canonical},
		}
		if len(terms) > 4 {
			ranges = append(ranges, [2][]byte{
				terms[1].Key.Canonical,
				terms[len(terms)-2].Key.Canonical,
			})
		}
		if len(terms) > 12 {
			ranges = append(ranges, [2][]byte{
				terms[3].Key.Canonical,
				terms[len(terms)-3].Key.Canonical,
			})
		}
		for rIdx, rg := range ranges {
			var want []maskTuple
			it := view.Range(rg[0], rg[1])
			var wantLast []byte
			for {
				k, m, ok := it.Next()
				if !ok {
					break
				}
				wantLast = append(wantLast[:0], k...)
				mi := m.MaskIterator()
				for {
					tile, mk, ok2 := mi.Next()
					if !ok2 {
						break
					}
					want = append(want, maskTuple{tile: tile, ch: mk.Chunk, bits: mk.Bits})
				}
			}
			start, end := view.RangeBounds(rg[0], rg[1])
			var got []maskTuple
			stopped := view.VisitRangeMasks(start, end, func(tile uint32, ch uint8, b uint64) bool {
				got = append(got, maskTuple{tile: tile, ch: ch, bits: b})
				return true
			})
			if stopped {
				t.Fatalf("%s range %d: unexpected early stop", name, rIdx)
			}
			if len(got) != len(want) {
				t.Fatalf("%s range %d: got %d masks, want %d", name, rIdx, len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("%s range %d mask %d: got %+v, want %+v", name, rIdx, i, got[i], want[i])
				}
			}
			if end > start {
				gotLast, ok := view.AppendKeyAt(end-1, nil)
				if !ok || !bytes.Equal(gotLast, wantLast) {
					t.Fatalf("%s range %d AppendKeyAt(%d): got (%x,%v) want (%x,true)", name, rIdx, end-1, gotLast, ok, wantLast)
				}
			}
			if len(want) > 1 {
				stopAfter := len(want) / 2
				seen := 0
				stopped = view.VisitRangeMasks(start, end, func(uint32, uint8, uint64) bool {
					seen++
					return seen < stopAfter
				})
				if !stopped || seen != stopAfter {
					t.Fatalf("%s range %d early stop: stopped=%v seen=%d want %d", name, rIdx, stopped, seen, stopAfter)
				}
			}
		}
		// Patterns 2-5 and adaptive-mixed route through termPostingAdaptiveCodec.Open,
		// whose AdaptiveIterator boxes a *termPostingAdaptiveIter per adaptive posting.
		if name != "adaptive-mixed" &&
			name != "global-pattern-2" &&
			name != "global-pattern-3" &&
			name != "global-pattern-4" &&
			name != "global-pattern-5" {
			var sink uint64
			allocs := testing.AllocsPerRun(200, func() {
				s, e := view.RangeBounds(nil, nil)
				view.VisitRangeMasks(s, e, func(tile uint32, ch uint8, b uint64) bool {
					sink += uint64(tile) ^ uint64(ch) ^ b
					return true
				})
			})
			if allocs != 0 {
				t.Fatalf("%s: VisitRangeMasks allocs/run = %.2f, want 0 (sink=%d)", name, allocs, sink)
			}
		}
	}

	// All 6 global direct patterns.
	for pattern := range 6 {
		name := fmt.Sprintf("global-pattern-%d", pattern)
		t.Run(name, func(t *testing.T) {
			fx := makeIndexTermLeafPatternFixture(t, 48, 1, pattern)
			enc, err := AppendIndexTermLeaf(nil, indexTermLeafTestStoreID(), fx.terms)
			if err != nil {
				t.Fatal(err)
			}
			view, err := OpenIndexTermLeaf(enc, indexTermLeafTestStoreID(), fx.lookup)
			if err != nil {
				t.Fatal(err)
			}
			checkView(t, name, view, fx.terms)
		})
	}
	// Adaptive inline + dictionary + direct1 + directN mixed leaf.
	t.Run("adaptive-mixed", func(t *testing.T) {
		fx := makeIndexTermLeafFixture(t, 32, 3)
		enc, err := AppendIndexTermLeaf(nil, indexTermLeafTestStoreID(), fx.terms)
		if err != nil {
			t.Fatal(err)
		}
		view, err := OpenIndexTermLeaf(enc, indexTermLeafTestStoreID(), fx.lookup)
		if err != nil {
			t.Fatal(err)
		}
		checkView(t, "adaptive-mixed", view, fx.terms)
	})
	// Dense leaf (stride 0 sequential & stride 1 byte offset).
	for _, stride := range []int{0, 1, 2} {
		name := fmt.Sprintf("dense-stride-%d", stride)
		t.Run(name, func(t *testing.T) {
			storeID := indexTermLeafTestStoreID()
			live := [TermPostingTileChunks]uint64{^uint64(0)}
			terms := make([]IndexTermLeafTerm, 24)
			for i := range terms {
				pos := uint32(i)
				if stride == 1 {
					pos = uint32(i * 3)
				} else if stride == 2 {
					pos = uint32(i * 20)
				}
				tile := pos >> 6
				bit := uint64(1) << (pos & 63)
				terms[i] = IndexTermLeafTerm{
					Key: mustIndexTermLeafKey(t, fmt.Sprintf("dk-%05d", i)),
					Postings: []IndexTermLeafPosting{{
						Posting: IndexTermPosting{TileID: tile, Rows: 1},
						Live:    &live, Chunk0Bits: bit, Chunk0Only: true,
					}},
				}
			}
			enc, err := AppendIndexTermLeaf(nil, storeID, terms)
			if err != nil {
				t.Fatal(err)
			}
			view, err := OpenIndexTermLeaf(enc, storeID, func(uint32) *[TermPostingTileChunks]uint64 { return &live })
			if err != nil {
				t.Fatal(err)
			}
			checkView(t, name, view, terms)
		})
	}
	// BP128 non-contiguous block inside a general leaf.
	t.Run("bp128-general", func(t *testing.T) {
		storeID := indexTermLeafTestStoreID()
		live := [TermPostingTileChunks]uint64{^uint64(0)}
		terms := make([]IndexTermLeafTerm, 4)
		for i := range terms {
			postings := make([]IndexTermLeafPosting, 64)
			tile := uint32(i * 3)
			for j := range postings {
				postings[j] = IndexTermLeafPosting{
					Posting: IndexTermPosting{TileID: tile, Rows: 1},
					Live:    &live, Chunk0Bits: uint64(1) << ((i + j) % 64), Chunk0Only: true,
				}
				tile += uint32(2 + (j % 5))
			}
			terms[i] = IndexTermLeafTerm{
				Key:      mustIndexTermLeafKey(t, fmt.Sprintf("bp-%03d", i)),
				Postings: postings,
			}
		}
		enc, err := AppendIndexTermLeaf(nil, storeID, terms)
		if err != nil {
			t.Fatal(err)
		}
		view, err := OpenIndexTermLeaf(enc, storeID, func(uint32) *[TermPostingTileChunks]uint64 { return &live })
		if err != nil {
			t.Fatal(err)
		}
		checkView(t, "bp128-general", view, terms)
	})
}
