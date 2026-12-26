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
	blocks := 0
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
				Posting: TermPosting{TileID: tile, Rows: uint16(bits.OnesCount64(mask))},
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
			if got.haveBP {
				blocks++
			}
			if !wantOK {
				break
			}
			target = max(target, wantTile)
		}
	}
	if blocks == 0 {
		t.Fatal("no block-packed term was sampled")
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
					Posting: TermPosting{TileID: uint32(i), Rows: 1},
					Live:    &live, Chunk0Bits: uint64(1) << (i % 64), Chunk0Only: true,
				}}
			} else {
				mask := uint64(1) << (i % 64)
				if i%5 == 0 {
					mask |= uint64(1) << ((i + 7) % 64)
				}
				p = []IndexTermLeafPosting{{
					Posting: TermPosting{TileID: uint32(i * 2), Rows: uint16(bits.OnesCount64(mask))},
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
				wantKey, wantOK := view.reconstructKey(i, wantBuf[:0])
				if !wantOK || !bytes.Equal(gotKey, wantKey) {
					t.Fatalf("%s [%d,%d) idx %d: key=%x want=%x", name, sub.lo, sub.hi, i, gotKey, wantKey)
				}
				wantMatch := view.matchAt(i)
				if gotMatch.first != wantMatch.first || gotMatch.count != wantMatch.count {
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
