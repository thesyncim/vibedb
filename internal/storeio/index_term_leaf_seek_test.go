package storeio

import (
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
