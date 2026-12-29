package durable

import (
	"fmt"
	"math/bits"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson/x/byteview"
)

func TestExactTermTilesUpdateAfterDelete(t *testing.T) {
	var tiles primaryExactTermTiles
	tiles.set(1, 0xff)
	tiles.delete(1)
	tiles.orTile(2, 1)
	tiles.orTile(2, 4)
	if got := tiles.appendTo(nil); len(got) != 1 || got[0].bits != 5 {
		t.Fatalf("reused inline word = %v", got)
	}

	for id := uint32(3); id <= 9; id++ {
		tiles.orTile(id, 1)
	}
	tiles.delete(2)
	tiles.orTile(3, 2)
	tiles.set(4, 8)
	tiles.set(10, 4)
	tiles.orTile(10, 8)
	tiles.delete(9)
	want := map[uint32]uint64{3: 3, 4: 8, 5: 1, 6: 1, 7: 1, 8: 1, 10: 12}
	got := tiles.appendTo(nil)
	if tiles.len() != len(want) || len(got) != len(want) {
		t.Fatalf("length = %d, tiles = %v, want %v", tiles.len(), got, want)
	}
	for _, tile := range got {
		if bits, ok := want[tile.tileID]; !ok || bits != tile.bits {
			t.Fatalf("unexpected tile %v in %v", tile, got)
		}
		delete(want, tile.tileID)
	}
}

// buildPrimaryExactTerms is the independent map-based reference for bulk
// and online term builders. Keep its posting construction independent too.
func buildPrimaryExactTerms(
	storeID [16]byte,
	terms map[string]map[uint32]uint64,
	live map[uint32]*[storeio.TermPostingTileChunks]uint64,
) ([]storeio.IndexTermLeafTerm, error) {
	if len(terms) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(terms))
	totalPostings := 0
	maxTiles := 0
	for key, tileMap := range terms {
		keys = append(keys, key)
		totalPostings += len(tileMap)
		if len(tileMap) > maxTiles {
			maxTiles = len(tileMap)
		}
	}
	slices.Sort(keys)
	out := make([]storeio.IndexTermLeafTerm, len(keys))
	postingSlab := make([]storeio.IndexTermLeafPosting, totalPostings)
	tiles := make([]uint32, 0, maxTiles)
	slabAt := 0
	for termAt, key := range keys {
		record, ok := storeio.OpenIndexTermKeyRecord(storeID, byteview.Bytes(key))
		if !ok {
			return nil, fmt.Errorf(
				"%w: canonical exact term", storeio.ErrInvalidWrite,
			)
		}
		tileMap := terms[key]
		tiles = tiles[:0]
		for tileID := range tileMap {
			tiles = append(tiles, tileID)
		}
		slices.Sort(tiles)
		postings := postingSlab[slabAt : slabAt+len(tiles) : slabAt+len(tiles)]
		slabAt += len(tiles)
		for postingAt, tileID := range tiles {
			maskBits := tileMap[tileID]
			liveMask := live[tileID]
			if liveMask == nil {
				return nil, storeio.ErrPrimaryExactIndexCorrupt
			}
			postings[postingAt] = storeio.IndexTermLeafPosting{
				Posting: storeio.IndexTermPosting{
					TileID: tileID,
					Rows:   uint16(bits.OnesCount64(maskBits)),
				},
				Live:       liveMask,
				Chunk0Bits: maskBits, Chunk0Only: true,
			}
		}
		out[termAt] = storeio.IndexTermLeafTerm{Key: record, Postings: postings}
	}
	return out, nil
}
