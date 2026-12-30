package durable

import "github.com/thesyncim/vibedb/pkg/storeio"

// primaryLiveTable is a flat open-addressed live map: immutable between folds,
// cloned and patched O(touched tiles) at fold, one probe with linear stepping
// per lookup. The primary graph populates chunk 0 only (slots are uint8:
// tile = bucket<<2 | slot>>6, bit = slot&63 — verified on the probe and
// reconstruct paths, which fail closed on any other chunk), so slots store the
// chunk-0 live word inline with zero Go pointers and zero per-tile 512 B heap
// allocations. A tile whose rows all left retains occupied=true with word=0
// rather than clearing its slot: linear-probe chains stay intact under the
// patch-in-place fold, and a zero word fails every posting containment check
// exactly as absence would.
type primaryLiveTable struct {
	slots []primaryLiveTableSlot
	count int
}

type primaryLiveTableSlot struct {
	word     uint64
	tileID   uint32
	occupied bool
}

// primaryExactZeroLiveTile is the shared all-dead tile mask returned for
// tombstoned dead slots. Immutable by convention; never written.
var primaryExactZeroLiveTile [storeio.TermPostingTileChunks]uint64

// primaryExactChunk0LiveSentinel is a non-nil sentinel passed in
// storeio.IndexTermLeafPosting.Live when Chunk0Only is true (storeio only
// checks Live != nil on the Chunk0Only fast path).
var primaryExactChunk0LiveSentinel = [storeio.TermPostingTileChunks]uint64{0: ^uint64(0)}

// primaryExactTileSlotHash spreads tile ids (dense per tablet, stride-4 per
// bucket) across the power-of-two table.
func primaryExactTileSlotHash(tileID uint32) uint32 {
	h := tileID
	h ^= h >> 16
	h *= 0x45d9f3b
	h ^= h >> 16
	return h
}

// primaryExactTermChainHash keys the overlay term table by (index, term)
// reusing the canonical route hash the leaf lookup already computes, so a
// probe hashes the needle exactly once.
func primaryExactTermChainHash(routeHash uint64, indexID uint32) uint64 {
	return routeHash ^ (uint64(indexID)+1)*0x9E3779B97F4A7C15
}

func primaryLiveSlots(count int) int {
	size := 8
	for size/2 < count {
		size <<= 1
	}
	return size
}

func newPrimaryLiveTableWords(live map[uint32]uint64) *primaryLiveTable {
	table := &primaryLiveTable{slots: make([]primaryLiveTableSlot, primaryLiveSlots(len(live)))}
	for tileID, word := range live {
		table.insert(tileID, word)
	}
	return table
}

// lookupWord returns the tile's chunk-0 live word and whether the tile is
// present in the table (including tombstoned dead tiles with word == 0).
func (t *primaryLiveTable) lookupWord(tileID uint32) (uint64, bool) {
	if t == nil || len(t.slots) == 0 {
		return 0, false
	}
	mask := uint32(len(t.slots) - 1)
	for at := primaryExactTileSlotHash(tileID) & mask; ; at = (at + 1) & mask {
		slot := &t.slots[at]
		if !slot.occupied {
			return 0, false
		}
		if slot.tileID == tileID {
			return slot.word, true
		}
	}
}

// lookup returns a race-free immutable live tile, or nil for an unoccupied
// tile. It is the IndexTermLeafLiveLookup the epoch's base views close over;
// hot probes read word(tileID) directly and single-threaded admission uses
// admitLookup so this fallback rarely allocates.
func (t *primaryLiveTable) lookup(tileID uint32) *[storeio.TermPostingTileChunks]uint64 {
	word, ok := t.lookupWord(tileID)
	if !ok {
		return nil
	}
	if word == 0 {
		return &primaryExactZeroLiveTile
	}
	tile := new([storeio.TermPostingTileChunks]uint64)
	tile[0] = word
	return tile
}

// admitLookup returns a zero-allocation IndexTermLeafLiveLookup backed by a
// caller-owned scratch tile for single-threaded OpenIndexTermLeaf admission.
// Callers MUST rebind the admitted view with view.WithLive(t.lookup) before
// exposing it to concurrent readers.
func (t *primaryLiveTable) admitLookup(
	scratch *[storeio.TermPostingTileChunks]uint64,
) storeio.IndexTermLeafLiveLookup {
	return func(tileID uint32) *[storeio.TermPostingTileChunks]uint64 {
		word, ok := t.lookupWord(tileID)
		if !ok {
			return nil
		}
		scratch[0] = word
		return scratch
	}
}

// word returns the tile's chunk-0 live word, 0 for an unoccupied tile.
func (t *primaryLiveTable) word(tileID uint32) uint64 {
	word, _ := t.lookupWord(tileID)
	return word
}

func (t *primaryLiveTable) insert(tileID uint32, word uint64) {
	slotMask := uint32(len(t.slots) - 1)
	at := primaryExactTileSlotHash(tileID) & slotMask
	for t.slots[at].occupied {
		at = (at + 1) & slotMask
	}
	t.slots[at] = primaryLiveTableSlot{
		word: word, tileID: tileID, occupied: true,
	}
	t.count++
}

// patch replaces or inserts one tile's chunk-0 live word in place. The caller
// has already guaranteed load-factor headroom for inserts. A dead transition
// (word == 0) retains occupied=true with word=0 so reader probe chains never
// break.
func (t *primaryLiveTable) patch(tileID uint32, word uint64) {
	slotMask := uint32(len(t.slots) - 1)
	at := primaryExactTileSlotHash(tileID) & slotMask
	for {
		slot := &t.slots[at]
		if !slot.occupied {
			if word != 0 {
				*slot = primaryLiveTableSlot{
					word: word, tileID: tileID, occupied: true,
				}
				t.count++
			}
			return
		}
		if slot.tileID == tileID {
			slot.word = word
			return
		}
		at = (at + 1) & slotMask
	}
}
