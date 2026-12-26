package durable

import (
	"bytes"
	"fmt"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// buildPrimaryExactTerms materializes one physical index's sorted canonical
// term slice from the (term → tile → bits) map, in the exact input shape the
// cutter and leaf builder consume. Chunk-0-only postings encode through the
// leaf's direct representations; the synthetic (tile, rows) record plus the
// mask is the builder's complete input (see encode paths).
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
				Posting: storeio.TermPosting{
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

type primaryExactTermKeySpan struct {
	off uint32
	len uint32
}

type primaryExactTermTile struct {
	tileID uint32
	bits   uint64
}

type primaryExactTermTiles struct {
	singleTile uint32
	singleBits uint64
	hasSingle  bool
	small      []primaryExactTermTile
	big        map[uint32]uint64
}

func (t *primaryExactTermTiles) len() int {
	if t.big != nil {
		return len(t.big)
	}
	n := len(t.small)
	if t.hasSingle {
		n++
	}
	return n
}

func (t *primaryExactTermTiles) set(tileID uint32, mask uint64) {
	if t.big != nil {
		t.big[tileID] = mask
		return
	}
	if t.hasSingle {
		if t.singleTile == tileID {
			t.singleBits = mask
			return
		}
	} else if len(t.small) == 0 {
		t.singleTile = tileID
		t.singleBits = mask
		t.hasSingle = true
		return
	}
	for i := range t.small {
		if t.small[i].tileID == tileID {
			t.small[i].bits = mask
			return
		}
	}
	if len(t.small) < 7 {
		t.small = append(t.small, primaryExactTermTile{tileID: tileID, bits: mask})
		return
	}
	m := make(map[uint32]uint64, len(t.small)+2)
	if t.hasSingle {
		m[t.singleTile] = t.singleBits
		t.hasSingle = false
	}
	for _, p := range t.small {
		m[p.tileID] = p.bits
	}
	t.small = nil
	m[tileID] = mask
	t.big = m
}

func (t *primaryExactTermTiles) orTile(tileID uint32, mask uint64) {
	if t.big != nil {
		t.big[tileID] |= mask
		return
	}
	if t.hasSingle {
		if t.singleTile == tileID {
			t.singleBits |= mask
			return
		}
	} else if len(t.small) == 0 {
		t.singleTile = tileID
		t.singleBits = mask
		t.hasSingle = true
		return
	}
	for i := range t.small {
		if t.small[i].tileID == tileID {
			t.small[i].bits |= mask
			return
		}
	}
	if len(t.small) < 7 {
		t.small = append(t.small, primaryExactTermTile{tileID: tileID, bits: mask})
		return
	}
	m := make(map[uint32]uint64, len(t.small)+2)
	if t.hasSingle {
		m[t.singleTile] = t.singleBits
		t.hasSingle = false
	}
	for _, p := range t.small {
		m[p.tileID] = p.bits
	}
	t.small = nil
	m[tileID] = mask
	t.big = m
}

func (t *primaryExactTermTiles) delete(tileID uint32) {
	if t.big != nil {
		delete(t.big, tileID)
		return
	}
	if t.hasSingle && t.singleTile == tileID {
		t.hasSingle = false
		t.singleTile = 0
		t.singleBits = 0
		return
	}
	for i := range t.small {
		if t.small[i].tileID == tileID {
			last := len(t.small) - 1
			t.small[i] = t.small[last]
			t.small = t.small[:last]
			return
		}
	}
}

func (t *primaryExactTermTiles) appendTo(dst []primaryExactTermTile) []primaryExactTermTile {
	if t.big != nil {
		for tileID, mask := range t.big {
			dst = append(dst, primaryExactTermTile{tileID: tileID, bits: mask})
		}
		return dst
	}
	if t.hasSingle {
		dst = append(dst, primaryExactTermTile{tileID: t.singleTile, bits: t.singleBits})
	}
	return append(dst, t.small...)
}

// primaryExactTermSet stores one physical index's canonical (term -> tile -> bits)
// mapping without Go string maps or per-key Go string allocations.
type primaryExactTermSet struct {
	index *bytemap.Table[uint32]
	arena []byte
	spans []primaryExactTermKeySpan
	terms []primaryExactTermTiles
}

func newPrimaryExactTermSet() primaryExactTermSet {
	return primaryExactTermSet{
		index: bytemap.NewTable[uint32](0),
	}
}

func (s *primaryExactTermSet) get(key []byte) (int, bool) {
	if s.index == nil {
		return 0, false
	}
	id, ok := s.index.Get(key)
	if !ok {
		return 0, false
	}
	return int(id), true
}

func (s *primaryExactTermSet) getOrAdd(key []byte) int {
	if s.index == nil {
		s.index = bytemap.NewTable[uint32](0)
	}
	if id, ok := s.index.Get(key); ok {
		return int(id)
	}
	id := len(s.spans)
	off := uint32(len(s.arena))
	s.arena = append(s.arena, key...)
	s.spans = append(s.spans, primaryExactTermKeySpan{off: off, len: uint32(len(key))})
	s.terms = append(s.terms, primaryExactTermTiles{})
	s.index.Put(key, uint32(id))
	return id
}

func (s *primaryExactTermSet) keyAt(id int) []byte {
	sp := s.spans[id]
	return s.arena[sp.off : sp.off+sp.len]
}

func buildPrimaryExactTermsWords(
	storeID [16]byte,
	terms *primaryExactTermSet,
	live map[uint32]uint64,
) ([]storeio.IndexTermLeafTerm, error) {
	if terms == nil || len(terms.spans) == 0 {
		return nil, nil
	}
	order := make([]uint32, 0, len(terms.spans))
	totalPostings := 0
	maxTiles := 0
	for id := range terms.spans {
		n := terms.terms[id].len()
		if n == 0 {
			continue
		}
		order = append(order, uint32(id))
		totalPostings += n
		if n > maxTiles {
			maxTiles = n
		}
	}
	if len(order) == 0 {
		return nil, nil
	}
	slices.SortFunc(order, func(a, b uint32) int {
		return bytes.Compare(terms.keyAt(int(a)), terms.keyAt(int(b)))
	})
	out := make([]storeio.IndexTermLeafTerm, len(order))
	postingSlab := make([]storeio.IndexTermLeafPosting, totalPostings)
	tilePairs := make([]primaryExactTermTile, 0, maxTiles)
	slabAt := 0
	for termAt, id := range order {
		record, ok := storeio.OpenIndexTermKeyRecord(storeID, terms.keyAt(int(id)))
		if !ok {
			return nil, fmt.Errorf(
				"%w: canonical exact term", storeio.ErrInvalidWrite,
			)
		}
		tilePairs = terms.terms[id].appendTo(tilePairs[:0])
		slices.SortFunc(tilePairs, func(a, b primaryExactTermTile) int {
			if a.tileID < b.tileID {
				return -1
			}
			if a.tileID > b.tileID {
				return 1
			}
			return 0
		})
		postings := postingSlab[slabAt : slabAt+len(tilePairs) : slabAt+len(tilePairs)]
		slabAt += len(tilePairs)
		for postingAt, tp := range tilePairs {
			if _, ok := live[tp.tileID]; !ok {
				return nil, storeio.ErrPrimaryExactIndexCorrupt
			}
			postings[postingAt] = storeio.IndexTermLeafPosting{
				Posting: storeio.TermPosting{
					TileID: tp.tileID,
					Rows:   uint16(bits.OnesCount64(tp.bits)),
				},
				Live:       &primaryExactChunk0LiveSentinel,
				Chunk0Bits: tp.bits, Chunk0Only: true,
			}
		}
		out[termAt] = storeio.IndexTermLeafTerm{Key: record, Postings: postings}
	}
	return out, nil
}

func (c *Table) encodePrimaryExactLeavesWords(
	terms *primaryExactTermSet,
	live map[uint32]uint64,
	table *primaryLiveTable,
) ([]primaryExactLeaf, error) {
	ordered, err := buildPrimaryExactTermsWords(c.storeID, terms, live)
	if err != nil || len(ordered) == 0 {
		return nil, err
	}
	budget := storeio.IndexTermLeafPackCutBudget(uint32(c.options.MaxPageSize))
	var admitTile [storeio.TermPostingTileChunks]uint64
	admitLookup := table.admitLookup(&admitTile)
	liveLookup := table.lookup
	var leaves []primaryExactLeaf
	var builder storeio.IndexTermLeafBuilder
	err = storeio.CutIndexTermLeaves(
		ordered, budget,
		func(leafTerms []storeio.IndexTermLeafTerm, piece bool) error {
			encoded, encErr := builder.Append(
				nil, c.storeID, leafTerms,
			)
			if encErr != nil {
				return encErr
			}
			view, viewErr := storeio.OpenIndexTermLeaf(
				encoded, c.storeID, admitLookup,
			)
			if viewErr != nil {
				return viewErr
			}
			view = view.WithLive(liveLookup)
			leaf, leafErr := c.newPrimaryExactResidentLeaf(encoded, view, piece)
			if leafErr != nil {
				return leafErr
			}
			leaves = append(leaves, leaf)
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return leaves, nil
}

type exactBulkTermMeta struct {
	off    uint32
	length uint32
}

type exactBulkTermSlot struct {
	hash   uint64
	termID uint32 // 1-based; 0 means empty slot
	_      uint32
}

type exactBulkPostingSlot struct {
	key  uint64 // uint64(termID)<<32 | uint64(tileID); 0 means empty slot
	bits uint64
}

// exactBulkTermCollector accumulates (term, tileID, bit) postings in flat,
// pointer-free open-addressed tables, avoiding per-term heap-allocated Go maps
// during bulk exact-index builds.
type exactBulkTermCollector struct {
	termArena    []byte
	termMeta     []exactBulkTermMeta
	termSlots    []exactBulkTermSlot
	postingSlots []exactBulkPostingSlot
	postingCount int
}

func exactBulkMix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (c *exactBulkTermCollector) termBytes(termID uint32) []byte {
	meta := c.termMeta[termID-1]
	return c.termArena[meta.off : meta.off+meta.length]
}

func (c *exactBulkTermCollector) growTerms() {
	nextSize := len(c.termSlots) * 2
	if nextSize < 16 {
		nextSize = 16
	}
	next := make([]exactBulkTermSlot, nextSize)
	mask := uint64(nextSize - 1)
	for _, slot := range c.termSlots {
		if slot.termID == 0 {
			continue
		}
		idx := slot.hash & mask
		for next[idx].termID != 0 {
			idx = (idx + 1) & mask
		}
		next[idx] = slot
	}
	c.termSlots = next
}

func (c *exactBulkTermCollector) growPostings() {
	nextSize := len(c.postingSlots) * 2
	if nextSize < 16 {
		nextSize = 16
	}
	next := make([]exactBulkPostingSlot, nextSize)
	mask := uint64(nextSize - 1)
	for _, slot := range c.postingSlots {
		if slot.key == 0 {
			continue
		}
		idx := exactBulkMix64(slot.key) & mask
		for next[idx].key != 0 {
			idx = (idx + 1) & mask
		}
		next[idx] = slot
	}
	c.postingSlots = next
}

func (c *exactBulkTermCollector) internTerm(key []byte) (uint32, error) {
	if (len(c.termMeta)+1)*10 > len(c.termSlots)*7 {
		c.growTerms()
	}
	h := exactContribHash(key)
	mask := uint64(len(c.termSlots) - 1)
	idx := h & mask
	for {
		slot := c.termSlots[idx]
		if slot.termID == 0 {
			if uint64(len(c.termMeta)) >= uint64(^uint32(0)) ||
				uint64(len(c.termArena))+uint64(len(key)) > uint64(^uint32(0)) {
				return 0, storeio.ErrInvalidWrite
			}
			off := uint32(len(c.termArena))
			c.termArena = append(c.termArena, key...)
			c.termMeta = append(c.termMeta, exactBulkTermMeta{
				off:    off,
				length: uint32(len(key)),
			})
			termID := uint32(len(c.termMeta))
			c.termSlots[idx] = exactBulkTermSlot{hash: h, termID: termID}
			return termID, nil
		}
		if slot.hash == h && bytes.Equal(c.termBytes(slot.termID), key) {
			return slot.termID, nil
		}
		idx = (idx + 1) & mask
	}
}

func (c *exactBulkTermCollector) add(key []byte, tileID uint32, bit uint64) error {
	termID, err := c.internTerm(key)
	if err != nil {
		return err
	}
	if (c.postingCount+1)*10 > len(c.postingSlots)*7 {
		c.growPostings()
	}
	pkey := uint64(termID)<<32 | uint64(tileID)
	mask := uint64(len(c.postingSlots) - 1)
	idx := exactBulkMix64(pkey) & mask
	for {
		slot := &c.postingSlots[idx]
		if slot.key == 0 {
			slot.key = pkey
			slot.bits = bit
			c.postingCount++
			return nil
		}
		if slot.key == pkey {
			slot.bits |= bit
			return nil
		}
		idx = (idx + 1) & mask
	}
}

func (c *exactBulkTermCollector) buildTerms(storeID [16]byte) ([]storeio.IndexTermLeafTerm, error) {
	termCount := len(c.termMeta)
	if termCount == 0 {
		return nil, nil
	}
	order := make([]uint32, termCount)
	for i := range order {
		order[i] = uint32(i + 1)
	}
	slices.SortFunc(order, func(a, b uint32) int {
		return bytes.Compare(c.termBytes(a), c.termBytes(b))
	})
	ranks := make([]uint32, termCount)
	for rank, termID := range order {
		ranks[termID-1] = uint32(rank)
	}
	offsets := make([]int, termCount+1)
	for _, slot := range c.postingSlots {
		if slot.key == 0 {
			continue
		}
		termID := uint32(slot.key >> 32)
		offsets[ranks[termID-1]+1]++
	}
	for i := 1; i <= termCount; i++ {
		offsets[i] += offsets[i-1]
	}
	cursors := make([]int, termCount)
	copy(cursors, offsets[:termCount])
	postingSlab := make([]storeio.IndexTermLeafPosting, c.postingCount)
	for _, slot := range c.postingSlots {
		if slot.key == 0 {
			continue
		}
		termID := uint32(slot.key >> 32)
		tileID := uint32(slot.key)
		rank := ranks[termID-1]
		pos := cursors[rank]
		cursors[rank] = pos + 1
		postingSlab[pos] = storeio.IndexTermLeafPosting{
			Posting: storeio.TermPosting{
				TileID: tileID,
				Rows:   uint16(bits.OnesCount64(slot.bits)),
			},
			Live:       &primaryExactChunk0LiveSentinel,
			Chunk0Bits: slot.bits,
			Chunk0Only: true,
		}
	}
	out := make([]storeio.IndexTermLeafTerm, termCount)
	for rank, termID := range order {
		record, ok := storeio.OpenIndexTermKeyRecord(storeID, c.termBytes(termID))
		if !ok {
			return nil, fmt.Errorf(
				"%w: canonical exact term", storeio.ErrInvalidWrite,
			)
		}
		start, end := offsets[rank], offsets[rank+1]
		postings := postingSlab[start:end:end]
		if len(postings) > 1 {
			if len(postings) <= 16 {
				for i := 1; i < len(postings); i++ {
					p := postings[i]
					j := i - 1
					for j >= 0 && postings[j].Posting.TileID > p.Posting.TileID {
						postings[j+1] = postings[j]
						j--
					}
					postings[j+1] = p
				}
			} else {
				slices.SortFunc(postings, func(a, b storeio.IndexTermLeafPosting) int {
					if a.Posting.TileID < b.Posting.TileID {
						return -1
					}
					if a.Posting.TileID > b.Posting.TileID {
						return 1
					}
					return 0
				})
			}
		}
		out[rank] = storeio.IndexTermLeafTerm{Key: record, Postings: postings}
	}
	return out, nil
}
