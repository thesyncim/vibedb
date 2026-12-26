package durable

import (
	"bytes"
	"math/bits"
	"slices"
	"sync/atomic"

	vibejson "github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// ExactPrefixBitsetScratch owns a reusable flat chunk-bitset accumulator for
// O(T + C) unbounded ordered-index prefix mask unioning with zero per-term
// slice copying and zero heap allocations when warm.
type ExactPrefixBitsetScratch struct {
	bits    []uint64
	touched []uint32
	ws      IndexWorkspace
}

const exactPrefixBitsetMaxTiles = 65536

const exactRangeBitsetSlotsCount = 16

var exactRangeBitsetSlots [exactRangeBitsetSlotsCount]atomic.Pointer[ExactPrefixBitsetScratch]

func acquireExactRangeBitset() (*ExactPrefixBitsetScratch, int) {
	for i := range exactRangeBitsetSlots {
		if bs := exactRangeBitsetSlots[i].Swap(nil); bs != nil {
			bs.reset()
			return bs, i
		}
	}
	return &ExactPrefixBitsetScratch{}, -1
}

func releaseExactRangeBitset(bs *ExactPrefixBitsetScratch, slot int) {
	if bs == nil {
		return
	}
	bs.reset()
	if slot >= 0 && slot < exactRangeBitsetSlotsCount && exactRangeBitsetSlots[slot].CompareAndSwap(nil, bs) {
		return
	}
	for i := range exactRangeBitsetSlots {
		if exactRangeBitsetSlots[i].CompareAndSwap(nil, bs) {
			return
		}
	}
}

func (sc *ExactPrefixBitsetScratch) reset() {
	for _, id := range sc.touched {
		if int(id) < len(sc.bits) {
			sc.bits[id] = 0
		}
	}
	sc.touched = sc.touched[:0]
}

func (sc *ExactPrefixBitsetScratch) add(tileID uint32, maskBits uint64) bool {
	if maskBits == 0 {
		return true
	}
	if int(tileID) >= exactPrefixBitsetMaxTiles {
		return false
	}
	if int(tileID) >= len(sc.bits) {
		grow := max(int(tileID)+1, len(sc.bits)*2)
		if grow < 256 {
			grow = 256
		}
		if grow > exactPrefixBitsetMaxTiles {
			grow = exactPrefixBitsetMaxTiles
		}
		next := make([]uint64, grow)
		copy(next, sc.bits)
		sc.bits = next
	}
	if sc.bits[tileID] == 0 {
		sc.touched = append(sc.touched, tileID)
	}
	sc.bits[tileID] |= maskBits
	return true
}

func (sc *ExactPrefixBitsetScratch) drain(dst []store.Mask) ([]store.Mask, IndexProbeStats) {
	if len(sc.touched) == 0 {
		return dst, IndexProbeStats{}
	}
	sorted := true
	for i := 1; i < len(sc.touched); i++ {
		if sc.touched[i] < sc.touched[i-1] {
			sorted = false
			break
		}
	}
	if !sorted {
		slices.Sort(sc.touched)
	}
	var stats IndexProbeStats
	for _, id := range sc.touched {
		bitsWord := sc.bits[id]
		sc.bits[id] = 0
		if bitsWord == 0 {
			continue
		}
		dst = append(dst, store.Mask{Chunk: id, Bits: bitsWord})
		stats.CandidateRows += uint64(bits.OnesCount64(bitsWord))
		stats.CandidateChunks++
	}
	sc.touched = sc.touched[:0]
	return dst, stats
}

// AppendIndexPrefixCandidateMasksUnboundedInto unions ALL canonical ordered
// index terms matching a 1..N-component equality prefix using an O(T + C) flat
// chunk-bitset accumulator without hitting primaryExactRangeMaxTerms. It falls
// back cleanly (bounded=false) only if a tile ID exceeds
// exactPrefixBitsetMaxTiles (> 4M rows).
func (s *Snapshot) AppendIndexPrefixCandidateMasksUnboundedInto(
	dst []store.Mask,
	sc *ExactPrefixBitsetScratch,
	name string,
	prefix ...vibejson.Index,
) ([]store.Mask, bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return dst, false, ErrClosed
	}
	if sc == nil {
		var local ExactPrefixBitsetScratch
		sc = &local
	}
	sc.ws.lastProbe = IndexProbeStats{}
	if len(prefix) == 0 {
		return dst, false, nil
	}
	indexID, ok := lookupIndexNameID(s.indexNameIDs, name)
	if !ok {
		return dst, false, store.ErrIndexNotFound
	}
	if int(indexID) >= len(s.indexes) || s.indexes[indexID].N == 0 {
		return dst, false, store.ErrIndexArity
	}
	exact := s.indexes[indexID]
	prefixLen := len(prefix)
	if prefixLen > int(exact.N) {
		return dst, false, store.ErrIndexArity
	}
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	for i := range prefix {
		component, cok := primaryExactComponent(prefix[i].Root().Raw())
		if !cok {
			return dst, false, store.ErrIndexScalar
		}
		components[i] = component
	}
	// Full-arity equality resolves directly to one exact term lookup.
	if prefixLen == int(exact.N) {
		key, kok := storeio.AppendIndexTermKey(sc.ws.needle[:0], components[:prefixLen])
		if cap(key) > cap(sc.ws.needle) {
			sc.ws.needle = key
		}
		if !kok {
			return dst, false, store.ErrIndexScalar
		}
		out, err := s.appendPrimaryExactMasksKey(dst, &sc.ws, indexID, key)
		if err != nil {
			return dst, false, err
		}
		return out, true, nil
	}

	lower, lok := storeio.AppendIndexTermPrefixLower(sc.ws.rangeLower[:0], components[:prefixLen])
	if !lok {
		return dst, false, store.ErrIndexScalar
	}
	sc.ws.rangeLower = lower
	upper, uok := storeio.AppendIndexTermPrefixUpper(sc.ws.rangeUpper[:0], components[:prefixLen])
	if !uok {
		return dst, false, store.ErrIndexScalar
	}
	sc.ws.rangeUpper = upper
	if bytes.Compare(lower, upper) >= 0 {
		return dst, true, nil
	}

	epoch := s.epoch
	if epoch == nil {
		return dst, true, nil
	}
	if !epoch.hydrated.Load() {
		if err := epoch.ensureHydrated(s.collection); err != nil {
			return dst, false, err
		}
	}
	if int(indexID) >= len(epoch.exact) {
		return dst, true, nil
	}
	resident := &epoch.exact[indexID]
	start := 0
	if len(resident.leaves) != 0 {
		start = primaryExactLeafAt(resident.leaves, lower, 0)
		if start < 0 {
			start = 0
		}
	}

	sc.reset()
	postingPages := 0
	noOverlay := epoch.termRecordCount.Load() == 0 && epoch.tileRecordCount.Load() == 0
	if noOverlay {
		for at := start; at < len(resident.leaves); at++ {
			leaf := &resident.leaves[at]
			if bytes.Compare(leaf.firstKey, upper) >= 0 {
				break
			}
			iterator := leaf.view.Range(lower, upper)
			leafHit := false
			for {
				_, match, next := iterator.Next()
				if !next {
					break
				}
				leafHit = true
				maskIt := match.MaskIterator()
				for {
					tileID, mask, mok := maskIt.Next()
					if !mok {
						break
					}
					if mask.Chunk != 0 || mask.Bits == 0 ||
						mask.Bits&^epoch.live.word(tileID) != 0 {
						sc.reset()
						return dst, false, storeio.ErrPrimaryExactIndexCorrupt
					}
					if !sc.add(tileID, mask.Bits) {
						sc.reset()
						return dst, false, nil
					}
				}
			}
			if leafHit {
				postingPages++
			}
		}
	} else {
		probe := sc.ws.rangeProbe[:0]
		last := sc.ws.rangeLast[:0]
		addKey := func(key []byte) (bool, error) {
			if bytes.Equal(last, key) {
				return true, nil
			}
			last = append(last[:0], key...)
			sc.ws.lastProbe = IndexProbeStats{}
			var err error
			probe, err = s.appendPrimaryExactMasksKey(probe[:0], &sc.ws, indexID, key)
			if err != nil {
				return false, err
			}
			postingPages += sc.ws.lastProbe.PostingPages
			for _, m := range probe {
				if !sc.add(m.Chunk, m.Bits) {
					return false, nil
				}
			}
			return true, nil
		}
		for at := start; at < len(resident.leaves); at++ {
			leaf := &resident.leaves[at]
			if bytes.Compare(leaf.firstKey, upper) >= 0 {
				break
			}
			iterator := leaf.view.Range(lower, upper)
			for {
				key, _, next := iterator.Next()
				if !next {
					break
				}
				bounded, err := addKey(key)
				if err != nil {
					sc.reset()
					sc.ws.rangeProbe = probe
					sc.ws.rangeLast = last
					return dst, false, err
				}
				if !bounded {
					sc.reset()
					sc.ws.rangeProbe = probe
					sc.ws.rangeLast = last
					return dst, false, nil
				}
			}
		}
		if epoch.termRecordCount.Load() != 0 {
			for id := epoch.firstTerm(indexID, lower); id != primaryExactNilIdx; id = epoch.nextTerm(id) {
				entry := epoch.termEntries.at(id)
				key := epoch.termBytesFor(entry)
				if len(upper) != 0 && bytes.Compare(key, upper) >= 0 {
					break
				}
				if primaryExactResidentHasTerm(resident, s.collection.storeID, key) ||
					!primaryExactEntryVisible(epoch, entry, s.state.root.Generation) {
					continue
				}
				bounded, err := addKey(key)
				if err != nil {
					sc.reset()
					sc.ws.rangeProbe = probe
					sc.ws.rangeLast = last
					return dst, false, err
				}
				if !bounded {
					sc.reset()
					sc.ws.rangeProbe = probe
					sc.ws.rangeLast = last
					return dst, false, nil
				}
			}
		}
		sc.ws.rangeProbe = probe
		sc.ws.rangeLast = last
	}

	out, stats := sc.drain(dst)
	stats.PostingPages = postingPages
	sc.ws.lastProbe = stats
	return out, true, nil
}
