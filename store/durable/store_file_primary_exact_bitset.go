package durable

import (
	"math/bits"
	"slices"
	"sync/atomic"

	vibejson "github.com/thesyncim/vibejson"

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

func (bs *ExactPrefixBitsetScratch) releaseRangeBitset(slot int) {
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
	indexID, _, lower, upper, out, done, bounded, err := s.preparePrimaryExactPrefixRange(
		&sc.ws, name, prefix, store.IndexRange{}, dst,
	)
	if done {
		return out, bounded, err
	}
	epoch, resident, start, err := s.resolveExactPrefixEpoch(indexID, lower)
	if err != nil {
		return dst, false, err
	}
	if epoch == nil {
		return dst, true, nil
	}
	sc.reset()
	rs := primaryExactRangeScan{
		snapshot:  s,
		workspace: &sc.ws,
		epoch:     epoch,
		resident:  resident,
		indexID:   indexID,
		lower:     lower,
		upper:     upper,
		bs:        sc,
		probe:     sc.ws.rangeProbe[:0],
		last:      sc.ws.rangeLast[:0],
		useBitset: true,
	}
	out, bounded, err = rs.run(dst, start)
	if err != nil || !bounded {
		return out, bounded, err
	}
	rs.saveWorkspace()
	out, stats := sc.drain(dst)
	stats.PostingPages = rs.postingPages
	sc.ws.lastProbe = stats
	return out, true, nil
}
