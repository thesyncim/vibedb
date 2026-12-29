package storeio

import (
	"encoding/binary"
	"math/bits"
	"slices"
)

// BSITopKEntry is a flat, pointer-free result row returned by zero-decode TopK.
type BSITopKEntry struct {
	RowID  uint32
	Value  int64
	IsNull bool
}

// BSITopKScratch holds caller-owned, pointer-free (noscan) scratch slabs so
// TopKInto, CountDistinct, and compound per-chunk fused queries allocate
// 0 B/op, 0 allocs/op warm across arbitrary row counts.
type BSITopKScratch struct {
	// Per-chunk active/win slabs (nChunks * 8192 B, fits in L1/L2 cache).
	curBM         [][8192]byte
	winBM         [][8192]byte
	candBM        [8192]byte
	tmpBM         [8192]byte
	maskBM        [8192]byte
	ebmBM         [8192]byte
	sliceBM       [][8192]byte
	slicePtrs     [][]byte
	liveSliceBM   [][8192]byte
	liveSlicePtrs [][]byte
	chunkKeys     []uint16
	chunkAlive    []bool
	chunkCnts     []int
	arrScratch    []uint16
	// Multi-chunk CountDistinct bitset (ceil(card/64) uint64s).
	seenBits []uint64
	// Scratch for compound dict-predicate mapping & per-chunk traversal.
	dictIDs   []int64
	dictKeys  []uint64
	prefixBuf []byte
	grpBM     [][8192]byte
	grpPtrs   [][]byte
	lvlBM     [][8192]byte
	compBM    [8192]byte
	compOut   [8192]byte
	bsi       BSIScratch
}

func (sc *BSITopKScratch) ensureChunkSlabs(nChunks int) {
	if cap(sc.curBM) < nChunks {
		sc.curBM = make([][8192]byte, nChunks)
	}
	sc.curBM = sc.curBM[:nChunks]
	if cap(sc.winBM) < nChunks {
		sc.winBM = make([][8192]byte, nChunks)
	}
	sc.winBM = sc.winBM[:nChunks]
	if cap(sc.chunkKeys) < nChunks {
		sc.chunkKeys = make([]uint16, nChunks)
	}
	sc.chunkKeys = sc.chunkKeys[:nChunks]
	if cap(sc.chunkAlive) < nChunks {
		sc.chunkAlive = make([]bool, nChunks)
	}
	sc.chunkAlive = sc.chunkAlive[:nChunks]
	if cap(sc.chunkCnts) < nChunks {
		sc.chunkCnts = make([]int, nChunks)
	}
	sc.chunkCnts = sc.chunkCnts[:nChunks]
}

func (sc *BSITopKScratch) ensureSlices(bw int) {
	sc.sliceBM, sc.slicePtrs = growBM(sc.sliceBM, sc.slicePtrs, bw)
}

func (sc *BSITopKScratch) ensureLiveSlices(live int) {
	sc.liveSliceBM, sc.liveSlicePtrs = growBM(sc.liveSliceBM, sc.liveSlicePtrs, live)
}

func (sc *BSITopKScratch) ensureGrpSlices(bw int) {
	sc.grpBM, sc.grpPtrs = growBM(sc.grpBM, sc.grpPtrs, bw)
	if cap(sc.lvlBM) < bw {
		sc.lvlBM = make([][8192]byte, bw)
	}
	sc.lvlBM = sc.lvlBM[:bw]
}

func (sc *BSITopKScratch) prepSeenBits(card int) []uint64 {
	words := (card + 63) >> 6
	if cap(sc.seenBits) < words {
		sc.seenBits = make([]uint64, words)
	}
	seen := sc.seenBits[:words]
	clear(seen)
	return seen
}

// TopKInto executes ORDER BY col ASC/DESC [NULLS FIRST|LAST] LIMIT k over an
// optional VRP1 filter mask directly on compressed BSI1 bit-slices using a
// single MSB->LSB NEON/AVX2 pass (O(bitWidth * liveChunks) popcounts, 0 B/0
// allocs warm). Non-top-K rows are never decoded or sorted. Ties are ordered
// deterministically by ascending RowID.
func (v *BSIView) TopKInto(
	dst []BSITopKEntry,
	mask *RoaringView,
	k int,
	desc bool,
	nullsFirst bool,
	sc *BSITopKScratch,
) []BSITopKEntry {
	if k <= 0 || v == nil || v.rows == 0 {
		return dst
	}
	if sc == nil {
		sc = &BSITopKScratch{}
	}
	startLen := len(dst)
	need := k
	if mask != nil && mask.Count() == 0 {
		return dst
	}

	if nullsFirst {
		dst = appendNullRowsInto(dst, v, mask, need, sc)
		need = k - (len(dst) - startLen)
		if need <= 0 {
			return dst
		}
	}

	if v.ebm.Count() > 0 {
		dst = v.topKNonNullInto(dst, mask, need, desc, sc)
		need = k - (len(dst) - startLen)
	}

	if !nullsFirst && need > 0 {
		dst = appendNullRowsInto(dst, v, mask, need, sc)
	}
	return dst
}

func emitBMNulls(dst []BSITopKEntry, bm []byte, base, totalRows uint32, need int, invert bool) ([]BSITopKEntry, int) {
	limit := min(totalRows-base, 65536)
	for w := 0; w < 1024 && need > 0; w++ {
		off := uint32(w) << 6
		if off >= limit {
			break
		}
		word := readU64LE(bm, w*8)
		if invert {
			word = ^word
		}
		if rem := limit - off; rem < 64 {
			word &= (uint64(1) << rem) - 1
		}
		for word != 0 && need > 0 {
			bit := bits.TrailingZeros64(word)
			dst = append(dst, BSITopKEntry{RowID: base + off + uint32(bit), IsNull: true})
			need--
			word &= word - 1
		}
	}
	return dst, need
}

func appendNullRowsInto(dst []BSITopKEntry, v *BSIView, mask *RoaringView, need int, sc *BSITopKScratch) []BSITopKEntry {
	if need <= 0 {
		return dst
	}
	totalRows := v.rows
	if mask != nil {
		nChunks := mask.Chunks()
		for ci := range nChunks {
			if need <= 0 {
				break
			}
			key, mKind, mCard, mCount, mData := mask.chunkMeta(ci)
			base := uint32(key) << 16
			if base >= totalRows {
				break
			}
			mBM := fillChunkBM(&sc.maskBM, mKind, mCard, mCount, mData, &sc.arrScratch)
			eBM := resolveChunkBM(&sc.ebmBM, &v.ebm, key, &sc.arrScratch)
			nBM := mBM
			if eBM != nil {
				if rpBitmapAndNotInto(sc.tmpBM[:], mBM, eBM) == 0 {
					continue
				}
				nBM = sc.tmpBM[:]
			}
			dst, need = emitBMNulls(dst, nBM, base, totalRows, need, false)
		}
		return dst
	}
	// No mask: scan 0..totalRows-1 chunk-by-chunk, subtracting v.ebm.
	nChunks := int((uint64(totalRows) + 65535) >> 16)
	for ci := range nChunks {
		if need <= 0 {
			break
		}
		key := uint16(ci)
		base := uint32(key) << 16
		eBM := resolveChunkBM(&sc.ebmBM, &v.ebm, key, &sc.arrScratch)
		if eBM == nil {
			limit := min(totalRows-base, 65536)
			for off := uint32(0); off < limit && need > 0; off++ {
				dst = append(dst, BSITopKEntry{RowID: base + off, IsNull: true})
				need--
			}
			continue
		}
		dst, need = emitBMNulls(dst, eBM, base, totalRows, need, true)
	}
	return dst
}

func readU64LE(b []byte, off int) uint64 { return binary.LittleEndian.Uint64(b[off:]) }

func (v *BSIView) topKNonNullInto(dst []BSITopKEntry, mask *RoaringView, k int, desc bool, sc *BSITopKScratch) []BSITopKEntry {
	if k <= 0 {
		return dst
	}
	nChunks := v.ebm.Chunks()
	sc.ensureChunkSlabs(nChunks)
	bw := v.BitWidth()
	sc.ensureSlices(bw)

	live := 0
	totalCnt := 0
	for ci := range nChunks {
		key, cnt := loadMaskedChunkBM(&sc.curBM[live], &sc.ebmBM, &sc.maskBM, &v.ebm, ci, mask, &sc.arrScratch)
		if cnt == 0 {
			continue
		}
		clear(sc.winBM[live][:])
		sc.chunkKeys[live] = key
		sc.chunkAlive[live] = true
		sc.chunkCnts[live] = cnt
		totalCnt += cnt
		live++
	}
	if live == 0 || totalCnt == 0 {
		return dst
	}
	if k > totalCnt {
		k = totalCnt
	}

	if live > 1 {
		sc.ensureLiveSlices(live)
	}
	cachedLow := bw
	rem := k
	var threshU uint64
	hasStrict := false
	for b := bw - 1; b >= 0 && rem > 0 && totalCnt > rem; b-- {
		prefCnt := 0
		for i := range live {
			if !sc.chunkAlive[i] {
				if live > 1 {
					sc.liveSlicePtrs[i] = nil
				}
				continue
			}
			var sb []byte
			if live == 1 {
				sb = resolveChunkBM(&sc.sliceBM[b], &v.slices[b], sc.chunkKeys[0], &sc.arrScratch)
				sc.slicePtrs[b] = sb
				cachedLow = b
			} else {
				sb = resolveChunkBM(&sc.liveSliceBM[i], &v.slices[b], sc.chunkKeys[i], &sc.arrScratch)
				sc.liveSlicePtrs[i] = sb
			}
			if sb == nil {
				if !desc {
					prefCnt += sc.chunkCnts[i]
				}
				continue
			}
			withB := rpBitmapAndCount(sc.curBM[i][:], sb)
			if desc {
				prefCnt += withB
			} else {
				prefCnt += sc.chunkCnts[i] - withB
			}
		}

		prune := prefCnt >= rem
		if prune == desc {
			threshU |= uint64(1) << uint(b)
		}
		if !prune {
			if prefCnt > 0 {
				hasStrict = true
			}
			rem -= prefCnt
		}
		totalCnt = 0
		for i := range live {
			if !sc.chunkAlive[i] {
				continue
			}
			sb := sc.slicePtrs[b]
			if live > 1 {
				sb = sc.liveSlicePtrs[i]
			}
			var nc int
			if sb == nil {
				if desc == prune {
					if !prune {
						rpBitmapOrInto(sc.winBM[i][:], sc.winBM[i][:], sc.curBM[i][:])
					}
					sc.chunkAlive[i] = false
					sc.chunkCnts[i] = 0
					continue
				}
				totalCnt += sc.chunkCnts[i]
				continue
			}
			cur := sc.curBM[i][:]
			if !prune {
				var pref int
				if desc {
					pref = rpBitmapAndInto(sc.tmpBM[:], cur, sb)
				} else {
					pref = rpBitmapAndNotInto(sc.tmpBM[:], cur, sb)
				}
				if pref > 0 {
					rpBitmapOrInto(sc.winBM[i][:], sc.winBM[i][:], sc.tmpBM[:])
				}
			}
			if prune == desc {
				nc = rpBitmapAndInto(cur, cur, sb)
			} else {
				nc = rpBitmapAndNotInto(cur, cur, sb)
			}
			sc.chunkCnts[i] = nc
			if nc == 0 {
				sc.chunkAlive[i] = false
			} else {
				totalCnt += nc
			}
		}
	}

	// Extract strictly-better rows (if any), reconstructing ONLY those <= k values.
	reconstructBM := func(bm []byte, key uint16, limit int) int {
		sliceLimit := bw
		if live == 1 {
			sliceLimit = cachedLow
			cachedLow = 0
		}
		for b := range sliceLimit {
			sc.slicePtrs[b] = resolveChunkBM(&sc.sliceBM[b], &v.slices[b], key, &sc.arrScratch)
		}
		base := uint32(key) << 16
		minU := uint64(v.minVal)
		emitted := 0
		for w := 0; w < 1024 && (limit < 0 || emitted < limit); w++ {
			word := readU64LE(bm, w*8)
			for word != 0 && (limit < 0 || emitted < limit) {
				bit := bits.TrailingZeros64(word)
				local := (w << 6) + bit
				byteIdx, bitMask := local>>3, byte(1)<<uint(local&7)
				var u uint64
				for b := range bw {
					if sb := sc.slicePtrs[b]; sb != nil && (sb[byteIdx]&bitMask) != 0 {
						u |= uint64(1) << uint(b)
					}
				}
				dst = append(dst, BSITopKEntry{RowID: base + uint32(local), Value: int64(minU + u)})
				emitted++
				word &= word - 1
			}
		}
		return emitted
	}
	strictStart := len(dst)
	if hasStrict {
		for i := range live {
			wBM := sc.winBM[i][:]
			if rpBitmapPopCount(wBM) > 0 {
				reconstructBM(wBM, sc.chunkKeys[i], -1)
			}
		}
	}

	// Fill remaining slots from curBM (exact ties at threshVal, or all <= k rows if early-stopped).
	rem = k - (len(dst) - strictStart)
	earlyStop := rem > 0 && totalCnt <= rem
	if rem > 0 {
		threshVal := int64(uint64(v.minVal) + threshU)
		for i := 0; i < live && rem > 0; i++ {
			if !sc.chunkAlive[i] {
				continue
			}
			key := sc.chunkKeys[i]
			cBM := sc.curBM[i][:]
			if earlyStop && bw > 0 {
				rem -= reconstructBM(cBM, key, rem)
				continue
			}
			base := uint32(key) << 16
			for w := 0; w < 1024 && rem > 0; w++ {
				word := readU64LE(cBM, w*8)
				for word != 0 && rem > 0 {
					bit := bits.TrailingZeros64(word)
					dst = append(dst, BSITopKEntry{RowID: base + uint32((w<<6)+bit), Value: threshVal})
					rem--
					word &= word - 1
				}
			}
		}
	}

	// Sort ONLY the <= k emitted entries by (Value, RowID): insertion sort for
	// tiny windows, in-place pdqsort (0 allocs) for large k so worst case is O(K log K).
	if hasStrict || earlyStop {
		win := dst[strictStart:]
		if len(win) <= 32 {
			for i := 1; i < len(win); i++ {
				cur := win[i]
				j := i - 1
				for j >= 0 && topKEntryLess(cur, win[j], desc) {
					win[j+1] = win[j]
					j--
				}
				win[j+1] = cur
			}
		} else {
			slices.SortFunc(win, func(a, b BSITopKEntry) int {
				if topKEntryLess(a, b, desc) {
					return -1
				}
				if topKEntryLess(b, a, desc) {
					return 1
				}
				return 0
			})
		}
	}
	return dst
}

func topKEntryLess(a, b BSITopKEntry, desc bool) bool {
	if a.Value != b.Value {
		if desc {
			return a.Value > b.Value
		}
		return a.Value < b.Value
	}
	return a.RowID < b.RowID
}
