package storeio

import (
	"bytes"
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
	winBuf    []BSITopKEntry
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
	if cap(sc.sliceBM) < bw {
		sc.sliceBM = make([][8192]byte, bw)
	}
	sc.sliceBM = sc.sliceBM[:bw]
	if cap(sc.slicePtrs) < bw {
		sc.slicePtrs = make([][]byte, bw)
	}
	sc.slicePtrs = sc.slicePtrs[:bw]
}

func (sc *BSITopKScratch) ensureLiveSlices(live int) {
	if cap(sc.liveSliceBM) < live {
		sc.liveSliceBM = make([][8192]byte, live)
	}
	sc.liveSliceBM = sc.liveSliceBM[:live]
	if cap(sc.liveSlicePtrs) < live {
		sc.liveSlicePtrs = make([][]byte, live)
	}
	sc.liveSlicePtrs = sc.liveSlicePtrs[:live]
}

func topkFillChunkBM(dst *[8192]byte, kind RoaringKind, card uint32, elemCount uint16, data []byte, arrScratch *[]uint16) []byte {
	if kind == RoaringBitmap {
		return data
	}
	if kind == RoaringEliasFano {
		efScatterIntoBitmap(dst, data, int(card))
		return dst[:]
	}
	return fillChunkBM(dst, kind, card, elemCount, data, arrScratch)
}

func topkResolveChunkBM(dst *[8192]byte, rv *RoaringView, key uint16, arrScratch *[]uint16) []byte {
	if rv == nil || rv.Chunks() == 0 {
		return nil
	}
	idx := rv.findChunk(key)
	if idx < 0 {
		return nil
	}
	_, kind, card, elemCount, data := rv.chunkMeta(idx)
	return topkFillChunkBM(dst, kind, card, elemCount, data, arrScratch)
}

func (sc *BSITopKScratch) ensureGrpSlices(bw int) {
	if cap(sc.grpBM) < bw {
		sc.grpBM = make([][8192]byte, bw)
	}
	sc.grpBM = sc.grpBM[:bw]
	if cap(sc.grpPtrs) < bw {
		sc.grpPtrs = make([][]byte, bw)
	}
	sc.grpPtrs = sc.grpPtrs[:bw]
	if cap(sc.lvlBM) < bw {
		sc.lvlBM = make([][8192]byte, bw)
	}
	sc.lvlBM = sc.lvlBM[:bw]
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
	totalRows := uint64(v.rows)
	var selCount uint64
	if mask != nil {
		selCount = mask.Count()
		if selCount == 0 {
			return dst
		}
	} else {
		selCount = totalRows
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
			var nBM []byte
			if eBM == nil {
				nBM = mBM
			} else {
				if rpBitmapAndNotInto(sc.tmpBM[:], mBM, eBM) == 0 {
					continue
				}
				nBM = sc.tmpBM[:]
			}
			dst, need = emitBMNulls(dst, nBM, base, totalRows, need)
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
		limit := min(totalRows-base, 65536)
		eBM := resolveChunkBM(&sc.ebmBM, &v.ebm, key, &sc.arrScratch)
		if eBM == nil {
			for off := uint32(0); off < limit && need > 0; off++ {
				dst = append(dst, BSITopKEntry{RowID: base + off, IsNull: true})
				need--
			}
			continue
		}
		for w := 0; w < 1024 && need > 0; w++ {
			off := uint32(w) << 6
			if off >= limit {
				break
			}
			word := ^readU64LE(eBM, w*8)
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
	}
	return dst
}

func emitBMNulls(dst []BSITopKEntry, bm []byte, base, totalRows uint32, need int) ([]BSITopKEntry, int) {
	limit := min(totalRows-base, 65536)
	for w := 0; w < 1024 && need > 0; w++ {
		off := uint32(w) << 6
		if off >= limit {
			break
		}
		word := readU64LE(bm, w*8)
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

func readU64LE(b []byte, off int) uint64 {
	_ = b[off+7]
	return uint64(b[off]) |
		uint64(b[off+1])<<8 |
		uint64(b[off+2])<<16 |
		uint64(b[off+3])<<24 |
		uint64(b[off+4])<<32 |
		uint64(b[off+5])<<40 |
		uint64(b[off+6])<<48 |
		uint64(b[off+7])<<56
}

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
		key, eKind, eCard, eCount, eData := v.ebm.chunkMeta(ci)
		var cnt int
		if mask != nil {
			mBM := topkResolveChunkBM(&sc.maskBM, mask, key, &sc.arrScratch)
			if mBM == nil {
				continue
			}
			eBM := topkFillChunkBM(&sc.ebmBM, eKind, eCard, eCount, eData, &sc.arrScratch)
			cnt = rpBitmapAndInto(sc.curBM[live][:], eBM, mBM)
			if cnt == 0 {
				continue
			}
		} else {
			bm := topkFillChunkBM(&sc.ebmBM, eKind, eCard, eCount, eData, &sc.arrScratch)
			copy(sc.curBM[live][:], bm)
			cnt = int(eCard)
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

	// Single-pass MSB->LSB bit-sliced selection:
	// - curBM holds active candidate rows tied on the current threshold prefix.
	// - winBM collects strictly-better winning rows (always <= k total rows).
	// Cache decoded bit-slices so each container is decoded at most once per
	// pass (and once total when live == 1, covering all tables <= 65,536 rows).
	if live > 1 {
		sc.ensureLiveSlices(live)
	}
	cachedLow := bw
	rem := k
	var threshU uint64
	hasStrict := false
	for b := bw - 1; b >= 0 && rem > 0; b-- {
		if totalCnt <= rem {
			break
		}
		// Compute preferred-branch popcount across live chunks while caching sb.
		prefCnt := 0
		if live == 1 {
			sb := topkResolveChunkBM(&sc.sliceBM[b], &v.slices[b], sc.chunkKeys[0], &sc.arrScratch)
			sc.slicePtrs[b] = sb
			cachedLow = b
			if sb == nil {
				if !desc {
					prefCnt = sc.chunkCnts[0]
				}
			} else {
				withB := rpBitmapAndCount(sc.curBM[0][:], sb)
				if desc {
					prefCnt = withB
				} else {
					prefCnt = sc.chunkCnts[0] - withB
				}
			}
		} else {
			for i := range live {
				if !sc.chunkAlive[i] {
					sc.liveSlicePtrs[i] = nil
					continue
				}
				sb := topkResolveChunkBM(&sc.liveSliceBM[i], &v.slices[b], sc.chunkKeys[i], &sc.arrScratch)
				sc.liveSlicePtrs[i] = sb
				if sb == nil {
					// All rows in this chunk have bit b == 0.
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
		}

		if prefCnt >= rem {
			// ALL remaining winners live in the preferred branch; prune non-preferred in-place.
			if desc {
				threshU |= uint64(1) << uint(b)
			}
			totalCnt = 0
			for i := range live {
				if !sc.chunkAlive[i] {
					continue
				}
				var sb []byte
				if live == 1 {
					sb = sc.slicePtrs[b]
				} else {
					sb = sc.liveSlicePtrs[i]
				}
				if sb == nil {
					if desc {
						sc.chunkAlive[i] = false
						sc.chunkCnts[i] = 0
					} else {
						totalCnt += sc.chunkCnts[i]
					}
					continue
				}
				var nc int
				if desc {
					nc = rpBitmapAndInto(sc.curBM[i][:], sc.curBM[i][:], sb)
				} else {
					nc = rpBitmapAndNotInto(sc.curBM[i][:], sc.curBM[i][:], sb)
				}
				sc.chunkCnts[i] = nc
				if nc == 0 {
					sc.chunkAlive[i] = false
				} else {
					totalCnt += nc
				}
			}
		} else {
			// Preferred branch rows are ALL strictly better than threshold -> add to winBM!
			if prefCnt > 0 {
				hasStrict = true
			}
			rem -= prefCnt
			if !desc {
				threshU |= uint64(1) << uint(b)
			}
			totalCnt = 0
			for i := range live {
				if !sc.chunkAlive[i] {
					continue
				}
				var sb []byte
				if live == 1 {
					sb = sc.slicePtrs[b]
				} else {
					sb = sc.liveSlicePtrs[i]
				}
				if sb == nil {
					if !desc {
						// All rows in this chunk have bit b == 0 -> all strictly better (ASC).
						rpBitmapOrInto(sc.winBM[i][:], sc.winBM[i][:], sc.curBM[i][:])
						sc.chunkAlive[i] = false
						sc.chunkCnts[i] = 0
					} else {
						totalCnt += sc.chunkCnts[i]
					}
					continue
				}
				var nc int
				if desc {
					if rpBitmapAndInto(sc.tmpBM[:], sc.curBM[i][:], sb) > 0 {
						rpBitmapOrInto(sc.winBM[i][:], sc.winBM[i][:], sc.tmpBM[:])
					}
					nc = rpBitmapAndNotInto(sc.curBM[i][:], sc.curBM[i][:], sb)
				} else {
					if rpBitmapAndNotInto(sc.tmpBM[:], sc.curBM[i][:], sb) > 0 {
						rpBitmapOrInto(sc.winBM[i][:], sc.winBM[i][:], sc.tmpBM[:])
					}
					nc = rpBitmapAndInto(sc.curBM[i][:], sc.curBM[i][:], sb)
				}
				sc.chunkCnts[i] = nc
				if nc == 0 {
					sc.chunkAlive[i] = false
				} else {
					totalCnt += nc
				}
			}
		}
	}

	// Extract strictly-better rows (if any), reconstructing ONLY those <= k values.
	strictStart := len(dst)
	if hasStrict {
		for i := range live {
			key := sc.chunkKeys[i]
			wBM := sc.winBM[i][:]
			if rpBitmapPopCount(wBM) == 0 {
				continue
			}
			if live == 1 {
				for b := range cachedLow {
					sc.slicePtrs[b] = topkResolveChunkBM(&sc.sliceBM[b], &v.slices[b], key, &sc.arrScratch)
				}
				cachedLow = 0
			} else {
				for b := range bw {
					sc.slicePtrs[b] = topkResolveChunkBM(&sc.sliceBM[b], &v.slices[b], key, &sc.arrScratch)
				}
			}
			base := uint32(key) << 16
			minU := uint64(v.minVal)
			for w := range 1024 {
				word := readU64LE(wBM, w*8)
				for word != 0 {
					bit := bits.TrailingZeros64(word)
					local := (w << 6) + bit
					byteIdx := local >> 3
					bitMask := byte(1) << uint(local&7)
					var u uint64
					for b := range bw {
						if sb := sc.slicePtrs[b]; sb != nil && (sb[byteIdx]&bitMask) != 0 {
							u |= uint64(1) << uint(b)
						}
					}
					dst = append(dst, BSITopKEntry{
						RowID: base + uint32(local),
						Value: int64(minU + u),
					})
					word &= word - 1
				}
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
			base := uint32(key) << 16
			if earlyStop && bw > 0 {
				if live == 1 {
					for b := range cachedLow {
						sc.slicePtrs[b] = topkResolveChunkBM(&sc.sliceBM[b], &v.slices[b], key, &sc.arrScratch)
					}
					cachedLow = 0
				} else {
					for b := range bw {
						sc.slicePtrs[b] = topkResolveChunkBM(&sc.sliceBM[b], &v.slices[b], key, &sc.arrScratch)
					}
				}
				minU := uint64(v.minVal)
				for w := 0; w < 1024 && rem > 0; w++ {
					word := readU64LE(cBM, w*8)
					for word != 0 && rem > 0 {
						bit := bits.TrailingZeros64(word)
						local := (w << 6) + bit
						byteIdx := local >> 3
						bitMask := byte(1) << uint(local&7)
						var u uint64
						for b := range bw {
							if sb := sc.slicePtrs[b]; sb != nil && (sb[byteIdx]&bitMask) != 0 {
								u |= uint64(1) << uint(b)
							}
						}
						dst = append(dst, BSITopKEntry{
							RowID: base + uint32(local),
							Value: int64(minU + u),
						})
						rem--
						word &= word - 1
					}
				}
			} else {
				for w := 0; w < 1024 && rem > 0; w++ {
					word := readU64LE(cBM, w*8)
					for word != 0 && rem > 0 {
						bit := bits.TrailingZeros64(word)
						dst = append(dst, BSITopKEntry{
							RowID: base + uint32((w<<6)+bit),
							Value: threshVal,
						})
						rem--
						word &= word - 1
					}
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
		} else if desc {
			slices.SortFunc(win, func(a, b BSITopKEntry) int {
				if a.Value != b.Value {
					if a.Value > b.Value {
						return -1
					}
					return 1
				}
				if a.RowID < b.RowID {
					return -1
				}
				if a.RowID > b.RowID {
					return 1
				}
				return 0
			})
		} else {
			slices.SortFunc(win, func(a, b BSITopKEntry) int {
				if a.Value != b.Value {
					if a.Value < b.Value {
						return -1
					}
					return 1
				}
				if a.RowID < b.RowID {
					return -1
				}
				if a.RowID > b.RowID {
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

// --- Zero-Decode COUNT(DISTINCT dict_col) ---

// CountDistinct computes the exact COUNT(DISTINCT col) over non-null rows
// matching optional mask using zero-CRC32C NEON/AVX2 chunk-bitmap pruning.
// No hash table, no strings touched, 0 B/op, 0 allocs/op warm.
// Stops immediately once distinct == Cardinality().
func (v *DictBSIView) CountDistinct(mask *RoaringView, sc *BSITopKScratch) uint64 {
	if v == nil || v.card == 0 || v.bsi.NonNullCount() == 0 {
		return 0
	}
	if sc == nil {
		sc = &BSITopKScratch{}
	}
	card := int(v.card)
	if mask != nil && mask.Count() == 0 {
		return 0
	}
	if card == 1 {
		if mask == nil || CountAnd(v.bsi.EBM(), mask) > 0 {
			return 1
		}
		return 0
	}

	words := (card + 63) >> 6
	if cap(sc.seenBits) < words {
		sc.seenBits = make([]uint64, words)
	}
	seen := sc.seenBits[:words]
	clear(seen)

	bw := v.bsi.BitWidth()
	sc.ensureGrpSlices(bw)
	minID := uint64(v.bsi.MinBound())
	var distinct uint64

	nChunks := v.bsi.ebm.Chunks()
	for ci := range nChunks {
		if distinct == uint64(card) {
			break
		}
		key, eKind, eCard, eCount, eData := v.bsi.ebm.chunkMeta(ci)
		var root []byte
		var rootCnt int
		if mask != nil {
			mBM := resolveChunkBM(&sc.maskBM, mask, key, &sc.arrScratch)
			if mBM == nil {
				continue
			}
			eBM := fillChunkBM(&sc.ebmBM, eKind, eCard, eCount, eData, &sc.arrScratch)
			rootCnt = rpBitmapAndInto(sc.tmpBM[:], eBM, mBM)
			if rootCnt == 0 {
				continue
			}
			root = sc.tmpBM[:]
		} else {
			root = fillChunkBM(&sc.ebmBM, eKind, eCard, eCount, eData, &sc.arrScratch)
			rootCnt = int(eCard)
		}
		for b := range bw {
			sc.grpPtrs[b] = resolveChunkBM(&sc.grpBM[b], &v.bsi.slices[b], key, &sc.arrScratch)
		}
		countDistinctRecurse(root, rootCnt, minID, 0, bw-1, sc.grpPtrs, sc.lvlBM, seen, card, &distinct)
	}
	return distinct
}

func countDistinctRecurse(
	cur []byte,
	curCnt int,
	minID uint64,
	prefix uint64,
	b int,
	slicePtrs [][]byte,
	lvlBM [][8192]byte,
	seen []uint64,
	card int,
	distinct *uint64,
) {
	if curCnt == 0 || *distinct == uint64(card) {
		return
	}
	if b < 0 {
		id := minID + prefix
		if id >= uint64(card) {
			return
		}
		w := int(id >> 6)
		bit := uint64(1) << uint(id&63)
		if (seen[w] & bit) == 0 {
			seen[w] |= bit
			*distinct++
		}
		return
	}
	// If every possible ID in this subtree is already marked seen, prune whole subtree!
	loID := int(minID + prefix)
	hiID := int(minID + prefix + (uint64(1) << uint(b+1)) - 1)
	if hiID >= card {
		hiID = card - 1
	}
	if loID <= hiID && allBitsSeen(seen, loID, hiID) {
		return
	}

	sb := slicePtrs[b]
	if sb == nil {
		countDistinctRecurse(cur, curCnt, minID, prefix, b-1, slicePtrs, lvlBM, seen, card, distinct)
		return
	}
	withB := rpBitmapAndCount(cur, sb)
	zeros := curCnt - withB
	if zeros > 0 {
		next := cur
		if withB > 0 {
			rpBitmapAndNotInto(lvlBM[b][:], cur, sb)
			next = lvlBM[b][:]
		}
		countDistinctRecurse(next, zeros, minID, prefix, b-1, slicePtrs, lvlBM, seen, card, distinct)
	}
	if withB > 0 && *distinct < uint64(card) {
		next := cur
		if zeros > 0 {
			rpBitmapAndInto(lvlBM[b][:], cur, sb)
			next = lvlBM[b][:]
		}
		countDistinctRecurse(next, withB, minID, prefix|(uint64(1)<<uint(b)), b-1, slicePtrs, lvlBM, seen, card, distinct)
	}
}

func allBitsSeen(seen []uint64, lo, hi int) bool {
	wLo := lo >> 6
	wHi := hi >> 6
	if wLo == wHi {
		width := uint(hi - lo + 1)
		var mask uint64
		if width == 64 {
			mask = ^uint64(0)
		} else {
			mask = ((uint64(1) << width) - 1) << uint(lo&63)
		}
		return (seen[wLo] & mask) == mask
	}
	firstMask := ^uint64(0) << uint(lo&63)
	if (seen[wLo] & firstMask) != firstMask {
		return false
	}
	for w := wLo + 1; w < wHi; w++ {
		if seen[w] != ^uint64(0) {
			return false
		}
	}
	lastMask := (^uint64(0)) >> uint(63-(hi&63))
	return (seen[wHi] & lastMask) == lastMask
}

// --- Compound Per-Chunk Fused VBD1 + BSI1 Filters ---

// CompoundDictOp selects a string predicate over a VBD1 column.
type CompoundDictOp uint8

const (
	DictOpEq CompoundDictOp = iota
	DictOpPrefix
	DictOpInSorted
)

// CompoundDictPred specifies one VBD1 string predicate for chunk-fused evaluation.
type CompoundDictPred struct {
	View   *DictBSIView
	Op     CompoundDictOp
	Val    []byte   // Eq / Prefix
	InVals [][]byte // InSorted (must be sorted non-decreasing)
}

// CompoundIntPred specifies one BSI1 inclusive range predicate (use Lo == Hi for Eq).
type CompoundIntPred struct {
	View *BSIView
	Lo   int64
	Hi   int64
}

// evalDictChunkBM intersects curBM with pred on chunk key, returning the new
// popcount (0 means dead chunk -> skip all downstream columns immediately!).
func evalDictChunkBM(curBM *[8192]byte, key uint16, p *CompoundDictPred, sc *BSITopKScratch) int {
	v := p.View
	if v == nil || v.card == 0 || v.bsi.NonNullCount() == 0 {
		return 0
	}
	var loID, hiID int
	switch p.Op {
	case DictOpEq:
		id, ok := v.Lookup(p.Val)
		if !ok {
			return 0
		}
		loID, hiID = id, id
	case DictOpPrefix:
		if len(p.Val) == 0 {
			eBM := resolveChunkBM(&sc.ebmBM, &v.bsi.ebm, key, &sc.arrScratch)
			if eBM == nil {
				return 0
			}
			return rpBitmapAndInto(curBM[:], curBM[:], eBM)
		}
		loID = v.lowerBound(p.Val, 0, int(v.card))
		if loID >= int(v.card) {
			return 0
		}
		lastNonFF := -1
		for i := len(p.Val) - 1; i >= 0; i-- {
			if p.Val[i] < 0xff {
				lastNonFF = i
				break
			}
		}
		hiExcl := int(v.card)
		if lastNonFF >= 0 {
			need := lastNonFF + 1
			var stackBuf [128]byte
			var nextP []byte
			if need <= len(stackBuf) {
				nextP = stackBuf[:need]
			} else {
				if cap(sc.prefixBuf) < need {
					sc.prefixBuf = make([]byte, need)
				}
				nextP = sc.prefixBuf[:need]
			}
			copy(nextP, p.Val[:need])
			nextP[lastNonFF]++
			hiExcl = v.lowerBound(nextP, loID, int(v.card))
		}
		if loID >= hiExcl {
			return 0
		}
		hiID = hiExcl - 1
	case DictOpInSorted:
		ids := sc.dictIDs[:0]
		lo := 0
		card := int(v.card)
		for i, s := range p.InVals {
			if i > 0 && bytes.Equal(s, p.InVals[i-1]) {
				continue
			}
			pos := v.lowerBound(s, lo, card)
			if pos >= card {
				break
			}
			lo = pos
			if bytes.Equal(v.EntryAt(pos), s) {
				ids = append(ids, int64(pos))
				lo = pos + 1
			}
		}
		sc.dictIDs = ids
		if len(ids) == 0 {
			return 0
		}
		if len(ids) == 1 {
			loID, hiID = int(ids[0]), int(ids[0])
		} else {
			return evalBSIInChunkBM(curBM, &v.bsi, key, ids, sc)
		}
	default:
		return 0
	}
	return evalBSIRangeChunkBM(curBM, &v.bsi, key, int64(loID), int64(hiID), sc)
}

func evalBSIRangeChunkBM(curBM *[8192]byte, v *BSIView, key uint16, loVal, hiVal int64, sc *BSITopKScratch) int {
	if v == nil || v.ebm.Count() == 0 || loVal > hiVal || hiVal < v.minVal || loVal > v.maxVal {
		return 0
	}
	eBM := resolveChunkBM(&sc.ebmBM, &v.ebm, key, &sc.arrScratch)
	if eBM == nil {
		return 0
	}
	curCnt := rpBitmapAndInto(curBM[:], curBM[:], eBM)
	if curCnt == 0 {
		return 0
	}
	if loVal <= v.minVal && hiVal >= v.maxVal {
		return curCnt
	}
	loU := uint64(0)
	if loVal > v.minVal {
		loU = uint64(loVal) - uint64(v.minVal)
	}
	hiU := uint64(v.maxVal) - uint64(v.minVal)
	if hiVal < v.maxVal {
		hiU = uint64(hiVal) - uint64(v.minVal)
	}

	bw := v.BitWidth()
	sc.ensureGrpSlices(bw)
	for b := range bw {
		sc.grpPtrs[b] = resolveChunkBM(&sc.grpBM[b], &v.slices[b], key, &sc.arrScratch)
	}
	if loU == hiU {
		for b := bw - 1; b >= 0; b-- {
			sb := sc.grpPtrs[b]
			bitSet := (loU>>uint(b))&1 != 0
			if sb == nil {
				if bitSet {
					return 0
				}
				continue
			}
			if bitSet {
				curCnt = rpBitmapAndInto(curBM[:], curBM[:], sb)
			} else {
				curCnt = rpBitmapAndNotInto(curBM[:], curBM[:], sb)
			}
			if curCnt == 0 {
				return 0
			}
		}
		return curCnt
	}
	// General [loU, hiU] range: (<= hiU) AND (>= loU) directly on 8 KiB bitmaps.
	copy(sc.compBM[:], curBM[:])
	curCnt = filterChunkGE(sc.compBM[:], curCnt, loU, bw, sc.grpPtrs, &sc.tmpBM)
	if curCnt == 0 {
		return 0
	}
	curCnt = filterChunkLE(sc.compBM[:], curCnt, hiU, bw, sc.grpPtrs, &sc.tmpBM)
	if curCnt == 0 {
		return 0
	}
	copy(curBM[:], sc.compBM[:])
	return curCnt
}

func filterChunkGE(cur []byte, curCnt int, loU uint64, bw int, slicePtrs [][]byte, tmp *[8192]byte) int {
	if loU == 0 {
		return curCnt
	}
	var out [8192]byte
	hasOut := false
	for b := bw - 1; b >= 0 && curCnt > 0; b-- {
		sb := slicePtrs[b]
		bitSet := (loU>>uint(b))&1 != 0
		if bitSet {
			if sb == nil {
				curCnt = 0
				break
			}
			curCnt = rpBitmapAndInto(cur, cur, sb)
		} else {
			if sb != nil {
				if rpBitmapAndInto(tmp[:], cur, sb) > 0 {
					rpBitmapOrInto(out[:], out[:], tmp[:])
					hasOut = true
				}
				curCnt = rpBitmapAndNotInto(cur, cur, sb)
			} else {
				// All rows have bit b == 0 (equal to loU at bit b).
				continue
			}
		}
	}
	if curCnt > 0 {
		if hasOut {
			rpBitmapOrInto(cur, cur, out[:])
			return rpBitmapPopCount(cur)
		}
		return curCnt
	}
	if hasOut {
		copy(cur, out[:])
		return rpBitmapPopCount(cur)
	}
	return 0
}

func filterChunkLE(cur []byte, curCnt int, hiU uint64, bw int, slicePtrs [][]byte, tmp *[8192]byte) int {
	maxU := (uint64(1) << uint(bw)) - 1
	if bw == 64 {
		maxU = ^uint64(0)
	}
	if hiU >= maxU {
		return curCnt
	}
	var out [8192]byte
	hasOut := false
	for b := bw - 1; b >= 0 && curCnt > 0; b-- {
		sb := slicePtrs[b]
		bitSet := (hiU>>uint(b))&1 != 0
		if !bitSet {
			if sb == nil {
				continue
			}
			curCnt = rpBitmapAndNotInto(cur, cur, sb)
		} else {
			if sb == nil {
				// All rows have bit b == 0 -> all strictly < hiU!
				rpBitmapOrInto(out[:], out[:], cur)
				hasOut = true
				curCnt = 0
				break
			}
			if rpBitmapAndNotInto(tmp[:], cur, sb) > 0 {
				rpBitmapOrInto(out[:], out[:], tmp[:])
				hasOut = true
			}
			curCnt = rpBitmapAndInto(cur, cur, sb)
		}
	}
	if curCnt > 0 {
		if hasOut {
			rpBitmapOrInto(cur, cur, out[:])
			return rpBitmapPopCount(cur)
		}
		return curCnt
	}
	if hasOut {
		copy(cur, out[:])
		return rpBitmapPopCount(cur)
	}
	return 0
}

func evalBSIInChunkBM(curBM *[8192]byte, v *BSIView, key uint16, ids []int64, sc *BSITopKScratch) int {
	eBM := resolveChunkBM(&sc.ebmBM, &v.ebm, key, &sc.arrScratch)
	if eBM == nil {
		return 0
	}
	if rpBitmapAndInto(curBM[:], curBM[:], eBM) == 0 {
		return 0
	}
	bw := v.BitWidth()
	minBound := v.MinBound()
	maxBound := v.MaxBound()
	minU := uint64(minBound)
	keys := sc.dictKeys[:0]
	for _, id := range ids {
		if id < minBound || id > maxBound {
			continue
		}
		keys = append(keys, uint64(id)-minU)
	}
	sc.dictKeys = keys
	if len(keys) == 0 {
		return 0
	}
	sc.ensureGrpSlices(bw)
	for b := range bw {
		sc.grpPtrs[b] = resolveChunkBM(&sc.grpBM[b], &v.slices[b], key, &sc.arrScratch)
	}
	clear(sc.compOut[:])
	hasAny := false
	inChunkBMRecurse(keys, curBM[:], bw-1, sc.grpPtrs, sc.lvlBM, &sc.compOut, &hasAny)
	if !hasAny {
		return 0
	}
	cnt := rpBitmapPopCount(sc.compOut[:])
	if cnt > 0 {
		copy(curBM[:], sc.compOut[:])
	}
	return cnt
}

// CompoundCountSum evaluates all dictPreds + intPreds fused per 8 KiB chunk
// (early-exiting dead chunks before touching downstream columns or agg slices)
// and computes exact (matchCount, sum, sumNonNull, sumOK) at 0 B/0 allocs warm.
func CompoundCountSum(
	dictPreds []CompoundDictPred,
	intPreds []CompoundIntPred,
	agg *BSIView,
	sc *BSITopKScratch,
) (matchCount uint64, sum int64, sumNonNull, sumOK bool) {
	if sc == nil {
		sc = &BSITopKScratch{}
	}
	for i := range dictPreds {
		if dictPreds[i].View == nil {
			return 0, 0, false, true
		}
	}
	for i := range intPreds {
		if intPreds[i].View == nil {
			return 0, 0, false, true
		}
	}
	// Pick driver EBM from the first predicate (or agg).
	var driver *RoaringView
	if len(dictPreds) > 0 {
		driver = dictPreds[0].View.bsi.EBM()
	} else if len(intPreds) > 0 {
		driver = intPreds[0].View.EBM()
	} else if agg != nil {
		driver = agg.EBM()
	} else {
		return 0, 0, false, true
	}
	if driver.Count() == 0 {
		return 0, 0, false, true
	}
	sumOK = true
	nChunks := driver.Chunks()
	var aggEBM []byte
	var aggBW int
	var aggMin int64
	if agg != nil && agg.ebm.Count() > 0 {
		aggBW = agg.BitWidth()
		aggMin = agg.MinBound()
		sc.ensureSlices(aggBW)
	}

	var accHi int64
	var accLo uint64
	for ci := range nChunks {
		key, dKind, dCard, dCount, dData := driver.chunkMeta(ci)
		bm := fillChunkBM(&sc.candBM, dKind, dCard, dCount, dData, &sc.arrScratch)
		copy(sc.candBM[:], bm)
		cnt := int(dCard)

		for i := range dictPreds {
			cnt = evalDictChunkBM(&sc.candBM, key, &dictPreds[i], sc)
			if cnt == 0 {
				break
			}
		}
		if cnt == 0 {
			continue
		}
		for i := range intPreds {
			cnt = evalBSIRangeChunkBM(&sc.candBM, intPreds[i].View, key, intPreds[i].Lo, intPreds[i].Hi, sc)
			if cnt == 0 {
				break
			}
		}
		if cnt == 0 {
			continue
		}
		matchCount += uint64(cnt)
		if agg != nil && aggBW >= 0 && agg.ebm.Count() > 0 {
			aggEBM = resolveChunkBM(&sc.ebmBM, &agg.ebm, key, &sc.arrScratch)
			if aggEBM != nil {
				for b := range aggBW {
					sc.slicePtrs[b] = resolveChunkBM(&sc.sliceBM[b], &agg.slices[b], key, &sc.arrScratch)
				}
				cHi, cLo, cnn, cok := sumChunkBM128Raw(sc.candBM[:], aggEBM, aggMin, sc.slicePtrs)
				if !cok {
					sumOK = false
				} else if cnn {
					sumNonNull = true
					// Exact 128-bit accumulation across chunks to avoid false intermediate overflow.
					newLo, carry := bits.Add64(accLo, cLo, 0)
					accLo = newLo
					accHi += cHi + int64(carry)
				}
			}
		}
	}
	if sumOK && sumNonNull {
		s := int64(accLo)
		if accHi != s>>63 {
			return matchCount, 0, true, false
		}
		sum = s
	}
	return matchCount, sum, sumNonNull, sumOK
}

// CompoundCountDistinct fuses dictPreds + intPreds per 8 KiB chunk and counts
// distinct non-null values in target with zero hash table and zero allocs warm.
func CompoundCountDistinct(
	dictPreds []CompoundDictPred,
	intPreds []CompoundIntPred,
	target *DictBSIView,
	sc *BSITopKScratch,
) uint64 {
	if target == nil || target.card == 0 || target.bsi.NonNullCount() == 0 {
		return 0
	}
	if sc == nil {
		sc = &BSITopKScratch{}
	}
	card := int(target.card)
	words := (card + 63) >> 6
	if cap(sc.seenBits) < words {
		sc.seenBits = make([]uint64, words)
	}
	seen := sc.seenBits[:words]
	clear(seen)

	driver := target.bsi.EBM()
	bw := target.bsi.BitWidth()
	sc.ensureSlices(bw)
	minID := uint64(target.bsi.MinBound())
	var distinct uint64

	nChunks := driver.Chunks()
	for ci := range nChunks {
		if distinct == uint64(card) {
			break
		}
		key, dKind, dCard, dCount, dData := driver.chunkMeta(ci)
		bm := fillChunkBM(&sc.candBM, dKind, dCard, dCount, dData, &sc.arrScratch)
		copy(sc.candBM[:], bm)
		cnt := int(dCard)

		for i := range dictPreds {
			cnt = evalDictChunkBM(&sc.candBM, key, &dictPreds[i], sc)
			if cnt == 0 {
				break
			}
		}
		if cnt == 0 {
			continue
		}
		for i := range intPreds {
			cnt = evalBSIRangeChunkBM(&sc.candBM, intPreds[i].View, key, intPreds[i].Lo, intPreds[i].Hi, sc)
			if cnt == 0 {
				break
			}
		}
		if cnt == 0 {
			continue
		}
		// Materialize target slices only for surviving chunks.
		sc.ensureGrpSlices(bw)
		for b := range bw {
			sc.grpPtrs[b] = resolveChunkBM(&sc.grpBM[b], &target.bsi.slices[b], key, &sc.arrScratch)
		}
		countDistinctRecurse(sc.candBM[:], cnt, minID, 0, bw-1, sc.grpPtrs, sc.lvlBM, seen, card, &distinct)
	}
	return distinct
}
