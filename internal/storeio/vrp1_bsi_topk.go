package storeio

import (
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
