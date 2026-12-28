package storeio

import (
	"bytes"
	"math/bits"
)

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
