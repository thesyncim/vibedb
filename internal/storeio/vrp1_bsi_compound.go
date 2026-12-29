package storeio

import (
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

	seen := sc.prepSeenBits(card)
	bw := v.bsi.BitWidth()
	sc.ensureGrpSlices(bw)
	minID := uint64(v.bsi.MinBound())
	var distinct uint64

	for ci := range v.bsi.ebm.Chunks() {
		if distinct == uint64(card) {
			break
		}
		key, root, rootCnt := loadRootChunkBM(&sc.ebmBM, &sc.maskBM, &v.bsi.ebm, ci, mask, &sc.arrScratch)
		if rootCnt == 0 {
			continue
		}
		resolveSliceBMs(sc.grpPtrs, sc.grpBM, v.bsi.slices, key, &sc.arrScratch)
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
		var hiExcl int
		loID, hiExcl = v.prefixRange(p.Val, &sc.prefixBuf)
		if loID >= hiExcl {
			return 0
		}
		hiID = hiExcl - 1
	case DictOpInSorted:
		ids := v.matchSortedInIDs(p.InVals, sc.dictIDs)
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
	resolveSliceBMs(sc.grpPtrs, sc.grpBM, v.slices, key, &sc.arrScratch)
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
	curCnt = bsiFilterChunkRange(sc.compBM[:], curCnt, loU, bw, true, func(b int) []byte { return sc.grpPtrs[b] }, &sc.tmpBM)
	if curCnt == 0 {
		return 0
	}
	curCnt = bsiFilterChunkRange(sc.compBM[:], curCnt, hiU, bw, false, func(b int) []byte { return sc.grpPtrs[b] }, &sc.tmpBM)
	if curCnt == 0 {
		return 0
	}
	copy(curBM[:], sc.compBM[:])
	return curCnt
}

func bsiFinalizeRangeBM(cur, out []byte, curCnt int, hasOut bool) int {
	if curCnt > 0 {
		if hasOut {
			rpBitmapOrInto(cur, cur, out)
			return rpBitmapPopCount(cur)
		}
		return curCnt
	}
	if hasOut {
		copy(cur, out)
		return rpBitmapPopCount(cur)
	}
	return 0
}

func bsiFilterChunkRange(cur []byte, curCnt int, bound uint64, bw int, isGE bool, getSlice func(int) []byte, tmp *[8192]byte) int {
	if isGE && bound == 0 {
		return curCnt
	}
	if !isGE && (bw == 64 && bound == ^uint64(0) || bw < 64 && bound >= (uint64(1)<<uint(bw))-1) {
		return curCnt
	}
	var out [8192]byte
	hasOut := false
	for b := bw - 1; b >= 0 && curCnt > 0; b-- {
		sb := getSlice(b)
		bitSet := (bound>>uint(b))&1 != 0
		if isGE {
			if bitSet {
				if sb == nil {
					curCnt = 0
					break
				}
				curCnt = rpBitmapAndInto(cur, cur, sb)
			} else if sb != nil {
				if rpBitmapAndInto(tmp[:], cur, sb) > 0 {
					rpBitmapOrInto(out[:], out[:], tmp[:])
					hasOut = true
				}
				curCnt = rpBitmapAndNotInto(cur, cur, sb)
			}
		} else {
			if !bitSet {
				if sb != nil {
					curCnt = rpBitmapAndNotInto(cur, cur, sb)
				}
			} else if sb == nil {
				rpBitmapOrInto(out[:], out[:], cur)
				hasOut = true
				curCnt = 0
				break
			} else {
				if rpBitmapAndNotInto(tmp[:], cur, sb) > 0 {
					rpBitmapOrInto(out[:], out[:], tmp[:])
					hasOut = true
				}
				curCnt = rpBitmapAndInto(cur, cur, sb)
			}
		}
	}
	return bsiFinalizeRangeBM(cur, out[:], curCnt, hasOut)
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
	keys := appendMappedInKeys(sc.dictKeys, ids, v.MinBound(), v.MaxBound(), false)
	sc.dictKeys = keys
	if len(keys) == 0 {
		return 0
	}
	sc.ensureGrpSlices(bw)
	resolveSliceBMs(sc.grpPtrs, sc.grpBM, v.slices, key, &sc.arrScratch)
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

func evalCompoundChunk(cand *[8192]byte, key uint16, dictPreds []CompoundDictPred, intPreds []CompoundIntPred, cnt int, sc *BSITopKScratch) int {
	for i := range dictPreds {
		cnt = evalDictChunkBM(cand, key, &dictPreds[i], sc)
		if cnt == 0 {
			return 0
		}
	}
	for i := range intPreds {
		cnt = evalBSIRangeChunkBM(cand, intPreds[i].View, key, intPreds[i].Lo, intPreds[i].Hi, sc)
		if cnt == 0 {
			return 0
		}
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
	var driver *RoaringView
	switch {
	case len(dictPreds) > 0:
		driver = dictPreds[0].View.bsi.EBM()
	case len(intPreds) > 0:
		driver = intPreds[0].View.EBM()
	case agg != nil:
		driver = agg.EBM()
	default:
		return 0, 0, false, true
	}
	if driver.Count() == 0 {
		return 0, 0, false, true
	}
	sumOK = true
	var aggMin int64
	if agg != nil && agg.ebm.Count() > 0 {
		aggMin = agg.MinBound()
		sc.ensureSlices(agg.BitWidth())
	}
	var accHi int64
	var accLo uint64
	for ci := range driver.Chunks() {
		key, cnt := loadMaskedChunkBM(&sc.candBM, &sc.ebmBM, &sc.maskBM, driver, ci, nil, &sc.arrScratch)
		cnt = evalCompoundChunk(&sc.candBM, key, dictPreds, intPreds, cnt, sc)
		if cnt == 0 {
			continue
		}
		matchCount += uint64(cnt)
		if agg != nil && agg.ebm.Count() > 0 {
			aggEBM := resolveChunkBM(&sc.ebmBM, &agg.ebm, key, &sc.arrScratch)
			if aggEBM != nil {
				resolveSliceBMs(sc.slicePtrs, sc.sliceBM, agg.slices, key, &sc.arrScratch)
				cHi, cLo, cnn, cok := sumChunkBM128Raw(sc.candBM[:], aggEBM, aggMin, sc.slicePtrs)
				if !cok {
					sumOK = false
				} else if cnn {
					sumNonNull = true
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
	seen := sc.prepSeenBits(card)
	driver := target.bsi.EBM()
	bw := target.bsi.BitWidth()
	sc.ensureGrpSlices(bw)
	minID := uint64(target.bsi.MinBound())
	var distinct uint64
	for ci := range driver.Chunks() {
		if distinct == uint64(card) {
			break
		}
		key, cnt := loadMaskedChunkBM(&sc.candBM, &sc.ebmBM, &sc.maskBM, driver, ci, nil, &sc.arrScratch)
		cnt = evalCompoundChunk(&sc.candBM, key, dictPreds, intPreds, cnt, sc)
		if cnt == 0 {
			continue
		}
		resolveSliceBMs(sc.grpPtrs, sc.grpBM, target.bsi.slices, key, &sc.arrScratch)
		countDistinctRecurse(sc.candBM[:], cnt, minID, 0, bw-1, sc.grpPtrs, sc.lvlBM, seen, card, &distinct)
	}
	return distinct
}
