package storeio

import (
	"math"
	"math/bits"
)

// --- Compressed-Domain Filters (zero row decoding, 0 allocs warm) ---

func (v *BSIView) activeMask(mask *RoaringView, sc *BSIScratch) (*RoaringView, error) {
	if mask == nil {
		return &v.ebm, nil
	}
	return sc.applyVRP1Op(&sc.curBuf, &sc.vCur, &v.ebm, mask, vrpOpAnd)
}

// EqInto returns a VRP1 bitmap of rows in active matching value == target.
func (v *BSIView) EqInto(dst []byte, target int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	if v.ebm.Count() == 0 || target < v.minVal || target > v.maxVal {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	active, err := v.activeMask(mask, sc)
	if err != nil {
		return dst, err
	}
	if active.Count() == 0 || v.bitWidth == 0 {
		return append(dst, active.Raw()...), nil
	}
	u := uint64(target) - uint64(v.minVal)
	cur := active
	useEq := true
	for b := int(v.bitWidth) - 1; b >= 0; b-- {
		op := vrpOpAndNot
		if (u>>uint(b))&1 != 0 {
			op = vrpOpAnd
		}
		if useEq {
			cur, err = sc.applyVRP1Op(&sc.eqBuf, &sc.vEq, cur, &v.slices[b], op)
		} else {
			cur, err = sc.applyVRP1Op(&sc.gtBuf, &sc.vGt, cur, &v.slices[b], op)
		}
		if err != nil {
			return dst, err
		}
		if cur.Count() == 0 {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		useEq = !useEq
	}
	return append(dst, cur.Raw()...), nil
}

// gtOrGEInto computes rows in active with value > bound (or >= when inclusive).
func (v *BSIView) gtOrGEInto(dst []byte, active *RoaringView, u uint64, inclusive bool, sc *BSIScratch) ([]byte, error) {
	if active.Count() == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	span := uint64(v.maxVal) - uint64(v.minVal)
	if u == 0 && inclusive {
		return append(dst, active.Raw()...), nil
	}
	if u == span && !inclusive {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	eq := active
	sc.gtBuf = finalizeVRP1(sc.gtBuf[:0], 0, 0, nil, nil)
	if err := openVRP1TrustedInto(sc.gtBuf, &sc.vGt); err != nil {
		return dst, err
	}
	gt := &sc.vGt
	var err error
	for b := int(v.bitWidth) - 1; b >= 0 && eq.Count() > 0; b-- {
		bit := (u>>uint(b))&1 != 0
		sc.tmpBuf, err = AndInto(sc.tmpBuf[:0], eq, &v.slices[b], &sc.rp)
		if err != nil {
			return dst, err
		}
		if bit {
			if sc.eqBuf, err = setTrustedVRP1(sc.eqBuf, &sc.vEq, sc.tmpBuf); err != nil {
				return dst, err
			}
			eq = &sc.vEq
			continue
		}
		// bit == 0: gt = gt ∪ (eq ∩ S_b), then eq = eq \ S_b.
		if err = openVRP1TrustedInto(sc.tmpBuf, &sc.vTmp); err != nil {
			return dst, err
		}
		if sc.vTmp.Count() > 0 {
			src := sc.tmpBuf
			if gt.Count() > 0 {
				if sc.nextBuf, err = OrInto(sc.nextBuf[:0], gt, &sc.vTmp, &sc.rp); err != nil {
					return dst, err
				}
				src = sc.nextBuf
			}
			if sc.gtBuf, err = setTrustedVRP1(sc.gtBuf, &sc.vGt, src); err != nil {
				return dst, err
			}
			gt = &sc.vGt
		}
		if sc.tmpBuf, err = AndNotInto(sc.tmpBuf[:0], eq, &v.slices[b], &sc.rp); err != nil {
			return dst, err
		}
		if sc.eqBuf, err = setTrustedVRP1(sc.eqBuf, &sc.vEq, sc.tmpBuf); err != nil {
			return dst, err
		}
		eq = &sc.vEq
	}
	if inclusive && eq.Count() > 0 {
		if gt.Count() == 0 {
			return append(dst, eq.Raw()...), nil
		}
		return OrInto(dst, gt, eq, &sc.rp)
	}
	return append(dst, gt.Raw()...), nil
}

func (v *BSIView) cmpInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch, inclusive, invert bool) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	emptyMatch := (inclusive && bound > v.maxVal) || (!inclusive && bound >= v.maxVal)
	fullMatch := (inclusive && bound <= v.minVal) || (!inclusive && bound < v.minVal)
	if v.ebm.Count() == 0 || (emptyMatch && !invert) || (fullMatch && invert) {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	active, err := v.activeMask(mask, sc)
	if err != nil {
		return dst, err
	}
	if (fullMatch && !invert) || (emptyMatch && invert) {
		return append(dst, active.Raw()...), nil
	}
	u := uint64(bound) - uint64(v.minVal)
	if !invert {
		return v.gtOrGEInto(dst, active, u, inclusive, sc)
	}
	sc.ppA, err = v.gtOrGEInto(sc.ppA[:0], active, u, inclusive, sc)
	if err != nil {
		return dst, err
	}
	if err := openVRP1TrustedInto(sc.ppA, &sc.vA); err != nil {
		return dst, err
	}
	return AndNotInto(dst, active, &sc.vA, &sc.rp)
}

// GTInto returns rows matching value > bound.
func (v *BSIView) GTInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	return v.cmpInto(dst, bound, mask, sc, false, false)
}

// GEInto returns rows matching value >= bound.
func (v *BSIView) GEInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	return v.cmpInto(dst, bound, mask, sc, true, false)
}

// LTInto returns rows matching value < bound.
func (v *BSIView) LTInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	return v.cmpInto(dst, bound, mask, sc, true, true)
}

// LEInto returns rows matching value <= bound.
func (v *BSIView) LEInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	return v.cmpInto(dst, bound, mask, sc, false, true)
}

// BetweenInto returns rows matching lo <= value <= hi (with independent
// inclusive/exclusive flags). Uses a zero-CRC32C NEON/AVX2 8 KiB chunk-bitmap
// pass (single finalizeVRP1 CRC32C on the returned bitmap) for massive speedups
// over multi-slice VRP1 ping-pong, at 0 B/op, 0 allocs/op warm.
func (v *BSIView) BetweenInto(dst []byte, lo, hi int64, loIncl, hiIncl bool, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	if v.ebm.Count() == 0 || lo > hi || (lo == hi && (!loIncl || !hiIncl)) {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if lo == hi {
		return v.EqInto(dst, lo, mask, sc)
	}
	if (loIncl && lo > v.maxVal) || (!loIncl && lo >= v.maxVal) ||
		(hiIncl && hi < v.minVal) || (!hiIncl && hi <= v.minVal) {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}

	// Normalize bounds to inclusive unsigned offsets [loU, hiU] within [0, maxVal-minVal].
	loU := uint64(0)
	hasLo := false
	if loIncl {
		if lo > v.minVal {
			loU = uint64(lo) - uint64(v.minVal)
			hasLo = true
		}
	} else if lo >= v.minVal {
		if lo == math.MaxInt64 {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		loU = uint64(lo+1) - uint64(v.minVal)
		hasLo = true
	}
	hiU := uint64(v.maxVal) - uint64(v.minVal)
	hasHi := false
	if hiIncl {
		if hi < v.maxVal {
			hiU = uint64(hi) - uint64(v.minVal)
			hasHi = true
		}
	} else if hi <= v.maxVal {
		if hi == math.MinInt64 {
			return finalizeVRP1(dst, 0, 0, nil, nil), nil
		}
		hiU = uint64(hi-1) - uint64(v.minVal)
		hasHi = true
	}
	if loU > hiU {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if !hasLo && !hasHi {
		active, err := v.activeMask(mask, sc)
		if err != nil {
			return dst, err
		}
		return append(dst, active.Raw()...), nil
	}
	if loU == hiU {
		return v.EqInto(dst, int64(uint64(v.minVal)+loU), mask, sc)
	}

	// Chunk-by-chunk zero-CRC32C NEON/AVX2 8 KiB bitmap evaluation.
	bw := int(v.bitWidth)
	rp := &sc.rp
	rp.beginVRP1()
	var chunks uint32
	var total uint64

	for ci := range v.ebm.Chunks() {
		key, cnt := loadMaskedChunkBM(&sc.bmCand, &sc.bmEBM, &sc.bmMask, &v.ebm, ci, mask, &rp.arrBuf)
		if cnt == 0 {
			continue
		}

		// Filter >= loU and <= hiU directly on 8 KiB bitmaps (zero CRC32C, zero EF16 re-encode!).
		getSlice := func(b int) []byte { return resolveChunkBM(&sc.bmSlice, &v.slices[b], key, &rp.arrBuf) }
		if hasLo {
			cnt = bsiFilterChunkRange(sc.bmCand[:], cnt, loU, bw, true, getSlice, &sc.bmTmp)
			if cnt == 0 {
				continue
			}
		}
		if hasHi {
			cnt = bsiFilterChunkRange(sc.bmCand[:], cnt, hiU, bw, false, getSlice, &sc.bmTmp)
			if cnt == 0 {
				continue
			}
		}
		rp.emitOptimalFromBitmap(key, sc.bmCand[:], cnt)
		chunks++
		total += uint64(cnt)
	}
	return finalizeVRP1(dst, chunks, total, rp.dirBuf, rp.payloadBuf), nil
}

// --- Zero-Decode Analytical Aggregations (pure NEON/AVX2 CountAnd!) ---

// Count returns the number of non-null rows matching mask (or all non-null if nil).
func (v *BSIView) Count(mask *RoaringView) uint64 {
	if mask == nil {
		return v.ebm.Count()
	}
	return CountAnd(&v.ebm, mask)
}

func bsiCombineSum128(minVal int64, cnt, addHi, addLo uint64) (resHi int64, resLo uint64, ok bool) {
	var baseHi int64
	var baseLo uint64
	if minVal >= 0 {
		hi, lo := bits.Mul64(uint64(minVal), cnt)
		if hi > math.MaxInt64 {
			return 0, 0, false
		}
		baseHi, baseLo = int64(hi), lo
	} else {
		hi, lo := bits.Mul64(uint64(-minVal), cnt)
		negLo := ^lo + 1
		var carry uint64
		if negLo == 0 {
			carry = 1
		}
		baseHi, baseLo = int64(^hi+carry), negLo
	}
	resLo, carry := bits.Add64(baseLo, addLo, 0)
	return baseHi + int64(addHi+carry), resLo, true
}

func bsiAccumBitWeight(addHi, addLo *uint64, c uint64, b int) {
	if c == 0 {
		return
	}
	sh := uint(b)
	var hi, carry uint64
	if sh > 0 {
		hi = c >> (64 - sh)
	}
	*addLo, carry = bits.Add64(*addLo, c<<sh, 0)
	*addHi += hi + carry
}

// Sum returns the exact SQL SUM over non-null rows matching mask with ZERO row
// decoding.
func (v *BSIView) Sum(mask *RoaringView, sc *BSIScratch) (sum int64, nonNull, ok bool, err error) {
	if v.ebm.Count() == 0 {
		return 0, false, true, nil
	}
	active := &v.ebm
	if mask != nil {
		if sc == nil {
			sc = &BSIScratch{}
		}
		if active, err = v.activeMask(mask, sc); err != nil {
			return 0, false, false, err
		}
	}
	cnt := active.Count()
	if cnt == 0 {
		return 0, false, true, nil
	}
	var addHi, addLo uint64
	for b := range int(v.bitWidth) {
		bsiAccumBitWeight(&addHi, &addLo, CountAnd(active, &v.slices[b]), b)
	}
	resHi, resLo, good := bsiCombineSum128(v.minVal, cnt, addHi, addLo)
	if !good {
		return 0, true, false, nil
	}
	res := int64(resLo)
	if resHi != res>>63 {
		return 0, true, false, nil
	}
	return res, true, true, nil
}

func (v *BSIView) extrema(mask *RoaringView, sc *BSIScratch, isMax bool) (val int64, nonNull bool, err error) {
	if v.ebm.Count() == 0 {
		return 0, false, nil
	}
	if sc == nil {
		sc = &BSIScratch{}
	}
	cur, err := v.activeMask(mask, sc)
	if err != nil {
		return 0, false, err
	}
	if cur.Count() == 0 {
		return 0, false, nil
	}
	if v.bitWidth == 0 {
		return v.minVal, true, nil
	}
	var u uint64
	useA := true
	for b := int(v.bitWidth) - 1; b >= 0; b-- {
		curCnt := cur.Count()
		withB := CountAnd(cur, &v.slices[b])
		takeOne := (isMax && withB > 0) || (!isMax && withB == curCnt)
		if takeOne {
			u |= uint64(1) << uint(b)
		}
		if curCnt > 1 && withB > 0 && withB < curCnt {
			op := vrpOpAndNot
			if isMax {
				op = vrpOpAnd
			}
			if cur, err = sc.pingPong(useA, cur, &v.slices[b], op); err != nil {
				return 0, false, err
			}
			useA = !useA
		}
	}
	return int64(uint64(v.minVal) + u), true, nil
}

// Min returns the exact SQL MIN over non-null rows matching mask.
func (v *BSIView) Min(mask *RoaringView, sc *BSIScratch) (int64, bool, error) {
	return v.extrema(mask, sc, false)
}

// Max returns the exact SQL MAX over non-null rows matching mask.
func (v *BSIView) Max(mask *RoaringView, sc *BSIScratch) (int64, bool, error) {
	return v.extrema(mask, sc, true)
}
