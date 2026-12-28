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
	if mask.Count() == 0 || v.ebm.Count() == 0 {
		var err error
		sc.curBuf, err = AndInto(sc.curBuf[:0], &v.ebm, mask, &sc.rp)
		if err != nil {
			return nil, err
		}
		if err := openVRP1TrustedInto(sc.curBuf, &sc.vCur); err != nil {
			return nil, err
		}
		return &sc.vCur, nil
	}
	var err error
	sc.curBuf, err = AndInto(sc.curBuf[:0], &v.ebm, mask, &sc.rp)
	if err != nil {
		return nil, err
	}
	if err := openVRP1TrustedInto(sc.curBuf, &sc.vCur); err != nil {
		return nil, err
	}
	return &sc.vCur, nil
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
		set := (u>>uint(b))&1 != 0
		var nextBuf []byte
		var nextV *RoaringView
		if useEq {
			nextBuf = sc.eqBuf[:0]
			nextV = &sc.vEq
		} else {
			nextBuf = sc.gtBuf[:0]
			nextV = &sc.vGt
		}
		if set {
			nextBuf, err = AndInto(nextBuf, cur, &v.slices[b], &sc.rp)
		} else {
			nextBuf, err = AndNotInto(nextBuf, cur, &v.slices[b], &sc.rp)
		}
		if err != nil {
			return dst, err
		}
		if err := openVRP1TrustedInto(nextBuf, nextV); err != nil {
			return dst, err
		}
		if useEq {
			sc.eqBuf = nextBuf
		} else {
			sc.gtBuf = nextBuf
		}
		cur = nextV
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
	// Start eq = active, gt = empty.
	eq := active
	sc.gtBuf = finalizeVRP1(sc.gtBuf[:0], 0, 0, nil, nil)
	if err := openVRP1TrustedInto(sc.gtBuf, &sc.vGt); err != nil {
		return dst, err
	}
	gt := &sc.vGt
	var err error
	for b := int(v.bitWidth) - 1; b >= 0; b-- {
		bit := (u>>uint(b))&1 != 0
		if bit {
			sc.tmpBuf, err = AndInto(sc.tmpBuf[:0], eq, &v.slices[b], &sc.rp)
			if err != nil {
				return dst, err
			}
			if err := openVRP1TrustedInto(sc.tmpBuf, &sc.vTmp); err != nil {
				return dst, err
			}
			sc.eqBuf = append(sc.eqBuf[:0], sc.tmpBuf...)
			if err := openVRP1TrustedInto(sc.eqBuf, &sc.vEq); err != nil {
				return dst, err
			}
			eq = &sc.vEq
		} else {
			// gt = gt ∪ (eq ∩ S_b)
			sc.tmpBuf, err = AndInto(sc.tmpBuf[:0], eq, &v.slices[b], &sc.rp)
			if err != nil {
				return dst, err
			}
			if err := openVRP1TrustedInto(sc.tmpBuf, &sc.vTmp); err != nil {
				return dst, err
			}
			if sc.vTmp.Count() > 0 {
				if gt.Count() == 0 {
					sc.gtBuf = append(sc.gtBuf[:0], sc.tmpBuf...)
				} else {
					sc.nextBuf, err = OrInto(sc.nextBuf[:0], gt, &sc.vTmp, &sc.rp)
					if err != nil {
						return dst, err
					}
					sc.gtBuf = append(sc.gtBuf[:0], sc.nextBuf...)
				}
				if err := openVRP1TrustedInto(sc.gtBuf, &sc.vGt); err != nil {
					return dst, err
				}
				gt = &sc.vGt
			}
			// eq = eq \ S_b
			sc.tmpBuf, err = AndNotInto(sc.tmpBuf[:0], eq, &v.slices[b], &sc.rp)
			if err != nil {
				return dst, err
			}
			sc.eqBuf = append(sc.eqBuf[:0], sc.tmpBuf...)
			if err := openVRP1TrustedInto(sc.eqBuf, &sc.vEq); err != nil {
				return dst, err
			}
			eq = &sc.vEq
		}
		if eq.Count() == 0 {
			break
		}
	}
	if inclusive && eq.Count() > 0 {
		if gt.Count() == 0 {
			return append(dst, eq.Raw()...), nil
		}
		return OrInto(dst, gt, eq, &sc.rp)
	}
	return append(dst, gt.Raw()...), nil
}

// GTInto returns rows matching value > bound.
func (v *BSIView) GTInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	if v.ebm.Count() == 0 || bound >= v.maxVal {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	active, err := v.activeMask(mask, sc)
	if err != nil {
		return dst, err
	}
	if bound < v.minVal {
		return append(dst, active.Raw()...), nil
	}
	return v.gtOrGEInto(dst, active, uint64(bound)-uint64(v.minVal), false, sc)
}

// GEInto returns rows matching value >= bound.
func (v *BSIView) GEInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	if v.ebm.Count() == 0 || bound > v.maxVal {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	active, err := v.activeMask(mask, sc)
	if err != nil {
		return dst, err
	}
	if bound <= v.minVal {
		return append(dst, active.Raw()...), nil
	}
	return v.gtOrGEInto(dst, active, uint64(bound)-uint64(v.minVal), true, sc)
}

// LTInto returns rows matching value < bound.
func (v *BSIView) LTInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	if v.ebm.Count() == 0 || bound <= v.minVal {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	active, err := v.activeMask(mask, sc)
	if err != nil {
		return dst, err
	}
	if bound > v.maxVal {
		return append(dst, active.Raw()...), nil
	}
	var err2 error
	sc.ppA, err2 = v.gtOrGEInto(sc.ppA[:0], active, uint64(bound)-uint64(v.minVal), true, sc)
	if err2 != nil {
		return dst, err2
	}
	if err2 := openVRP1TrustedInto(sc.ppA, &sc.vA); err2 != nil {
		return dst, err2
	}
	return AndNotInto(dst, active, &sc.vA, &sc.rp)
}

// LEInto returns rows matching value <= bound.
func (v *BSIView) LEInto(dst []byte, bound int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	if v.ebm.Count() == 0 || bound < v.minVal {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	active, err := v.activeMask(mask, sc)
	if err != nil {
		return dst, err
	}
	if bound >= v.maxVal {
		return append(dst, active.Raw()...), nil
	}
	var err2 error
	sc.ppA, err2 = v.gtOrGEInto(sc.ppA[:0], active, uint64(bound)-uint64(v.minVal), false, sc)
	if err2 != nil {
		return dst, err2
	}
	if err2 := openVRP1TrustedInto(sc.ppA, &sc.vA); err2 != nil {
		return dst, err2
	}
	return AndNotInto(dst, active, &sc.vA, &sc.rp)
}

// BetweenInto returns rows matching lo <= value <= hi (or exclusive bounds).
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
	rp.ensureBuilder()
	rp.dirBuf = rp.dirBuf[:0]
	rp.payloadBuf = rp.payloadBuf[:0]
	var chunks uint32
	var total uint64

	nChunks := v.ebm.Chunks()
	for ci := range nChunks {
		key, eKind, eCard, eCount, eData := v.ebm.chunkMeta(ci)
		var cnt int
		if mask != nil {
			mBM := resolveChunkBM(&sc.bmMask, mask, key, &rp.arrBuf)
			if mBM == nil {
				continue
			}
			eBM := fillChunkBM(&sc.bmEBM, eKind, eCard, eCount, eData, &rp.arrBuf)
			cnt = rpBitmapAndInto(sc.bmCand[:], eBM, mBM)
			if cnt == 0 {
				continue
			}
		} else {
			bm := fillChunkBM(&sc.bmEBM, eKind, eCard, eCount, eData, &rp.arrBuf)
			copy(sc.bmCand[:], bm)
			cnt = int(eCard)
		}

		// Filter >= loU and <= hiU directly on 8 KiB bitmaps (zero CRC32C, zero EF16 re-encode!).
		if hasLo {
			cnt = v.bsiChunkFilterGE(sc.bmCand[:], cnt, key, loU, bw, &sc.bmSlice, &sc.bmTmp, &rp.arrBuf)
			if cnt == 0 {
				continue
			}
		}
		if hasHi {
			cnt = v.bsiChunkFilterLE(sc.bmCand[:], cnt, key, hiU, bw, &sc.bmSlice, &sc.bmTmp, &rp.arrBuf)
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

func (v *BSIView) bsiChunkFilterGE(cur []byte, curCnt int, key uint16, loU uint64, bw int, sBuf, tmp *[8192]byte, arrScratch *[]uint16) int {
	if loU == 0 {
		return curCnt
	}
	var out [8192]byte
	hasOut := false
	for b := bw - 1; b >= 0 && curCnt > 0; b-- {
		sb := resolveChunkBM(sBuf, &v.slices[b], key, arrScratch)
		if (loU>>uint(b))&1 != 0 {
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

func (v *BSIView) bsiChunkFilterLE(cur []byte, curCnt int, key uint16, hiU uint64, bw int, sBuf, tmp *[8192]byte, arrScratch *[]uint16) int {
	var out [8192]byte
	hasOut := false
	for b := bw - 1; b >= 0 && curCnt > 0; b-- {
		sb := resolveChunkBM(sBuf, &v.slices[b], key, arrScratch)
		if (hiU>>uint(b))&1 == 0 {
			if sb == nil {
				continue
			}
			curCnt = rpBitmapAndNotInto(cur, cur, sb)
		} else {
			if sb == nil {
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

// --- Zero-Decode Analytical Aggregations (pure NEON/AVX2 CountAnd!) ---

// Count returns the number of non-null rows matching mask (or all non-null if nil).
func (v *BSIView) Count(mask *RoaringView) uint64 {
	if mask == nil {
		return v.ebm.Count()
	}
	return CountAnd(&v.ebm, mask)
}

// Sum returns the exact SQL SUM over non-null rows matching mask with ZERO row
// decoding. Returns (sum, nonNull, ok); ok is false only if the exact sum
// overflows int64, and nonNull is false if no non-null rows matched.
func (v *BSIView) Sum(mask *RoaringView, sc *BSIScratch) (sum int64, nonNull, ok bool, err error) {
	if v.ebm.Count() == 0 {
		return 0, false, true, nil
	}
	active := &v.ebm
	if mask != nil {
		if sc == nil {
			sc = &BSIScratch{}
		}
		active, err = v.activeMask(mask, sc)
		if err != nil {
			return 0, false, false, err
		}
	}
	cnt := active.Count()
	if cnt == 0 {
		return 0, false, true, nil
	}

	// Accumulate exact 128-bit sum = minVal * cnt + Σ popcount(active ∩ S_b) * 2^b.
	// Note: intermediate signed/unsigned terms may exceed int64 even when final sum fits.
	var addHi, addLo uint64
	for b := range int(v.bitWidth) {
		c := CountAnd(active, &v.slices[b])
		if c == 0 {
			continue
		}
		sh := uint(b)
		lo := c << sh
		hi := uint64(0)
		if sh > 0 {
			hi = c >> (64 - sh)
		}
		var carry uint64
		addLo, carry = bits.Add64(addLo, lo, 0)
		addHi += hi + carry
	}

	// Combine signed minVal * cnt with unsigned (addHi, addLo) in exact 128-bit two's complement.
	var baseHi int64
	var baseLo uint64
	if v.minVal >= 0 {
		hi, lo := bits.Mul64(uint64(v.minVal), cnt)
		if hi > math.MaxInt64 {
			return 0, true, false, nil
		}
		baseHi, baseLo = int64(hi), lo
	} else {
		mag := uint64(-v.minVal) // works even for math.MinInt64 (1<<63)
		hi, lo := bits.Mul64(mag, cnt)
		// Negate 128-bit (hi, lo).
		negLo := ^lo + 1
		carry := uint64(0)
		if negLo == 0 {
			carry = 1
		}
		negHi := ^hi + carry
		baseHi, baseLo = int64(negHi), negLo
	}

	resLo, carry := bits.Add64(baseLo, addLo, 0)
	resHi := baseHi + int64(addHi+carry)
	// Exact int64 range check: sign-extension of resLo must equal resHi.
	res := int64(resLo)
	if resHi != res>>63 {
		return 0, true, false, nil
	}
	return res, true, true, nil
}

// Min returns the exact SQL MIN over non-null rows matching mask in O(bitWidth)
// CountAnd calls with zero row decoding.
func (v *BSIView) Min(mask *RoaringView, sc *BSIScratch) (val int64, nonNull bool, err error) {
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
		if curCnt == 1 {
			if withB > 0 {
				u |= uint64(1) << uint(b)
			}
			continue
		}
		if withB < curCnt {
			// At least one row has bit b == 0: restrict only if some rows have bit b == 1.
			if withB > 0 {
				if useA {
					sc.ppA, err = AndNotInto(sc.ppA[:0], cur, &v.slices[b], &sc.rp)
					if err != nil {
						return 0, false, err
					}
					if err := openVRP1TrustedInto(sc.ppA, &sc.vA); err != nil {
						return 0, false, err
					}
					cur = &sc.vA
				} else {
					sc.ppB, err = AndNotInto(sc.ppB[:0], cur, &v.slices[b], &sc.rp)
					if err != nil {
						return 0, false, err
					}
					if err := openVRP1TrustedInto(sc.ppB, &sc.vB); err != nil {
						return 0, false, err
					}
					cur = &sc.vB
				}
				useA = !useA
			}
		} else {
			u |= uint64(1) << uint(b)
		}
	}
	return int64(uint64(v.minVal) + u), true, nil
}

// Max returns the exact SQL MAX over non-null rows matching mask in O(bitWidth)
// CountAnd calls with zero row decoding.
func (v *BSIView) Max(mask *RoaringView, sc *BSIScratch) (val int64, nonNull bool, err error) {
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
		if withB > 0 {
			u |= uint64(1) << uint(b)
			if curCnt > 1 && withB < curCnt {
				if useA {
					sc.ppA, err = AndInto(sc.ppA[:0], cur, &v.slices[b], &sc.rp)
					if err != nil {
						return 0, false, err
					}
					if err := openVRP1TrustedInto(sc.ppA, &sc.vA); err != nil {
						return 0, false, err
					}
					cur = &sc.vA
				} else {
					sc.ppB, err = AndInto(sc.ppB[:0], cur, &v.slices[b], &sc.rp)
					if err != nil {
						return 0, false, err
					}
					if err := openVRP1TrustedInto(sc.ppB, &sc.vB); err != nil {
						return 0, false, err
					}
					cur = &sc.vB
				}
				useA = !useA
			}
		}
	}
	return int64(uint64(v.minVal) + u), true, nil
}
