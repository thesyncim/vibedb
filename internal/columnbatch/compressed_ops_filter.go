package columnbatch

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// filterInt64SliceRange appends indices i in [start, end) where vals[i] satisfies
// [lo, hi] (respecting hasLo/hasHi) and is non-null in ci.
// For bounded ranges, uses overflow-free unsigned subtraction plus 8-lane
// branchless bitmask construction to eliminate branch mispredictions.
func filterInt64SliceRange(
	ci *stripeColInfo,
	vals []int64,
	start, end int,
	lo, hi int64,
	hasLo, hasHi bool,
	dst []uint32,
) []uint32 {
	if start >= end || (ci != nil && ci.allNull) {
		return dst
	}
	hasNulls := ci != nil && ci.hasNulls

	if hasLo && hasHi {
		span := uint64(hi) - uint64(lo)
		loU := uint64(lo)
		if !hasNulls {
			return filterInt64DenseBounded(vals, start, end, loU, span, dst)
		}
		pos := start
		for pos < end {
			w := pos >> 6
			bitLo := uint(pos & 63)
			rem := 64 - int(bitLo)
			take := end - pos
			if take > rem {
				take = rem
			}
			valid := ^(binary.LittleEndian.Uint64(ci.nullData[w*8:w*8+8]) >> bitLo)
			if take < 64 {
				valid &= (uint64(1) << uint(take)) - 1
			}
			if valid == 0 {
				pos += take
				continue
			}
			if take == 64 && valid == ^uint64(0) {
				dst = filterInt64DenseBounded(vals, pos, pos+64, loU, span, dst)
			} else {
				base := uint32(pos)
				for valid != 0 {
					bit := bits.TrailingZeros64(valid)
					if uint64(vals[pos+bit])-loU <= span {
						dst = append(dst, base+uint32(bit))
					}
					valid &= valid - 1
				}
			}
			pos += take
		}
		return dst
	}

	if !hasLo && !hasHi {
		return emitNonNullRange(ci, start, end, dst)
	}

	// Single-sided range: lo <= v or v <= hi.
	if !hasNulls {
		if hasLo {
			for i := start; i < end; i++ {
				if vals[i] >= lo {
					dst = append(dst, uint32(i))
				}
			}
		} else {
			for i := start; i < end; i++ {
				if vals[i] <= hi {
					dst = append(dst, uint32(i))
				}
			}
		}
		return dst
	}
	pos := start
	for pos < end {
		w := pos >> 6
		bitLo := uint(pos & 63)
		rem := 64 - int(bitLo)
		take := end - pos
		if take > rem {
			take = rem
		}
		valid := ^(binary.LittleEndian.Uint64(ci.nullData[w*8:w*8+8]) >> bitLo)
		if take < 64 {
			valid &= (uint64(1) << uint(take)) - 1
		}
		base := uint32(pos)
		if hasLo {
			for valid != 0 {
				bit := bits.TrailingZeros64(valid)
				if vals[pos+bit] >= lo {
					dst = append(dst, base+uint32(bit))
				}
				valid &= valid - 1
			}
		} else {
			for valid != 0 {
				bit := bits.TrailingZeros64(valid)
				if vals[pos+bit] <= hi {
					dst = append(dst, base+uint32(bit))
				}
				valid &= valid - 1
			}
		}
		pos += take
	}
	return dst
}

func filterInt64DenseBounded(vals []int64, start, end int, loU, span uint64, dst []uint32) []uint32 {
	n := end - start
	// Fast direct-write path when dst already has enough capacity (0 bounds checks on append).
	if cap(dst)-len(dst) >= n {
		out := len(dst)
		buf := dst[:cap(dst)]
		i := start
		for ; i+8 <= end; i += 8 {
			s := vals[i : i+8 : i+8]
			var m uint64
			if uint64(s[0])-loU <= span {
				m |= 1
			}
			if uint64(s[1])-loU <= span {
				m |= 2
			}
			if uint64(s[2])-loU <= span {
				m |= 4
			}
			if uint64(s[3])-loU <= span {
				m |= 8
			}
			if uint64(s[4])-loU <= span {
				m |= 16
			}
			if uint64(s[5])-loU <= span {
				m |= 32
			}
			if uint64(s[6])-loU <= span {
				m |= 64
			}
			if uint64(s[7])-loU <= span {
				m |= 128
			}
			if m != 0 {
				base := uint32(i)
				for m != 0 {
					b := bits.TrailingZeros64(m)
					buf[out] = base + uint32(b)
					out++
					m &= m - 1
				}
			}
		}
		for ; i < end; i++ {
			if uint64(vals[i])-loU <= span {
				buf[out] = uint32(i)
				out++
			}
		}
		return buf[:out]
	}

	i := start
	for ; i+8 <= end; i += 8 {
		s := vals[i : i+8 : i+8]
		var m uint64
		if uint64(s[0])-loU <= span {
			m |= 1
		}
		if uint64(s[1])-loU <= span {
			m |= 2
		}
		if uint64(s[2])-loU <= span {
			m |= 4
		}
		if uint64(s[3])-loU <= span {
			m |= 8
		}
		if uint64(s[4])-loU <= span {
			m |= 16
		}
		if uint64(s[5])-loU <= span {
			m |= 32
		}
		if uint64(s[6])-loU <= span {
			m |= 64
		}
		if uint64(s[7])-loU <= span {
			m |= 128
		}
		if m != 0 {
			dst = emitValidMaskBits(m, uint32(i), dst)
		}
	}
	for ; i < end; i++ {
		if uint64(vals[i])-loU <= span {
			dst = append(dst, uint32(i))
		}
	}
	return dst
}

// filterCodesRangeU32 appends non-null row indices i in [0, rows) where loU <= codes[i] <= hiU,
// returning ErrCorruptStream if any non-null code >= dictCount.
func filterCodesRangeU32(ci *stripeColInfo, codes []uint32, rows, dictCount int, loU, hiU uint32, dst []uint32) ([]uint32, error) {
	dcU := uint32(dictCount)
	span := hiU - loU
	if ci == nil || !ci.hasNulls {
		for i := 0; i < rows; i++ {
			c := codes[i]
			if c >= dcU {
				return dst, ErrCorruptStream
			}
			if c-loU <= span {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	}
	pos := 0
	for pos < rows {
		w := pos >> 6
		take := rows - pos
		if take > 64 {
			take = 64
		}
		valid := ^binary.LittleEndian.Uint64(ci.nullData[w*8 : w*8+8])
		if take < 64 {
			valid &= (uint64(1) << uint(take)) - 1
		}
		base := uint32(pos)
		for valid != 0 {
			bit := bits.TrailingZeros64(valid)
			c := codes[pos+bit]
			if c >= dcU {
				return dst, ErrCorruptStream
			}
			if c-loU <= span {
				dst = append(dst, base+uint32(bit))
			}
			valid &= valid - 1
		}
		pos += take
	}
	return dst, nil
}

// ---------- EncDoD / EncDeltaFOR / EncDict / EncRLE zero-decompress range filters ----------

// FilterEncodedInt64Range evaluates lo <= col <= hi (respecting hasLo/hasHi)
// directly on encoded int64/decimal stripes. On EncDoD, mini-blocks are pruned
// in O(1) via their [minVal, maxVal] header; contained mini-blocks emit all
// non-null rows without decoding; only straddling boundary mini-blocks decode.
func FilterEncodedInt64Range(
	stripe []byte,
	colIdx int,
	lo, hi int64,
	hasLo, hasHi bool,
	dst []uint32,
	sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	return filterEncodedInt64RangeCol(ci, lo, hi, hasLo, hasHi, dst, sc)
}

func filterEncodedInt64RangeCol(
	ci stripeColInfo,
	lo, hi int64,
	hasLo, hasHi bool,
	dst []uint32,
	sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	if ci.colType != TypeInt64 && ci.colType != TypeDecimal {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if hasLo && hasHi && lo > hi {
		return dst, true, nil
	}
	if !hasLo && !hasHi {
		return emitAllNonNull(&ci, dst), true, nil
	}

	switch ci.enc {
	case EncConst:
		if len(ci.data) != 8 {
			return dst, false, ErrCorruptStream
		}
		v := int64(binary.LittleEndian.Uint64(ci.data))
		if (!hasLo || v >= lo) && (!hasHi || v <= hi) {
			return emitAllNonNull(&ci, dst), true, nil
		}
		return dst, true, nil

	case EncDoD:
		numBlocks, blocksStart, err := validateDoDHeader(ci.data, ci.rows)
		if err != nil {
			return dst, false, err
		}
		var tmp [dodMiniBlockRows]int64
		for b := 0; b < numBlocks; b++ {
			blockData, err := dodBlockSlice(ci.data, numBlocks, blocksStart, b)
			if err != nil {
				return dst, false, err
			}
			rowStart := b << 6
			blockRows := ci.rows - rowStart
			if blockRows > dodMiniBlockRows {
				blockRows = dodMiniBlockRows
			}
			nullWord := ci.nullWord(b, blockRows)
			validMask := ^uint64(0)
			if blockRows < 64 {
				validMask = (uint64(1) << uint(blockRows)) - 1
			}
			validMask &^= nullWord
			if validMask == 0 {
				continue
			}

			minVal := int64(binary.LittleEndian.Uint64(blockData[16:24]))
			maxVal := int64(binary.LittleEndian.Uint64(blockData[24:32]))
			if minVal > maxVal {
				return dst, false, ErrCorruptStream
			}

			// O(1) disjoint skip.
			if (hasLo && maxVal < lo) || (hasHi && minVal > hi) {
				continue
			}
			// O(1) full-block emit without bit-decoding.
			if (!hasLo || minVal >= lo) && (!hasHi || maxVal <= hi) {
				dst = emitValidMaskBits(validMask, uint32(rowStart), dst)
				continue
			}
			// Straddling boundary mini-block: decode only this 64-row block.
			if _, _, err := decodeDoDBlock(blockData, blockRows, nullWord, tmp[:blockRows]); err != nil {
				return dst, false, err
			}
			base := uint32(rowStart)
			if hasLo && hasHi {
				span := uint64(hi) - uint64(lo)
				loU := uint64(lo)
				for validMask != 0 {
					bit := bits.TrailingZeros64(validMask)
					if uint64(tmp[bit])-loU <= span {
						dst = append(dst, base+uint32(bit))
					}
					validMask &= validMask - 1
				}
			} else {
				for validMask != 0 {
					bit := bits.TrailingZeros64(validMask)
					v := tmp[bit]
					if (!hasLo || v >= lo) && (!hasHi || v <= hi) {
						dst = append(dst, base+uint32(bit))
					}
					validMask &= validMask - 1
				}
			}
		}
		return dst, true, nil

	case EncDict:
		v, err := parseDictInt64Meta(ci.data, ci.rows)
		if err != nil {
			return dst, false, err
		}
		// Binary search [codeLo, codeHi] in O(log |D|).
		codeLo := 0
		if hasLo {
			l, r := 0, v.dictCount
			for l < r {
				mid := l + (r-l)/2
				if v.valueAt(mid) < lo {
					l = mid + 1
				} else {
					r = mid
				}
			}
			codeLo = l
		}
		codeHi := v.dictCount - 1
		if hasHi {
			l, r := 0, v.dictCount
			for l < r {
				mid := l + (r-l)/2
				if v.valueAt(mid) <= hi {
					l = mid + 1
				} else {
					r = mid
				}
			}
			codeHi = l - 1
		}
		if codeLo > codeHi {
			return dst, true, nil
		}
		if codeLo == 0 && codeHi == v.dictCount-1 {
			return emitAllNonNull(&ci, dst), true, nil
		}
		if swarDst, handled, err := swarFilterPacked(&ci, v.packed, ci.rows, v.bw, uint32(codeLo), uint32(codeHi), uint32(v.dictCount-1), dst); handled {
			return swarDst, true, err
		}
		var codes []uint32
		if sc != nil {
			codes = sc.ensureU32(ci.rows)
		} else {
			codes = make([]uint32, ci.rows)
		}
		unpackUint32(codes, v.packed, v.bw)
		dst, err = filterCodesRangeU32(&ci, codes, ci.rows, v.dictCount, uint32(codeLo), uint32(codeHi), dst)
		return dst, true, err

	case EncDeltaFOR:
		if len(ci.data) < 10 || ci.data[0] != 0 {
			return dst, false, nil
		}
		bw := int(ci.data[1])
		if bw > 64 {
			return dst, false, ErrCorruptStream
		}
		base := int64(binary.LittleEndian.Uint64(ci.data[2:10]))
		packed := ci.data[10:]
		if len(packed) != packedByteLen(ci.rows, bw) {
			return dst, false, ErrCorruptStream
		}
		if bw != 0 && bw != 1 && bw != 2 && bw != 4 && bw != 8 {
			if sc == nil {
				sc = &CompressedOpScratch{}
			}
			vals := sc.ensureI64(ci.rows)
			unpackFORInt64(vals, packed, base, bw)
			return filterInt64SliceRange(&ci, vals, 0, ci.rows, lo, hi, hasLo, hasHi, dst), true, nil
		}
		maxU := uint64((1 << uint(bw)) - 1)
		uLo := uint64(0)
		if hasLo && lo > base {
			diff := uint64(lo) - uint64(base)
			if diff > maxU {
				return dst, true, nil
			}
			uLo = diff
		}
		uHi := maxU
		if hasHi {
			if hi < base {
				return dst, true, nil
			}
			diff := uint64(hi) - uint64(base)
			if diff < uHi {
				uHi = diff
			}
		}
		if uLo > uHi {
			return dst, true, nil
		}
		if uLo == 0 && uHi == maxU {
			return emitAllNonNull(&ci, dst), true, nil
		}
		swarDst, handled, err := swarFilterPacked(&ci, packed, ci.rows, bw, uint32(uLo), uint32(uHi), uint32(maxU), dst)
		return swarDst, handled, err

	case EncRLE:
		if len(ci.data) < 4 {
			return dst, false, ErrCorruptStream
		}
		runs := int(binary.LittleEndian.Uint32(ci.data[0:4]))
		if runs <= 0 || runs > ci.rows || len(ci.data) != 4+runs*10 {
			return dst, false, ErrCorruptStream
		}
		row := 0
		off := 4
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(ci.data[off : off+2]))
			v := int64(binary.LittleEndian.Uint64(ci.data[off+2 : off+10]))
			off += 10
			if runLen == 0 || row+runLen > ci.rows {
				return dst, false, ErrCorruptStream
			}
			if (!hasLo || v >= lo) && (!hasHi || v <= hi) {
				dst = emitNonNullRange(&ci, row, row+runLen, dst)
			}
			row += runLen
		}
		if row != ci.rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	default:
		return dst, false, nil
	}
}

// ---------- EncALP zero-decompress float64 range filter ----------

// FilterEncodedFloat64Range evaluates lo <= col <= hi directly on encoded float64
// stripes. On EncALP, float bounds are mapped conservatively to integer mantissa
// bounds; exceptions are checked strictly with exact float64 comparison.
func FilterEncodedFloat64Range(
	stripe []byte,
	colIdx int,
	lo, hi float64,
	hasLo, hasHi bool,
	dst []uint32,
	sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	return filterEncodedFloat64RangeCol(ci, lo, hi, hasLo, hasHi, dst, sc)
}

func filterEncodedFloat64RangeCol(
	ci stripeColInfo,
	lo, hi float64,
	hasLo, hasHi bool,
	dst []uint32,
	sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	if ci.colType != TypeFloat64 {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if (hasLo && math.IsNaN(lo)) || (hasHi && math.IsNaN(hi)) {
		return dst, true, nil
	}
	if hasLo && hasHi && lo > hi {
		return dst, true, nil
	}
	if hasLo && math.IsInf(lo, 1) {
		return dst, true, nil
	}
	if hasHi && math.IsInf(hi, -1) {
		return dst, true, nil
	}

	matchF64 := func(v float64) bool {
		if math.IsNaN(v) {
			return false
		}
		return (!hasLo || v >= lo) && (!hasHi || v <= hi)
	}

	switch ci.enc {
	case EncConst:
		if len(ci.data) != 8 {
			return dst, false, ErrCorruptStream
		}
		v := math.Float64frombits(binary.LittleEndian.Uint64(ci.data))
		if matchF64(v) {
			return emitAllNonNull(&ci, dst), true, nil
		}
		return dst, true, nil

	case EncRLE:
		if len(ci.data) < 4 {
			return dst, false, ErrCorruptStream
		}
		runs := int(binary.LittleEndian.Uint32(ci.data[0:4]))
		if runs <= 0 || runs > ci.rows || len(ci.data) != 4+runs*10 {
			return dst, false, ErrCorruptStream
		}
		row := 0
		off := 4
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(ci.data[off : off+2]))
			v := math.Float64frombits(binary.LittleEndian.Uint64(ci.data[off+2 : off+10]))
			off += 10
			if runLen == 0 || row+runLen > ci.rows {
				return dst, false, ErrCorruptStream
			}
			if matchF64(v) {
				dst = emitNonNullRange(&ci, row, row+runLen, dst)
			}
			row += runLen
		}
		if row != ci.rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	case EncALP:
		m, err := parseALPMeta(ci.data, ci.rows)
		if err != nil {
			return dst, false, err
		}
		// Map float bounds [lo, hi] to tight, conservative mantissa bounds [mLo, mHi].
		var mLo, mHi int64
		mHasLo := hasLo && !math.IsInf(lo, -1)
		mHasHi := hasHi && !math.IsInf(hi, 1)
		emptyNormal := false
		if mHasLo {
			scaled := lo * alpPow10[m.exp] / alpPow10[m.fac]
			if scaled > float64(alpMaxSafeMantissa) {
				emptyNormal = true
			} else if scaled < float64(alpMinSafeMantissa) {
				mHasLo = false
			} else {
				cand := int64(math.Ceil(scaled)) - 1
				if cand < alpMinSafeMantissa {
					cand = alpMinSafeMantissa
				}
				for cand <= alpMaxSafeMantissa && alpDequantize(cand, m.exp, m.fac) < lo {
					cand++
				}
				mLo = cand
			}
		}
		if mHasHi && !emptyNormal {
			scaled := hi * alpPow10[m.exp] / alpPow10[m.fac]
			if scaled < float64(alpMinSafeMantissa) {
				emptyNormal = true
			} else if scaled > float64(alpMaxSafeMantissa) {
				mHasHi = false
			} else {
				cand := int64(math.Floor(scaled)) + 1
				if cand > alpMaxSafeMantissa {
					cand = alpMaxSafeMantissa
				}
				for cand >= alpMinSafeMantissa && alpDequantize(cand, m.exp, m.fac) > hi {
					cand--
				}
				mHi = cand
			}
		}
		if mHasLo && mHasHi && mLo > mHi {
			emptyNormal = true
		}

		disjointNormal := emptyNormal || (mHasLo && m.maxM < mLo) || (mHasHi && m.minM > mHi)
		fullNormal := !disjointNormal && (!mHasLo || m.minM >= mLo) && (!mHasHi || m.maxM <= mHi)

		// Fast path 1: all normal rows disjoint -> inspect only exceptions.
		if disjointNormal {
			for k := 0; k < m.excCount; k++ {
				idx := binary.LittleEndian.Uint32(m.excIdx[k*4 : k*4+4])
				if ci.isNull(int(idx)) {
					continue
				}
				v := math.Float64frombits(binary.LittleEndian.Uint64(m.excBits[k*8 : k*8+8]))
				if matchF64(v) {
					dst = append(dst, idx)
				}
			}
			return dst, true, nil
		}

		// Fast path 2: all normal rows match -> bulk-emit non-null spans around exceptions.
		if fullNormal {
			segStart := 0
			for k := 0; k < m.excCount; k++ {
				exc := int(binary.LittleEndian.Uint32(m.excIdx[k*4 : k*4+4]))
				dst = emitNonNullRange(&ci, segStart, exc, dst)
				if !ci.isNull(exc) {
					v := math.Float64frombits(binary.LittleEndian.Uint64(m.excBits[k*8 : k*8+8]))
					if matchF64(v) {
						dst = append(dst, uint32(exc))
					}
				}
				segStart = exc + 1
			}
			return emitNonNullRange(&ci, segStart, ci.rows, dst), true, nil
		}

		// Fast path 3: exception-free FOR with narrow bit-width -> pure-Go SWAR filter
		// directly over packed bytes with zero mantissa unpacking!
		if m.excCount == 0 && m.mode == 0 && (m.bw == 0 || m.bw == 1 || m.bw == 2 || m.bw == 4 || m.bw == 8) {
			maxU := uint64((1 << uint(m.bw)) - 1)
			uLo := uint64(0)
			if mHasLo && mLo > m.minM {
				diff := uint64(mLo) - uint64(m.minM)
				if diff > maxU {
					return dst, true, nil
				}
				uLo = diff
			}
			uHi := maxU
			if mHasHi {
				if mHi < m.minM {
					return dst, true, nil
				}
				diff := uint64(mHi) - uint64(m.minM)
				if diff < uHi {
					uHi = diff
				}
			}
			if swarDst, handled, err := swarFilterPacked(&ci, m.packed, ci.rows, m.bw, uint32(uLo), uint32(uHi), uint32(maxU), dst); handled {
				return swarDst, true, err
			}
		}

		// Unpack mantissas once, then filter contiguous exception-free segments
		// using branchless 8-lane range scan with zero per-row exception/null checks.
		var mantissas []int64
		if sc != nil {
			mantissas = sc.ensureI64(ci.rows)
		} else {
			mantissas = make([]int64, ci.rows)
		}
		m.unpackMantissas(mantissas)
		segStart := 0
		for k := 0; k < m.excCount; k++ {
			exc := int(binary.LittleEndian.Uint32(m.excIdx[k*4 : k*4+4]))
			dst = filterInt64SliceRange(&ci, mantissas, segStart, exc, mLo, mHi, mHasLo, mHasHi, dst)
			if !ci.isNull(exc) {
				v := math.Float64frombits(binary.LittleEndian.Uint64(m.excBits[k*8 : k*8+8]))
				if matchF64(v) {
					dst = append(dst, uint32(exc))
				}
			}
			segStart = exc + 1
		}
		dst = filterInt64SliceRange(&ci, mantissas, segStart, ci.rows, mLo, mHi, mHasLo, mHasHi, dst)
		return dst, true, nil

	default:
		return dst, false, nil
	}
}
