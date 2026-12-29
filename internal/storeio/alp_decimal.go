package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
)

// --- Exact JSON Decimal Spelling ALP ---

// parseCanonicalDecimalStrict parses a canonical JSON decimal spelling without
// allocation. Rejects scientific notation, leading '+', leading zeros (except
// "0"), "-0" / "-0.00", trailing decimal points, or mantissas >= 10^18 so
// formatCanonicalDecimal(mant, scale) reproduces the exact input bytes.
func parseCanonicalDecimalStrict(b []byte) (mant int64, scale uint8, ok bool) {
	if len(b) == 0 || len(b) > 22 {
		return 0, 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if i >= len(b) {
			return 0, 0, false
		}
	}
	intStart := i
	var m int64
	digits := 0
	for i < len(b) && b[i] >= '0' && b[i] <= '9' {
		if digits >= 18 {
			return 0, 0, false
		}
		m = m*10 + int64(b[i]-'0')
		digits++
		i++
	}
	intDigits := i - intStart
	if intDigits == 0 || (intDigits > 1 && b[intStart] == '0') {
		return 0, 0, false
	}
	if i < len(b) {
		if b[i] != '.' {
			return 0, 0, false
		}
		i++
		fracStart := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			if digits >= 18 {
				return 0, 0, false
			}
			m = m*10 + int64(b[i]-'0')
			digits++
			i++
		}
		fracDigits := i - fracStart
		if fracDigits == 0 || fracDigits > alpMaxScale || i != len(b) {
			return 0, 0, false
		}
		scale = uint8(fracDigits)
	}
	if neg {
		if m == 0 {
			return 0, 0, false // preserve "-0" / "-0.00" verbatim in exceptions
		}
		m = -m
	}
	return m, scale, true
}

func formatCanonicalDecimal(dst []byte, mant int64, scale uint8) []byte {
	var buf [32]byte
	neg := mant < 0
	u := uint64(mant)
	if neg {
		u = 0 - u
	}
	// Render digits right-to-left.
	pos := len(buf)
	if u == 0 {
		pos--
		buf[pos] = '0'
	} else {
		for u > 0 {
			pos--
			buf[pos] = byte('0' + u%10)
			u /= 10
		}
	}
	if scale > 0 {
		s := int(scale)
		for len(buf)-pos <= s {
			pos--
			buf[pos] = '0'
		}
		split := len(buf) - s
		if neg {
			dst = append(dst, '-')
		}
		dst = append(dst, buf[pos:split]...)
		dst = append(dst, '.')
		return append(dst, buf[split:]...)
	}
	if neg {
		dst = append(dst, '-')
	}
	return append(dst, buf[pos:]...)
}

// EncodeALPDecimalStringsInto encodes exact JSON decimal spellings losslessly
// into dst using ALP1 (dominant scale + FOR / FOR-delta mantissas + exact raw
// exceptions, falling back to raw spellings if smaller). 100% byte-for-byte
// lossless and zero heap allocations warm.
func EncodeALPDecimalStringsInto(dst []byte, rows [][]byte, withCRC bool, scratch *ALPScratch) ([]byte, ALPMode) {
	if scratch == nil {
		var local ALPScratch
		scratch = &local
	}
	var flags uint8
	if withCRC {
		flags = alpFlagHasCRC
	}
	n := len(rows)
	start := len(dst)
	if n == 0 {
		return finalizeALPFrame(dst, start, ALPModeDecimalRaw, flags, 0, nil), ALPModeDecimalRaw
	}

	// Measure raw size and count dominant canonical decimal scale.
	clear(scratch.scaleCnt[:])
	rawLen := n * 2
	for _, r := range rows {
		rawLen += len(r)
		if _, sc, ok := parseCanonicalDecimalStrict(r); ok {
			scratch.scaleCnt[sc]++
		} else {
			scratch.scaleCnt[alpMaxScale+1]++
		}
	}
	bestScale := uint8(0)
	bestCount := 0
	for sc := uint8(0); sc <= alpMaxScale; sc++ {
		if scratch.scaleCnt[sc] > bestCount {
			bestCount = scratch.scaleCnt[sc]
			bestScale = sc
		}
	}

	bestMode := ALPModeDecimalRaw
	if bestCount > 0 && bestCount*2 >= n {
		enc := alpGrowI64(scratch.encoded, n)
		scratch.encoded = enc
		scratch.excPos = scratch.excPos[:0]
		scratch.excLens = scratch.excLens[:0]
		scratch.excBytes = scratch.excBytes[:0]
		var mn, mx int64
		hasValid := false
		for i, r := range rows {
			m, sc, ok := parseCanonicalDecimalStrict(r)
			if !ok || sc != bestScale {
				scratch.excPos = append(scratch.excPos, uint32(i))
				scratch.excLens = append(scratch.excLens, uint16(len(r)))
				scratch.excBytes = append(scratch.excBytes, r...)
				continue
			}
			enc[i] = m
			if !hasValid {
				mn, mx = m, m
				hasValid = true
			} else {
				if m < mn {
					mn = m
				}
				if m > mx {
					mx = m
				}
			}
		}
		if hasValid {
			prefix := [1]byte{bestScale}
			excTotal := len(scratch.excPos)*(int(alpPosWidth(n))+2) + len(scratch.excBytes)
			switch alpEncodeCandidates(scratch, n, rawLen, mn, mx, prefix[:], excTotal, func(buf []byte, pw uint8) []byte {
				return appendALPDecimalExc(buf, scratch.excPos, scratch.excLens, scratch.excBytes, pw)
			}) {
			case 1:
				bestMode = ALPModeDecimalFOR
			case 2:
				bestMode = ALPModeDecimalDelta
			}
		}
	}

	if bestMode == ALPModeDecimalRaw {
		buf := alpGrowBytes(scratch.bestBuf, rawLen)[:0]
		for _, r := range rows {
			buf = binary.LittleEndian.AppendUint16(buf, uint16(len(r)))
			buf = append(buf, r...)
		}
		scratch.bestBuf = buf
		return finalizeALPFrame(dst, start, ALPModeDecimalRaw, flags, n, buf), ALPModeDecimalRaw
	}
	return finalizeALPFrame(dst, start, bestMode, flags, n, scratch.bestBuf), bestMode
}

func appendALPDecimalExc(dst []byte, pos []uint32, lens []uint16, data []byte, pw uint8) []byte {
	dst = appendALPExcPos(dst, pos, pw)
	for _, l := range lens {
		dst = binary.LittleEndian.AppendUint16(dst, l)
	}
	return append(dst, data...)
}

// DecodeALPDecimalStringInto appends row's exact original JSON spelling to dst
// with zero heap allocations.
func (v *ALPView) DecodeALPDecimalStringInto(dst []byte, row int) ([]byte, error) {
	if v == nil || v.mode < ALPModeDecimalRaw {
		return dst, ErrALPWrongMode
	}
	if row < 0 || row >= v.rows {
		return dst, ErrALPCorrupt
	}
	if v.mode == ALPModeDecimalRaw {
		off := 0
		for r := range row {
			l := int(binary.LittleEndian.Uint16(v.raw[off : off+2]))
			off += 2 + l
			_ = r
		}
		l := int(binary.LittleEndian.Uint16(v.raw[off : off+2]))
		return append(dst, v.raw[off+2:off+2+l]...), nil
	}
	// Check exception list with binary search.
	if idx := v.findExcIndex(uint32(row)); idx >= 0 {
		off := 0
		for i := range idx {
			off += int(binary.LittleEndian.Uint16(v.excLens[i*2:]))
		}
		l := int(binary.LittleEndian.Uint16(v.excLens[idx*2:]))
		return append(dst, v.excData[off:off+l]...), nil
	}
	if v.mode == ALPModeDecimalFOR {
		var one [1]int64
		w := int(v.width)
		at := (row / 8) * w
		skip := row & 7
		var tmp [8]int64
		bn := columnbatch.PackedByteLen(skip+1, w)
		columnbatch.UnpackFORInt64(tmp[:skip+1], v.packed[at:at+bn], v.base, w)
		one[0] = tmp[skip]
		return formatCanonicalDecimal(dst, one[0], v.scale), nil
	}
	// Delta mode: accumulate up to row.
	w := int(v.width)
	val := v.base
	var buf [64]int64
	for start := 0; start < row; start += len(buf) {
		n := min(len(buf), row-start)
		at := (start / 8) * w
		bn := columnbatch.PackedByteLen(n, w)
		columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.dBase, w)
		for i := range n {
			val += buf[i]
		}
	}
	return formatCanonicalDecimal(dst, val, v.scale), nil
}

// DecodeAllALPDecimalStringsInto decodes all exact JSON spellings into data
// (contiguous buffer) and spans (slice of [start,end] ranges) with zero allocs warm.
func (v *ALPView) DecodeAllALPDecimalStringsInto(data []byte, spans []ColumnSpan, scratch *ALPScratch) ([]byte, []ColumnSpan, error) {
	if v == nil || v.mode < ALPModeDecimalRaw {
		return data[:0], spans[:0], ErrALPWrongMode
	}
	data = data[:0]
	n := v.rows
	if cap(spans) < n {
		spans = make([]ColumnSpan, n)
	} else {
		spans = spans[:n]
	}
	if v.mode == ALPModeDecimalRaw {
		off := 0
		for i := range n {
			l := int(binary.LittleEndian.Uint16(v.raw[off : off+2]))
			s := len(data)
			data = append(data, v.raw[off+2:off+2+l]...)
			spans[i] = ColumnSpan{Start: uint32(s), End: uint32(len(data))}
			off += 2 + l
		}
		return data, spans, nil
	}
	work := v.unpackInt64(v.mode == ALPModeDecimalDelta, scratch)
	excAt := 0
	excOff := 0
	nextExc := uint32(math.MaxUint32)
	if v.excCount > 0 {
		nextExc = v.excPosAt(0)
	}
	for i := range n {
		s := len(data)
		if uint32(i) == nextExc {
			l := int(binary.LittleEndian.Uint16(v.excLens[excAt*2:]))
			data = append(data, v.excData[excOff:excOff+l]...)
			excOff += l
			excAt++
			if excAt < v.excCount {
				nextExc = v.excPosAt(excAt)
			} else {
				nextExc = math.MaxUint32
			}
		} else {
			data = formatCanonicalDecimal(data, work[i], v.scale)
		}
		spans[i] = ColumnSpan{Start: uint32(s), End: uint32(len(data))}
	}
	return data, spans, nil
}

// alignDecimalBound converts exact decimal bound d into an integer mantissa bound
// at targetScale (returning ok=false when d falls outside [minV, maxV] or the
// interval becomes empty).
func alignDecimalBound(d ALPDecimal, targetScale uint8, incl, isLo bool, minV, maxV int64) (int64, bool) {
	if d.Scale > alpMaxScale {
		return 0, false
	}
	var m int64
	if targetScale >= d.Scale {
		mult := alpIntPow10[int(targetScale-d.Scale)]
		if d.Mant > 0 && d.Mant > math.MaxInt64/mult {
			if isLo {
				return 0, false
			}
			return maxV, true
		}
		if d.Mant < 0 && d.Mant < math.MinInt64/mult {
			if isLo {
				return minV, true
			}
			return 0, false
		}
		m = d.Mant * mult
		if !incl {
			if isLo {
				if m == math.MaxInt64 {
					return 0, false
				}
				m++
			} else {
				if m == math.MinInt64 {
					return 0, false
				}
				m--
			}
		}
	} else {
		div := alpIntPow10[int(d.Scale-targetScale)]
		q, r := d.Mant/div, d.Mant%div
		switch {
		case isLo && r > 0:
			m = q + 1
		case !isLo && r < 0:
			m = q - 1
		case r != 0:
			m = q
		default:
			m = q
			if !incl {
				if isLo {
					if m == math.MaxInt64 {
						return 0, false
					}
					m++
				} else {
					if m == math.MinInt64 {
						return 0, false
					}
					m--
				}
			}
		}
	}
	if isLo {
		if m > maxV {
			return 0, false
		}
		return max(m, minV), true
	}
	if m < minV {
		return 0, false
	}
	return min(m, maxV), true
}

func alignDecimalBoundLo(d ALPDecimal, targetScale uint8, incl bool, minV, maxV int64) (int64, bool) {
	return alignDecimalBound(d, targetScale, incl, true, minV, maxV)
}

func alignDecimalBoundHi(d ALPDecimal, targetScale uint8, incl bool, minV, maxV int64) (int64, bool) {
	return alignDecimalBound(d, targetScale, incl, false, minV, maxV)
}

func decimalSpellingInRange(raw []byte, lo, hi ALPDecimal, loIncl, hiIncl bool) bool {
	if m, sc, ok := parseCanonicalDecimalStrict(raw); ok {
		return decimalValInRange(m, sc, lo, hi, loIncl, hiIncl)
	}
	// Fallback for scientific notation, "-0.00", trailing zeros, or >18 digits.
	f, err := strconv.ParseFloat(string(bytes.TrimSpace(raw)), 64)
	if err != nil || math.IsNaN(f) {
		return false
	}
	loF := float64(lo.Mant) / alpPow10[lo.Scale]
	hiF := float64(hi.Mant) / alpPow10[hi.Scale]
	return alpInFloatRange(f, loF, hiF, loIncl, hiIncl)
}

func scaleDecimalMant(m int64, diff int) (int64, int) {
	if diff <= alpMaxScale {
		mult := alpIntPow10[diff]
		if m >= 0 && m <= math.MaxInt64/mult {
			return m * mult, 0
		}
		if m < 0 && m >= math.MinInt64/mult {
			return m * mult, 0
		}
	}
	if m < 0 {
		return 0, -1
	}
	return 0, 1
}

func cmpALPDecimal(a, b ALPDecimal) int {
	switch {
	case a.Scale == b.Scale:
		return cmpInt64(a.Mant, b.Mant)
	case a.Scale < b.Scale:
		if am, dir := scaleDecimalMant(a.Mant, int(b.Scale-a.Scale)); dir == 0 {
			return cmpInt64(am, b.Mant)
		} else {
			return dir
		}
	default:
		if bm, dir := scaleDecimalMant(b.Mant, int(a.Scale-b.Scale)); dir == 0 {
			return cmpInt64(a.Mant, bm)
		} else {
			return -dir
		}
	}
}

func cmpInt64(a, b int64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func decimalValInRange(m int64, sc uint8, lo, hi ALPDecimal, loIncl, hiIncl bool) bool {
	cur := ALPDecimal{Mant: m, Scale: sc}
	cl := cmpALPDecimal(cur, lo)
	if cl < 0 || (!loIncl && cl == 0) {
		return false
	}
	ch := cmpALPDecimal(cur, hi)
	return ch < 0 || (hiIncl && ch == 0)
}

func (v *ALPView) evalDecimalRange(dst []uint32, lo, hi ALPDecimal, loIncl, hiIncl, collect bool) ([]uint32, int, error) {
	if v == nil || v.mode < ALPModeDecimalRaw {
		return dst[:0], 0, ErrALPWrongMode
	}
	dst = dst[:0]
	if v.rows == 0 || lo.Scale > alpMaxScale || hi.Scale > alpMaxScale {
		return dst, 0, nil
	}
	matched := 0
	record := func(row uint32) {
		if collect {
			dst = append(dst, row)
		} else {
			matched++
		}
	}
	if v.mode == ALPModeDecimalRaw {
		off := 0
		for i := range v.rows {
			l := int(binary.LittleEndian.Uint16(v.raw[off : off+2]))
			if decimalSpellingInRange(v.raw[off+2:off+2+l], lo, hi, loIncl, hiIncl) {
				record(uint32(i))
			}
			off += 2 + l
		}
		return dst, matched, nil
	}
	mLo, okLo := alignDecimalBoundLo(lo, v.scale, loIncl, v.minVal, v.maxVal)
	mHi, okHi := alignDecimalBoundHi(hi, v.scale, hiIncl, v.minVal, v.maxVal)
	if !okLo || !okHi || mLo > mHi {
		excOff := 0
		for i := range v.excCount {
			l := int(binary.LittleEndian.Uint16(v.excLens[i*2:]))
			if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
				record(v.excPosAt(i))
			}
			excOff += l
		}
		return dst, matched, nil
	}
	excOff := 0
	out, n := v.evalCompressedRange(dst, v.mode == ALPModeDecimalDelta, mLo == v.minVal && mHi == v.maxVal, collect, false, mLo, mHi, func(excAt int) bool {
		l := int(binary.LittleEndian.Uint16(v.excLens[excAt*2:]))
		hit := decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl)
		excOff += l
		return hit
	})
	return out, n, nil
}

// FilterALPDecimalRangeInto appends ascending row indices whose exact decimal
// value lies in [lo, hi] directly into dst[:0], comparing packed integer
// mantissas directly with zero ASCII formatting and zero heap allocations warm.
func (v *ALPView) FilterALPDecimalRangeInto(dst []uint32, lo, hi ALPDecimal, loIncl, hiIncl bool) ([]uint32, error) {
	out, _, err := v.evalDecimalRange(dst, lo, hi, loIncl, hiIncl, true)
	return out, err
}

func (v *ALPView) countDecimalRange(lo, hi ALPDecimal, loIncl, hiIncl bool) (int, error) {
	_, n, err := v.evalDecimalRange(nil, lo, hi, loIncl, hiIncl, false)
	return n, err
}
