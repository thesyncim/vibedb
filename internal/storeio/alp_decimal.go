package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibedb/internal/columnbatch"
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
	bestLen := rawLen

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
			for _, p := range scratch.excPos {
				enc[p] = mn
			}
			pw := alpPosWidth(n)
			excCount := len(scratch.excPos)
			excTotal := excCount*(int(pw)+2) + len(scratch.excBytes)

			// Candidate 1: FOR mantissas.
			bwFOR := bits.Len64(uint64(mx) - uint64(mn))
			if bwFOR < 64 {
				packedLen := columnbatch.PackedByteLen(n, bwFOR)
				candLen := 30 + packedLen + excTotal
				if candLen < bestLen {
					buf := alpGrowBytes(scratch.bestBuf, candLen)[:0]
					buf = append(buf, bestScale, uint8(bwFOR))
					buf = binary.LittleEndian.AppendUint32(buf, uint32(excCount))
					buf = binary.LittleEndian.AppendUint64(buf, uint64(mn))
					buf = binary.LittleEndian.AppendUint64(buf, uint64(mn))
					buf = binary.LittleEndian.AppendUint64(buf, uint64(mx))
					scratch.packed = alpGrowBytes(scratch.packed, packedLen)
					buf = append(buf, columnbatch.PackFORInt64(scratch.packed[:0], enc, mn, bwFOR)...)
					buf = appendALPDecimalExc(buf, scratch.excPos, scratch.excLens, scratch.excBytes, pw)
					scratch.bestBuf = buf
					bestMode = ALPModeDecimalFOR
					bestLen = len(buf)
				}
			}

			// Candidate 2: FOR-delta mantissas.
			if n >= 2 {
				deltas := alpGrowI64(scratch.deltas, n-1)
				scratch.deltas = deltas
				first := enc[0]
				prev := first
				var dmn, dmx int64
				for i := 1; i < n; i++ {
					d := enc[i] - prev
					prev = enc[i]
					deltas[i-1] = d
					if i == 1 {
						dmn, dmx = d, d
					} else {
						if d < dmn {
							dmn = d
						}
						if d > dmx {
							dmx = d
						}
					}
				}
				bwDelta := bits.Len64(uint64(dmx) - uint64(dmn))
				if bwDelta < 64 {
					packedLen := columnbatch.PackedByteLen(n-1, bwDelta)
					candLen := 38 + packedLen + excTotal
					if candLen < bestLen {
						buf := alpGrowBytes(scratch.bestBuf, candLen)[:0]
						buf = append(buf, bestScale, uint8(bwDelta))
						buf = binary.LittleEndian.AppendUint32(buf, uint32(excCount))
						buf = binary.LittleEndian.AppendUint64(buf, uint64(first))
						buf = binary.LittleEndian.AppendUint64(buf, uint64(dmn))
						buf = binary.LittleEndian.AppendUint64(buf, uint64(mn))
						buf = binary.LittleEndian.AppendUint64(buf, uint64(mx))
						scratch.packed = alpGrowBytes(scratch.packed, packedLen)
						buf = append(buf, columnbatch.PackFORInt64(scratch.packed[:0], deltas, dmn, bwDelta)...)
						buf = appendALPDecimalExc(buf, scratch.excPos, scratch.excLens, scratch.excBytes, pw)
						scratch.bestBuf = buf
						bestMode = ALPModeDecimalDelta
					}
				}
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
	if pw == 2 {
		for _, p := range pos {
			dst = binary.LittleEndian.AppendUint16(dst, uint16(p))
		}
	} else {
		for _, p := range pos {
			dst = binary.LittleEndian.AppendUint32(dst, p)
		}
	}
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
	if scratch == nil {
		var local ALPScratch
		scratch = &local
	}
	work := alpGrowI64(scratch.decWork, n)
	scratch.decWork = work
	if v.mode == ALPModeDecimalFOR {
		columnbatch.UnpackFORInt64(work, v.packed, v.base, int(v.width))
	} else {
		work[0] = v.base
		columnbatch.UnpackFORInt64(work[1:], v.packed, v.dBase, int(v.width))
		for i := 1; i < n; i++ {
			work[i] += work[i-1]
		}
	}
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
func alignDecimalBoundLo(d ALPDecimal, targetScale uint8, incl bool, minV, maxV int64) (int64, bool) {
	if d.Scale > alpMaxScale {
		return 0, false
	}
	var m int64
	if targetScale >= d.Scale {
		diff := int(targetScale - d.Scale)
		mult := alpIntPow10[diff]
		// Overflow-safe check.
		if d.Mant > 0 && d.Mant > math.MaxInt64/mult {
			return 0, false
		}
		if d.Mant < 0 && d.Mant < math.MinInt64/mult {
			return minV, true
		}
		m = d.Mant * mult
		if !incl {
			if m == math.MaxInt64 {
				return 0, false
			}
			m++
		}
	} else {
		diff := int(d.Scale - targetScale)
		div := alpIntPow10[diff]
		q := d.Mant / div
		r := d.Mant % div
		if r > 0 {
			m = q + 1
		} else if r < 0 {
			m = q
		} else {
			m = q
			if !incl {
				if m == math.MaxInt64 {
					return 0, false
				}
				m++
			}
		}
	}
	if m > maxV {
		return 0, false
	}
	if m < minV {
		return minV, true
	}
	return m, true
}

func alignDecimalBoundHi(d ALPDecimal, targetScale uint8, incl bool, minV, maxV int64) (int64, bool) {
	if d.Scale > alpMaxScale {
		return 0, false
	}
	var m int64
	if targetScale >= d.Scale {
		diff := int(targetScale - d.Scale)
		mult := alpIntPow10[diff]
		if d.Mant > 0 && d.Mant > math.MaxInt64/mult {
			return maxV, true
		}
		if d.Mant < 0 && d.Mant < math.MinInt64/mult {
			return 0, false
		}
		m = d.Mant * mult
		if !incl {
			if m == math.MinInt64 {
				return 0, false
			}
			m--
		}
	} else {
		diff := int(d.Scale - targetScale)
		div := alpIntPow10[diff]
		q := d.Mant / div
		r := d.Mant % div
		if r < 0 {
			m = q - 1
		} else if r > 0 {
			m = q
		} else {
			m = q
			if !incl {
				if m == math.MinInt64 {
					return 0, false
				}
				m--
			}
		}
	}
	if m < minV {
		return 0, false
	}
	if m > maxV {
		return maxV, true
	}
	return m, true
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

func decimalValInRange(m int64, sc uint8, lo, hi ALPDecimal, loIncl, hiIncl bool) bool {
	cmp := func(a ALPDecimal, b ALPDecimal) int {
		if a.Scale == b.Scale {
			if a.Mant < b.Mant {
				return -1
			}
			if a.Mant > b.Mant {
				return 1
			}
			return 0
		}
		if a.Scale < b.Scale {
			diff := int(b.Scale - a.Scale)
			if diff <= alpMaxScale {
				mult := alpIntPow10[diff]
				if a.Mant >= 0 && a.Mant <= math.MaxInt64/mult {
					am := a.Mant * mult
					if am < b.Mant {
						return -1
					}
					if am > b.Mant {
						return 1
					}
					return 0
				}
				if a.Mant < 0 && a.Mant >= math.MinInt64/mult {
					am := a.Mant * mult
					if am < b.Mant {
						return -1
					}
					if am > b.Mant {
						return 1
					}
					return 0
				}
			}
		} else {
			diff := int(a.Scale - b.Scale)
			if diff <= alpMaxScale {
				mult := alpIntPow10[diff]
				if b.Mant >= 0 && b.Mant <= math.MaxInt64/mult {
					bm := b.Mant * mult
					if a.Mant < bm {
						return -1
					}
					if a.Mant > bm {
						return 1
					}
					return 0
				}
				if b.Mant < 0 && b.Mant >= math.MinInt64/mult {
					bm := b.Mant * mult
					if a.Mant < bm {
						return -1
					}
					if a.Mant > bm {
						return 1
					}
					return 0
				}
			}
		}
		af := float64(a.Mant) / alpPow10[a.Scale]
		bf := float64(b.Mant) / alpPow10[b.Scale]
		if af < bf {
			return -1
		}
		if af > bf {
			return 1
		}
		return 0
	}
	cur := ALPDecimal{Mant: m, Scale: sc}
	cl := cmp(cur, lo)
	if cl < 0 || (!loIncl && cl == 0) {
		return false
	}
	ch := cmp(cur, hi)
	return ch < 0 || (hiIncl && ch == 0)
}

// FilterALPDecimalRangeInto appends ascending row indices whose exact decimal
// value lies in [lo, hi] directly into dst[:0], comparing packed integer
// mantissas directly with zero ASCII formatting and zero heap allocations warm.
func (v *ALPView) FilterALPDecimalRangeInto(dst []uint32, lo, hi ALPDecimal, loIncl, hiIncl bool) ([]uint32, error) {
	if v == nil || v.mode < ALPModeDecimalRaw {
		return dst[:0], ErrALPWrongMode
	}
	dst = dst[:0]
	if v.rows == 0 || lo.Scale > alpMaxScale || hi.Scale > alpMaxScale {
		return dst, nil
	}
	if v.mode == ALPModeDecimalRaw {
		off := 0
		for i := range v.rows {
			l := int(binary.LittleEndian.Uint16(v.raw[off : off+2]))
			if decimalSpellingInRange(v.raw[off+2:off+2+l], lo, hi, loIncl, hiIncl) {
				dst = append(dst, uint32(i))
			}
			off += 2 + l
		}
		return dst, nil
	}
	mLo, okLo := alignDecimalBoundLo(lo, v.scale, loIncl, v.minVal, v.maxVal)
	mHi, okHi := alignDecimalBoundHi(hi, v.scale, hiIncl, v.minVal, v.maxVal)
	if !okLo || !okHi || mLo > mHi {
		// Check only exceptions.
		excOff := 0
		for i := range v.excCount {
			l := int(binary.LittleEndian.Uint16(v.excLens[i*2:]))
			if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
				dst = append(dst, v.excPosAt(i))
			}
			excOff += l
		}
		return dst, nil
	}
	if mLo == v.minVal && mHi == v.maxVal {
		excAt := 0
		excOff := 0
		nextExc := uint32(math.MaxUint32)
		if v.excCount > 0 {
			nextExc = v.excPosAt(0)
		}
		for r := range uint32(v.rows) {
			if r == nextExc {
				l := int(binary.LittleEndian.Uint16(v.excLens[excAt*2:]))
				if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
					dst = append(dst, r)
				}
				excOff += l
				excAt++
				if excAt < v.excCount {
					nextExc = v.excPosAt(excAt)
				} else {
					nextExc = math.MaxUint32
				}
				continue
			}
			dst = append(dst, r)
		}
		return dst, nil
	}
	span := uint64(mHi) - uint64(mLo)
	loU := uint64(mLo)
	excAt := 0
	excOff := 0
	nextExc := uint32(math.MaxUint32)
	if v.excCount > 0 {
		nextExc = v.excPosAt(0)
	}
	var buf [256]int64
	var hits [256]uint32
	if v.mode == ALPModeDecimalFOR {
		w := int(v.width)
		for start := 0; start < v.rows; start += len(buf) {
			n := min(len(buf), v.rows-start)
			at := (start / 8) * w
			bn := columnbatch.PackedByteLen(n, w)
			columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.base, w)
			if nextExc >= uint32(start+n) {
				dst = alpFilterRangeInt64Into(dst, buf[:n], uint32(start), loU, span)
				continue
			}
			h := 0
			for i := range n {
				row := uint32(start + i)
				if row == nextExc {
					l := int(binary.LittleEndian.Uint16(v.excLens[excAt*2:]))
					if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
						hits[h] = row
						h++
					}
					excOff += l
					excAt++
					if excAt < v.excCount {
						nextExc = v.excPosAt(excAt)
					} else {
						nextExc = math.MaxUint32
					}
					continue
				}
				hits[h] = row
				if uint64(buf[i])-loU <= span {
					h++
				}
			}
			if h > 0 {
				dst = append(dst, hits[:h]...)
			}
		}
		return dst, nil
	}
	w := int(v.width)
	val := v.base
	if uint32(0) == nextExc {
		l := int(binary.LittleEndian.Uint16(v.excLens[0:2]))
		if decimalSpellingInRange(v.excData[:l], lo, hi, loIncl, hiIncl) {
			dst = append(dst, 0)
		}
		excOff += l
		excAt++
		if excAt < v.excCount {
			nextExc = v.excPosAt(excAt)
		} else {
			nextExc = math.MaxUint32
		}
	} else if uint64(val)-loU <= span {
		dst = append(dst, 0)
	}
	for start := 0; start < v.rows-1; start += len(buf) {
		n := min(len(buf), v.rows-1-start)
		at := (start / 8) * w
		bn := columnbatch.PackedByteLen(n, w)
		columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.dBase, w)
		h := 0
		if nextExc >= uint32(start+1+n) {
			for i := range n {
				val += buf[i]
				hits[h] = uint32(start + i + 1)
				if uint64(val)-loU <= span {
					h++
				}
			}
			if h > 0 {
				dst = append(dst, hits[:h]...)
			}
			continue
		}
		for i := range n {
			val += buf[i]
			row := uint32(start + i + 1)
			if row == nextExc {
				l := int(binary.LittleEndian.Uint16(v.excLens[excAt*2:]))
				if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
					hits[h] = row
					h++
				}
				excOff += l
				excAt++
				if excAt < v.excCount {
					nextExc = v.excPosAt(excAt)
				} else {
					nextExc = math.MaxUint32
				}
				continue
			}
			hits[h] = row
			if uint64(val)-loU <= span {
				h++
			}
		}
		if h > 0 {
			dst = append(dst, hits[:h]...)
		}
	}
	return dst, nil
}
