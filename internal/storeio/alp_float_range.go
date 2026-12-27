package storeio

import (
	"encoding/binary"
	"math"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

func alpSatisfiesLo(x, lo float64, incl bool) bool {
	if math.IsNaN(x) {
		return false
	}
	return x > lo || (incl && x == lo)
}

func alpSatisfiesHi(x, hi float64, incl bool) bool {
	if math.IsNaN(x) {
		return false
	}
	return x < hi || (incl && x == hi)
}

func alpInFloatRange(x, lo, hi float64, loIncl, hiIncl bool) bool {
	return alpSatisfiesLo(x, lo, loIncl) && alpSatisfiesHi(x, hi, hiIncl)
}

func (v *ALPView) floatRangeIntBounds(lo, hi float64, loIncl, hiIncl bool) (qLo, qHi int64, all, none bool) {
	if math.IsNaN(lo) || math.IsNaN(hi) || lo > hi || (lo == hi && (!loIncl || !hiIncl)) {
		return 0, 0, false, true
	}
	minRec := alpReconstruct(v.minVal, v.exp, v.fac)
	maxRec := alpReconstruct(v.maxVal, v.exp, v.fac)
	if !alpSatisfiesLo(maxRec, lo, loIncl) || !alpSatisfiesHi(minRec, hi, hiIncl) {
		return 0, 0, false, true
	}
	if alpSatisfiesLo(minRec, lo, loIncl) && alpSatisfiesHi(maxRec, hi, hiIncl) {
		return v.minVal, v.maxVal, true, false
	}
	// Estimate qLo / qHi using scaled float bounds, then tighten strictly with alpReconstruct.
	est := func(x float64) float64 {
		if v.exp > 0 {
			x *= alpPow10[v.exp]
		}
		if v.fac > 0 {
			x /= alpPow10[v.fac]
		}
		return x
	}
	if alpSatisfiesLo(minRec, lo, loIncl) {
		qLo = v.minVal
	} else {
		f := est(lo)
		switch {
		case math.IsInf(f, -1) || f <= float64(v.minVal):
			qLo = v.minVal
		case math.IsInf(f, 1) || f >= float64(v.maxVal):
			qLo = v.maxVal
		default:
			qLo = int64(math.Floor(f))
		}
		if qLo < v.minVal {
			qLo = v.minVal
		}
		for steps := 0; qLo <= v.maxVal && !alpSatisfiesLo(alpReconstruct(qLo, v.exp, v.fac), lo, loIncl); steps++ {
			if qLo == math.MaxInt64 {
				return 0, 0, false, true
			}
			if steps >= 64 {
				// Binary search over [qLo, v.maxVal] to avoid spinning on large float64 ULPs.
				l, r := qLo, v.maxVal
				found := false
				for l <= r {
					mid := l + (r-l)/2
					if alpSatisfiesLo(alpReconstruct(mid, v.exp, v.fac), lo, loIncl) {
						found = true
						qLo = mid
						if mid == math.MinInt64 {
							break
						}
						r = mid - 1
					} else {
						if mid == math.MaxInt64 {
							break
						}
						l = mid + 1
					}
				}
				if !found {
					return 0, 0, false, true
				}
				break
			}
			qLo++
		}
		for steps := 0; qLo > v.minVal && alpSatisfiesLo(alpReconstruct(qLo-1, v.exp, v.fac), lo, loIncl); steps++ {
			if steps >= 64 {
				l, r := v.minVal, qLo-1
				for l <= r {
					mid := l + (r-l)/2
					if alpSatisfiesLo(alpReconstruct(mid, v.exp, v.fac), lo, loIncl) {
						qLo = mid
						if mid == math.MinInt64 {
							break
						}
						r = mid - 1
					} else {
						if mid == math.MaxInt64 {
							break
						}
						l = mid + 1
					}
				}
				break
			}
			qLo--
		}
	}
	if alpSatisfiesHi(maxRec, hi, hiIncl) {
		qHi = v.maxVal
	} else {
		f := est(hi)
		switch {
		case math.IsInf(f, 1) || f >= float64(v.maxVal):
			qHi = v.maxVal
		case math.IsInf(f, -1) || f <= float64(v.minVal):
			qHi = v.minVal
		default:
			qHi = int64(math.Ceil(f))
		}
		if qHi > v.maxVal {
			qHi = v.maxVal
		}
		for steps := 0; qHi >= v.minVal && !alpSatisfiesHi(alpReconstruct(qHi, v.exp, v.fac), hi, hiIncl); steps++ {
			if qHi == math.MinInt64 {
				return 0, 0, false, true
			}
			if steps >= 64 {
				l, r := v.minVal, qHi
				found := false
				for l <= r {
					mid := l + (r-l)/2
					if alpSatisfiesHi(alpReconstruct(mid, v.exp, v.fac), hi, hiIncl) {
						found = true
						qHi = mid
						if mid == math.MaxInt64 {
							break
						}
						l = mid + 1
					} else {
						if mid == math.MinInt64 {
							break
						}
						r = mid - 1
					}
				}
				if !found {
					return 0, 0, false, true
				}
				break
			}
			qHi--
		}
		for steps := 0; qHi < v.maxVal && alpSatisfiesHi(alpReconstruct(qHi+1, v.exp, v.fac), hi, hiIncl); steps++ {
			if steps >= 64 {
				l, r := qHi+1, v.maxVal
				for l <= r {
					mid := l + (r-l)/2
					if alpSatisfiesHi(alpReconstruct(mid, v.exp, v.fac), hi, hiIncl) {
						qHi = mid
						if mid == math.MaxInt64 {
							break
						}
						l = mid + 1
					} else {
						if mid == math.MinInt64 {
							break
						}
						r = mid - 1
					}
				}
				break
			}
			qHi++
		}
	}
	if qLo > qHi {
		return 0, 0, false, true
	}
	return qLo, qHi, false, false
}

func alpCountRangeInt64Scalar(src []int64, loU, span uint64) int {
	matched := 0
	i := 0
	for ; i+4 <= len(src); i += 4 {
		if uint64(src[i])-loU <= span {
			matched++
		}
		if uint64(src[i+1])-loU <= span {
			matched++
		}
		if uint64(src[i+2])-loU <= span {
			matched++
		}
		if uint64(src[i+3])-loU <= span {
			matched++
		}
	}
	for ; i < len(src); i++ {
		if uint64(src[i])-loU <= span {
			matched++
		}
	}
	return matched
}

// alpFilterRangeInt64Into appends matching row indices (start+i) where
// uint64(src[i])-loU <= span into dst using a branchless stack staging buffer
// (zero heap allocations when cap(dst) >= matches, zero per-match cap check).
func alpFilterRangeInt64Into(dst []uint32, src []int64, start uint32, loU, span uint64) []uint32 {
	var hits [256]uint32
	for off := 0; off < len(src); off += len(hits) {
		chunk := src[off:min(off+len(hits), len(src))]
		base := start + uint32(off)
		h := 0
		i := 0
		n := len(chunk)
		for ; i+4 <= n; i += 4 {
			hits[h] = base + uint32(i)
			if uint64(chunk[i])-loU <= span {
				h++
			}
			hits[h] = base + uint32(i+1)
			if uint64(chunk[i+1])-loU <= span {
				h++
			}
			hits[h] = base + uint32(i+2)
			if uint64(chunk[i+2])-loU <= span {
				h++
			}
			hits[h] = base + uint32(i+3)
			if uint64(chunk[i+3])-loU <= span {
				h++
			}
		}
		for ; i < n; i++ {
			hits[h] = base + uint32(i)
			if uint64(chunk[i])-loU <= span {
				h++
			}
		}
		if h > 0 {
			dst = append(dst, hits[:h]...)
		}
	}
	return dst
}

// CountALPFloat64Range counts rows in [lo, hi] directly over compressed integer
// payloads (plus the tiny exception list) with zero float multiplies and zero
// heap allocations warm.
func (v *ALPView) CountALPFloat64Range(lo, hi float64, loIncl, hiIncl bool) (int, error) {
	if v == nil || v.mode >= ALPModeDecimalRaw {
		return 0, ErrALPWrongMode
	}
	if v.rows == 0 || math.IsNaN(lo) || math.IsNaN(hi) || lo > hi || (lo == hi && (!loIncl || !hiIncl)) {
		return 0, nil
	}
	if v.mode == ALPModeFloat64Raw {
		matched := 0
		for i := range v.rows {
			x := math.Float64frombits(binary.LittleEndian.Uint64(v.raw[i*8:]))
			if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
				matched++
			}
		}
		return matched, nil
	}
	qLo, qHi, all, none := v.floatRangeIntBounds(lo, hi, loIncl, hiIncl)
	if none {
		matched := 0
		for i := range v.excCount {
			x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[i*8:]))
			if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
				matched++
			}
		}
		return matched, nil
	}
	if all {
		matched := v.rows - v.excCount
		for i := range v.excCount {
			x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[i*8:]))
			if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
				matched++
			}
		}
		return matched, nil
	}
	span := uint64(qHi) - uint64(qLo)
	loU := uint64(qLo)
	matched := 0
	excAt := 0
	nextExc := uint32(math.MaxUint32)
	if v.excCount > 0 {
		nextExc = v.excPosAt(0)
	}
	var buf [256]int64
	if v.mode == ALPModeFloat64FOR {
		w := int(v.width)
		for start := 0; start < v.rows; start += len(buf) {
			n := min(len(buf), v.rows-start)
			at := (start / 8) * w
			bn := columnbatch.PackedByteLen(n, w)
			columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.base, w)
			if nextExc >= uint32(start+n) {
				matched += alpCountRangeInt64SIMD(buf[:n], loU, span)
				continue
			}
			for i := range n {
				row := uint32(start + i)
				if row == nextExc {
					x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[excAt*8:]))
					if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
						matched++
					}
					excAt++
					if excAt < v.excCount {
						nextExc = v.excPosAt(excAt)
					} else {
						nextExc = math.MaxUint32
					}
					continue
				}
				if uint64(buf[i])-loU <= span {
					matched++
				}
			}
		}
		return matched, nil
	}
	// Delta mode.
	w := int(v.width)
	val := v.base
	if uint32(0) == nextExc {
		x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[0:8]))
		if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
			matched++
		}
		excAt++
		if excAt < v.excCount {
			nextExc = v.excPosAt(excAt)
		} else {
			nextExc = math.MaxUint32
		}
	} else if uint64(val)-loU <= span {
		matched++
	}
	for start := 0; start < v.rows-1; start += len(buf) {
		n := min(len(buf), v.rows-1-start)
		at := (start / 8) * w
		bn := columnbatch.PackedByteLen(n, w)
		columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.dBase, w)
		if nextExc >= uint32(start+1+n) {
			for i := range n {
				val += buf[i]
				if uint64(val)-loU <= span {
					matched++
				}
			}
			continue
		}
		for i := range n {
			val += buf[i]
			row := uint32(start + i + 1)
			if row == nextExc {
				x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[excAt*8:]))
				if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
					matched++
				}
				excAt++
				if excAt < v.excCount {
					nextExc = v.excPosAt(excAt)
				} else {
					nextExc = math.MaxUint32
				}
				continue
			}
			if uint64(val)-loU <= span {
				matched++
			}
		}
	}
	return matched, nil
}

// FilterALPFloat64RangeInto appends ascending row indices whose float64 value
// falls in [lo, hi] directly into dst[:0], filtering packed integers with zero
// float multiplies and checking exceptions inline. Zero heap allocations warm.
func (v *ALPView) FilterALPFloat64RangeInto(dst []uint32, lo, hi float64, loIncl, hiIncl bool) ([]uint32, error) {
	if v == nil || v.mode >= ALPModeDecimalRaw {
		return dst[:0], ErrALPWrongMode
	}
	dst = dst[:0]
	if v.rows == 0 || math.IsNaN(lo) || math.IsNaN(hi) || lo > hi || (lo == hi && (!loIncl || !hiIncl)) {
		return dst, nil
	}
	if v.mode == ALPModeFloat64Raw {
		var hits [256]uint32
		h := 0
		for i := range v.rows {
			x := math.Float64frombits(binary.LittleEndian.Uint64(v.raw[i*8:]))
			hits[h] = uint32(i)
			if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
				h++
				if h == len(hits) {
					dst = append(dst, hits[:]...)
					h = 0
				}
			}
		}
		if h > 0 {
			dst = append(dst, hits[:h]...)
		}
		return dst, nil
	}
	qLo, qHi, all, none := v.floatRangeIntBounds(lo, hi, loIncl, hiIncl)
	if none {
		for i := range v.excCount {
			x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[i*8:]))
			if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
				dst = append(dst, v.excPosAt(i))
			}
		}
		return dst, nil
	}
	if all {
		excAt := 0
		nextExc := uint32(math.MaxUint32)
		if v.excCount > 0 {
			nextExc = v.excPosAt(0)
		}
		for r := range uint32(v.rows) {
			if r == nextExc {
				x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[excAt*8:]))
				if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
					dst = append(dst, r)
				}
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
	span := uint64(qHi) - uint64(qLo)
	loU := uint64(qLo)
	excAt := 0
	nextExc := uint32(math.MaxUint32)
	if v.excCount > 0 {
		nextExc = v.excPosAt(0)
	}
	var buf [256]int64
	var hits [256]uint32
	if v.mode == ALPModeFloat64FOR {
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
					x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[excAt*8:]))
					if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
						hits[h] = row
						h++
					}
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
		x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[0:8]))
		if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
			dst = append(dst, 0)
		}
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
				x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[excAt*8:]))
				if alpInFloatRange(x, lo, hi, loIncl, hiIncl) {
					hits[h] = row
					h++
				}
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
