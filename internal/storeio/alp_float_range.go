package storeio

import (
	"encoding/binary"
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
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

func alpBinarySearchMin(l, r int64, pred func(int64) bool) (int64, bool) {
	best, found := int64(0), false
	for l <= r {
		mid := l + (r-l)/2
		if pred(mid) {
			best, found = mid, true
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
	return best, found
}

func alpBinarySearchMax(l, r int64, pred func(int64) bool) (int64, bool) {
	best, found := int64(0), false
	for l <= r {
		mid := l + (r-l)/2
		if pred(mid) {
			best, found = mid, true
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
	return best, found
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
	est := func(x float64) float64 {
		if v.exp > 0 {
			x *= alpPow10[v.exp]
		}
		if v.fac > 0 {
			x /= alpPow10[v.fac]
		}
		return x
	}
	satLo := func(q int64) bool { return alpSatisfiesLo(alpReconstruct(q, v.exp, v.fac), lo, loIncl) }
	satHi := func(q int64) bool { return alpSatisfiesHi(alpReconstruct(q, v.exp, v.fac), hi, hiIncl) }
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
			qLo = max(int64(math.Floor(f)), v.minVal)
		}
		for steps := 0; qLo <= v.maxVal && !satLo(qLo); steps++ {
			if qLo == math.MaxInt64 {
				return 0, 0, false, true
			}
			if steps >= 64 {
				var ok bool
				if qLo, ok = alpBinarySearchMin(qLo, v.maxVal, satLo); !ok {
					return 0, 0, false, true
				}
				break
			}
			qLo++
		}
		for steps := 0; qLo > v.minVal && satLo(qLo-1); steps++ {
			if steps >= 64 {
				qLo, _ = alpBinarySearchMin(v.minVal, qLo-1, satLo)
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
			qHi = min(int64(math.Ceil(f)), v.maxVal)
		}
		for steps := 0; qHi >= v.minVal && !satHi(qHi); steps++ {
			if qHi == math.MinInt64 {
				return 0, 0, false, true
			}
			if steps >= 64 {
				var ok bool
				if qHi, ok = alpBinarySearchMax(v.minVal, qHi, satHi); !ok {
					return 0, 0, false, true
				}
				break
			}
			qHi--
		}
		for steps := 0; qHi < v.maxVal && satHi(qHi+1); steps++ {
			if steps >= 64 {
				qHi, _ = alpBinarySearchMax(qHi+1, v.maxVal, satHi)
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

func (v *ALPView) nextExcAfter(excAt int) (int, uint32) {
	excAt++
	if excAt < v.excCount {
		return excAt, v.excPosAt(excAt)
	}
	return excAt, math.MaxUint32
}

func (v *ALPView) firstExc() (int, uint32) {
	if v.excCount > 0 {
		return 0, v.excPosAt(0)
	}
	return 0, math.MaxUint32
}

func (v *ALPView) evalCompressedRange(
	dst []uint32,
	isDelta, all, collect, useSIMDCount bool,
	qLo, qHi int64,
	excMatches func(excAt int) bool,
) ([]uint32, int) {
	matched := 0
	emit := func(r uint32) {
		if collect {
			dst = append(dst, r)
		} else {
			matched++
		}
	}
	excAt, nextExc := v.firstExc()
	checkExc := func() bool {
		hit := excMatches(excAt)
		excAt, nextExc = v.nextExcAfter(excAt)
		return hit
	}
	if all {
		if !collect {
			matched = v.rows - v.excCount
			for i := range v.excCount {
				if excMatches(i) {
					matched++
				}
			}
			return dst, matched
		}
		for r := range uint32(v.rows) {
			if r == nextExc {
				if checkExc() {
					dst = append(dst, r)
				}
				continue
			}
			dst = append(dst, r)
		}
		return dst, matched
	}
	span := uint64(qHi) - uint64(qLo)
	loU := uint64(qLo)
	w := int(v.width)
	var buf [256]int64
	var hits [256]uint32
	if !isDelta {
		for start := 0; start < v.rows; start += len(buf) {
			n := min(len(buf), v.rows-start)
			at := (start / 8) * w
			columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+columnbatch.PackedByteLen(n, w)], v.base, w)
			if nextExc >= uint32(start+n) && (collect || useSIMDCount) {
				if collect {
					dst = alpFilterRangeInt64Into(dst, buf[:n], uint32(start), loU, span)
				} else {
					matched += alpCountRangeInt64SIMD(buf[:n], loU, span)
				}
				continue
			}
			h := 0
			for i := range n {
				row := uint32(start + i)
				hit := uint64(buf[i])-loU <= span
				if row == nextExc {
					hit = checkExc()
				}
				if hit {
					if collect {
						hits[h] = row
						h++
					} else {
						matched++
					}
				}
			}
			if collect && h > 0 {
				dst = append(dst, hits[:h]...)
			}
		}
		return dst, matched
	}
	val := v.base
	if nextExc == 0 {
		if checkExc() {
			emit(0)
		}
	} else if uint64(val)-loU <= span {
		emit(0)
	}
	for start := 0; start < v.rows-1; start += len(buf) {
		n := min(len(buf), v.rows-1-start)
		at := (start / 8) * w
		columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+columnbatch.PackedByteLen(n, w)], v.dBase, w)
		h := 0
		for i := range n {
			val += buf[i]
			row := uint32(start + i + 1)
			hit := uint64(val)-loU <= span
			if row == nextExc {
				hit = checkExc()
			}
			if hit {
				if collect {
					hits[h] = row
					h++
				} else {
					matched++
				}
			}
		}
		if collect && h > 0 {
			dst = append(dst, hits[:h]...)
		}
	}
	return dst, matched
}

func (v *ALPView) scanFloatRange(dst []uint32, lo, hi float64, loIncl, hiIncl, collect bool) ([]uint32, int, error) {
	if v == nil || v.mode >= ALPModeDecimalRaw {
		return dst[:0], 0, ErrALPWrongMode
	}
	if collect {
		dst = dst[:0]
	}
	if v.rows == 0 || math.IsNaN(lo) || math.IsNaN(hi) || lo > hi || (lo == hi && (!loIncl || !hiIncl)) {
		return dst, 0, nil
	}
	matched := 0
	if v.mode == ALPModeFloat64Raw {
		for i := range v.rows {
			if alpInFloatRange(math.Float64frombits(binary.LittleEndian.Uint64(v.raw[i*8:])), lo, hi, loIncl, hiIncl) {
				if collect {
					dst = append(dst, uint32(i))
				} else {
					matched++
				}
			}
		}
		return dst, matched, nil
	}
	qLo, qHi, all, none := v.floatRangeIntBounds(lo, hi, loIncl, hiIncl)
	if none {
		for i := range v.excCount {
			if alpInFloatRange(math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[i*8:])), lo, hi, loIncl, hiIncl) {
				if collect {
					dst = append(dst, v.excPosAt(i))
				} else {
					matched++
				}
			}
		}
		return dst, matched, nil
	}
	out, n := v.evalCompressedRange(dst, v.mode == ALPModeFloat64Delta, all, collect, true, qLo, qHi, func(excAt int) bool {
		x := math.Float64frombits(binary.LittleEndian.Uint64(v.excBits[excAt*8:]))
		return alpInFloatRange(x, lo, hi, loIncl, hiIncl)
	})
	return out, n, nil
}

// CountALPFloat64Range counts rows in [lo, hi] directly over compressed integer
// payloads (plus the tiny exception list) with zero float multiplies and zero
// heap allocations warm.
func (v *ALPView) CountALPFloat64Range(lo, hi float64, loIncl, hiIncl bool) (int, error) {
	_, matched, err := v.scanFloatRange(nil, lo, hi, loIncl, hiIncl, false)
	return matched, err
}

// FilterALPFloat64RangeInto appends ascending row indices whose float64 value
// falls in [lo, hi] directly into dst[:0], filtering packed integers with zero
// float multiplies and checking exceptions inline. Zero heap allocations warm.
func (v *ALPView) FilterALPFloat64RangeInto(dst []uint32, lo, hi float64, loIncl, hiIncl bool) ([]uint32, error) {
	out, _, err := v.scanFloatRange(dst, lo, hi, loIncl, hiIncl, true)
	return out, err
}
