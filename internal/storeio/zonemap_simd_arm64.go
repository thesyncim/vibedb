//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import "simd/archsimd"

var (
	filterLeafZonesIntRangeImpl = filterLeafZonesIntRangeNEON
	filterLeafZonesIntEqImpl    = filterLeafZonesIntEqNEON
)

func filterLeafZonesIntRangeNEON(mins, maxs []int64, lo, hi int64, out []uint32) []uint32 {
	n := len(mins)
	if n < 2 || len(maxs) < n {
		return filterLeafZonesIntRangeScalar(mins, maxs, lo, hi, out)
	}
	mins = mins[:n]
	maxs = maxs[:n]
	vLo := archsimd.BroadcastInt64x2(lo)
	vHi := archsimd.BroadcastInt64x2(hi)
	i := 0
	for n-i >= 8 {
		m0 := archsimd.LoadInt64x2Array((*[2]int64)(maxs[i:])).GreaterEqual(vLo).And(archsimd.LoadInt64x2Array((*[2]int64)(mins[i:])).LessEqual(vHi)).ToInt64x2()
		m1 := archsimd.LoadInt64x2Array((*[2]int64)(maxs[i+2:])).GreaterEqual(vLo).And(archsimd.LoadInt64x2Array((*[2]int64)(mins[i+2:])).LessEqual(vHi)).ToInt64x2()
		m2 := archsimd.LoadInt64x2Array((*[2]int64)(maxs[i+4:])).GreaterEqual(vLo).And(archsimd.LoadInt64x2Array((*[2]int64)(mins[i+4:])).LessEqual(vHi)).ToInt64x2()
		m3 := archsimd.LoadInt64x2Array((*[2]int64)(maxs[i+6:])).GreaterEqual(vLo).And(archsimd.LoadInt64x2Array((*[2]int64)(mins[i+6:])).LessEqual(vHi)).ToInt64x2()
		any := m0.Or(m1).Or(m2.Or(m3))
		if any.GetElem(0)|any.GetElem(1) != 0 {
			if m0.GetElem(0) != 0 {
				out = append(out, uint32(i))
			}
			if m0.GetElem(1) != 0 {
				out = append(out, uint32(i+1))
			}
			if m1.GetElem(0) != 0 {
				out = append(out, uint32(i+2))
			}
			if m1.GetElem(1) != 0 {
				out = append(out, uint32(i+3))
			}
			if m2.GetElem(0) != 0 {
				out = append(out, uint32(i+4))
			}
			if m2.GetElem(1) != 0 {
				out = append(out, uint32(i+5))
			}
			if m3.GetElem(0) != 0 {
				out = append(out, uint32(i+6))
			}
			if m3.GetElem(1) != 0 {
				out = append(out, uint32(i+7))
			}
		}
		i += 8
	}
	for n-i >= 2 {
		vmin := archsimd.LoadInt64x2Array((*[2]int64)(mins[i:]))
		vmax := archsimd.LoadInt64x2Array((*[2]int64)(maxs[i:]))
		v := vmax.GreaterEqual(vLo).And(vmin.LessEqual(vHi)).ToInt64x2()
		if v.GetElem(0) != 0 {
			out = append(out, uint32(i))
		}
		if v.GetElem(1) != 0 {
			out = append(out, uint32(i+1))
		}
		i += 2
	}
	for ; i < n; i++ {
		if maxs[i] >= lo && mins[i] <= hi {
			out = append(out, uint32(i))
		}
	}
	return out
}

func filterLeafZonesIntEqNEON(mins, maxs []int64, blooms []uint64, target int64, mask uint64, out []uint32) []uint32 {
	n := len(mins)
	if n < 2 || len(maxs) < n || len(blooms) < n {
		return filterLeafZonesIntEqScalar(mins, maxs, blooms, target, mask, out)
	}
	mins = mins[:n]
	maxs = maxs[:n]
	blooms = blooms[:n]
	vTarget := archsimd.BroadcastInt64x2(target)
	vMask := archsimd.BroadcastUint64x2(mask)
	i := 0
	for n-i >= 8 {
		m0 := archsimd.LoadInt64x2Array((*[2]int64)(mins[i:])).LessEqual(vTarget).And(archsimd.LoadInt64x2Array((*[2]int64)(maxs[i:])).GreaterEqual(vTarget)).And(archsimd.LoadUint64x2Array((*[2]uint64)(blooms[i:])).And(vMask).Equal(vMask)).ToInt64x2()
		m1 := archsimd.LoadInt64x2Array((*[2]int64)(mins[i+2:])).LessEqual(vTarget).And(archsimd.LoadInt64x2Array((*[2]int64)(maxs[i+2:])).GreaterEqual(vTarget)).And(archsimd.LoadUint64x2Array((*[2]uint64)(blooms[i+2:])).And(vMask).Equal(vMask)).ToInt64x2()
		m2 := archsimd.LoadInt64x2Array((*[2]int64)(mins[i+4:])).LessEqual(vTarget).And(archsimd.LoadInt64x2Array((*[2]int64)(maxs[i+4:])).GreaterEqual(vTarget)).And(archsimd.LoadUint64x2Array((*[2]uint64)(blooms[i+4:])).And(vMask).Equal(vMask)).ToInt64x2()
		m3 := archsimd.LoadInt64x2Array((*[2]int64)(mins[i+6:])).LessEqual(vTarget).And(archsimd.LoadInt64x2Array((*[2]int64)(maxs[i+6:])).GreaterEqual(vTarget)).And(archsimd.LoadUint64x2Array((*[2]uint64)(blooms[i+6:])).And(vMask).Equal(vMask)).ToInt64x2()
		any := m0.Or(m1).Or(m2.Or(m3))
		if any.GetElem(0)|any.GetElem(1) != 0 {
			if m0.GetElem(0) != 0 {
				out = append(out, uint32(i))
			}
			if m0.GetElem(1) != 0 {
				out = append(out, uint32(i+1))
			}
			if m1.GetElem(0) != 0 {
				out = append(out, uint32(i+2))
			}
			if m1.GetElem(1) != 0 {
				out = append(out, uint32(i+3))
			}
			if m2.GetElem(0) != 0 {
				out = append(out, uint32(i+4))
			}
			if m2.GetElem(1) != 0 {
				out = append(out, uint32(i+5))
			}
			if m3.GetElem(0) != 0 {
				out = append(out, uint32(i+6))
			}
			if m3.GetElem(1) != 0 {
				out = append(out, uint32(i+7))
			}
		}
		i += 8
	}
	for n-i >= 2 {
		vmin := archsimd.LoadInt64x2Array((*[2]int64)(mins[i:]))
		vmax := archsimd.LoadInt64x2Array((*[2]int64)(maxs[i:]))
		vbloom := archsimd.LoadUint64x2Array((*[2]uint64)(blooms[i:]))
		inRange := vmin.LessEqual(vTarget).And(vmax.GreaterEqual(vTarget))
		bloomHit := vbloom.And(vMask).Equal(vMask)
		v := inRange.And(bloomHit).ToInt64x2()
		if v.GetElem(0) != 0 {
			out = append(out, uint32(i))
		}
		if v.GetElem(1) != 0 {
			out = append(out, uint32(i+1))
		}
		i += 2
	}
	for ; i < n; i++ {
		if mins[i] <= target && maxs[i] >= target && blooms[i]&mask == mask {
			out = append(out, uint32(i))
		}
	}
	return out
}
