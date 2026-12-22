//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import "simd/archsimd"

var (
	filterLeafZonesIntRangeImpl = filterLeafZonesIntRangeNEON
	filterLeafZonesIntEqImpl    = filterLeafZonesIntEqNEON
)

func filterLeafZonesIntRangeNEON(mins, maxs []int64, lo, hi int64, out []uint32) []uint32 {
	n := len(mins)
	if n < 2 {
		return filterLeafZonesIntRangeScalar(mins, maxs, lo, hi, out)
	}
	vLo := archsimd.BroadcastInt64x2(lo)
	vHi := archsimd.BroadcastInt64x2(hi)
	i := 0
	for n-i >= 2 {
		vmin := archsimd.LoadInt64x2Array((*[2]int64)(mins[i:]))
		vmax := archsimd.LoadInt64x2Array((*[2]int64)(maxs[i:]))
		match := vmax.GreaterEqual(vLo).And(vmin.LessEqual(vHi))
		v := match.ToInt64x2()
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
	if n < 2 {
		return filterLeafZonesIntEqScalar(mins, maxs, blooms, target, mask, out)
	}
	vTarget := archsimd.BroadcastInt64x2(target)
	vMask := archsimd.BroadcastUint64x2(mask)
	i := 0
	for n-i >= 2 {
		vmin := archsimd.LoadInt64x2Array((*[2]int64)(mins[i:]))
		vmax := archsimd.LoadInt64x2Array((*[2]int64)(maxs[i:]))
		vbloom := archsimd.LoadUint64x2Array((*[2]uint64)(blooms[i:]))
		inRange := vmin.LessEqual(vTarget).And(vmax.GreaterEqual(vTarget))
		bloomHit := vbloom.And(vMask).Equal(vMask)
		match := inRange.And(bloomHit)
		v := match.ToInt64x2()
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
