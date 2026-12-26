//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import "simd/archsimd"

var (
	filterLeafZonesIntRangeImpl = filterLeafZonesIntRangeScalar
	filterLeafZonesIntEqImpl    = filterLeafZonesIntEqScalar
)

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	filterLeafZonesIntRangeImpl = filterLeafZonesIntRangeAVX2
	filterLeafZonesIntEqImpl = filterLeafZonesIntEqAVX2
}

func filterLeafZonesIntRangeAVX2(mins, maxs []int64, lo, hi int64, out []uint32) []uint32 {
	n := len(mins)
	if n < 4 {
		return filterLeafZonesIntRangeScalar(mins, maxs, lo, hi, out)
	}
	vLo := archsimd.BroadcastInt64x4(lo)
	vHi := archsimd.BroadcastInt64x4(hi)
	i := 0
	for n-i >= 4 {
		vmin := archsimd.LoadInt64x4Array((*[4]int64)(mins[i:]))
		vmax := archsimd.LoadInt64x4Array((*[4]int64)(maxs[i:]))
		m := vmax.GreaterEqual(vLo).And(vmin.LessEqual(vHi)).ToBits()
		if m != 0 {
			for k := range 4 {
				if m&(1<<k) != 0 {
					out = append(out, uint32(i+k))
				}
			}
		}
		i += 4
	}
	for ; i < n; i++ {
		if maxs[i] >= lo && mins[i] <= hi {
			out = append(out, uint32(i))
		}
	}
	archsimd.ClearAVXUpperBits()
	return out
}

func filterLeafZonesIntEqAVX2(mins, maxs []int64, blooms []uint64, target int64, mask uint64, out []uint32) []uint32 {
	n := len(mins)
	if n < 4 {
		return filterLeafZonesIntEqScalar(mins, maxs, blooms, target, mask, out)
	}
	vTarget := archsimd.BroadcastInt64x4(target)
	vMask := archsimd.BroadcastUint64x4(mask)
	i := 0
	for n-i >= 4 {
		vmin := archsimd.LoadInt64x4Array((*[4]int64)(mins[i:]))
		vmax := archsimd.LoadInt64x4Array((*[4]int64)(maxs[i:]))
		vbloom := archsimd.LoadUint64x4Array((*[4]uint64)(blooms[i:]))
		inRange := vmin.LessEqual(vTarget).And(vmax.GreaterEqual(vTarget))
		bloomHit := vbloom.And(vMask).Equal(vMask)
		m := inRange.And(bloomHit).ToBits()
		if m != 0 {
			for k := range 4 {
				if m&(1<<k) != 0 {
					out = append(out, uint32(i+k))
				}
			}
		}
		i += 4
	}
	for ; i < n; i++ {
		if mins[i] <= target && maxs[i] >= target && blooms[i]&mask == mask {
			out = append(out, uint32(i))
		}
	}
	archsimd.ClearAVXUpperBits()
	return out
}
