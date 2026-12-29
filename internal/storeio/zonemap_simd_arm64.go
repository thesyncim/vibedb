//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import "simd/archsimd"

var (
	filterLeafZonesIntRangeImpl = filterLeafZonesIntRangeNEON
	filterLeafZonesIntEqImpl    = filterLeafZonesIntEqNEON
)

func vzmAppendNEON4(out []uint32, i int, m0, m1, m2, m3 archsimd.Int64x2) []uint32 {
	any := m0.Or(m1).Or(m2.Or(m3))
	if any.GetElem(0)|any.GetElem(1) == 0 {
		return out
	}
	for k, m := range [4]archsimd.Int64x2{m0, m1, m2, m3} {
		if m.GetElem(0) != 0 {
			out = append(out, uint32(i+k*2))
		}
		if m.GetElem(1) != 0 {
			out = append(out, uint32(i+k*2+1))
		}
	}
	return out
}

func filterLeafZonesIntRangeNEON(mins, maxs []int64, lo, hi int64, out []uint32) []uint32 {
	n := len(mins)
	if n < 2 || len(maxs) < n {
		return filterLeafZonesIntRangeScalar(mins, maxs, lo, hi, out)
	}
	mins, maxs = mins[:n], maxs[:n]
	vLo := archsimd.BroadcastInt64x2(lo)
	vHi := archsimd.BroadcastInt64x2(hi)
	pair := func(idx int) archsimd.Int64x2 {
		return archsimd.LoadInt64x2Array((*[2]int64)(maxs[idx:])).GreaterEqual(vLo).
			And(archsimd.LoadInt64x2Array((*[2]int64)(mins[idx:])).LessEqual(vHi)).ToInt64x2()
	}
	i := 0
	for n-i >= 8 {
		out = vzmAppendNEON4(out, i, pair(i), pair(i+2), pair(i+4), pair(i+6))
		i += 8
	}
	for n-i >= 2 {
		v := pair(i)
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
	mins, maxs, blooms = mins[:n], maxs[:n], blooms[:n]
	vTarget := archsimd.BroadcastInt64x2(target)
	vMask := archsimd.BroadcastUint64x2(mask)
	pair := func(idx int) archsimd.Int64x2 {
		return archsimd.LoadInt64x2Array((*[2]int64)(mins[idx:])).LessEqual(vTarget).
			And(archsimd.LoadInt64x2Array((*[2]int64)(maxs[idx:])).GreaterEqual(vTarget)).
			And(archsimd.LoadUint64x2Array((*[2]uint64)(blooms[idx:])).And(vMask).Equal(vMask)).ToInt64x2()
	}
	i := 0
	for n-i >= 8 {
		out = vzmAppendNEON4(out, i, pair(i), pair(i+2), pair(i+4), pair(i+6))
		i += 8
	}
	for n-i >= 2 {
		v := pair(i)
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
