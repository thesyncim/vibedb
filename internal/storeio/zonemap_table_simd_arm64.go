//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import (
	"math/bits"
	"simd/archsimd"
)

var (
	vzmFilterIntRangeImpl   = vzmFilterIntRangeNEON
	vzmFilterIntEqImpl      = vzmFilterIntEqNEON
	vzmFilterIntInImpl      = vzmFilterIntInNEON
	vzmFilterBytesEqImpl    = vzmFilterBytesEqNEON
	vzmFilterBytesRangeImpl = vzmFilterBytesRangeNEON
	vzmFilterBytesInImpl    = vzmFilterBytesInNEON
	vzmFilterIsNullImpl     = vzmFilterIsNullScalar
	vzmFilterNotNullImpl    = vzmFilterNotNullScalar
)

func bitsTrailingZeros64(x uint64) int { return bits.TrailingZeros64(x) }

func vzmEmit4x2(out []uint32, i int, m0, m1, m2, m3 archsimd.Int64x2, emit func(int)) []uint32 {
	any := m0.Or(m1).Or(m2.Or(m3))
	if any.GetElem(0)|any.GetElem(1) == 0 {
		return out
	}
	for k, m := range [4]archsimd.Int64x2{m0, m1, m2, m3} {
		idx := i + k*2
		if m.GetElem(0) != 0 {
			if emit != nil {
				emit(idx)
			} else {
				out = append(out, uint32(idx))
			}
		}
		if m.GetElem(1) != 0 {
			if emit != nil {
				emit(idx + 1)
			} else {
				out = append(out, uint32(idx+1))
			}
		}
	}
	return out
}

func vzmFilterIntRangeNEON(mins, maxs []int64, lo, hi int64, out []uint32) []uint32 {
	if len(mins) < 2 || len(maxs) < len(mins) {
		return vzmFilterIntRangeScalar(mins, maxs, lo, hi, out)
	}
	return filterLeafZonesIntRangeNEON(mins, maxs[:len(mins)], lo, hi, out)
}

func vzmFilterIntEqNEON(mins, maxs []int64, blooms []uint64, target int64, mask uint64, out []uint32) []uint32 {
	if len(mins) < 2 || len(maxs) < len(mins) || len(blooms) < len(mins) {
		return vzmFilterIntEqScalar(mins, maxs, blooms, target, mask, out)
	}
	n := len(mins)
	return filterLeafZonesIntEqNEON(mins, maxs[:n], blooms[:n], target, mask, out)
}

func vzmOrMasks(masks []uint64) uint64 {
	var u uint64
	for _, m := range masks {
		u |= m
	}
	return u
}

func vzmFilterIntInNEON(mins, maxs []int64, blooms []uint64, envMin, envMax int64, vals []int64, masks []uint64, out []uint32) []uint32 {
	n := len(mins)
	if n < 2 || len(maxs) < n || len(blooms) < n {
		return vzmFilterIntInScalar(mins, maxs, blooms, envMin, envMax, vals, masks, out)
	}
	mins, maxs, blooms = mins[:n], maxs[:n], blooms[:n]
	unionMask := vzmOrMasks(masks)
	vEnvMin, vEnvMax := archsimd.BroadcastInt64x2(envMin), archsimd.BroadcastInt64x2(envMax)
	vUnion, vZero := archsimd.BroadcastUint64x2(unionMask), archsimd.BroadcastUint64x2(0)
	check := func(idx int) {
		mn, mx, bl := mins[idx], maxs[idx], blooms[idx]
		for j, v := range vals {
			if v >= mn && v <= mx && bl&masks[j] == masks[j] {
				out = append(out, uint32(idx))
				return
			}
		}
	}
	cand2 := func(j int) archsimd.Int64x2 {
		return archsimd.LoadInt64x2Array((*[2]int64)(maxs[j:])).GreaterEqual(vEnvMin).
			And(archsimd.LoadInt64x2Array((*[2]int64)(mins[j:])).LessEqual(vEnvMax)).
			And(archsimd.LoadUint64x2Array((*[2]uint64)(blooms[j:])).And(vUnion).NotEqual(vZero)).ToInt64x2()
	}
	i := 0
	for ; n-i >= 8; i += 8 {
		vzmEmit4x2(nil, i, cand2(i), cand2(i+2), cand2(i+4), cand2(i+6), check)
	}
	for ; n-i >= 2; i += 2 {
		c := cand2(i)
		if c.GetElem(0) != 0 {
			check(i)
		}
		if c.GetElem(1) != 0 {
			check(i + 1)
		}
	}
	for ; i < n; i++ {
		if maxs[i] >= envMin && mins[i] <= envMax && blooms[i]&unionMask != 0 {
			check(i)
		}
	}
	return out
}

func vzmFilterBytesEqNEON(min8s, max8s, blooms []uint64, target, mask uint64, out []uint32) []uint32 {
	n := len(min8s)
	if n < 2 || len(max8s) < n || len(blooms) < n {
		return vzmFilterBytesEqScalar(min8s, max8s, blooms, target, mask, out)
	}
	min8s, max8s, blooms = min8s[:n], max8s[:n], blooms[:n]
	vTarget, vMask := archsimd.BroadcastUint64x2(target), archsimd.BroadcastUint64x2(mask)
	cand2 := func(j int) archsimd.Int64x2 {
		return archsimd.LoadUint64x2Array((*[2]uint64)(min8s[j:])).LessEqual(vTarget).
			And(archsimd.LoadUint64x2Array((*[2]uint64)(max8s[j:])).GreaterEqual(vTarget)).
			And(archsimd.LoadUint64x2Array((*[2]uint64)(blooms[j:])).And(vMask).Equal(vMask)).ToInt64x2()
	}
	i := 0
	for ; n-i >= 8; i += 8 {
		out = vzmEmit4x2(out, i, cand2(i), cand2(i+2), cand2(i+4), cand2(i+6), nil)
	}
	for ; n-i >= 2; i += 2 {
		m := cand2(i)
		if m.GetElem(0) != 0 {
			out = append(out, uint32(i))
		}
		if m.GetElem(1) != 0 {
			out = append(out, uint32(i+1))
		}
	}
	for ; i < n; i++ {
		if min8s[i] <= target && max8s[i] >= target && blooms[i]&mask == mask {
			out = append(out, uint32(i))
		}
	}
	return out
}

func vzmFilterBytesRangeNEON(min8s, max8s []uint64, lo8, hi8 uint64, out []uint32) []uint32 {
	n := len(min8s)
	if n < 2 || len(max8s) < n {
		return vzmFilterBytesRangeScalar(min8s, max8s, lo8, hi8, out)
	}
	min8s, max8s = min8s[:n], max8s[:n]
	vLo, vHi := archsimd.BroadcastUint64x2(lo8), archsimd.BroadcastUint64x2(hi8)
	cand2 := func(j int) archsimd.Int64x2 {
		return archsimd.LoadUint64x2Array((*[2]uint64)(max8s[j:])).GreaterEqual(vLo).
			And(archsimd.LoadUint64x2Array((*[2]uint64)(min8s[j:])).LessEqual(vHi)).ToInt64x2()
	}
	i := 0
	for ; n-i >= 8; i += 8 {
		out = vzmEmit4x2(out, i, cand2(i), cand2(i+2), cand2(i+4), cand2(i+6), nil)
	}
	for ; n-i >= 2; i += 2 {
		m := cand2(i)
		if m.GetElem(0) != 0 {
			out = append(out, uint32(i))
		}
		if m.GetElem(1) != 0 {
			out = append(out, uint32(i+1))
		}
	}
	for ; i < n; i++ {
		if max8s[i] >= lo8 && min8s[i] <= hi8 {
			out = append(out, uint32(i))
		}
	}
	return out
}

func vzmFilterBytesInNEON(min8s, max8s, blooms []uint64, envMin, envMax uint64, pfxs, masks []uint64, out []uint32) []uint32 {
	n := len(min8s)
	if n < 2 || len(max8s) < n || len(blooms) < n {
		return vzmFilterBytesInScalar(min8s, max8s, blooms, envMin, envMax, pfxs, masks, out)
	}
	min8s, max8s, blooms = min8s[:n], max8s[:n], blooms[:n]
	unionMask := vzmOrMasks(masks)
	vEnvMin, vEnvMax := archsimd.BroadcastUint64x2(envMin), archsimd.BroadcastUint64x2(envMax)
	vUnion, vZero := archsimd.BroadcastUint64x2(unionMask), archsimd.BroadcastUint64x2(0)
	check := func(idx int) {
		mn, mx, bl := min8s[idx], max8s[idx], blooms[idx]
		for j, pfx := range pfxs {
			if pfx >= mn && pfx <= mx && bl&masks[j] == masks[j] {
				out = append(out, uint32(idx))
				return
			}
		}
	}
	cand2 := func(j int) archsimd.Int64x2 {
		return archsimd.LoadUint64x2Array((*[2]uint64)(max8s[j:])).GreaterEqual(vEnvMin).
			And(archsimd.LoadUint64x2Array((*[2]uint64)(min8s[j:])).LessEqual(vEnvMax)).
			And(archsimd.LoadUint64x2Array((*[2]uint64)(blooms[j:])).And(vUnion).NotEqual(vZero)).ToInt64x2()
	}
	i := 0
	for ; n-i >= 8; i += 8 {
		vzmEmit4x2(nil, i, cand2(i), cand2(i+2), cand2(i+4), cand2(i+6), check)
	}
	for ; n-i >= 2; i += 2 {
		c := cand2(i)
		if c.GetElem(0) != 0 {
			check(i)
		}
		if c.GetElem(1) != 0 {
			check(i + 1)
		}
	}
	for ; i < n; i++ {
		if max8s[i] >= envMin && min8s[i] <= envMax && blooms[i]&unionMask != 0 {
			check(i)
		}
	}
	return out
}
