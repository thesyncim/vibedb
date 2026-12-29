//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import "simd/archsimd"

var (
	vzmFilterIntRangeImpl   = vzmFilterIntRangeScalar
	vzmFilterIntEqImpl      = vzmFilterIntEqScalar
	vzmFilterIntInImpl      = vzmFilterIntInScalar
	vzmFilterBytesEqImpl    = vzmFilterBytesEqScalar
	vzmFilterBytesRangeImpl = vzmFilterBytesRangeScalar
	vzmFilterBytesInImpl    = vzmFilterBytesInScalar
	vzmFilterIsNullImpl     = vzmFilterIsNullScalar
	vzmFilterNotNullImpl    = vzmFilterNotNullScalar
)

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	vzmFilterIntRangeImpl = vzmFilterIntRangeAVX2
	vzmFilterIntEqImpl = vzmFilterIntEqAVX2
	vzmFilterIntInImpl = vzmFilterIntInAVX2
	vzmFilterBytesEqImpl = vzmFilterBytesEqAVX2
	vzmFilterBytesRangeImpl = vzmFilterBytesRangeAVX2
	vzmFilterBytesInImpl = vzmFilterBytesInAVX2
}

func vzmAppendMask4(out []uint32, base int, m uint8) []uint32 {
	for k := range 4 {
		if m&(1<<k) != 0 {
			out = append(out, uint32(base+k))
		}
	}
	return out
}

func vzmFilterIntRangeAVX2(mins, maxs []int64, lo, hi int64, out []uint32) []uint32 {
	n := len(mins)
	if n < 4 {
		return vzmFilterIntRangeScalar(mins, maxs, lo, hi, out)
	}
	vLo, vHi := archsimd.BroadcastInt64x4(lo), archsimd.BroadcastInt64x4(hi)
	i := 0
	for ; n-i >= 4; i += 4 {
		vmin := archsimd.LoadInt64x4Array((*[4]int64)(mins[i:]))
		vmax := archsimd.LoadInt64x4Array((*[4]int64)(maxs[i:]))
		if m := vmax.GreaterEqual(vLo).And(vmin.LessEqual(vHi)).ToBits(); m != 0 {
			out = vzmAppendMask4(out, i, m)
		}
	}
	for ; i < n; i++ {
		if maxs[i] >= lo && mins[i] <= hi {
			out = append(out, uint32(i))
		}
	}
	archsimd.ClearAVXUpperBits()
	return out
}

func vzmFilterIntEqAVX2(mins, maxs []int64, blooms []uint64, target int64, mask uint64, out []uint32) []uint32 {
	n := len(mins)
	if n < 4 {
		return vzmFilterIntEqScalar(mins, maxs, blooms, target, mask, out)
	}
	vTarget := archsimd.BroadcastInt64x4(target)
	vMask := archsimd.BroadcastUint64x4(mask)
	i := 0
	for ; n-i >= 4; i += 4 {
		vmin := archsimd.LoadInt64x4Array((*[4]int64)(mins[i:]))
		vmax := archsimd.LoadInt64x4Array((*[4]int64)(maxs[i:]))
		vbl := archsimd.LoadUint64x4Array((*[4]uint64)(blooms[i:]))
		if m := vmin.LessEqual(vTarget).And(vmax.GreaterEqual(vTarget)).And(vbl.And(vMask).Equal(vMask)).ToBits(); m != 0 {
			out = vzmAppendMask4(out, i, m)
		}
	}
	for ; i < n; i++ {
		if mins[i] <= target && maxs[i] >= target && blooms[i]&mask == mask {
			out = append(out, uint32(i))
		}
	}
	archsimd.ClearAVXUpperBits()
	return out
}

func vzmFilterIntInAVX2(mins, maxs []int64, blooms []uint64, envMin, envMax int64, vals []int64, masks []uint64, out []uint32) []uint32 {
	n := len(mins)
	if n < 4 {
		return vzmFilterIntInScalar(mins, maxs, blooms, envMin, envMax, vals, masks, out)
	}
	unionMask := vzmOrMasks(masks)
	vEnvMin, vEnvMax := archsimd.BroadcastInt64x4(envMin), archsimd.BroadcastInt64x4(envMax)
	vUnion, vZero := archsimd.BroadcastUint64x4(unionMask), archsimd.BroadcastUint64x4(0)
	check := func(idx int) {
		mn, mx, bl := mins[idx], maxs[idx], blooms[idx]
		for j, v := range vals {
			if v >= mn && v <= mx && bl&masks[j] == masks[j] {
				out = append(out, uint32(idx))
				return
			}
		}
	}
	i := 0
	for ; n-i >= 4; i += 4 {
		vmin := archsimd.LoadInt64x4Array((*[4]int64)(mins[i:]))
		vmax := archsimd.LoadInt64x4Array((*[4]int64)(maxs[i:]))
		vbl := archsimd.LoadUint64x4Array((*[4]uint64)(blooms[i:]))
		inEnv := vmax.GreaterEqual(vEnvMin).And(vmin.LessEqual(vEnvMax)).ToBits()
		cand := inEnv &^ vbl.And(vUnion).Equal(vZero).ToBits()
		for k := range 4 {
			if cand&(1<<k) != 0 {
				check(i + k)
			}
		}
	}
	for ; i < n; i++ {
		if maxs[i] >= envMin && mins[i] <= envMax && blooms[i]&unionMask != 0 {
			check(i)
		}
	}
	archsimd.ClearAVXUpperBits()
	return out
}

func vzmFilterBytesEqAVX2(min8s, max8s, blooms []uint64, target, mask uint64, out []uint32) []uint32 {
	n := len(min8s)
	if n < 4 {
		return vzmFilterBytesEqScalar(min8s, max8s, blooms, target, mask, out)
	}
	vTarget := archsimd.BroadcastUint64x4(target)
	vMask := archsimd.BroadcastUint64x4(mask)
	i := 0
	for ; n-i >= 4; i += 4 {
		vmin := archsimd.LoadUint64x4Array((*[4]uint64)(min8s[i:]))
		vmax := archsimd.LoadUint64x4Array((*[4]uint64)(max8s[i:]))
		vbl := archsimd.LoadUint64x4Array((*[4]uint64)(blooms[i:]))
		if m := vmin.LessEqual(vTarget).And(vmax.GreaterEqual(vTarget)).And(vbl.And(vMask).Equal(vMask)).ToBits(); m != 0 {
			out = vzmAppendMask4(out, i, m)
		}
	}
	for ; i < n; i++ {
		if min8s[i] <= target && max8s[i] >= target && blooms[i]&mask == mask {
			out = append(out, uint32(i))
		}
	}
	archsimd.ClearAVXUpperBits()
	return out
}

func vzmFilterBytesRangeAVX2(min8s, max8s []uint64, lo8, hi8 uint64, out []uint32) []uint32 {
	n := len(min8s)
	if n < 4 {
		return vzmFilterBytesRangeScalar(min8s, max8s, lo8, hi8, out)
	}
	vLo := archsimd.BroadcastUint64x4(lo8)
	vHi := archsimd.BroadcastUint64x4(hi8)
	i := 0
	for ; n-i >= 4; i += 4 {
		vmin := archsimd.LoadUint64x4Array((*[4]uint64)(min8s[i:]))
		vmax := archsimd.LoadUint64x4Array((*[4]uint64)(max8s[i:]))
		if m := vmax.GreaterEqual(vLo).And(vmin.LessEqual(vHi)).ToBits(); m != 0 {
			out = vzmAppendMask4(out, i, m)
		}
	}
	for ; i < n; i++ {
		if max8s[i] >= lo8 && min8s[i] <= hi8 {
			out = append(out, uint32(i))
		}
	}
	archsimd.ClearAVXUpperBits()
	return out
}

func vzmFilterBytesInAVX2(min8s, max8s, blooms []uint64, envMin, envMax uint64, pfxs, masks []uint64, out []uint32) []uint32 {
	n := len(min8s)
	if n < 4 {
		return vzmFilterBytesInScalar(min8s, max8s, blooms, envMin, envMax, pfxs, masks, out)
	}
	unionMask := vzmOrMasks(masks)
	vEnvMin, vEnvMax := archsimd.BroadcastUint64x4(envMin), archsimd.BroadcastUint64x4(envMax)
	vUnion, vZero := archsimd.BroadcastUint64x4(unionMask), archsimd.BroadcastUint64x4(0)
	check := func(idx int) {
		mn, mx, bl := min8s[idx], max8s[idx], blooms[idx]
		for j, pfx := range pfxs {
			if pfx >= mn && pfx <= mx && bl&masks[j] == masks[j] {
				out = append(out, uint32(idx))
				return
			}
		}
	}
	i := 0
	for ; n-i >= 4; i += 4 {
		vmin := archsimd.LoadUint64x4Array((*[4]uint64)(min8s[i:]))
		vmax := archsimd.LoadUint64x4Array((*[4]uint64)(max8s[i:]))
		vbl := archsimd.LoadUint64x4Array((*[4]uint64)(blooms[i:]))
		inEnv := vmax.GreaterEqual(vEnvMin).And(vmin.LessEqual(vEnvMax)).ToBits()
		cand := inEnv &^ vbl.And(vUnion).Equal(vZero).ToBits()
		for k := range 4 {
			if cand&(1<<k) != 0 {
				check(i + k)
			}
		}
	}
	for ; i < n; i++ {
		if max8s[i] >= envMin && min8s[i] <= envMax && blooms[i]&unionMask != 0 {
			check(i)
		}
	}
	archsimd.ClearAVXUpperBits()
	return out
}
