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

func vzmFilterIntRangeNEON(mins, maxs []int64, lo, hi int64, out []uint32) []uint32 {
	n := len(mins)
	if n < 2 {
		return vzmFilterIntRangeScalar(mins, maxs, lo, hi, out)
	}
	vLo := archsimd.BroadcastInt64x2(lo)
	vHi := archsimd.BroadcastInt64x2(hi)
	i := 0
	for n-i >= 2 {
		vmin := archsimd.LoadInt64x2Array((*[2]int64)(mins[i:]))
		vmax := archsimd.LoadInt64x2Array((*[2]int64)(maxs[i:]))
		m := vmax.GreaterEqual(vLo).And(vmin.LessEqual(vHi)).ToInt64x2()
		if m.GetElem(0) != 0 {
			out = append(out, uint32(i))
		}
		if m.GetElem(1) != 0 {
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

func vzmFilterIntEqNEON(mins, maxs []int64, blooms []uint64, target int64, mask uint64, out []uint32) []uint32 {
	n := len(mins)
	if n < 2 {
		return vzmFilterIntEqScalar(mins, maxs, blooms, target, mask, out)
	}
	vTarget := archsimd.BroadcastInt64x2(target)
	vMask := archsimd.BroadcastUint64x2(mask)
	i := 0
	for n-i >= 2 {
		vmin := archsimd.LoadInt64x2Array((*[2]int64)(mins[i:]))
		vmax := archsimd.LoadInt64x2Array((*[2]int64)(maxs[i:]))
		vbl := archsimd.LoadUint64x2Array((*[2]uint64)(blooms[i:]))
		m := vmin.LessEqual(vTarget).And(vmax.GreaterEqual(vTarget)).And(vbl.And(vMask).Equal(vMask)).ToInt64x2()
		if m.GetElem(0) != 0 {
			out = append(out, uint32(i))
		}
		if m.GetElem(1) != 0 {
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

func vzmFilterIntInNEON(mins, maxs []int64, blooms []uint64, envMin, envMax int64, vals []int64, masks []uint64, out []uint32) []uint32 {
	n := len(mins)
	if n < 2 {
		return vzmFilterIntInScalar(mins, maxs, blooms, envMin, envMax, vals, masks, out)
	}
	var unionMask uint64
	for _, m := range masks {
		unionMask |= m
	}
	vEnvMin := archsimd.BroadcastInt64x2(envMin)
	vEnvMax := archsimd.BroadcastInt64x2(envMax)
	vUnion := archsimd.BroadcastUint64x2(unionMask)
	vZero := archsimd.BroadcastUint64x2(0)
	i := 0
	for n-i >= 2 {
		vmin := archsimd.LoadInt64x2Array((*[2]int64)(mins[i:]))
		vmax := archsimd.LoadInt64x2Array((*[2]int64)(maxs[i:]))
		vbl := archsimd.LoadUint64x2Array((*[2]uint64)(blooms[i:]))
		inEnv := vmax.GreaterEqual(vEnvMin).And(vmin.LessEqual(vEnvMax))
		blHit := vbl.And(vUnion).Equal(vZero).ToInt64x2()
		envMask := inEnv.ToInt64x2()
		for lane := range uint8(2) {
			if envMask.GetElem(lane) == 0 || blHit.GetElem(lane) != 0 {
				continue
			}
			mn, mx, bl := mins[i+int(lane)], maxs[i+int(lane)], blooms[i+int(lane)]
			for j, v := range vals {
				if v >= mn && v <= mx && bl&masks[j] == masks[j] {
					out = append(out, uint32(i+int(lane)))
					break
				}
			}
		}
		i += 2
	}
	for ; i < n; i++ {
		mn, mx, bl := mins[i], maxs[i], blooms[i]
		if mx < envMin || mn > envMax || bl&unionMask == 0 {
			continue
		}
		for j, v := range vals {
			if v >= mn && v <= mx && bl&masks[j] == masks[j] {
				out = append(out, uint32(i))
				break
			}
		}
	}
	return out
}

func vzmFilterBytesEqNEON(min8s, max8s, blooms []uint64, target, mask uint64, out []uint32) []uint32 {
	n := len(min8s)
	if n < 2 {
		return vzmFilterBytesEqScalar(min8s, max8s, blooms, target, mask, out)
	}
	vTarget := archsimd.BroadcastUint64x2(target)
	vMask := archsimd.BroadcastUint64x2(mask)
	i := 0
	for n-i >= 2 {
		vmin := archsimd.LoadUint64x2Array((*[2]uint64)(min8s[i:]))
		vmax := archsimd.LoadUint64x2Array((*[2]uint64)(max8s[i:]))
		vbl := archsimd.LoadUint64x2Array((*[2]uint64)(blooms[i:]))
		inRange := vmin.LessEqual(vTarget).And(vmax.GreaterEqual(vTarget))
		blHit := vbl.And(vMask).Equal(vMask)
		m := inRange.And(blHit).ToInt64x2()
		if m.GetElem(0) != 0 {
			out = append(out, uint32(i))
		}
		if m.GetElem(1) != 0 {
			out = append(out, uint32(i+1))
		}
		i += 2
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
	if n < 2 {
		return vzmFilterBytesRangeScalar(min8s, max8s, lo8, hi8, out)
	}
	vLo := archsimd.BroadcastUint64x2(lo8)
	vHi := archsimd.BroadcastUint64x2(hi8)
	i := 0
	for n-i >= 2 {
		vmin := archsimd.LoadUint64x2Array((*[2]uint64)(min8s[i:]))
		vmax := archsimd.LoadUint64x2Array((*[2]uint64)(max8s[i:]))
		m := vmax.GreaterEqual(vLo).And(vmin.LessEqual(vHi)).ToInt64x2()
		if m.GetElem(0) != 0 {
			out = append(out, uint32(i))
		}
		if m.GetElem(1) != 0 {
			out = append(out, uint32(i+1))
		}
		i += 2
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
	if n < 2 {
		return vzmFilterBytesInScalar(min8s, max8s, blooms, envMin, envMax, pfxs, masks, out)
	}
	var unionMask uint64
	for _, m := range masks {
		unionMask |= m
	}
	vEnvMin := archsimd.BroadcastUint64x2(envMin)
	vEnvMax := archsimd.BroadcastUint64x2(envMax)
	vUnion := archsimd.BroadcastUint64x2(unionMask)
	vZero := archsimd.BroadcastUint64x2(0)
	i := 0
	for n-i >= 2 {
		vmin := archsimd.LoadUint64x2Array((*[2]uint64)(min8s[i:]))
		vmax := archsimd.LoadUint64x2Array((*[2]uint64)(max8s[i:]))
		vbl := archsimd.LoadUint64x2Array((*[2]uint64)(blooms[i:]))
		inEnv := vmax.GreaterEqual(vEnvMin).And(vmin.LessEqual(vEnvMax)).ToInt64x2()
		blZero := vbl.And(vUnion).Equal(vZero).ToInt64x2()
		for lane := range uint8(2) {
			if inEnv.GetElem(lane) == 0 || blZero.GetElem(lane) != 0 {
				continue
			}
			mn, mx, bl := min8s[i+int(lane)], max8s[i+int(lane)], blooms[i+int(lane)]
			for j, pfx := range pfxs {
				if pfx >= mn && pfx <= mx && bl&masks[j] == masks[j] {
					out = append(out, uint32(i+int(lane)))
					break
				}
			}
		}
		i += 2
	}
	for ; i < n; i++ {
		mn, mx, bl := min8s[i], max8s[i], blooms[i]
		if mx < envMin || mn > envMax || bl&unionMask == 0 {
			continue
		}
		for j, pfx := range pfxs {
			if pfx >= mn && pfx <= mx && bl&masks[j] == masks[j] {
				out = append(out, uint32(i))
				break
			}
		}
	}
	return out
}
