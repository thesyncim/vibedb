package storeio

import (
	"encoding/binary"
	"math/bits"
)

// --- Scalar filter implementations (also referenced by tests & SIMD tails) ---

func vzmFilterIntRangeScalar(mins, maxs []int64, lo, hi int64, out []uint32) []uint32 {
	for i := range mins {
		if maxs[i] >= lo && mins[i] <= hi {
			out = append(out, uint32(i))
		}
	}
	return out
}

func vzmFilterIntEqScalar(mins, maxs []int64, blooms []uint64, target int64, mask uint64, out []uint32) []uint32 {
	for i := range mins {
		if mins[i] <= target && maxs[i] >= target && blooms[i]&mask == mask {
			out = append(out, uint32(i))
		}
	}
	return out
}

func vzmFilterIntInScalar(mins, maxs []int64, blooms []uint64, envMin, envMax int64, vals []int64, masks []uint64, out []uint32) []uint32 {
	var unionMask uint64
	for _, m := range masks {
		unionMask |= m
	}
	for i := range mins {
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

func vzmFilterBytesEqScalar(min8s, max8s, blooms []uint64, target, mask uint64, out []uint32) []uint32 {
	for i := range min8s {
		if min8s[i] <= target && max8s[i] >= target && blooms[i]&mask == mask {
			out = append(out, uint32(i))
		}
	}
	return out
}

func vzmFilterBytesRangeScalar(min8s, max8s []uint64, lo8, hi8 uint64, out []uint32) []uint32 {
	for i := range min8s {
		if max8s[i] >= lo8 && min8s[i] <= hi8 {
			out = append(out, uint32(i))
		}
	}
	return out
}

func vzmFilterBytesInScalar(min8s, max8s, blooms []uint64, envMin, envMax uint64, pfxs, masks []uint64, out []uint32) []uint32 {
	var unionMask uint64
	for _, m := range masks {
		unionMask |= m
	}
	for i := range min8s {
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

func vzmFilterIsNullScalar(nulls []byte, leaves int, out []uint32) []uint32 {
	i := 0
	for i+32 <= leaves {
		w := binary.LittleEndian.Uint64(nulls[i>>2:])
		for w != 0 {
			k := bits.TrailingZeros64(w) >> 1
			out = append(out, uint32(i+k))
			w &^= uint64(3) << (uint(k) * 2)
		}
		i += 32
	}
	for ; i < leaves; i++ {
		if vzmGetNullFlag(nulls, i) != 0 {
			out = append(out, uint32(i))
		}
	}
	return out
}

func vzmFilterNotNullScalar(nulls []byte, leaves int, out []uint32) []uint32 {
	const allNullWord = uint64(0xaaaaaaaaaaaaaaaa)
	i := 0
	for i+32 <= leaves {
		w := binary.LittleEndian.Uint64(nulls[i>>2:]) & allNullWord
		if w == allNullWord {
			i += 32
			continue
		}
		if w == 0 {
			for k := range 32 {
				out = append(out, uint32(i+k))
			}
			i += 32
			continue
		}
		m := ^w & allNullWord
		for m != 0 {
			k := bits.TrailingZeros64(m) >> 1
			out = append(out, uint32(i+k))
			m &= m - 1
		}
		i += 32
	}
	for ; i < leaves; i++ {
		if vzmGetNullFlag(nulls, i)&vzmNullAll == 0 {
			out = append(out, uint32(i))
		}
	}
	return out
}

func bitsCountTrailingZeros64(x uint64) int {
	// Branchless De Bruijn CTZ avoided: use math/bits via helper import alias?
	// Inline directly with small loop? No, just import math/bits cleanly.
	return bitsTrailingZeros64(x)
}
