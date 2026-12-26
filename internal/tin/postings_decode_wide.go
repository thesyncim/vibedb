//go:build go1.27 && !go1.28 && goexperiment.simd && (amd64 || arm64)

package tin

import "simd/archsimd"

// prefixSumDocIDs uses the 4x-unrolled scalar accumulator: on 64-bit DocIDs
// the serial carry dependency runs in ~0.5 ns/doc in scalar ALU registers,
// beating 2-lane vector broadcast+store by >6x on arm64 NEON.
func prefixSumDocIDs(first DocID, deltas []uint32, dst []DocID) {
	prefixSumDocIDsScalar(first, deltas, dst)
}

// u32ToF64 dispatches directly to the SIMD conversion kernel when enabled.
func u32ToF64(src []uint32, dst []float64) {
	if simdPostingsEnabled {
		u32ToF64Wide(src, dst)
		return
	}
	u32ToF64Scalar(src, dst)
}

// u32ToF64Plus1 converts uint32 values x into float64(x)+1 using the SIMD
// magic-constant interleave with bias = (1<<52)-1 (zero extra instructions).
func u32ToF64Plus1(src []uint32, dst []float64) {
	if simdPostingsEnabled {
		u32ToF64Plus1Wide(src, dst)
		return
	}
	u32ToF64Plus1Scalar(src, dst)
}

// addOneU32 increments every element of dst by 1 using Uint32x4 SIMD when enabled.
func addOneU32(dst []uint32) {
	if simdPostingsEnabled && len(dst) >= 4 {
		ones := archsimd.BroadcastUint32x4(1)
		i := 0
		for ; i+4 <= len(dst); i += 4 {
			p := (*[4]uint32)(dst[i : i+4])
			v := archsimd.LoadUint32x4Array(p)
			v.Add(ones).StoreArray(p)
		}
		for ; i < len(dst); i++ {
			dst[i]++
		}
		return
	}
	addOneU32Scalar(dst)
}

var (
	u32F64MagicHi   = archsimd.BroadcastUint32x4(0x43300000)
	u32F64Bias      = archsimd.BroadcastFloat64x2(1 << 52)
	u32F64BiasPlus1 = archsimd.BroadcastFloat64x2((1 << 52) - 1)
)

// u32ToF64Plus1Wide converts uint32 counts (stored as tf-1) to float64(x)+1
// four per iteration using the exact IEEE-754 2^52 magic-constant interleave:
//
//	float64(x) + 1 == math.Float64frombits(0x43300000_00000000 | uint64(x)) - ((1<<52) - 1)
func u32ToF64Plus1Wide(src []uint32, dst []float64) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	dst = dst[:n]
	magicHi := u32F64MagicHi
	bias := u32F64BiasPlus1
	i := 0
	for ; i+4 <= n; i += 4 {
		v := archsimd.LoadUint32x4Array((*[4]uint32)(src[i : i+4]))
		lo := v.InterleaveLo(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
		hi := v.InterleaveHi(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
		d := (*[4]float64)(dst[i : i+4])
		lo.StoreArray((*[2]float64)(d[0:2]))
		hi.StoreArray((*[2]float64)(d[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = float64(src[i]) + 1
	}
}

// u32ToF64Wide converts uint32 counts/lengths to float64 four per iteration
// using the exact IEEE-754 2^52 magic-constant interleave:
//
//	float64(x) == math.Float64frombits(0x43300000_00000000 | uint64(x)) - (1<<52)
//
// This is bit-for-bit exact for every uint32 in [0, 0xFFFFFFFF], requires
// only 128-bit interleave + Float64x2 sub (pure AVX/AVX2 on amd64 and baseline
// NEON on arm64 — never AVX-512 VCVTUQQ2PD), and stores directly into dst.
func u32ToF64Wide(src []uint32, dst []float64) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	dst = dst[:n]
	magicHi := u32F64MagicHi
	bias := u32F64Bias
	i := 0
	for ; i+4 <= n; i += 4 {
		v := archsimd.LoadUint32x4Array((*[4]uint32)(src[i : i+4]))
		lo := v.InterleaveLo(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
		hi := v.InterleaveHi(magicHi).ReshapeToUint64s().BitsToFloat64().Sub(bias)
		d := (*[4]float64)(dst[i : i+4])
		lo.StoreArray((*[2]float64)(d[0:2]))
		hi.StoreArray((*[2]float64)(d[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = float64(src[i])
	}
}

// unpackBlock16Wide unpacks 8 16-bit values per iteration (4 uint32 words ->
// 8 uint32 values) using Uint32x4 mask + shift + interleave.
func unpackBlock16Wide(src []uint32, n int, dst []uint32) {
	mask16 := archsimd.BroadcastUint32x4(0xFFFF)
	i, wi := 0, 0
	for ; i+8 <= n; i += 8 {
		v := archsimd.LoadUint32x4Array((*[4]uint32)(src[wi : wi+4]))
		wi += 4
		lo := v.And(mask16)
		hi := v.ShiftAllRight(16)
		// Interleave [lo0, hi0, lo1, hi1] and [lo2, hi2, lo3, hi3].
		d := (*[8]uint32)(dst[i : i+8])
		lo.InterleaveLo(hi).StoreArray((*[4]uint32)(d[0:4]))
		lo.InterleaveHi(hi).StoreArray((*[4]uint32)(d[4:8]))
	}
	for ; i+2 <= n; i += 2 {
		v := src[wi]
		wi++
		dst[i] = v & 0xFFFF
		dst[i+1] = v >> 16
	}
	if i < n {
		dst[i] = src[wi] & 0xFFFF
	}
}

// unpackBlock8Wide unpacks 16 8-bit values per iteration (4 uint32 words ->
// 16 uint32 values) using Uint32x4 mask + shift + interleave.
func unpackBlock8Wide(src []uint32, n int, dst []uint32) {
	mask8 := archsimd.BroadcastUint32x4(0xFF)
	i, wi := 0, 0
	for ; i+16 <= n; i += 16 {
		v := archsimd.LoadUint32x4Array((*[4]uint32)(src[wi : wi+4]))
		wi += 4
		b0 := v.And(mask8)
		b1 := v.ShiftAllRight(8).And(mask8)
		b2 := v.ShiftAllRight(16).And(mask8)
		b3 := v.ShiftAllRight(24)
		// Pair (b0,b1) and (b2,b3), then interleave 64-bit pairs.
		d := (*[16]uint32)(dst[i : i+16])
		p01Lo := b0.InterleaveLo(b1).ReshapeToUint64s()
		p23Lo := b2.InterleaveLo(b3).ReshapeToUint64s()
		p01Lo.InterleaveLo(p23Lo).ReshapeToUint32s().StoreArray((*[4]uint32)(d[0:4]))
		p01Lo.InterleaveHi(p23Lo).ReshapeToUint32s().StoreArray((*[4]uint32)(d[4:8]))

		p01Hi := b0.InterleaveHi(b1).ReshapeToUint64s()
		p23Hi := b2.InterleaveHi(b3).ReshapeToUint64s()
		p01Hi.InterleaveLo(p23Hi).ReshapeToUint32s().StoreArray((*[4]uint32)(d[8:12]))
		p01Hi.InterleaveHi(p23Hi).ReshapeToUint32s().StoreArray((*[4]uint32)(d[12:16]))
	}
	for ; i+4 <= n; i += 4 {
		v := src[wi]
		wi++
		d := dst[i : i+4]
		d[0] = v & 0xFF
		d[1] = (v >> 8) & 0xFF
		d[2] = (v >> 16) & 0xFF
		d[3] = v >> 24
	}
	if i < n {
		v := src[wi]
		for ; i < n; i++ {
			dst[i] = v & 0xFF
			v >>= 8
		}
	}
}
