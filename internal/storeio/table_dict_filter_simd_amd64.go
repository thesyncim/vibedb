//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import "simd/archsimd"

var (
	fsstBlockLenEqMaskImpl    = fsstBlockLenEqMaskScalar
	fsstBlockLenGeMaskImpl    = fsstBlockLenGeMaskScalar
	fsstBlockLenRangeMaskImpl = fsstBlockLenRangeMaskScalar
)

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	fsstBlockLenEqMaskImpl = fsstBlockLenEqMaskAVX2
	fsstBlockLenGeMaskImpl = fsstBlockLenGeMaskAVX2
	fsstBlockLenRangeMaskImpl = fsstBlockLenRangeMaskAVX2
}

func fsstBlockLenEqMaskAVX2(lens []byte, target uint8) uint32 {
	if len(lens) < 16 {
		return fsstBlockLenEqMaskScalar(lens, target)
	}
	v := archsimd.LoadUint8x16Array((*[16]uint8)(lens))
	eq := v.Equal(archsimd.BroadcastUint8x16(target))
	return uint32(eq.ToBits())
}

func fsstBlockLenGeMaskAVX2(lens []byte, minLen uint8) uint32 {
	if len(lens) < 16 {
		return fsstBlockLenGeMaskScalar(lens, minLen)
	}
	v := archsimd.LoadUint8x16Array((*[16]uint8)(lens))
	ge := v.GreaterEqual(archsimd.BroadcastUint8x16(minLen))
	return uint32(ge.ToBits())
}

func fsstBlockLenRangeMaskAVX2(lens []byte, lo, hi uint8) uint32 {
	if len(lens) < 16 {
		return fsstBlockLenRangeMaskScalar(lens, lo, hi)
	}
	v := archsimd.LoadUint8x16Array((*[16]uint8)(lens))
	ge := v.GreaterEqual(archsimd.BroadcastUint8x16(lo))
	le := v.LessEqual(archsimd.BroadcastUint8x16(hi))
	return uint32(ge.And(le).ToBits())
}
