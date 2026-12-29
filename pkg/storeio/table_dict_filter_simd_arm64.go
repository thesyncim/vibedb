//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import "simd/archsimd"

var (
	fsstBlockLenEqMaskImpl    = fsstBlockLenEqMaskNEON
	fsstBlockLenGeMaskImpl    = fsstBlockLenGeMaskNEON
	fsstBlockLenRangeMaskImpl = fsstBlockLenRangeMaskNEON
)

func mask8x16ToBitsNEON(m archsimd.Mask8x16) uint32 {
	w := m.ToInt8x16().ToBits().ReshapeToUint64s()
	lo := w.GetElem(0)
	hi := w.GetElem(1)
	if lo|hi == 0 {
		return 0
	}
	const pick = uint64(0x8040201008040201)
	loBits := ((lo & pick) * 0x0101010101010101) >> 56
	hiBits := ((hi & pick) * 0x0101010101010101) >> 56
	return uint32(loBits | (hiBits << 8))
}

func fsstBlockLenEqMaskNEON(lens []byte, target uint8) uint32 {
	if len(lens) < 16 {
		return fsstBlockLenEqMaskScalar(lens, target)
	}
	v := archsimd.LoadUint8x16Array((*[16]uint8)(lens))
	return mask8x16ToBitsNEON(v.Equal(archsimd.BroadcastUint8x16(target)))
}

func fsstBlockLenGeMaskNEON(lens []byte, minLen uint8) uint32 {
	if len(lens) < 16 {
		return fsstBlockLenGeMaskScalar(lens, minLen)
	}
	v := archsimd.LoadUint8x16Array((*[16]uint8)(lens))
	return mask8x16ToBitsNEON(v.GreaterEqual(archsimd.BroadcastUint8x16(minLen)))
}

func fsstBlockLenRangeMaskNEON(lens []byte, lo, hi uint8) uint32 {
	if len(lens) < 16 {
		return fsstBlockLenRangeMaskScalar(lens, lo, hi)
	}
	v := archsimd.LoadUint8x16Array((*[16]uint8)(lens))
	ge := v.GreaterEqual(archsimd.BroadcastUint8x16(lo))
	le := v.LessEqual(archsimd.BroadcastUint8x16(hi))
	return mask8x16ToBitsNEON(ge.And(le))
}
