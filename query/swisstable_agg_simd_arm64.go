//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package query

import "simd/archsimd"

const swissNEONMaskMul = uint64(0x0102040810204080)

func swissMatchH2(ctrl *[16]byte, h2 byte) uint16 {
	eq := archsimd.LoadUint8x16Array((*[16]uint8)(ctrl)).Equal(archsimd.BroadcastUint8x16(h2))
	w := eq.ToInt8x16().ToBits().ReshapeToUint64s()
	lo := ((w.GetElem(0) & 0x0101010101010101) * swissNEONMaskMul) >> 56
	hi := ((w.GetElem(1) & 0x0101010101010101) * swissNEONMaskMul) >> 56
	return uint16(lo | (hi << 8))
}

func swissMatchEmpty(ctrl *[16]byte) uint16 {
	eq := archsimd.LoadUint8x16Array((*[16]uint8)(ctrl)).Equal(archsimd.BroadcastUint8x16(swissCtrlEmpty))
	w := eq.ToInt8x16().ToBits().ReshapeToUint64s()
	lo := ((w.GetElem(0) & 0x0101010101010101) * swissNEONMaskMul) >> 56
	hi := ((w.GetElem(1) & 0x0101010101010101) * swissNEONMaskMul) >> 56
	return uint16(lo | (hi << 8))
}
