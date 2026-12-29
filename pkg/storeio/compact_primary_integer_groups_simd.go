package storeio

import "github.com/thesyncim/vibecodec/compactprimary"

func compactPacked4MaxBelowSIMD(data []byte, count, limit int) bool {
	return compactprimary.Packed4MaxBelow(data, count, limit)
}

func compactUnpackPacked4x32SIMD(dst *[32]uint8, src *[16]uint8) {
	compactprimary.UnpackPacked4x32(dst, src)
}

func compactUnpackPacked7x16SIMD(dst *[16]uint16, src *[16]uint8) {
	compactprimary.UnpackPacked7x16(dst, src)
}

func compactUnpackPacked10x32SIMD(dst *[32]uint16, src *[40]uint8) {
	compactprimary.UnpackPacked10x32(dst, src)
}

func compactUnpackFOR4x32SIMD(dst *[32]int64, src *[16]uint8, base int64) {
	compactprimary.UnpackFOR4x32(dst, src, base)
}

func compactUnpackFOR8x32SIMD(dst *[32]int64, src *[32]uint8, base int64) {
	compactprimary.UnpackFOR8x32(dst, src, base)
}

func compactUnpackFOR10x32SIMD(dst *[32]int64, src *[40]uint8, base int64) {
	compactprimary.UnpackFOR10x32(dst, src, base)
}

func compactUnpackFOR16x32SIMD(dst *[32]int64, src *[64]uint8, base int64) {
	compactprimary.UnpackFOR16x32(dst, src, base)
}
