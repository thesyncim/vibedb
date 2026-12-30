package storeio

import "github.com/thesyncim/vibecodec/compactprimary"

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
