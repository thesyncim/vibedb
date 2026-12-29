//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import (
	"simd/archsimd"

	"github.com/thesyncim/vibecodec/compactstream"
)

func reduceUint8x32MaxAVX2(x archsimd.Uint8x32) uint8 {
	return compactstream.ReduceUint8x32MaxAVX2(x)
}
