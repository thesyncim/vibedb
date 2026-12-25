//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import "testing"

// A processor with AVX2 alone must count bits as one with AVX-512 does.
func TestRoaringWithoutVectorPopCount(t *testing.T) {
	defer func(v bool) { rpHasOnesCount = v }(rpHasOnesCount)
	rpHasOnesCount = false
	t.Run("ops", TestRoaringPostingsAllPairsAndOps)
}
