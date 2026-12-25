//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package colbert

import "testing"

// A processor with AVX2 alone must count bits as one with AVX-512 does.
func TestMaxSimWithoutVectorPopCount(t *testing.T) {
	defer func(v bool) { hasOnesCount = v }(hasOnesCount)
	hasOnesCount = false
	t.Run("oracle", TestMaxSimDifferentialOracle)
}
