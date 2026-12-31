//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import (
	"os"
	"simd/archsimd"
	"testing"
)

// The comparison job runs this binary twice with AVX2 enabled and disabled.
// Exercise the same public counter under both CPU feature settings.
func TestCountCompactPackedExtremaDispatchAVX2(t *testing.T) {
	enabled := archsimd.X86.AVX2()
	t.Logf("AVX2=%t", enabled)
	if os.Getenv("VIBEDB_TEST_REQUIRE_AVX2") == "1" && !enabled {
		t.Fatal("the SIMD comparison requires AVX2")
	}
	checkPackedExtrema(t)
}
