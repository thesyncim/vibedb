//go:build goexperiment.simd && (arm64 || amd64)

package deltavec

import (
	"runtime"
	"simd/archsimd"
	"testing"
)

// TestSIMDDispatchTripwire ensures GOEXPERIMENT=simd builds never silently
// fall back to scalar kernels on arm64 or AVX2+FMA amd64 (for example after
// a future Go toolchain version bump past !go1.28).
func TestSIMDDispatchTripwire(t *testing.T) {
	got := simdBackend()
	t.Logf("GOARCH=%s active SIMD backend=%s", runtime.GOARCH, got)
	switch runtime.GOARCH {
	case "arm64":
		if got != "neon" {
			t.Fatalf("arm64 GOEXPERIMENT=simd fell back to %q, want \"neon\"", got)
		}
	case "amd64":
		if archsimd.X86.AVX2() && archsimd.X86.FMA() {
			if got != "avx2" {
				t.Fatalf("amd64 AVX2+FMA GOEXPERIMENT=simd fell back to %q, want \"avx2\"", got)
			}
		}
	}
}
