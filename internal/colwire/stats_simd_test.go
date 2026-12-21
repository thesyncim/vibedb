package colwire

import (
	"math"
	"math/rand/v2"
	"runtime"
	"testing"
)

func TestStatsIvecKernelMatchesScalar(t *testing.T) {
	t.Logf("GOARCH=%s simd backend=%q", runtime.GOARCH, simdBackendName)
	r := rand.New(rand.NewPCG(5, 6))
	for iter := 0; iter < 3000; iter++ {
		n := 1 + r.IntN(300)
		v := make([]int64, n)
		for i := range v {
			switch iter % 4 {
			case 0:
				v[i] = r.Int64() - math.MaxInt64/2
			case 1:
				v[i] = int64(r.IntN(3))
			case 2:
				v[i] = int64(i) * 7
			default:
				v[i] = int64(r.Uint64())
			}
		}
		if got, want := statsIvec(v), statsIvecScalar(v); got != want {
			t.Fatalf("n=%d: kernel %+v, scalar %+v", n, got, want)
		}
	}
}
