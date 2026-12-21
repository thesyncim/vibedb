//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package colwire

import (
	"math/bits"
	"simd/archsimd"
)

func init() {
	if archsimd.X86.AVX512() {
		statsIvec = statsIvecAVX512
		simdBackendName = "avx512"
	}
}

// statsIvecAVX512 is statsIvecScalar on eight lanes: each step loads v[i:i+8]
// and its one-back neighbor v[i-1:i+7], so deltas need no shuffles; runs are
// the popcount of the not-equal mask.
func statsIvecAVX512(v []int64) ivStats {
	n := len(v)
	if n < 32 {
		return statsIvecScalar(v)
	}
	a := archsimd.LoadInt64x8(v[1:9])
	b := archsimd.LoadInt64x8(v[0:8])
	mn, mx := a, a
	d := a.Sub(b)
	dmn, dmx := d, d
	runs := 1 + bits.OnesCount8(a.NotEqual(b).ToBits())
	i := 9
	for ; i+8 <= n; i += 8 {
		a = archsimd.LoadInt64x8(v[i : i+8])
		b = archsimd.LoadInt64x8(v[i-1 : i+7])
		d = a.Sub(b)
		mn, mx = mn.Min(a), mx.Max(a)
		dmn, dmx = dmn.Min(d), dmx.Max(d)
		runs += bits.OnesCount8(a.NotEqual(b).ToBits())
	}
	var t [8]int64
	s := ivStats{mn: v[0], mx: v[0]}
	mn.StoreArray(&t)
	for _, x := range t {
		s.mn = min(s.mn, x)
	}
	mx.StoreArray(&t)
	for _, x := range t {
		s.mx = max(s.mx, x)
	}
	dmn.StoreArray(&t)
	s.dmn = t[0]
	for _, x := range t {
		s.dmn = min(s.dmn, x)
	}
	dmx.StoreArray(&t)
	s.dmx = t[0]
	for _, x := range t {
		s.dmx = max(s.dmx, x)
	}
	for ; i < n; i++ {
		x, dd := v[i], v[i]-v[i-1]
		s.mn, s.mx = min(s.mn, x), max(s.mx, x)
		s.dmn, s.dmx = min(s.dmn, dd), max(s.dmx, dd)
		if dd != 0 {
			runs++
		}
	}
	s.runs = runs
	return s
}
