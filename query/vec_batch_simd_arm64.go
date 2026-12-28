//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package query

import "simd/archsimd"

var (
	vecAddInt64Impl        = vecAddInt64NEON
	vecSubInt64Impl        = vecSubInt64NEON
	vecAddFloat64Impl      = vecAddFloat64NEON
	vecSubFloat64Impl      = vecSubFloat64NEON
	vecMulFloat64Impl      = vecMulFloat64NEON
	vecDivFloat64Impl      = vecDivFloat64NEON
	vecFilterInt64GTImpl   = vecFilterInt64GTNEON
	vecFilterInt64EQImpl   = vecFilterInt64EQNEON
	vecFilterInt64LTImpl   = vecFilterInt64LTNEON
	vecFilterFloat64GTImpl = vecFilterFloat64GTNEON
	vecSumInt64AllImpl     = vecSumInt64AllNEON
	vecSumFloat64AllImpl   = vecSumFloat64AllNEON
)

func vecAddInt64NEON(dst, a, b []int64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+8 <= n; i += 8 {
		ap := (*[8]int64)(a[i : i+8])
		bp := (*[8]int64)(b[i : i+8])
		dp := (*[8]int64)(dst[i : i+8])
		v0 := archsimd.LoadInt64x2Array((*[2]int64)(ap[0:2])).Add(archsimd.LoadInt64x2Array((*[2]int64)(bp[0:2])))
		v1 := archsimd.LoadInt64x2Array((*[2]int64)(ap[2:4])).Add(archsimd.LoadInt64x2Array((*[2]int64)(bp[2:4])))
		v2 := archsimd.LoadInt64x2Array((*[2]int64)(ap[4:6])).Add(archsimd.LoadInt64x2Array((*[2]int64)(bp[4:6])))
		v3 := archsimd.LoadInt64x2Array((*[2]int64)(ap[6:8])).Add(archsimd.LoadInt64x2Array((*[2]int64)(bp[6:8])))
		v0.StoreArray((*[2]int64)(dp[0:2]))
		v1.StoreArray((*[2]int64)(dp[2:4]))
		v2.StoreArray((*[2]int64)(dp[4:6]))
		v3.StoreArray((*[2]int64)(dp[6:8]))
	}
	for ; i+4 <= n; i += 4 {
		ap := (*[4]int64)(a[i : i+4])
		bp := (*[4]int64)(b[i : i+4])
		dp := (*[4]int64)(dst[i : i+4])
		v0 := archsimd.LoadInt64x2Array((*[2]int64)(ap[0:2])).Add(archsimd.LoadInt64x2Array((*[2]int64)(bp[0:2])))
		v1 := archsimd.LoadInt64x2Array((*[2]int64)(ap[2:4])).Add(archsimd.LoadInt64x2Array((*[2]int64)(bp[2:4])))
		v0.StoreArray((*[2]int64)(dp[0:2]))
		v1.StoreArray((*[2]int64)(dp[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] + b[i]
	}
}

func vecSubInt64NEON(dst, a, b []int64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+8 <= n; i += 8 {
		ap := (*[8]int64)(a[i : i+8])
		bp := (*[8]int64)(b[i : i+8])
		dp := (*[8]int64)(dst[i : i+8])
		v0 := archsimd.LoadInt64x2Array((*[2]int64)(ap[0:2])).Sub(archsimd.LoadInt64x2Array((*[2]int64)(bp[0:2])))
		v1 := archsimd.LoadInt64x2Array((*[2]int64)(ap[2:4])).Sub(archsimd.LoadInt64x2Array((*[2]int64)(bp[2:4])))
		v2 := archsimd.LoadInt64x2Array((*[2]int64)(ap[4:6])).Sub(archsimd.LoadInt64x2Array((*[2]int64)(bp[4:6])))
		v3 := archsimd.LoadInt64x2Array((*[2]int64)(ap[6:8])).Sub(archsimd.LoadInt64x2Array((*[2]int64)(bp[6:8])))
		v0.StoreArray((*[2]int64)(dp[0:2]))
		v1.StoreArray((*[2]int64)(dp[2:4]))
		v2.StoreArray((*[2]int64)(dp[4:6]))
		v3.StoreArray((*[2]int64)(dp[6:8]))
	}
	for ; i+4 <= n; i += 4 {
		ap := (*[4]int64)(a[i : i+4])
		bp := (*[4]int64)(b[i : i+4])
		dp := (*[4]int64)(dst[i : i+4])
		v0 := archsimd.LoadInt64x2Array((*[2]int64)(ap[0:2])).Sub(archsimd.LoadInt64x2Array((*[2]int64)(bp[0:2])))
		v1 := archsimd.LoadInt64x2Array((*[2]int64)(ap[2:4])).Sub(archsimd.LoadInt64x2Array((*[2]int64)(bp[2:4])))
		v0.StoreArray((*[2]int64)(dp[0:2]))
		v1.StoreArray((*[2]int64)(dp[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] - b[i]
	}
}

func vecAddFloat64NEON(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		ap := (*[4]float64)(a[i : i+4])
		bp := (*[4]float64)(b[i : i+4])
		dp := (*[4]float64)(dst[i : i+4])
		v0 := archsimd.LoadFloat64x2Array((*[2]float64)(ap[0:2])).Add(archsimd.LoadFloat64x2Array((*[2]float64)(bp[0:2])))
		v1 := archsimd.LoadFloat64x2Array((*[2]float64)(ap[2:4])).Add(archsimd.LoadFloat64x2Array((*[2]float64)(bp[2:4])))
		v0.StoreArray((*[2]float64)(dp[0:2]))
		v1.StoreArray((*[2]float64)(dp[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] + b[i]
	}
}

func vecSubFloat64NEON(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		ap := (*[4]float64)(a[i : i+4])
		bp := (*[4]float64)(b[i : i+4])
		dp := (*[4]float64)(dst[i : i+4])
		v0 := archsimd.LoadFloat64x2Array((*[2]float64)(ap[0:2])).Sub(archsimd.LoadFloat64x2Array((*[2]float64)(bp[0:2])))
		v1 := archsimd.LoadFloat64x2Array((*[2]float64)(ap[2:4])).Sub(archsimd.LoadFloat64x2Array((*[2]float64)(bp[2:4])))
		v0.StoreArray((*[2]float64)(dp[0:2]))
		v1.StoreArray((*[2]float64)(dp[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] - b[i]
	}
}

func vecMulFloat64NEON(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		ap := (*[4]float64)(a[i : i+4])
		bp := (*[4]float64)(b[i : i+4])
		dp := (*[4]float64)(dst[i : i+4])
		v0 := archsimd.LoadFloat64x2Array((*[2]float64)(ap[0:2])).Mul(archsimd.LoadFloat64x2Array((*[2]float64)(bp[0:2])))
		v1 := archsimd.LoadFloat64x2Array((*[2]float64)(ap[2:4])).Mul(archsimd.LoadFloat64x2Array((*[2]float64)(bp[2:4])))
		v0.StoreArray((*[2]float64)(dp[0:2]))
		v1.StoreArray((*[2]float64)(dp[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] * b[i]
	}
}

func vecDivFloat64NEON(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		ap := (*[4]float64)(a[i : i+4])
		bp := (*[4]float64)(b[i : i+4])
		dp := (*[4]float64)(dst[i : i+4])
		v0 := archsimd.LoadFloat64x2Array((*[2]float64)(ap[0:2])).Div(archsimd.LoadFloat64x2Array((*[2]float64)(bp[0:2])))
		v1 := archsimd.LoadFloat64x2Array((*[2]float64)(ap[2:4])).Div(archsimd.LoadFloat64x2Array((*[2]float64)(bp[2:4])))
		v0.StoreArray((*[2]float64)(dp[0:2]))
		v1.StoreArray((*[2]float64)(dp[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] / b[i]
	}
}

type vecPackWeights struct{ a, b, c, d archsimd.Int64x2 }

func newVecPackWeights() vecPackWeights {
	return vecPackWeights{
		archsimd.LoadInt64x2Array(&[2]int64{1, 2}),
		archsimd.LoadInt64x2Array(&[2]int64{4, 8}),
		archsimd.LoadInt64x2Array(&[2]int64{16, 32}),
		archsimd.LoadInt64x2Array(&[2]int64{64, 128}),
	}
}

// Each true lane is all ones. Keep even and odd row bits in separate
// lanes while folding bytes from high to low, then merge once per word.
func (w vecPackWeights) pack(a, b, c, d archsimd.Int64x2) archsimd.Int64x2 {
	lo := a.And(w.a).Or(b.And(w.b))
	hi := c.And(w.c).Or(d.And(w.d))
	return lo.Or(hi)
}

func vecFilterInt64GTNEON(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	tv := archsimd.BroadcastInt64x2(thresh)
	weights := newVecPackWeights()
	shift := archsimd.BroadcastInt64x2(8)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		base := w << 6
		chunk := (*[64]int64)(vals[base : base+64])
		var packed archsimd.Int64x2
		for k := 56; k >= 0; k -= 8 {
			p := (*[8]int64)(chunk[k : k+8])
			m0 := archsimd.LoadInt64x2Array((*[2]int64)(p[0:2])).Greater(tv).ToInt64x2()
			m1 := archsimd.LoadInt64x2Array((*[2]int64)(p[2:4])).Greater(tv).ToInt64x2()
			m2 := archsimd.LoadInt64x2Array((*[2]int64)(p[4:6])).Greater(tv).ToInt64x2()
			m3 := archsimd.LoadInt64x2Array((*[2]int64)(p[6:8])).Greater(tv).ToInt64x2()
			packed = packed.Shift(shift).Or(weights.pack(m0, m1, m2, m3))
		}
		mask[w] = uint64(packed.GetElem(0) | packed.GetElem(1))
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] > thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecFilterInt64EQNEON(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	tv := archsimd.BroadcastInt64x2(thresh)
	weights := newVecPackWeights()
	shift := archsimd.BroadcastInt64x2(8)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		base := w << 6
		chunk := (*[64]int64)(vals[base : base+64])
		var packed archsimd.Int64x2
		for k := 56; k >= 0; k -= 8 {
			p := (*[8]int64)(chunk[k : k+8])
			m0 := archsimd.LoadInt64x2Array((*[2]int64)(p[0:2])).Equal(tv).ToInt64x2()
			m1 := archsimd.LoadInt64x2Array((*[2]int64)(p[2:4])).Equal(tv).ToInt64x2()
			m2 := archsimd.LoadInt64x2Array((*[2]int64)(p[4:6])).Equal(tv).ToInt64x2()
			m3 := archsimd.LoadInt64x2Array((*[2]int64)(p[6:8])).Equal(tv).ToInt64x2()
			packed = packed.Shift(shift).Or(weights.pack(m0, m1, m2, m3))
		}
		mask[w] = uint64(packed.GetElem(0) | packed.GetElem(1))
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] == thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecFilterInt64LTNEON(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	tv := archsimd.BroadcastInt64x2(thresh)
	weights := newVecPackWeights()
	shift := archsimd.BroadcastInt64x2(8)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		base := w << 6
		chunk := (*[64]int64)(vals[base : base+64])
		var packed archsimd.Int64x2
		for k := 56; k >= 0; k -= 8 {
			p := (*[8]int64)(chunk[k : k+8])
			m0 := archsimd.LoadInt64x2Array((*[2]int64)(p[0:2])).Less(tv).ToInt64x2()
			m1 := archsimd.LoadInt64x2Array((*[2]int64)(p[2:4])).Less(tv).ToInt64x2()
			m2 := archsimd.LoadInt64x2Array((*[2]int64)(p[4:6])).Less(tv).ToInt64x2()
			m3 := archsimd.LoadInt64x2Array((*[2]int64)(p[6:8])).Less(tv).ToInt64x2()
			packed = packed.Shift(shift).Or(weights.pack(m0, m1, m2, m3))
		}
		mask[w] = uint64(packed.GetElem(0) | packed.GetElem(1))
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] < thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecFilterFloat64GTNEON(vals []float64, thresh float64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	tv := archsimd.BroadcastFloat64x2(thresh)
	weights := newVecPackWeights()
	shift := archsimd.BroadcastInt64x2(8)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		base := w << 6
		chunk := (*[64]float64)(vals[base : base+64])
		var packed archsimd.Int64x2
		for k := 56; k >= 0; k -= 8 {
			p := (*[8]float64)(chunk[k : k+8])
			m0 := archsimd.LoadFloat64x2Array((*[2]float64)(p[0:2])).Greater(tv).ToInt64x2()
			m1 := archsimd.LoadFloat64x2Array((*[2]float64)(p[2:4])).Greater(tv).ToInt64x2()
			m2 := archsimd.LoadFloat64x2Array((*[2]float64)(p[4:6])).Greater(tv).ToInt64x2()
			m3 := archsimd.LoadFloat64x2Array((*[2]float64)(p[6:8])).Greater(tv).ToInt64x2()
			packed = packed.Shift(shift).Or(weights.pack(m0, m1, m2, m3))
		}
		mask[w] = uint64(packed.GetElem(0) | packed.GetElem(1))
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] > thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecSumInt64AllNEON(vals []int64) int64 {
	n := len(vals)
	var acc0, acc1, acc2, acc3 archsimd.Int64x2
	i := 0
	for ; i+8 <= n; i += 8 {
		p := (*[8]int64)(vals[i : i+8])
		acc0 = acc0.Add(archsimd.LoadInt64x2Array((*[2]int64)(p[0:2])))
		acc1 = acc1.Add(archsimd.LoadInt64x2Array((*[2]int64)(p[2:4])))
		acc2 = acc2.Add(archsimd.LoadInt64x2Array((*[2]int64)(p[4:6])))
		acc3 = acc3.Add(archsimd.LoadInt64x2Array((*[2]int64)(p[6:8])))
	}
	for ; i+4 <= n; i += 4 {
		p := (*[4]int64)(vals[i : i+4])
		acc0 = acc0.Add(archsimd.LoadInt64x2Array((*[2]int64)(p[0:2])))
		acc1 = acc1.Add(archsimd.LoadInt64x2Array((*[2]int64)(p[2:4])))
	}
	acc0 = acc0.Add(acc1).Add(acc2.Add(acc3))
	sum := acc0.GetElem(0) + acc0.GetElem(1)
	for ; i < n; i++ {
		sum += vals[i]
	}
	return sum
}

func vecSumFloat64AllNEON(vals []float64) float64 {
	n := len(vals)
	var acc0, acc1, acc2, acc3 archsimd.Float64x2
	i := 0
	for ; i+8 <= n; i += 8 {
		p := (*[8]float64)(vals[i : i+8])
		acc0 = acc0.Add(archsimd.LoadFloat64x2Array((*[2]float64)(p[0:2])))
		acc1 = acc1.Add(archsimd.LoadFloat64x2Array((*[2]float64)(p[2:4])))
		acc2 = acc2.Add(archsimd.LoadFloat64x2Array((*[2]float64)(p[4:6])))
		acc3 = acc3.Add(archsimd.LoadFloat64x2Array((*[2]float64)(p[6:8])))
	}
	for ; i+4 <= n; i += 4 {
		p := (*[4]float64)(vals[i : i+4])
		acc0 = acc0.Add(archsimd.LoadFloat64x2Array((*[2]float64)(p[0:2])))
		acc1 = acc1.Add(archsimd.LoadFloat64x2Array((*[2]float64)(p[2:4])))
	}
	acc0 = acc0.Add(acc1).Add(acc2.Add(acc3))
	sum := acc0.GetElem(0) + acc0.GetElem(1)
	for ; i < n; i++ {
		sum += vals[i]
	}
	return sum
}
