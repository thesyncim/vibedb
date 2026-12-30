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
	return a.And(w.a).Or(b.And(w.b)).Or(c.And(w.c).Or(d.And(w.d)))
}

func vecBinI64NEON(dst, a, b []int64, vecOp func(archsimd.Int64x2, archsimd.Int64x2) archsimd.Int64x2, scOp func(int64, int64) int64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+8 <= n; i += 8 {
		ap, bp, dp := (*[8]int64)(a[i:i+8]), (*[8]int64)(b[i:i+8]), (*[8]int64)(dst[i:i+8])
		vecOp(archsimd.LoadInt64x2Array((*[2]int64)(ap[0:2])), archsimd.LoadInt64x2Array((*[2]int64)(bp[0:2]))).StoreArray((*[2]int64)(dp[0:2]))
		vecOp(archsimd.LoadInt64x2Array((*[2]int64)(ap[2:4])), archsimd.LoadInt64x2Array((*[2]int64)(bp[2:4]))).StoreArray((*[2]int64)(dp[2:4]))
		vecOp(archsimd.LoadInt64x2Array((*[2]int64)(ap[4:6])), archsimd.LoadInt64x2Array((*[2]int64)(bp[4:6]))).StoreArray((*[2]int64)(dp[4:6]))
		vecOp(archsimd.LoadInt64x2Array((*[2]int64)(ap[6:8])), archsimd.LoadInt64x2Array((*[2]int64)(bp[6:8]))).StoreArray((*[2]int64)(dp[6:8]))
	}
	for ; i+4 <= n; i += 4 {
		ap, bp, dp := (*[4]int64)(a[i:i+4]), (*[4]int64)(b[i:i+4]), (*[4]int64)(dst[i:i+4])
		vecOp(archsimd.LoadInt64x2Array((*[2]int64)(ap[0:2])), archsimd.LoadInt64x2Array((*[2]int64)(bp[0:2]))).StoreArray((*[2]int64)(dp[0:2]))
		vecOp(archsimd.LoadInt64x2Array((*[2]int64)(ap[2:4])), archsimd.LoadInt64x2Array((*[2]int64)(bp[2:4]))).StoreArray((*[2]int64)(dp[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = scOp(a[i], b[i])
	}
}

func vecBinF64NEON(dst, a, b []float64, vecOp func(archsimd.Float64x2, archsimd.Float64x2) archsimd.Float64x2, scOp func(float64, float64) float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		ap, bp, dp := (*[4]float64)(a[i:i+4]), (*[4]float64)(b[i:i+4]), (*[4]float64)(dst[i:i+4])
		vecOp(archsimd.LoadFloat64x2Array((*[2]float64)(ap[0:2])), archsimd.LoadFloat64x2Array((*[2]float64)(bp[0:2]))).StoreArray((*[2]float64)(dp[0:2]))
		vecOp(archsimd.LoadFloat64x2Array((*[2]float64)(ap[2:4])), archsimd.LoadFloat64x2Array((*[2]float64)(bp[2:4]))).StoreArray((*[2]float64)(dp[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = scOp(a[i], b[i])
	}
}

func vecAddInt64NEON(d, a, b []int64) {
	vecBinI64NEON(d, a, b, archsimd.Int64x2.Add, func(x, y int64) int64 { return x + y })
}
func vecSubInt64NEON(d, a, b []int64) {
	vecBinI64NEON(d, a, b, archsimd.Int64x2.Sub, func(x, y int64) int64 { return x - y })
}
func vecAddFloat64NEON(d, a, b []float64) {
	vecBinF64NEON(d, a, b, archsimd.Float64x2.Add, func(x, y float64) float64 { return x + y })
}
func vecSubFloat64NEON(d, a, b []float64) {
	vecBinF64NEON(d, a, b, archsimd.Float64x2.Sub, func(x, y float64) float64 { return x - y })
}
func vecMulFloat64NEON(d, a, b []float64) {
	vecBinF64NEON(d, a, b, archsimd.Float64x2.Mul, func(x, y float64) float64 { return x * y })
}
func vecDivFloat64NEON(d, a, b []float64) {
	vecBinF64NEON(d, a, b, archsimd.Float64x2.Div, func(x, y float64) float64 { return x / y })
}

func vecFilterNEON[T int64 | float64](vals []T, thresh T, mask *[VecMaskWords]uint64, pack8 func(*[8]T, vecPackWeights) archsimd.Int64x2, scPred func(T, T) bool) {
	n := len(vals)
	weights := newVecPackWeights()
	shift := archsimd.BroadcastInt64x2(8)
	fullWords := n >> 6
	for w := range fullWords {
		chunk := (*[64]T)(vals[w<<6 : (w<<6)+64])
		var packed archsimd.Int64x2
		for k := 56; k >= 0; k -= 8 {
			packed = packed.Shift(shift).Or(pack8((*[8]T)(chunk[k:k+8]), weights))
		}
		mask[w] = uint64(packed.GetElem(0) | packed.GetElem(1))
	}
	for i := fullWords << 6; i < n; i++ {
		if scPred(vals[i], thresh) {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecPackI64(p *[8]int64, tv archsimd.Int64x2, w vecPackWeights, cmp func(archsimd.Int64x2, archsimd.Int64x2) archsimd.Int64x2) archsimd.Int64x2 {
	return w.pack(
		cmp(archsimd.LoadInt64x2Array((*[2]int64)(p[0:2])), tv),
		cmp(archsimd.LoadInt64x2Array((*[2]int64)(p[2:4])), tv),
		cmp(archsimd.LoadInt64x2Array((*[2]int64)(p[4:6])), tv),
		cmp(archsimd.LoadInt64x2Array((*[2]int64)(p[6:8])), tv),
	)
}

func vecFilterInt64GTNEON(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	tv := archsimd.BroadcastInt64x2(thresh)
	cmp := func(a, b archsimd.Int64x2) archsimd.Int64x2 { return a.Greater(b).ToInt64x2() }
	vecFilterNEON(vals, thresh, mask, func(p *[8]int64, w vecPackWeights) archsimd.Int64x2 { return vecPackI64(p, tv, w, cmp) }, func(a, b int64) bool { return a > b })
}

func vecFilterInt64EQNEON(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	tv := archsimd.BroadcastInt64x2(thresh)
	cmp := func(a, b archsimd.Int64x2) archsimd.Int64x2 { return a.Equal(b).ToInt64x2() }
	vecFilterNEON(vals, thresh, mask, func(p *[8]int64, w vecPackWeights) archsimd.Int64x2 { return vecPackI64(p, tv, w, cmp) }, func(a, b int64) bool { return a == b })
}

func vecFilterInt64LTNEON(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	tv := archsimd.BroadcastInt64x2(thresh)
	cmp := func(a, b archsimd.Int64x2) archsimd.Int64x2 { return a.Less(b).ToInt64x2() }
	vecFilterNEON(vals, thresh, mask, func(p *[8]int64, w vecPackWeights) archsimd.Int64x2 { return vecPackI64(p, tv, w, cmp) }, func(a, b int64) bool { return a < b })
}

func vecFilterFloat64GTNEON(vals []float64, thresh float64, mask *[VecMaskWords]uint64) {
	tv := archsimd.BroadcastFloat64x2(thresh)
	vecFilterNEON(vals, thresh, mask, func(p *[8]float64, w vecPackWeights) archsimd.Int64x2 {
		return w.pack(
			archsimd.LoadFloat64x2Array((*[2]float64)(p[0:2])).Greater(tv).ToInt64x2(),
			archsimd.LoadFloat64x2Array((*[2]float64)(p[2:4])).Greater(tv).ToInt64x2(),
			archsimd.LoadFloat64x2Array((*[2]float64)(p[4:6])).Greater(tv).ToInt64x2(),
			archsimd.LoadFloat64x2Array((*[2]float64)(p[6:8])).Greater(tv).ToInt64x2(),
		)
	}, func(a, b float64) bool { return a > b })
}

func vecSumInt64AllNEON(vals []int64) int64 {
	n := len(vals)
	var acc0, acc1, acc2, acc3 archsimd.Int64x2
	i := 0
	for ; i+8 <= n; i += 8 {
		p := (*[8]int64)(vals[i : i+8])
		acc0, acc1 = acc0.Add(archsimd.LoadInt64x2Array((*[2]int64)(p[0:2]))), acc1.Add(archsimd.LoadInt64x2Array((*[2]int64)(p[2:4])))
		acc2, acc3 = acc2.Add(archsimd.LoadInt64x2Array((*[2]int64)(p[4:6]))), acc3.Add(archsimd.LoadInt64x2Array((*[2]int64)(p[6:8])))
	}
	for ; i+4 <= n; i += 4 {
		p := (*[4]int64)(vals[i : i+4])
		acc0, acc1 = acc0.Add(archsimd.LoadInt64x2Array((*[2]int64)(p[0:2]))), acc1.Add(archsimd.LoadInt64x2Array((*[2]int64)(p[2:4])))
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
		acc0, acc1 = acc0.Add(archsimd.LoadFloat64x2Array((*[2]float64)(p[0:2]))), acc1.Add(archsimd.LoadFloat64x2Array((*[2]float64)(p[2:4])))
		acc2, acc3 = acc2.Add(archsimd.LoadFloat64x2Array((*[2]float64)(p[4:6]))), acc3.Add(archsimd.LoadFloat64x2Array((*[2]float64)(p[6:8])))
	}
	for ; i+4 <= n; i += 4 {
		p := (*[4]float64)(vals[i : i+4])
		acc0, acc1 = acc0.Add(archsimd.LoadFloat64x2Array((*[2]float64)(p[0:2]))), acc1.Add(archsimd.LoadFloat64x2Array((*[2]float64)(p[2:4])))
	}
	acc0 = acc0.Add(acc1).Add(acc2.Add(acc3))
	sum := acc0.GetElem(0) + acc0.GetElem(1)
	for ; i < n; i++ {
		sum += vals[i]
	}
	return sum
}
