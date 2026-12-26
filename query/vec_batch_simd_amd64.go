//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package query

import "simd/archsimd"

var (
	vecAddInt64Impl        = vecAddInt64Scalar
	vecSubInt64Impl        = vecSubInt64Scalar
	vecAddFloat64Impl      = vecAddFloat64Scalar
	vecSubFloat64Impl      = vecSubFloat64Scalar
	vecMulFloat64Impl      = vecMulFloat64Scalar
	vecDivFloat64Impl      = vecDivFloat64Scalar
	vecFilterInt64GTImpl   = vecFilterInt64GTScalar
	vecFilterInt64EQImpl   = vecFilterInt64EQScalar
	vecFilterInt64LTImpl   = vecFilterInt64LTScalar
	vecFilterFloat64GTImpl = vecFilterFloat64GTScalar
	vecSumInt64AllImpl     = vecSumInt64AllScalar
	vecSumFloat64AllImpl   = vecSumFloat64AllScalar
)

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	vecAddInt64Impl = vecAddInt64AVX2
	vecSubInt64Impl = vecSubInt64AVX2
	vecAddFloat64Impl = vecAddFloat64AVX2
	vecSubFloat64Impl = vecSubFloat64AVX2
	vecMulFloat64Impl = vecMulFloat64AVX2
	vecDivFloat64Impl = vecDivFloat64AVX2
	vecFilterInt64GTImpl = vecFilterInt64GTAVX2
	vecFilterInt64EQImpl = vecFilterInt64EQAVX2
	vecFilterInt64LTImpl = vecFilterInt64LTAVX2
	vecFilterFloat64GTImpl = vecFilterFloat64GTAVX2
	vecSumInt64AllImpl = vecSumInt64AllAVX2
	vecSumFloat64AllImpl = vecSumFloat64AllAVX2
}

func vecAddInt64AVX2(dst, a, b []int64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		av := archsimd.LoadInt64x4Array((*[4]int64)(a[i : i+4]))
		bv := archsimd.LoadInt64x4Array((*[4]int64)(b[i : i+4]))
		av.Add(bv).StoreArray((*[4]int64)(dst[i : i+4]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] + b[i]
	}
	archsimd.ClearAVXUpperBits()
}

func vecSubInt64AVX2(dst, a, b []int64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		av := archsimd.LoadInt64x4Array((*[4]int64)(a[i : i+4]))
		bv := archsimd.LoadInt64x4Array((*[4]int64)(b[i : i+4]))
		av.Sub(bv).StoreArray((*[4]int64)(dst[i : i+4]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] - b[i]
	}
	archsimd.ClearAVXUpperBits()
}

func vecAddFloat64AVX2(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		av := archsimd.LoadFloat64x4Array((*[4]float64)(a[i : i+4]))
		bv := archsimd.LoadFloat64x4Array((*[4]float64)(b[i : i+4]))
		av.Add(bv).StoreArray((*[4]float64)(dst[i : i+4]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] + b[i]
	}
	archsimd.ClearAVXUpperBits()
}

func vecSubFloat64AVX2(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		av := archsimd.LoadFloat64x4Array((*[4]float64)(a[i : i+4]))
		bv := archsimd.LoadFloat64x4Array((*[4]float64)(b[i : i+4]))
		av.Sub(bv).StoreArray((*[4]float64)(dst[i : i+4]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] - b[i]
	}
	archsimd.ClearAVXUpperBits()
}

func vecMulFloat64AVX2(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		av := archsimd.LoadFloat64x4Array((*[4]float64)(a[i : i+4]))
		bv := archsimd.LoadFloat64x4Array((*[4]float64)(b[i : i+4]))
		av.Mul(bv).StoreArray((*[4]float64)(dst[i : i+4]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] * b[i]
	}
	archsimd.ClearAVXUpperBits()
}

func vecDivFloat64AVX2(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		av := archsimd.LoadFloat64x4Array((*[4]float64)(a[i : i+4]))
		bv := archsimd.LoadFloat64x4Array((*[4]float64)(b[i : i+4]))
		av.Div(bv).StoreArray((*[4]float64)(dst[i : i+4]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] / b[i]
	}
	archsimd.ClearAVXUpperBits()
}

func vecFilterInt64GTAVX2(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	tv := archsimd.BroadcastInt64x4(thresh)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		base := w << 6
		var m uint64
		for k := 0; k < 64; k += 4 {
			bits4 := archsimd.LoadInt64x4Array((*[4]int64)(vals[base+k : base+k+4])).Greater(tv).ToBits()
			m |= uint64(bits4) << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] > thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	archsimd.ClearAVXUpperBits()
}

func vecFilterInt64EQAVX2(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	tv := archsimd.BroadcastInt64x4(thresh)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		base := w << 6
		var m uint64
		for k := 0; k < 64; k += 4 {
			bits4 := archsimd.LoadInt64x4Array((*[4]int64)(vals[base+k : base+k+4])).Equal(tv).ToBits()
			m |= uint64(bits4) << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] == thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	archsimd.ClearAVXUpperBits()
}

func vecFilterInt64LTAVX2(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	tv := archsimd.BroadcastInt64x4(thresh)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		base := w << 6
		var m uint64
		for k := 0; k < 64; k += 4 {
			bits4 := archsimd.LoadInt64x4Array((*[4]int64)(vals[base+k : base+k+4])).Less(tv).ToBits()
			m |= uint64(bits4) << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] < thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	archsimd.ClearAVXUpperBits()
}

func vecFilterFloat64GTAVX2(vals []float64, thresh float64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	tv := archsimd.BroadcastFloat64x4(thresh)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		base := w << 6
		var m uint64
		for k := 0; k < 64; k += 4 {
			bits4 := archsimd.LoadFloat64x4Array((*[4]float64)(vals[base+k : base+k+4])).Greater(tv).ToBits()
			m |= uint64(bits4) << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] > thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	archsimd.ClearAVXUpperBits()
}

func vecSumInt64AllAVX2(vals []int64) int64 {
	n := len(vals)
	var acc archsimd.Int64x4
	i := 0
	for ; i+4 <= n; i += 4 {
		acc = acc.Add(archsimd.LoadInt64x4Array((*[4]int64)(vals[i : i+4])))
	}
	var out [4]int64
	acc.StoreArray(&out)
	sum := out[0] + out[1] + out[2] + out[3]
	for ; i < n; i++ {
		sum += vals[i]
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

func vecSumFloat64AllAVX2(vals []float64) float64 {
	n := len(vals)
	var acc archsimd.Float64x4
	i := 0
	for ; i+4 <= n; i += 4 {
		acc = acc.Add(archsimd.LoadFloat64x4Array((*[4]float64)(vals[i : i+4])))
	}
	var out [4]float64
	acc.StoreArray(&out)
	sum := out[0] + out[1] + out[2] + out[3]
	for ; i < n; i++ {
		sum += vals[i]
	}
	archsimd.ClearAVXUpperBits()
	return sum
}
