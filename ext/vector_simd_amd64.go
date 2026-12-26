//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package ext

import (
	"math"
	"simd/archsimd"
)

func init() {
	if !archsimd.X86.AVX2() || !archsimd.X86.FMA() {
		return
	}
	l2DistSqF32Impl = l2DistSqF32AVX2
	cosineDistF32Impl = cosineDistF32AVX2
	innerProductF32Impl = innerProductF32AVX2
	l1DistF32Impl = l1DistF32AVX2
	normSqF32Impl = normSqF32AVX2

	l2DistSqF64Impl = l2DistSqF64AVX2
	cosineDistF64Impl = cosineDistF64AVX2
	innerProductF64Impl = innerProductF64AVX2
	l1DistF64Impl = l1DistF64AVX2
	normSqF64Impl = normSqF64AVX2
}

func sumF32x8ToF64(v archsimd.Float32x8) float64 {
	var tmp [8]float32
	v.StoreArray(&tmp)
	return float64(tmp[0]) + float64(tmp[1]) + float64(tmp[2]) + float64(tmp[3]) +
		float64(tmp[4]) + float64(tmp[5]) + float64(tmp[6]) + float64(tmp[7])
}

func sumF64x4(v archsimd.Float64x4) float64 {
	var tmp [4]float64
	v.StoreArray(&tmp)
	return (tmp[0] + tmp[1]) + (tmp[2] + tmp[3])
}

func l2DistSqF32AVX2(a, b []float32) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 8 {
		return l2DistSqF32Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		pa := (*[16]float32)(a[i : i+16])
		pb := (*[16]float32)(b[i : i+16])
		d0 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[0:8])).Sub(archsimd.LoadFloat32x8Array((*[8]float32)(pb[0:8])))
		d1 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[8:16])).Sub(archsimd.LoadFloat32x8Array((*[8]float32)(pb[8:16])))
		acc0 = d0.MulAdd(d0, acc0)
		acc1 = d1.MulAdd(d1, acc1)
	}
	for ; i+8 <= n; i += 8 {
		d := archsimd.LoadFloat32x8Array((*[8]float32)(a[i : i+8])).Sub(archsimd.LoadFloat32x8Array((*[8]float32)(b[i : i+8])))
		acc0 = d.MulAdd(d, acc0)
	}
	sum := sumF32x8ToF64(acc0) + sumF32x8ToF64(acc1)
	for ; i < n; i++ {
		d := float64(a[i]) - float64(b[i])
		sum += d * d
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

func cosineDistF32AVX2(a, b []float32) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 8 {
		return cosineDistF32Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	dot0 := archsimd.BroadcastFloat32x8(0)
	dot1 := archsimd.BroadcastFloat32x8(0)
	na0 := archsimd.BroadcastFloat32x8(0)
	na1 := archsimd.BroadcastFloat32x8(0)
	nb0 := archsimd.BroadcastFloat32x8(0)
	nb1 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		pa := (*[16]float32)(a[i : i+16])
		pb := (*[16]float32)(b[i : i+16])
		va0 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[0:8]))
		vb0 := archsimd.LoadFloat32x8Array((*[8]float32)(pb[0:8]))
		va1 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[8:16]))
		vb1 := archsimd.LoadFloat32x8Array((*[8]float32)(pb[8:16]))
		dot0 = va0.MulAdd(vb0, dot0)
		dot1 = va1.MulAdd(vb1, dot1)
		na0 = va0.MulAdd(va0, na0)
		na1 = va1.MulAdd(va1, na1)
		nb0 = vb0.MulAdd(vb0, nb0)
		nb1 = vb1.MulAdd(vb1, nb1)
	}
	for ; i+8 <= n; i += 8 {
		va := archsimd.LoadFloat32x8Array((*[8]float32)(a[i : i+8]))
		vb := archsimd.LoadFloat32x8Array((*[8]float32)(b[i : i+8]))
		dot0 = va.MulAdd(vb, dot0)
		na0 = va.MulAdd(va, na0)
		nb0 = vb.MulAdd(vb, nb0)
	}
	dot := sumF32x8ToF64(dot0) + sumF32x8ToF64(dot1)
	na := sumF32x8ToF64(na0) + sumF32x8ToF64(na1)
	nb := sumF32x8ToF64(nb0) + sumF32x8ToF64(nb1)
	for ; i < n; i++ {
		av, bv := float64(a[i]), float64(b[i])
		dot += av * bv
		na += av * av
		nb += bv * bv
	}
	archsimd.ClearAVXUpperBits()
	return finalizeCosine(dot, na, nb)
}

func innerProductF32AVX2(a, b []float32) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 8 {
		return innerProductF32Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		pa := (*[16]float32)(a[i : i+16])
		pb := (*[16]float32)(b[i : i+16])
		acc0 = archsimd.LoadFloat32x8Array((*[8]float32)(pa[0:8])).MulAdd(archsimd.LoadFloat32x8Array((*[8]float32)(pb[0:8])), acc0)
		acc1 = archsimd.LoadFloat32x8Array((*[8]float32)(pa[8:16])).MulAdd(archsimd.LoadFloat32x8Array((*[8]float32)(pb[8:16])), acc1)
	}
	for ; i+8 <= n; i += 8 {
		acc0 = archsimd.LoadFloat32x8Array((*[8]float32)(a[i:i+8])).MulAdd(archsimd.LoadFloat32x8Array((*[8]float32)(b[i:i+8])), acc0)
	}
	sum := sumF32x8ToF64(acc0) + sumF32x8ToF64(acc1)
	for ; i < n; i++ {
		sum += float64(a[i]) * float64(b[i])
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

func l1DistF32AVX2(a, b []float32) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 8 {
		return l1DistF32Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		pa := (*[16]float32)(a[i : i+16])
		pb := (*[16]float32)(b[i : i+16])
		d0 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[0:8])).Sub(archsimd.LoadFloat32x8Array((*[8]float32)(pb[0:8]))).Abs()
		d1 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[8:16])).Sub(archsimd.LoadFloat32x8Array((*[8]float32)(pb[8:16]))).Abs()
		acc0 = acc0.Add(d0)
		acc1 = acc1.Add(d1)
	}
	for ; i+8 <= n; i += 8 {
		d := archsimd.LoadFloat32x8Array((*[8]float32)(a[i : i+8])).Sub(archsimd.LoadFloat32x8Array((*[8]float32)(b[i : i+8]))).Abs()
		acc0 = acc0.Add(d)
	}
	sum := sumF32x8ToF64(acc0) + sumF32x8ToF64(acc1)
	for ; i < n; i++ {
		sum += math.Abs(float64(a[i]) - float64(b[i]))
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

func normSqF32AVX2(a []float32) float64 {
	n := len(a)
	if n < 8 {
		return normSqF32Scalar(a)
	}
	a = a[:n]
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		pa := (*[16]float32)(a[i : i+16])
		v0 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[0:8]))
		v1 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[8:16]))
		acc0 = v0.MulAdd(v0, acc0)
		acc1 = v1.MulAdd(v1, acc1)
	}
	for ; i+8 <= n; i += 8 {
		v := archsimd.LoadFloat32x8Array((*[8]float32)(a[i : i+8]))
		acc0 = v.MulAdd(v, acc0)
	}
	sum := sumF32x8ToF64(acc0) + sumF32x8ToF64(acc1)
	for ; i < n; i++ {
		v := float64(a[i])
		sum += v * v
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

func l2DistSqF64AVX2(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 4 {
		return l2DistSqF64Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat64x4(0)
	acc1 := archsimd.BroadcastFloat64x4(0)
	i := 0
	for ; i+8 <= n; i += 8 {
		pa := (*[8]float64)(a[i : i+8])
		pb := (*[8]float64)(b[i : i+8])
		d0 := archsimd.LoadFloat64x4Array((*[4]float64)(pa[0:4])).Sub(archsimd.LoadFloat64x4Array((*[4]float64)(pb[0:4])))
		d1 := archsimd.LoadFloat64x4Array((*[4]float64)(pa[4:8])).Sub(archsimd.LoadFloat64x4Array((*[4]float64)(pb[4:8])))
		acc0 = d0.MulAdd(d0, acc0)
		acc1 = d1.MulAdd(d1, acc1)
	}
	for ; i+4 <= n; i += 4 {
		d := archsimd.LoadFloat64x4Array((*[4]float64)(a[i : i+4])).Sub(archsimd.LoadFloat64x4Array((*[4]float64)(b[i : i+4])))
		acc0 = d.MulAdd(d, acc0)
	}
	sum := sumF64x4(acc0) + sumF64x4(acc1)
	for ; i < n; i++ {
		d := a[i] - b[i]
		sum += d * d
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

func cosineDistF64AVX2(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 4 {
		return cosineDistF64Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	dot0 := archsimd.BroadcastFloat64x4(0)
	dot1 := archsimd.BroadcastFloat64x4(0)
	na0 := archsimd.BroadcastFloat64x4(0)
	na1 := archsimd.BroadcastFloat64x4(0)
	nb0 := archsimd.BroadcastFloat64x4(0)
	nb1 := archsimd.BroadcastFloat64x4(0)
	i := 0
	for ; i+8 <= n; i += 8 {
		pa := (*[8]float64)(a[i : i+8])
		pb := (*[8]float64)(b[i : i+8])
		va0 := archsimd.LoadFloat64x4Array((*[4]float64)(pa[0:4]))
		vb0 := archsimd.LoadFloat64x4Array((*[4]float64)(pb[0:4]))
		va1 := archsimd.LoadFloat64x4Array((*[4]float64)(pa[4:8]))
		vb1 := archsimd.LoadFloat64x4Array((*[4]float64)(pb[4:8]))
		dot0 = va0.MulAdd(vb0, dot0)
		dot1 = va1.MulAdd(vb1, dot1)
		na0 = va0.MulAdd(va0, na0)
		na1 = va1.MulAdd(va1, na1)
		nb0 = vb0.MulAdd(vb0, nb0)
		nb1 = vb1.MulAdd(vb1, nb1)
	}
	for ; i+4 <= n; i += 4 {
		va := archsimd.LoadFloat64x4Array((*[4]float64)(a[i : i+4]))
		vb := archsimd.LoadFloat64x4Array((*[4]float64)(b[i : i+4]))
		dot0 = va.MulAdd(vb, dot0)
		na0 = va.MulAdd(va, na0)
		nb0 = vb.MulAdd(vb, nb0)
	}
	dot := sumF64x4(dot0) + sumF64x4(dot1)
	na := sumF64x4(na0) + sumF64x4(na1)
	nb := sumF64x4(nb0) + sumF64x4(nb1)
	for ; i < n; i++ {
		av, bv := a[i], b[i]
		dot += av * bv
		na += av * av
		nb += bv * bv
	}
	archsimd.ClearAVXUpperBits()
	return finalizeCosine(dot, na, nb)
}

func innerProductF64AVX2(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 4 {
		return innerProductF64Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat64x4(0)
	acc1 := archsimd.BroadcastFloat64x4(0)
	i := 0
	for ; i+8 <= n; i += 8 {
		pa := (*[8]float64)(a[i : i+8])
		pb := (*[8]float64)(b[i : i+8])
		acc0 = archsimd.LoadFloat64x4Array((*[4]float64)(pa[0:4])).MulAdd(archsimd.LoadFloat64x4Array((*[4]float64)(pb[0:4])), acc0)
		acc1 = archsimd.LoadFloat64x4Array((*[4]float64)(pa[4:8])).MulAdd(archsimd.LoadFloat64x4Array((*[4]float64)(pb[4:8])), acc1)
	}
	for ; i+4 <= n; i += 4 {
		acc0 = archsimd.LoadFloat64x4Array((*[4]float64)(a[i:i+4])).MulAdd(archsimd.LoadFloat64x4Array((*[4]float64)(b[i:i+4])), acc0)
	}
	sum := sumF64x4(acc0) + sumF64x4(acc1)
	for ; i < n; i++ {
		sum += a[i] * b[i]
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

func l1DistF64AVX2(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 4 {
		return l1DistF64Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat64x4(0)
	acc1 := archsimd.BroadcastFloat64x4(0)
	i := 0
	for ; i+8 <= n; i += 8 {
		pa := (*[8]float64)(a[i : i+8])
		pb := (*[8]float64)(b[i : i+8])
		d0 := archsimd.LoadFloat64x4Array((*[4]float64)(pa[0:4])).Sub(archsimd.LoadFloat64x4Array((*[4]float64)(pb[0:4]))).Abs()
		d1 := archsimd.LoadFloat64x4Array((*[4]float64)(pa[4:8])).Sub(archsimd.LoadFloat64x4Array((*[4]float64)(pb[4:8]))).Abs()
		acc0 = acc0.Add(d0)
		acc1 = acc1.Add(d1)
	}
	for ; i+4 <= n; i += 4 {
		d := archsimd.LoadFloat64x4Array((*[4]float64)(a[i : i+4])).Sub(archsimd.LoadFloat64x4Array((*[4]float64)(b[i : i+4]))).Abs()
		acc0 = acc0.Add(d)
	}
	sum := sumF64x4(acc0) + sumF64x4(acc1)
	for ; i < n; i++ {
		sum += math.Abs(a[i] - b[i])
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

func normSqF64AVX2(a []float64) float64 {
	n := len(a)
	if n < 4 {
		return normSqF64Scalar(a)
	}
	a = a[:n]
	acc0 := archsimd.BroadcastFloat64x4(0)
	acc1 := archsimd.BroadcastFloat64x4(0)
	i := 0
	for ; i+8 <= n; i += 8 {
		pa := (*[8]float64)(a[i : i+8])
		v0 := archsimd.LoadFloat64x4Array((*[4]float64)(pa[0:4]))
		v1 := archsimd.LoadFloat64x4Array((*[4]float64)(pa[4:8]))
		acc0 = v0.MulAdd(v0, acc0)
		acc1 = v1.MulAdd(v1, acc1)
	}
	for ; i+4 <= n; i += 4 {
		v := archsimd.LoadFloat64x4Array((*[4]float64)(a[i : i+4]))
		acc0 = v.MulAdd(v, acc0)
	}
	sum := sumF64x4(acc0) + sumF64x4(acc1)
	for ; i < n; i++ {
		sum += a[i] * a[i]
	}
	archsimd.ClearAVXUpperBits()
	return sum
}
