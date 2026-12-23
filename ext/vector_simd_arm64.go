//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package ext

import (
	"math"
	"simd/archsimd"
)

func init() {
	l2DistSqF32Impl = l2DistSqF32NEON
	cosineDistF32Impl = cosineDistF32NEON
	innerProductF32Impl = innerProductF32NEON
	l1DistF32Impl = l1DistF32NEON
	normSqF32Impl = normSqF32NEON

	l2DistSqF64Impl = l2DistSqF64NEON
	cosineDistF64Impl = cosineDistF64NEON
	innerProductF64Impl = innerProductF64NEON
	l1DistF64Impl = l1DistF64NEON
	normSqF64Impl = normSqF64NEON
}

func sumF32x4ToF64(v archsimd.Float32x4) float64 {
	return float64(v.GetElem(0)) + float64(v.GetElem(1)) +
		float64(v.GetElem(2)) + float64(v.GetElem(3))
}

func sumF64x2(v archsimd.Float64x2) float64 {
	return v.GetElem(0) + v.GetElem(1)
}

func l2DistSqF32NEON(a, b []float32) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 4 {
		return l2DistSqF32Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		pa := (*[16]float32)(a[i : i+16])
		pb := (*[16]float32)(b[i : i+16])
		d0 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[0:4])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(pb[0:4])))
		d1 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[4:8])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(pb[4:8])))
		d2 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[8:12])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(pb[8:12])))
		d3 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[12:16])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(pb[12:16])))
		acc0 = d0.MulAdd(d0, acc0)
		acc1 = d1.MulAdd(d1, acc1)
		acc2 = d2.MulAdd(d2, acc2)
		acc3 = d3.MulAdd(d3, acc3)
	}
	for ; i+4 <= n; i += 4 {
		d := archsimd.LoadFloat32x4Array((*[4]float32)(a[i : i+4])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(b[i : i+4])))
		acc0 = d.MulAdd(d, acc0)
	}
	sum := sumF32x4ToF64(acc0) + sumF32x4ToF64(acc1) + sumF32x4ToF64(acc2) + sumF32x4ToF64(acc3)
	for ; i < n; i++ {
		d := float64(a[i]) - float64(b[i])
		sum += d * d
	}
	return sum
}

func cosineDistF32NEON(a, b []float32) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 4 {
		return cosineDistF32Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	dot0 := archsimd.BroadcastFloat32x4(0)
	dot1 := archsimd.BroadcastFloat32x4(0)
	na0 := archsimd.BroadcastFloat32x4(0)
	na1 := archsimd.BroadcastFloat32x4(0)
	nb0 := archsimd.BroadcastFloat32x4(0)
	nb1 := archsimd.BroadcastFloat32x4(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		pa := (*[16]float32)(a[i : i+16])
		pb := (*[16]float32)(b[i : i+16])
		va0 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[0:4]))
		vb0 := archsimd.LoadFloat32x4Array((*[4]float32)(pb[0:4]))
		va1 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[4:8]))
		vb1 := archsimd.LoadFloat32x4Array((*[4]float32)(pb[4:8]))
		dot0 = va0.MulAdd(vb0, dot0)
		dot1 = va1.MulAdd(vb1, dot1)
		na0 = va0.MulAdd(va0, na0)
		na1 = va1.MulAdd(va1, na1)
		nb0 = vb0.MulAdd(vb0, nb0)
		nb1 = vb1.MulAdd(vb1, nb1)
		va2 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[8:12]))
		vb2 := archsimd.LoadFloat32x4Array((*[4]float32)(pb[8:12]))
		va3 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[12:16]))
		vb3 := archsimd.LoadFloat32x4Array((*[4]float32)(pb[12:16]))
		dot0 = va2.MulAdd(vb2, dot0)
		dot1 = va3.MulAdd(vb3, dot1)
		na0 = va2.MulAdd(va2, na0)
		na1 = va3.MulAdd(va3, na1)
		nb0 = vb2.MulAdd(vb2, nb0)
		nb1 = vb3.MulAdd(vb3, nb1)
	}
	for ; i+4 <= n; i += 4 {
		va := archsimd.LoadFloat32x4Array((*[4]float32)(a[i : i+4]))
		vb := archsimd.LoadFloat32x4Array((*[4]float32)(b[i : i+4]))
		dot0 = va.MulAdd(vb, dot0)
		na0 = va.MulAdd(va, na0)
		nb0 = vb.MulAdd(vb, nb0)
	}
	dot := sumF32x4ToF64(dot0) + sumF32x4ToF64(dot1)
	na := sumF32x4ToF64(na0) + sumF32x4ToF64(na1)
	nb := sumF32x4ToF64(nb0) + sumF32x4ToF64(nb1)
	for ; i < n; i++ {
		av, bv := float64(a[i]), float64(b[i])
		dot += av * bv
		na += av * av
		nb += bv * bv
	}
	return finalizeCosine(dot, na, nb)
}

func innerProductF32NEON(a, b []float32) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 4 {
		return innerProductF32Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		pa := (*[16]float32)(a[i : i+16])
		pb := (*[16]float32)(b[i : i+16])
		acc0 = archsimd.LoadFloat32x4Array((*[4]float32)(pa[0:4])).MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(pb[0:4])), acc0)
		acc1 = archsimd.LoadFloat32x4Array((*[4]float32)(pa[4:8])).MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(pb[4:8])), acc1)
		acc2 = archsimd.LoadFloat32x4Array((*[4]float32)(pa[8:12])).MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(pb[8:12])), acc2)
		acc3 = archsimd.LoadFloat32x4Array((*[4]float32)(pa[12:16])).MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(pb[12:16])), acc3)
	}
	for ; i+4 <= n; i += 4 {
		acc0 = archsimd.LoadFloat32x4Array((*[4]float32)(a[i:i+4])).MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(b[i:i+4])), acc0)
	}
	sum := sumF32x4ToF64(acc0) + sumF32x4ToF64(acc1) + sumF32x4ToF64(acc2) + sumF32x4ToF64(acc3)
	for ; i < n; i++ {
		sum += float64(a[i]) * float64(b[i])
	}
	return sum
}

func l1DistF32NEON(a, b []float32) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 4 {
		return l1DistF32Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	i := 0
	for ; i+8 <= n; i += 8 {
		pa := (*[8]float32)(a[i : i+8])
		pb := (*[8]float32)(b[i : i+8])
		d0 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[0:4])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(pb[0:4]))).Abs()
		d1 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[4:8])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(pb[4:8]))).Abs()
		acc0 = acc0.Add(d0)
		acc1 = acc1.Add(d1)
	}
	for ; i+4 <= n; i += 4 {
		d := archsimd.LoadFloat32x4Array((*[4]float32)(a[i : i+4])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(b[i : i+4]))).Abs()
		acc0 = acc0.Add(d)
	}
	sum := sumF32x4ToF64(acc0) + sumF32x4ToF64(acc1)
	for ; i < n; i++ {
		sum += math.Abs(float64(a[i]) - float64(b[i]))
	}
	return sum
}

func normSqF32NEON(a []float32) float64 {
	n := len(a)
	if n < 4 {
		return normSqF32Scalar(a)
	}
	a = a[:n]
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	i := 0
	for ; i+8 <= n; i += 8 {
		pa := (*[8]float32)(a[i : i+8])
		v0 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[0:4]))
		v1 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[4:8]))
		acc0 = v0.MulAdd(v0, acc0)
		acc1 = v1.MulAdd(v1, acc1)
	}
	for ; i+4 <= n; i += 4 {
		v := archsimd.LoadFloat32x4Array((*[4]float32)(a[i : i+4]))
		acc0 = v.MulAdd(v, acc0)
	}
	sum := sumF32x4ToF64(acc0) + sumF32x4ToF64(acc1)
	for ; i < n; i++ {
		v := float64(a[i])
		sum += v * v
	}
	return sum
}

func l2DistSqF64NEON(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 2 {
		return l2DistSqF64Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat64x2(0)
	acc1 := archsimd.BroadcastFloat64x2(0)
	i := 0
	for ; i+4 <= n; i += 4 {
		pa := (*[4]float64)(a[i : i+4])
		pb := (*[4]float64)(b[i : i+4])
		d0 := archsimd.LoadFloat64x2Array((*[2]float64)(pa[0:2])).Sub(archsimd.LoadFloat64x2Array((*[2]float64)(pb[0:2])))
		d1 := archsimd.LoadFloat64x2Array((*[2]float64)(pa[2:4])).Sub(archsimd.LoadFloat64x2Array((*[2]float64)(pb[2:4])))
		acc0 = d0.MulAdd(d0, acc0)
		acc1 = d1.MulAdd(d1, acc1)
	}
	for ; i+2 <= n; i += 2 {
		d := archsimd.LoadFloat64x2Array((*[2]float64)(a[i : i+2])).Sub(archsimd.LoadFloat64x2Array((*[2]float64)(b[i : i+2])))
		acc0 = d.MulAdd(d, acc0)
	}
	sum := sumF64x2(acc0) + sumF64x2(acc1)
	for ; i < n; i++ {
		d := a[i] - b[i]
		sum += d * d
	}
	return sum
}

func cosineDistF64NEON(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 2 {
		return cosineDistF64Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	dot0 := archsimd.BroadcastFloat64x2(0)
	dot1 := archsimd.BroadcastFloat64x2(0)
	na0 := archsimd.BroadcastFloat64x2(0)
	na1 := archsimd.BroadcastFloat64x2(0)
	nb0 := archsimd.BroadcastFloat64x2(0)
	nb1 := archsimd.BroadcastFloat64x2(0)
	i := 0
	for ; i+4 <= n; i += 4 {
		pa := (*[4]float64)(a[i : i+4])
		pb := (*[4]float64)(b[i : i+4])
		va0 := archsimd.LoadFloat64x2Array((*[2]float64)(pa[0:2]))
		vb0 := archsimd.LoadFloat64x2Array((*[2]float64)(pb[0:2]))
		va1 := archsimd.LoadFloat64x2Array((*[2]float64)(pa[2:4]))
		vb1 := archsimd.LoadFloat64x2Array((*[2]float64)(pb[2:4]))
		dot0 = va0.MulAdd(vb0, dot0)
		dot1 = va1.MulAdd(vb1, dot1)
		na0 = va0.MulAdd(va0, na0)
		na1 = va1.MulAdd(va1, na1)
		nb0 = vb0.MulAdd(vb0, nb0)
		nb1 = vb1.MulAdd(vb1, nb1)
	}
	for ; i+2 <= n; i += 2 {
		va := archsimd.LoadFloat64x2Array((*[2]float64)(a[i : i+2]))
		vb := archsimd.LoadFloat64x2Array((*[2]float64)(b[i : i+2]))
		dot0 = va.MulAdd(vb, dot0)
		na0 = va.MulAdd(va, na0)
		nb0 = vb.MulAdd(vb, nb0)
	}
	dot := sumF64x2(dot0) + sumF64x2(dot1)
	na := sumF64x2(na0) + sumF64x2(na1)
	nb := sumF64x2(nb0) + sumF64x2(nb1)
	for ; i < n; i++ {
		av, bv := a[i], b[i]
		dot += av * bv
		na += av * av
		nb += bv * bv
	}
	return finalizeCosine(dot, na, nb)
}

func innerProductF64NEON(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 2 {
		return innerProductF64Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat64x2(0)
	acc1 := archsimd.BroadcastFloat64x2(0)
	i := 0
	for ; i+4 <= n; i += 4 {
		pa := (*[4]float64)(a[i : i+4])
		pb := (*[4]float64)(b[i : i+4])
		acc0 = archsimd.LoadFloat64x2Array((*[2]float64)(pa[0:2])).MulAdd(archsimd.LoadFloat64x2Array((*[2]float64)(pb[0:2])), acc0)
		acc1 = archsimd.LoadFloat64x2Array((*[2]float64)(pa[2:4])).MulAdd(archsimd.LoadFloat64x2Array((*[2]float64)(pb[2:4])), acc1)
	}
	for ; i+2 <= n; i += 2 {
		acc0 = archsimd.LoadFloat64x2Array((*[2]float64)(a[i:i+2])).MulAdd(archsimd.LoadFloat64x2Array((*[2]float64)(b[i:i+2])), acc0)
	}
	sum := sumF64x2(acc0) + sumF64x2(acc1)
	for ; i < n; i++ {
		sum += a[i] * b[i]
	}
	return sum
}

func l1DistF64NEON(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 2 {
		return l1DistF64Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat64x2(0)
	acc1 := archsimd.BroadcastFloat64x2(0)
	i := 0
	for ; i+4 <= n; i += 4 {
		pa := (*[4]float64)(a[i : i+4])
		pb := (*[4]float64)(b[i : i+4])
		d0 := archsimd.LoadFloat64x2Array((*[2]float64)(pa[0:2])).Sub(archsimd.LoadFloat64x2Array((*[2]float64)(pb[0:2]))).Abs()
		d1 := archsimd.LoadFloat64x2Array((*[2]float64)(pa[2:4])).Sub(archsimd.LoadFloat64x2Array((*[2]float64)(pb[2:4]))).Abs()
		acc0 = acc0.Add(d0)
		acc1 = acc1.Add(d1)
	}
	for ; i+2 <= n; i += 2 {
		d := archsimd.LoadFloat64x2Array((*[2]float64)(a[i : i+2])).Sub(archsimd.LoadFloat64x2Array((*[2]float64)(b[i : i+2]))).Abs()
		acc0 = acc0.Add(d)
	}
	sum := sumF64x2(acc0) + sumF64x2(acc1)
	for ; i < n; i++ {
		sum += math.Abs(a[i] - b[i])
	}
	return sum
}

func normSqF64NEON(a []float64) float64 {
	n := len(a)
	if n < 2 {
		return normSqF64Scalar(a)
	}
	a = a[:n]
	acc0 := archsimd.BroadcastFloat64x2(0)
	acc1 := archsimd.BroadcastFloat64x2(0)
	i := 0
	for ; i+4 <= n; i += 4 {
		pa := (*[4]float64)(a[i : i+4])
		v0 := archsimd.LoadFloat64x2Array((*[2]float64)(pa[0:2]))
		v1 := archsimd.LoadFloat64x2Array((*[2]float64)(pa[2:4]))
		acc0 = v0.MulAdd(v0, acc0)
		acc1 = v1.MulAdd(v1, acc1)
	}
	for ; i+2 <= n; i += 2 {
		v := archsimd.LoadFloat64x2Array((*[2]float64)(a[i : i+2]))
		acc0 = v.MulAdd(v, acc0)
	}
	sum := sumF64x2(acc0) + sumF64x2(acc1)
	for ; i < n; i++ {
		sum += a[i] * a[i]
	}
	return sum
}
