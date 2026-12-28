//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package hnsw

import "simd/archsimd"

func init() {
	dotF32Impl = dotF32NEON
	l2SqF32Impl = l2SqF32NEON
	cosineF32Impl = cosineF32NEON
	normSqF32Impl = normSqF32NEON
	dotSQ8Impl = dotSQ8NEON
	l2SqSQ8Impl = l2SqSQ8NEON
	dotSQ8SignedByteImpl = dotSQ8SignedByteNEON
	dotF32SQ8SignedImpl = dotF32SQ8SignedNEON
	l2SqF32SQ8SignedImpl = l2SqF32SQ8SignedNEON
	dotSQ4Impl = dotSQ4NEON
	dotAndSumSQ4Impl = dotAndSumSQ4NEON
	dotI8SQ4SplitImpl = dotI8SQ4SplitNEON
	dotF32SQ4Impl = dotF32SQ4NEON
	l2SqF32SQ4Impl = l2SqF32SQ4NEON
	l2SqSQ4NodesImpl = l2SqSQ4NodesNEON
}

func sumF32x4ToF64(v archsimd.Float32x4) float64 {
	return float64(v.GetElem(0)) + float64(v.GetElem(1)) +
		float64(v.GetElem(2)) + float64(v.GetElem(3))
}

func dotF32NEON(a, b []float32) float32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 4 {
		return dotF32Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)
	for len(a) >= 16 && len(b) >= 16 {
		pa := (*[16]float32)(a[:16])
		pb := (*[16]float32)(b[:16])
		acc0 = archsimd.LoadFloat32x4Array((*[4]float32)(pa[0:4])).MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(pb[0:4])), acc0)
		acc1 = archsimd.LoadFloat32x4Array((*[4]float32)(pa[4:8])).MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(pb[4:8])), acc1)
		acc2 = archsimd.LoadFloat32x4Array((*[4]float32)(pa[8:12])).MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(pb[8:12])), acc2)
		acc3 = archsimd.LoadFloat32x4Array((*[4]float32)(pa[12:16])).MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(pb[12:16])), acc3)
		if len(a) <= 16 || len(b) <= 16 {
			a, b = nil, nil
			break
		}
		a, b = a[16:], b[16:]
	}
	for len(a) >= 4 && len(b) >= 4 {
		acc0 = archsimd.LoadFloat32x4Array((*[4]float32)(a[:4])).MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(b[:4])), acc0)
		if len(a) <= 4 || len(b) <= 4 {
			a, b = nil, nil
			break
		}
		a, b = a[4:], b[4:]
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for i := range a {
		sum += float64(a[i]) * float64(b[i])
	}
	return float32(sum)
}

func l2SqF32NEON(a, b []float32) float32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 4 {
		return l2SqF32Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)
	for len(a) >= 16 && len(b) >= 16 {
		pa := (*[16]float32)(a[:16])
		pb := (*[16]float32)(b[:16])
		d0 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[0:4])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(pb[0:4])))
		d1 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[4:8])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(pb[4:8])))
		d2 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[8:12])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(pb[8:12])))
		d3 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[12:16])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(pb[12:16])))
		acc0 = d0.MulAdd(d0, acc0)
		acc1 = d1.MulAdd(d1, acc1)
		acc2 = d2.MulAdd(d2, acc2)
		acc3 = d3.MulAdd(d3, acc3)
		if len(a) <= 16 || len(b) <= 16 {
			a, b = nil, nil
			break
		}
		a, b = a[16:], b[16:]
	}
	for len(a) >= 4 && len(b) >= 4 {
		d := archsimd.LoadFloat32x4Array((*[4]float32)(a[:4])).Sub(archsimd.LoadFloat32x4Array((*[4]float32)(b[:4])))
		acc0 = d.MulAdd(d, acc0)
		if len(a) <= 4 || len(b) <= 4 {
			a, b = nil, nil
			break
		}
		a, b = a[4:], b[4:]
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for i := range a {
		d := float64(a[i]) - float64(b[i])
		sum += d * d
	}
	return float32(sum)
}

func cosineF32NEON(a, b []float32) float32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 4 {
		return cosineF32Scalar(a, b)
	}
	origA, origB := a[:n], b[:n]
	a, b = origA, origB
	dot0 := archsimd.BroadcastFloat32x4(0)
	dot1 := archsimd.BroadcastFloat32x4(0)
	dot2 := archsimd.BroadcastFloat32x4(0)
	dot3 := archsimd.BroadcastFloat32x4(0)
	na0 := archsimd.BroadcastFloat32x4(0)
	na1 := archsimd.BroadcastFloat32x4(0)
	na2 := archsimd.BroadcastFloat32x4(0)
	na3 := archsimd.BroadcastFloat32x4(0)
	nb0 := archsimd.BroadcastFloat32x4(0)
	nb1 := archsimd.BroadcastFloat32x4(0)
	nb2 := archsimd.BroadcastFloat32x4(0)
	nb3 := archsimd.BroadcastFloat32x4(0)
	for len(a) >= 16 && len(b) >= 16 {
		pa := (*[16]float32)(a[:16])
		pb := (*[16]float32)(b[:16])
		va0 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[0:4]))
		vb0 := archsimd.LoadFloat32x4Array((*[4]float32)(pb[0:4]))
		va1 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[4:8]))
		vb1 := archsimd.LoadFloat32x4Array((*[4]float32)(pb[4:8]))
		va2 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[8:12]))
		vb2 := archsimd.LoadFloat32x4Array((*[4]float32)(pb[8:12]))
		va3 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[12:16]))
		vb3 := archsimd.LoadFloat32x4Array((*[4]float32)(pb[12:16]))
		dot0 = va0.MulAdd(vb0, dot0)
		dot1 = va1.MulAdd(vb1, dot1)
		dot2 = va2.MulAdd(vb2, dot2)
		dot3 = va3.MulAdd(vb3, dot3)
		na0 = va0.MulAdd(va0, na0)
		na1 = va1.MulAdd(va1, na1)
		na2 = va2.MulAdd(va2, na2)
		na3 = va3.MulAdd(va3, na3)
		nb0 = vb0.MulAdd(vb0, nb0)
		nb1 = vb1.MulAdd(vb1, nb1)
		nb2 = vb2.MulAdd(vb2, nb2)
		nb3 = vb3.MulAdd(vb3, nb3)
		if len(a) <= 16 || len(b) <= 16 {
			a, b = nil, nil
			break
		}
		a, b = a[16:], b[16:]
	}
	for len(a) >= 4 && len(b) >= 4 {
		va := archsimd.LoadFloat32x4Array((*[4]float32)(a[:4]))
		vb := archsimd.LoadFloat32x4Array((*[4]float32)(b[:4]))
		dot0 = va.MulAdd(vb, dot0)
		na0 = va.MulAdd(va, na0)
		nb0 = vb.MulAdd(vb, nb0)
		if len(a) <= 4 || len(b) <= 4 {
			a, b = nil, nil
			break
		}
		a, b = a[4:], b[4:]
	}
	dot := sumF32x4ToF64(dot0.Add(dot1).Add(dot2.Add(dot3)))
	na := sumF32x4ToF64(na0.Add(na1).Add(na2.Add(na3)))
	nb := sumF32x4ToF64(nb0.Add(nb1).Add(nb2.Add(nb3)))
	for i := range a {
		av, bv := float64(a[i]), float64(b[i])
		dot += av * bv
		na += av * av
		nb += bv * bv
	}
	if na == 0 || nb == 0 || !isFiniteF64(dot) || !isFiniteF64(na) || !isFiniteF64(nb) {
		return cosineF32Scalar(origA, origB)
	}
	return finalizeCosineF32(dot, na, nb)
}

func normSqF32NEON(a []float32) float32 {
	n := len(a)
	if n < 4 {
		return normSqF32Scalar(a)
	}
	a = a[:n]
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)
	for len(a) >= 16 {
		pa := (*[16]float32)(a[:16])
		v0 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[0:4]))
		v1 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[4:8]))
		v2 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[8:12]))
		v3 := archsimd.LoadFloat32x4Array((*[4]float32)(pa[12:16]))
		acc0 = v0.MulAdd(v0, acc0)
		acc1 = v1.MulAdd(v1, acc1)
		acc2 = v2.MulAdd(v2, acc2)
		acc3 = v3.MulAdd(v3, acc3)
		if len(a) <= 16 {
			a = nil
			break
		}
		a = a[16:]
	}
	for len(a) >= 4 {
		v := archsimd.LoadFloat32x4Array((*[4]float32)(a[:4]))
		acc0 = v.MulAdd(v, acc0)
		if len(a) <= 4 {
			a = nil
			break
		}
		a = a[4:]
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for i := range a {
		v := float64(a[i])
		sum += v * v
	}
	return float32(sum)
}

func dotSQ8NEON(a, b []uint8) uint32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 16 {
		return dotSQ8Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastUint32x4(0)
	acc1 := archsimd.BroadcastUint32x4(0)
	acc2 := archsimd.BroadcastUint32x4(0)
	acc3 := archsimd.BroadcastUint32x4(0)
	for len(a) >= 32 && len(b) >= 32 {
		pa := (*[32]uint8)(a[:32])
		pb := (*[32]uint8)(b[:32])
		va0 := archsimd.LoadUint8x16Array((*[16]uint8)(pa[0:16]))
		vb0 := archsimd.LoadUint8x16Array((*[16]uint8)(pb[0:16]))
		p0Lo := va0.MulWidenLo(vb0)
		p0Hi := va0.HiToLo().MulWidenLo(vb0.HiToLo())
		acc0 = acc0.Add(p0Lo.ExtendLo4ToUint32())
		acc1 = acc1.Add(p0Lo.HiToLo().ExtendLo4ToUint32())
		acc2 = acc2.Add(p0Hi.ExtendLo4ToUint32())
		acc3 = acc3.Add(p0Hi.HiToLo().ExtendLo4ToUint32())

		va1 := archsimd.LoadUint8x16Array((*[16]uint8)(pa[16:32]))
		vb1 := archsimd.LoadUint8x16Array((*[16]uint8)(pb[16:32]))
		p1Lo := va1.MulWidenLo(vb1)
		p1Hi := va1.HiToLo().MulWidenLo(vb1.HiToLo())
		acc0 = acc0.Add(p1Lo.ExtendLo4ToUint32())
		acc1 = acc1.Add(p1Lo.HiToLo().ExtendLo4ToUint32())
		acc2 = acc2.Add(p1Hi.ExtendLo4ToUint32())
		acc3 = acc3.Add(p1Hi.HiToLo().ExtendLo4ToUint32())
		if len(a) <= 32 || len(b) <= 32 {
			a, b = nil, nil
			break
		}
		a, b = a[32:], b[32:]
	}
	for len(a) >= 16 && len(b) >= 16 {
		va := archsimd.LoadUint8x16Array((*[16]uint8)(a[:16]))
		vb := archsimd.LoadUint8x16Array((*[16]uint8)(b[:16]))
		pLo := va.MulWidenLo(vb)
		pHi := va.HiToLo().MulWidenLo(vb.HiToLo())
		acc0 = acc0.Add(pLo.ExtendLo4ToUint32())
		acc1 = acc1.Add(pLo.HiToLo().ExtendLo4ToUint32())
		acc2 = acc2.Add(pHi.ExtendLo4ToUint32())
		acc3 = acc3.Add(pHi.HiToLo().ExtendLo4ToUint32())
		if len(a) <= 16 || len(b) <= 16 {
			a, b = nil, nil
			break
		}
		a, b = a[16:], b[16:]
	}
	sum := acc0.Add(acc1).Add(acc2.Add(acc3)).ReduceSum()
	for i := range a {
		sum += uint32(a[i]) * uint32(b[i])
	}
	return sum
}

func l2SqSQ8NEON(a, b []uint8) uint32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 16 {
		return l2SqSQ8Scalar(a, b)
	}
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastUint32x4(0)
	acc1 := archsimd.BroadcastUint32x4(0)
	acc2 := archsimd.BroadcastUint32x4(0)
	acc3 := archsimd.BroadcastUint32x4(0)
	for len(a) >= 32 && len(b) >= 32 {
		pa := (*[32]uint8)(a[:32])
		pb := (*[32]uint8)(b[:32])
		va0 := archsimd.LoadUint8x16Array((*[16]uint8)(pa[0:16]))
		vb0 := archsimd.LoadUint8x16Array((*[16]uint8)(pb[0:16]))
		diff0 := va0.Max(vb0).Sub(va0.Min(vb0))
		d0Lo := diff0.MulWidenLo(diff0)
		d0Hi := diff0.HiToLo().MulWidenLo(diff0.HiToLo())
		acc0 = acc0.Add(d0Lo.ExtendLo4ToUint32())
		acc1 = acc1.Add(d0Lo.HiToLo().ExtendLo4ToUint32())
		acc2 = acc2.Add(d0Hi.ExtendLo4ToUint32())
		acc3 = acc3.Add(d0Hi.HiToLo().ExtendLo4ToUint32())

		va1 := archsimd.LoadUint8x16Array((*[16]uint8)(pa[16:32]))
		vb1 := archsimd.LoadUint8x16Array((*[16]uint8)(pb[16:32]))
		diff1 := va1.Max(vb1).Sub(va1.Min(vb1))
		d1Lo := diff1.MulWidenLo(diff1)
		d1Hi := diff1.HiToLo().MulWidenLo(diff1.HiToLo())
		acc0 = acc0.Add(d1Lo.ExtendLo4ToUint32())
		acc1 = acc1.Add(d1Lo.HiToLo().ExtendLo4ToUint32())
		acc2 = acc2.Add(d1Hi.ExtendLo4ToUint32())
		acc3 = acc3.Add(d1Hi.HiToLo().ExtendLo4ToUint32())
		if len(a) <= 32 || len(b) <= 32 {
			a, b = nil, nil
			break
		}
		a, b = a[32:], b[32:]
	}
	for len(a) >= 16 && len(b) >= 16 {
		va := archsimd.LoadUint8x16Array((*[16]uint8)(a[:16]))
		vb := archsimd.LoadUint8x16Array((*[16]uint8)(b[:16]))
		diff := va.Max(vb).Sub(va.Min(vb))
		dLo := diff.MulWidenLo(diff)
		dHi := diff.HiToLo().MulWidenLo(diff.HiToLo())
		acc0 = acc0.Add(dLo.ExtendLo4ToUint32())
		acc1 = acc1.Add(dLo.HiToLo().ExtendLo4ToUint32())
		acc2 = acc2.Add(dHi.ExtendLo4ToUint32())
		acc3 = acc3.Add(dHi.HiToLo().ExtendLo4ToUint32())
		if len(a) <= 16 || len(b) <= 16 {
			a, b = nil, nil
			break
		}
		a, b = a[16:], b[16:]
	}
	sum := acc0.Add(acc1).Add(acc2.Add(acc3)).ReduceSum()
	for i := range a {
		d := int32(a[i]) - int32(b[i])
		sum += uint32(d * d)
	}
	return sum
}

// dotSQ8SignedByteNEON computes exact int32 dot product over two's-complement
// int8 bytes in [-127, 127] using 2x unrolled SMULL + ADDP + SXTL + ADD.
// Because max |a[i]*b[i]| = 127*127 = 16129, summing pairs in int16 (max 32258 <= 32767)
// never overflows and cuts 16->32 widening instructions in half compared to uint8.
func dotSQ8SignedByteNEON(a, b []byte) int32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 16 {
		return dotSQ8SignedByteScalar(a, b)
	}
	acc0 := archsimd.BroadcastInt32x4(0)
	acc1 := archsimd.BroadcastInt32x4(0)
	acc2 := archsimd.BroadcastInt32x4(0)
	acc3 := archsimd.BroadcastInt32x4(0)
	a, b = a[:n], b[:n]
	for len(a) >= 32 && len(b) >= 32 {
		pa := (*[32]byte)(a[:32])
		pb := (*[32]byte)(b[:32])
		va0 := archsimd.LoadUint8x16Array((*[16]uint8)(pa[0:16])).BitsToInt8()
		vb0 := archsimd.LoadUint8x16Array((*[16]uint8)(pb[0:16])).BitsToInt8()
		va1 := archsimd.LoadUint8x16Array((*[16]uint8)(pa[16:32])).BitsToInt8()
		vb1 := archsimd.LoadUint8x16Array((*[16]uint8)(pb[16:32])).BitsToInt8()

		p0 := va0.MulWidenLo(vb0).ConcatAddPairs(va0.HiToLo().MulWidenLo(vb0.HiToLo()))
		p1 := va1.MulWidenLo(vb1).ConcatAddPairs(va1.HiToLo().MulWidenLo(vb1.HiToLo()))

		acc0 = acc0.Add(p0.ExtendLo4ToInt32())
		acc1 = acc1.Add(p0.HiToLo().ExtendLo4ToInt32())
		acc2 = acc2.Add(p1.ExtendLo4ToInt32())
		acc3 = acc3.Add(p1.HiToLo().ExtendLo4ToInt32())
		if len(a) <= 32 || len(b) <= 32 {
			a, b = nil, nil
			break
		}
		a, b = a[32:], b[32:]
	}
	for len(a) >= 16 && len(b) >= 16 {
		va := archsimd.LoadUint8x16Array((*[16]uint8)(a[:16])).BitsToInt8()
		vb := archsimd.LoadUint8x16Array((*[16]uint8)(b[:16])).BitsToInt8()
		p := va.MulWidenLo(vb).ConcatAddPairs(va.HiToLo().MulWidenLo(vb.HiToLo()))
		acc0 = acc0.Add(p.ExtendLo4ToInt32())
		acc1 = acc1.Add(p.HiToLo().ExtendLo4ToInt32())
		if len(a) <= 16 || len(b) <= 16 {
			a, b = nil, nil
			break
		}
		a, b = a[16:], b[16:]
	}
	sum := acc0.Add(acc1).Add(acc2.Add(acc3)).ReduceSum()
	for i := range a {
		sum += int32(int8(a[i])) * int32(int8(b[i]))
	}
	return sum
}

func dotF32SQ8SignedNEON(q []float32, code []byte) float32 {
	n := len(q)
	if len(code) < n {
		n = len(code)
	}
	if n < 16 {
		return dotF32SQ8SignedScalar(q, code)
	}
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)
	q, code = q[:n], code[:n]
	for len(q) >= 16 && len(code) >= 16 {
		pq := (*[16]float32)(q[:16])
		vb := archsimd.LoadUint8x16Array((*[16]uint8)(code[:16])).BitsToInt8()
		lo16 := vb.ExtendLo8ToInt16()
		hi16 := vb.HiToLo().ExtendLo8ToInt16()
		f0 := lo16.ExtendLo4ToInt32().ConvertToFloat32()
		f1 := lo16.HiToLo().ExtendLo4ToInt32().ConvertToFloat32()
		f2 := hi16.ExtendLo4ToInt32().ConvertToFloat32()
		f3 := hi16.HiToLo().ExtendLo4ToInt32().ConvertToFloat32()
		acc0 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[0:4])).MulAdd(f0, acc0)
		acc1 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[4:8])).MulAdd(f1, acc1)
		acc2 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[8:12])).MulAdd(f2, acc2)
		acc3 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[12:16])).MulAdd(f3, acc3)
		if len(q) <= 16 || len(code) <= 16 {
			q, code = nil, nil
			break
		}
		q, code = q[16:], code[16:]
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for i := range q {
		sum += float64(q[i]) * float64(int8(code[i]))
	}
	return float32(sum)
}

func l2SqF32SQ8SignedNEON(q []float32, code []byte, offset, scale float32) float32 {
	n := len(q)
	if len(code) < n {
		n = len(code)
	}
	if n < 16 {
		return l2SqF32SQ8SignedScalar(q, code, offset, scale)
	}
	vOff := archsimd.BroadcastFloat32x4(offset)
	vScale := archsimd.BroadcastFloat32x4(scale)
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)
	q, code = q[:n], code[:n]
	for len(q) >= 16 && len(code) >= 16 {
		pq := (*[16]float32)(q[:16])
		vb := archsimd.LoadUint8x16Array((*[16]uint8)(code[:16])).BitsToInt8()
		lo16 := vb.ExtendLo8ToInt16()
		hi16 := vb.HiToLo().ExtendLo8ToInt16()

		r0 := lo16.ExtendLo4ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)
		r1 := lo16.HiToLo().ExtendLo4ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)
		r2 := hi16.ExtendLo4ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)
		r3 := hi16.HiToLo().ExtendLo4ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)

		d0 := archsimd.LoadFloat32x4Array((*[4]float32)(pq[0:4])).Sub(r0)
		d1 := archsimd.LoadFloat32x4Array((*[4]float32)(pq[4:8])).Sub(r1)
		d2 := archsimd.LoadFloat32x4Array((*[4]float32)(pq[8:12])).Sub(r2)
		d3 := archsimd.LoadFloat32x4Array((*[4]float32)(pq[12:16])).Sub(r3)

		acc0 = d0.MulAdd(d0, acc0)
		acc1 = d1.MulAdd(d1, acc1)
		acc2 = d2.MulAdd(d2, acc2)
		acc3 = d3.MulAdd(d3, acc3)
		if len(q) <= 16 || len(code) <= 16 {
			q, code = nil, nil
			break
		}
		q, code = q[16:], code[16:]
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for i := range q {
		d := float64(q[i]) - (float64(offset) + float64(scale)*float64(int8(code[i])))
		sum += d * d
	}
	return float32(sum)
}

// dotSQ4NEON computes the exact unsigned 4-bit dot product of two packed SQ4
// vectors using NEON nibble unpack + 8-bit product (15*15=225 <= 255, overflow-free)
// widened into uint16x8 and flushed every 64 iterations (max 57600 <= 65535) to uint32x4.
func dotSQ4NEON(a, b []byte, dim int) uint32 {
	dim = clampSQ4PairDim(a, b, dim)
	if dim < 32 {
		return dotSQ4Scalar(a, b, dim)
	}
	fullBytes := dim >> 1
	mask0F := archsimd.BroadcastUint8x16(0x0F)
	acc32 := archsimd.BroadcastUint32x4(0)
	acc16 := archsimd.BroadcastUint16x8(0)

	pa, pb := a[:fullBytes], b[:fullBytes]
	iters := 0
	for len(pa) >= 16 && len(pb) >= 16 {
		va := archsimd.LoadUint8x16Array((*[16]uint8)(pa[:16]))
		vb := archsimd.LoadUint8x16Array((*[16]uint8)(pb[:16]))
		aLo := va.And(mask0F)
		bLo := vb.And(mask0F)
		aHi := va.ShiftAllRight(4)
		bHi := vb.ShiftAllRight(4)

		pLo := aLo.Mul(bLo) // max 15*15 = 225 <= 255
		pHi := aHi.Mul(bHi) // max 15*15 = 225 <= 255

		wLo := pLo.ExtendLo8ToUint16().Add(pLo.HiToLo().ExtendLo8ToUint16())
		wHi := pHi.ExtendLo8ToUint16().Add(pHi.HiToLo().ExtendLo8ToUint16())
		acc16 = acc16.Add(wLo.Add(wHi))
		iters++
		if iters == 64 {
			acc32 = acc32.Add(acc16.ExtendLo4ToUint32()).Add(acc16.HiToLo().ExtendLo4ToUint32())
			acc16 = archsimd.BroadcastUint16x8(0)
			iters = 0
		}
		if len(pa) <= 16 || len(pb) <= 16 {
			pa, pb = nil, nil
			break
		}
		pa, pb = pa[16:], pb[16:]
	}
	if iters > 0 {
		acc32 = acc32.Add(acc16.ExtendLo4ToUint32()).Add(acc16.HiToLo().ExtendLo4ToUint32())
	}
	sum := acc32.ReduceSum()
	for i := range pa {
		ba, bb := pa[i], pb[i]
		sum += uint32(ba&0x0F)*uint32(bb&0x0F) + uint32(ba>>4)*uint32(bb>>4)
	}
	if dim&1 == 1 {
		sum += uint32(a[fullBytes]&0x0F) * uint32(b[fullBytes]&0x0F)
	}
	return sum
}

func dotAndSumSQ4NEON(a, b []byte, dim int) (dot, sumA, sumB uint32) {
	dim = clampSQ4PairDim(a, b, dim)
	if dim < 32 {
		return dotAndSumSQ4Scalar(a, b, dim)
	}
	fullBytes := dim >> 1
	mask0F := archsimd.BroadcastUint8x16(0x0F)
	accDot32 := archsimd.BroadcastUint32x4(0)
	accSumA32 := archsimd.BroadcastUint32x4(0)
	accSumB32 := archsimd.BroadcastUint32x4(0)
	accDot16 := archsimd.BroadcastUint16x8(0)
	accSumA16 := archsimd.BroadcastUint16x8(0)
	accSumB16 := archsimd.BroadcastUint16x8(0)

	pa, pb := a[:fullBytes], b[:fullBytes]
	iters := 0
	for len(pa) >= 16 && len(pb) >= 16 {
		va := archsimd.LoadUint8x16Array((*[16]uint8)(pa[:16]))
		vb := archsimd.LoadUint8x16Array((*[16]uint8)(pb[:16]))
		aLo := va.And(mask0F)
		bLo := vb.And(mask0F)
		aHi := va.ShiftAllRight(4)
		bHi := vb.ShiftAllRight(4)

		pLo := aLo.Mul(bLo)
		pHi := aHi.Mul(bHi)
		wLo := pLo.ExtendLo8ToUint16().Add(pLo.HiToLo().ExtendLo8ToUint16())
		wHi := pHi.ExtendLo8ToUint16().Add(pHi.HiToLo().ExtendLo8ToUint16())
		accDot16 = accDot16.Add(wLo.Add(wHi))

		sa := aLo.Add(aHi) // max 30 <= 255
		sb := bLo.Add(bHi) // max 30 <= 255
		accSumA16 = accSumA16.Add(sa.ExtendLo8ToUint16()).Add(sa.HiToLo().ExtendLo8ToUint16())
		accSumB16 = accSumB16.Add(sb.ExtendLo8ToUint16()).Add(sb.HiToLo().ExtendLo8ToUint16())

		iters++
		if iters == 64 {
			accDot32 = accDot32.Add(accDot16.ExtendLo4ToUint32()).Add(accDot16.HiToLo().ExtendLo4ToUint32())
			accSumA32 = accSumA32.Add(accSumA16.ExtendLo4ToUint32()).Add(accSumA16.HiToLo().ExtendLo4ToUint32())
			accSumB32 = accSumB32.Add(accSumB16.ExtendLo4ToUint32()).Add(accSumB16.HiToLo().ExtendLo4ToUint32())
			accDot16 = archsimd.BroadcastUint16x8(0)
			accSumA16 = archsimd.BroadcastUint16x8(0)
			accSumB16 = archsimd.BroadcastUint16x8(0)
			iters = 0
		}
		if len(pa) <= 16 || len(pb) <= 16 {
			pa, pb = nil, nil
			break
		}
		pa, pb = pa[16:], pb[16:]
	}
	if iters > 0 {
		accDot32 = accDot32.Add(accDot16.ExtendLo4ToUint32()).Add(accDot16.HiToLo().ExtendLo4ToUint32())
		accSumA32 = accSumA32.Add(accSumA16.ExtendLo4ToUint32()).Add(accSumA16.HiToLo().ExtendLo4ToUint32())
		accSumB32 = accSumB32.Add(accSumB16.ExtendLo4ToUint32()).Add(accSumB16.HiToLo().ExtendLo4ToUint32())
	}
	dot = accDot32.ReduceSum()
	sumA = accSumA32.ReduceSum()
	sumB = accSumB32.ReduceSum()

	for i := range pa {
		ba, bb := pa[i], pb[i]
		a0, a1 := uint32(ba&0x0F), uint32(ba>>4)
		b0, b1 := uint32(bb&0x0F), uint32(bb>>4)
		dot += a0*b0 + a1*b1
		sumA += a0 + a1
		sumB += b0 + b1
	}
	if dim&1 == 1 {
		a0 := uint32(a[fullBytes] & 0x0F)
		b0 := uint32(b[fullBytes] & 0x0F)
		dot += a0 * b0
		sumA += a0
		sumB += b0
	}
	return dot, sumA, sumB
}

// dotI8SQ4SplitNEON processes 64 dimensions per iteration (32 packed bytes) using
// zero-interleave even/odd lane alignment with SMULL + ADDP + SXTL + ADD.
// Because max |15 * 128| = 1920, summing 8 products per int16 lane (max 15360 < 32767)
// never overflows and halves 16->32 widenings relative to SQ8.
func dotI8SQ4SplitNEON(qEven, qOdd, packed []byte, dim int) int32 {
	dim = clampSQ4SplitDim(qEven, qOdd, packed, dim)
	if dim < 32 {
		return dotI8SQ4SplitScalar(qEven, qOdd, packed, dim)
	}
	fullBytes := dim >> 1
	mask0F := archsimd.BroadcastUint8x16(0x0F)
	acc0 := archsimd.BroadcastInt32x4(0)
	acc1 := archsimd.BroadcastInt32x4(0)
	acc2 := archsimd.BroadcastInt32x4(0)
	acc3 := archsimd.BroadcastInt32x4(0)

	p := packed[:fullBytes]
	qe := qEven[:fullBytes]
	qo := qOdd[:fullBytes]
	for len(p) >= 32 && len(qe) >= 32 && len(qo) >= 32 {
		pp := (*[32]byte)(p[:32])
		pqe := (*[32]byte)(qe[:32])
		pqo := (*[32]byte)(qo[:32])
		vp0 := archsimd.LoadUint8x16Array((*[16]uint8)(pp[0:16]))
		vp1 := archsimd.LoadUint8x16Array((*[16]uint8)(pp[16:32]))
		lo0 := vp0.And(mask0F).BitsToInt8()
		hi0 := vp0.ShiftAllRight(4).BitsToInt8()
		lo1 := vp1.And(mask0F).BitsToInt8()
		hi1 := vp1.ShiftAllRight(4).BitsToInt8()

		qe0 := archsimd.LoadUint8x16Array((*[16]uint8)(pqe[0:16])).BitsToInt8()
		qo0 := archsimd.LoadUint8x16Array((*[16]uint8)(pqo[0:16])).BitsToInt8()
		qe1 := archsimd.LoadUint8x16Array((*[16]uint8)(pqe[16:32])).BitsToInt8()
		qo1 := archsimd.LoadUint8x16Array((*[16]uint8)(pqo[16:32])).BitsToInt8()

		p0 := lo0.MulWidenLo(qe0).ConcatAddPairs(lo0.HiToLo().MulWidenLo(qe0.HiToLo())).
			Add(hi0.MulWidenLo(qo0).ConcatAddPairs(hi0.HiToLo().MulWidenLo(qo0.HiToLo())))
		p1 := lo1.MulWidenLo(qe1).ConcatAddPairs(lo1.HiToLo().MulWidenLo(qe1.HiToLo())).
			Add(hi1.MulWidenLo(qo1).ConcatAddPairs(hi1.HiToLo().MulWidenLo(qo1.HiToLo())))

		acc0 = acc0.Add(p0.ExtendLo4ToInt32())
		acc1 = acc1.Add(p0.HiToLo().ExtendLo4ToInt32())
		acc2 = acc2.Add(p1.ExtendLo4ToInt32())
		acc3 = acc3.Add(p1.HiToLo().ExtendLo4ToInt32())
		if len(p) <= 32 || len(qe) <= 32 || len(qo) <= 32 {
			p, qe, qo = nil, nil, nil
			break
		}
		p, qe, qo = p[32:], qe[32:], qo[32:]
	}
	for len(p) >= 16 && len(qe) >= 16 && len(qo) >= 16 {
		vp := archsimd.LoadUint8x16Array((*[16]uint8)(p[:16]))
		lo := vp.And(mask0F).BitsToInt8()
		hi := vp.ShiftAllRight(4).BitsToInt8()
		vqe := archsimd.LoadUint8x16Array((*[16]uint8)(qe[:16])).BitsToInt8()
		vqo := archsimd.LoadUint8x16Array((*[16]uint8)(qo[:16])).BitsToInt8()

		p0 := lo.MulWidenLo(vqe).ConcatAddPairs(lo.HiToLo().MulWidenLo(vqe.HiToLo())).
			Add(hi.MulWidenLo(vqo).ConcatAddPairs(hi.HiToLo().MulWidenLo(vqo.HiToLo())))
		acc0 = acc0.Add(p0.ExtendLo4ToInt32())
		acc1 = acc1.Add(p0.HiToLo().ExtendLo4ToInt32())
		if len(p) <= 16 || len(qe) <= 16 || len(qo) <= 16 {
			p, qe, qo = nil, nil, nil
			break
		}
		p, qe, qo = p[16:], qe[16:], qo[16:]
	}
	sum := acc0.Add(acc1).Add(acc2.Add(acc3)).ReduceSum()
	for i := range p {
		b := p[i]
		sum += int32(int8(qe[i]))*int32(b&0x0F) + int32(int8(qo[i]))*int32(b>>4)
	}
	if dim&1 == 1 {
		sum += int32(int8(qEven[fullBytes])) * int32(packed[fullBytes]&0x0F)
	}
	return sum
}

func dotF32SQ4NEON(q []float32, packed []byte, dim int) float32 {
	dim = clampSQ4QueryDim(q, packed, dim)
	if dim < 32 {
		return dotF32SQ4Scalar(q, packed, dim)
	}
	mask0F := archsimd.BroadcastUint8x16(0x0F)
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)

	fullBytes := dim >> 1
	pq := q[:dim]
	pp := packed[:fullBytes]
	for len(pq) >= 32 && len(pp) >= 16 {
		q32 := (*[32]float32)(pq[:32])
		vp := archsimd.LoadUint8x16Array((*[16]uint8)(pp[:16]))
		lo := vp.And(mask0F)
		hi := vp.ShiftAllRight(4)
		u0 := lo.InterleaveLo(hi)
		u1 := lo.InterleaveHi(hi)

		w0 := u0.ExtendLo8ToUint16()
		w1 := u0.HiToLo().ExtendLo8ToUint16()
		w2 := u1.ExtendLo8ToUint16()
		w3 := u1.HiToLo().ExtendLo8ToUint16()

		acc0 = archsimd.LoadFloat32x4Array((*[4]float32)(q32[0:4])).MulAdd(w0.ExtendLo4ToUint32().ConvertToFloat32(), acc0)
		acc1 = archsimd.LoadFloat32x4Array((*[4]float32)(q32[4:8])).MulAdd(w0.HiToLo().ExtendLo4ToUint32().ConvertToFloat32(), acc1)
		acc2 = archsimd.LoadFloat32x4Array((*[4]float32)(q32[8:12])).MulAdd(w1.ExtendLo4ToUint32().ConvertToFloat32(), acc2)
		acc3 = archsimd.LoadFloat32x4Array((*[4]float32)(q32[12:16])).MulAdd(w1.HiToLo().ExtendLo4ToUint32().ConvertToFloat32(), acc3)
		acc0 = archsimd.LoadFloat32x4Array((*[4]float32)(q32[16:20])).MulAdd(w2.ExtendLo4ToUint32().ConvertToFloat32(), acc0)
		acc1 = archsimd.LoadFloat32x4Array((*[4]float32)(q32[20:24])).MulAdd(w2.HiToLo().ExtendLo4ToUint32().ConvertToFloat32(), acc1)
		acc2 = archsimd.LoadFloat32x4Array((*[4]float32)(q32[24:28])).MulAdd(w3.ExtendLo4ToUint32().ConvertToFloat32(), acc2)
		acc3 = archsimd.LoadFloat32x4Array((*[4]float32)(q32[28:32])).MulAdd(w3.HiToLo().ExtendLo4ToUint32().ConvertToFloat32(), acc3)
		if len(pq) <= 32 || len(pp) <= 16 {
			pq, pp = nil, nil
			break
		}
		pq, pp = pq[32:], pp[16:]
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for i := range pp {
		p := pp[i]
		sum += float64(pq[2*i])*float64(p&0x0F) + float64(pq[2*i+1])*float64(p>>4)
	}
	if dim&1 == 1 {
		sum += float64(q[dim-1]) * float64(packed[fullBytes]&0x0F)
	}
	return float32(sum)
}

func l2SqF32SQ4NEON(q []float32, packed []byte, dim int, minVal, scale float32) float32 {
	dim = clampSQ4QueryDim(q, packed, dim)
	if dim < 32 {
		return l2SqF32SQ4Scalar(q, packed, dim, minVal, scale)
	}
	mask0F := archsimd.BroadcastUint8x16(0x0F)
	vMin := archsimd.BroadcastFloat32x4(minVal)
	vNegScale := archsimd.BroadcastFloat32x4(-scale)
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)

	fullBytes := dim >> 1
	pq := q[:dim]
	pp := packed[:fullBytes]
	for len(pq) >= 32 && len(pp) >= 16 {
		q32 := (*[32]float32)(pq[:32])
		vp := archsimd.LoadUint8x16Array((*[16]uint8)(pp[:16]))
		lo := vp.And(mask0F)
		hi := vp.ShiftAllRight(4)

		u0 := lo.InterleaveLo(hi)
		w0 := u0.ExtendLo8ToUint16()
		w1 := u0.HiToLo().ExtendLo8ToUint16()
		df0 := w0.ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vNegScale, archsimd.LoadFloat32x4Array((*[4]float32)(q32[0:4])).Sub(vMin))
		df1 := w0.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vNegScale, archsimd.LoadFloat32x4Array((*[4]float32)(q32[4:8])).Sub(vMin))
		df2 := w1.ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vNegScale, archsimd.LoadFloat32x4Array((*[4]float32)(q32[8:12])).Sub(vMin))
		df3 := w1.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vNegScale, archsimd.LoadFloat32x4Array((*[4]float32)(q32[12:16])).Sub(vMin))
		acc0 = df0.MulAdd(df0, acc0)
		acc1 = df1.MulAdd(df1, acc1)
		acc2 = df2.MulAdd(df2, acc2)
		acc3 = df3.MulAdd(df3, acc3)

		u1 := lo.InterleaveHi(hi)
		w2 := u1.ExtendLo8ToUint16()
		w3 := u1.HiToLo().ExtendLo8ToUint16()
		df4 := w2.ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vNegScale, archsimd.LoadFloat32x4Array((*[4]float32)(q32[16:20])).Sub(vMin))
		df5 := w2.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vNegScale, archsimd.LoadFloat32x4Array((*[4]float32)(q32[20:24])).Sub(vMin))
		df6 := w3.ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vNegScale, archsimd.LoadFloat32x4Array((*[4]float32)(q32[24:28])).Sub(vMin))
		df7 := w3.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vNegScale, archsimd.LoadFloat32x4Array((*[4]float32)(q32[28:32])).Sub(vMin))
		acc0 = df4.MulAdd(df4, acc0)
		acc1 = df5.MulAdd(df5, acc1)
		acc2 = df6.MulAdd(df6, acc2)
		acc3 = df7.MulAdd(df7, acc3)
		if len(pq) <= 32 || len(pp) <= 16 {
			pq, pp = nil, nil
			break
		}
		pq, pp = pq[32:], pp[16:]
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for i := range pp {
		p := pp[i]
		da := float64(pq[2*i]) - (float64(minVal) + float64(scale)*float64(p&0x0F))
		db := float64(pq[2*i+1]) - (float64(minVal) + float64(scale)*float64(p>>4))
		sum += da*da + db*db
	}
	if dim&1 == 1 {
		da := float64(q[dim-1]) - (float64(minVal) + float64(scale)*float64(packed[fullBytes]&0x0F))
		sum += da * da
	}
	return float32(sum)
}

func l2SqSQ4NodesNEON(a, b []byte, dim int, minA, scaleA, minB, scaleB float32) float32 {
	dim = clampSQ4PairDim(a, b, dim)
	if dim < 32 {
		return l2SqSQ4NodesScalar(a, b, dim, minA, scaleA, minB, scaleB)
	}
	fullBytes := dim >> 1
	mask0F := archsimd.BroadcastUint8x16(0x0F)
	vDMin := archsimd.BroadcastFloat32x4(minA - minB)
	vScaleA := archsimd.BroadcastFloat32x4(scaleA)
	vScaleB := archsimd.BroadcastFloat32x4(scaleB)
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)

	pa, pb := a[:fullBytes], b[:fullBytes]
	for len(pa) >= 16 && len(pb) >= 16 {
		va := archsimd.LoadUint8x16Array((*[16]uint8)(pa[:16]))
		vb := archsimd.LoadUint8x16Array((*[16]uint8)(pb[:16]))
		aLo := va.And(mask0F)
		bLo := vb.And(mask0F)
		aHi := va.ShiftAllRight(4)
		bHi := vb.ShiftAllRight(4)

		// Even dims (no interleave needed since sum of squares is permutation-invariant).
		wa0 := aLo.ExtendLo8ToUint16()
		wa1 := aLo.HiToLo().ExtendLo8ToUint16()
		wb0 := bLo.ExtendLo8ToUint16()
		wb1 := bLo.HiToLo().ExtendLo8ToUint16()

		df0 := wa0.ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vScaleA, vDMin).Sub(wb0.ExtendLo4ToUint32().ConvertToFloat32().Mul(vScaleB))
		df1 := wa0.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vScaleA, vDMin).Sub(wb0.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().Mul(vScaleB))
		df2 := wa1.ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vScaleA, vDMin).Sub(wb1.ExtendLo4ToUint32().ConvertToFloat32().Mul(vScaleB))
		df3 := wa1.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vScaleA, vDMin).Sub(wb1.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().Mul(vScaleB))
		acc0 = df0.MulAdd(df0, acc0)
		acc1 = df1.MulAdd(df1, acc1)
		acc2 = df2.MulAdd(df2, acc2)
		acc3 = df3.MulAdd(df3, acc3)

		// Odd dims.
		wa2 := aHi.ExtendLo8ToUint16()
		wa3 := aHi.HiToLo().ExtendLo8ToUint16()
		wb2 := bHi.ExtendLo8ToUint16()
		wb3 := bHi.HiToLo().ExtendLo8ToUint16()

		df4 := wa2.ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vScaleA, vDMin).Sub(wb2.ExtendLo4ToUint32().ConvertToFloat32().Mul(vScaleB))
		df5 := wa2.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vScaleA, vDMin).Sub(wb2.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().Mul(vScaleB))
		df6 := wa3.ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vScaleA, vDMin).Sub(wb3.ExtendLo4ToUint32().ConvertToFloat32().Mul(vScaleB))
		df7 := wa3.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vScaleA, vDMin).Sub(wb3.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().Mul(vScaleB))
		acc0 = df4.MulAdd(df4, acc0)
		acc1 = df5.MulAdd(df5, acc1)
		acc2 = df6.MulAdd(df6, acc2)
		acc3 = df7.MulAdd(df7, acc3)
		if len(pa) <= 16 || len(pb) <= 16 {
			pa, pb = nil, nil
			break
		}
		pa, pb = pa[16:], pb[16:]
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	dMin64, sa64, sb64 := float64(minA-minB), float64(scaleA), float64(scaleB)
	for i := range pa {
		ba, bb := pa[i], pb[i]
		df0 := dMin64 + sa64*float64(ba&0x0F) - sb64*float64(bb&0x0F)
		df1 := dMin64 + sa64*float64(ba>>4) - sb64*float64(bb>>4)
		sum += df0*df0 + df1*df1
	}
	if dim&1 == 1 {
		df0 := dMin64 + sa64*float64(a[fullBytes]&0x0F) - sb64*float64(b[fullBytes]&0x0F)
		sum += df0 * df0
	}
	return float32(sum)
}
