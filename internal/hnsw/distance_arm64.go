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
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		acc0 = archsimd.LoadFloat32x4(a[i:i+4]).MulAdd(archsimd.LoadFloat32x4(b[i:i+4]), acc0)
		acc1 = archsimd.LoadFloat32x4(a[i+4:i+8]).MulAdd(archsimd.LoadFloat32x4(b[i+4:i+8]), acc1)
		acc2 = archsimd.LoadFloat32x4(a[i+8:i+12]).MulAdd(archsimd.LoadFloat32x4(b[i+8:i+12]), acc2)
		acc3 = archsimd.LoadFloat32x4(a[i+12:i+16]).MulAdd(archsimd.LoadFloat32x4(b[i+12:i+16]), acc3)
	}
	for ; i+4 <= n; i += 4 {
		acc0 = archsimd.LoadFloat32x4(a[i:i+4]).MulAdd(archsimd.LoadFloat32x4(b[i:i+4]), acc0)
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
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
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		d0 := archsimd.LoadFloat32x4(a[i : i+4]).Sub(archsimd.LoadFloat32x4(b[i : i+4]))
		d1 := archsimd.LoadFloat32x4(a[i+4 : i+8]).Sub(archsimd.LoadFloat32x4(b[i+4 : i+8]))
		d2 := archsimd.LoadFloat32x4(a[i+8 : i+12]).Sub(archsimd.LoadFloat32x4(b[i+8 : i+12]))
		d3 := archsimd.LoadFloat32x4(a[i+12 : i+16]).Sub(archsimd.LoadFloat32x4(b[i+12 : i+16]))
		acc0 = d0.MulAdd(d0, acc0)
		acc1 = d1.MulAdd(d1, acc1)
		acc2 = d2.MulAdd(d2, acc2)
		acc3 = d3.MulAdd(d3, acc3)
	}
	for ; i+4 <= n; i += 4 {
		d := archsimd.LoadFloat32x4(a[i : i+4]).Sub(archsimd.LoadFloat32x4(b[i : i+4]))
		acc0 = d.MulAdd(d, acc0)
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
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
	dot0 := archsimd.BroadcastFloat32x4(0)
	dot1 := archsimd.BroadcastFloat32x4(0)
	na0 := archsimd.BroadcastFloat32x4(0)
	na1 := archsimd.BroadcastFloat32x4(0)
	nb0 := archsimd.BroadcastFloat32x4(0)
	nb1 := archsimd.BroadcastFloat32x4(0)
	i := 0
	for ; i+8 <= n; i += 8 {
		va0 := archsimd.LoadFloat32x4(a[i : i+4])
		vb0 := archsimd.LoadFloat32x4(b[i : i+4])
		va1 := archsimd.LoadFloat32x4(a[i+4 : i+8])
		vb1 := archsimd.LoadFloat32x4(b[i+4 : i+8])
		dot0 = va0.MulAdd(vb0, dot0)
		dot1 = va1.MulAdd(vb1, dot1)
		na0 = va0.MulAdd(va0, na0)
		na1 = va1.MulAdd(va1, na1)
		nb0 = vb0.MulAdd(vb0, nb0)
		nb1 = vb1.MulAdd(vb1, nb1)
	}
	for ; i+4 <= n; i += 4 {
		va := archsimd.LoadFloat32x4(a[i : i+4])
		vb := archsimd.LoadFloat32x4(b[i : i+4])
		dot0 = va.MulAdd(vb, dot0)
		na0 = va.MulAdd(va, na0)
		nb0 = vb.MulAdd(vb, nb0)
	}
	dot := sumF32x4ToF64(dot0.Add(dot1))
	na := sumF32x4ToF64(na0.Add(na1))
	nb := sumF32x4ToF64(nb0.Add(nb1))
	for ; i < n; i++ {
		av, bv := float64(a[i]), float64(b[i])
		dot += av * bv
		na += av * av
		nb += bv * bv
	}
	return finalizeCosineF32(dot, na, nb)
}

func normSqF32NEON(a []float32) float32 {
	n := len(a)
	if n < 4 {
		return normSqF32Scalar(a)
	}
	acc0 := archsimd.BroadcastFloat32x4(0)
	acc1 := archsimd.BroadcastFloat32x4(0)
	acc2 := archsimd.BroadcastFloat32x4(0)
	acc3 := archsimd.BroadcastFloat32x4(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		v0 := archsimd.LoadFloat32x4(a[i : i+4])
		v1 := archsimd.LoadFloat32x4(a[i+4 : i+8])
		v2 := archsimd.LoadFloat32x4(a[i+8 : i+12])
		v3 := archsimd.LoadFloat32x4(a[i+12 : i+16])
		acc0 = v0.MulAdd(v0, acc0)
		acc1 = v1.MulAdd(v1, acc1)
		acc2 = v2.MulAdd(v2, acc2)
		acc3 = v3.MulAdd(v3, acc3)
	}
	for ; i+4 <= n; i += 4 {
		v := archsimd.LoadFloat32x4(a[i : i+4])
		acc0 = v.MulAdd(v, acc0)
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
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
	acc0 := archsimd.BroadcastUint32x4(0)
	acc1 := archsimd.BroadcastUint32x4(0)
	acc2 := archsimd.BroadcastUint32x4(0)
	acc3 := archsimd.BroadcastUint32x4(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		va := archsimd.LoadUint8x16(a[i : i+16])
		vb := archsimd.LoadUint8x16(b[i : i+16])
		pLo := va.MulWidenLo(vb)
		pHi := va.HiToLo().MulWidenLo(vb.HiToLo())
		acc0 = acc0.Add(pLo.ExtendLo4ToUint32())
		acc1 = acc1.Add(pLo.HiToLo().ExtendLo4ToUint32())
		acc2 = acc2.Add(pHi.ExtendLo4ToUint32())
		acc3 = acc3.Add(pHi.HiToLo().ExtendLo4ToUint32())
	}
	sum := acc0.Add(acc1).Add(acc2.Add(acc3)).ReduceSum()
	for ; i < n; i++ {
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
	acc0 := archsimd.BroadcastUint32x4(0)
	acc1 := archsimd.BroadcastUint32x4(0)
	acc2 := archsimd.BroadcastUint32x4(0)
	acc3 := archsimd.BroadcastUint32x4(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		va := archsimd.LoadUint8x16(a[i : i+16])
		vb := archsimd.LoadUint8x16(b[i : i+16])
		diff := va.Max(vb).Sub(va.Min(vb))
		dLo := diff.MulWidenLo(diff)
		dHi := diff.HiToLo().MulWidenLo(diff.HiToLo())
		acc0 = acc0.Add(dLo.ExtendLo4ToUint32())
		acc1 = acc1.Add(dLo.HiToLo().ExtendLo4ToUint32())
		acc2 = acc2.Add(dHi.ExtendLo4ToUint32())
		acc3 = acc3.Add(dHi.HiToLo().ExtendLo4ToUint32())
	}
	sum := acc0.Add(acc1).Add(acc2.Add(acc3)).ReduceSum()
	for ; i < n; i++ {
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
	i := 0
	for ; i+32 <= n; i += 32 {
		va0 := archsimd.LoadUint8x16(a[i : i+16]).BitsToInt8()
		vb0 := archsimd.LoadUint8x16(b[i : i+16]).BitsToInt8()
		va1 := archsimd.LoadUint8x16(a[i+16 : i+32]).BitsToInt8()
		vb1 := archsimd.LoadUint8x16(b[i+16 : i+32]).BitsToInt8()

		p0 := va0.MulWidenLo(vb0).ConcatAddPairs(va0.HiToLo().MulWidenLo(vb0.HiToLo()))
		p1 := va1.MulWidenLo(vb1).ConcatAddPairs(va1.HiToLo().MulWidenLo(vb1.HiToLo()))

		acc0 = acc0.Add(p0.ExtendLo4ToInt32())
		acc1 = acc1.Add(p0.HiToLo().ExtendLo4ToInt32())
		acc2 = acc2.Add(p1.ExtendLo4ToInt32())
		acc3 = acc3.Add(p1.HiToLo().ExtendLo4ToInt32())
	}
	for ; i+16 <= n; i += 16 {
		va := archsimd.LoadUint8x16(a[i : i+16]).BitsToInt8()
		vb := archsimd.LoadUint8x16(b[i : i+16]).BitsToInt8()
		p := va.MulWidenLo(vb).ConcatAddPairs(va.HiToLo().MulWidenLo(vb.HiToLo()))
		acc0 = acc0.Add(p.ExtendLo4ToInt32())
		acc1 = acc1.Add(p.HiToLo().ExtendLo4ToInt32())
	}
	sum := acc0.Add(acc1).Add(acc2.Add(acc3)).ReduceSum()
	for ; i < n; i++ {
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
	i := 0
	for ; i+16 <= n; i += 16 {
		vb := archsimd.LoadUint8x16(code[i : i+16]).BitsToInt8()
		lo16 := vb.ExtendLo8ToInt16()
		hi16 := vb.HiToLo().ExtendLo8ToInt16()
		f0 := lo16.ExtendLo4ToInt32().ConvertToFloat32()
		f1 := lo16.HiToLo().ExtendLo4ToInt32().ConvertToFloat32()
		f2 := hi16.ExtendLo4ToInt32().ConvertToFloat32()
		f3 := hi16.HiToLo().ExtendLo4ToInt32().ConvertToFloat32()
		acc0 = archsimd.LoadFloat32x4(q[i:i+4]).MulAdd(f0, acc0)
		acc1 = archsimd.LoadFloat32x4(q[i+4:i+8]).MulAdd(f1, acc1)
		acc2 = archsimd.LoadFloat32x4(q[i+8:i+12]).MulAdd(f2, acc2)
		acc3 = archsimd.LoadFloat32x4(q[i+12:i+16]).MulAdd(f3, acc3)
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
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
	i := 0
	for ; i+16 <= n; i += 16 {
		vb := archsimd.LoadUint8x16(code[i : i+16]).BitsToInt8()
		lo16 := vb.ExtendLo8ToInt16()
		hi16 := vb.HiToLo().ExtendLo8ToInt16()

		r0 := lo16.ExtendLo4ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)
		r1 := lo16.HiToLo().ExtendLo4ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)
		r2 := hi16.ExtendLo4ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)
		r3 := hi16.HiToLo().ExtendLo4ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)

		d0 := archsimd.LoadFloat32x4(q[i : i+4]).Sub(r0)
		d1 := archsimd.LoadFloat32x4(q[i+4 : i+8]).Sub(r1)
		d2 := archsimd.LoadFloat32x4(q[i+8 : i+12]).Sub(r2)
		d3 := archsimd.LoadFloat32x4(q[i+12 : i+16]).Sub(r3)

		acc0 = d0.MulAdd(d0, acc0)
		acc1 = d1.MulAdd(d1, acc1)
		acc2 = d2.MulAdd(d2, acc2)
		acc3 = d3.MulAdd(d3, acc3)
	}
	sum := sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
		d := float64(q[i]) - (float64(offset) + float64(scale)*float64(int8(code[i])))
		sum += d * d
	}
	return float32(sum)
}
