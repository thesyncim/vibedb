//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package hnsw

import "simd/archsimd"

func init() {
	if !archsimd.X86.AVX2() || !archsimd.X86.FMA() {
		return
	}
	dotF32Impl = dotF32AVX2
	l2SqF32Impl = l2SqF32AVX2
	cosineF32Impl = cosineF32AVX2
	normSqF32Impl = normSqF32AVX2
	dotSQ8Impl = dotSQ8AVX2
	l2SqSQ8Impl = l2SqSQ8AVX2
	dotSQ8SignedByteImpl = dotSQ8SignedByteAVX2
	dotF32SQ8SignedImpl = dotF32SQ8SignedAVX2
	l2SqF32SQ8SignedImpl = l2SqF32SQ8SignedAVX2
}

func sumF32x8ToF64(v archsimd.Float32x8) float64 {
	var tmp [8]float32
	v.StoreArray(&tmp)
	return (float64(tmp[0]) + float64(tmp[1]) + float64(tmp[2]) + float64(tmp[3])) +
		(float64(tmp[4]) + float64(tmp[5]) + float64(tmp[6]) + float64(tmp[7]))
}

func sumI32x8AsU32(v archsimd.Int32x8) uint32 {
	var tmp [8]int32
	v.StoreArray(&tmp)
	return (uint32(tmp[0]) + uint32(tmp[1]) + uint32(tmp[2]) + uint32(tmp[3])) +
		(uint32(tmp[4]) + uint32(tmp[5]) + uint32(tmp[6]) + uint32(tmp[7]))
}

func sumI32x8(v archsimd.Int32x8) int32 {
	var tmp [8]int32
	v.StoreArray(&tmp)
	return (tmp[0] + tmp[1] + tmp[2] + tmp[3]) +
		(tmp[4] + tmp[5] + tmp[6] + tmp[7])
}

func dotF32AVX2(a, b []float32) float32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 8 {
		return dotF32Scalar(a, b)
	}
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	acc2 := archsimd.BroadcastFloat32x8(0)
	acc3 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+32 <= n; i += 32 {
		acc0 = archsimd.LoadFloat32x8(a[i:i+8]).MulAdd(archsimd.LoadFloat32x8(b[i:i+8]), acc0)
		acc1 = archsimd.LoadFloat32x8(a[i+8:i+16]).MulAdd(archsimd.LoadFloat32x8(b[i+8:i+16]), acc1)
		acc2 = archsimd.LoadFloat32x8(a[i+16:i+24]).MulAdd(archsimd.LoadFloat32x8(b[i+16:i+24]), acc2)
		acc3 = archsimd.LoadFloat32x8(a[i+24:i+32]).MulAdd(archsimd.LoadFloat32x8(b[i+24:i+32]), acc3)
	}
	for ; i+8 <= n; i += 8 {
		acc0 = archsimd.LoadFloat32x8(a[i:i+8]).MulAdd(archsimd.LoadFloat32x8(b[i:i+8]), acc0)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
		sum += float64(a[i]) * float64(b[i])
	}
	return float32(sum)
}

func l2SqF32AVX2(a, b []float32) float32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 8 {
		return l2SqF32Scalar(a, b)
	}
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	acc2 := archsimd.BroadcastFloat32x8(0)
	acc3 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+32 <= n; i += 32 {
		d0 := archsimd.LoadFloat32x8(a[i : i+8]).Sub(archsimd.LoadFloat32x8(b[i : i+8]))
		acc0 = d0.MulAdd(d0, acc0)
		d1 := archsimd.LoadFloat32x8(a[i+8 : i+16]).Sub(archsimd.LoadFloat32x8(b[i+8 : i+16]))
		acc1 = d1.MulAdd(d1, acc1)
		d2 := archsimd.LoadFloat32x8(a[i+16 : i+24]).Sub(archsimd.LoadFloat32x8(b[i+16 : i+24]))
		acc2 = d2.MulAdd(d2, acc2)
		d3 := archsimd.LoadFloat32x8(a[i+24 : i+32]).Sub(archsimd.LoadFloat32x8(b[i+24 : i+32]))
		acc3 = d3.MulAdd(d3, acc3)
	}
	for ; i+8 <= n; i += 8 {
		d := archsimd.LoadFloat32x8(a[i : i+8]).Sub(archsimd.LoadFloat32x8(b[i : i+8]))
		acc0 = d.MulAdd(d, acc0)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
		d := float64(a[i]) - float64(b[i])
		sum += d * d
	}
	return float32(sum)
}

func cosineF32AVX2(a, b []float32) float32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 8 {
		return cosineF32Scalar(a, b)
	}
	dot0 := archsimd.BroadcastFloat32x8(0)
	dot1 := archsimd.BroadcastFloat32x8(0)
	na0 := archsimd.BroadcastFloat32x8(0)
	na1 := archsimd.BroadcastFloat32x8(0)
	nb0 := archsimd.BroadcastFloat32x8(0)
	nb1 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+16 <= n; i += 16 {
		va0 := archsimd.LoadFloat32x8(a[i : i+8])
		vb0 := archsimd.LoadFloat32x8(b[i : i+8])
		va1 := archsimd.LoadFloat32x8(a[i+8 : i+16])
		vb1 := archsimd.LoadFloat32x8(b[i+8 : i+16])
		dot0 = va0.MulAdd(vb0, dot0)
		dot1 = va1.MulAdd(vb1, dot1)
		na0 = va0.MulAdd(va0, na0)
		na1 = va1.MulAdd(va1, na1)
		nb0 = vb0.MulAdd(vb0, nb0)
		nb1 = vb1.MulAdd(vb1, nb1)
	}
	for ; i+8 <= n; i += 8 {
		va := archsimd.LoadFloat32x8(a[i : i+8])
		vb := archsimd.LoadFloat32x8(b[i : i+8])
		dot0 = va.MulAdd(vb, dot0)
		na0 = va.MulAdd(va, na0)
		nb0 = vb.MulAdd(vb, nb0)
	}
	dot := sumF32x8ToF64(dot0.Add(dot1))
	na := sumF32x8ToF64(na0.Add(na1))
	nb := sumF32x8ToF64(nb0.Add(nb1))
	for ; i < n; i++ {
		av, bv := float64(a[i]), float64(b[i])
		dot += av * bv
		na += av * av
		nb += bv * bv
	}
	return finalizeCosineF32(dot, na, nb)
}

func normSqF32AVX2(a []float32) float32 {
	n := len(a)
	if n < 8 {
		return normSqF32Scalar(a)
	}
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	acc2 := archsimd.BroadcastFloat32x8(0)
	acc3 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+32 <= n; i += 32 {
		v0 := archsimd.LoadFloat32x8(a[i : i+8])
		v1 := archsimd.LoadFloat32x8(a[i+8 : i+16])
		v2 := archsimd.LoadFloat32x8(a[i+16 : i+24])
		v3 := archsimd.LoadFloat32x8(a[i+24 : i+32])
		acc0 = v0.MulAdd(v0, acc0)
		acc1 = v1.MulAdd(v1, acc1)
		acc2 = v2.MulAdd(v2, acc2)
		acc3 = v3.MulAdd(v3, acc3)
	}
	for ; i+8 <= n; i += 8 {
		v := archsimd.LoadFloat32x8(a[i : i+8])
		acc0 = v.MulAdd(v, acc0)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
		v := float64(a[i])
		sum += v * v
	}
	return float32(sum)
}

func dotSQ8AVX2(a, b []uint8) uint32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 16 {
		return dotSQ8Scalar(a, b)
	}
	acc0 := archsimd.BroadcastInt32x8(0)
	acc1 := archsimd.BroadcastInt32x8(0)
	i := 0
	for ; i+32 <= n; i += 32 {
		va0 := archsimd.LoadUint8x16(a[i : i+16]).ExtendToUint16().AsInt16x16()
		vb0 := archsimd.LoadUint8x16(b[i : i+16]).ExtendToUint16().AsInt16x16()
		va1 := archsimd.LoadUint8x16(a[i+16 : i+32]).ExtendToUint16().AsInt16x16()
		vb1 := archsimd.LoadUint8x16(b[i+16 : i+32]).ExtendToUint16().AsInt16x16()
		acc0 = acc0.Add(va0.DotProductPairs(vb0))
		acc1 = acc1.Add(va1.DotProductPairs(vb1))
	}
	for ; i+16 <= n; i += 16 {
		va := archsimd.LoadUint8x16(a[i : i+16]).ExtendToUint16().AsInt16x16()
		vb := archsimd.LoadUint8x16(b[i : i+16]).ExtendToUint16().AsInt16x16()
		acc0 = acc0.Add(va.DotProductPairs(vb))
	}
	sum := sumI32x8AsU32(acc0.Add(acc1))
	for ; i < n; i++ {
		sum += uint32(a[i]) * uint32(b[i])
	}
	return sum
}

func l2SqSQ8AVX2(a, b []uint8) uint32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 16 {
		return l2SqSQ8Scalar(a, b)
	}
	acc0 := archsimd.BroadcastInt32x8(0)
	acc1 := archsimd.BroadcastInt32x8(0)
	i := 0
	for ; i+32 <= n; i += 32 {
		va0 := archsimd.LoadUint8x16(a[i : i+16]).ExtendToUint16().AsInt16x16()
		vb0 := archsimd.LoadUint8x16(b[i : i+16]).ExtendToUint16().AsInt16x16()
		d0 := va0.Sub(vb0)
		acc0 = acc0.Add(d0.DotProductPairs(d0))

		va1 := archsimd.LoadUint8x16(a[i+16 : i+32]).ExtendToUint16().AsInt16x16()
		vb1 := archsimd.LoadUint8x16(b[i+16 : i+32]).ExtendToUint16().AsInt16x16()
		d1 := va1.Sub(vb1)
		acc1 = acc1.Add(d1.DotProductPairs(d1))
	}
	for ; i+16 <= n; i += 16 {
		va := archsimd.LoadUint8x16(a[i : i+16]).ExtendToUint16().AsInt16x16()
		vb := archsimd.LoadUint8x16(b[i : i+16]).ExtendToUint16().AsInt16x16()
		d := va.Sub(vb)
		acc0 = acc0.Add(d.DotProductPairs(d))
	}
	sum := sumI32x8AsU32(acc0.Add(acc1))
	for ; i < n; i++ {
		d := int32(a[i]) - int32(b[i])
		sum += uint32(d * d)
	}
	return sum
}

func dotSQ8SignedByteAVX2(a, b []byte) int32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n < 16 {
		return dotSQ8SignedByteScalar(a, b)
	}
	acc0 := archsimd.BroadcastInt32x8(0)
	acc1 := archsimd.BroadcastInt32x8(0)
	i := 0
	for ; i+32 <= n; i += 32 {
		va0 := archsimd.LoadUint8x16(a[i : i+16]).BitsToInt8().ExtendToInt16()
		vb0 := archsimd.LoadUint8x16(b[i : i+16]).BitsToInt8().ExtendToInt16()
		va1 := archsimd.LoadUint8x16(a[i+16 : i+32]).BitsToInt8().ExtendToInt16()
		vb1 := archsimd.LoadUint8x16(b[i+16 : i+32]).BitsToInt8().ExtendToInt16()
		acc0 = acc0.Add(va0.DotProductPairs(vb0))
		acc1 = acc1.Add(va1.DotProductPairs(vb1))
	}
	for ; i+16 <= n; i += 16 {
		va := archsimd.LoadUint8x16(a[i : i+16]).BitsToInt8().ExtendToInt16()
		vb := archsimd.LoadUint8x16(b[i : i+16]).BitsToInt8().ExtendToInt16()
		acc0 = acc0.Add(va.DotProductPairs(vb))
	}
	sum := sumI32x8(acc0.Add(acc1))
	for ; i < n; i++ {
		sum += int32(int8(a[i])) * int32(int8(b[i]))
	}
	return sum
}

func dotF32SQ8SignedAVX2(q []float32, code []byte) float32 {
	n := len(q)
	if len(code) < n {
		n = len(code)
	}
	if n < 16 {
		return dotF32SQ8SignedScalar(q, code)
	}
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+24 <= n; i += 16 {
		f0 := archsimd.LoadUint8x16(code[i : i+16]).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32()
		f1 := archsimd.LoadUint8x16(code[i+8 : i+24]).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32()
		acc0 = archsimd.LoadFloat32x8(q[i:i+8]).MulAdd(f0, acc0)
		acc1 = archsimd.LoadFloat32x8(q[i+8:i+16]).MulAdd(f1, acc1)
	}
	for ; i+16 <= n; i += 8 {
		f := archsimd.LoadUint8x16(code[i : i+16]).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32()
		acc0 = archsimd.LoadFloat32x8(q[i:i+8]).MulAdd(f, acc0)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1))
	for ; i < n; i++ {
		sum += float64(q[i]) * float64(int8(code[i]))
	}
	return float32(sum)
}

func l2SqF32SQ8SignedAVX2(q []float32, code []byte, offset, scale float32) float32 {
	n := len(q)
	if len(code) < n {
		n = len(code)
	}
	if n < 16 {
		return l2SqF32SQ8SignedScalar(q, code, offset, scale)
	}
	vOff := archsimd.BroadcastFloat32x8(offset)
	vScale := archsimd.BroadcastFloat32x8(scale)
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+24 <= n; i += 16 {
		r0 := archsimd.LoadUint8x16(code[i:i+16]).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)
		r1 := archsimd.LoadUint8x16(code[i+8:i+24]).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)
		d0 := archsimd.LoadFloat32x8(q[i : i+8]).Sub(r0)
		d1 := archsimd.LoadFloat32x8(q[i+8 : i+16]).Sub(r1)
		acc0 = d0.MulAdd(d0, acc0)
		acc1 = d1.MulAdd(d1, acc1)
	}
	for ; i+16 <= n; i += 8 {
		r := archsimd.LoadUint8x16(code[i:i+16]).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)
		d := archsimd.LoadFloat32x8(q[i : i+8]).Sub(r)
		acc0 = d.MulAdd(d, acc0)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1))
	for ; i < n; i++ {
		d := float64(q[i]) - (float64(offset) + float64(scale)*float64(int8(code[i])))
		sum += d * d
	}
	return float32(sum)
}
