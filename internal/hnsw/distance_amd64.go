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
	dotSQ4Impl = dotSQ4AVX2
	dotAndSumSQ4Impl = dotAndSumSQ4AVX2
	dotI8SQ4SplitImpl = dotI8SQ4SplitAVX2
	dotF32SQ4Impl = dotF32SQ4AVX2
	l2SqF32SQ4Impl = l2SqF32SQ4AVX2
	l2SqSQ4NodesImpl = l2SqSQ4NodesAVX2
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
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	acc2 := archsimd.BroadcastFloat32x8(0)
	acc3 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+32 <= n; i += 32 {
		pa := (*[32]float32)(a[i : i+32])
		pb := (*[32]float32)(b[i : i+32])
		acc0 = archsimd.LoadFloat32x8Array((*[8]float32)(pa[0:8])).MulAdd(archsimd.LoadFloat32x8Array((*[8]float32)(pb[0:8])), acc0)
		acc1 = archsimd.LoadFloat32x8Array((*[8]float32)(pa[8:16])).MulAdd(archsimd.LoadFloat32x8Array((*[8]float32)(pb[8:16])), acc1)
		acc2 = archsimd.LoadFloat32x8Array((*[8]float32)(pa[16:24])).MulAdd(archsimd.LoadFloat32x8Array((*[8]float32)(pb[16:24])), acc2)
		acc3 = archsimd.LoadFloat32x8Array((*[8]float32)(pa[24:32])).MulAdd(archsimd.LoadFloat32x8Array((*[8]float32)(pb[24:32])), acc3)
	}
	for ; i+8 <= n; i += 8 {
		acc0 = archsimd.LoadFloat32x8Array((*[8]float32)(a[i:i+8])).MulAdd(archsimd.LoadFloat32x8Array((*[8]float32)(b[i:i+8])), acc0)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
		sum += float64(a[i]) * float64(b[i])
	}
	archsimd.ClearAVXUpperBits()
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
	a, b = a[:n], b[:n]
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	acc2 := archsimd.BroadcastFloat32x8(0)
	acc3 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+32 <= n; i += 32 {
		pa := (*[32]float32)(a[i : i+32])
		pb := (*[32]float32)(b[i : i+32])
		d0 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[0:8])).Sub(archsimd.LoadFloat32x8Array((*[8]float32)(pb[0:8])))
		acc0 = d0.MulAdd(d0, acc0)
		d1 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[8:16])).Sub(archsimd.LoadFloat32x8Array((*[8]float32)(pb[8:16])))
		acc1 = d1.MulAdd(d1, acc1)
		d2 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[16:24])).Sub(archsimd.LoadFloat32x8Array((*[8]float32)(pb[16:24])))
		acc2 = d2.MulAdd(d2, acc2)
		d3 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[24:32])).Sub(archsimd.LoadFloat32x8Array((*[8]float32)(pb[24:32])))
		acc3 = d3.MulAdd(d3, acc3)
	}
	for ; i+8 <= n; i += 8 {
		d := archsimd.LoadFloat32x8Array((*[8]float32)(a[i : i+8])).Sub(archsimd.LoadFloat32x8Array((*[8]float32)(b[i : i+8])))
		acc0 = d.MulAdd(d, acc0)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
		d := float64(a[i]) - float64(b[i])
		sum += d * d
	}
	archsimd.ClearAVXUpperBits()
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
	dot := sumF32x8ToF64(dot0.Add(dot1))
	na := sumF32x8ToF64(na0.Add(na1))
	nb := sumF32x8ToF64(nb0.Add(nb1))
	for ; i < n; i++ {
		av, bv := float64(a[i]), float64(b[i])
		dot += av * bv
		na += av * av
		nb += bv * bv
	}
	archsimd.ClearAVXUpperBits()
	if na == 0 || nb == 0 || !isFiniteF64(dot) || !isFiniteF64(na) || !isFiniteF64(nb) {
		return cosineF32Scalar(a, b)
	}
	return finalizeCosineF32(dot, na, nb)
}

func normSqF32AVX2(a []float32) float32 {
	n := len(a)
	if n < 8 {
		return normSqF32Scalar(a)
	}
	a = a[:n]
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	acc2 := archsimd.BroadcastFloat32x8(0)
	acc3 := archsimd.BroadcastFloat32x8(0)
	i := 0
	for ; i+32 <= n; i += 32 {
		pa := (*[32]float32)(a[i : i+32])
		v0 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[0:8]))
		v1 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[8:16]))
		v2 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[16:24]))
		v3 := archsimd.LoadFloat32x8Array((*[8]float32)(pa[24:32]))
		acc0 = v0.MulAdd(v0, acc0)
		acc1 = v1.MulAdd(v1, acc1)
		acc2 = v2.MulAdd(v2, acc2)
		acc3 = v3.MulAdd(v3, acc3)
	}
	for ; i+8 <= n; i += 8 {
		v := archsimd.LoadFloat32x8Array((*[8]float32)(a[i : i+8]))
		acc0 = v.MulAdd(v, acc0)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	for ; i < n; i++ {
		v := float64(a[i])
		sum += v * v
	}
	archsimd.ClearAVXUpperBits()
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
		pa := (*[32]uint8)(a[i : i+32])
		pb := (*[32]uint8)(b[i : i+32])
		va0 := archsimd.LoadUint8x16Array((*[16]uint8)(pa[0:16])).ExtendToUint16().AsInt16x16()
		vb0 := archsimd.LoadUint8x16Array((*[16]uint8)(pb[0:16])).ExtendToUint16().AsInt16x16()
		va1 := archsimd.LoadUint8x16Array((*[16]uint8)(pa[16:32])).ExtendToUint16().AsInt16x16()
		vb1 := archsimd.LoadUint8x16Array((*[16]uint8)(pb[16:32])).ExtendToUint16().AsInt16x16()
		acc0 = acc0.Add(va0.DotProductPairs(vb0))
		acc1 = acc1.Add(va1.DotProductPairs(vb1))
	}
	for ; i+16 <= n; i += 16 {
		va := archsimd.LoadUint8x16Array((*[16]uint8)(a[i : i+16])).ExtendToUint16().AsInt16x16()
		vb := archsimd.LoadUint8x16Array((*[16]uint8)(b[i : i+16])).ExtendToUint16().AsInt16x16()
		acc0 = acc0.Add(va.DotProductPairs(vb))
	}
	sum := sumI32x8AsU32(acc0.Add(acc1))
	for ; i < n; i++ {
		sum += uint32(a[i]) * uint32(b[i])
	}
	archsimd.ClearAVXUpperBits()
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
		pa := (*[32]uint8)(a[i : i+32])
		pb := (*[32]uint8)(b[i : i+32])
		va0 := archsimd.LoadUint8x16Array((*[16]uint8)(pa[0:16])).ExtendToUint16().AsInt16x16()
		vb0 := archsimd.LoadUint8x16Array((*[16]uint8)(pb[0:16])).ExtendToUint16().AsInt16x16()
		d0 := va0.Sub(vb0)
		acc0 = acc0.Add(d0.DotProductPairs(d0))

		va1 := archsimd.LoadUint8x16Array((*[16]uint8)(pa[16:32])).ExtendToUint16().AsInt16x16()
		vb1 := archsimd.LoadUint8x16Array((*[16]uint8)(pb[16:32])).ExtendToUint16().AsInt16x16()
		d1 := va1.Sub(vb1)
		acc1 = acc1.Add(d1.DotProductPairs(d1))
	}
	for ; i+16 <= n; i += 16 {
		va := archsimd.LoadUint8x16Array((*[16]uint8)(a[i : i+16])).ExtendToUint16().AsInt16x16()
		vb := archsimd.LoadUint8x16Array((*[16]uint8)(b[i : i+16])).ExtendToUint16().AsInt16x16()
		d := va.Sub(vb)
		acc0 = acc0.Add(d.DotProductPairs(d))
	}
	sum := sumI32x8AsU32(acc0.Add(acc1))
	for ; i < n; i++ {
		d := int32(a[i]) - int32(b[i])
		sum += uint32(d * d)
	}
	archsimd.ClearAVXUpperBits()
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
		pa := (*[32]byte)(a[i : i+32])
		pb := (*[32]byte)(b[i : i+32])
		va0 := archsimd.LoadUint8x16Array((*[16]uint8)(pa[0:16])).BitsToInt8().ExtendToInt16()
		vb0 := archsimd.LoadUint8x16Array((*[16]uint8)(pb[0:16])).BitsToInt8().ExtendToInt16()
		va1 := archsimd.LoadUint8x16Array((*[16]uint8)(pa[16:32])).BitsToInt8().ExtendToInt16()
		vb1 := archsimd.LoadUint8x16Array((*[16]uint8)(pb[16:32])).BitsToInt8().ExtendToInt16()
		acc0 = acc0.Add(va0.DotProductPairs(vb0))
		acc1 = acc1.Add(va1.DotProductPairs(vb1))
	}
	for ; i+16 <= n; i += 16 {
		va := archsimd.LoadUint8x16Array((*[16]uint8)(a[i : i+16])).BitsToInt8().ExtendToInt16()
		vb := archsimd.LoadUint8x16Array((*[16]uint8)(b[i : i+16])).BitsToInt8().ExtendToInt16()
		acc0 = acc0.Add(va.DotProductPairs(vb))
	}
	sum := sumI32x8(acc0.Add(acc1))
	for ; i < n; i++ {
		sum += int32(int8(a[i])) * int32(int8(b[i]))
	}
	archsimd.ClearAVXUpperBits()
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
		pc := (*[24]byte)(code[i : i+24])
		pq := (*[16]float32)(q[i : i+16])
		f0 := archsimd.LoadUint8x16Array((*[16]uint8)(pc[0:16])).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32()
		f1 := archsimd.LoadUint8x16Array((*[16]uint8)(pc[8:24])).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32()
		acc0 = archsimd.LoadFloat32x8Array((*[8]float32)(pq[0:8])).MulAdd(f0, acc0)
		acc1 = archsimd.LoadFloat32x8Array((*[8]float32)(pq[8:16])).MulAdd(f1, acc1)
	}
	for ; i+16 <= n; i += 8 {
		f := archsimd.LoadUint8x16Array((*[16]uint8)(code[i : i+16])).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32()
		acc0 = archsimd.LoadFloat32x8Array((*[8]float32)(q[i:i+8])).MulAdd(f, acc0)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1))
	for ; i < n; i++ {
		sum += float64(q[i]) * float64(int8(code[i]))
	}
	archsimd.ClearAVXUpperBits()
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
		pc := (*[24]byte)(code[i : i+24])
		pq := (*[16]float32)(q[i : i+16])
		r0 := archsimd.LoadUint8x16Array((*[16]uint8)(pc[0:16])).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)
		r1 := archsimd.LoadUint8x16Array((*[16]uint8)(pc[8:24])).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)
		d0 := archsimd.LoadFloat32x8Array((*[8]float32)(pq[0:8])).Sub(r0)
		d1 := archsimd.LoadFloat32x8Array((*[8]float32)(pq[8:16])).Sub(r1)
		acc0 = d0.MulAdd(d0, acc0)
		acc1 = d1.MulAdd(d1, acc1)
	}
	for ; i+16 <= n; i += 8 {
		r := archsimd.LoadUint8x16Array((*[16]uint8)(code[i:i+16])).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32().MulAdd(vScale, vOff)
		d := archsimd.LoadFloat32x8Array((*[8]float32)(q[i : i+8])).Sub(r)
		acc0 = d.MulAdd(d, acc0)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1))
	for ; i < n; i++ {
		d := float64(q[i]) - (float64(offset) + float64(scale)*float64(int8(code[i])))
		sum += d * d
	}
	archsimd.ClearAVXUpperBits()
	return float32(sum)
}

// dotSQ4AVX2 computes the exact unsigned 4-bit dot product of two packed SQ4
// vectors using AVX2 32-byte (64-dim) nibble unpack + VPMADDUBSW + VPMADDWD.
// Max pair product sum is 2*15*15 = 450 (combined 900); flushing int16x16 every
// 32 iterations (max 28800 < 32767) is strictly saturation- and overflow-free.
func dotSQ4AVX2(a, b []byte, dim int) uint32 {
	dim = clampSQ4PairDim(a, b, dim)
	if dim < 64 {
		return dotSQ4Scalar(a, b, dim)
	}
	fullBytes := dim >> 1
	mask0F := archsimd.BroadcastUint8x32(0x0F)
	ones16 := archsimd.BroadcastInt16x16(1)
	acc32 := archsimd.BroadcastInt32x8(0)
	acc16 := archsimd.BroadcastInt16x16(0)

	j := 0
	iters := 0
	for ; j+32 <= fullBytes; j += 32 {
		va := archsimd.LoadUint8x32Array((*[32]uint8)(a[j : j+32]))
		vb := archsimd.LoadUint8x32Array((*[32]uint8)(b[j : j+32]))
		aLo := va.And(mask0F)
		bLo := vb.And(mask0F)
		aHi := va.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(mask0F)
		bHi := vb.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(mask0F)

		pLo := aLo.DotProductPairsSaturated(bLo.BitsToInt8())
		pHi := aHi.DotProductPairsSaturated(bHi.BitsToInt8())
		acc16 = acc16.Add(pLo.Add(pHi))
		iters++
		if iters == 32 {
			acc32 = acc32.Add(acc16.DotProductPairs(ones16))
			acc16 = archsimd.BroadcastInt16x16(0)
			iters = 0
		}
	}
	if iters > 0 {
		acc32 = acc32.Add(acc16.DotProductPairs(ones16))
	}
	sum := sumI32x8AsU32(acc32)
	for ; j < fullBytes; j++ {
		ba, bb := a[j], b[j]
		sum += uint32(ba&0x0F)*uint32(bb&0x0F) + uint32(ba>>4)*uint32(bb>>4)
	}
	if dim&1 == 1 {
		sum += uint32(a[fullBytes]&0x0F) * uint32(b[fullBytes]&0x0F)
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

func dotAndSumSQ4AVX2(a, b []byte, dim int) (dot, sumA, sumB uint32) {
	dim = clampSQ4PairDim(a, b, dim)
	if dim < 64 {
		return dotAndSumSQ4Scalar(a, b, dim)
	}
	fullBytes := dim >> 1
	mask0F := archsimd.BroadcastUint8x32(0x0F)
	ones8 := archsimd.BroadcastInt8x32(1)
	ones16 := archsimd.BroadcastInt16x16(1)

	accDot32 := archsimd.BroadcastInt32x8(0)
	accSumA32 := archsimd.BroadcastInt32x8(0)
	accSumB32 := archsimd.BroadcastInt32x8(0)
	accDot16 := archsimd.BroadcastInt16x16(0)
	accSumA16 := archsimd.BroadcastInt16x16(0)
	accSumB16 := archsimd.BroadcastInt16x16(0)

	j := 0
	iters := 0
	for ; j+32 <= fullBytes; j += 32 {
		va := archsimd.LoadUint8x32Array((*[32]uint8)(a[j : j+32]))
		vb := archsimd.LoadUint8x32Array((*[32]uint8)(b[j : j+32]))
		aLo := va.And(mask0F)
		bLo := vb.And(mask0F)
		aHi := va.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(mask0F)
		bHi := vb.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(mask0F)

		pLo := aLo.DotProductPairsSaturated(bLo.BitsToInt8())
		pHi := aHi.DotProductPairsSaturated(bHi.BitsToInt8())
		accDot16 = accDot16.Add(pLo.Add(pHi))

		accSumA16 = accSumA16.Add(aLo.Add(aHi).DotProductPairsSaturated(ones8))
		accSumB16 = accSumB16.Add(bLo.Add(bHi).DotProductPairsSaturated(ones8))

		iters++
		if iters == 32 {
			accDot32 = accDot32.Add(accDot16.DotProductPairs(ones16))
			accSumA32 = accSumA32.Add(accSumA16.DotProductPairs(ones16))
			accSumB32 = accSumB32.Add(accSumB16.DotProductPairs(ones16))
			accDot16 = archsimd.BroadcastInt16x16(0)
			accSumA16 = archsimd.BroadcastInt16x16(0)
			accSumB16 = archsimd.BroadcastInt16x16(0)
			iters = 0
		}
	}
	if iters > 0 {
		accDot32 = accDot32.Add(accDot16.DotProductPairs(ones16))
		accSumA32 = accSumA32.Add(accSumA16.DotProductPairs(ones16))
		accSumB32 = accSumB32.Add(accSumB16.DotProductPairs(ones16))
	}
	dot = sumI32x8AsU32(accDot32)
	sumA = sumI32x8AsU32(accSumA32)
	sumB = sumI32x8AsU32(accSumB32)

	for ; j < fullBytes; j++ {
		ba, bb := a[j], b[j]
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
	archsimd.ClearAVXUpperBits()
	return dot, sumA, sumB
}

// dotI8SQ4SplitAVX2 computes exact int32 dot product over 64 dims/iteration (128 dims
// per 2x unrolled step) via AVX2 VPMADDUBSW + VPADDW + VPMADDWD.
// Max pair magnitude is 2*15*128 = 3840 (4-pair combined 15360 < 32767), strictly saturation-free.
func dotI8SQ4SplitAVX2(qEven, qOdd, packed []byte, dim int) int32 {
	dim = clampSQ4SplitDim(qEven, qOdd, packed, dim)
	if dim < 64 {
		return dotI8SQ4SplitScalar(qEven, qOdd, packed, dim)
	}
	fullBytes := dim >> 1
	mask0F := archsimd.BroadcastUint8x32(0x0F)
	ones16 := archsimd.BroadcastInt16x16(1)
	acc0 := archsimd.BroadcastInt32x8(0)
	acc1 := archsimd.BroadcastInt32x8(0)

	j := 0
	for ; j+64 <= fullBytes; j += 64 {
		pp := (*[64]byte)(packed[j : j+64])
		pqe := (*[64]byte)(qEven[j : j+64])
		pqo := (*[64]byte)(qOdd[j : j+64])
		vp0 := archsimd.LoadUint8x32Array((*[32]uint8)(pp[0:32]))
		vp1 := archsimd.LoadUint8x32Array((*[32]uint8)(pp[32:64]))
		lo0 := vp0.And(mask0F)
		hi0 := vp0.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(mask0F)
		lo1 := vp1.And(mask0F)
		hi1 := vp1.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(mask0F)

		qe0 := archsimd.LoadUint8x32Array((*[32]uint8)(pqe[0:32])).BitsToInt8()
		qo0 := archsimd.LoadUint8x32Array((*[32]uint8)(pqo[0:32])).BitsToInt8()
		qe1 := archsimd.LoadUint8x32Array((*[32]uint8)(pqe[32:64])).BitsToInt8()
		qo1 := archsimd.LoadUint8x32Array((*[32]uint8)(pqo[32:64])).BitsToInt8()

		p0 := lo0.DotProductPairsSaturated(qe0).Add(hi0.DotProductPairsSaturated(qo0))
		p1 := lo1.DotProductPairsSaturated(qe1).Add(hi1.DotProductPairsSaturated(qo1))
		acc0 = acc0.Add(p0.DotProductPairs(ones16))
		acc1 = acc1.Add(p1.DotProductPairs(ones16))
	}
	for ; j+32 <= fullBytes; j += 32 {
		vp := archsimd.LoadUint8x32Array((*[32]uint8)(packed[j : j+32]))
		lo := vp.And(mask0F)
		hi := vp.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(mask0F)
		qe := archsimd.LoadUint8x32Array((*[32]uint8)(qEven[j : j+32])).BitsToInt8()
		qo := archsimd.LoadUint8x32Array((*[32]uint8)(qOdd[j : j+32])).BitsToInt8()
		p := lo.DotProductPairsSaturated(qe).Add(hi.DotProductPairsSaturated(qo))
		acc0 = acc0.Add(p.DotProductPairs(ones16))
	}
	sum := sumI32x8(acc0.Add(acc1))
	for ; j < fullBytes; j++ {
		p := packed[j]
		sum += int32(int8(qEven[j]))*int32(p&0x0F) + int32(int8(qOdd[j]))*int32(p>>4)
	}
	if dim&1 == 1 {
		sum += int32(int8(qEven[fullBytes])) * int32(packed[fullBytes]&0x0F)
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

func dotF32SQ4AVX2(q []float32, packed []byte, dim int) float32 {
	dim = clampSQ4QueryDim(q, packed, dim)
	if dim < 32 {
		return dotF32SQ4Scalar(q, packed, dim)
	}
	mask0F16 := archsimd.BroadcastUint16x16(0x000F)
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	acc2 := archsimd.BroadcastFloat32x8(0)
	acc3 := archsimd.BroadcastFloat32x8(0)

	d := 0
	j := 0
	for ; d+32 <= dim; d, j = d+32, j+16 {
		pq := (*[32]float32)(q[d : d+32])
		w := archsimd.LoadUint8x16Array((*[16]uint8)(packed[j : j+16])).ExtendToUint16()
		lo := w.And(mask0F16)
		hi := w.ShiftAllRight(4)

		// Interleave within 128-bit lanes (VPUNPCKLWD / VPUNPCKHWD, pure AVX2):
		// interLo: GetLo = dims 0..7,  GetHi = dims 16..23
		// interHi: GetLo = dims 8..15, GetHi = dims 24..31
		interLo := lo.InterleaveLoGrouped(hi)
		interHi := lo.InterleaveHiGrouped(hi)

		f0 := interLo.GetLo().ExtendToUint32().BitsToInt32().ConvertToFloat32()
		f1 := interHi.GetLo().ExtendToUint32().BitsToInt32().ConvertToFloat32()
		f2 := interLo.GetHi().ExtendToUint32().BitsToInt32().ConvertToFloat32()
		f3 := interHi.GetHi().ExtendToUint32().BitsToInt32().ConvertToFloat32()

		acc0 = archsimd.LoadFloat32x8Array((*[8]float32)(pq[0:8])).MulAdd(f0, acc0)
		acc1 = archsimd.LoadFloat32x8Array((*[8]float32)(pq[8:16])).MulAdd(f1, acc1)
		acc2 = archsimd.LoadFloat32x8Array((*[8]float32)(pq[16:24])).MulAdd(f2, acc2)
		acc3 = archsimd.LoadFloat32x8Array((*[8]float32)(pq[24:32])).MulAdd(f3, acc3)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	fullBytes := dim >> 1
	for ; j < fullBytes; j, d = j+1, d+2 {
		p := packed[j]
		sum += float64(q[d])*float64(p&0x0F) + float64(q[d+1])*float64(p>>4)
	}
	if dim&1 == 1 {
		sum += float64(q[d]) * float64(packed[fullBytes]&0x0F)
	}
	archsimd.ClearAVXUpperBits()
	return float32(sum)
}

func l2SqF32SQ4AVX2(q []float32, packed []byte, dim int, minVal, scale float32) float32 {
	dim = clampSQ4QueryDim(q, packed, dim)
	if dim < 32 {
		return l2SqF32SQ4Scalar(q, packed, dim, minVal, scale)
	}
	mask0F16 := archsimd.BroadcastUint16x16(0x000F)
	vMin := archsimd.BroadcastFloat32x8(minVal)
	vScale := archsimd.BroadcastFloat32x8(scale)
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	acc2 := archsimd.BroadcastFloat32x8(0)
	acc3 := archsimd.BroadcastFloat32x8(0)

	d := 0
	j := 0
	for ; d+32 <= dim; d, j = d+32, j+16 {
		pq := (*[32]float32)(q[d : d+32])
		w := archsimd.LoadUint8x16Array((*[16]uint8)(packed[j : j+16])).ExtendToUint16()
		lo := w.And(mask0F16)
		hi := w.ShiftAllRight(4)

		interLo := lo.InterleaveLoGrouped(hi)
		interHi := lo.InterleaveHiGrouped(hi)

		r0 := interLo.GetLo().ExtendToUint32().BitsToInt32().ConvertToFloat32().MulAdd(vScale, vMin)
		r1 := interHi.GetLo().ExtendToUint32().BitsToInt32().ConvertToFloat32().MulAdd(vScale, vMin)
		r2 := interLo.GetHi().ExtendToUint32().BitsToInt32().ConvertToFloat32().MulAdd(vScale, vMin)
		r3 := interHi.GetHi().ExtendToUint32().BitsToInt32().ConvertToFloat32().MulAdd(vScale, vMin)

		df0 := archsimd.LoadFloat32x8Array((*[8]float32)(pq[0:8])).Sub(r0)
		df1 := archsimd.LoadFloat32x8Array((*[8]float32)(pq[8:16])).Sub(r1)
		df2 := archsimd.LoadFloat32x8Array((*[8]float32)(pq[16:24])).Sub(r2)
		df3 := archsimd.LoadFloat32x8Array((*[8]float32)(pq[24:32])).Sub(r3)

		acc0 = df0.MulAdd(df0, acc0)
		acc1 = df1.MulAdd(df1, acc1)
		acc2 = df2.MulAdd(df2, acc2)
		acc3 = df3.MulAdd(df3, acc3)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	fullBytes := dim >> 1
	for ; j < fullBytes; j, d = j+1, d+2 {
		p := packed[j]
		da := float64(q[d]) - (float64(minVal) + float64(scale)*float64(p&0x0F))
		db := float64(q[d+1]) - (float64(minVal) + float64(scale)*float64(p>>4))
		sum += da*da + db*db
	}
	if dim&1 == 1 {
		da := float64(q[d]) - (float64(minVal) + float64(scale)*float64(packed[fullBytes]&0x0F))
		sum += da * da
	}
	archsimd.ClearAVXUpperBits()
	return float32(sum)
}

func l2SqSQ4NodesAVX2(a, b []byte, dim int, minA, scaleA, minB, scaleB float32) float32 {
	dim = clampSQ4PairDim(a, b, dim)
	if dim < 32 {
		return l2SqSQ4NodesScalar(a, b, dim, minA, scaleA, minB, scaleB)
	}
	fullBytes := dim >> 1
	mask0F16 := archsimd.BroadcastUint16x16(0x000F)
	vDMin := archsimd.BroadcastFloat32x8(minA - minB)
	vScaleA := archsimd.BroadcastFloat32x8(scaleA)
	vScaleB := archsimd.BroadcastFloat32x8(scaleB)
	acc0 := archsimd.BroadcastFloat32x8(0)
	acc1 := archsimd.BroadcastFloat32x8(0)
	acc2 := archsimd.BroadcastFloat32x8(0)
	acc3 := archsimd.BroadcastFloat32x8(0)

	j := 0
	for ; j+16 <= fullBytes; j += 16 {
		wa := archsimd.LoadUint8x16Array((*[16]uint8)(a[j : j+16])).ExtendToUint16()
		wb := archsimd.LoadUint8x16Array((*[16]uint8)(b[j : j+16])).ExtendToUint16()
		aLo := wa.And(mask0F16)
		bLo := wb.And(mask0F16)
		aHi := wa.ShiftAllRight(4)
		bHi := wb.ShiftAllRight(4)

		df0 := aLo.GetLo().ExtendToUint32().BitsToInt32().ConvertToFloat32().MulAdd(vScaleA, vDMin).
			Sub(bLo.GetLo().ExtendToUint32().BitsToInt32().ConvertToFloat32().Mul(vScaleB))
		df1 := aLo.GetHi().ExtendToUint32().BitsToInt32().ConvertToFloat32().MulAdd(vScaleA, vDMin).
			Sub(bLo.GetHi().ExtendToUint32().BitsToInt32().ConvertToFloat32().Mul(vScaleB))
		df2 := aHi.GetLo().ExtendToUint32().BitsToInt32().ConvertToFloat32().MulAdd(vScaleA, vDMin).
			Sub(bHi.GetLo().ExtendToUint32().BitsToInt32().ConvertToFloat32().Mul(vScaleB))
		df3 := aHi.GetHi().ExtendToUint32().BitsToInt32().ConvertToFloat32().MulAdd(vScaleA, vDMin).
			Sub(bHi.GetHi().ExtendToUint32().BitsToInt32().ConvertToFloat32().Mul(vScaleB))

		acc0 = df0.MulAdd(df0, acc0)
		acc1 = df1.MulAdd(df1, acc1)
		acc2 = df2.MulAdd(df2, acc2)
		acc3 = df3.MulAdd(df3, acc3)
	}
	sum := sumF32x8ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
	dMin64, sa64, sb64 := float64(minA-minB), float64(scaleA), float64(scaleB)
	for ; j < fullBytes; j++ {
		ba, bb := a[j], b[j]
		df0 := dMin64 + sa64*float64(ba&0x0F) - sb64*float64(bb&0x0F)
		df1 := dMin64 + sa64*float64(ba>>4) - sb64*float64(bb>>4)
		sum += df0*df0 + df1*df1
	}
	if dim&1 == 1 {
		df0 := dMin64 + sa64*float64(a[fullBytes]&0x0F) - sb64*float64(b[fullBytes]&0x0F)
		sum += df0 * df0
	}
	archsimd.ClearAVXUpperBits()
	return float32(sum)
}
