//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package deltavec

import "simd/archsimd"

const avx2BlockSize = 4096

func init() {
	if !archsimd.X86.AVX2() || !archsimd.X86.FMA() {
		return
	}
	dotF32U8Impl = dotF32U8AVX2
	dotAndStatsF32U8Impl = dotAndStatsF32U8AVX2
	l2SqF32U8Impl = l2SqF32U8AVX2
	simdBackendName = "avx2"
}

func sumF32x8ToF64(v archsimd.Float32x8) float64 {
	var tmp [8]float32
	v.StoreArray(&tmp)
	return (float64(tmp[0]) + float64(tmp[1]) + float64(tmp[2]) + float64(tmp[3])) +
		(float64(tmp[4]) + float64(tmp[5]) + float64(tmp[6]) + float64(tmp[7]))
}

func sumI32x8ToU64(v archsimd.Int32x8) uint64 {
	var tmp [8]int32
	v.StoreArray(&tmp)
	return (uint64(uint32(tmp[0])) + uint64(uint32(tmp[1])) + uint64(uint32(tmp[2])) + uint64(uint32(tmp[3]))) +
		(uint64(uint32(tmp[4])) + uint64(uint32(tmp[5])) + uint64(uint32(tmp[6])) + uint64(uint32(tmp[7])))
}

func dotF32U8AVX2(q []float32, codes []uint8) float64 {
	n := len(q)
	if len(codes) < n {
		n = len(codes)
	}
	if n < 16 {
		return dotF32U8Scalar(q, codes)
	}
	q = q[:n]
	codes = codes[:n]
	var sum float64
	for off := 0; off < n; {
		end := off + avx2BlockSize
		if end > n {
			end = n
		}
		acc0 := archsimd.BroadcastFloat32x8(0)
		acc1 := archsimd.BroadcastFloat32x8(0)
		i := off
		for ; i+16 <= end; i += 16 {
			w16 := archsimd.LoadUint8x16Array((*[16]uint8)(codes[i : i+16])).ExtendToUint16()
			pq := (*[16]float32)(q[i : i+16])
			f0 := w16.GetLo().ExtendToUint32().BitsToInt32().ConvertToFloat32()
			f1 := w16.GetHi().ExtendToUint32().BitsToInt32().ConvertToFloat32()
			acc0 = archsimd.LoadFloat32x8Array((*[8]float32)(pq[0:8])).MulAdd(f0, acc0)
			acc1 = archsimd.LoadFloat32x8Array((*[8]float32)(pq[8:16])).MulAdd(f1, acc1)
		}
		sum += sumF32x8ToF64(acc0.Add(acc1))
		for ; i < end; i++ {
			sum += float64(q[i]) * float64(codes[i])
		}
		off = end
	}
	archsimd.ClearAVXUpperBits()
	return sum
}

func dotAndStatsF32U8AVX2(q []float32, codes []uint8) (dot float64, sumC, sumC2 uint64) {
	n := len(q)
	if len(codes) < n {
		n = len(codes)
	}
	if n < 16 {
		return dotAndStatsF32U8Scalar(q, codes)
	}
	q = q[:n]
	codes = codes[:n]

	ones16 := archsimd.BroadcastInt16x16(1)
	// Process in blocks of at most 4096 elements so both float32 FMA lanes
	// (max 256 terms/lane) and Int32x8 horizontal sums stay tightly accurate
	// and overflow-free for any slice length.
	for off := 0; off < n; {
		end := off + avx2BlockSize
		if end > n {
			end = n
		}
		acc0 := archsimd.BroadcastFloat32x8(0)
		acc1 := archsimd.BroadcastFloat32x8(0)
		c1Acc := archsimd.BroadcastInt32x8(0)
		c2Acc := archsimd.BroadcastInt32x8(0)

		i := off
		for ; i+16 <= end; i += 16 {
			w16 := archsimd.LoadUint8x16Array((*[16]uint8)(codes[i : i+16])).ExtendToUint16()
			pq := (*[16]float32)(q[i : i+16])
			i16 := w16.AsInt16x16()
			c1Acc = c1Acc.Add(i16.DotProductPairs(ones16))
			c2Acc = c2Acc.Add(i16.DotProductPairs(i16))

			f0 := w16.GetLo().ExtendToUint32().BitsToInt32().ConvertToFloat32()
			f1 := w16.GetHi().ExtendToUint32().BitsToInt32().ConvertToFloat32()
			acc0 = archsimd.LoadFloat32x8Array((*[8]float32)(pq[0:8])).MulAdd(f0, acc0)
			acc1 = archsimd.LoadFloat32x8Array((*[8]float32)(pq[8:16])).MulAdd(f1, acc1)
		}
		dot += sumF32x8ToF64(acc0.Add(acc1))
		sumC += sumI32x8ToU64(c1Acc)
		sumC2 += sumI32x8ToU64(c2Acc)
		for ; i < end; i++ {
			u := uint64(codes[i])
			dot += float64(q[i]) * float64(u)
			sumC += u
			sumC2 += u * u
		}
		off = end
	}
	archsimd.ClearAVXUpperBits()
	return dot, sumC, sumC2
}

func l2SqF32U8AVX2(q []float32, codes []uint8, minVal, scale float32) float64 {
	n := len(q)
	if len(codes) < n {
		n = len(codes)
	}
	if n < 16 {
		return l2SqF32U8Scalar(q, codes, minVal, scale)
	}
	q = q[:n]
	codes = codes[:n]
	vMin := archsimd.BroadcastFloat32x8(minVal)
	vScale := archsimd.BroadcastFloat32x8(scale)
	m64, s64 := float64(minVal), float64(scale)
	var sum float64
	for off := 0; off < n; {
		end := off + avx2BlockSize
		if end > n {
			end = n
		}
		acc0 := archsimd.BroadcastFloat32x8(0)
		acc1 := archsimd.BroadcastFloat32x8(0)
		i := off
		for ; i+16 <= end; i += 16 {
			w16 := archsimd.LoadUint8x16Array((*[16]uint8)(codes[i : i+16])).ExtendToUint16()
			pq := (*[16]float32)(q[i : i+16])
			r0 := w16.GetLo().ExtendToUint32().BitsToInt32().ConvertToFloat32().MulAdd(vScale, vMin)
			r1 := w16.GetHi().ExtendToUint32().BitsToInt32().ConvertToFloat32().MulAdd(vScale, vMin)
			d0 := archsimd.LoadFloat32x8Array((*[8]float32)(pq[0:8])).Sub(r0)
			d1 := archsimd.LoadFloat32x8Array((*[8]float32)(pq[8:16])).Sub(r1)
			acc0 = d0.MulAdd(d0, acc0)
			acc1 = d1.MulAdd(d1, acc1)
		}
		sum += sumF32x8ToF64(acc0.Add(acc1))
		for ; i < end; i++ {
			v := float64(float32(m64 + s64*float64(codes[i])))
			d := float64(q[i]) - v
			sum += d * d
		}
		off = end
	}
	archsimd.ClearAVXUpperBits()
	return sum
}
