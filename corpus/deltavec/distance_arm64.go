//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package deltavec

import "simd/archsimd"

const neonBlockSize = 4096

func init() {
	dotF32U8Impl = dotF32U8NEON
	dotAndStatsF32U8Impl = dotAndStatsF32U8NEON
	l2SqF32U8Impl = l2SqF32U8NEON
	simdBackendName = "neon"
}

func sumF32x4ToF64(v archsimd.Float32x4) float64 {
	return (float64(v.GetElem(0)) + float64(v.GetElem(1))) +
		(float64(v.GetElem(2)) + float64(v.GetElem(3)))
}

func dotF32U8NEON(q []float32, codes []uint8) float64 {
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
		end := off + neonBlockSize
		if end > n {
			end = n
		}
		acc0 := archsimd.BroadcastFloat32x4(0)
		acc1 := archsimd.BroadcastFloat32x4(0)
		acc2 := archsimd.BroadcastFloat32x4(0)
		acc3 := archsimd.BroadcastFloat32x4(0)
		i := off
		for ; i+16 <= end; i += 16 {
			vb := archsimd.LoadUint8x16Array((*[16]uint8)(codes[i : i+16]))
			pq := (*[16]float32)(q[i : i+16])
			lo16 := vb.ExtendLo8ToUint16()
			hi16 := vb.HiToLo().ExtendLo8ToUint16()

			f0 := lo16.ExtendLo4ToUint32().ConvertToFloat32()
			f1 := lo16.HiToLo().ExtendLo4ToUint32().ConvertToFloat32()
			f2 := hi16.ExtendLo4ToUint32().ConvertToFloat32()
			f3 := hi16.HiToLo().ExtendLo4ToUint32().ConvertToFloat32()

			acc0 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[0:4])).MulAdd(f0, acc0)
			acc1 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[4:8])).MulAdd(f1, acc1)
			acc2 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[8:12])).MulAdd(f2, acc2)
			acc3 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[12:16])).MulAdd(f3, acc3)
		}
		sum += sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
		for ; i < end; i++ {
			sum += float64(q[i]) * float64(codes[i])
		}
		off = end
	}
	return sum
}

func dotAndStatsF32U8NEON(q []float32, codes []uint8) (dot float64, sumC, sumC2 uint64) {
	n := len(q)
	if len(codes) < n {
		n = len(codes)
	}
	if n < 16 {
		return dotAndStatsF32U8Scalar(q, codes)
	}
	q = q[:n]
	codes = codes[:n]

	// Process in blocks of at most 4096 elements so both float32 FMA lanes
	// (max 256 terms/lane) and uint32 horizontal sums stay tightly accurate and
	// overflow-free for any slice length.
	for off := 0; off < n; {
		end := off + neonBlockSize
		if end > n {
			end = n
		}
		acc0 := archsimd.BroadcastFloat32x4(0)
		acc1 := archsimd.BroadcastFloat32x4(0)
		acc2 := archsimd.BroadcastFloat32x4(0)
		acc3 := archsimd.BroadcastFloat32x4(0)

		c1Acc16 := archsimd.BroadcastUint16x8(0)
		c1Acc32 := archsimd.BroadcastUint32x4(0)
		c2Acc0 := archsimd.BroadcastUint32x4(0)
		c2Acc1 := archsimd.BroadcastUint32x4(0)

		i := off
		iters := 0
		for ; i+16 <= end; i += 16 {
			vb := archsimd.LoadUint8x16Array((*[16]uint8)(codes[i : i+16]))
			pq := (*[16]float32)(q[i : i+16])
			lo16 := vb.ExtendLo8ToUint16()
			hi16 := vb.HiToLo().ExtendLo8ToUint16()

			// Max 2*255 = 510 per uint16 lane per iter; flush every 128 iters
			// (max 65280 <= 65535) for overflow-free sumC accumulation.
			c1Acc16 = c1Acc16.Add(lo16).Add(hi16)
			iters++
			if iters == 128 {
				c1Acc32 = c1Acc32.Add(c1Acc16.ExtendLo4ToUint32()).Add(c1Acc16.HiToLo().ExtendLo4ToUint32())
				c1Acc16 = archsimd.BroadcastUint16x8(0)
				iters = 0
			}

			// Exact uint16 squares (max 255*255 = 65025 <= 65535) widened to uint32.
			sqLo := vb.MulWidenLo(vb)
			sqHi := vb.HiToLo().MulWidenLo(vb.HiToLo())
			c2Acc0 = c2Acc0.Add(sqLo.ExtendLo4ToUint32()).Add(sqLo.HiToLo().ExtendLo4ToUint32())
			c2Acc1 = c2Acc1.Add(sqHi.ExtendLo4ToUint32()).Add(sqHi.HiToLo().ExtendLo4ToUint32())

			f0 := lo16.ExtendLo4ToUint32().ConvertToFloat32()
			f1 := lo16.HiToLo().ExtendLo4ToUint32().ConvertToFloat32()
			f2 := hi16.ExtendLo4ToUint32().ConvertToFloat32()
			f3 := hi16.HiToLo().ExtendLo4ToUint32().ConvertToFloat32()

			acc0 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[0:4])).MulAdd(f0, acc0)
			acc1 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[4:8])).MulAdd(f1, acc1)
			acc2 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[8:12])).MulAdd(f2, acc2)
			acc3 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[12:16])).MulAdd(f3, acc3)
		}
		if iters > 0 {
			c1Acc32 = c1Acc32.Add(c1Acc16.ExtendLo4ToUint32()).Add(c1Acc16.HiToLo().ExtendLo4ToUint32())
		}
		dot += sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
		sumC += uint64(c1Acc32.ReduceSum())
		sumC2 += uint64(c2Acc0.Add(c2Acc1).ReduceSum())
		for ; i < end; i++ {
			u := uint64(codes[i])
			dot += float64(q[i]) * float64(u)
			sumC += u
			sumC2 += u * u
		}
		off = end
	}
	return dot, sumC, sumC2
}

func l2SqF32U8NEON(q []float32, codes []uint8, minVal, scale float32) float64 {
	n := len(q)
	if len(codes) < n {
		n = len(codes)
	}
	if n < 16 {
		return l2SqF32U8Scalar(q, codes, minVal, scale)
	}
	q = q[:n]
	codes = codes[:n]
	vMin := archsimd.BroadcastFloat32x4(minVal)
	vScale := archsimd.BroadcastFloat32x4(scale)
	m64, s64 := float64(minVal), float64(scale)
	var sum float64
	for off := 0; off < n; {
		end := off + neonBlockSize
		if end > n {
			end = n
		}
		acc0 := archsimd.BroadcastFloat32x4(0)
		acc1 := archsimd.BroadcastFloat32x4(0)
		acc2 := archsimd.BroadcastFloat32x4(0)
		acc3 := archsimd.BroadcastFloat32x4(0)
		i := off
		for ; i+16 <= end; i += 16 {
			vb := archsimd.LoadUint8x16Array((*[16]uint8)(codes[i : i+16]))
			pq := (*[16]float32)(q[i : i+16])
			lo16 := vb.ExtendLo8ToUint16()
			hi16 := vb.HiToLo().ExtendLo8ToUint16()

			r0 := lo16.ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vScale, vMin)
			r1 := lo16.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vScale, vMin)
			r2 := hi16.ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vScale, vMin)
			r3 := hi16.HiToLo().ExtendLo4ToUint32().ConvertToFloat32().MulAdd(vScale, vMin)

			d0 := archsimd.LoadFloat32x4Array((*[4]float32)(pq[0:4])).Sub(r0)
			d1 := archsimd.LoadFloat32x4Array((*[4]float32)(pq[4:8])).Sub(r1)
			d2 := archsimd.LoadFloat32x4Array((*[4]float32)(pq[8:12])).Sub(r2)
			d3 := archsimd.LoadFloat32x4Array((*[4]float32)(pq[12:16])).Sub(r3)

			acc0 = d0.MulAdd(d0, acc0)
			acc1 = d1.MulAdd(d1, acc1)
			acc2 = d2.MulAdd(d2, acc2)
			acc3 = d3.MulAdd(d3, acc3)
		}
		sum += sumF32x4ToF64(acc0.Add(acc1).Add(acc2.Add(acc3)))
		for ; i < end; i++ {
			v := float64(float32(m64 + s64*float64(codes[i])))
			d := float64(q[i]) - v
			sum += d * d
		}
		off = end
	}
	return sum
}
