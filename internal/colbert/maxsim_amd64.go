//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package colbert

import (
	"math"
	"simd/archsimd"
)

func init() {
	if !archsimd.X86.AVX2() || !archsimd.X86.FMA() {
		return
	}
	maxSimF32Impl = maxSimF32StridedAVX2
	maxSimSQ8Impl = maxSimSQ8StridedAVX2
	maxSimSQ8AsymImpl = maxSimSQ8AsymStridedAVX2
}

func sumF32x8(v archsimd.Float32x8) float32 {
	var tmp [8]float32
	v.StoreArray(&tmp)
	return ((tmp[0] + tmp[1]) + (tmp[2] + tmp[3])) +
		((tmp[4] + tmp[5]) + (tmp[6] + tmp[7]))
}

func sumI32x8(v archsimd.Int32x8) int32 {
	var tmp [8]int32
	v.StoreArray(&tmp)
	return ((tmp[0] + tmp[1]) + (tmp[2] + tmp[3])) +
		((tmp[4] + tmp[5]) + (tmp[6] + tmp[7]))
}

// maxSimF32StridedAVX2 implements a 4x2 register-blocked AVX2+FMA MaxSim kernel:
// 8 Float32x8 accumulators + 4 query loads + 2 doc loads = 14 YMM registers,
// fitting cleanly inside x86-64's 16 YMM registers with zero spills.
func maxSimF32StridedAVX2(qTokens, dTokens []float32, nQ, nD, dim, stride int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	if dim < 8 {
		return maxSimF32StridedScalar(qTokens, dTokens, nQ, nD, dim, stride)
	}

	var total float64
	qi := 0
	for ; qi+4 <= nQ; qi += 4 {
		q0 := qTokens[(qi+0)*stride : (qi+0)*stride+dim]
		q1 := qTokens[(qi+1)*stride : (qi+1)*stride+dim]
		q2 := qTokens[(qi+2)*stride : (qi+2)*stride+dim]
		q3 := qTokens[(qi+3)*stride : (qi+3)*stride+dim]

		m0 := float32(-math.MaxFloat32)
		m1 := float32(-math.MaxFloat32)
		m2 := float32(-math.MaxFloat32)
		m3 := float32(-math.MaxFloat32)

		dj := 0
		for ; dj+2 <= nD; dj += 2 {
			d0 := dTokens[(dj+0)*stride : (dj+0)*stride+dim]
			d1 := dTokens[(dj+1)*stride : (dj+1)*stride+dim]

			c00 := archsimd.BroadcastFloat32x8(0)
			c01 := archsimd.BroadcastFloat32x8(0)
			c10 := archsimd.BroadcastFloat32x8(0)
			c11 := archsimd.BroadcastFloat32x8(0)
			c20 := archsimd.BroadcastFloat32x8(0)
			c21 := archsimd.BroadcastFloat32x8(0)
			c30 := archsimd.BroadcastFloat32x8(0)
			c31 := archsimd.BroadcastFloat32x8(0)

			k := 0
			for ; k+8 <= dim; k += 8 {
				vq0 := archsimd.LoadFloat32x8(q0[k : k+8])
				vq1 := archsimd.LoadFloat32x8(q1[k : k+8])
				vq2 := archsimd.LoadFloat32x8(q2[k : k+8])
				vq3 := archsimd.LoadFloat32x8(q3[k : k+8])

				vd0 := archsimd.LoadFloat32x8(d0[k : k+8])
				c00 = vq0.MulAdd(vd0, c00)
				c10 = vq1.MulAdd(vd0, c10)
				c20 = vq2.MulAdd(vd0, c20)
				c30 = vq3.MulAdd(vd0, c30)

				vd1 := archsimd.LoadFloat32x8(d1[k : k+8])
				c01 = vq0.MulAdd(vd1, c01)
				c11 = vq1.MulAdd(vd1, c11)
				c21 = vq2.MulAdd(vd1, c21)
				c31 = vq3.MulAdd(vd1, c31)
			}

			s00, s01 := sumF32x8(c00), sumF32x8(c01)
			s10, s11 := sumF32x8(c10), sumF32x8(c11)
			s20, s21 := sumF32x8(c20), sumF32x8(c21)
			s30, s31 := sumF32x8(c30), sumF32x8(c31)

			for ; k < dim; k++ {
				a0, a1, a2, a3 := q0[k], q1[k], q2[k], q3[k]
				b0, b1 := d0[k], d1[k]
				s00 += a0 * b0
				s01 += a0 * b1
				s10 += a1 * b0
				s11 += a1 * b1
				s20 += a2 * b0
				s21 += a2 * b1
				s30 += a3 * b0
				s31 += a3 * b1
			}

			if s00 > m0 {
				m0 = s00
			}
			if s01 > m0 {
				m0 = s01
			}
			if s10 > m1 {
				m1 = s10
			}
			if s11 > m1 {
				m1 = s11
			}
			if s20 > m2 {
				m2 = s20
			}
			if s21 > m2 {
				m2 = s21
			}
			if s30 > m3 {
				m3 = s30
			}
			if s31 > m3 {
				m3 = s31
			}
		}

		for ; dj < nD; dj++ {
			d := dTokens[dj*stride : dj*stride+dim]
			a0 := archsimd.BroadcastFloat32x8(0)
			a1 := archsimd.BroadcastFloat32x8(0)
			a2 := archsimd.BroadcastFloat32x8(0)
			a3 := archsimd.BroadcastFloat32x8(0)
			k := 0
			for ; k+8 <= dim; k += 8 {
				vd := archsimd.LoadFloat32x8(d[k : k+8])
				a0 = archsimd.LoadFloat32x8(q0[k:k+8]).MulAdd(vd, a0)
				a1 = archsimd.LoadFloat32x8(q1[k:k+8]).MulAdd(vd, a1)
				a2 = archsimd.LoadFloat32x8(q2[k:k+8]).MulAdd(vd, a2)
				a3 = archsimd.LoadFloat32x8(q3[k:k+8]).MulAdd(vd, a3)
			}
			s0, s1, s2, s3 := sumF32x8(a0), sumF32x8(a1), sumF32x8(a2), sumF32x8(a3)
			for ; k < dim; k++ {
				dv := d[k]
				s0 += q0[k] * dv
				s1 += q1[k] * dv
				s2 += q2[k] * dv
				s3 += q3[k] * dv
			}
			if s0 > m0 {
				m0 = s0
			}
			if s1 > m1 {
				m1 = s1
			}
			if s2 > m2 {
				m2 = s2
			}
			if s3 > m3 {
				m3 = s3
			}
		}
		total += float64(m0) + float64(m1) + float64(m2) + float64(m3)
	}

	for ; qi < nQ; qi++ {
		q := qTokens[qi*stride : qi*stride+dim]
		best := float32(-math.MaxFloat32)
		for dj := 0; dj < nD; dj++ {
			d := dTokens[dj*stride : dj*stride+dim]
			a0 := archsimd.BroadcastFloat32x8(0)
			a1 := archsimd.BroadcastFloat32x8(0)
			k := 0
			for ; k+16 <= dim; k += 16 {
				a0 = archsimd.LoadFloat32x8(q[k:k+8]).MulAdd(archsimd.LoadFloat32x8(d[k:k+8]), a0)
				a1 = archsimd.LoadFloat32x8(q[k+8:k+16]).MulAdd(archsimd.LoadFloat32x8(d[k+8:k+16]), a1)
			}
			for ; k+8 <= dim; k += 8 {
				a0 = archsimd.LoadFloat32x8(q[k:k+8]).MulAdd(archsimd.LoadFloat32x8(d[k:k+8]), a0)
			}
			s := sumF32x8(a0.Add(a1))
			for ; k < dim; k++ {
				s += q[k] * d[k]
			}
			if s > best {
				best = s
			}
		}
		total += float64(best)
	}
	return float32(total)
}

// maxSimSQ8StridedAVX2 computes 4x2 register-blocked int8xint8 MaxSim via AVX2
// VPMOVSXBW + VPMADDWD (Int16x16.DotProductPairs -> Int32x8), exact and
// overflow-free for all int8 codes in [-127, 127].
func maxSimSQ8StridedAVX2(qCodes []byte, qMeta []SQ8Meta, dCodes []byte, dMeta []SQ8Meta, nQ, nD, dim, stride int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	if dim < 16 {
		return maxSimSQ8StridedScalar(qCodes, qMeta, dCodes, dMeta, nQ, nD, dim, stride)
	}
	dimF := float32(dim)
	var total float64

	qi := 0
	for ; qi+4 <= nQ; qi += 4 {
		q0 := qCodes[(qi+0)*stride : (qi+0)*stride+dim]
		q1 := qCodes[(qi+1)*stride : (qi+1)*stride+dim]
		q2 := qCodes[(qi+2)*stride : (qi+2)*stride+dim]
		q3 := qCodes[(qi+3)*stride : (qi+3)*stride+dim]
		qm0, qm1, qm2, qm3 := qMeta[qi], qMeta[qi+1], qMeta[qi+2], qMeta[qi+3]

		m0 := float32(-math.MaxFloat32)
		m1 := float32(-math.MaxFloat32)
		m2 := float32(-math.MaxFloat32)
		m3 := float32(-math.MaxFloat32)

		dj := 0
		for ; dj+2 <= nD; dj += 2 {
			d0 := dCodes[(dj+0)*stride : (dj+0)*stride+dim]
			d1 := dCodes[(dj+1)*stride : (dj+1)*stride+dim]
			dm0, dm1 := dMeta[dj], dMeta[dj+1]

			c00 := archsimd.BroadcastInt32x8(0)
			c01 := archsimd.BroadcastInt32x8(0)
			c10 := archsimd.BroadcastInt32x8(0)
			c11 := archsimd.BroadcastInt32x8(0)
			c20 := archsimd.BroadcastInt32x8(0)
			c21 := archsimd.BroadcastInt32x8(0)
			c30 := archsimd.BroadcastInt32x8(0)
			c31 := archsimd.BroadcastInt32x8(0)

			k := 0
			for ; k+16 <= dim; k += 16 {
				vq0 := archsimd.LoadUint8x16(q0[k : k+16]).BitsToInt8().ExtendToInt16()
				vq1 := archsimd.LoadUint8x16(q1[k : k+16]).BitsToInt8().ExtendToInt16()
				vq2 := archsimd.LoadUint8x16(q2[k : k+16]).BitsToInt8().ExtendToInt16()
				vq3 := archsimd.LoadUint8x16(q3[k : k+16]).BitsToInt8().ExtendToInt16()

				vd0 := archsimd.LoadUint8x16(d0[k : k+16]).BitsToInt8().ExtendToInt16()
				c00 = c00.Add(vq0.DotProductPairs(vd0))
				c10 = c10.Add(vq1.DotProductPairs(vd0))
				c20 = c20.Add(vq2.DotProductPairs(vd0))
				c30 = c30.Add(vq3.DotProductPairs(vd0))

				vd1 := archsimd.LoadUint8x16(d1[k : k+16]).BitsToInt8().ExtendToInt16()
				c01 = c01.Add(vq0.DotProductPairs(vd1))
				c11 = c11.Add(vq1.DotProductPairs(vd1))
				c21 = c21.Add(vq2.DotProductPairs(vd1))
				c31 = c31.Add(vq3.DotProductPairs(vd1))
			}

			r00, r01 := sumI32x8(c00), sumI32x8(c01)
			r10, r11 := sumI32x8(c10), sumI32x8(c11)
			r20, r21 := sumI32x8(c20), sumI32x8(c21)
			r30, r31 := sumI32x8(c30), sumI32x8(c31)

			for ; k < dim; k++ {
				a0, a1, a2, a3 := int32(int8(q0[k])), int32(int8(q1[k])), int32(int8(q2[k])), int32(int8(q3[k]))
				b0, b1 := int32(int8(d0[k])), int32(int8(d1[k]))
				r00 += a0 * b0
				r01 += a0 * b1
				r10 += a1 * b0
				r11 += a1 * b1
				r20 += a2 * b0
				r21 += a2 * b1
				r30 += a3 * b0
				r31 += a3 * b1
			}

			if s := reconstructSQ8Dot(dimF, qm0, dm0, r00); s > m0 {
				m0 = s
			}
			if s := reconstructSQ8Dot(dimF, qm0, dm1, r01); s > m0 {
				m0 = s
			}
			if s := reconstructSQ8Dot(dimF, qm1, dm0, r10); s > m1 {
				m1 = s
			}
			if s := reconstructSQ8Dot(dimF, qm1, dm1, r11); s > m1 {
				m1 = s
			}
			if s := reconstructSQ8Dot(dimF, qm2, dm0, r20); s > m2 {
				m2 = s
			}
			if s := reconstructSQ8Dot(dimF, qm2, dm1, r21); s > m2 {
				m2 = s
			}
			if s := reconstructSQ8Dot(dimF, qm3, dm0, r30); s > m3 {
				m3 = s
			}
			if s := reconstructSQ8Dot(dimF, qm3, dm1, r31); s > m3 {
				m3 = s
			}
		}

		for ; dj < nD; dj++ {
			d := dCodes[dj*stride : dj*stride+dim]
			dm := dMeta[dj]
			a0 := archsimd.BroadcastInt32x8(0)
			a1 := archsimd.BroadcastInt32x8(0)
			a2 := archsimd.BroadcastInt32x8(0)
			a3 := archsimd.BroadcastInt32x8(0)
			k := 0
			for ; k+16 <= dim; k += 16 {
				vd := archsimd.LoadUint8x16(d[k : k+16]).BitsToInt8().ExtendToInt16()
				a0 = a0.Add(archsimd.LoadUint8x16(q0[k : k+16]).BitsToInt8().ExtendToInt16().DotProductPairs(vd))
				a1 = a1.Add(archsimd.LoadUint8x16(q1[k : k+16]).BitsToInt8().ExtendToInt16().DotProductPairs(vd))
				a2 = a2.Add(archsimd.LoadUint8x16(q2[k : k+16]).BitsToInt8().ExtendToInt16().DotProductPairs(vd))
				a3 = a3.Add(archsimd.LoadUint8x16(q3[k : k+16]).BitsToInt8().ExtendToInt16().DotProductPairs(vd))
			}
			r0, r1, r2, r3 := sumI32x8(a0), sumI32x8(a1), sumI32x8(a2), sumI32x8(a3)
			for ; k < dim; k++ {
				bv := int32(int8(d[k]))
				r0 += int32(int8(q0[k])) * bv
				r1 += int32(int8(q1[k])) * bv
				r2 += int32(int8(q2[k])) * bv
				r3 += int32(int8(q3[k])) * bv
			}
			if s := reconstructSQ8Dot(dimF, qm0, dm, r0); s > m0 {
				m0 = s
			}
			if s := reconstructSQ8Dot(dimF, qm1, dm, r1); s > m1 {
				m1 = s
			}
			if s := reconstructSQ8Dot(dimF, qm2, dm, r2); s > m2 {
				m2 = s
			}
			if s := reconstructSQ8Dot(dimF, qm3, dm, r3); s > m3 {
				m3 = s
			}
		}
		total += float64(m0) + float64(m1) + float64(m2) + float64(m3)
	}

	for ; qi < nQ; qi++ {
		q := qCodes[qi*stride : qi*stride+dim]
		qm := qMeta[qi]
		best := float32(-math.MaxFloat32)
		for dj := 0; dj < nD; dj++ {
			d := dCodes[dj*stride : dj*stride+dim]
			acc0 := archsimd.BroadcastInt32x8(0)
			acc1 := archsimd.BroadcastInt32x8(0)
			k := 0
			for ; k+32 <= dim; k += 32 {
				va0 := archsimd.LoadUint8x16(q[k : k+16]).BitsToInt8().ExtendToInt16()
				vb0 := archsimd.LoadUint8x16(d[k : k+16]).BitsToInt8().ExtendToInt16()
				va1 := archsimd.LoadUint8x16(q[k+16 : k+32]).BitsToInt8().ExtendToInt16()
				vb1 := archsimd.LoadUint8x16(d[k+16 : k+32]).BitsToInt8().ExtendToInt16()
				acc0 = acc0.Add(va0.DotProductPairs(vb0))
				acc1 = acc1.Add(va1.DotProductPairs(vb1))
			}
			for ; k+16 <= dim; k += 16 {
				va := archsimd.LoadUint8x16(q[k : k+16]).BitsToInt8().ExtendToInt16()
				vb := archsimd.LoadUint8x16(d[k : k+16]).BitsToInt8().ExtendToInt16()
				acc0 = acc0.Add(va.DotProductPairs(vb))
			}
			raw := sumI32x8(acc0.Add(acc1))
			for ; k < dim; k++ {
				raw += int32(int8(q[k])) * int32(int8(d[k]))
			}
			if s := reconstructSQ8Dot(dimF, qm, dMeta[dj], raw); s > best {
				best = s
			}
		}
		total += float64(best)
	}
	return float32(total)
}

func maxSimSQ8AsymStridedAVX2(qF32 []float32, qSum []float32, dCodes []byte, dMeta []SQ8Meta, nQ, nD, dim, qStride, dStride int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	if dim < 16 {
		return maxSimSQ8AsymStridedScalar(qF32, qSum, dCodes, dMeta, nQ, nD, dim, qStride, dStride)
	}
	var total float64
	qi := 0
	for ; qi+4 <= nQ; qi += 4 {
		q0 := qF32[(qi+0)*qStride : (qi+0)*qStride+dim]
		q1 := qF32[(qi+1)*qStride : (qi+1)*qStride+dim]
		q2 := qF32[(qi+2)*qStride : (qi+2)*qStride+dim]
		q3 := qF32[(qi+3)*qStride : (qi+3)*qStride+dim]
		qs0, qs1, qs2, qs3 := qSum[qi], qSum[qi+1], qSum[qi+2], qSum[qi+3]

		m0 := float32(-math.MaxFloat32)
		m1 := float32(-math.MaxFloat32)
		m2 := float32(-math.MaxFloat32)
		m3 := float32(-math.MaxFloat32)

		for dj := 0; dj < nD; dj++ {
			d := dCodes[dj*dStride : dj*dStride+dim]
			dm := dMeta[dj]
			a0 := archsimd.BroadcastFloat32x8(0)
			a1 := archsimd.BroadcastFloat32x8(0)
			a2 := archsimd.BroadcastFloat32x8(0)
			a3 := archsimd.BroadcastFloat32x8(0)
			k := 0
			for ; k+16 <= dim; k += 8 {
				f := archsimd.LoadUint8x16(d[k : k+16]).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32()
				a0 = archsimd.LoadFloat32x8(q0[k:k+8]).MulAdd(f, a0)
				a1 = archsimd.LoadFloat32x8(q1[k:k+8]).MulAdd(f, a1)
				a2 = archsimd.LoadFloat32x8(q2[k:k+8]).MulAdd(f, a2)
				a3 = archsimd.LoadFloat32x8(q3[k:k+8]).MulAdd(f, a3)
			}
			r0, r1, r2, r3 := sumF32x8(a0), sumF32x8(a1), sumF32x8(a2), sumF32x8(a3)
			for ; k < dim; k++ {
				dv := float32(int8(d[k]))
				r0 += q0[k] * dv
				r1 += q1[k] * dv
				r2 += q2[k] * dv
				r3 += q3[k] * dv
			}
			if s := dm.Offset*qs0 + dm.Scale*r0; s > m0 {
				m0 = s
			}
			if s := dm.Offset*qs1 + dm.Scale*r1; s > m1 {
				m1 = s
			}
			if s := dm.Offset*qs2 + dm.Scale*r2; s > m2 {
				m2 = s
			}
			if s := dm.Offset*qs3 + dm.Scale*r3; s > m3 {
				m3 = s
			}
		}
		total += float64(m0) + float64(m1) + float64(m2) + float64(m3)
	}

	for ; qi < nQ; qi++ {
		q := qF32[qi*qStride : qi*qStride+dim]
		qs := qSum[qi]
		best := float32(-math.MaxFloat32)
		for dj := 0; dj < nD; dj++ {
			d := dCodes[dj*dStride : dj*dStride+dim]
			dm := dMeta[dj]
			a0 := archsimd.BroadcastFloat32x8(0)
			k := 0
			for ; k+16 <= dim; k += 8 {
				f := archsimd.LoadUint8x16(d[k : k+16]).BitsToInt8().ExtendLo8ToInt32().ConvertToFloat32()
				a0 = archsimd.LoadFloat32x8(q[k:k+8]).MulAdd(f, a0)
			}
			r := sumF32x8(a0)
			for ; k < dim; k++ {
				r += q[k] * float32(int8(d[k]))
			}
			if s := dm.Offset*qs + dm.Scale*r; s > best {
				best = s
			}
		}
		total += float64(best)
	}
	return float32(total)
}
