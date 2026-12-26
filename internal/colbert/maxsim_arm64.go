//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package colbert

import (
	"math"
	"simd/archsimd"
)

func init() {
	maxSimF32Impl = maxSimF32StridedNEON
	maxSimSQ8Impl = maxSimSQ8StridedNEON
	maxSimSQ8AsymImpl = maxSimSQ8AsymStridedNEON
	maxSim2BitImpl = maxSim2BitStridedNEON
	maxSimBinaryImpl = maxSimBinaryStridedNEON
}

func sumF32x4(v archsimd.Float32x4) float32 {
	return (v.GetElem(0) + v.GetElem(1)) + (v.GetElem(2) + v.GetElem(3))
}

func reduce4F32x4(a, b, c, d archsimd.Float32x4) archsimd.Float32x4 {
	return a.ConcatAddPairs(b).ConcatAddPairs(c.ConcatAddPairs(d))
}

func reduce4I32x4(a, b, c, d archsimd.Int32x4) archsimd.Int32x4 {
	return a.ConcatAddPairs(b).ConcatAddPairs(c.ConcatAddPairs(d))
}

// reduce4DotU16x8 horizontally sums four Uint16x8 vectors into the 4 lanes of a
// Uint32x4 using 3 ADDP.8H instructions (zero VADDV). Safe whenever each input
// vector's 8-lane sum fits in uint16 (<= 65,535).
func reduce4DotU16x8(w0, w1, w2, w3 archsimd.Uint16x8) archsimd.Uint32x4 {
	t := w0.ConcatAddPairs(w1).ConcatAddPairs(w2.ConcatAddPairs(w3))
	return t.ConcatAddPairs(t).ExtendLo4ToUint32()
}

func max4(a, b, c, d float32) float32 {
	if b > a {
		a = b
	}
	if d > c {
		c = d
	}
	if c > a {
		return c
	}
	return a
}

// maxSimF32StridedNEON implements a 4x4 register-blocked NEON FMA MaxSim kernel:
// 16 Float32x4 accumulators live simultaneously in ARM64's 32 NEON registers
// with zero spills, halving memory loads relative to untiled dot products.
func maxSimF32StridedNEON(qTokens, dTokens []float32, nQ, nD, dim, stride int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	if dim < 4 {
		return maxSimF32StridedScalar(qTokens, dTokens, nQ, nD, dim, stride)
	}

	var total float64
	qi := 0
	for ; qi+4 <= nQ; qi += 4 {
		q0 := qTokens[(qi+0)*stride : (qi+0)*stride+dim][:dim]
		q1 := qTokens[(qi+1)*stride : (qi+1)*stride+dim][:dim]
		q2 := qTokens[(qi+2)*stride : (qi+2)*stride+dim][:dim]
		q3 := qTokens[(qi+3)*stride : (qi+3)*stride+dim][:dim]

		m0 := float32(-math.MaxFloat32)
		m1 := float32(-math.MaxFloat32)
		m2 := float32(-math.MaxFloat32)
		m3 := float32(-math.MaxFloat32)

		dj := 0
		for ; dj+4 <= nD; dj += 4 {
			d0 := dTokens[(dj+0)*stride : (dj+0)*stride+dim][:dim]
			d1 := dTokens[(dj+1)*stride : (dj+1)*stride+dim][:dim]
			d2 := dTokens[(dj+2)*stride : (dj+2)*stride+dim][:dim]
			d3 := dTokens[(dj+3)*stride : (dj+3)*stride+dim][:dim]

			c00 := archsimd.BroadcastFloat32x4(0)
			c01 := archsimd.BroadcastFloat32x4(0)
			c02 := archsimd.BroadcastFloat32x4(0)
			c03 := archsimd.BroadcastFloat32x4(0)
			c10 := archsimd.BroadcastFloat32x4(0)
			c11 := archsimd.BroadcastFloat32x4(0)
			c12 := archsimd.BroadcastFloat32x4(0)
			c13 := archsimd.BroadcastFloat32x4(0)
			c20 := archsimd.BroadcastFloat32x4(0)
			c21 := archsimd.BroadcastFloat32x4(0)
			c22 := archsimd.BroadcastFloat32x4(0)
			c23 := archsimd.BroadcastFloat32x4(0)
			c30 := archsimd.BroadcastFloat32x4(0)
			c31 := archsimd.BroadcastFloat32x4(0)
			c32 := archsimd.BroadcastFloat32x4(0)
			c33 := archsimd.BroadcastFloat32x4(0)

			k := 0
			for ; k+4 <= dim; k += 4 {
				vq0 := archsimd.LoadFloat32x4Array((*[4]float32)(q0[k : k+4]))
				vq1 := archsimd.LoadFloat32x4Array((*[4]float32)(q1[k : k+4]))
				vq2 := archsimd.LoadFloat32x4Array((*[4]float32)(q2[k : k+4]))
				vq3 := archsimd.LoadFloat32x4Array((*[4]float32)(q3[k : k+4]))

				vd0 := archsimd.LoadFloat32x4Array((*[4]float32)(d0[k : k+4]))
				c00 = vq0.MulAdd(vd0, c00)
				c10 = vq1.MulAdd(vd0, c10)
				c20 = vq2.MulAdd(vd0, c20)
				c30 = vq3.MulAdd(vd0, c30)

				vd1 := archsimd.LoadFloat32x4Array((*[4]float32)(d1[k : k+4]))
				c01 = vq0.MulAdd(vd1, c01)
				c11 = vq1.MulAdd(vd1, c11)
				c21 = vq2.MulAdd(vd1, c21)
				c31 = vq3.MulAdd(vd1, c31)

				vd2 := archsimd.LoadFloat32x4Array((*[4]float32)(d2[k : k+4]))
				c02 = vq0.MulAdd(vd2, c02)
				c12 = vq1.MulAdd(vd2, c12)
				c22 = vq2.MulAdd(vd2, c22)
				c32 = vq3.MulAdd(vd2, c32)

				vd3 := archsimd.LoadFloat32x4Array((*[4]float32)(d3[k : k+4]))
				c03 = vq0.MulAdd(vd3, c03)
				c13 = vq1.MulAdd(vd3, c13)
				c23 = vq2.MulAdd(vd3, c23)
				c33 = vq3.MulAdd(vd3, c33)
			}

			if k == dim {
				if x := reduce4F32x4(c00, c01, c02, c03).ReduceMax(); x > m0 {
					m0 = x
				}
				if x := reduce4F32x4(c10, c11, c12, c13).ReduceMax(); x > m1 {
					m1 = x
				}
				if x := reduce4F32x4(c20, c21, c22, c23).ReduceMax(); x > m2 {
					m2 = x
				}
				if x := reduce4F32x4(c30, c31, c32, c33).ReduceMax(); x > m3 {
					m3 = x
				}
				continue
			}

			s00, s01, s02, s03 := sumF32x4(c00), sumF32x4(c01), sumF32x4(c02), sumF32x4(c03)
			s10, s11, s12, s13 := sumF32x4(c10), sumF32x4(c11), sumF32x4(c12), sumF32x4(c13)
			s20, s21, s22, s23 := sumF32x4(c20), sumF32x4(c21), sumF32x4(c22), sumF32x4(c23)
			s30, s31, s32, s33 := sumF32x4(c30), sumF32x4(c31), sumF32x4(c32), sumF32x4(c33)

			for ; k < dim; k++ {
				a0, a1, a2, a3 := q0[k], q1[k], q2[k], q3[k]
				b0, b1, b2, b3 := d0[k], d1[k], d2[k], d3[k]
				s00 += a0 * b0
				s01 += a0 * b1
				s02 += a0 * b2
				s03 += a0 * b3
				s10 += a1 * b0
				s11 += a1 * b1
				s12 += a1 * b2
				s13 += a1 * b3
				s20 += a2 * b0
				s21 += a2 * b1
				s22 += a2 * b2
				s23 += a2 * b3
				s30 += a3 * b0
				s31 += a3 * b1
				s32 += a3 * b2
				s33 += a3 * b3
			}

			if x := max4(s00, s01, s02, s03); x > m0 {
				m0 = x
			}
			if x := max4(s10, s11, s12, s13); x > m1 {
				m1 = x
			}
			if x := max4(s20, s21, s22, s23); x > m2 {
				m2 = x
			}
			if x := max4(s30, s31, s32, s33); x > m3 {
				m3 = x
			}
		}

		// Remaining doc tokens (< 4) with 4x1 NEON kernel.
		for ; dj < nD; dj++ {
			d := dTokens[dj*stride : dj*stride+dim][:dim]
			a0 := archsimd.BroadcastFloat32x4(0)
			a1 := archsimd.BroadcastFloat32x4(0)
			a2 := archsimd.BroadcastFloat32x4(0)
			a3 := archsimd.BroadcastFloat32x4(0)
			k := 0
			for ; k+4 <= dim; k += 4 {
				vd := archsimd.LoadFloat32x4Array((*[4]float32)(d[k : k+4]))
				a0 = archsimd.LoadFloat32x4Array((*[4]float32)(q0[k:k+4])).MulAdd(vd, a0)
				a1 = archsimd.LoadFloat32x4Array((*[4]float32)(q1[k:k+4])).MulAdd(vd, a1)
				a2 = archsimd.LoadFloat32x4Array((*[4]float32)(q2[k:k+4])).MulAdd(vd, a2)
				a3 = archsimd.LoadFloat32x4Array((*[4]float32)(q3[k:k+4])).MulAdd(vd, a3)
			}
			if k == dim {
				var s [4]float32
				reduce4F32x4(a0, a1, a2, a3).StoreArray(&s)
				if s[0] > m0 {
					m0 = s[0]
				}
				if s[1] > m1 {
					m1 = s[1]
				}
				if s[2] > m2 {
					m2 = s[2]
				}
				if s[3] > m3 {
					m3 = s[3]
				}
				continue
			}
			s0, s1, s2, s3 := sumF32x4(a0), sumF32x4(a1), sumF32x4(a2), sumF32x4(a3)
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

	// Remaining query tokens (< 4) with 1x4 NEON kernel.
	for ; qi < nQ; qi++ {
		q := qTokens[qi*stride : qi*stride+dim][:dim]
		best := float32(-math.MaxFloat32)
		dj := 0
		for ; dj+4 <= nD; dj += 4 {
			d0 := dTokens[(dj+0)*stride : (dj+0)*stride+dim][:dim]
			d1 := dTokens[(dj+1)*stride : (dj+1)*stride+dim][:dim]
			d2 := dTokens[(dj+2)*stride : (dj+2)*stride+dim][:dim]
			d3 := dTokens[(dj+3)*stride : (dj+3)*stride+dim][:dim]
			a0 := archsimd.BroadcastFloat32x4(0)
			a1 := archsimd.BroadcastFloat32x4(0)
			a2 := archsimd.BroadcastFloat32x4(0)
			a3 := archsimd.BroadcastFloat32x4(0)
			k := 0
			for ; k+4 <= dim; k += 4 {
				vq := archsimd.LoadFloat32x4Array((*[4]float32)(q[k : k+4]))
				a0 = vq.MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(d0[k:k+4])), a0)
				a1 = vq.MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(d1[k:k+4])), a1)
				a2 = vq.MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(d2[k:k+4])), a2)
				a3 = vq.MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(d3[k:k+4])), a3)
			}
			if k == dim {
				if x := reduce4F32x4(a0, a1, a2, a3).ReduceMax(); x > best {
					best = x
				}
				continue
			}
			s0, s1, s2, s3 := sumF32x4(a0), sumF32x4(a1), sumF32x4(a2), sumF32x4(a3)
			for ; k < dim; k++ {
				qv := q[k]
				s0 += qv * d0[k]
				s1 += qv * d1[k]
				s2 += qv * d2[k]
				s3 += qv * d3[k]
			}
			if x := max4(s0, s1, s2, s3); x > best {
				best = x
			}
		}
		for ; dj < nD; dj++ {
			d := dTokens[dj*stride : dj*stride+dim][:dim]
			a0 := archsimd.BroadcastFloat32x4(0)
			k := 0
			for ; k+4 <= dim; k += 4 {
				a0 = archsimd.LoadFloat32x4Array((*[4]float32)(q[k:k+4])).MulAdd(archsimd.LoadFloat32x4Array((*[4]float32)(d[k:k+4])), a0)
			}
			s := sumF32x4(a0)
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

// sq8AccumPair adds the exact int32 dot product of 16 signed int8 bytes (va, vaHi)
// and (vb, vbHi) into acc using SMULL + ADD + SXTL + ADD.
func sq8AccumPair(va, vaHi, vb, vbHi archsimd.Int8x16, acc archsimd.Int32x4) archsimd.Int32x4 {
	s := va.MulWidenLo(vb).Add(vaHi.MulWidenLo(vbHi))
	return acc.Add(s.ExtendLo4ToInt32()).Add(s.HiToLo().ExtendLo4ToInt32())
}

// maxSimSQ8StridedNEON computes 4x2 register-blocked int8xint8 MaxSim on ARM64 NEON.
// 8 Int32x4 accumulators + 8 query registers + 2 doc registers = 18/32 NEON registers,
// eliminating stack spills while hoisting HiToLo and qMeta constants across the 4x2 tile.
func maxSimSQ8StridedNEON(qCodes []byte, qMeta []SQ8Meta, dCodes []byte, dMeta []SQ8Meta, nQ, nD, dim, stride int) float32 {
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
		q0 := qCodes[(qi+0)*stride : (qi+0)*stride+dim][:dim]
		q1 := qCodes[(qi+1)*stride : (qi+1)*stride+dim][:dim]
		q2 := qCodes[(qi+2)*stride : (qi+2)*stride+dim][:dim]
		q3 := qCodes[(qi+3)*stride : (qi+3)*stride+dim][:dim]
		qm0, qm1, qm2, qm3 := qMeta[qi], qMeta[qi+1], qMeta[qi+2], qMeta[qi+3]
		qo0, qo1, qo2, qo3 := dimF*qm0.Offset, dimF*qm1.Offset, dimF*qm2.Offset, dimF*qm3.Offset

		m0 := float32(-math.MaxFloat32)
		m1 := float32(-math.MaxFloat32)
		m2 := float32(-math.MaxFloat32)
		m3 := float32(-math.MaxFloat32)

		dj := 0
		for ; dj+4 <= nD; dj += 4 {
			d0 := dCodes[(dj+0)*stride : (dj+0)*stride+dim][:dim]
			d1 := dCodes[(dj+1)*stride : (dj+1)*stride+dim][:dim]
			d2 := dCodes[(dj+2)*stride : (dj+2)*stride+dim][:dim]
			d3 := dCodes[(dj+3)*stride : (dj+3)*stride+dim][:dim]
			dm0, dm1, dm2, dm3 := dMeta[dj], dMeta[dj+1], dMeta[dj+2], dMeta[dj+3]

			c00 := archsimd.BroadcastInt32x4(0)
			c01 := archsimd.BroadcastInt32x4(0)
			c02 := archsimd.BroadcastInt32x4(0)
			c03 := archsimd.BroadcastInt32x4(0)
			c10 := archsimd.BroadcastInt32x4(0)
			c11 := archsimd.BroadcastInt32x4(0)
			c12 := archsimd.BroadcastInt32x4(0)
			c13 := archsimd.BroadcastInt32x4(0)
			c20 := archsimd.BroadcastInt32x4(0)
			c21 := archsimd.BroadcastInt32x4(0)
			c22 := archsimd.BroadcastInt32x4(0)
			c23 := archsimd.BroadcastInt32x4(0)
			c30 := archsimd.BroadcastInt32x4(0)
			c31 := archsimd.BroadcastInt32x4(0)
			c32 := archsimd.BroadcastInt32x4(0)
			c33 := archsimd.BroadcastInt32x4(0)

			k := 0
			for ; k+16 <= dim; k += 16 {
				vq0 := archsimd.LoadUint8x16Array((*[16]uint8)(q0[k : k+16])).BitsToInt8()
				vq0H := vq0.HiToLo()
				vq1 := archsimd.LoadUint8x16Array((*[16]uint8)(q1[k : k+16])).BitsToInt8()
				vq1H := vq1.HiToLo()
				vq2 := archsimd.LoadUint8x16Array((*[16]uint8)(q2[k : k+16])).BitsToInt8()
				vq2H := vq2.HiToLo()
				vq3 := archsimd.LoadUint8x16Array((*[16]uint8)(q3[k : k+16])).BitsToInt8()
				vq3H := vq3.HiToLo()

				vd := archsimd.LoadUint8x16Array((*[16]uint8)(d0[k : k+16])).BitsToInt8()
				vdH := vd.HiToLo()
				c00 = sq8AccumPair(vq0, vq0H, vd, vdH, c00)
				c10 = sq8AccumPair(vq1, vq1H, vd, vdH, c10)
				c20 = sq8AccumPair(vq2, vq2H, vd, vdH, c20)
				c30 = sq8AccumPair(vq3, vq3H, vd, vdH, c30)

				vd = archsimd.LoadUint8x16Array((*[16]uint8)(d1[k : k+16])).BitsToInt8()
				vdH = vd.HiToLo()
				c01 = sq8AccumPair(vq0, vq0H, vd, vdH, c01)
				c11 = sq8AccumPair(vq1, vq1H, vd, vdH, c11)
				c21 = sq8AccumPair(vq2, vq2H, vd, vdH, c21)
				c31 = sq8AccumPair(vq3, vq3H, vd, vdH, c31)

				vd = archsimd.LoadUint8x16Array((*[16]uint8)(d2[k : k+16])).BitsToInt8()
				vdH = vd.HiToLo()
				c02 = sq8AccumPair(vq0, vq0H, vd, vdH, c02)
				c12 = sq8AccumPair(vq1, vq1H, vd, vdH, c12)
				c22 = sq8AccumPair(vq2, vq2H, vd, vdH, c22)
				c32 = sq8AccumPair(vq3, vq3H, vd, vdH, c32)

				vd = archsimd.LoadUint8x16Array((*[16]uint8)(d3[k : k+16])).BitsToInt8()
				vdH = vd.HiToLo()
				c03 = sq8AccumPair(vq0, vq0H, vd, vdH, c03)
				c13 = sq8AccumPair(vq1, vq1H, vd, vdH, c13)
				c23 = sq8AccumPair(vq2, vq2H, vd, vdH, c23)
				c33 = sq8AccumPair(vq3, vq3H, vd, vdH, c33)
			}

			r0 := reduce4I32x4(c00, c01, c02, c03)
			r1 := reduce4I32x4(c10, c11, c12, c13)
			r2 := reduce4I32x4(c20, c21, c22, c23)
			r3 := reduce4I32x4(c30, c31, c32, c33)

			if k < dim {
				var t0, t1, t2, t3 [4]int32
				r0.StoreArray(&t0)
				r1.StoreArray(&t1)
				r2.StoreArray(&t2)
				r3.StoreArray(&t3)
				for ; k < dim; k++ {
					a0, a1, a2, a3 := int32(int8(q0[k])), int32(int8(q1[k])), int32(int8(q2[k])), int32(int8(q3[k]))
					b0, b1, b2, b3 := int32(int8(d0[k])), int32(int8(d1[k])), int32(int8(d2[k])), int32(int8(d3[k]))
					t0[0] += a0 * b0
					t0[1] += a0 * b1
					t0[2] += a0 * b2
					t0[3] += a0 * b3
					t1[0] += a1 * b0
					t1[1] += a1 * b1
					t1[2] += a1 * b2
					t1[3] += a1 * b3
					t2[0] += a2 * b0
					t2[1] += a2 * b1
					t2[2] += a2 * b2
					t2[3] += a2 * b3
					t3[0] += a3 * b0
					t3[1] += a3 * b1
					t3[2] += a3 * b2
					t3[3] += a3 * b3
				}
				r0 = archsimd.LoadInt32x4Array(&t0)
				r1 = archsimd.LoadInt32x4Array(&t1)
				r2 = archsimd.LoadInt32x4Array(&t2)
				r3 = archsimd.LoadInt32x4Array(&t3)
			}

			dmOff := archsimd.LoadFloat32x4Array(&[4]float32{dm0.Offset, dm1.Offset, dm2.Offset, dm3.Offset})
			dmScale := archsimd.LoadFloat32x4Array(&[4]float32{dm0.Scale, dm1.Scale, dm2.Scale, dm3.Scale})
			dmSum := archsimd.LoadFloat32x4Array(&[4]float32{dm0.SumR, dm1.SumR, dm2.SumR, dm3.SumR})

			s0 := archsimd.BroadcastFloat32x4(qo0).MulAdd(dmOff,
				archsimd.BroadcastFloat32x4(qm0.Offset).MulAdd(dmSum,
					dmOff.MulAdd(archsimd.BroadcastFloat32x4(qm0.SumR),
						dmScale.Mul(archsimd.BroadcastFloat32x4(qm0.Scale)).Mul(r0.ConvertToFloat32()))))
			if x := s0.ReduceMax(); x > m0 {
				m0 = x
			}
			s1 := archsimd.BroadcastFloat32x4(qo1).MulAdd(dmOff,
				archsimd.BroadcastFloat32x4(qm1.Offset).MulAdd(dmSum,
					dmOff.MulAdd(archsimd.BroadcastFloat32x4(qm1.SumR),
						dmScale.Mul(archsimd.BroadcastFloat32x4(qm1.Scale)).Mul(r1.ConvertToFloat32()))))
			if x := s1.ReduceMax(); x > m1 {
				m1 = x
			}
			s2 := archsimd.BroadcastFloat32x4(qo2).MulAdd(dmOff,
				archsimd.BroadcastFloat32x4(qm2.Offset).MulAdd(dmSum,
					dmOff.MulAdd(archsimd.BroadcastFloat32x4(qm2.SumR),
						dmScale.Mul(archsimd.BroadcastFloat32x4(qm2.Scale)).Mul(r2.ConvertToFloat32()))))
			if x := s2.ReduceMax(); x > m2 {
				m2 = x
			}
			s3 := archsimd.BroadcastFloat32x4(qo3).MulAdd(dmOff,
				archsimd.BroadcastFloat32x4(qm3.Offset).MulAdd(dmSum,
					dmOff.MulAdd(archsimd.BroadcastFloat32x4(qm3.SumR),
						dmScale.Mul(archsimd.BroadcastFloat32x4(qm3.Scale)).Mul(r3.ConvertToFloat32()))))
			if x := s3.ReduceMax(); x > m3 {
				m3 = x
			}
		}

		// Remaining doc tokens (< 4).
		for ; dj < nD; dj++ {
			d := dCodes[dj*stride : dj*stride+dim][:dim]
			dm := dMeta[dj]
			a0 := archsimd.BroadcastInt32x4(0)
			a1 := archsimd.BroadcastInt32x4(0)
			a2 := archsimd.BroadcastInt32x4(0)
			a3 := archsimd.BroadcastInt32x4(0)
			k := 0
			for ; k+16 <= dim; k += 16 {
				vd := archsimd.LoadUint8x16Array((*[16]uint8)(d[k : k+16])).BitsToInt8()
				vdH := vd.HiToLo()
				vq0 := archsimd.LoadUint8x16Array((*[16]uint8)(q0[k : k+16])).BitsToInt8()
				vq1 := archsimd.LoadUint8x16Array((*[16]uint8)(q1[k : k+16])).BitsToInt8()
				vq2 := archsimd.LoadUint8x16Array((*[16]uint8)(q2[k : k+16])).BitsToInt8()
				vq3 := archsimd.LoadUint8x16Array((*[16]uint8)(q3[k : k+16])).BitsToInt8()
				a0 = sq8AccumPair(vq0, vq0.HiToLo(), vd, vdH, a0)
				a1 = sq8AccumPair(vq1, vq1.HiToLo(), vd, vdH, a1)
				a2 = sq8AccumPair(vq2, vq2.HiToLo(), vd, vdH, a2)
				a3 = sq8AccumPair(vq3, vq3.HiToLo(), vd, vdH, a3)
			}
			r0, r1, r2, r3 := a0.ReduceSum(), a1.ReduceSum(), a2.ReduceSum(), a3.ReduceSum()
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

	// Remaining query tokens (< 4).
	for ; qi < nQ; qi++ {
		q := qCodes[qi*stride : qi*stride+dim][:dim]
		qm := qMeta[qi]
		best := float32(-math.MaxFloat32)
		for dj := 0; dj < nD; dj++ {
			d := dCodes[dj*stride : dj*stride+dim][:dim]
			acc := archsimd.BroadcastInt32x4(0)
			k := 0
			for ; k+16 <= dim; k += 16 {
				vq := archsimd.LoadUint8x16Array((*[16]uint8)(q[k : k+16])).BitsToInt8()
				vd := archsimd.LoadUint8x16Array((*[16]uint8)(d[k : k+16])).BitsToInt8()
				acc = sq8AccumPair(vq, vq.HiToLo(), vd, vd.HiToLo(), acc)
			}
			raw := acc.ReduceSum()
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

// maxSimSQ8AsymStridedNEON evaluates exact float32 query tokens against SQ8 doc
// codes using 4x1 register-blocked NEON conversion + FMA.
func maxSimSQ8AsymStridedNEON(qF32 []float32, qSum []float32, dCodes []byte, dMeta []SQ8Meta, nQ, nD, dim, qStride, dStride int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	if dim < 16 {
		return maxSimSQ8AsymStridedScalar(qF32, qSum, dCodes, dMeta, nQ, nD, dim, qStride, dStride)
	}
	var total float64
	qi := 0
	for ; qi+4 <= nQ; qi += 4 {
		q0 := qF32[(qi+0)*qStride : (qi+0)*qStride+dim][:dim]
		q1 := qF32[(qi+1)*qStride : (qi+1)*qStride+dim][:dim]
		q2 := qF32[(qi+2)*qStride : (qi+2)*qStride+dim][:dim]
		q3 := qF32[(qi+3)*qStride : (qi+3)*qStride+dim][:dim]
		qs0, qs1, qs2, qs3 := qSum[qi], qSum[qi+1], qSum[qi+2], qSum[qi+3]

		m0 := float32(-math.MaxFloat32)
		m1 := float32(-math.MaxFloat32)
		m2 := float32(-math.MaxFloat32)
		m3 := float32(-math.MaxFloat32)

		for dj := 0; dj < nD; dj++ {
			d := dCodes[dj*dStride : dj*dStride+dim][:dim]
			dm := dMeta[dj]

			a0 := archsimd.BroadcastFloat32x4(0)
			a1 := archsimd.BroadcastFloat32x4(0)
			a2 := archsimd.BroadcastFloat32x4(0)
			a3 := archsimd.BroadcastFloat32x4(0)
			k := 0
			for ; k+16 <= dim; k += 16 {
				pq0 := (*[16]float32)(q0[k : k+16])
				pq1 := (*[16]float32)(q1[k : k+16])
				pq2 := (*[16]float32)(q2[k : k+16])
				pq3 := (*[16]float32)(q3[k : k+16])
				vb := archsimd.LoadUint8x16Array((*[16]uint8)(d[k : k+16])).BitsToInt8()
				lo16 := vb.ExtendLo8ToInt16()
				hi16 := vb.HiToLo().ExtendLo8ToInt16()
				f0 := lo16.ExtendLo4ToInt32().ConvertToFloat32()
				f1 := lo16.HiToLo().ExtendLo4ToInt32().ConvertToFloat32()
				f2 := hi16.ExtendLo4ToInt32().ConvertToFloat32()
				f3 := hi16.HiToLo().ExtendLo4ToInt32().ConvertToFloat32()

				a0 = archsimd.LoadFloat32x4Array((*[4]float32)(pq0[0:4])).MulAdd(f0, a0)
				a0 = archsimd.LoadFloat32x4Array((*[4]float32)(pq0[4:8])).MulAdd(f1, a0)
				a0 = archsimd.LoadFloat32x4Array((*[4]float32)(pq0[8:12])).MulAdd(f2, a0)
				a0 = archsimd.LoadFloat32x4Array((*[4]float32)(pq0[12:16])).MulAdd(f3, a0)

				a1 = archsimd.LoadFloat32x4Array((*[4]float32)(pq1[0:4])).MulAdd(f0, a1)
				a1 = archsimd.LoadFloat32x4Array((*[4]float32)(pq1[4:8])).MulAdd(f1, a1)
				a1 = archsimd.LoadFloat32x4Array((*[4]float32)(pq1[8:12])).MulAdd(f2, a1)
				a1 = archsimd.LoadFloat32x4Array((*[4]float32)(pq1[12:16])).MulAdd(f3, a1)

				a2 = archsimd.LoadFloat32x4Array((*[4]float32)(pq2[0:4])).MulAdd(f0, a2)
				a2 = archsimd.LoadFloat32x4Array((*[4]float32)(pq2[4:8])).MulAdd(f1, a2)
				a2 = archsimd.LoadFloat32x4Array((*[4]float32)(pq2[8:12])).MulAdd(f2, a2)
				a2 = archsimd.LoadFloat32x4Array((*[4]float32)(pq2[12:16])).MulAdd(f3, a2)

				a3 = archsimd.LoadFloat32x4Array((*[4]float32)(pq3[0:4])).MulAdd(f0, a3)
				a3 = archsimd.LoadFloat32x4Array((*[4]float32)(pq3[4:8])).MulAdd(f1, a3)
				a3 = archsimd.LoadFloat32x4Array((*[4]float32)(pq3[8:12])).MulAdd(f2, a3)
				a3 = archsimd.LoadFloat32x4Array((*[4]float32)(pq3[12:16])).MulAdd(f3, a3)
			}
			r0, r1, r2, r3 := sumF32x4(a0), sumF32x4(a1), sumF32x4(a2), sumF32x4(a3)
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
		q := qF32[qi*qStride : qi*qStride+dim][:dim]
		qs := qSum[qi]
		best := float32(-math.MaxFloat32)
		for dj := 0; dj < nD; dj++ {
			d := dCodes[dj*dStride : dj*dStride+dim][:dim]
			dm := dMeta[dj]
			a0 := archsimd.BroadcastFloat32x4(0)
			a1 := archsimd.BroadcastFloat32x4(0)
			a2 := archsimd.BroadcastFloat32x4(0)
			a3 := archsimd.BroadcastFloat32x4(0)
			k := 0
			for ; k+16 <= dim; k += 16 {
				pq := (*[16]float32)(q[k : k+16])
				vb := archsimd.LoadUint8x16Array((*[16]uint8)(d[k : k+16])).BitsToInt8()
				lo16 := vb.ExtendLo8ToInt16()
				hi16 := vb.HiToLo().ExtendLo8ToInt16()
				a0 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[0:4])).MulAdd(lo16.ExtendLo4ToInt32().ConvertToFloat32(), a0)
				a1 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[4:8])).MulAdd(lo16.HiToLo().ExtendLo4ToInt32().ConvertToFloat32(), a1)
				a2 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[8:12])).MulAdd(hi16.ExtendLo4ToInt32().ConvertToFloat32(), a2)
				a3 = archsimd.LoadFloat32x4Array((*[4]float32)(pq[12:16])).MulAdd(hi16.HiToLo().ExtendLo4ToInt32().ConvertToFloat32(), a3)
			}
			r := sumF32x4(a0.Add(a1).Add(a2.Add(a3)))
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

func sumUint8x16Pop(v archsimd.Uint8x16) int {
	s16 := v.ExtendLo8ToUint16().Add(v.HiToLo().ExtendLo8ToUint16())
	return int(s16.ReduceSum())
}

// popXorNEON computes popcount(a ^ b) for 16-byte-aligned bitplanes using NEON
// EOR + CNT with zero inner widening up to 31*16 = 496 bytes (3968 dims).
func popXorNEON(a, b []byte) int {
	n := len(a)
	total := 0
	i := 0
	for i+16 <= n {
		end := i + 31*16
		if end > n {
			end = n
		}
		acc := archsimd.BroadcastUint8x16(0)
		for ; i+16 <= end; i += 16 {
			va := archsimd.LoadUint8x16Array((*[16]uint8)(a[i : i+16]))
			vb := archsimd.LoadUint8x16Array((*[16]uint8)(b[i : i+16]))
			acc = acc.Add(va.Xor(vb).OnesCount())
		}
		total += sumUint8x16Pop(acc)
	}
	return total
}

// dot2BitNEON computes the exact 2-bit integer dot product
// 4*pop(qHi&dHi) + 2*(pop(qHi&dLo)+pop(qLo&dHi)) + pop(qLo&dLo) in ONE fused
// streaming pass (loading each bitplane byte once) with zero inner widening up
// to 31*16 = 496 bytes (3968 dims).
func dot2BitNEON(qHi, qLo, dHi, dLo []byte) int {
	n := len(qHi)
	var hh, hl, lh, ll int
	i := 0
	for i+16 <= n {
		end := i + 31*16
		if end > n {
			end = n
		}
		accHH := archsimd.BroadcastUint8x16(0)
		accHL := archsimd.BroadcastUint8x16(0)
		accLH := archsimd.BroadcastUint8x16(0)
		accLL := archsimd.BroadcastUint8x16(0)
		for ; i+16 <= end; i += 16 {
			vqh := archsimd.LoadUint8x16Array((*[16]uint8)(qHi[i : i+16]))
			vql := archsimd.LoadUint8x16Array((*[16]uint8)(qLo[i : i+16]))
			vdh := archsimd.LoadUint8x16Array((*[16]uint8)(dHi[i : i+16]))
			vdl := archsimd.LoadUint8x16Array((*[16]uint8)(dLo[i : i+16]))
			accHH = accHH.Add(vqh.And(vdh).OnesCount())
			accHL = accHL.Add(vqh.And(vdl).OnesCount())
			accLH = accLH.Add(vql.And(vdh).OnesCount())
			accLL = accLL.Add(vql.And(vdl).OnesCount())
		}
		hh += sumUint8x16Pop(accHH)
		hl += sumUint8x16Pop(accHL)
		lh += sumUint8x16Pop(accLH)
		ll += sumUint8x16Pop(accLL)
	}
	return (hh << 2) + ((hl + lh) << 1) + ll
}

// dot2Bit16Vec computes the per-byte weighted 2-bit dot product vector for a
// 16-byte (128-dim) bitplane pair and widens it to Uint16x8 without reducing.
// Each byte lane is bounded by 4*8 + 2*16 + 8 = 72 <= 255.
func dot2Bit16Vec(qH, qL, dH, dL archsimd.Uint8x16) archsimd.Uint16x8 {
	hh := qH.And(dH).OnesCount()
	hl := qH.And(dL).OnesCount()
	lh := qL.And(dH).OnesCount()
	ll := qL.And(dL).OnesCount()
	w := hh.ShiftAllLeft(2).Add(hl.Add(lh).ShiftAllLeft(1)).Add(ll)
	return w.ExtendLo8ToUint16().Add(w.HiToLo().ExtendLo8ToUint16())
}

// dot2Bit16NEON computes 4*pop(qH&dH) + 2*(pop(qH&dL)+pop(qL&dH)) + pop(qL&dL)
// for a 16-byte (128-dim) bitplane pair using ONE horizontal widening reduction.
func dot2Bit16NEON(qH, qL, dH, dL archsimd.Uint8x16) int {
	return int(dot2Bit16Vec(qH, qL, dH, dL).ReduceSum())
}

// dot2BitWeightU16 widens and weights (4*hh + 2*mid + ll) into a Uint16x8
// vector without reducing. Overflow-free for planeBytes <= 240:
// max lane = 4*240 + 2*480 + 240 = 2160; sum of 8 lanes <= 17,280 <= 65,535.
func dot2BitWeightU16(hh, mid, ll archsimd.Uint8x16) archsimd.Uint16x8 {
	hh16 := hh.ExtendLo8ToUint16().Add(hh.HiToLo().ExtendLo8ToUint16())
	mid16 := mid.ExtendLo8ToUint16().Add(mid.HiToLo().ExtendLo8ToUint16())
	ll16 := ll.ExtendLo8ToUint16().Add(ll.HiToLo().ExtendLo8ToUint16())
	return hh16.ShiftAllLeft(2).Add(mid16.ShiftAllLeft(1)).Add(ll16)
}

// maxSim2BitStridedNEON computes 4x1 register-blocked 2-bit bitplane MaxSim via
// fused NEON AND + CNT with single-reduction byte/u16 weighting.
func maxSim2BitStridedNEON(qPlanes []byte, qMeta []Q2Meta, dPlanes []byte, dMeta []Q2Meta, nQ, nD, dim, planeBytes int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	dimF := float32(dim)
	tokBytes := 2 * planeBytes
	var total float64

	if planeBytes == 16 {
		// 4x1 register-resident 128-dim NEON kernel: 8 query regs + 2 doc regs,
		// 1 reduction per (qi, dj) pair (4x fewer VADDV than baseline).
		qi := 0
		for ; qi+4 <= nQ; qi += 4 {
			qb0, qb1, qb2, qb3 := (qi+0)*32, (qi+1)*32, (qi+2)*32, (qi+3)*32
			q0H := archsimd.LoadUint8x16(qPlanes[qb0 : qb0+16])
			q0L := archsimd.LoadUint8x16(qPlanes[qb0+16 : qb0+32])
			q1H := archsimd.LoadUint8x16(qPlanes[qb1 : qb1+16])
			q1L := archsimd.LoadUint8x16(qPlanes[qb1+16 : qb1+32])
			q2H := archsimd.LoadUint8x16(qPlanes[qb2 : qb2+16])
			q2L := archsimd.LoadUint8x16(qPlanes[qb2+16 : qb2+32])
			q3H := archsimd.LoadUint8x16(qPlanes[qb3 : qb3+16])
			q3L := archsimd.LoadUint8x16(qPlanes[qb3+16 : qb3+32])
			qm0, qm1, qm2, qm3 := qMeta[qi], qMeta[qi+1], qMeta[qi+2], qMeta[qi+3]
			vQOff := archsimd.LoadFloat32x4Array(&[4]float32{dimF * qm0.Offset, dimF * qm1.Offset, dimF * qm2.Offset, dimF * qm3.Offset})
			vQmOff := archsimd.LoadFloat32x4Array(&[4]float32{qm0.Offset, qm1.Offset, qm2.Offset, qm3.Offset})
			vQSum := archsimd.LoadFloat32x4Array(&[4]float32{qm0.Scale * qm0.SumCode, qm1.Scale * qm1.SumCode, qm2.Scale * qm2.SumCode, qm3.Scale * qm3.SumCode})
			vQmScale := archsimd.LoadFloat32x4Array(&[4]float32{qm0.Scale, qm1.Scale, qm2.Scale, qm3.Scale})
			mVec := archsimd.BroadcastFloat32x4(-math.MaxFloat32)
			for dj := 0; dj < nD; dj++ {
				dBase := dj * 32
				dHi := archsimd.LoadUint8x16(dPlanes[dBase : dBase+16])
				dLo := archsimd.LoadUint8x16(dPlanes[dBase+16 : dBase+32])
				dm := dMeta[dj]
				vDmOff := archsimd.BroadcastFloat32x4(dm.Offset)
				vDmScale := archsimd.BroadcastFloat32x4(dm.Scale)
				vDmSum := archsimd.BroadcastFloat32x4(dm.Scale * dm.SumCode)
				dotF := reduce4DotU16x8(
					dot2Bit16Vec(q0H, q0L, dHi, dLo),
					dot2Bit16Vec(q1H, q1L, dHi, dLo),
					dot2Bit16Vec(q2H, q2L, dHi, dLo),
					dot2Bit16Vec(q3H, q3L, dHi, dLo),
				).ConvertToFloat32()
				s := vQOff.MulAdd(vDmOff, vQmOff.MulAdd(vDmSum, vDmOff.MulAdd(vQSum, vQmScale.Mul(vDmScale).Mul(dotF))))
				mVec = mVec.Max(s)
			}
			total += float64(mVec.GetElem(0)) + float64(mVec.GetElem(1)) + float64(mVec.GetElem(2)) + float64(mVec.GetElem(3))
		}
		for ; qi < nQ; qi++ {
			qBase := qi * 32
			qHi := archsimd.LoadUint8x16(qPlanes[qBase : qBase+16])
			qLo := archsimd.LoadUint8x16(qPlanes[qBase+16 : qBase+32])
			qm := qMeta[qi]
			qOff := dimF * qm.Offset
			qSum := qm.Scale * qm.SumCode
			best := float32(-math.MaxFloat32)
			for dj := 0; dj < nD; dj++ {
				dBase := dj * 32
				dHi := archsimd.LoadUint8x16(dPlanes[dBase : dBase+16])
				dLo := archsimd.LoadUint8x16(dPlanes[dBase+16 : dBase+32])
				dm := dMeta[dj]
				if s := qOff*dm.Offset + qm.Offset*(dm.Scale*dm.SumCode) + dm.Offset*qSum + qm.Scale*dm.Scale*float32(dot2Bit16NEON(qHi, qLo, dHi, dLo)); s > best {
					best = s
				}
			}
			total += float64(best)
		}
		return float32(total)
	}

	// 4x1 tiled single-pass NEON bitplane path for larger dims (e.g. 1024-dim BGE-M3:
	// 128 B/plane). Uses 3 uint8x16 accumulators per query (hh, hl+lh, ll) which are
	// overflow-free for planeBytes <= 15*16 = 240 B (dim <= 1920) with zero inner widening.
	if planeBytes <= 15*16 {
		qi := 0
		for ; qi+4 <= nQ; qi += 4 {
			q0b, q1b, q2b, q3b := (qi+0)*tokBytes, (qi+1)*tokBytes, (qi+2)*tokBytes, (qi+3)*tokBytes
			q0H, q0L := qPlanes[q0b : q0b+planeBytes][:planeBytes], qPlanes[q0b+planeBytes : q0b+tokBytes][:planeBytes]
			q1H, q1L := qPlanes[q1b : q1b+planeBytes][:planeBytes], qPlanes[q1b+planeBytes : q1b+tokBytes][:planeBytes]
			q2H, q2L := qPlanes[q2b : q2b+planeBytes][:planeBytes], qPlanes[q2b+planeBytes : q2b+tokBytes][:planeBytes]
			q3H, q3L := qPlanes[q3b : q3b+planeBytes][:planeBytes], qPlanes[q3b+planeBytes : q3b+tokBytes][:planeBytes]
			qm0, qm1, qm2, qm3 := qMeta[qi], qMeta[qi+1], qMeta[qi+2], qMeta[qi+3]
			vQOff := archsimd.LoadFloat32x4Array(&[4]float32{dimF * qm0.Offset, dimF * qm1.Offset, dimF * qm2.Offset, dimF * qm3.Offset})
			vQmOff := archsimd.LoadFloat32x4Array(&[4]float32{qm0.Offset, qm1.Offset, qm2.Offset, qm3.Offset})
			vQSum := archsimd.LoadFloat32x4Array(&[4]float32{qm0.Scale * qm0.SumCode, qm1.Scale * qm1.SumCode, qm2.Scale * qm2.SumCode, qm3.Scale * qm3.SumCode})
			vQmScale := archsimd.LoadFloat32x4Array(&[4]float32{qm0.Scale, qm1.Scale, qm2.Scale, qm3.Scale})
			mVec := archsimd.BroadcastFloat32x4(-math.MaxFloat32)
			for dj := 0; dj < nD; dj++ {
				dBase := dj * tokBytes
				dH := dPlanes[dBase : dBase+planeBytes][:planeBytes]
				dL := dPlanes[dBase+planeBytes : dBase+tokBytes][:planeBytes]
				dm := dMeta[dj]
				vDmOff := archsimd.BroadcastFloat32x4(dm.Offset)
				vDmScale := archsimd.BroadcastFloat32x4(dm.Scale)
				vDmSum := archsimd.BroadcastFloat32x4(dm.Scale * dm.SumCode)

				var hh0, mid0, ll0 archsimd.Uint8x16
				var hh1, mid1, ll1 archsimd.Uint8x16
				var hh2, mid2, ll2 archsimd.Uint8x16
				var hh3, mid3, ll3 archsimd.Uint8x16

				for i := 0; i+16 <= planeBytes; i += 16 {
					vdh := archsimd.LoadUint8x16Array((*[16]uint8)(dH[i : i+16]))
					vdl := archsimd.LoadUint8x16Array((*[16]uint8)(dL[i : i+16]))

					vqh := archsimd.LoadUint8x16Array((*[16]uint8)(q0H[i : i+16]))
					vql := archsimd.LoadUint8x16Array((*[16]uint8)(q0L[i : i+16]))
					hh0 = hh0.Add(vqh.And(vdh).OnesCount())
					mid0 = mid0.Add(vqh.And(vdl).OnesCount()).Add(vql.And(vdh).OnesCount())
					ll0 = ll0.Add(vql.And(vdl).OnesCount())

					vqh = archsimd.LoadUint8x16Array((*[16]uint8)(q1H[i : i+16]))
					vql = archsimd.LoadUint8x16Array((*[16]uint8)(q1L[i : i+16]))
					hh1 = hh1.Add(vqh.And(vdh).OnesCount())
					mid1 = mid1.Add(vqh.And(vdl).OnesCount()).Add(vql.And(vdh).OnesCount())
					ll1 = ll1.Add(vql.And(vdl).OnesCount())

					vqh = archsimd.LoadUint8x16Array((*[16]uint8)(q2H[i : i+16]))
					vql = archsimd.LoadUint8x16Array((*[16]uint8)(q2L[i : i+16]))
					hh2 = hh2.Add(vqh.And(vdh).OnesCount())
					mid2 = mid2.Add(vqh.And(vdl).OnesCount()).Add(vql.And(vdh).OnesCount())
					ll2 = ll2.Add(vql.And(vdl).OnesCount())

					vqh = archsimd.LoadUint8x16Array((*[16]uint8)(q3H[i : i+16]))
					vql = archsimd.LoadUint8x16Array((*[16]uint8)(q3L[i : i+16]))
					hh3 = hh3.Add(vqh.And(vdh).OnesCount())
					mid3 = mid3.Add(vqh.And(vdl).OnesCount()).Add(vql.And(vdh).OnesCount())
					ll3 = ll3.Add(vql.And(vdl).OnesCount())
				}

				dotF := reduce4DotU16x8(
					dot2BitWeightU16(hh0, mid0, ll0),
					dot2BitWeightU16(hh1, mid1, ll1),
					dot2BitWeightU16(hh2, mid2, ll2),
					dot2BitWeightU16(hh3, mid3, ll3),
				).ConvertToFloat32()
				s := vQOff.MulAdd(vDmOff, vQmOff.MulAdd(vDmSum, vDmOff.MulAdd(vQSum, vQmScale.Mul(vDmScale).Mul(dotF))))
				mVec = mVec.Max(s)
			}
			total += float64(mVec.GetElem(0)) + float64(mVec.GetElem(1)) + float64(mVec.GetElem(2)) + float64(mVec.GetElem(3))
		}
		for ; qi < nQ; qi++ {
			qBase := qi * tokBytes
			qHi := qPlanes[qBase : qBase+planeBytes]
			qLo := qPlanes[qBase+planeBytes : qBase+tokBytes]
			qm := qMeta[qi]
			qOff := dimF * qm.Offset
			qSum := qm.Scale * qm.SumCode
			best := float32(-math.MaxFloat32)
			for dj := 0; dj < nD; dj++ {
				dBase := dj * tokBytes
				intDot := dot2BitNEON(qHi, qLo, dPlanes[dBase:dBase+planeBytes], dPlanes[dBase+planeBytes:dBase+tokBytes])
				dm := dMeta[dj]
				if s := qOff*dm.Offset + qm.Offset*(dm.Scale*dm.SumCode) + dm.Offset*qSum + qm.Scale*dm.Scale*float32(intDot); s > best {
					best = s
				}
			}
			total += float64(best)
		}
		return float32(total)
	}

	// Very large dims (planeBytes > 240 B, dim > 1920): chunked 31*16 loop.
	for qi := 0; qi < nQ; qi++ {
		qBase := qi * tokBytes
		qHi := qPlanes[qBase : qBase+planeBytes]
		qLo := qPlanes[qBase+planeBytes : qBase+tokBytes]
		qm := qMeta[qi]
		qOff := dimF * qm.Offset
		qSum := qm.Scale * qm.SumCode
		best := float32(-math.MaxFloat32)
		for dj := 0; dj < nD; dj++ {
			dBase := dj * tokBytes
			intDot := dot2BitNEON(qHi, qLo, dPlanes[dBase:dBase+planeBytes], dPlanes[dBase+planeBytes:dBase+tokBytes])
			dm := dMeta[dj]
			if s := qOff*dm.Offset + qm.Offset*(dm.Scale*dm.SumCode) + dm.Offset*qSum + qm.Scale*dm.Scale*float32(intDot); s > best {
				best = s
			}
		}
		total += float64(best)
	}
	return float32(total)
}

// maxSimBinaryStridedNEON computes 4x1 register-blocked 1-bit binary MaxSim
// via NEON EOR + CNT. For 128-dim (16 B/plane), sum <= 128 fits in uint8, so
// OnesCount().ReduceSum() emits a single VADDV.B16 with zero widening.
func maxSimBinaryStridedNEON(qPlanes []byte, qScale []float32, dPlanes []byte, dScale []float32, nQ, nD, dim, planeBytes int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	var total float64

	if planeBytes == 16 {
		vDim := archsimd.BroadcastFloat32x4(float32(dim))
		vTwo := archsimd.BroadcastFloat32x4(2)
		qi := 0
		for ; qi+4 <= nQ; qi += 4 {
			vq0 := archsimd.LoadUint8x16(qPlanes[(qi+0)*16 : (qi+1)*16])
			vq1 := archsimd.LoadUint8x16(qPlanes[(qi+1)*16 : (qi+2)*16])
			vq2 := archsimd.LoadUint8x16(qPlanes[(qi+2)*16 : (qi+3)*16])
			vq3 := archsimd.LoadUint8x16(qPlanes[(qi+3)*16 : (qi+4)*16])
			vQScale := archsimd.LoadFloat32x4Array(&[4]float32{qScale[qi], qScale[qi+1], qScale[qi+2], qScale[qi+3]})
			mVec := archsimd.BroadcastFloat32x4(-math.MaxFloat32)
			for dj := 0; dj < nD; dj++ {
				vd := archsimd.LoadUint8x16(dPlanes[dj*16 : (dj+1)*16])
				p0 := vq0.Xor(vd).OnesCount()
				p1 := vq1.Xor(vd).OnesCount()
				p2 := vq2.Xor(vd).OnesCount()
				p3 := vq3.Xor(vd).OnesCount()
				hamF := reduce4DotU16x8(
					p0.ExtendLo8ToUint16().Add(p0.HiToLo().ExtendLo8ToUint16()),
					p1.ExtendLo8ToUint16().Add(p1.HiToLo().ExtendLo8ToUint16()),
					p2.ExtendLo8ToUint16().Add(p2.HiToLo().ExtendLo8ToUint16()),
					p3.ExtendLo8ToUint16().Add(p3.HiToLo().ExtendLo8ToUint16()),
				).ConvertToFloat32()
				s := vDim.Sub(hamF.Mul(vTwo)).Mul(vQScale).Mul(archsimd.BroadcastFloat32x4(dScale[dj]))
				mVec = mVec.Max(s)
			}
			total += float64(mVec.GetElem(0)) + float64(mVec.GetElem(1)) + float64(mVec.GetElem(2)) + float64(mVec.GetElem(3))
		}
		for ; qi < nQ; qi++ {
			vq := archsimd.LoadUint8x16(qPlanes[qi*16 : (qi+1)*16])
			qs := qScale[qi]
			best := float32(-math.MaxFloat32)
			for dj := 0; dj < nD; dj++ {
				vd := archsimd.LoadUint8x16(dPlanes[dj*16 : (dj+1)*16])
				if s := qs * dScale[dj] * float32(dim-2*int(vq.Xor(vd).OnesCount().ReduceSum())); s > best {
					best = s
				}
			}
			total += float64(best)
		}
		return float32(total)
	}

	// 4x1 tiled streaming EOR+CNT for medium dims (planeBytes <= 31*16 = 496 B,
	// dim <= 3968, including 1024-dim BGE-M3 at 128 B/plane): zero inner widening
	// and single ADDP.8H reduction + branchless Float32x4 max per doc token.
	if planeBytes <= 31*16 {
		vDim := archsimd.BroadcastFloat32x4(float32(dim))
		vTwo := archsimd.BroadcastFloat32x4(2)
		qi := 0
		for ; qi+4 <= nQ; qi += 4 {
			q0 := qPlanes[(qi+0)*planeBytes : (qi+1)*planeBytes][:planeBytes]
			q1 := qPlanes[(qi+1)*planeBytes : (qi+2)*planeBytes][:planeBytes]
			q2 := qPlanes[(qi+2)*planeBytes : (qi+3)*planeBytes][:planeBytes]
			q3 := qPlanes[(qi+3)*planeBytes : (qi+4)*planeBytes][:planeBytes]
			vQScale := archsimd.LoadFloat32x4Array(&[4]float32{qScale[qi], qScale[qi+1], qScale[qi+2], qScale[qi+3]})
			mVec := archsimd.BroadcastFloat32x4(-math.MaxFloat32)
			for dj := 0; dj < nD; dj++ {
				d := dPlanes[dj*planeBytes : (dj+1)*planeBytes][:planeBytes]
				var a0, a1, a2, a3 archsimd.Uint8x16
				for i := 0; i+16 <= planeBytes; i += 16 {
					vd := archsimd.LoadUint8x16Array((*[16]uint8)(d[i : i+16]))
					a0 = a0.Add(archsimd.LoadUint8x16Array((*[16]uint8)(q0[i : i+16])).Xor(vd).OnesCount())
					a1 = a1.Add(archsimd.LoadUint8x16Array((*[16]uint8)(q1[i : i+16])).Xor(vd).OnesCount())
					a2 = a2.Add(archsimd.LoadUint8x16Array((*[16]uint8)(q2[i : i+16])).Xor(vd).OnesCount())
					a3 = a3.Add(archsimd.LoadUint8x16Array((*[16]uint8)(q3[i : i+16])).Xor(vd).OnesCount())
				}
				hamF := reduce4DotU16x8(
					a0.ExtendLo8ToUint16().Add(a0.HiToLo().ExtendLo8ToUint16()),
					a1.ExtendLo8ToUint16().Add(a1.HiToLo().ExtendLo8ToUint16()),
					a2.ExtendLo8ToUint16().Add(a2.HiToLo().ExtendLo8ToUint16()),
					a3.ExtendLo8ToUint16().Add(a3.HiToLo().ExtendLo8ToUint16()),
				).ConvertToFloat32()
				s := vDim.Sub(hamF.Mul(vTwo)).Mul(vQScale).Mul(archsimd.BroadcastFloat32x4(dScale[dj]))
				mVec = mVec.Max(s)
			}
			total += float64(mVec.GetElem(0)) + float64(mVec.GetElem(1)) + float64(mVec.GetElem(2)) + float64(mVec.GetElem(3))
		}
		for ; qi < nQ; qi++ {
			q := qPlanes[qi*planeBytes : (qi+1)*planeBytes]
			qs := qScale[qi]
			best := float32(-math.MaxFloat32)
			for dj := 0; dj < nD; dj++ {
				d := dPlanes[dj*planeBytes : (dj+1)*planeBytes]
				ham := popXorNEON(q, d)
				if s := qs * dScale[dj] * float32(dim-2*ham); s > best {
					best = s
				}
			}
			total += float64(best)
		}
		return float32(total)
	}

	// 4x1 tiled streaming EOR+CNT for larger dims (e.g. 1024-dim BGE-M3: 128B/plane).
	qi := 0
	for ; qi+4 <= nQ; qi += 4 {
		q0 := qPlanes[(qi+0)*planeBytes : (qi+1)*planeBytes][:planeBytes]
		q1 := qPlanes[(qi+1)*planeBytes : (qi+2)*planeBytes][:planeBytes]
		q2 := qPlanes[(qi+2)*planeBytes : (qi+3)*planeBytes][:planeBytes]
		q3 := qPlanes[(qi+3)*planeBytes : (qi+4)*planeBytes][:planeBytes]
		qs0, qs1, qs2, qs3 := qScale[qi], qScale[qi+1], qScale[qi+2], qScale[qi+3]
		m0 := float32(-math.MaxFloat32)
		m1 := float32(-math.MaxFloat32)
		m2 := float32(-math.MaxFloat32)
		m3 := float32(-math.MaxFloat32)
		for dj := 0; dj < nD; dj++ {
			d := dPlanes[dj*planeBytes : (dj+1)*planeBytes][:planeBytes]
			ds := dScale[dj]
			var h0, h1, h2, h3 int
			i := 0
			for i+16 <= planeBytes {
				end := i + 31*16
				if end > planeBytes {
					end = planeBytes
				}
				a0 := archsimd.BroadcastUint8x16(0)
				a1 := archsimd.BroadcastUint8x16(0)
				a2 := archsimd.BroadcastUint8x16(0)
				a3 := archsimd.BroadcastUint8x16(0)
				for ; i+16 <= end; i += 16 {
					vd := archsimd.LoadUint8x16Array((*[16]uint8)(d[i : i+16]))
					a0 = a0.Add(archsimd.LoadUint8x16Array((*[16]uint8)(q0[i : i+16])).Xor(vd).OnesCount())
					a1 = a1.Add(archsimd.LoadUint8x16Array((*[16]uint8)(q1[i : i+16])).Xor(vd).OnesCount())
					a2 = a2.Add(archsimd.LoadUint8x16Array((*[16]uint8)(q2[i : i+16])).Xor(vd).OnesCount())
					a3 = a3.Add(archsimd.LoadUint8x16Array((*[16]uint8)(q3[i : i+16])).Xor(vd).OnesCount())
				}
				h0 += sumUint8x16Pop(a0)
				h1 += sumUint8x16Pop(a1)
				h2 += sumUint8x16Pop(a2)
				h3 += sumUint8x16Pop(a3)
			}
			if s := qs0 * ds * float32(dim-2*h0); s > m0 {
				m0 = s
			}
			if s := qs1 * ds * float32(dim-2*h1); s > m1 {
				m1 = s
			}
			if s := qs2 * ds * float32(dim-2*h2); s > m2 {
				m2 = s
			}
			if s := qs3 * ds * float32(dim-2*h3); s > m3 {
				m3 = s
			}
		}
		total += float64(m0) + float64(m1) + float64(m2) + float64(m3)
	}
	for ; qi < nQ; qi++ {
		q := qPlanes[qi*planeBytes : (qi+1)*planeBytes]
		qs := qScale[qi]
		best := float32(-math.MaxFloat32)
		for dj := 0; dj < nD; dj++ {
			d := dPlanes[dj*planeBytes : (dj+1)*planeBytes]
			ham := popXorNEON(q, d)
			if s := qs * dScale[dj] * float32(dim-2*ham); s > best {
				best = s
			}
		}
		total += float64(best)
	}
	return float32(total)
}
