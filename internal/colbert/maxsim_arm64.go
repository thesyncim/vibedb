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

func reduce4Int32x4(a, b, c, d archsimd.Int32x4) archsimd.Int32x4 {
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

		m0 := float32(math.Inf(-1))
		m1 := float32(math.Inf(-1))
		m2 := float32(math.Inf(-1))
		m3 := float32(math.Inf(-1))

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
		best := float32(math.Inf(-1))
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

// sq8Accum16 adds the exact int32 dot product of 16 signed int8 bytes (va, vb)
// into acc using SMULL + SMULL2 + ADD + SXTL + ADD. Keeping HiToLo inline lets
// ARM64 codegen fuse VSMULL2 directly without tying up extra live registers.
func sq8Accum16(va, vb archsimd.Int8x16, acc archsimd.Int32x4) archsimd.Int32x4 {
	s := va.MulWidenLo(vb).Add(va.HiToLo().MulWidenLo(vb.HiToLo()))
	return acc.Add(s.ExtendLo4ToInt32()).Add(s.HiToLo().ExtendLo4ToInt32())
}

// maxSimSQ8Aligned4 evaluates 4 query tokens against all nD doc tokens for
// 16-byte aligned dims with zero per-token calls and inline 4x1 NEON accumulation.
func maxSimSQ8Aligned4(q0, q1, q2, q3, dCodes []byte, qm0, qm1, qm2, qm3 SQ8Meta, dMeta []SQ8Meta, nD, dim, stride int) float64 {
	dimF := float32(dim)
	qo0, qo1, qo2, qo3 := dimF*qm0.Offset, dimF*qm1.Offset, dimF*qm2.Offset, dimF*qm3.Offset
	var m0, m1, m2, m3 float32 = float32(math.Inf(-1)), float32(math.Inf(-1)), float32(math.Inf(-1)), float32(math.Inf(-1))
	for dj := 0; dj < nD; dj++ {
		d := dCodes[dj*stride : dj*stride+dim : dj*stride+dim]
		dm := dMeta[dj]
		var a0, a1, a2, a3 archsimd.Int32x4
		qp0, qp1, qp2, qp3, dp := q0, q1, q2, q3, d
		for len(dp) >= 16 && len(qp0) >= 16 && len(qp1) >= 16 && len(qp2) >= 16 && len(qp3) >= 16 {
			vd := archsimd.LoadUint8x16Array((*[16]uint8)(dp[:16])).BitsToInt8()
			a0 = sq8Accum16(archsimd.LoadUint8x16Array((*[16]uint8)(qp0[:16])).BitsToInt8(), vd, a0)
			a1 = sq8Accum16(archsimd.LoadUint8x16Array((*[16]uint8)(qp1[:16])).BitsToInt8(), vd, a1)
			a2 = sq8Accum16(archsimd.LoadUint8x16Array((*[16]uint8)(qp2[:16])).BitsToInt8(), vd, a2)
			a3 = sq8Accum16(archsimd.LoadUint8x16Array((*[16]uint8)(qp3[:16])).BitsToInt8(), vd, a3)
			if len(dp) <= 16 || len(qp0) <= 16 || len(qp1) <= 16 || len(qp2) <= 16 || len(qp3) <= 16 {
				break
			}
			qp0, qp1, qp2, qp3 = qp0[16:], qp1[16:], qp2[16:], qp3[16:]
			dp = dp[16:]
		}
		var dots [4]int32
		reduce4Int32x4(a0, a1, a2, a3).StoreArray(&dots)
		if s := qo0*dm.Offset + qm0.Offset*dm.SumR + dm.Offset*qm0.SumR + (qm0.Scale*dm.Scale)*float32(dots[0]); s > m0 {
			m0 = s
		}
		if s := qo1*dm.Offset + qm1.Offset*dm.SumR + dm.Offset*qm1.SumR + (qm1.Scale*dm.Scale)*float32(dots[1]); s > m1 {
			m1 = s
		}
		if s := qo2*dm.Offset + qm2.Offset*dm.SumR + dm.Offset*qm2.SumR + (qm2.Scale*dm.Scale)*float32(dots[2]); s > m2 {
			m2 = s
		}
		if s := qo3*dm.Offset + qm3.Offset*dm.SumR + dm.Offset*qm3.SumR + (qm3.Scale*dm.Scale)*float32(dots[3]); s > m3 {
			m3 = s
		}
	}
	return float64(m0) + float64(m1) + float64(m2) + float64(m3)
}

// maxSimSQ8StridedNEON computes register-blocked int8xint8 MaxSim on ARM64 NEON.
// For 16-byte aligned dims it runs a spill-free 4x1 kernel with vectorized
// reduction; unaligned dims preserve exact scalar tails.
func maxSimSQ8StridedNEON(qCodes []byte, qMeta []SQ8Meta, dCodes []byte, dMeta []SQ8Meta, nQ, nD, dim, stride int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	if dim < 16 {
		return maxSimSQ8StridedScalar(qCodes, qMeta, dCodes, dMeta, nQ, nD, dim, stride)
	}
	dimF := float32(dim)
	dim16 := dim &^ 15
	var total float64

	if dim16 == dim {
		qi := 0
		for ; qi+4 <= nQ; qi += 4 {
			q0 := qCodes[(qi+0)*stride : (qi+0)*stride+dim : (qi+0)*stride+dim]
			q1 := qCodes[(qi+1)*stride : (qi+1)*stride+dim : (qi+1)*stride+dim]
			q2 := qCodes[(qi+2)*stride : (qi+2)*stride+dim : (qi+2)*stride+dim]
			q3 := qCodes[(qi+3)*stride : (qi+3)*stride+dim : (qi+3)*stride+dim]
			total += maxSimSQ8Aligned4(q0, q1, q2, q3, dCodes, qMeta[qi], qMeta[qi+1], qMeta[qi+2], qMeta[qi+3], dMeta, nD, dim, stride)
		}
		for ; qi < nQ; qi++ {
			q := qCodes[qi*stride : qi*stride+dim : qi*stride+dim]
			qm := qMeta[qi]
			best := float32(math.Inf(-1))
			for dj := 0; dj < nD; dj++ {
				d := dCodes[dj*stride : dj*stride+dim : dj*stride+dim]
				var acc archsimd.Int32x4
				qp, dp := q, d
				for len(qp) >= 16 && len(dp) >= 16 {
					acc = sq8Accum16(archsimd.LoadUint8x16Array((*[16]uint8)(qp[:16])).BitsToInt8(), archsimd.LoadUint8x16Array((*[16]uint8)(dp[:16])).BitsToInt8(), acc)
					if len(qp) <= 16 || len(dp) <= 16 {
						break
					}
					qp, dp = qp[16:], dp[16:]
				}
				if s := reconstructSQ8Dot(dimF, qm, dMeta[dj], acc.ReduceSum()); s > best {
					best = s
				}
			}
			total += float64(best)
		}
		return float32(total)
	}

	qi := 0
	for ; qi+4 <= nQ; qi += 4 {
		q0 := qCodes[(qi+0)*stride : (qi+0)*stride+dim : (qi+0)*stride+dim]
		q1 := qCodes[(qi+1)*stride : (qi+1)*stride+dim : (qi+1)*stride+dim]
		q2 := qCodes[(qi+2)*stride : (qi+2)*stride+dim : (qi+2)*stride+dim]
		q3 := qCodes[(qi+3)*stride : (qi+3)*stride+dim : (qi+3)*stride+dim]
		qm0, qm1, qm2, qm3 := qMeta[qi], qMeta[qi+1], qMeta[qi+2], qMeta[qi+3]
		qo0, qo1, qo2, qo3 := dimF*qm0.Offset, dimF*qm1.Offset, dimF*qm2.Offset, dimF*qm3.Offset

		m0 := float32(math.Inf(-1))
		m1 := float32(math.Inf(-1))
		m2 := float32(math.Inf(-1))
		m3 := float32(math.Inf(-1))

		for dj := 0; dj < nD; dj++ {
			d := dCodes[dj*stride : dj*stride+dim : dj*stride+dim]
			dm := dMeta[dj]
			var a0, a1, a2, a3 archsimd.Int32x4
			qp0, qp1, qp2, qp3, dp := q0, q1, q2, q3, d
			for len(dp) > 16 && len(qp0) > 16 && len(qp1) > 16 && len(qp2) > 16 && len(qp3) > 16 {
				vd := archsimd.LoadUint8x16Array((*[16]uint8)(dp[:16])).BitsToInt8()
				a0 = sq8Accum16(archsimd.LoadUint8x16Array((*[16]uint8)(qp0[:16])).BitsToInt8(), vd, a0)
				a1 = sq8Accum16(archsimd.LoadUint8x16Array((*[16]uint8)(qp1[:16])).BitsToInt8(), vd, a1)
				a2 = sq8Accum16(archsimd.LoadUint8x16Array((*[16]uint8)(qp2[:16])).BitsToInt8(), vd, a2)
				a3 = sq8Accum16(archsimd.LoadUint8x16Array((*[16]uint8)(qp3[:16])).BitsToInt8(), vd, a3)
				qp0, qp1, qp2, qp3 = qp0[16:], qp1[16:], qp2[16:], qp3[16:]
				dp = dp[16:]
			}
			r0, r1, r2, r3 := a0.ReduceSum(), a1.ReduceSum(), a2.ReduceSum(), a3.ReduceSum()
			for k := dim16; k < dim; k++ {
				bv := int32(int8(d[k]))
				r0 += int32(int8(q0[k])) * bv
				r1 += int32(int8(q1[k])) * bv
				r2 += int32(int8(q2[k])) * bv
				r3 += int32(int8(q3[k])) * bv
			}
			if s := qo0*dm.Offset + qm0.Offset*dm.SumR + dm.Offset*qm0.SumR + (qm0.Scale*dm.Scale)*float32(r0); s > m0 {
				m0 = s
			}
			if s := qo1*dm.Offset + qm1.Offset*dm.SumR + dm.Offset*qm1.SumR + (qm1.Scale*dm.Scale)*float32(r1); s > m1 {
				m1 = s
			}
			if s := qo2*dm.Offset + qm2.Offset*dm.SumR + dm.Offset*qm2.SumR + (qm2.Scale*dm.Scale)*float32(r2); s > m2 {
				m2 = s
			}
			if s := qo3*dm.Offset + qm3.Offset*dm.SumR + dm.Offset*qm3.SumR + (qm3.Scale*dm.Scale)*float32(r3); s > m3 {
				m3 = s
			}
		}
		total += float64(m0) + float64(m1) + float64(m2) + float64(m3)
	}

	// Remaining query tokens (< 4).
	for ; qi < nQ; qi++ {
		q := qCodes[qi*stride : qi*stride+dim : qi*stride+dim]
		qm := qMeta[qi]
		best := float32(math.Inf(-1))
		for dj := 0; dj < nD; dj++ {
			d := dCodes[dj*stride : dj*stride+dim : dj*stride+dim]
			var acc archsimd.Int32x4
			qp, dp := q, d
			for len(qp) > 16 && len(dp) > 16 {
				vq := archsimd.LoadUint8x16Array((*[16]uint8)(qp[:16])).BitsToInt8()
				vd := archsimd.LoadUint8x16Array((*[16]uint8)(dp[:16])).BitsToInt8()
				acc = sq8Accum16(vq, vd, acc)
				qp, dp = qp[16:], dp[16:]
			}
			raw := acc.ReduceSum()
			for k := dim16; k < dim; k++ {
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

		m0 := float32(math.Inf(-1))
		m1 := float32(math.Inf(-1))
		m2 := float32(math.Inf(-1))
		m3 := float32(math.Inf(-1))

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
		best := float32(math.Inf(-1))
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
