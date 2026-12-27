//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package colbert

import (
	"math"
	"simd/archsimd"
)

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
			mVec := archsimd.BroadcastFloat32x4(float32(math.Inf(-1)))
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
			best := float32(math.Inf(-1))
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
			mVec := archsimd.BroadcastFloat32x4(float32(math.Inf(-1)))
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
			best := float32(math.Inf(-1))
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
		best := float32(math.Inf(-1))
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
			mVec := archsimd.BroadcastFloat32x4(float32(math.Inf(-1)))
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
			best := float32(math.Inf(-1))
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
			mVec := archsimd.BroadcastFloat32x4(float32(math.Inf(-1)))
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
			best := float32(math.Inf(-1))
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
		m0 := float32(math.Inf(-1))
		m1 := float32(math.Inf(-1))
		m2 := float32(math.Inf(-1))
		m3 := float32(math.Inf(-1))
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
		best := float32(math.Inf(-1))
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
