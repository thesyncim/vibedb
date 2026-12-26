package colbert

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// Dispatch hooks overridden in maxsim_arm64.go (NEON 4x4) and maxsim_amd64.go
// (AVX2+FMA 4x2) when GOEXPERIMENT=simd is enabled.
var (
	maxSimF32Impl     = maxSimF32StridedScalar
	maxSimSQ8Impl     = maxSimSQ8StridedScalar
	maxSimSQ8AsymImpl = maxSimSQ8AsymStridedScalar
	maxSim2BitImpl    = maxSim2BitStridedScalar
	maxSimBinaryImpl  = maxSimBinaryStridedScalar
)

// MaxSimF32 computes ColBERT late-interaction MaxSim between flat packed float32
// token matrices queryTokens (nQ * dim) and docTokens (nD * dim):
//
//	MaxSim(Q, D) = sum_{i=0}^{nQ-1} max_{j=0}^{nD-1} dot(q_i, d_j)
//
// Runs with 0 B/op, 0 allocs/op using register-blocked NEON/AVX2 SIMD.
func MaxSimF32(queryTokens, docTokens []float32, dim int) float32 {
	if dim <= 0 || len(queryTokens) < dim || len(docTokens) < dim {
		return 0
	}
	nQ := len(queryTokens) / dim
	nD := len(docTokens) / dim
	return maxSimF32Impl(queryTokens, docTokens, nQ, nD, dim, dim)
}

// MaxSimSQ8 computes MaxSim between two SQ8-quantized token matrices packed with
// stride == dim (or aligned stride via MaxSimSQ8Strided). Runs with 0 allocs/op.
func MaxSimSQ8(qCodes []byte, qMeta []SQ8Meta, dCodes []byte, dMeta []SQ8Meta, dim int) float32 {
	nQ := len(qMeta)
	nD := len(dMeta)
	if dim <= 0 || nQ == 0 || nD == 0 {
		return 0
	}
	maxInt := uint64(^uint(0) >> 1)
	if uint64(nQ) > maxInt/uint64(dim) || uint64(nD) > maxInt/uint64(dim) {
		return 0
	}
	if len(qCodes) < nQ*dim || len(dCodes) < nD*dim {
		return 0
	}
	return maxSimSQ8Impl(qCodes, qMeta, dCodes, dMeta, nQ, nD, dim, dim)
}

// --- Portable scalar reference kernels ---------------------------------------

func dotF32Scalar(a, b []float32, n int) float32 {
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += a[i] * b[i]
		s1 += a[i+1] * b[i+1]
		s2 += a[i+2] * b[i+2]
		s3 += a[i+3] * b[i+3]
	}
	sum := float64(s0) + float64(s1) + float64(s2) + float64(s3)
	for ; i < n; i++ {
		sum += float64(a[i]) * float64(b[i])
	}
	return float32(sum)
}

func dotSQ8SignedScalar(a, b []byte, n int) int32 {
	var s0, s1, s2, s3 int32
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += int32(int8(a[i])) * int32(int8(b[i]))
		s1 += int32(int8(a[i+1])) * int32(int8(b[i+1]))
		s2 += int32(int8(a[i+2])) * int32(int8(b[i+2]))
		s3 += int32(int8(a[i+3])) * int32(int8(b[i+3]))
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		sum += int32(int8(a[i])) * int32(int8(b[i]))
	}
	return sum
}

func dotF32SQ8SignedScalar(q []float32, code []byte, n int) float32 {
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += q[i] * float32(int8(code[i]))
		s1 += q[i+1] * float32(int8(code[i+1]))
		s2 += q[i+2] * float32(int8(code[i+2]))
		s3 += q[i+3] * float32(int8(code[i+3]))
	}
	sum := float64(s0) + float64(s1) + float64(s2) + float64(s3)
	for ; i < n; i++ {
		sum += float64(q[i]) * float64(int8(code[i]))
	}
	return float32(sum)
}

func maxSimF32StridedScalar(qTokens, dTokens []float32, nQ, nD, dim, stride int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	var total float64
	qi := 0
	for ; qi+4 <= nQ; qi += 4 {
		q0 := qTokens[(qi+0)*stride : (qi+0)*stride+dim : (qi+0)*stride+dim]
		q1 := qTokens[(qi+1)*stride : (qi+1)*stride+dim : (qi+1)*stride+dim]
		q2 := qTokens[(qi+2)*stride : (qi+2)*stride+dim : (qi+2)*stride+dim]
		q3 := qTokens[(qi+3)*stride : (qi+3)*stride+dim : (qi+3)*stride+dim]
		m0 := float32(math.Inf(-1))
		m1 := float32(math.Inf(-1))
		m2 := float32(math.Inf(-1))
		m3 := float32(math.Inf(-1))
		for dj := 0; dj < nD; dj++ {
			d := dTokens[dj*stride : dj*stride+dim : dj*stride+dim]
			var s0, s1, s2, s3 float32
			k := 0
			for ; k+4 <= dim; k += 4 {
				d0, d1, d2, d3 := d[k], d[k+1], d[k+2], d[k+3]
				s0 += q0[k]*d0 + q0[k+1]*d1 + q0[k+2]*d2 + q0[k+3]*d3
				s1 += q1[k]*d0 + q1[k+1]*d1 + q1[k+2]*d2 + q1[k+3]*d3
				s2 += q2[k]*d0 + q2[k+1]*d1 + q2[k+2]*d2 + q2[k+3]*d3
				s3 += q3[k]*d0 + q3[k+1]*d1 + q3[k+2]*d2 + q3[k+3]*d3
			}
			for ; k < dim; k++ {
				dk := d[k]
				s0 += q0[k] * dk
				s1 += q1[k] * dk
				s2 += q2[k] * dk
				s3 += q3[k] * dk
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
		best := float32(math.Inf(-1))
		for dj := 0; dj < nD; dj++ {
			d := dTokens[dj*stride : dj*stride+dim]
			s := dotF32Scalar(q, d, dim)
			if s > best {
				best = s
			}
		}
		total += float64(best)
	}
	return float32(total)
}

func reconstructSQ8Dot(dimF float32, qm, dm SQ8Meta, rawDot int32) float32 {
	return dimF*qm.Offset*dm.Offset +
		qm.Offset*dm.SumR +
		dm.Offset*qm.SumR +
		qm.Scale*dm.Scale*float32(rawDot)
}

func maxSimSQ8StridedScalar(qCodes []byte, qMeta []SQ8Meta, dCodes []byte, dMeta []SQ8Meta, nQ, nD, dim, stride int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	dimF := float32(dim)
	var total float64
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
			var s0, s1, s2, s3 int32
			k := 0
			for ; k+4 <= dim; k += 4 {
				b0 := int32(int8(d[k]))
				b1 := int32(int8(d[k+1]))
				b2 := int32(int8(d[k+2]))
				b3 := int32(int8(d[k+3]))
				s0 += int32(int8(q0[k]))*b0 + int32(int8(q0[k+1]))*b1 + int32(int8(q0[k+2]))*b2 + int32(int8(q0[k+3]))*b3
				s1 += int32(int8(q1[k]))*b0 + int32(int8(q1[k+1]))*b1 + int32(int8(q1[k+2]))*b2 + int32(int8(q1[k+3]))*b3
				s2 += int32(int8(q2[k]))*b0 + int32(int8(q2[k+1]))*b1 + int32(int8(q2[k+2]))*b2 + int32(int8(q2[k+3]))*b3
				s3 += int32(int8(q3[k]))*b0 + int32(int8(q3[k+1]))*b1 + int32(int8(q3[k+2]))*b2 + int32(int8(q3[k+3]))*b3
			}
			for ; k < dim; k++ {
				bk := int32(int8(d[k]))
				s0 += int32(int8(q0[k])) * bk
				s1 += int32(int8(q1[k])) * bk
				s2 += int32(int8(q2[k])) * bk
				s3 += int32(int8(q3[k])) * bk
			}
			if s := qo0*dm.Offset + qm0.Offset*dm.SumR + dm.Offset*qm0.SumR + qm0.Scale*dm.Scale*float32(s0); s > m0 {
				m0 = s
			}
			if s := qo1*dm.Offset + qm1.Offset*dm.SumR + dm.Offset*qm1.SumR + qm1.Scale*dm.Scale*float32(s1); s > m1 {
				m1 = s
			}
			if s := qo2*dm.Offset + qm2.Offset*dm.SumR + dm.Offset*qm2.SumR + qm2.Scale*dm.Scale*float32(s2); s > m2 {
				m2 = s
			}
			if s := qo3*dm.Offset + qm3.Offset*dm.SumR + dm.Offset*qm3.SumR + qm3.Scale*dm.Scale*float32(s3); s > m3 {
				m3 = s
			}
		}
		total += float64(m0) + float64(m1) + float64(m2) + float64(m3)
	}
	for ; qi < nQ; qi++ {
		q := qCodes[qi*stride : qi*stride+dim]
		qm := qMeta[qi]
		best := float32(math.Inf(-1))
		for dj := 0; dj < nD; dj++ {
			d := dCodes[dj*stride : dj*stride+dim]
			raw := dotSQ8SignedScalar(q, d, dim)
			s := reconstructSQ8Dot(dimF, qm, dMeta[dj], raw)
			if s > best {
				best = s
			}
		}
		total += float64(best)
	}
	return float32(total)
}

func maxSimSQ8AsymStridedScalar(qF32 []float32, qSum []float32, dCodes []byte, dMeta []SQ8Meta, nQ, nD, dim, qStride, dStride int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	var total float64
	for qi := 0; qi < nQ; qi++ {
		q := qF32[qi*qStride : qi*qStride+dim]
		qs := qSum[qi]
		best := float32(math.Inf(-1))
		for dj := 0; dj < nD; dj++ {
			d := dCodes[dj*dStride : dj*dStride+dim]
			dm := dMeta[dj]
			s := dm.Offset*qs + dm.Scale*dotF32SQ8SignedScalar(q, d, dim)
			if s > best {
				best = s
			}
		}
		total += float64(best)
	}
	return float32(total)
}

func popAndBytesScalar(a, b []byte) int {
	n := len(a)
	var total int
	i := 0
	for ; i+8 <= n; i += 8 {
		wa := binary.LittleEndian.Uint64(a[i : i+8])
		wb := binary.LittleEndian.Uint64(b[i : i+8])
		total += bits.OnesCount64(wa & wb)
	}
	for ; i < n; i++ {
		total += bits.OnesCount8(a[i] & b[i])
	}
	return total
}

func popXorBytesScalar(a, b []byte) int {
	n := len(a)
	var total int
	i := 0
	for ; i+8 <= n; i += 8 {
		wa := binary.LittleEndian.Uint64(a[i : i+8])
		wb := binary.LittleEndian.Uint64(b[i : i+8])
		total += bits.OnesCount64(wa ^ wb)
	}
	for ; i < n; i++ {
		total += bits.OnesCount8(a[i] ^ b[i])
	}
	return total
}

func reconstruct2BitDot(dimF float32, qm, dm Q2Meta, intDot int) float32 {
	return dimF*qm.Offset*dm.Offset +
		qm.Offset*dm.Scale*dm.SumCode +
		dm.Offset*qm.Scale*qm.SumCode +
		qm.Scale*dm.Scale*float32(intDot)
}

// maxSim2BitStridedScalar evaluates 2-bit bitplane MaxSim where each token occupies
// 2*planeBytes bytes: [hiPlane (planeBytes)][loPlane (planeBytes)].
// Uses 4x1 fused single-pass uint64 POPCNT loading each document plane once.
func maxSim2BitStridedScalar(qPlanes []byte, qMeta []Q2Meta, dPlanes []byte, dMeta []Q2Meta, nQ, nD, dim, planeBytes int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	dimF := float32(dim)
	tokBytes := 2 * planeBytes
	var total float64
	qi := 0
	for ; qi+4 <= nQ; qi += 4 {
		q0b, q1b, q2b, q3b := (qi+0)*tokBytes, (qi+1)*tokBytes, (qi+2)*tokBytes, (qi+3)*tokBytes
		q0H, q0L := qPlanes[q0b:q0b+planeBytes:q0b+planeBytes], qPlanes[q0b+planeBytes:q0b+tokBytes:q0b+tokBytes]
		q1H, q1L := qPlanes[q1b:q1b+planeBytes:q1b+planeBytes], qPlanes[q1b+planeBytes:q1b+tokBytes:q1b+tokBytes]
		q2H, q2L := qPlanes[q2b:q2b+planeBytes:q2b+planeBytes], qPlanes[q2b+planeBytes:q2b+tokBytes:q2b+tokBytes]
		q3H, q3L := qPlanes[q3b:q3b+planeBytes:q3b+planeBytes], qPlanes[q3b+planeBytes:q3b+tokBytes:q3b+tokBytes]
		qm0, qm1, qm2, qm3 := qMeta[qi], qMeta[qi+1], qMeta[qi+2], qMeta[qi+3]
		qo0, qo1, qo2, qo3 := dimF*qm0.Offset, dimF*qm1.Offset, dimF*qm2.Offset, dimF*qm3.Offset
		qs0, qs1, qs2, qs3 := qm0.Scale*qm0.SumCode, qm1.Scale*qm1.SumCode, qm2.Scale*qm2.SumCode, qm3.Scale*qm3.SumCode
		m0 := float32(math.Inf(-1))
		m1 := float32(math.Inf(-1))
		m2 := float32(math.Inf(-1))
		m3 := float32(math.Inf(-1))
		for dj := 0; dj < nD; dj++ {
			dBase := dj * tokBytes
			dH := dPlanes[dBase : dBase+planeBytes : dBase+planeBytes]
			dL := dPlanes[dBase+planeBytes : dBase+tokBytes : dBase+tokBytes]
			var hh0, mid0, ll0, hh1, mid1, ll1, hh2, mid2, ll2, hh3, mid3, ll3 int
			i := 0
			for ; i+8 <= planeBytes; i += 8 {
				wdh := binary.LittleEndian.Uint64(dH[i : i+8])
				wdl := binary.LittleEndian.Uint64(dL[i : i+8])

				wqh := binary.LittleEndian.Uint64(q0H[i : i+8])
				wql := binary.LittleEndian.Uint64(q0L[i : i+8])
				hh0 += bits.OnesCount64(wqh & wdh)
				mid0 += bits.OnesCount64(wqh&wdl) + bits.OnesCount64(wql&wdh)
				ll0 += bits.OnesCount64(wql & wdl)

				wqh = binary.LittleEndian.Uint64(q1H[i : i+8])
				wql = binary.LittleEndian.Uint64(q1L[i : i+8])
				hh1 += bits.OnesCount64(wqh & wdh)
				mid1 += bits.OnesCount64(wqh&wdl) + bits.OnesCount64(wql&wdh)
				ll1 += bits.OnesCount64(wql & wdl)

				wqh = binary.LittleEndian.Uint64(q2H[i : i+8])
				wql = binary.LittleEndian.Uint64(q2L[i : i+8])
				hh2 += bits.OnesCount64(wqh & wdh)
				mid2 += bits.OnesCount64(wqh&wdl) + bits.OnesCount64(wql&wdh)
				ll2 += bits.OnesCount64(wql & wdl)

				wqh = binary.LittleEndian.Uint64(q3H[i : i+8])
				wql = binary.LittleEndian.Uint64(q3L[i : i+8])
				hh3 += bits.OnesCount64(wqh & wdh)
				mid3 += bits.OnesCount64(wqh&wdl) + bits.OnesCount64(wql&wdh)
				ll3 += bits.OnesCount64(wql & wdl)
			}
			for ; i < planeBytes; i++ {
				bdh, bdl := dH[i], dL[i]
				hh0 += bits.OnesCount8(q0H[i] & bdh)
				mid0 += bits.OnesCount8(q0H[i]&bdl) + bits.OnesCount8(q0L[i]&bdh)
				ll0 += bits.OnesCount8(q0L[i] & bdl)
				hh1 += bits.OnesCount8(q1H[i] & bdh)
				mid1 += bits.OnesCount8(q1H[i]&bdl) + bits.OnesCount8(q1L[i]&bdh)
				ll1 += bits.OnesCount8(q1L[i] & bdl)
				hh2 += bits.OnesCount8(q2H[i] & bdh)
				mid2 += bits.OnesCount8(q2H[i]&bdl) + bits.OnesCount8(q2L[i]&bdh)
				ll2 += bits.OnesCount8(q2L[i] & bdl)
				hh3 += bits.OnesCount8(q3H[i] & bdh)
				mid3 += bits.OnesCount8(q3H[i]&bdl) + bits.OnesCount8(q3L[i]&bdh)
				ll3 += bits.OnesCount8(q3L[i] & bdl)
			}
			dm := dMeta[dj]
			dmOff, dmScale := dm.Offset, dm.Scale
			dmSum := dmScale * dm.SumCode
			if s := qo0*dmOff + qm0.Offset*dmSum + dmOff*qs0 + qm0.Scale*dmScale*float32((hh0<<2)+(mid0<<1)+ll0); s > m0 {
				m0 = s
			}
			if s := qo1*dmOff + qm1.Offset*dmSum + dmOff*qs1 + qm1.Scale*dmScale*float32((hh1<<2)+(mid1<<1)+ll1); s > m1 {
				m1 = s
			}
			if s := qo2*dmOff + qm2.Offset*dmSum + dmOff*qs2 + qm2.Scale*dmScale*float32((hh2<<2)+(mid2<<1)+ll2); s > m2 {
				m2 = s
			}
			if s := qo3*dmOff + qm3.Offset*dmSum + dmOff*qs3 + qm3.Scale*dmScale*float32((hh3<<2)+(mid3<<1)+ll3); s > m3 {
				m3 = s
			}
		}
		total += float64(m0) + float64(m1) + float64(m2) + float64(m3)
	}
	for ; qi < nQ; qi++ {
		qBase := qi * tokBytes
		qHi := qPlanes[qBase : qBase+planeBytes]
		qLo := qPlanes[qBase+planeBytes : qBase+tokBytes]
		qm := qMeta[qi]
		qmOffDim := dimF * qm.Offset
		qmSum := qm.Scale * qm.SumCode
		best := float32(math.Inf(-1))
		for dj := 0; dj < nD; dj++ {
			dBase := dj * tokBytes
			dHi := dPlanes[dBase : dBase+planeBytes]
			dLo := dPlanes[dBase+planeBytes : dBase+tokBytes]
			hh := popAndBytesScalar(qHi, dHi)
			hl := popAndBytesScalar(qHi, dLo)
			lh := popAndBytesScalar(qLo, dHi)
			ll := popAndBytesScalar(qLo, dLo)
			intDot := (hh << 2) + ((hl + lh) << 1) + ll
			dm := dMeta[dj]
			s := qmOffDim*dm.Offset + qm.Offset*(dm.Scale*dm.SumCode) + dm.Offset*qmSum + qm.Scale*dm.Scale*float32(intDot)
			if s > best {
				best = s
			}
		}
		total += float64(best)
	}
	return float32(total)
}

func maxSimBinaryStridedScalar(qPlanes []byte, qScale []float32, dPlanes []byte, dScale []float32, nQ, nD, dim, planeBytes int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	var total float64
	qi := 0
	for ; qi+4 <= nQ; qi += 4 {
		q0 := qPlanes[(qi+0)*planeBytes : (qi+1)*planeBytes : (qi+1)*planeBytes]
		q1 := qPlanes[(qi+1)*planeBytes : (qi+2)*planeBytes : (qi+2)*planeBytes]
		q2 := qPlanes[(qi+2)*planeBytes : (qi+3)*planeBytes : (qi+3)*planeBytes]
		q3 := qPlanes[(qi+3)*planeBytes : (qi+4)*planeBytes : (qi+4)*planeBytes]
		qs0, qs1, qs2, qs3 := qScale[qi], qScale[qi+1], qScale[qi+2], qScale[qi+3]
		m0 := float32(math.Inf(-1))
		m1 := float32(math.Inf(-1))
		m2 := float32(math.Inf(-1))
		m3 := float32(math.Inf(-1))
		for dj := 0; dj < nD; dj++ {
			d := dPlanes[dj*planeBytes : (dj+1)*planeBytes : (dj+1)*planeBytes]
			var h0, h1, h2, h3 int
			i := 0
			for ; i+8 <= planeBytes; i += 8 {
				wd := binary.LittleEndian.Uint64(d[i : i+8])
				h0 += bits.OnesCount64(binary.LittleEndian.Uint64(q0[i:i+8]) ^ wd)
				h1 += bits.OnesCount64(binary.LittleEndian.Uint64(q1[i:i+8]) ^ wd)
				h2 += bits.OnesCount64(binary.LittleEndian.Uint64(q2[i:i+8]) ^ wd)
				h3 += bits.OnesCount64(binary.LittleEndian.Uint64(q3[i:i+8]) ^ wd)
			}
			for ; i < planeBytes; i++ {
				bd := d[i]
				h0 += bits.OnesCount8(q0[i] ^ bd)
				h1 += bits.OnesCount8(q1[i] ^ bd)
				h2 += bits.OnesCount8(q2[i] ^ bd)
				h3 += bits.OnesCount8(q3[i] ^ bd)
			}
			ds := dScale[dj]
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
			ham := popXorBytesScalar(q, d)
			s := qs * dScale[dj] * float32(dim-2*ham)
			if s > best {
				best = s
			}
		}
		total += float64(best)
	}
	return float32(total)
}
