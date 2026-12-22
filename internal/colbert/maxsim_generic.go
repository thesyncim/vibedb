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
	for qi := 0; qi < nQ; qi++ {
		q := qTokens[qi*stride : qi*stride+dim]
		best := float32(-math.MaxFloat32)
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
	for qi := 0; qi < nQ; qi++ {
		q := qCodes[qi*stride : qi*stride+dim]
		qm := qMeta[qi]
		best := float32(-math.MaxFloat32)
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
		best := float32(-math.MaxFloat32)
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
func maxSim2BitStridedScalar(qPlanes []byte, qMeta []Q2Meta, dPlanes []byte, dMeta []Q2Meta, nQ, nD, dim, planeBytes int) float32 {
	if nQ == 0 || nD == 0 {
		return 0
	}
	dimF := float32(dim)
	tokBytes := 2 * planeBytes
	var total float64
	for qi := 0; qi < nQ; qi++ {
		qBase := qi * tokBytes
		qHi := qPlanes[qBase : qBase+planeBytes]
		qLo := qPlanes[qBase+planeBytes : qBase+tokBytes]
		qm := qMeta[qi]
		qmOffDim := dimF * qm.Offset
		qmSum := qm.Scale * qm.SumCode
		best := float32(-math.MaxFloat32)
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
	for qi := 0; qi < nQ; qi++ {
		q := qPlanes[qi*planeBytes : (qi+1)*planeBytes]
		qs := qScale[qi]
		best := float32(-math.MaxFloat32)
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
