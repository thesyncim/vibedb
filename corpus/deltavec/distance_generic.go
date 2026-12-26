package deltavec

import (
	"math"

	"github.com/thesyncim/vibedb/internal/hnsw"
)

// SIMD dispatch hooks overridden in distance_arm64.go (NEON) and
// distance_amd64.go (AVX2+FMA) when GOEXPERIMENT=simd is enabled.
var (
	dotF32U8Impl         = dotF32U8Scalar
	dotAndStatsF32U8Impl = dotAndStatsF32U8Scalar
	l2SqF32U8Impl        = l2SqF32U8Scalar
	simdBackendName      = "scalar"
)

// simdBackend reports the active SQ8 SIMD kernel backend ("neon", "avx2", or "scalar").
func simdBackend() string {
	return simdBackendName
}

func isFiniteF32(v float32) bool {
	b := math.Float32bits(v)
	return (b & 0x7f800000) != 0x7f800000
}

func isFiniteF64(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func normalizeF32Zero(v float32) float32 {
	if v == 0 {
		return 0
	}
	return v
}

// clampF32Finite clamps +/-Inf overflow from finite float64 arithmetic to
// +/-math.MaxFloat32 while preserving NaN untouched so the caller's final
// isFiniteF32 gate fails closed on corrupt non-finite inputs.
func clampF32Finite(v float64) float32 {
	if math.IsNaN(v) {
		return float32(math.NaN())
	}
	f := float32(v)
	if math.IsInf(float64(f), 1) {
		return math.MaxFloat32
	}
	if math.IsInf(float64(f), -1) {
		return -math.MaxFloat32
	}
	return normalizeF32Zero(f)
}

// preparedQuery stores precomputed query scalars and normalized coordinates in
// caller-owned scratch memory so per-vector scoring runs at 0 allocs/op.
type preparedQuery struct {
	raw         []float32
	qNorm       []float32 // L2-normalized query for cosine metrics
	sumQ        float64   // sum(raw[i]) for SQ8 dot / inner product
	sumQNorm    float64   // sum(qNorm[i]) for SQ8 cosine
	qNormNormSq float64   // sum(qNorm[i]^2) (~1.0)
	metric      Metric
}

// dotF32U8 computes sum(float64(q[i]) * float64(codes[i])) for unsigned 8-bit
// SQ8 codes in [0, 255]. Runs with 0 allocs/op using NEON on arm64, AVX2+FMA
// on amd64, or a 4x-unrolled scalar fallback.
func dotF32U8(q []float32, codes []uint8) float64 {
	return dotF32U8Impl(q, codes)
}

// dotAndStatsF32U8 computes in a single fused streaming pass:
//   - dot   = sum(q[i] * float64(codes[i]))
//   - sumC  = sum(uint64(codes[i]))
//   - sumC2 = sum(uint64(codes[i]) * uint64(codes[i]))
//
// Runs with 0 allocs/op.
func dotAndStatsF32U8(q []float32, codes []uint8) (dot float64, sumC, sumC2 uint64) {
	return dotAndStatsF32U8Impl(q, codes)
}

// l2SqF32U8 computes sum((q[i] - v_hat[i])^2) where
// v_hat[i] = float32(float64(minVal) + float64(scale)*float64(codes[i])),
// directly against unsigned 8-bit SQ8 codes without an intermediate
// dequantization buffer and without quadratic cancellation on near-identical
// vectors. Runs with 0 allocs/op.
func l2SqF32U8(q []float32, codes []uint8, minVal, scale float32) float64 {
	return l2SqF32U8Impl(q, codes, minVal, scale)
}

// --- Portable 4x-unrolled scalar reference kernels ---------------------------

func dotF32U8Scalar(q []float32, codes []uint8) float64 {
	n := len(q)
	if len(codes) < n {
		n = len(codes)
	}
	if n == 0 {
		return 0
	}
	q = q[:n]
	codes = codes[:n]
	var s0, s1, s2, s3, s4, s5, s6, s7 float64
	i := 0
	for ; i+8 <= n; i += 8 {
		qp := (*[8]float32)(q[i : i+8])
		cp := (*[8]uint8)(codes[i : i+8])
		s0 += float64(qp[0]) * float64(cp[0])
		s1 += float64(qp[1]) * float64(cp[1])
		s2 += float64(qp[2]) * float64(cp[2])
		s3 += float64(qp[3]) * float64(cp[3])
		s4 += float64(qp[4]) * float64(cp[4])
		s5 += float64(qp[5]) * float64(cp[5])
		s6 += float64(qp[6]) * float64(cp[6])
		s7 += float64(qp[7]) * float64(cp[7])
	}
	sum := ((s0 + s1) + (s2 + s3)) + ((s4 + s5) + (s6 + s7))
	for ; i < n; i++ {
		sum += float64(q[i]) * float64(codes[i])
	}
	return sum
}

func dotAndStatsF32U8Scalar(q []float32, codes []uint8) (dot float64, sumC, sumC2 uint64) {
	n := len(q)
	if len(codes) < n {
		n = len(codes)
	}
	if n == 0 {
		return 0, 0, 0
	}
	q = q[:n]
	codes = codes[:n]
	const blockLen = 4096
	for off := 0; off < n; off += blockLen {
		end := off + blockLen
		if end > n {
			end = n
		}
		var s0, s1, s2, s3 float64
		var c1a, c1b uint32
		var c2a, c2b uint32
		i := off
		for ; i+4 <= end; i += 4 {
			qp := (*[4]float32)(q[i : i+4])
			cp := (*[4]uint8)(codes[i : i+4])
			u0 := uint32(cp[0])
			u1 := uint32(cp[1])
			u2 := uint32(cp[2])
			u3 := uint32(cp[3])
			s0 += float64(qp[0]) * float64(u0)
			s1 += float64(qp[1]) * float64(u1)
			s2 += float64(qp[2]) * float64(u2)
			s3 += float64(qp[3]) * float64(u3)
			c1a += u0 + u1
			c1b += u2 + u3
			c2a += u0*u0 + u1*u1
			c2b += u2*u2 + u3*u3
		}
		dot += (s0 + s1) + (s2 + s3)
		sumC += uint64(c1a) + uint64(c1b)
		sumC2 += uint64(c2a) + uint64(c2b)
		for ; i < end; i++ {
			u := uint64(codes[i])
			dot += float64(q[i]) * float64(u)
			sumC += u
			sumC2 += u * u
		}
	}
	return dot, sumC, sumC2
}

// l2SqF32U8Scalar uses the exact canonical reconstructed coordinate
// float32(float64(minVal) + float64(scale)*float64(codes[i])) so scalar, SIMD
// body (FMA), SIMD tail, and ExactF64 all agree on the exact same v_hat[i]
// (giving L2(v_hat, v_hat) == 0 everywhere).
func l2SqF32U8Scalar(q []float32, codes []uint8, minVal, scale float32) float64 {
	n := len(q)
	if len(codes) < n {
		n = len(codes)
	}
	if n == 0 {
		return 0
	}
	q = q[:n]
	codes = codes[:n]
	m64, sc64 := float64(minVal), float64(scale)
	if n >= 512 {
		// Exact 256-entry stack LUT amortizes float32(m64 + sc64*code) over n dims.
		var lut [256]float64
		for c := 0; c < 256; c++ {
			lut[c] = float64(float32(m64 + sc64*float64(c)))
		}
		var s0, s1, s2, s3 float64
		i := 0
		for ; i+4 <= n; i += 4 {
			qp := (*[4]float32)(q[i : i+4])
			cp := (*[4]uint8)(codes[i : i+4])
			d0 := float64(qp[0]) - lut[cp[0]]
			d1 := float64(qp[1]) - lut[cp[1]]
			d2 := float64(qp[2]) - lut[cp[2]]
			d3 := float64(qp[3]) - lut[cp[3]]
			s0 += d0 * d0
			s1 += d1 * d1
			s2 += d2 * d2
			s3 += d3 * d3
		}
		sum := (s0 + s1) + (s2 + s3)
		for ; i < n; i++ {
			d := float64(q[i]) - lut[codes[i]]
			sum += d * d
		}
		return sum
	}
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		qp := (*[4]float32)(q[i : i+4])
		cp := (*[4]uint8)(codes[i : i+4])
		v0 := float64(float32(m64 + sc64*float64(cp[0])))
		v1 := float64(float32(m64 + sc64*float64(cp[1])))
		v2 := float64(float32(m64 + sc64*float64(cp[2])))
		v3 := float64(float32(m64 + sc64*float64(cp[3])))
		d0 := float64(qp[0]) - v0
		d1 := float64(qp[1]) - v1
		d2 := float64(qp[2]) - v2
		d3 := float64(qp[3]) - v3
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		v := float64(float32(m64 + sc64*float64(codes[i])))
		d := float64(q[i]) - v
		sum += d * d
	}
	return sum
}

// --- Float64 overflow/cancellation-safe exact fallbacks ----------------------

func dotF32ExactF64(a, b []float32) float64 {
	var sum float64
	for i := range a {
		fa := float64(a[i])
		fb := float64(b[i])
		if !isFiniteF64(fa) || !isFiniteF64(fb) {
			return math.NaN()
		}
		sum += fa * fb
	}
	return sum
}

func l2SqF32ExactF64(a, b []float32) float64 {
	var sum float64
	for i := range a {
		fa := float64(a[i])
		fb := float64(b[i])
		if !isFiniteF64(fa) || !isFiniteF64(fb) {
			return math.NaN()
		}
		d := fa - fb
		sum += d * d
	}
	return sum
}

func cosineF32ExactF64(qNorm, v []float32, qNormNormSq float64) (cos float64, zeroVec bool) {
	var dot, nb float64
	for i := range qNorm {
		fv := float64(v[i])
		if !isFiniteF64(fv) {
			return math.NaN(), false
		}
		dot += float64(qNorm[i]) * fv
		nb += fv * fv
	}
	if math.IsNaN(dot) || math.IsNaN(nb) {
		return math.NaN(), false
	}
	if nb <= 0 {
		return 0, true
	}
	c := dot / math.Sqrt(qNormNormSq*nb)
	if !isFiniteF64(c) {
		return math.NaN(), false
	}
	if c > 1 {
		c = 1
	} else if c < -1 {
		c = -1
	}
	return c, false
}

func dotF32U8ExactF64(q []float32, codes []uint8, minVal, scale float32) float64 {
	if !isFiniteF32(minVal) || !isFiniteF32(scale) || scale < 0 {
		return math.NaN()
	}
	m64, s64 := float64(minVal), float64(scale)
	var sum float64
	for i := range q {
		v := float64(float32(m64 + s64*float64(codes[i])))
		if !isFiniteF64(v) {
			return math.NaN()
		}
		sum += float64(q[i]) * v
	}
	return sum
}

func l2SqF32U8ExactF64(q []float32, codes []uint8, minVal, scale float32) float64 {
	if !isFiniteF32(minVal) || !isFiniteF32(scale) || scale < 0 {
		return math.NaN()
	}
	m64, s64 := float64(minVal), float64(scale)
	var sum float64
	for i := range q {
		v := float64(float32(m64 + s64*float64(codes[i])))
		if !isFiniteF64(v) {
			return math.NaN()
		}
		d := float64(q[i]) - v
		sum += d * d
	}
	return sum
}

func cosineF32U8ExactF64(qNorm []float32, codes []uint8, minVal, scale float32, qNormNormSq float64) (cos float64, zeroVec bool) {
	if !isFiniteF32(minVal) || !isFiniteF32(scale) || scale < 0 {
		return math.NaN(), false
	}
	m64, s64 := float64(minVal), float64(scale)
	var dot, nb float64
	for i := range qNorm {
		v := float64(float32(m64 + s64*float64(codes[i])))
		if !isFiniteF64(v) {
			return math.NaN(), false
		}
		dot += float64(qNorm[i]) * v
		nb += v * v
	}
	if math.IsNaN(dot) || math.IsNaN(nb) {
		return math.NaN(), false
	}
	if nb <= 0 {
		return 0, true
	}
	c := dot / math.Sqrt(qNormNormSq*nb)
	if !isFiniteF64(c) {
		return math.NaN(), false
	}
	if c > 1 {
		c = 1
	} else if c < -1 {
		c = -1
	}
	return c, false
}

// --- Unified float32 and SQ8 scoring dispatchers -----------------------------

// scoreFloat32 scores a decoded float32 delta vector against pq, reusing
// VibeDB's internal/hnsw SIMD float32 distance kernels with symmetric
// overflow/underflow float64 fallback. Any corrupt non-finite stored vector
// yields NaN so the caller's final isFiniteF32 gate fails closed.
func scoreFloat32(pq *preparedQuery, v []float32) float32 {
	switch pq.metric {
	case MetricCosine, MetricCosineSimilarity:
		dot := hnsw.DotF32(pq.qNorm, v)
		nb := hnsw.NormSqF32(v)
		var cos float64
		var zeroVec bool
		if !isFiniteF32(dot) || !isFiniteF32(nb) || (nb == 0 && !isAllZeroF32(v)) {
			cos, zeroVec = cosineF32ExactF64(pq.qNorm, v, pq.qNormNormSq)
		} else if nb <= 0 {
			zeroVec = true
		} else {
			cos = float64(dot) / math.Sqrt(pq.qNormNormSq*float64(nb))
			if cos > 1 {
				cos = 1
			} else if cos < -1 {
				cos = -1
			}
		}
		if math.IsNaN(cos) {
			return float32(math.NaN())
		}
		if pq.metric == MetricCosine {
			if zeroVec {
				return 1
			}
			d := float32(1.0 - cos)
			if d < 0 {
				return 0
			}
			if d > 2 {
				return 2
			}
			return normalizeF32Zero(d)
		}
		if zeroVec {
			return 0
		}
		return normalizeF32Zero(float32(cos))

	case MetricL2:
		l2Sq := hnsw.L2SqF32(pq.raw, v)
		if !isFiniteF32(l2Sq) {
			l2Sq64 := l2SqF32ExactF64(pq.raw, v)
			if math.IsNaN(l2Sq64) {
				return float32(math.NaN())
			}
			if l2Sq64 <= 0 {
				return 0
			}
			return clampF32Finite(math.Sqrt(l2Sq64))
		}
		if l2Sq <= 0 {
			return 0
		}
		return normalizeF32Zero(float32(math.Sqrt(float64(l2Sq))))

	case MetricInnerProduct:
		dot := hnsw.DotF32(pq.raw, v)
		if !isFiniteF32(dot) {
			exact := dotF32ExactF64(pq.raw, v)
			if math.IsNaN(exact) {
				return float32(math.NaN())
			}
			return clampF32Finite(-exact)
		}
		return normalizeF32Zero(-dot)

	case MetricDot:
		dot := hnsw.DotF32(pq.raw, v)
		if !isFiniteF32(dot) {
			exact := dotF32ExactF64(pq.raw, v)
			if math.IsNaN(exact) {
				return float32(math.NaN())
			}
			return clampF32Finite(exact)
		}
		return normalizeF32Zero(dot)

	default:
		return float32(math.NaN())
	}
}

func isAllZeroF32(v []float32) bool {
	for _, x := range v {
		if x != 0 {
			return false
		}
	}
	return true
}

// scoreSQ8 scores an unsigned 8-bit affine quantized delta vector
// v_hat[j] = float32(float64(minVal) + float64(scale)*float64(codes[j]))
// directly from zero-copy mmap bytes without dequantizing into a float32 slab.
// Any corrupt non-finite metadata yields NaN so the caller's final isFiniteF32
// gate fails closed.
func scoreSQ8(pq *preparedQuery, codes []uint8, minVal, scale float32) float32 {
	if !isFiniteF32(minVal) || !isFiniteF32(scale) || scale < 0 {
		return float32(math.NaN())
	}
	dim := len(codes)
	m64 := float64(minVal)
	s64 := float64(scale)

	switch pq.metric {
	case MetricCosine, MetricCosineSimilarity:
		var cos float64
		var zeroVec bool
		if scale == 0 {
			if m64 == 0 {
				zeroVec = true
			} else {
				dot := m64 * pq.sumQNorm
				vNorm := math.Abs(m64) * math.Sqrt(float64(dim))
				cos = dot / (math.Sqrt(pq.qNormNormSq) * vNorm)
				if cos > 1 {
					cos = 1
				} else if cos < -1 {
					cos = -1
				}
			}
		} else {
			p, sumC, sumC2 := dotAndStatsF32U8(pq.qNorm, codes)
			d64 := float64(dim)
			t1 := m64 * pq.sumQNorm
			t2 := s64 * p
			dot := t1 + t2
			dotScale := math.Abs(t1) + math.Abs(t2)
			normSq := d64*m64*m64 + 2.0*m64*s64*float64(sumC) + s64*s64*float64(sumC2)
			energy := d64*m64*m64 + s64*s64*float64(sumC2)
			if !isFiniteF64(dot) || !isFiniteF64(normSq) ||
				normSq <= 1e-6*energy ||
				(dotScale > 0 && math.Abs(dot) <= 1e-4*dotScale) {
				cos, zeroVec = cosineF32U8ExactF64(pq.qNorm, codes, minVal, scale, pq.qNormNormSq)
			} else {
				cos = dot / math.Sqrt(pq.qNormNormSq*normSq)
				if cos > 1 {
					cos = 1
				} else if cos < -1 {
					cos = -1
				}
			}
		}
		if math.IsNaN(cos) {
			return float32(math.NaN())
		}
		if pq.metric == MetricCosine {
			if zeroVec {
				return 1
			}
			d := float32(1.0 - cos)
			if d < 0 {
				return 0
			}
			if d > 2 {
				return 2
			}
			return normalizeF32Zero(d)
		}
		if zeroVec {
			return 0
		}
		return normalizeF32Zero(float32(cos))

	case MetricL2:
		l2Sq := l2SqF32U8(pq.raw, codes, minVal, scale)
		if !isFiniteF64(l2Sq) {
			l2Sq = l2SqF32U8ExactF64(pq.raw, codes, minVal, scale)
			if math.IsNaN(l2Sq) {
				return float32(math.NaN())
			}
		}
		if l2Sq <= 0 {
			return 0
		}
		return clampF32Finite(math.Sqrt(l2Sq))

	case MetricInnerProduct, MetricDot:
		var dot float64
		if scale == 0 {
			dot = m64 * pq.sumQ
		} else {
			p := dotF32U8(pq.raw, codes)
			t1 := m64 * pq.sumQ
			t2 := s64 * p
			dot = t1 + t2
			dotScale := math.Abs(t1) + math.Abs(t2)
			if !isFiniteF64(dot) || (dotScale > 0 && math.Abs(dot) <= 1e-4*dotScale) {
				dot = dotF32U8ExactF64(pq.raw, codes, minVal, scale)
				if math.IsNaN(dot) {
					return float32(math.NaN())
				}
			}
		}
		if pq.metric == MetricInnerProduct {
			return clampF32Finite(-dot)
		}
		return clampF32Finite(dot)

	default:
		return float32(math.NaN())
	}
}
