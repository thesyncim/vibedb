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
)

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

func clampF32Finite(v float64) float32 {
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

// l2SqF32U8 computes sum((q[i] - (minVal + scale*float32(codes[i])))^2) directly
// against unsigned 8-bit SQ8 codes without an intermediate dequantization
// buffer and without quadratic cancellation on near-identical vectors.
// Runs with 0 allocs/op.
func l2SqF32U8(q []float32, codes []uint8, minVal, scale float32) float64 {
	return l2SqF32U8Impl(q, codes, minVal, scale)
}

// --- Portable 4x-unrolled scalar reference kernels ---------------------------

func dotF32U8Scalar(q []float32, codes []uint8) float64 {
	n := len(q)
	if len(codes) < n {
		n = len(codes)
	}
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += float64(q[i]) * float64(codes[i])
		s1 += float64(q[i+1]) * float64(codes[i+1])
		s2 += float64(q[i+2]) * float64(codes[i+2])
		s3 += float64(q[i+3]) * float64(codes[i+3])
	}
	sum := (s0 + s1) + (s2 + s3)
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
	var s0, s1, s2, s3 float64
	var c1a, c1b uint64
	var c2a, c2b uint64
	i := 0
	for ; i+4 <= n; i += 4 {
		u0 := uint64(codes[i])
		u1 := uint64(codes[i+1])
		u2 := uint64(codes[i+2])
		u3 := uint64(codes[i+3])
		s0 += float64(q[i]) * float64(u0)
		s1 += float64(q[i+1]) * float64(u1)
		s2 += float64(q[i+2]) * float64(u2)
		s3 += float64(q[i+3]) * float64(u3)
		c1a += u0 + u1
		c1b += u2 + u3
		c2a += u0*u0 + u1*u1
		c2b += u2*u2 + u3*u3
	}
	dot = (s0 + s1) + (s2 + s3)
	sumC = c1a + c1b
	sumC2 = c2a + c2b
	for ; i < n; i++ {
		u := uint64(codes[i])
		dot += float64(q[i]) * float64(u)
		sumC += u
		sumC2 += u * u
	}
	return dot, sumC, sumC2
}

func l2SqF32U8Scalar(q []float32, codes []uint8, minVal, scale float32) float64 {
	n := len(q)
	if len(codes) < n {
		n = len(codes)
	}
	m64, sc64 := float64(minVal), float64(scale)
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		d0 := float64(q[i]) - (m64 + sc64*float64(codes[i]))
		d1 := float64(q[i+1]) - (m64 + sc64*float64(codes[i+1]))
		d2 := float64(q[i+2]) - (m64 + sc64*float64(codes[i+2]))
		d3 := float64(q[i+3]) - (m64 + sc64*float64(codes[i+3]))
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		d := float64(q[i]) - (m64 + sc64*float64(codes[i]))
		sum += d * d
	}
	return sum
}

// --- Float64 overflow/cancellation-safe exact fallbacks ----------------------

func dotF32ExactF64(a, b []float32) float64 {
	var sum float64
	for i := range a {
		sum += float64(a[i]) * float64(b[i])
	}
	return sum
}

func l2SqF32ExactF64(a, b []float32) float64 {
	var sum float64
	for i := range a {
		d := float64(a[i]) - float64(b[i])
		sum += d * d
	}
	return sum
}

func cosineF32ExactF64(qNorm, v []float32, qNormNormSq float64) (cos float64, zeroVec bool) {
	var dot, nb float64
	for i := range qNorm {
		fv := float64(v[i])
		dot += float64(qNorm[i]) * fv
		nb += fv * fv
	}
	if nb <= 0 {
		return 0, true
	}
	c := dot / math.Sqrt(qNormNormSq*nb)
	if c > 1 {
		c = 1
	} else if c < -1 {
		c = -1
	}
	return c, false
}

func dotF32U8ExactF64(q []float32, codes []uint8, minVal, scale float32) float64 {
	m64, s64 := float64(minVal), float64(scale)
	var sum float64
	for i := range q {
		v := float64(float32(m64 + s64*float64(codes[i])))
		sum += float64(q[i]) * v
	}
	return sum
}

func l2SqF32U8ExactF64(q []float32, codes []uint8, minVal, scale float32) float64 {
	m64, s64 := float64(minVal), float64(scale)
	var sum float64
	for i := range q {
		v := float64(float32(m64 + s64*float64(codes[i])))
		d := float64(q[i]) - v
		sum += d * d
	}
	return sum
}

func cosineF32U8ExactF64(qNorm []float32, codes []uint8, minVal, scale float32, qNormNormSq float64) (cos float64, zeroVec bool) {
	m64, s64 := float64(minVal), float64(scale)
	var dot, nb float64
	for i := range qNorm {
		v := float64(float32(m64 + s64*float64(codes[i])))
		dot += float64(qNorm[i]) * v
		nb += v * v
	}
	if nb <= 0 {
		return 0, true
	}
	c := dot / math.Sqrt(qNormNormSq*nb)
	if c > 1 {
		c = 1
	} else if c < -1 {
		c = -1
	}
	return c, false
}

// --- Unified float32 and SQ8 scoring dispatchers -----------------------------

// scoreFloat32 scores a decoded float32 delta vector against pq, reusing
// VibeDB's internal/hnsw SIMD float32 distance kernels with overflow-safe
// float64 fallback so non-finite scores can never enter the top-K heap.
func scoreFloat32(pq *preparedQuery, v []float32) float32 {
	switch pq.metric {
	case MetricCosine:
		d := hnsw.CosineF32(pq.qNorm, v)
		if !isFiniteF32(d) {
			cos, zeroVec := cosineF32ExactF64(pq.qNorm, v, pq.qNormNormSq)
			if zeroVec {
				return 1
			}
			d = float32(1.0 - cos)
		}
		if d < 0 {
			return 0
		}
		if d > 2 {
			return 2
		}
		return normalizeF32Zero(d)

	case MetricCosineSimilarity:
		dot := hnsw.DotF32(pq.qNorm, v)
		nb := hnsw.NormSqF32(v)
		if !isFiniteF32(dot) || !isFiniteF32(nb) || (nb == 0 && !isAllZeroF32(v)) {
			cos, zeroVec := cosineF32ExactF64(pq.qNorm, v, pq.qNormNormSq)
			if zeroVec {
				return 0
			}
			return normalizeF32Zero(float32(cos))
		}
		if nb <= 0 {
			return 0
		}
		cos := float64(dot) / math.Sqrt(pq.qNormNormSq*float64(nb))
		if cos > 1 {
			cos = 1
		} else if cos < -1 {
			cos = -1
		}
		return normalizeF32Zero(float32(cos))

	case MetricL2:
		l2Sq := hnsw.L2SqF32(pq.raw, v)
		if !isFiniteF32(l2Sq) {
			l2Sq64 := l2SqF32ExactF64(pq.raw, v)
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
			return clampF32Finite(-dotF32ExactF64(pq.raw, v))
		}
		return normalizeF32Zero(-dot)

	case MetricDot:
		dot := hnsw.DotF32(pq.raw, v)
		if !isFiniteF32(dot) {
			return clampF32Finite(dotF32ExactF64(pq.raw, v))
		}
		return normalizeF32Zero(dot)

	default:
		return 0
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
func scoreSQ8(pq *preparedQuery, codes []uint8, minVal, scale float32) float32 {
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
			dot := m64*pq.sumQNorm + s64*p
			normSq := d64*m64*m64 + 2.0*m64*s64*float64(sumC) + s64*s64*float64(sumC2)
			energy := d64*m64*m64 + s64*s64*float64(sumC2)
			if !isFiniteF64(dot) || !isFiniteF64(normSq) || normSq <= 1e-6*energy {
				cos, zeroVec = cosineF32U8ExactF64(pq.qNorm, codes, minVal, scale, pq.qNormNormSq)
			} else if normSq <= 0 {
				zeroVec = true
			} else {
				cos = dot / math.Sqrt(pq.qNormNormSq*normSq)
				if cos > 1 {
					cos = 1
				} else if cos < -1 {
					cos = -1
				}
			}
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
		}
		if l2Sq <= 0 {
			return 0
		}
		return clampF32Finite(math.Sqrt(l2Sq))

	case MetricInnerProduct:
		var dot float64
		if scale == 0 {
			dot = m64 * pq.sumQ
		} else {
			p := dotF32U8(pq.raw, codes)
			dot = m64*pq.sumQ + s64*p
			if !isFiniteF64(dot) {
				dot = dotF32U8ExactF64(pq.raw, codes, minVal, scale)
			}
		}
		return clampF32Finite(-dot)

	case MetricDot:
		var dot float64
		if scale == 0 {
			dot = m64 * pq.sumQ
		} else {
			p := dotF32U8(pq.raw, codes)
			dot = m64*pq.sumQ + s64*p
			if !isFiniteF64(dot) {
				dot = dotF32U8ExactF64(pq.raw, codes, minVal, scale)
			}
		}
		return clampF32Finite(dot)

	default:
		return 0
	}
}
