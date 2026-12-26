package hnsw

import "math"

// sq8Meta stores the 16-byte per-vector affine quantization parameters for a
// vector reconstructed as v_hat[i] = offset + scale * int8(code[i]),
// with int8(code[i]) in [-127, 127].
type sq8Meta struct {
	offset  float32 // midpoint (min + max) / 2
	scale   float32 // (max - min) / 254
	sumR    float32 // scale * sum(int8(code[i]))
	normSqR float32 // scale^2 * sum(int8(code[i])^2)
}

const sq8MetaBytes = 16

// quantizeSQ8Signed encodes src into dst as centered two's-complement int8
// values in [-127, 127] and returns the exact affine metadata for fast
// distance reconstruction across Cosine, InnerProduct, and L2 metrics.
// Zero allocations: dst must have len(dst) >= len(src).
func quantizeSQ8Signed(src []float32, dst []byte) sq8Meta {
	n := len(src)
	if n == 0 {
		return sq8Meta{}
	}
	minV := float64(src[0])
	maxV := minV
	for i := 1; i < n; i++ {
		v := float64(src[i])
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	mid := 0.5 * (minV + maxV)
	span := maxV - minV
	if span <= 0 || math.IsNaN(span) || math.IsInf(span, 0) {
		clear(dst[:n])
		return sq8Meta{offset: float32(mid)}
	}
	scale64 := span / 254.0
	invScale := 254.0 / span

	var sumQ int64
	var sumQ2 int64
	for i := 0; i < n; i++ {
		qf := math.Round((float64(src[i]) - mid) * invScale)
		if qf > 127 {
			qf = 127
		} else if qf < -127 {
			qf = -127
		}
		qi := int8(qf)
		dst[i] = byte(qi)
		q64 := int64(qi)
		sumQ += q64
		sumQ2 += q64 * q64
	}
	return sq8Meta{
		offset:  float32(mid),
		scale:   float32(scale64),
		sumR:    float32(scale64 * float64(sumQ)),
		normSqR: float32(scale64 * scale64 * float64(sumQ2)),
	}
}

// normalizeUnit projects the quantized reconstructed vector v_hat = offset + scale*code
// exactly onto the unit hypersphere (||v_hat|| = 1) by rescaling its metadata in O(1),
// eliminating radial quantization norm bias for MetricCosine with zero extra search cost.
func (m sq8Meta) normalizeUnit(dim int) sq8Meta {
	o := float64(m.offset)
	sumR := float64(m.sumR)
	normSqR := float64(m.normSqR)
	normSq := float64(dim)*o*o + 2*o*sumR + normSqR
	if normSq <= 0 || math.IsNaN(normSq) || math.IsInf(normSq, 0) {
		return m
	}
	invNorm := 1.0 / math.Sqrt(normSq)
	return sq8Meta{
		offset:  float32(o * invNorm),
		scale:   float32(float64(m.scale) * invNorm),
		sumR:    float32(sumR * invNorm),
		normSqR: float32(normSqR * invNorm * invNorm),
	}
}

// QuantizeSQ8Uint8 encodes src into unsigned 8-bit codes in [0, 255] using
// per-vector affine scaling v_hat[i] = minVal + scale*dst[i].
// Useful for callers interoperating directly with DotSQ8 / L2SqSQ8.
// Zero allocations: dst must have len(dst) >= len(src).
func QuantizeSQ8Uint8(src []float32, dst []uint8) (minVal, scale float32) {
	n := len(src)
	if n == 0 {
		return 0, 0
	}
	minV := float64(src[0])
	maxV := minV
	for i := 1; i < n; i++ {
		v := float64(src[i])
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	span := maxV - minV
	if span <= 0 || math.IsNaN(span) || math.IsInf(span, 0) {
		clear(dst[:n])
		return float32(minV), 0
	}
	scale64 := span / 255.0
	invScale := 255.0 / span
	for i := 0; i < n; i++ {
		qf := math.Round((float64(src[i]) - minV) * invScale)
		if qf < 0 {
			qf = 0
		} else if qf > 255 {
			qf = 255
		}
		dst[i] = uint8(qf)
	}
	return float32(minV), float32(scale64)
}

// normalizeL2Into writes the L2-normalized unit vector of src into dst.
// If src has zero norm, dst is zeroed. Zero allocations.
func normalizeL2Into(src, dst []float32) {
	n := len(src)
	normSq := float64(NormSqF32(src))
	if normSq <= 0 || math.IsNaN(normSq) || math.IsInf(normSq, 0) {
		// Fallback to float64 accumulation in case float32 normSq overflowed or underflowed.
		var sum64 float64
		for i := 0; i < n; i++ {
			v := float64(src[i])
			sum64 += v * v
		}
		normSq = sum64
		if normSq <= 0 {
			clear(dst[:n])
			return
		}
	}
	invNorm64 := 1.0 / math.Sqrt(normSq)
	invNorm := float32(invNorm64)
	if math.IsInf(float64(invNorm), 0) || math.IsNaN(float64(invNorm)) {
		for i := 0; i < n; i++ {
			dst[i] = float32(float64(src[i]) * invNorm64)
		}
		return
	}
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = src[i] * invNorm
		dst[i+1] = src[i+1] * invNorm
		dst[i+2] = src[i+2] * invNorm
		dst[i+3] = src[i+3] * invNorm
	}
	for ; i < n; i++ {
		dst[i] = src[i] * invNorm
	}
}

// sq4Meta stores the compact 8-byte per-vector affine quantization parameters for a
// 4-bit vector reconstructed as v_hat[i] = minVal + scale * nibble[i],
// where nibble[i] is an unsigned 4-bit integer in [0, 15].
type sq4Meta struct {
	minVal float32
	scale  float32
}

const sq4MetaBytes = 8

// sq4PackedLen returns the byte length required to pack dim 4-bit codes
// (2 coordinates per byte: even coordinate in low nibble, odd in high nibble).
func sq4PackedLen(dim int) int {
	return (dim + 1) / 2
}

// QuantizeSQ4 encodes src into packed 4-bit unsigned codes in [0, 15] written to
// dst[:(len(src)+1)/2] (even dim in low nibble, odd dim in high nibble, zero-padded
// high nibble if len(src) is odd) using MSE-optimal clipped affine quantization
// with closed-form least-squares (minVal, scale) refit.
// Reconstructed coordinates satisfy v_hat[i] = minVal + scale * nibble[i].
// Zero allocations: dst must have len(dst) >= (len(src)+1)/2.
func QuantizeSQ4(src []float32, dst []byte) (minVal, scale float32) {
	m := quantizeSQ4Meta(src, dst, false)
	return m.minVal, m.scale
}

// DecompressSQ4 decodes packed 4-bit SQ4 codes into dst[:dim] using
// dst[i] = minVal + scale * nibble[i]. Zero allocations.
func DecompressSQ4(packed []byte, dim int, minVal, scale float32, dst []float32) {
	if dim <= 0 {
		return
	}
	j := 0
	i := 0
	for ; i+1 < dim; i += 2 {
		b := packed[j]
		dst[i] = minVal + scale*float32(b&0x0F)
		dst[i+1] = minVal + scale*float32(b>>4)
		j++
	}
	if i < dim {
		dst[i] = minVal + scale*float32(packed[j]&0x0F)
	}
}

// quantizeSQ4Meta encodes src into packed 4-bit nibbles in dst[:sq4PackedLen(len(src))]
// and returns the 8-byte (minVal, scale) metadata. When normalizeUnit is true
// (MetricCosine), (minVal, scale) is rescaled in O(1) so ||v_hat||_2 == 1 exactly,
// eliminating radial 4-bit quantization norm bias at zero extra RAM or search cost.
// Zero allocations.
func quantizeSQ4Meta(src []float32, dst []byte, normalizeUnit bool) sq4Meta {
	n := len(src)
	if n == 0 {
		return sq4Meta{}
	}
	packedLen := sq4PackedLen(n)

	minV := float64(src[0])
	maxV := minV
	var sumX, sumX2 float64
	for i := 0; i < n; i++ {
		v := float64(src[i])
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
		sumX += v
		sumX2 += v * v
	}

	span := maxV - minV
	if span <= 0 || math.IsNaN(span) || math.IsInf(span, 0) {
		clear(dst[:packedLen])
		lo := minV
		if normalizeUnit && lo != 0 {
			lo = math.Copysign(1.0/math.Sqrt(float64(n)), lo)
		}
		return sq4Meta{minVal: float32(lo), scale: 0}
	}

	// Evaluate full [minV, maxV] plus Gaussian/sub-Gaussian optimal clipping ranges
	// (Max 1960: ±2.514*sigma minimizes MSE for 16-level uniform scalar quantization)
	// and pick the range with the lowest reconstruction MSE.
	nf := float64(n)
	mean := sumX / nf
	variance := sumX2/nf - mean*mean
	if variance < 0 {
		variance = 0
	}
	sigma := math.Sqrt(variance)

	var candLo [4]float64
	var candHi [4]float64
	numCand := 1
	candLo[0] = minV
	candHi[0] = maxV
	if n >= 32 && sigma > 0 {
		for _, mult := range [3]float64{2.514, 2.85, 3.20} {
			lo := mean - mult*sigma
			hi := mean + mult*sigma
			if lo < minV {
				lo = minV
			}
			if hi > maxV {
				hi = maxV
			}
			if hi > lo && (lo > minV || hi < maxV) {
				candLo[numCand] = lo
				candHi[numCand] = hi
				numCand++
			}
		}
	}

	bestLo := candLo[0]
	bestScale := (candHi[0] - candLo[0]) / 15.0
	bestMSE := math.Inf(1)

	for c := 0; c < numCand; c++ {
		lo := candLo[c]
		hi := candHi[c]
		sc := (hi - lo) / 15.0
		invSc := 15.0 / (hi - lo)
		var mse float64
		for i := 0; i < n; i++ {
			v := float64(src[i])
			qf := math.Round((v - lo) * invSc)
			if qf < 0 {
				qf = 0
			} else if qf > 15 {
				qf = 15
			}
			diff := v - (lo + sc*qf)
			mse += diff * diff
		}
		if mse < bestMSE {
			bestMSE = mse
			bestLo = lo
			bestScale = sc
		}
	}

	// 2-step affine Lloyd-Max coordinate descent: assign nibbles using current
	// (lo, scale), then solve exact closed-form ordinary least squares (OLS) for
	// optimal (lo, scale) minimizing ||src - (lo + scale*code)||_2^2.
	lo := bestLo
	sc := bestScale
	var sumC, sumC2 float64
	for iter := 0; iter < 2; iter++ {
		if sc <= 0 {
			break
		}
		invSc := 1.0 / sc
		sumC = 0
		sumC2 = 0
		var sumXC float64
		j := 0
		i := 0
		for ; i+1 < n; i += 2 {
			v0 := float64(src[i])
			q0 := math.Round((v0 - lo) * invSc)
			if q0 < 0 {
				q0 = 0
			} else if q0 > 15 {
				q0 = 15
			}
			v1 := float64(src[i+1])
			q1 := math.Round((v1 - lo) * invSc)
			if q1 < 0 {
				q1 = 0
			} else if q1 > 15 {
				q1 = 15
			}
			dst[j] = byte(q0) | (byte(q1) << 4)
			j++
			sumC += q0 + q1
			sumC2 += q0*q0 + q1*q1
			sumXC += v0*q0 + v1*q1
		}
		if i < n {
			v0 := float64(src[i])
			q0 := math.Round((v0 - lo) * invSc)
			if q0 < 0 {
				q0 = 0
			} else if q0 > 15 {
				q0 = 15
			}
			// Odd dim: high nibble is strictly zero-padded.
			dst[j] = byte(q0)
			sumC += q0
			sumC2 += q0 * q0
			sumXC += v0 * q0
		}

		denom := nf*sumC2 - sumC*sumC
		if denom > 0 {
			nextSc := (nf*sumXC - sumX*sumC) / denom
			if nextSc > 0 && !math.IsNaN(nextSc) && !math.IsInf(nextSc, 0) {
				nextLo := (sumX - nextSc*sumC) / nf
				if !math.IsNaN(nextLo) && !math.IsInf(nextLo, 0) {
					lo = nextLo
					sc = nextSc
				}
			}
		}
	}

	if normalizeUnit {
		normSq := nf*lo*lo + 2.0*lo*sc*sumC + sc*sc*sumC2
		if normSq > 0 && !math.IsNaN(normSq) && !math.IsInf(normSq, 0) {
			invNorm := 1.0 / math.Sqrt(normSq)
			lo *= invNorm
			sc *= invNorm
		}
	}

	if sc < 0 {
		sc = 0
	}
	return sq4Meta{
		minVal: float32(lo),
		scale:  float32(sc),
	}
}

// quantizeQuerySymI8Split symmetrically quantizes a float32 query to signed int8
// values in [-127, 127], split into even-indexed (0, 2, ...) and odd-indexed (1, 3, ...)
// byte slices matching packed SQ4 nibble lanes.
// Returns ok=false if the query is zero or strongly off-center (where direct float32
// asymmetric scoring avoids precision loss). Zero allocations.
func quantizeQuerySymI8Split(src []float32, dstEven, dstOdd []byte) (scale, sumQ, scaledSumQ8 float32, ok bool) {
	n := len(src)
	if n == 0 {
		return 0, 0, 0, false
	}
	minV := float64(src[0])
	maxV := minV
	var sum64 float64
	for i := 0; i < n; i++ {
		v := float64(src[i])
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
		sum64 += v
	}
	sumQ = float32(sum64)
	maxAbs := math.Abs(minV)
	if a := math.Abs(maxV); a > maxAbs {
		maxAbs = a
	}
	span := maxV - minV
	if maxAbs <= 0 || span <= 0 || math.IsNaN(maxAbs) || math.IsInf(maxAbs, 0) || maxAbs > 0.75*span {
		return 0, sumQ, 0, false
	}

	scale64 := maxAbs / 127.0
	invScale := 127.0 / maxAbs
	var sumQ8 int64
	j := 0
	i := 0
	for ; i+1 < n; i += 2 {
		q0 := math.Round(float64(src[i]) * invScale)
		if q0 > 127 {
			q0 = 127
		} else if q0 < -127 {
			q0 = -127
		}
		q1 := math.Round(float64(src[i+1]) * invScale)
		if q1 > 127 {
			q1 = 127
		} else if q1 < -127 {
			q1 = -127
		}
		qi0 := int8(q0)
		qi1 := int8(q1)
		dstEven[j] = byte(qi0)
		dstOdd[j] = byte(qi1)
		j++
		sumQ8 += int64(qi0) + int64(qi1)
	}
	if i < n {
		q0 := math.Round(float64(src[i]) * invScale)
		if q0 > 127 {
			q0 = 127
		} else if q0 < -127 {
			q0 = -127
		}
		qi0 := int8(q0)
		dstEven[j] = byte(qi0)
		dstOdd[j] = 0
		sumQ8 += int64(qi0)
	}
	return float32(scale64), sumQ, float32(scale64 * float64(sumQ8)), true
}
