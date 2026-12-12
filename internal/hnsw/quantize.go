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
	invNorm := float32(1.0 / math.Sqrt(normSq))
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
