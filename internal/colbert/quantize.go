package colbert

import "math"

// QuantizeTokenSQ8 encodes one dim-length float32 token into two's-complement
// int8 bytes in [-127, 127] stored in dst[:stride] (zero-padding dst[dim:stride]).
// Zero allocations.
func QuantizeTokenSQ8(src []float32, dst []byte) SQ8Meta {
	n := len(src)
	if n == 0 {
		clear(dst)
		return SQ8Meta{}
	}
	lo, hi, ok := tokenRange(src)
	if !ok {
		clear(dst)
		return SQ8Meta{}
	}
	if lo == hi {
		clear(dst)
		return SQ8Meta{Offset: src[0]}
	}
	minV, maxV := float64(lo), float64(hi)
	mid := 0.5 * (minV + maxV)
	span := maxV - minV
	scale64 := span / 254.0
	invScale := 254.0 / span

	var sumQ int64
	for i := 0; i < n; i++ {
		qf := math.Round((float64(src[i]) - mid) * invScale)
		if qf > 127 {
			qf = 127
		} else if !(qf >= -127) {
			qf = -127
		}
		qi := int8(qf)
		dst[i] = byte(qi)
		sumQ += int64(qi)
	}
	if len(dst) > n {
		clear(dst[n:])
	}
	return SQ8Meta{
		Offset: float32(mid),
		Scale:  float32(scale64),
		SumR:   float32(scale64 * float64(sumQ)),
	}
}

// QuantizeTokensSQ8Into batch-quantizes nTokens packed float32 tokens into
// strided SQ8 codes and metadata with 0 allocations.
func QuantizeTokensSQ8Into(tokens []float32, dim, stride int, dstCodes []byte, dstMeta []SQ8Meta) {
	nTok := len(tokens) / dim
	for t := 0; t < nTok; t++ {
		src := tokens[t*dim : (t+1)*dim]
		dst := dstCodes[t*stride : (t+1)*stride]
		dstMeta[t] = QuantizeTokenSQ8(src, dst)
	}
}

// QuantizeToken2Bit encodes one dim-length float32 token into two contiguous
// bitplanes (dstHi, dstLo of length planeBytes) representing 4 uniform levels
// {0, 1, 2, 3} centered on the token's mean ± 1.5*std (Gaussian-optimal uniform
// 2-bit Lloyd-Max quantizer). Unused trailing bits >= dim are guaranteed 0.
// Zero allocations.
func QuantizeToken2Bit(src []float32, dstHi, dstLo []byte) Q2Meta {
	clear(dstHi)
	clear(dstLo)
	n := len(src)
	if n == 0 {
		return Q2Meta{}
	}
	var sum, sumSq float64
	for i := 0; i < n; i++ {
		v := float64(src[i])
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return Q2Meta{}
		}
		sum += v
		sumSq += v * v
	}
	invN := 1.0 / float64(n)
	mean := sum * invN
	variance := sumSq*invN - mean*mean
	if math.IsNaN(variance) || math.IsInf(variance, 0) {
		return Q2Meta{}
	}
	if variance <= 1e-24 {
		return Q2Meta{Offset: float32(mean)}
	}
	std := math.Sqrt(variance)
	// Uniform 4-level Lloyd-Max step for Gaussian embeddings is ~0.9957*std.
	scale := 0.9957 * std
	offset := mean - 1.5*scale
	invScale := 1.0 / scale

	var sumCode int
	for i := 0; i < n; i++ {
		q := int(math.Floor((float64(src[i])-offset)*invScale + 0.5))
		if q < 0 {
			q = 0
		} else if q > 3 {
			q = 3
		}
		sumCode += q
		byteIdx := i >> 3
		bitMask := byte(1 << (uint(i) & 7))
		if (q & 2) != 0 {
			dstHi[byteIdx] |= bitMask
		}
		if (q & 1) != 0 {
			dstLo[byteIdx] |= bitMask
		}
	}
	return Q2Meta{
		Offset:  float32(offset),
		Scale:   float32(scale),
		SumCode: float32(sumCode),
	}
}

// QuantizeTokenBinary encodes one dim-length float32 token into a 1-bit sign
// bitplane (bit k = 1 iff src[k] >= 0) stored in dst[:planeBytes], returning
// the L1-mean magnitude scale sum(|src[k]|)/dim for inner-product reconstruction:
//
//	dot(q, d) ≈ qScale * dScale * (dim - 2*Hamming(qBits, dBits))
//
// Unused trailing bits >= dim are guaranteed 0. Zero allocations.
func QuantizeTokenBinary(src []float32, dst []byte) float32 {
	clear(dst)
	n := len(src)
	if n == 0 {
		return 0
	}
	// Keep the scale reduction in input order. Any nonfinite input
	// propagates through the nonnegative sum.
	var absSum float64
	for _, v := range src {
		absSum += math.Abs(float64(v))
	}
	if math.IsNaN(absSum) || math.IsInf(absSum, 0) {
		return 0
	}
	full := n &^ 7
	packSigns(src[:full], dst)
	packSignsScalar(src[full:], dst[full/8:])
	return float32(absSum / float64(n))
}

func packSignsScalar(src []float32, dst []byte) {
	for i, v := range src {
		if v >= 0 {
			dst[i>>3] |= 1 << uint(i&7)
		}
	}
}

func extendRange(src []float32, lo, hi float32) (float32, float32, bool) {
	if !isFiniteF32(lo) || !isFiniteF32(hi) {
		return 0, 0, false
	}
	for _, v := range src {
		if !isFiniteF32(v) {
			return 0, 0, false
		}
		if v < lo {
			lo = v
		}
		if v > hi {
			hi = v
		}
	}
	return lo, hi, true
}
