package hnsw

import "math"

// Dispatch hooks overridden in distance_arm64.go (NEON) and distance_amd64.go
// (AVX2+FMA) when GOEXPERIMENT=simd is enabled.
var (
	dotF32Impl           = dotF32Scalar
	l2SqF32Impl          = l2SqF32Scalar
	cosineF32Impl        = cosineF32Scalar
	normSqF32Impl        = normSqF32Scalar
	dotSQ8Impl           = dotSQ8Scalar
	l2SqSQ8Impl          = l2SqSQ8Scalar
	dotSQ8SignedByteImpl = dotSQ8SignedByteScalar
	dotF32SQ8SignedImpl  = dotF32SQ8SignedScalar
	l2SqF32SQ8SignedImpl = l2SqF32SQ8SignedScalar
)

// DotF32 computes the inner product sum(a[i]*b[i]) for float32 slices.
// Runs with 0 allocs/op using NEON on arm64, AVX2+FMA on amd64, or 4x-unrolled scalar fallback.
func DotF32(a, b []float32) float32 {
	return dotF32Impl(a, b)
}

// L2SqF32 computes the squared Euclidean distance sum((a[i]-b[i])^2) for float32 slices.
// Runs with 0 allocs/op.
func L2SqF32(a, b []float32) float32 {
	return l2SqF32Impl(a, b)
}

// CosineF32 computes the cosine distance 1 - (a·b)/(||a||*||b||) in a single fused pass.
// Returns 1 if either vector has zero norm, and clamps rounding noise to [0, 2].
// Runs with 0 allocs/op.
func CosineF32(a, b []float32) float32 {
	return cosineF32Impl(a, b)
}

// NormSqF32 computes the squared Euclidean norm sum(a[i]^2) for a float32 slice.
// Runs with 0 allocs/op.
func NormSqF32(a []float32) float32 {
	return normSqF32Impl(a)
}

// DotSQ8 computes the exact unsigned 8-bit integer dot product sum(uint32(a[i])*uint32(b[i])).
// Overflow-free up to 65,536 dimensions (max 65536*255*255 < 2^32).
// Runs with 0 allocs/op.
func DotSQ8(a, b []uint8) uint32 {
	return dotSQ8Impl(a, b)
}

// L2SqSQ8 computes the exact unsigned 8-bit squared L2 distance sum((int32(a[i])-int32(b[i]))^2).
// Overflow-free up to 65,536 dimensions.
// Runs with 0 allocs/op.
func L2SqSQ8(a, b []uint8) uint32 {
	return l2SqSQ8Impl(a, b)
}

// dotSQ8SignedBytes computes the exact signed dot product of two byte slices
// whose bytes encode two's-complement int8 values in [-127, 127].
// Storing codes as []byte avoids unsafe conversions during serialization and LZ4 I/O
// while enabling single-instruction pair-accumulation on ARM64 NEON (ADDP) and AVX2 (VPMADDWD).
func dotSQ8SignedBytes(a, b []byte) int32 {
	return dotSQ8SignedByteImpl(a, b)
}

// dotF32SQ8SignedBytes computes sum(q[i] * float32(int8(code[i]))) for asymmetric
// exact-query reranking in pure SQ8 mode. Runs with 0 allocs/op.
func dotF32SQ8SignedBytes(q []float32, code []byte) float32 {
	return dotF32SQ8SignedImpl(q, code)
}

// l2SqF32SQ8SignedBytes computes sum((q[i] - (offset + scale*float32(int8(code[i]))))^2)
// for asymmetric exact-query L2 reranking in pure SQ8 mode. Runs with 0 allocs/op.
func l2SqF32SQ8SignedBytes(q []float32, code []byte, offset, scale float32) float32 {
	return l2SqF32SQ8SignedImpl(q, code, offset, scale)
}

func finalizeCosineF32(dot, na, nb float64) float32 {
	denom := math.Sqrt(na * nb)
	if denom == 0 {
		return 1
	}
	cos := dot / denom
	if cos > 1 {
		cos = 1
	} else if cos < -1 {
		cos = -1
	}
	return float32(1 - cos)
}

// --- Portable 4x-unrolled scalar reference kernels ---------------------------

func dotF32Scalar(a, b []float32) float32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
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

func l2SqF32Scalar(a, b []float32) float32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= n; i += 4 {
		d0 := a[i] - b[i]
		d1 := a[i+1] - b[i+1]
		d2 := a[i+2] - b[i+2]
		d3 := a[i+3] - b[i+3]
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
	}
	sum := float64(s0) + float64(s1) + float64(s2) + float64(s3)
	for ; i < n; i++ {
		d := float64(a[i]) - float64(b[i])
		sum += d * d
	}
	return float32(sum)
}

func cosineF32Scalar(a, b []float32) float32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var dot0, dot1, na0, na1, nb0, nb1 float64
	i := 0
	for ; i+2 <= n; i += 2 {
		a0, b0 := float64(a[i]), float64(b[i])
		a1, b1 := float64(a[i+1]), float64(b[i+1])
		dot0 += a0 * b0
		dot1 += a1 * b1
		na0 += a0 * a0
		na1 += a1 * a1
		nb0 += b0 * b0
		nb1 += b1 * b1
	}
	dot := dot0 + dot1
	na := na0 + na1
	nb := nb0 + nb1
	for ; i < n; i++ {
		av, bv := float64(a[i]), float64(b[i])
		dot += av * bv
		na += av * av
		nb += bv * bv
	}
	return finalizeCosineF32(dot, na, nb)
}

func normSqF32Scalar(a []float32) float32 {
	n := len(a)
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= n; i += 4 {
		v0, v1, v2, v3 := a[i], a[i+1], a[i+2], a[i+3]
		s0 += v0 * v0
		s1 += v1 * v1
		s2 += v2 * v2
		s3 += v3 * v3
	}
	sum := float64(s0) + float64(s1) + float64(s2) + float64(s3)
	for ; i < n; i++ {
		v := float64(a[i])
		sum += v * v
	}
	return float32(sum)
}

func dotSQ8Scalar(a, b []uint8) uint32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var s0, s1, s2, s3 uint32
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += uint32(a[i]) * uint32(b[i])
		s1 += uint32(a[i+1]) * uint32(b[i+1])
		s2 += uint32(a[i+2]) * uint32(b[i+2])
		s3 += uint32(a[i+3]) * uint32(b[i+3])
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		sum += uint32(a[i]) * uint32(b[i])
	}
	return sum
}

func l2SqSQ8Scalar(a, b []uint8) uint32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var s0, s1, s2, s3 uint32
	i := 0
	for ; i+4 <= n; i += 4 {
		d0 := int32(a[i]) - int32(b[i])
		d1 := int32(a[i+1]) - int32(b[i+1])
		d2 := int32(a[i+2]) - int32(b[i+2])
		d3 := int32(a[i+3]) - int32(b[i+3])
		s0 += uint32(d0 * d0)
		s1 += uint32(d1 * d1)
		s2 += uint32(d2 * d2)
		s3 += uint32(d3 * d3)
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		d := int32(a[i]) - int32(b[i])
		sum += uint32(d * d)
	}
	return sum
}

func dotSQ8SignedByteScalar(a, b []byte) int32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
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

func dotF32SQ8SignedScalar(q []float32, code []byte) float32 {
	n := len(q)
	if len(code) < n {
		n = len(code)
	}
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

func l2SqF32SQ8SignedScalar(q []float32, code []byte, offset, scale float32) float32 {
	n := len(q)
	if len(code) < n {
		n = len(code)
	}
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= n; i += 4 {
		d0 := q[i] - (offset + scale*float32(int8(code[i])))
		d1 := q[i+1] - (offset + scale*float32(int8(code[i+1])))
		d2 := q[i+2] - (offset + scale*float32(int8(code[i+2])))
		d3 := q[i+3] - (offset + scale*float32(int8(code[i+3])))
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
	}
	sum := float64(s0) + float64(s1) + float64(s2) + float64(s3)
	for ; i < n; i++ {
		d := float64(q[i]) - (float64(offset) + float64(scale)*float64(int8(code[i])))
		sum += d * d
	}
	return float32(sum)
}
