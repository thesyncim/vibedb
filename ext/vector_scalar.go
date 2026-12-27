package ext

import "math"

// Dispatch hooks overridden in vector_simd_arm64.go (NEON) and
// vector_simd_amd64.go (AVX2+FMA) when GOEXPERIMENT=simd is active.
var (
	l2DistSqF32Impl     = l2DistSqF32Scalar
	cosineDistF32Impl   = cosineDistF32Scalar
	innerProductF32Impl = innerProductF32Scalar
	l1DistF32Impl       = l1DistF32Scalar
	normSqF32Impl       = normSqF32Scalar

	l2DistSqF64Impl     = l2DistSqF64Scalar
	cosineDistF64Impl   = cosineDistF64Scalar
	innerProductF64Impl = innerProductF64Scalar
	l1DistF64Impl       = l1DistF64Scalar
	normSqF64Impl       = normSqF64Scalar
)

// --- Public zero-alloc float32 / float64 vector kernels ----------------------

// L2DistanceF32 computes Euclidean distance sqrt(sum((a[i]-b[i])^2)).
func L2DistanceF32(a, b []float32) float64 {
	return math.Sqrt(l2DistSqF32Impl(a, b))
}

// CosineDistanceF32 computes 1 - (a·b)/(||a||*||b||) in a single fused pass.
// Returns NaN if either vector has zero norm, matching pgvector.
func CosineDistanceF32(a, b []float32) float64 {
	return cosineDistF32Impl(a, b)
}

// InnerProductF32 computes the dot product sum(a[i]*b[i]).
func InnerProductF32(a, b []float32) float64 {
	return innerProductF32Impl(a, b)
}

// L1DistanceF32 computes Manhattan distance sum(|a[i]-b[i]|).
func L1DistanceF32(a, b []float32) float64 {
	return l1DistF32Impl(a, b)
}

// VectorNormF32 computes Euclidean L2 norm sqrt(sum(a[i]^2)).
func VectorNormF32(a []float32) float64 {
	return math.Sqrt(normSqF32Impl(a))
}

// L2DistanceF64 computes Euclidean distance for float64 vectors.
func L2DistanceF64(a, b []float64) float64 {
	return math.Sqrt(l2DistSqF64Impl(a, b))
}

// CosineDistanceF64 computes 1 - (a·b)/(||a||*||b||) for float64 vectors.
func CosineDistanceF64(a, b []float64) float64 {
	return cosineDistF64Impl(a, b)
}

// InnerProductF64 computes the dot product sum(a[i]*b[i]) for float64 vectors.
func InnerProductF64(a, b []float64) float64 {
	return innerProductF64Impl(a, b)
}

// L1DistanceF64 computes Manhattan distance sum(|a[i]-b[i]|) for float64 vectors.
func L1DistanceF64(a, b []float64) float64 {
	return l1DistF64Impl(a, b)
}

// VectorNormF64 computes Euclidean L2 norm for float64 vectors.
func VectorNormF64(a []float64) float64 {
	return math.Sqrt(normSqF64Impl(a))
}

// --- Portable 4x-unrolled scalar reference kernels ---------------------------

func l2DistSqF32Scalar(a, b []float32) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		d0 := float64(a[i]) - float64(b[i])
		d1 := float64(a[i+1]) - float64(b[i+1])
		d2 := float64(a[i+2]) - float64(b[i+2])
		d3 := float64(a[i+3]) - float64(b[i+3])
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		d := float64(a[i]) - float64(b[i])
		sum += d * d
	}
	return sum
}

func cosineDistF32Scalar(a, b []float32) float64 {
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
	return finalizeCosine(dot, na, nb)
}

func finalizeCosine(dot, normASq, normBSq float64) float64 {
	denom := math.Sqrt(normASq * normBSq)
	if denom == 0 {
		return math.NaN()
	}
	sim := dot / denom
	if sim > 1.0 {
		sim = 1.0
	} else if sim < -1.0 {
		sim = -1.0
	}
	return 1.0 - sim
}

func innerProductF32Scalar(a, b []float32) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += float64(a[i]) * float64(b[i])
		s1 += float64(a[i+1]) * float64(b[i+1])
		s2 += float64(a[i+2]) * float64(b[i+2])
		s3 += float64(a[i+3]) * float64(b[i+3])
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		sum += float64(a[i]) * float64(b[i])
	}
	return sum
}

func l1DistF32Scalar(a, b []float32) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += math.Abs(float64(a[i]) - float64(b[i]))
		s1 += math.Abs(float64(a[i+1]) - float64(b[i+1]))
		s2 += math.Abs(float64(a[i+2]) - float64(b[i+2]))
		s3 += math.Abs(float64(a[i+3]) - float64(b[i+3]))
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		sum += math.Abs(float64(a[i]) - float64(b[i]))
	}
	return sum
}

func normSqF32Scalar(a []float32) float64 {
	n := len(a)
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		v0, v1, v2, v3 := float64(a[i]), float64(a[i+1]), float64(a[i+2]), float64(a[i+3])
		s0 += v0 * v0
		s1 += v1 * v1
		s2 += v2 * v2
		s3 += v3 * v3
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		v := float64(a[i])
		sum += v * v
	}
	return sum
}

func l2DistSqF64Scalar(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var s0, s1, s2, s3 float64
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
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		d := a[i] - b[i]
		sum += d * d
	}
	return sum
}

func cosineDistF64Scalar(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var dot0, dot1, na0, na1, nb0, nb1 float64
	i := 0
	for ; i+2 <= n; i += 2 {
		a0, b0 := a[i], b[i]
		a1, b1 := a[i+1], b[i+1]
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
		av, bv := a[i], b[i]
		dot += av * bv
		na += av * av
		nb += bv * bv
	}
	return finalizeCosine(dot, na, nb)
}

func innerProductF64Scalar(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += a[i] * b[i]
		s1 += a[i+1] * b[i+1]
		s2 += a[i+2] * b[i+2]
		s3 += a[i+3] * b[i+3]
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		sum += a[i] * b[i]
	}
	return sum
}

func l1DistF64Scalar(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += math.Abs(a[i] - b[i])
		s1 += math.Abs(a[i+1] - b[i+1])
		s2 += math.Abs(a[i+2] - b[i+2])
		s3 += math.Abs(a[i+3] - b[i+3])
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		sum += math.Abs(a[i] - b[i])
	}
	return sum
}

func normSqF64Scalar(a []float64) float64 {
	n := len(a)
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		v0, v1, v2, v3 := a[i], a[i+1], a[i+2], a[i+3]
		s0 += v0 * v0
		s1 += v1 * v1
		s2 += v2 * v2
		s3 += v3 * v3
	}
	sum := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		v := a[i]
		sum += v * v
	}
	return sum
}
