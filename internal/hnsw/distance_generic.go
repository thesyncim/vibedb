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
	dotSQ4Impl           = dotSQ4Scalar
	dotAndSumSQ4Impl     = dotAndSumSQ4Scalar
	dotI8SQ4SplitImpl    = dotI8SQ4SplitScalar
	dotF32SQ4Impl        = dotF32SQ4Scalar
	l2SqF32SQ4Impl       = l2SqF32SQ4Scalar
	l2SqSQ4NodesImpl     = l2SqSQ4NodesScalar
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

// DotSQ4 computes the exact unsigned 4-bit integer dot product sum(a_nib[i]*b_nib[i])
// over packed SQ4 vectors (even dim in low nibble, odd dim in high nibble).
// Overflow-free up to 65,536 dimensions (max 65536*15*15 = 14.7M < 2^32).
// Runs with 0 allocs/op using NEON on arm64, AVX2 on amd64, or scalar fallback.
func DotSQ4(a, b []byte, dim int) uint32 {
	return dotSQ4Impl(a, b, dim)
}

// DotF32SQ4 computes the asymmetric dot product sum(q[i] * float32(nibble(packed, i)))
// between an unquantized float32 query and a packed 4-bit SQ4 vector.
// Runs with 0 allocs/op using NEON on arm64, AVX2+FMA on amd64, or scalar fallback.
func DotF32SQ4(q []float32, packed []byte, dim int) float32 {
	return dotF32SQ4Impl(q, packed, dim)
}

// L2SqF32SQ4 computes the asymmetric squared Euclidean distance
// sum((q[i] - (minVal + scale*float32(nibble(packed, i))))^2)
// between an unquantized float32 query and a packed 4-bit SQ4 vector.
// Runs with 0 allocs/op using NEON on arm64, AVX2+FMA on amd64, or scalar fallback.
func L2SqF32SQ4(q []float32, packed []byte, dim int, minVal, scale float32) float32 {
	return l2SqF32SQ4Impl(q, packed, dim, minVal, scale)
}

// dotAndSumSQ4 computes the exact (sum(a_i*b_i), sum(a_i), sum(b_i)) of two
// packed 4-bit SQ4 vectors in a single fused pass. Runs with 0 allocs/op.
func dotAndSumSQ4(a, b []byte, dim int) (dot, sumA, sumB uint32) {
	return dotAndSumSQ4Impl(a, b, dim)
}

// dotI8SQ4Split computes the exact signed dot product between a split symmetric
// int8 query (qEven holds dims 0,2,..., qOdd holds dims 1,3,...) and a packed
// 4-bit SQ4 vector. Runs with 0 allocs/op.
func dotI8SQ4Split(qEven, qOdd, packed []byte, dim int) int32 {
	return dotI8SQ4SplitImpl(qEven, qOdd, packed, dim)
}

// l2SqSQ4Nodes computes sum(((minA + scaleA*a_i) - (minB + scaleB*b_i))^2)
// directly from two packed SQ4 vectors without L2 cancellation. Runs with 0 allocs/op.
func l2SqSQ4Nodes(a, b []byte, dim int, minA, scaleA, minB, scaleB float32) float32 {
	return l2SqSQ4NodesImpl(a, b, dim, minA, scaleA, minB, scaleB)
}

func isFiniteF64(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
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

func clampSQ4PairDim(a, b []byte, dim int) int {
	if dim <= 0 {
		return 0
	}
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if maxD := n * 2; maxD < dim {
		return maxD
	}
	return dim
}

func clampSQ4QueryDim(q []float32, packed []byte, dim int) int {
	if dim <= 0 {
		return 0
	}
	if len(q) < dim {
		dim = len(q)
	}
	if maxD := len(packed) * 2; maxD < dim {
		dim = maxD
	}
	return dim
}

func clampSQ4SplitDim(qEven, qOdd, packed []byte, dim int) int {
	if dim <= 0 {
		return 0
	}
	n := len(packed)
	if len(qEven) < n {
		n = len(qEven)
	}
	fullBytes := dim >> 1
	if len(qOdd) < fullBytes {
		if len(qOdd) < n {
			n = len(qOdd)
		}
		if maxD := n * 2; maxD < dim {
			return maxD
		}
	}
	if maxD := n * 2; maxD < dim {
		return maxD
	}
	return dim
}

func dotSQ4Scalar(a, b []byte, dim int) uint32 {
	dim = clampSQ4PairDim(a, b, dim)
	if dim <= 0 {
		return 0
	}
	fullBytes := dim >> 1
	var s0, s1 uint32
	j := 0
	for ; j+2 <= fullBytes; j += 2 {
		a0, b0 := a[j], b[j]
		a1, b1 := a[j+1], b[j+1]
		s0 += uint32(a0&0x0F)*uint32(b0&0x0F) + uint32(a0>>4)*uint32(b0>>4)
		s1 += uint32(a1&0x0F)*uint32(b1&0x0F) + uint32(a1>>4)*uint32(b1>>4)
	}
	sum := s0 + s1
	for ; j < fullBytes; j++ {
		ba, bb := a[j], b[j]
		sum += uint32(ba&0x0F)*uint32(bb&0x0F) + uint32(ba>>4)*uint32(bb>>4)
	}
	if dim&1 == 1 {
		sum += uint32(a[fullBytes]&0x0F) * uint32(b[fullBytes]&0x0F)
	}
	return sum
}

func dotAndSumSQ4Scalar(a, b []byte, dim int) (dot, sumA, sumB uint32) {
	dim = clampSQ4PairDim(a, b, dim)
	if dim <= 0 {
		return 0, 0, 0
	}
	fullBytes := dim >> 1
	for j := 0; j < fullBytes; j++ {
		ba, bb := a[j], b[j]
		a0, a1 := uint32(ba&0x0F), uint32(ba>>4)
		b0, b1 := uint32(bb&0x0F), uint32(bb>>4)
		dot += a0*b0 + a1*b1
		sumA += a0 + a1
		sumB += b0 + b1
	}
	if dim&1 == 1 {
		a0 := uint32(a[fullBytes] & 0x0F)
		b0 := uint32(b[fullBytes] & 0x0F)
		dot += a0 * b0
		sumA += a0
		sumB += b0
	}
	return dot, sumA, sumB
}

func dotI8SQ4SplitScalar(qEven, qOdd, packed []byte, dim int) int32 {
	dim = clampSQ4SplitDim(qEven, qOdd, packed, dim)
	if dim <= 0 {
		return 0
	}
	fullBytes := dim >> 1
	var s0, s1 int32
	j := 0
	for ; j+2 <= fullBytes; j += 2 {
		p0, p1 := packed[j], packed[j+1]
		s0 += int32(int8(qEven[j]))*int32(p0&0x0F) + int32(int8(qOdd[j]))*int32(p0>>4)
		s1 += int32(int8(qEven[j+1]))*int32(p1&0x0F) + int32(int8(qOdd[j+1]))*int32(p1>>4)
	}
	sum := s0 + s1
	for ; j < fullBytes; j++ {
		p := packed[j]
		sum += int32(int8(qEven[j]))*int32(p&0x0F) + int32(int8(qOdd[j]))*int32(p>>4)
	}
	if dim&1 == 1 {
		sum += int32(int8(qEven[fullBytes])) * int32(packed[fullBytes]&0x0F)
	}
	return sum
}

func dotF32SQ4Scalar(q []float32, packed []byte, dim int) float32 {
	dim = clampSQ4QueryDim(q, packed, dim)
	if dim <= 0 {
		return 0
	}
	fullBytes := dim >> 1
	var s0, s1, s2, s3 float32
	j := 0
	d := 0
	for ; j+2 <= fullBytes; j, d = j+2, d+4 {
		p0, p1 := packed[j], packed[j+1]
		s0 += q[d] * float32(p0&0x0F)
		s1 += q[d+1] * float32(p0>>4)
		s2 += q[d+2] * float32(p1&0x0F)
		s3 += q[d+3] * float32(p1>>4)
	}
	sum := float64(s0) + float64(s1) + float64(s2) + float64(s3)
	for ; j < fullBytes; j, d = j+1, d+2 {
		p := packed[j]
		sum += float64(q[d])*float64(p&0x0F) + float64(q[d+1])*float64(p>>4)
	}
	if dim&1 == 1 {
		sum += float64(q[d]) * float64(packed[fullBytes]&0x0F)
	}
	return float32(sum)
}

func l2SqF32SQ4Scalar(q []float32, packed []byte, dim int, minVal, scale float32) float32 {
	dim = clampSQ4QueryDim(q, packed, dim)
	if dim <= 0 {
		return 0
	}
	fullBytes := dim >> 1
	var s0, s1, s2, s3 float32
	j := 0
	d := 0
	for ; j+2 <= fullBytes; j, d = j+2, d+4 {
		p0, p1 := packed[j], packed[j+1]
		d0 := q[d] - (minVal + scale*float32(p0&0x0F))
		d1 := q[d+1] - (minVal + scale*float32(p0>>4))
		d2 := q[d+2] - (minVal + scale*float32(p1&0x0F))
		d3 := q[d+3] - (minVal + scale*float32(p1>>4))
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
	}
	sum := float64(s0) + float64(s1) + float64(s2) + float64(s3)
	for ; j < fullBytes; j, d = j+1, d+2 {
		p := packed[j]
		da := float64(q[d]) - (float64(minVal) + float64(scale)*float64(p&0x0F))
		db := float64(q[d+1]) - (float64(minVal) + float64(scale)*float64(p>>4))
		sum += da*da + db*db
	}
	if dim&1 == 1 {
		da := float64(q[d]) - (float64(minVal) + float64(scale)*float64(packed[fullBytes]&0x0F))
		sum += da * da
	}
	return float32(sum)
}

func l2SqSQ4NodesScalar(a, b []byte, dim int, minA, scaleA, minB, scaleB float32) float32 {
	dim = clampSQ4PairDim(a, b, dim)
	if dim <= 0 {
		return 0
	}
	dMin := minA - minB
	fullBytes := dim >> 1
	var s0, s1, s2, s3 float32
	j := 0
	for ; j+2 <= fullBytes; j += 2 {
		a0, b0 := a[j], b[j]
		a1, b1 := a[j+1], b[j+1]
		df0 := dMin + scaleA*float32(a0&0x0F) - scaleB*float32(b0&0x0F)
		df1 := dMin + scaleA*float32(a0>>4) - scaleB*float32(b0>>4)
		df2 := dMin + scaleA*float32(a1&0x0F) - scaleB*float32(b1&0x0F)
		df3 := dMin + scaleA*float32(a1>>4) - scaleB*float32(b1>>4)
		s0 += df0 * df0
		s1 += df1 * df1
		s2 += df2 * df2
		s3 += df3 * df3
	}
	sum := float64(s0) + float64(s1) + float64(s2) + float64(s3)
	dMin64, sa64, sb64 := float64(dMin), float64(scaleA), float64(scaleB)
	for ; j < fullBytes; j++ {
		ba, bb := a[j], b[j]
		df0 := dMin64 + sa64*float64(ba&0x0F) - sb64*float64(bb&0x0F)
		df1 := dMin64 + sa64*float64(ba>>4) - sb64*float64(bb>>4)
		sum += df0*df0 + df1*df1
	}
	if dim&1 == 1 {
		df0 := dMin64 + sa64*float64(a[fullBytes]&0x0F) - sb64*float64(b[fullBytes]&0x0F)
		sum += df0 * df0
	}
	return float32(sum)
}
