package hnsw

import (
	"math"
	"math/rand"
	"testing"
)

func TestDistanceKernelsParity(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	dims := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 128, 384, 768, 1024, 1536}

	for _, dim := range dims {
		af := make([]float32, dim)
		bf := make([]float32, dim)
		au := make([]uint8, dim)
		bu := make([]uint8, dim)
		as := make([]byte, dim)
		bs := make([]byte, dim)
		for i := 0; i < dim; i++ {
			af[i] = float32(rng.NormFloat64() * 0.5)
			bf[i] = float32(rng.NormFloat64() * 0.5)
			au[i] = uint8(rng.Intn(256))
			bu[i] = uint8(rng.Intn(256))
			as[i] = byte(int8(rng.Intn(255) - 127))
			bs[i] = byte(int8(rng.Intn(255) - 127))
		}

		tol := float32(1e-4) * float32(math.Sqrt(float64(dim+1)))

		if got, want := DotF32(af, bf), dotF32Scalar(af, bf); absF32(got-want) > tol {
			t.Fatalf("dim=%d DotF32 got=%v want=%v diff=%v", dim, got, want, absF32(got-want))
		}
		if got, want := L2SqF32(af, bf), l2SqF32Scalar(af, bf); absF32(got-want) > tol*4 {
			t.Fatalf("dim=%d L2SqF32 got=%v want=%v diff=%v", dim, got, want, absF32(got-want))
		}
		if got, want := CosineF32(af, bf), cosineF32Scalar(af, bf); absF32(got-want) > 1e-4 {
			t.Fatalf("dim=%d CosineF32 got=%v want=%v diff=%v", dim, got, want, absF32(got-want))
		}
		if got, want := NormSqF32(af), normSqF32Scalar(af); absF32(got-want) > tol*2 {
			t.Fatalf("dim=%d NormSqF32 got=%v want=%v diff=%v", dim, got, want, absF32(got-want))
		}
		if got, want := DotSQ8(au, bu), dotSQ8Scalar(au, bu); got != want {
			t.Fatalf("dim=%d DotSQ8 got=%d want=%d", dim, got, want)
		}
		if got, want := L2SqSQ8(au, bu), l2SqSQ8Scalar(au, bu); got != want {
			t.Fatalf("dim=%d L2SqSQ8 got=%d want=%d", dim, got, want)
		}
		if got, want := dotSQ8SignedBytes(as, bs), dotSQ8SignedByteScalar(as, bs); got != want {
			t.Fatalf("dim=%d dotSQ8SignedBytes got=%d want=%d", dim, got, want)
		}
		if got, want := dotF32SQ8SignedBytes(af, bs), dotF32SQ8SignedScalar(af, bs); absF32(got-want) > tol*128 {
			t.Fatalf("dim=%d dotF32SQ8SignedBytes got=%v want=%v diff=%v", dim, got, want, absF32(got-want))
		}
		if got, want := l2SqF32SQ8SignedBytes(af, bs, 0.15, 0.01), l2SqF32SQ8SignedScalar(af, bs, 0.15, 0.01); absF32(got-want) > tol*8 {
			t.Fatalf("dim=%d l2SqF32SQ8SignedBytes got=%v want=%v diff=%v", dim, got, want, absF32(got-want))
		}

		// SQ4 kernels parity (including odd dims with dirty padding high nibble to prove isolation).
		pLen := sq4PackedLen(dim)
		pa := make([]byte, pLen)
		pb := make([]byte, pLen)
		qEven := make([]byte, pLen)
		qOdd := make([]byte, pLen)
		for j := 0; j < pLen; j++ {
			pa[j] = byte(rng.Intn(16)) | (byte(rng.Intn(16)) << 4)
			pb[j] = byte(rng.Intn(16)) | (byte(rng.Intn(16)) << 4)
			qEven[j] = byte(int8(rng.Intn(255) - 127))
			qOdd[j] = byte(int8(rng.Intn(255) - 127))
		}
		if dim%2 == 1 {
			// Intentionally poison unused high nibble on odd dims: kernels must ignore it.
			pa[pLen-1] |= 0xF0
			pb[pLen-1] |= 0xF0
			qOdd[pLen-1] = byte(int8(127))
		}

		if got, want := DotSQ4(pa, pb, dim), dotSQ4Scalar(pa, pb, dim); got != want {
			t.Fatalf("dim=%d DotSQ4 got=%d want=%d", dim, got, want)
		}
		gotDot, gotSA, gotSB := dotAndSumSQ4(pa, pb, dim)
		wantDot, wantSA, wantSB := dotAndSumSQ4Scalar(pa, pb, dim)
		if gotDot != wantDot || gotSA != wantSA || gotSB != wantSB {
			t.Fatalf("dim=%d dotAndSumSQ4 got=(%d,%d,%d) want=(%d,%d,%d)", dim, gotDot, gotSA, gotSB, wantDot, wantSA, wantSB)
		}
		if got, want := dotI8SQ4Split(qEven, qOdd, pb, dim), dotI8SQ4SplitScalar(qEven, qOdd, pb, dim); got != want {
			t.Fatalf("dim=%d dotI8SQ4Split got=%d want=%d", dim, got, want)
		}
		if got, want := DotF32SQ4(af, pb, dim), dotF32SQ4Scalar(af, pb, dim); absF32(got-want) > tol*16 {
			t.Fatalf("dim=%d DotF32SQ4 got=%v want=%v diff=%v", dim, got, want, absF32(got-want))
		}
		if got, want := L2SqF32SQ4(af, pb, dim, -0.35, 0.05), l2SqF32SQ4Scalar(af, pb, dim, -0.35, 0.05); absF32(got-want) > tol*8 {
			t.Fatalf("dim=%d L2SqF32SQ4 got=%v want=%v diff=%v", dim, got, want, absF32(got-want))
		}
		if got, want := l2SqSQ4Nodes(pa, pb, dim, -0.35, 0.05, -0.25, 0.04), l2SqSQ4NodesScalar(pa, pb, dim, -0.35, 0.05, -0.25, 0.04); absF32(got-want) > tol*8 {
			t.Fatalf("dim=%d l2SqSQ4Nodes got=%v want=%v diff=%v", dim, got, want, absF32(got-want))
		}
	}
}

func TestDistanceSQ8ExtremesNoOverflow(t *testing.T) {
	const dim = 1536
	maxU := make([]uint8, dim)
	zeroU := make([]uint8, dim)
	posS := make([]byte, dim)
	negS := make([]byte, dim)
	posVal := int8(127)
	negVal := int8(-127)
	for i := 0; i < dim; i++ {
		maxU[i] = 255
		zeroU[i] = 0
		posS[i] = byte(posVal)
		negS[i] = byte(negVal)
	}

	wantMaxDot := uint32(dim * 255 * 255)
	if got := DotSQ8(maxU, maxU); got != wantMaxDot {
		t.Fatalf("DotSQ8(255,255) = %d, want %d", got, wantMaxDot)
	}
	if got := L2SqSQ8(maxU, zeroU); got != wantMaxDot {
		t.Fatalf("L2SqSQ8(255,0) = %d, want %d", got, wantMaxDot)
	}
	if got := L2SqSQ8(zeroU, maxU); got != wantMaxDot {
		t.Fatalf("L2SqSQ8(0,255) = %d, want %d", got, wantMaxDot)
	}
	if got := L2SqSQ8(maxU, maxU); got != 0 {
		t.Fatalf("L2SqSQ8(255,255) = %d, want 0", got)
	}

	wantSignedPos := int32(dim * 127 * 127)
	if got := dotSQ8SignedBytes(posS, posS); got != wantSignedPos {
		t.Fatalf("dotSQ8SignedBytes(+127,+127) = %d, want %d", got, wantSignedPos)
	}
	if got := dotSQ8SignedBytes(negS, negS); got != wantSignedPos {
		t.Fatalf("dotSQ8SignedBytes(-127,-127) = %d, want %d", got, wantSignedPos)
	}
	if got := dotSQ8SignedBytes(posS, negS); got != -wantSignedPos {
		t.Fatalf("dotSQ8SignedBytes(+127,-127) = %d, want %d", got, -wantSignedPos)
	}
}

func TestDistanceSQ4ExtremesAndQuantize(t *testing.T) {
	// Verify overflow-free SQ4 integer kernels up to 4096 dims (forces multiple 16-bit flushes).
	for _, dim := range []int{17, 1024, 4096} {
		pLen := sq4PackedLen(dim)
		maxP := make([]byte, pLen)
		posQ := make([]byte, pLen)
		negQ := make([]byte, pLen)
		posVal := int8(127)
		negVal := int8(-127)
		for i := range maxP {
			maxP[i] = 0xFF // both nibbles = 15
			posQ[i] = byte(posVal)
			negQ[i] = byte(negVal)
		}
		if dim%2 == 1 {
			maxP[pLen-1] = 0x0F
		}

		wantDot := uint32(dim * 15 * 15)
		wantSum := uint32(dim * 15)
		if got := DotSQ4(maxP, maxP, dim); got != wantDot {
			t.Fatalf("dim=%d DotSQ4(15,15) = %d, want %d", dim, got, wantDot)
		}
		d, sa, sb := dotAndSumSQ4(maxP, maxP, dim)
		if d != wantDot || sa != wantSum || sb != wantSum {
			t.Fatalf("dim=%d dotAndSumSQ4(15,15) = (%d,%d,%d), want (%d,%d,%d)", dim, d, sa, sb, wantDot, wantSum, wantSum)
		}
		wantI8 := int32(dim * 127 * 15)
		if got := dotI8SQ4Split(posQ, posQ, maxP, dim); got != wantI8 {
			t.Fatalf("dim=%d dotI8SQ4Split(+127,15) = %d, want %d", dim, got, wantI8)
		}
		if got := dotI8SQ4Split(negQ, negQ, maxP, dim); got != -wantI8 {
			t.Fatalf("dim=%d dotI8SQ4Split(-127,15) = %d, want %d", dim, got, -wantI8)
		}
	}

	// Verify QuantizeSQ4 / DecompressSQ4 accuracy and unit-sphere normalization.
	rng := rand.New(rand.NewSource(2026))
	const dim = 1024
	v := make([]float32, dim)
	for i := range v {
		v[i] = float32(rng.NormFloat64())
	}
	norm := make([]float32, dim)
	normalizeL2Into(v, norm)

	packed := make([]byte, sq4PackedLen(dim))
	m := quantizeSQ4Meta(norm, packed, true)
	recon := make([]float32, dim)
	DecompressSQ4(packed, dim, m.minVal, m.scale, recon)

	// Reconstructed unit-projected SQ4 vector must have ||recon|| == 1 and cos >= 0.99.
	reconNorm := float32(math.Sqrt(float64(NormSqF32(recon))))
	if absF32(reconNorm-1) > 1e-4 {
		t.Fatalf("unit-projected SQ4 norm = %v, want 1.0", reconNorm)
	}
	cosDist := CosineF32(norm, recon)
	if cosDist > 0.01 {
		t.Fatalf("SQ4 1024D cosine distortion = %v > 0.01", cosDist)
	}

	// Constant vector and off-center L2 accuracy.
	constVec := make([]float32, dim)
	for i := range constVec {
		constVec[i] = 42.5
	}
	minV, sc := QuantizeSQ4(constVec, packed)
	if minV != 42.5 || sc != 0 {
		t.Fatalf("constant vector SQ4 = (%v, %v), want (42.5, 0)", minV, sc)
	}

	a := make([]float32, dim)
	b := make([]float32, dim)
	for i := range a {
		a[i] = 100.0 + float32(rng.NormFloat64()*0.2)
		b[i] = 100.0 + float32(rng.NormFloat64()*0.2)
	}
	pb := make([]byte, sq4PackedLen(dim))
	mbMin, mbScale := QuantizeSQ4(b, pb)
	approxL2 := L2SqF32SQ4(a, pb, dim, mbMin, mbScale)
	exactL2 := L2SqF32(a, b)
	if rel := absF32(approxL2-exactL2) / exactL2; rel > 0.05 {
		t.Fatalf("off-center L2SqF32SQ4 relErr = %v (approx=%v exact=%v)", rel, approxL2, exactL2)
	}
}

func TestCosineF32EdgeCases(t *testing.T) {
	a := []float32{1, 2, 3, 4, 5, 6, 7, 8}
	negA := []float32{-1, -2, -3, -4, -5, -6, -7, -8}
	zero := make([]float32, 8)
	orthA := []float32{1, 0, 0, 0, 0, 0, 0, 0}
	orthB := []float32{0, 1, 0, 0, 0, 0, 0, 0}

	if d := CosineF32(a, a); absF32(d) > 1e-6 {
		t.Fatalf("CosineF32(a, a) = %v, want 0", d)
	}
	if d := CosineF32(a, negA); absF32(d-2) > 1e-6 {
		t.Fatalf("CosineF32(a, -a) = %v, want 2", d)
	}
	if d := CosineF32(orthA, orthB); absF32(d-1) > 1e-6 {
		t.Fatalf("CosineF32(orth) = %v, want 1", d)
	}
	if d := CosineF32(a, zero); d != 1 {
		t.Fatalf("CosineF32(a, zero) = %v, want 1", d)
	}
}

func TestQuantizeSQ8ReconstructionAccuracy(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	const dim = 1024
	a := make([]float32, dim)
	b := make([]float32, dim)
	for i := 0; i < dim; i++ {
		// Off-center distribution to verify affine centering prevents L2 cancellation.
		a[i] = 100.0 + float32(rng.NormFloat64()*0.2)
		b[i] = 100.0 + float32(rng.NormFloat64()*0.2)
	}

	qa := make([]byte, dim)
	qb := make([]byte, dim)
	ma := quantizeSQ8Signed(a, qa)
	mb := quantizeSQ8Signed(b, qb)

	dotQ := float32(dotSQ8SignedBytes(qa, qb))
	do := ma.offset - mb.offset
	approxL2Sq := float32(dim)*do*do + 2*do*(ma.sumR-mb.sumR) + ma.normSqR + mb.normSqR - 2*(ma.scale*mb.scale)*dotQ
	exactL2Sq := L2SqF32(a, b)
	relErr := absF32(approxL2Sq-exactL2Sq) / exactL2Sq
	if relErr > 0.01 {
		t.Fatalf("SQ8 off-center L2Sq relative error too high: approx=%v exact=%v relErr=%v", approxL2Sq, exactL2Sq, relErr)
	}

	// Verify constant vectors work cleanly.
	constVec := make([]float32, dim)
	for i := range constVec {
		constVec[i] = 42.5
	}
	qc := make([]byte, dim)
	mc := quantizeSQ8Signed(constVec, qc)
	if mc.offset != 42.5 || mc.scale != 0 {
		t.Fatalf("constant vector meta = %+v, want offset=42.5 scale=0", mc)
	}

	// Verify public QuantizeSQ8Uint8 helper.
	qu := make([]uint8, dim)
	minV, scale := QuantizeSQ8Uint8(a, qu)
	if scale <= 0 {
		t.Fatalf("expected positive scale, got %v", scale)
	}
	for i := 0; i < dim; i++ {
		recon := minV + scale*float32(qu[i])
		if absF32(recon-a[i]) > scale {
			t.Fatalf("QuantizeSQ8Uint8[%d] recon=%v orig=%v scale=%v", i, recon, a[i], scale)
		}
	}
}

func absF32(x float32) float32 {
	if x < 0 {
		return -x
	}
	return x
}
