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
