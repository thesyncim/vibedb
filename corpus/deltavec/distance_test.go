package deltavec

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
)

func TestSIMDVsScalarAndFloat64OracleParity(t *testing.T) {
	t.Logf("active SIMD backend: %s", simdBackend())
	dims := []int{
		1, 2, 3, 4, 7, 8, 15, 16, 17, 31, 32, 33,
		63, 64, 65, 127, 128, 129, 255, 256, 384, 768, 1024, 1536,
		4095, 4096, 4097, 8200,
	}
	rng := rand.New(rand.NewPCG(2026, 15))

	for _, dim := range dims {
		q := makeRandVec(rng, dim)
		// Normalize q for bounded scale.
		var nq float64
		for _, v := range q {
			nq += float64(v) * float64(v)
		}
		inv := float32(1.0 / math.Sqrt(nq))
		for i := range q {
			q[i] *= inv
		}

		// Test random codes, all-255 codes, all-0 codes, and alternating 0/255 codes.
		codeSets := [][]uint8{
			func() []uint8 {
				c := make([]uint8, dim)
				for i := range c {
					c[i] = uint8(rng.IntN(256))
				}
				return c
			}(),
			func() []uint8 {
				c := make([]uint8, dim)
				for i := range c {
					c[i] = 255
				}
				return c
			}(),
			make([]uint8, dim),
			func() []uint8 {
				c := make([]uint8, dim)
				for i := range c {
					if i&1 == 1 {
						c[i] = 255
					}
				}
				return c
			}(),
		}

		minVal := float32(-0.5)
		scale := float32(1.0 / 255.0)
		for ci, codes := range codeSets {
			gotDot := dotF32U8(q, codes)
			wantDotScalar := dotF32U8Scalar(q, codes)
			var wantDotF64 float64
			var wantSumC, wantSumC2 uint64
			for i := range q {
				u := uint64(codes[i])
				wantDotF64 += float64(q[i]) * float64(u)
				wantSumC += u
				wantSumC2 += u * u
			}
			dotTol := math.Max(1e-3, math.Abs(wantDotF64)*1e-5)
			if math.Abs(gotDot-wantDotScalar) > dotTol || math.Abs(gotDot-wantDotF64) > dotTol {
				t.Fatalf("dim=%d case=%d dotF32U8=%g scalar=%g f64=%g (tol=%g)", dim, ci, gotDot, wantDotScalar, wantDotF64, dotTol)
			}

			gotDot2, gotC1, gotC2 := dotAndStatsF32U8(q, codes)
			if gotC1 != wantSumC || gotC2 != wantSumC2 {
				t.Fatalf("dim=%d case=%d dotAndStatsF32U8 stats=(%d,%d), want (%d,%d)", dim, ci, gotC1, gotC2, wantSumC, wantSumC2)
			}
			if math.Abs(gotDot2-wantDotF64) > dotTol {
				t.Fatalf("dim=%d case=%d dotAndStatsF32U8 dot=%g want=%g (tol=%g)", dim, ci, gotDot2, wantDotF64, dotTol)
			}

			gotL2 := l2SqF32U8(q, codes, minVal, scale)
			wantL2Scalar := l2SqF32U8Scalar(q, codes, minVal, scale)
			wantL2F64 := l2SqF32U8ExactF64(q, codes, minVal, scale)
			l2Tol := math.Max(1e-4, wantL2F64*1e-5)
			if math.Abs(gotL2-wantL2Scalar) > l2Tol || math.Abs(gotL2-wantL2F64) > l2Tol {
				t.Fatalf("dim=%d case=%d l2SqF32U8=%g scalar=%g f64=%g (tol=%g)", dim, ci, gotL2, wantL2Scalar, wantL2F64, l2Tol)
			}

			// Exact self-L2 property: L2(v_hat, v_hat) == 0 in BOTH SIMD (body + tail) and scalar!
			if ci == 0 {
				vHat := make([]float32, dim)
				m64, s64 := float64(minVal), float64(scale)
				for i := range vHat {
					vHat[i] = float32(m64 + s64*float64(codes[i]))
				}
				if selfSIMD := l2SqF32U8(vHat, codes, minVal, scale); selfSIMD != 0 {
					t.Fatalf("dim=%d self l2SqF32U8 = %g, want exact 0", dim, selfSIMD)
				}
				if selfScalar := l2SqF32U8Scalar(vHat, codes, minVal, scale); selfScalar != 0 {
					t.Fatalf("dim=%d self l2SqF32U8Scalar = %g, want exact 0", dim, selfScalar)
				}
			}
		}
	}

	// Verify > 65536 element chunking stays strictly overflow-free for max codes (255).
	const bigN = 70_000
	qBig := make([]float32, bigN)
	cBig := make([]uint8, bigN)
	for i := range qBig {
		qBig[i] = 0.001
		cBig[i] = 255
	}
	dotBig, c1Big, c2Big := dotAndStatsF32U8(qBig, cBig)
	wantC1 := uint64(bigN) * 255
	wantC2 := uint64(bigN) * 255 * 255
	if c1Big != wantC1 || c2Big != wantC2 {
		t.Fatalf("bigN stats=(%d,%d), want (%d,%d)", c1Big, c2Big, wantC1, wantC2)
	}
	wantDotBig := float64(bigN) * 0.001 * 255.0
	if math.Abs(dotBig-wantDotBig)/wantDotBig > 1e-5 {
		t.Fatalf("bigN dotAndStats=%g want=%g", dotBig, wantDotBig)
	}
	if dotBigOnly := dotF32U8(qBig, cBig); math.Abs(dotBigOnly-wantDotBig)/wantDotBig > 1e-5 {
		t.Fatalf("bigN dotF32U8=%g want=%g", dotBigOnly, wantDotBig)
	}
	if l2Big := l2SqF32U8(qBig, cBig, -0.5, 1.0/255.0); math.Abs(l2Big-l2SqF32U8ExactF64(qBig, cBig, -0.5, 1.0/255.0))/l2Big > 1e-5 {
		t.Fatalf("bigN l2SqF32U8=%g", l2Big)
	}
}

func FuzzSIMDParity(f *testing.F) {
	f.Add(uint16(15), uint64(1), float32(-1.0), float32(0.01))
	f.Add(uint16(16), uint64(2), float32(-0.5), float32(1.0/255.0))
	f.Add(uint16(17), uint64(3), float32(0.0), float32(0.02))
	f.Add(uint16(33), uint64(4), float32(-2.0), float32(0.05))
	f.Add(uint16(4097), uint64(5), float32(-1.5), float32(0.012))

	f.Fuzz(func(t *testing.T, rawDim uint16, seed uint64, minVal, scale float32) {
		dim := int(rawDim%4200) + 1
		if !isFiniteF32(minVal) || !isFiniteF32(scale) || scale < 0 || math.Abs(float64(minVal)) > 1e3 || float64(scale) > 1e2 {
			return
		}
		rng := rand.New(rand.NewPCG(seed, uint64(dim)))
		q := make([]float32, dim)
		codes := make([]uint8, dim)
		var sumAbsProd float64
		for i := 0; i < dim; i++ {
			q[i] = float32(rng.Float64()*2 - 1)
			codes[i] = uint8(rng.IntN(256))
			sumAbsProd += math.Abs(float64(q[i])) * float64(codes[i])
		}

		// Standard IEEE-754 float32 inner-product rounding bound scales with the
		// L1 product sum (sum |q[i]*codes[i]|) when positive and negative terms cancel.
		gotDot := dotF32U8(q, codes)
		wantDot := dotF32U8Scalar(q, codes)
		dotTol := math.Max(1e-4, sumAbsProd*1e-6)
		if math.Abs(gotDot-wantDot) > dotTol {
			t.Fatalf("dim=%d dotF32U8=%g want=%g tol=%g (sumAbs=%g)", dim, gotDot, wantDot, dotTol, sumAbsProd)
		}

		gotDot2, c1, c2 := dotAndStatsF32U8(q, codes)
		_, wc1, wc2 := dotAndStatsF32U8Scalar(q, codes)
		if c1 != wc1 || c2 != wc2 {
			t.Fatalf("dim=%d stats=(%d,%d) want=(%d,%d)", dim, c1, c2, wc1, wc2)
		}
		if math.Abs(gotDot2-wantDot) > dotTol {
			t.Fatalf("dim=%d dotAndStats=%g want=%g tol=%g (sumAbs=%g)", dim, gotDot2, wantDot, dotTol, sumAbsProd)
		}

		gotL2 := l2SqF32U8(q, codes, minVal, scale)
		wantL2 := l2SqF32U8Scalar(q, codes, minVal, scale)
		l2Tol := math.Max(1e-4, math.Abs(wantL2)*1e-5)
		if math.Abs(gotL2-wantL2) > l2Tol {
			t.Fatalf("dim=%d l2SqF32U8=%g want=%g tol=%g", dim, gotL2, wantL2, l2Tol)
		}
	})
}

func TestDeterministicGoldenCrossBuildParity(t *testing.T) {
	// Fixed deterministic corpus whose exact rankings and scores must match
	// tightly under BOTH GOEXPERIMENT=simd and GOEXPERIMENT=nosimd.
	const dim = 131 // odd non-multiple-of-16 dimension
	rng := rand.New(rand.NewPCG(9090, 1234))

	rawSQ8 := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
		MinOrdinal: 500,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		for i := 0; i < 128; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{
				ExternalID: uint64(100 + i),
				Vector:     makeRandVec(rng, dim),
			})
		}
	})
	st, err := delta.OpenStackBytes([][]byte{rawSQ8})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = st.Close() }()

	qVec := makeRandVec(rng, dim)
	sv, _ := st.Segment(0)
	for _, m := range allMetrics() {
		hits, err := Search(st, &Query{Vector: qVec, TopK: 10, Metric: m})
		if err != nil {
			t.Fatalf("Search(%s): %v", m, err)
		}
		if len(hits) != 10 {
			t.Fatalf("Search(%s) len=%d, want 10", m, len(hits))
		}
		// Compare each hit's score directly against float64 dequantized oracle (<= 1e-5).
		var vecBuf []float32
		for i, h := range hits {
			doc, ok := sv.Doc(h.LocalOrdinal)
			if !ok {
				t.Fatalf("Doc(%d) missing", h.LocalOrdinal)
			}
			vecBuf, ok = sv.VectorFloat32Into(uint32(doc.VectorIndex), vecBuf)
			if !ok {
				t.Fatalf("VectorFloat32Into missing")
			}
			wantScore := exactScoreOracle(qVec, vecBuf, m)
			if diff := float32(math.Abs(float64(h.Score - wantScore))); diff > 1e-5 {
				t.Fatalf("metric=%s rank=%d extID=%d: got=%g want=%g diff=%g > 1e-5",
					m, i, h.ExternalID, h.Score, wantScore, diff)
			}
		}
	}
}

// TestNonFiniteStoredScoreNeverEntersHeap verifies B4: NaN/Inf stored values
// never silently clamp into finite scores or enter the top-K heap.
func TestNonFiniteStoredScoreNeverEntersHeap(t *testing.T) {
	nan32 := float32(math.NaN())
	inf32 := float32(math.Inf(1))
	if !math.IsNaN(float64(clampF32Finite(math.NaN()))) {
		t.Fatal("clampF32Finite(NaN) must return NaN")
	}

	q := []float32{0.5, 0.5, 0.5, 0.5}
	for _, m := range allMetrics() {
		pq := preparedQuery{raw: q, qNorm: q, sumQ: 2, sumQNorm: 2, qNormNormSq: 1, metric: m}
		if s := scoreFloat32(&pq, []float32{nan32, 1, 0, 0}); isFiniteF32(s) {
			t.Fatalf("scoreFloat32(%s, NaN) = %g, want non-finite", m, s)
		}
		if s := scoreFloat32(&pq, []float32{inf32, 1, 0, 0}); isFiniteF32(s) {
			t.Fatalf("scoreFloat32(%s, +Inf) = %g, want non-finite", m, s)
		}
		if s := scoreSQ8(&pq, []uint8{1, 2, 3, 4}, nan32, 1); isFiniteF32(s) {
			t.Fatalf("scoreSQ8(%s, NaN minVal) = %g, want non-finite", m, s)
		}
		if s := scoreSQ8(&pq, []uint8{1, 2, 3, 4}, 0, inf32); isFiniteF32(s) {
			t.Fatalf("scoreSQ8(%s, +Inf scale) = %g, want non-finite", m, s)
		}
		if s := scoreSQ8(&pq, []uint8{1, 2, 3, 4}, 0, -1); isFiniteF32(s) {
			t.Fatalf("scoreSQ8(%s, negative scale) = %g, want non-finite", m, s)
		}
	}
}

// TestCosineSymmetryExtremeMagnitudes verifies P2-1 & P2-2: MetricCosine
// equals 1 - MetricCosineSimilarity even under float32 norm underflow/overflow,
// and SQ8 dot-term cancellation falls back identically in SIMD and scalar modes.
func TestCosineSymmetryExtremeMagnitudes(t *testing.T) {
	q := []float32{1, 0, 0, 0}
	for _, quant := range []delta.QuantKind{delta.QuantFloat32, delta.QuantSQ8} {
		raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
			MinOrdinal: 1,
			VectorDim:  4,
			QuantKind:  quant,
		}, func(b *delta.Builder) {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 1, Vector: []float32{1e-25, 0, 0, 0}})
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 2, Vector: []float32{1e25, 0, 0, 0}})
		})
		st, err := delta.OpenStackBytes([][]byte{raw})
		if err != nil {
			t.Fatal(err)
		}
		cosDist, err := Search(st, &Query{Vector: q, TopK: 2, Metric: MetricCosine})
		if err != nil {
			t.Fatal(err)
		}
		cosSim, err := Search(st, &Query{Vector: q, TopK: 2, Metric: MetricCosineSimilarity})
		if err != nil {
			t.Fatal(err)
		}
		for i := range cosDist {
			wantDist := float32(1.0 - float64(cosSim[i].Score))
			if math.Abs(float64(cosDist[i].Score-wantDist)) > 1e-6 {
				t.Fatalf("%s extID=%d: MetricCosine=%g != 1-CosineSim=%g", quant, cosDist[i].ExternalID, cosDist[i].Score, wantDist)
			}
			if cosDist[i].Score > 1e-5 {
				t.Fatalf("%s extID=%d collinear vector got cosine dist %g, want ~0", quant, cosDist[i].ExternalID, cosDist[i].Score)
			}
		}
		_ = st.Close()
	}

	// SQ8 dot-term cancellation test (m*sumQ and s*p cancel by > 10^5x).
	qCancel := make([]float32, 64)
	codesCancel := make([]uint8, 64)
	for i := range qCancel {
		qCancel[i] = 1.0
		codesCancel[i] = 128
	}
	codesCancel[0] = 129 // reconstructed v_hat = [1, 0, 0, ...] when min=-128, scale=1!
	pqDot := preparedQuery{raw: qCancel, sumQ: 64, metric: MetricDot}
	if s := scoreSQ8(&pqDot, codesCancel, -128, 1); math.Abs(float64(s-1.0)) > 1e-5 {
		t.Fatalf("SQ8 dot cancellation got %g, want 1.0", s)
	}
}
