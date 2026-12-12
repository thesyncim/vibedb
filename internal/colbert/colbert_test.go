package colbert

import (
	"errors"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func TestMaxSimDifferentialOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(2027))

	dims := []int{1, 7, 15, 16, 17, 33, 64, 128, 131, 256, 1024}
	tokenCounts := [][2]int{{1, 1}, {1, 5}, {5, 1}, {4, 4}, {7, 9}, {13, 21}}

	for _, dim := range dims {
		f32Stride := align8(dim)
		sq8Stride := align16(dim)
		pb := bitplaneBytesForDim(dim)

		for _, tc := range tokenCounts {
			nQ, nD := tc[0], tc[1]
			qRaw := makeUnitTokens(rng, nQ, dim)
			dRaw := makeUnitTokens(rng, nD, dim)

			// 1. F32 strided SIMD vs scalar oracle.
			qF32 := make([]float32, nQ*f32Stride)
			dF32 := make([]float32, nD*f32Stride)
			for i := 0; i < nQ; i++ {
				copy(qF32[i*f32Stride:], qRaw[i*dim:(i+1)*dim])
			}
			for j := 0; j < nD; j++ {
				copy(dF32[j*f32Stride:], dRaw[j*dim:(j+1)*dim])
			}
			gotF32 := maxSimF32Impl(qF32, dF32, nQ, nD, dim, f32Stride)
			wantF32 := maxSimF32StridedScalar(qF32, dF32, nQ, nD, dim, f32Stride)
			if !almostEqual(gotF32, wantF32, 1e-4) {
				t.Fatalf("F32 dim=%d nQ=%d nD=%d: SIMD=%v scalar=%v", dim, nQ, nD, gotF32, wantF32)
			}
			if gotPub := MaxSimF32(qRaw, dRaw, dim); !almostEqual(gotPub, wantF32, 1e-4) {
				t.Fatalf("MaxSimF32 dim=%d: got=%v want=%v", dim, gotPub, wantF32)
			}

			// 2. SQ8 int8xint8 SIMD vs scalar oracle.
			qCodes := make([]byte, nQ*sq8Stride)
			qMeta := make([]SQ8Meta, nQ)
			dCodes := make([]byte, nD*sq8Stride)
			dMeta := make([]SQ8Meta, nD)
			QuantizeTokensSQ8Into(qRaw, dim, sq8Stride, qCodes, qMeta)
			QuantizeTokensSQ8Into(dRaw, dim, sq8Stride, dCodes, dMeta)

			gotSQ8 := maxSimSQ8Impl(qCodes, qMeta, dCodes, dMeta, nQ, nD, dim, sq8Stride)
			wantSQ8 := maxSimSQ8StridedScalar(qCodes, qMeta, dCodes, dMeta, nQ, nD, dim, sq8Stride)
			if !almostEqual(gotSQ8, wantSQ8, 1e-4) {
				t.Fatalf("SQ8 dim=%d nQ=%d nD=%d: SIMD=%v scalar=%v", dim, nQ, nD, gotSQ8, wantSQ8)
			}

			// 3. SQ8 asymmetric F32xSQ8 SIMD vs scalar oracle.
			qSum := make([]float32, nQ)
			for i := 0; i < nQ; i++ {
				var s float64
				for k := 0; k < dim; k++ {
					s += float64(qRaw[i*dim+k])
				}
				qSum[i] = float32(s)
			}
			gotAsym := maxSimSQ8AsymImpl(qRaw, qSum, dCodes, dMeta, nQ, nD, dim, dim, sq8Stride)
			wantAsym := maxSimSQ8AsymStridedScalar(qRaw, qSum, dCodes, dMeta, nQ, nD, dim, dim, sq8Stride)
			if !almostEqual(gotAsym, wantAsym, 1e-4) {
				t.Fatalf("SQ8Asym dim=%d nQ=%d nD=%d: SIMD=%v scalar=%v", dim, nQ, nD, gotAsym, wantAsym)
			}

			// 4. 2-bit bitplane SIMD vs scalar oracle.
			q2P := make([]byte, nQ*2*pb)
			q2M := make([]Q2Meta, nQ)
			for i := 0; i < nQ; i++ {
				off := i * 2 * pb
				q2M[i] = QuantizeToken2Bit(qRaw[i*dim:(i+1)*dim], q2P[off:off+pb], q2P[off+pb:off+2*pb])
			}
			d2P := make([]byte, nD*2*pb)
			d2M := make([]Q2Meta, nD)
			for j := 0; j < nD; j++ {
				off := j * 2 * pb
				d2M[j] = QuantizeToken2Bit(dRaw[j*dim:(j+1)*dim], d2P[off:off+pb], d2P[off+pb:off+2*pb])
			}
			got2B := maxSim2BitImpl(q2P, q2M, d2P, d2M, nQ, nD, dim, pb)
			want2B := maxSim2BitStridedScalar(q2P, q2M, d2P, d2M, nQ, nD, dim, pb)
			if !almostEqual(got2B, want2B, 1e-4) {
				t.Fatalf("2Bit dim=%d nQ=%d nD=%d: SIMD=%v scalar=%v", dim, nQ, nD, got2B, want2B)
			}

			// 5. Binary 1-bit SIMD vs scalar oracle.
			qBin := make([]byte, nQ*pb)
			qSc := make([]float32, nQ)
			for i := 0; i < nQ; i++ {
				qSc[i] = QuantizeTokenBinary(qRaw[i*dim:(i+1)*dim], qBin[i*pb:(i+1)*pb])
			}
			dBin := make([]byte, nD*pb)
			dSc := make([]float32, nD)
			for j := 0; j < nD; j++ {
				dSc[j] = QuantizeTokenBinary(dRaw[j*dim:(j+1)*dim], dBin[j*pb:(j+1)*pb])
			}
			gotBin := maxSimBinaryImpl(qBin, qSc, dBin, dSc, nQ, nD, dim, pb)
			wantBin := maxSimBinaryStridedScalar(qBin, qSc, dBin, dSc, nQ, nD, dim, pb)
			if !almostEqual(gotBin, wantBin, 1e-4) {
				t.Fatalf("Binary dim=%d nQ=%d nD=%d: SIMD=%v scalar=%v", dim, nQ, nD, gotBin, wantBin)
			}
		}
	}
}

func TestColBERTRerankRecallAndModes(t *testing.T) {
	rng := rand.New(rand.NewSource(4242))
	const (
		numDocs = 120
		nQ      = 16
		nD      = 48
		dim     = 128
		k       = 10
	)
	docs, queries := makeClusteredColBERTData(rng, numDocs, 10, nQ, nD, dim)

	f32Idx, err := New(Config{Dim: dim, Quantization: QuantF32, InitialDocs: numDocs, InitialTokens: numDocs * nD})
	if err != nil {
		t.Fatal(err)
	}
	cands := make([]uint64, numDocs)
	for i, d := range docs {
		id := uint64(i + 1)
		cands[i] = id
		if err := f32Idx.Insert(id, d); err != nil {
			t.Fatal(err)
		}
	}

	sc := NewSearchScratch()
	truth := make([][]Hit, len(queries))
	for qi, q := range queries {
		h, err := f32Idx.RerankInto(q, cands, k, sc)
		if err != nil {
			t.Fatal(err)
		}
		truth[qi] = append([]Hit(nil), h...)
	}

	modes := []struct {
		name      string
		cfg       Config
		minRecall float64
	}{
		{"SQ8", Config{Dim: dim, Quantization: QuantSQ8}, 0.96},
		{"SQ8_Asym", Config{Dim: dim, Quantization: QuantSQ8, AsymmetricQuery: true}, 0.96},
		{"2Bit", Config{Dim: dim, Quantization: Quant2Bit}, 0.85},
		{"Binary", Config{Dim: dim, Quantization: QuantBinary}, 0.70},
	}

	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			idx, err := New(m.cfg)
			if err != nil {
				t.Fatal(err)
			}
			for i, d := range docs {
				if err := idx.Insert(uint64(i+1), d); err != nil {
					t.Fatal(err)
				}
			}
			var recSum float64
			for qi, q := range queries {
				got, err := idx.RerankInto(q, cands, k, sc)
				if err != nil {
					t.Fatal(err)
				}
				recSum += recallAtK(got, truth[qi])
			}
			avgRec := recSum / float64(len(queries))
			if avgRec < m.minRecall {
				t.Fatalf("%s recall@%d = %.4f, want >= %.2f", m.name, k, avgRec, m.minRecall)
			}

			// Verify Delete & ScoreDoc behavior.
			if !idx.Delete(1) || idx.Delete(1) {
				t.Fatalf("Delete(1) idempotency failed")
			}
			if _, ok, err := idx.ScoreDoc(queries[0], 1, sc); err != nil || ok {
				t.Fatalf("deleted doc still visible: ok=%v err=%v", ok, err)
			}
			if _, ok, err := idx.ScoreDoc(queries[0], 2, sc); err != nil || !ok {
				t.Fatalf("live doc missing: ok=%v err=%v", ok, err)
			}
		})
	}
}

func TestPersistenceVCOLBRoundTripAndCorruption(t *testing.T) {
	rng := rand.New(rand.NewSource(888))
	docs, queries := makeClusteredColBERTData(rng, 24, 3, 8, 16, 131) // non-multiple-of-16 dim tests unpadded disk I/O!
	cands := make([]uint64, len(docs))
	for i := range docs {
		cands[i] = uint64(i + 1)
	}

	for _, quant := range []Quantization{QuantSQ8, Quant2Bit, QuantBinary, QuantF32} {
		t.Run(quant.String(), func(t *testing.T) {
			idx, err := New(Config{Dim: 131, Quantization: quant})
			if err != nil {
				t.Fatal(err)
			}
			for i, d := range docs {
				if err := idx.Insert(uint64(i+1), d); err != nil {
					t.Fatal(err)
				}
			}
			idx.Delete(3)
			idx.Delete(17)

			path := filepath.Join(t.TempDir(), "colbert.vcolb")
			if err := idx.Save(path); err != nil {
				t.Fatalf("Save: %v", err)
			}
			if err := Verify(path); err != nil {
				t.Fatalf("Verify: %v", err)
			}
			reopened, err := Open(path)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if reopened.Len() != idx.Len() {
				t.Fatalf("reopened Len = %d, want %d", reopened.Len(), idx.Len())
			}

			s1 := NewSearchScratch()
			s2 := NewSearchScratch()
			for qi, q := range queries {
				h1, err := idx.RerankInto(q, cands, 10, s1)
				if err != nil {
					t.Fatal(err)
				}
				h2, err := reopened.RerankInto(q, cands, 10, s2)
				if err != nil {
					t.Fatal(err)
				}
				if len(h1) != len(h2) {
					t.Fatalf("query %d len mismatch: %d vs %d", qi, len(h1), len(h2))
				}
				for i := range h1 {
					if h1[i].DocID != h2[i].DocID || !almostEqual(h1[i].Score, h2[i].Score, 1e-5) {
						t.Fatalf("query %d hit[%d] mismatch: %v vs %v", qi, i, h1[i], h2[i])
					}
				}
			}

			// Corruption fail-closed checks.
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			cases := []struct {
				name string
				mod  func([]byte) []byte
				want error
			}{
				{"bad-magic", func(b []byte) []byte { b[0] ^= 0xff; return b }, ErrBadMagic},
				{"corrupt-header", func(b []byte) []byte { b[20] ^= 0x01; return b }, ErrChecksumMismatch},
				{"corrupt-body", func(b []byte) []byte { b[vcolbHeaderSize+8] ^= 0x55; return b }, ErrChecksumMismatch},
				{"corrupt-footer-magic", func(b []byte) []byte { b[len(b)-1] ^= 0x01; return b }, ErrCorruptFile},
				{"truncated-header", func(b []byte) []byte { return b[:vcolbHeaderSize-1] }, ErrCorruptFile},
				{"truncated-tail", func(b []byte) []byte { return b[:len(b)-4] }, ErrCorruptFile},
				{"trailing-garbage", func(b []byte) []byte { return append(b, 0xee) }, ErrCorruptFile},
			}
			for _, tc := range cases {
				cp := append([]byte(nil), raw...)
				cp = tc.mod(cp)
				badPath := filepath.Join(t.TempDir(), tc.name+".vcolb")
				if err := os.WriteFile(badPath, cp, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := Verify(badPath); !errors.Is(err, tc.want) {
					t.Errorf("%s: Verify err = %v, want %v", tc.name, err, tc.want)
				}
			}
		})
	}
}

func TestZeroAllocMaxSimAndRerank(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping zero-alloc assertions under -race")
	}

	rng := rand.New(rand.NewSource(555))
	const (
		dim     = 128
		numDocs = 50
		nQ      = 16
		nD      = 32
		k       = 10
	)
	docs, queries := makeClusteredColBERTData(rng, numDocs, 2, nQ, nD, dim)
	cands := make([]uint64, numDocs)
	for i := range docs {
		cands[i] = uint64(i + 1)
	}

	var sink float32
	if allocs := testing.AllocsPerRun(50, func() {
		sink = MaxSimF32(queries[0], docs[0], dim)
	}); allocs != 0 {
		t.Fatalf("MaxSimF32 allocated %v allocs/op, want 0", allocs)
	}

	for _, quant := range []Quantization{QuantSQ8, Quant2Bit, QuantBinary, QuantF32} {
		t.Run(quant.String(), func(t *testing.T) {
			idx, err := New(Config{Dim: dim, Quantization: quant})
			if err != nil {
				t.Fatal(err)
			}
			for i, d := range docs {
				if err := idx.Insert(uint64(i+1), d); err != nil {
					t.Fatal(err)
				}
			}
			sc := NewSearchScratch()
			// Warm up.
			if h, err := idx.RerankInto(queries[0], cands, k, sc); err != nil || len(h) != k {
				t.Fatalf("warmup RerankInto: len=%d err=%v", len(h), err)
			}
			allocs := testing.AllocsPerRun(50, func() {
				h, err := idx.RerankInto(queries[0], cands, k, sc)
				if err != nil || len(h) != k {
					panic("RerankInto failed")
				}
			})
			if allocs != 0 {
				t.Fatalf("RerankInto(%s) allocated %v allocs/op, want 0", quant, allocs)
			}
		})
	}
	_ = sink
}

// --- Test Data Helpers -------------------------------------------------------

func makeUnitTokens(rng *rand.Rand, nTok, dim int) []float32 {
	out := make([]float32, nTok*dim)
	for t := 0; t < nTok; t++ {
		var normSq float64
		base := t * dim
		for k := 0; k < dim; k++ {
			v := rng.NormFloat64()
			out[base+k] = float32(v)
			normSq += v * v
		}
		inv := float32(1.0 / math.Sqrt(normSq))
		for k := 0; k < dim; k++ {
			out[base+k] *= inv
		}
	}
	return out
}

// makeClusteredColBERTData builds realistic semantic multi-vector documents and
// queries where token embeddings are drawn from shared topic clusters plus noise.
func makeClusteredColBERTData(rng *rand.Rand, numDocs, numQueries, nQ, nD, dim int) (docs [][]float32, queries [][]float32) {
	const numTopics = 64
	topics := makeUnitTokens(rng, numTopics, dim)

	build := func(nTok int, mainTopic int) []float32 {
		out := make([]float32, nTok*dim)
		for t := 0; t < nTok; t++ {
			topic := (mainTopic + rng.Intn(4)) % numTopics
			if rng.Intn(3) == 0 {
				topic = rng.Intn(numTopics)
			}
			var normSq float64
			base := t * dim
			tBase := topic * dim
			for k := 0; k < dim; k++ {
				v := float64(topics[tBase+k]) + rng.NormFloat64()*0.30/math.Sqrt(float64(dim))
				out[base+k] = float32(v)
				normSq += v * v
			}
			inv := float32(1.0 / math.Sqrt(normSq))
			for k := 0; k < dim; k++ {
				out[base+k] *= inv
			}
		}
		return out
	}

	docs = make([][]float32, numDocs)
	for i := 0; i < numDocs; i++ {
		docs[i] = build(nD, (i*3)%numTopics)
	}
	queries = make([][]float32, numQueries)
	for i := 0; i < numQueries; i++ {
		queries[i] = build(nQ, (i*7)%numTopics)
	}
	return docs, queries
}

func almostEqual(a, b float32, rel float64) bool {
	diff := math.Abs(float64(a) - float64(b))
	scale := math.Max(1.0, math.Max(math.Abs(float64(a)), math.Abs(float64(b))))
	return diff <= rel*scale
}

func recallAtK(got, want []Hit) float64 {
	if len(want) == 0 {
		return 1.0
	}
	set := make(map[uint64]struct{}, len(want))
	for _, h := range want {
		set[h.DocID] = struct{}{}
	}
	matched := 0
	for _, h := range got {
		if _, ok := set[h.DocID]; ok {
			matched++
		}
	}
	return float64(matched) / float64(len(want))
}
