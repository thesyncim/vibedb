package colbert

import (
	"math"
	"math/rand"
	"runtime"
	"testing"
	"time"
)

func TestColBERTZeroAllocs(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("allocs test skipped under -race")
	}
	rng := rand.New(rand.NewSource(9090))
	const (
		numDocs = 64
		nQ      = 32
		nD      = 64
		dim     = DefaultColBERTDim
		k       = 10
	)
	docs := make([][]float32, numDocs)
	cands := make([]uint64, numDocs)
	for i := range docs {
		docs[i] = makeUnitTokens(rng, nD, dim)
		cands[i] = uint64(i + 1)
	}
	q := makeUnitTokens(rng, nQ, dim)

	modes := []struct {
		name string
		cfg  Config
	}{
		{"SQ8", Config{Dim: dim, Quantization: QuantSQ8, InitialDocs: numDocs * 2, InitialTokens: numDocs * nD * 2}},
		{"SQ8_Asym", Config{Dim: dim, Quantization: QuantSQ8, AsymmetricQuery: true, InitialDocs: numDocs * 2, InitialTokens: numDocs * nD * 2}},
		{"2Bit", Config{Dim: dim, Quantization: Quant2Bit, InitialDocs: numDocs * 2, InitialTokens: numDocs * nD * 2}},
		{"Binary", Config{Dim: dim, Quantization: QuantBinary, InitialDocs: numDocs * 2, InitialTokens: numDocs * nD * 2}},
		{"F32", Config{Dim: dim, Quantization: QuantF32, InitialDocs: numDocs * 2, InitialTokens: numDocs * nD * 2}},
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
			// Warm Insert (replacing an existing doc ID inside pre-sized capacity must allocate 0 bytes).
			replaceDoc := docs[0]
			var nextID uint64 = numDocs + 1
			// Pre-populate deleted/live slots inside InitialDocs capacity.
			if allocs := testing.AllocsPerRun(20, func() {
				if err := idx.Insert(nextID, replaceDoc); err != nil {
					t.Fatal(err)
				}
				nextID++
			}); allocs != 0 {
				t.Fatalf("%s warm Insert allocated %v allocs/op, want 0", m.name, allocs)
			}

			sc := NewSearchScratch()
			if _, ok, err := idx.ScoreDoc(q, 1, sc); err != nil || !ok {
				t.Fatalf("warmup ScoreDoc: ok=%v err=%v", ok, err)
			}
			if allocs := testing.AllocsPerRun(100, func() {
				if _, ok, err := idx.ScoreDoc(q, 1, sc); err != nil || !ok {
					t.Fatal(ok, err)
				}
			}); allocs != 0 {
				t.Fatalf("%s ScoreDoc allocated %v allocs/op, want 0", m.name, allocs)
			}

			if h, err := idx.RerankInto(q, cands, k, sc); err != nil || len(h) != k {
				t.Fatalf("warmup RerankInto: len=%d err=%v", len(h), err)
			}
			if allocs := testing.AllocsPerRun(50, func() {
				if h, err := idx.RerankInto(q, cands, k, sc); err != nil || len(h) != k {
					t.Fatal(len(h), err)
				}
			}); allocs != 0 {
				t.Fatalf("%s RerankInto allocated %v allocs/op, want 0", m.name, allocs)
			}
		})
	}
}

func FuzzColBERTSIMD(f *testing.F) {
	f.Add(int64(1), 128, 8, 12)
	f.Add(int64(2), 1024, 5, 9)
	f.Add(int64(3), 131, 7, 11)
	f.Add(int64(4), 16, 4, 4)
	f.Add(int64(5), 1, 3, 5)
	f.Add(int64(6), 256, 9, 13)

	f.Fuzz(func(t *testing.T, seed int64, rawDim, rawNQ, rawND int) {
		dim := (rawDim&0x7fff)%1200 + 1
		nQ := (rawNQ&0x7fff)%12 + 1
		nD := (rawND&0x7fff)%16 + 1
		rng := rand.New(rand.NewSource(seed))
		qRaw := makeUnitTokens(rng, nQ, dim)
		dRaw := makeUnitTokens(rng, nD, dim)

		f32Stride := align8(dim)
		sq8Stride := align16(dim)
		pb := bitplaneBytesForDim(dim)

		// F32
		qF32 := make([]float32, nQ*f32Stride)
		dF32 := make([]float32, nD*f32Stride)
		for i := 0; i < nQ; i++ {
			copy(qF32[i*f32Stride:], qRaw[i*dim:(i+1)*dim])
		}
		for j := 0; j < nD; j++ {
			copy(dF32[j*f32Stride:], dRaw[j*dim:(j+1)*dim])
		}
		if g, w := maxSimF32Impl(qF32, dF32, nQ, nD, dim, f32Stride), maxSimF32StridedScalar(qF32, dF32, nQ, nD, dim, f32Stride); !almostEqual(g, w, 1e-4) {
			t.Fatalf("F32 dim=%d nQ=%d nD=%d: got=%v want=%v", dim, nQ, nD, g, w)
		}

		// SQ8 + Asym
		qCodes := make([]byte, nQ*sq8Stride)
		qMeta := make([]SQ8Meta, nQ)
		dCodes := make([]byte, nD*sq8Stride)
		dMeta := make([]SQ8Meta, nD)
		QuantizeTokensSQ8Into(qRaw, dim, sq8Stride, qCodes, qMeta)
		QuantizeTokensSQ8Into(dRaw, dim, sq8Stride, dCodes, dMeta)
		if g, w := maxSimSQ8Impl(qCodes, qMeta, dCodes, dMeta, nQ, nD, dim, sq8Stride), maxSimSQ8StridedScalar(qCodes, qMeta, dCodes, dMeta, nQ, nD, dim, sq8Stride); !almostEqual(g, w, 1e-4) {
			t.Fatalf("SQ8 dim=%d nQ=%d nD=%d: got=%v want=%v", dim, nQ, nD, g, w)
		}
		qSum := make([]float32, nQ)
		for i := 0; i < nQ; i++ {
			var s float64
			for k := 0; k < dim; k++ {
				s += float64(qRaw[i*dim+k])
			}
			qSum[i] = float32(s)
		}
		if g, w := maxSimSQ8AsymImpl(qRaw, qSum, dCodes, dMeta, nQ, nD, dim, dim, sq8Stride), maxSimSQ8AsymStridedScalar(qRaw, qSum, dCodes, dMeta, nQ, nD, dim, dim, sq8Stride); !almostEqual(g, w, 1e-4) {
			t.Fatalf("SQ8Asym dim=%d nQ=%d nD=%d: got=%v want=%v", dim, nQ, nD, g, w)
		}

		// 2Bit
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
		if g, w := maxSim2BitImpl(q2P, q2M, d2P, d2M, nQ, nD, dim, pb), maxSim2BitStridedScalar(q2P, q2M, d2P, d2M, nQ, nD, dim, pb); !almostEqual(g, w, 1e-4) {
			t.Fatalf("2Bit dim=%d nQ=%d nD=%d: got=%v want=%v", dim, nQ, nD, g, w)
		}

		// Binary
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
		if g, w := maxSimBinaryImpl(qBin, qSc, dBin, dSc, nQ, nD, dim, pb), maxSimBinaryStridedScalar(qBin, qSc, dBin, dSc, nQ, nD, dim, pb); !almostEqual(g, w, 1e-4) {
			t.Fatalf("Binary dim=%d nQ=%d nD=%d: got=%v want=%v", dim, nQ, nD, g, w)
		}
	})
}

func ndcgAtK(got, truth []Hit) float64 {
	if len(truth) == 0 {
		return 1
	}
	ideal := make(map[uint64]float64, len(truth))
	var idcg float64
	for i, h := range truth {
		rel := float64(len(truth) - i)
		ideal[h.DocID] = rel
		idcg += rel / math.Log2(float64(i+2))
	}
	if idcg == 0 {
		return 1
	}
	var dcg float64
	for i, h := range got {
		if rel, ok := ideal[h.DocID]; ok {
			dcg += rel / math.Log2(float64(i+2))
		}
	}
	return dcg / idcg
}

func TestColBERTGCPauseAndQuality500kTokens(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 500k token scale test in -short mode")
	}
	const (
		dim     = DefaultColBERTDim
		nD      = 128
		numDocs = 3907 // 500,096 tokens
	)
	rng := rand.New(rand.NewSource(7777))
	docTemplate := makeUnitTokens(rng, nD, dim)

	for _, q := range []Quantization{Quant2Bit, QuantBinary, QuantSQ8} {
		idx, err := New(Config{Dim: dim, Quantization: q, InitialDocs: numDocs, InitialTokens: numDocs * nD})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < numDocs; i++ {
			if err := idx.Insert(uint64(i+1), docTemplate); err != nil {
				t.Fatal(err)
			}
		}
		st := idx.Stats()
		runtime.GC()
		start := time.Now()
		runtime.GC()
		gcPause := time.Since(start)
		t.Logf("500k tokens [%s]: docs=%d tokens=%d payload=%.2f MiB (%.1f B/tok, %.0f B/doc) meta=%.2f MiB gc=%v",
			q, st.LiveDocs, st.TotalTokens,
			float64(st.PayloadBytes)/(1<<20),
			float64(st.PayloadBytes)/float64(st.TotalTokens),
			float64(st.PayloadBytes)/float64(st.LiveDocs),
			float64(st.MetadataBytes)/(1<<20),
			gcPause,
		)
	}

	// Quality matrix: Recall@10 and NDCG@10 vs exact F32 for Dim128 and Dim1024.
	for _, d := range []int{DefaultColBERTDim, DefaultBGEM3Dim} {
		docs, queries := makeClusteredColBERTData(rand.New(rand.NewSource(int64(d)*101)), 100, 8, 32, 128, d)
		cands := make([]uint64, len(docs))
		for i := range docs {
			cands[i] = uint64(i + 1)
		}
		f32, _ := New(Config{Dim: d, Quantization: QuantF32, InitialDocs: len(docs), InitialTokens: len(docs) * 128})
		for i, doc := range docs {
			_ = f32.Insert(uint64(i+1), doc)
		}
		sc := NewSearchScratch()
		truth := make([][]Hit, len(queries))
		for qi, qv := range queries {
			h, _ := f32.RerankInto(qv, cands, 10, sc)
			truth[qi] = append([]Hit(nil), h...)
		}
		for _, q := range []Quantization{QuantSQ8, Quant2Bit, QuantBinary} {
			idx, _ := New(Config{Dim: d, Quantization: q, InitialDocs: len(docs), InitialTokens: len(docs) * 128})
			for i, doc := range docs {
				_ = idx.Insert(uint64(i+1), doc)
			}
			var rec, ndcg float64
			for qi, qv := range queries {
				h, _ := idx.RerankInto(qv, cands, 10, sc)
				rec += recallAtK(h, truth[qi])
				ndcg += ndcgAtK(h, truth[qi])
			}
			n := float64(len(queries))
			t.Logf("Quality dim=%d [%s]: recall@10=%.4f ndcg@10=%.4f", d, q, rec/n, ndcg/n)
		}
	}
}
