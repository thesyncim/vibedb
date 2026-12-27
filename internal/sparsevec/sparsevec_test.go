package sparsevec

import (
	"errors"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

func TestPgvectorTextSyntaxAndRoundTrip(t *testing.T) {
	cases := []struct {
		input   string
		wantDim uint32
		wantIdx []uint32
		wantVal []float32
		wantFmt string
	}{
		{
			input:   "{1:0.42,17:1.5}/250002",
			wantDim: 250002,
			wantIdx: []uint32{0, 16},
			wantVal: []float32{0.42, 1.5},
			wantFmt: "{1:0.42,17:1.5}/250002",
		},
		{
			input:   " { 17 : 1.5 , 1 : 0.42 , 5 : 0 } / 250002 ",
			wantDim: 250002,
			wantIdx: []uint32{0, 16},
			wantVal: []float32{0.42, 1.5},
			wantFmt: "{1:0.42,17:1.5}/250002",
		},
		{
			input:   "{}/250002",
			wantDim: 250002,
			wantIdx: nil,
			wantVal: nil,
			wantFmt: "{}/250002",
		},
		{
			input:   "{100:-2.5e-2,3:4.25}/100",
			wantDim: 100,
			wantIdx: []uint32{2, 99},
			wantVal: []float32{4.25, -0.025},
			wantFmt: "{3:4.25,100:-0.025}/100",
		},
	}

	var dst SparseVec
	var fmtBuf []byte
	for _, tc := range cases {
		if err := ParseInto(&dst, tc.input); err != nil {
			t.Fatalf("ParseInto(%q): %v", tc.input, err)
		}
		if dst.Dim != tc.wantDim || len(dst.Indices) != len(tc.wantIdx) {
			t.Fatalf("ParseInto(%q) = dim %d nnz %d, want dim %d nnz %d", tc.input, dst.Dim, len(dst.Indices), tc.wantDim, len(tc.wantIdx))
		}
		for i := range tc.wantIdx {
			if dst.Indices[i] != tc.wantIdx[i] || math.Abs(float64(dst.Values[i]-tc.wantVal[i])) > 1e-6 {
				t.Fatalf("ParseInto(%q)[%d] = (%d, %v), want (%d, %v)", tc.input, i, dst.Indices[i], dst.Values[i], tc.wantIdx[i], tc.wantVal[i])
			}
		}
		fmtBuf = FormatAppend(fmtBuf[:0], dst)
		if string(fmtBuf) != tc.wantFmt {
			t.Fatalf("FormatAppend(%q) = %q, want %q", tc.input, string(fmtBuf), tc.wantFmt)
		}

		// Verify ParseBytesInto agrees identically.
		var dstB SparseVec
		if err := ParseBytesInto(&dstB, []byte(tc.input)); err != nil {
			t.Fatalf("ParseBytesInto(%q): %v", tc.input, err)
		}
		fmtBuf = FormatAppend(fmtBuf[:0], dstB)
		if string(fmtBuf) != tc.wantFmt {
			t.Fatalf("ParseBytesInto format(%q) = %q, want %q", tc.input, string(fmtBuf), tc.wantFmt)
		}
	}

	// Malformed inputs fail closed.
	badInputs := []string{
		"",
		"{1:1.0}",
		"{0:1.0}/10",       // 0 is invalid in 1-based pgvector syntax
		"{11:1.0}/10",      // index > dim
		"{2:1.0,2:2.0}/10", // duplicate index
		"{2:1.0,5:1.0,2:0}/10",
		"{1:NaN}/10",
		"{1:Inf}/10",
		"{1:1.0}/0",
		"{1:1.0}/10 extra",
		"{1:}/10",
		"{1}/10",
	}
	for _, bad := range badInputs {
		if err := ParseInto(&dst, bad); err == nil {
			t.Errorf("ParseInto(%q) succeeded unexpectedly", bad)
		}
		if err := ParseBytesInto(&dst, []byte(bad)); err == nil {
			t.Errorf("ParseBytesInto(%q) succeeded unexpectedly", bad)
		}
	}
}

func TestBinaryCodecAndFloat16RoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	vec := makeRandomBGEM3Vec(rng, DefaultBGEM3Dim, 64)

	for _, enc := range []ValueEncoding{ValueFloat32, ValueFloat16} {
		raw, err := EncodeAppend(nil, vec, enc)
		if err != nil {
			t.Fatalf("EncodeAppend(%v): %v", enc, err)
		}
		view, err := DecodeView(raw)
		if err != nil {
			t.Fatalf("DecodeView(%v): %v", enc, err)
		}
		if view.Dim() != vec.Dim || view.NNZ() != vec.NNZ() || view.Encoding() != enc {
			t.Fatalf("view meta mismatch: dim=%d nnz=%d enc=%d", view.Dim(), view.NNZ(), view.Encoding())
		}
		var decoded SparseVec
		if err := view.DecodeInto(&decoded); err != nil {
			t.Fatalf("DecodeInto: %v", err)
		}
		tol := 0.0
		if enc == ValueFloat16 {
			tol = 2e-3
		}
		for i := range vec.Indices {
			if decoded.Indices[i] != vec.Indices[i] {
				t.Fatalf("idx[%d] = %d, want %d", i, decoded.Indices[i], vec.Indices[i])
			}
			if math.Abs(float64(decoded.Values[i]-vec.Values[i])) > tol {
				t.Fatalf("val[%d] = %v, want %v (tol %v)", i, decoded.Values[i], vec.Values[i], tol)
			}
		}

		// Verify DotView matches Dot(decoded, decoded).
		dv := DotView(view, view)
		dd := Dot(decoded, decoded)
		if math.Abs(float64(dv-dd)) > 1e-4*math.Max(1, math.Abs(float64(dd))) {
			t.Fatalf("DotView = %v, Dot = %v", dv, dd)
		}

		// Verify FormatViewAppend matches FormatAppend(decoded).
		fView := string(FormatViewAppend(nil, view))
		fDec := string(FormatAppend(nil, decoded))
		if fView != fDec {
			t.Fatalf("FormatViewAppend != FormatAppend:\n%s\n%s", fView, fDec)
		}

		// Corrupt/truncated fail-closed checks.
		if _, err := DecodeView(raw[:len(raw)-1]); err == nil {
			t.Fatalf("truncated binary accepted")
		}
		if _, err := DecodeView(append(append([]byte(nil), raw...), 0)); err == nil {
			t.Fatalf("trailing byte accepted")
		}
		badFlag := append([]byte(nil), raw...)
		badFlag[0] |= 0x80
		if _, err := DecodeView(badFlag); err == nil {
			t.Fatalf("unknown flag accepted")
		}
	}
}

func TestDistanceKernelsDifferentialOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(1337))

	// Cover empty, tiny, identical, disjoint, overlapping, skewed, negative, and large vectors.
	pairs := [][2]SparseVec{
		{{Dim: 100}, {Dim: 100}},
		{{Dim: 100, Indices: []uint32{5}, Values: []float32{2.5}}, {Dim: 100}},
		{{Dim: 100, Indices: []uint32{0, 1, 2, 3}, Values: []float32{1, 2, 3, 4}}, {Dim: 100, Indices: []uint32{0, 1, 2, 3}, Values: []float32{1, 2, 3, 4}}},
		{{Dim: 100, Indices: []uint32{0, 1, 2, 3}, Values: []float32{1, 2, 3, 4}}, {Dim: 100, Indices: []uint32{10, 11, 12, 13}, Values: []float32{1, 2, 3, 4}}},
		{{Dim: 100, Indices: []uint32{1, 3, 5, 7, 9, 11, 13, 15, 17}, Values: []float32{-1, 2, -3, 4, -5, 6, -7, 8, -9}},
			{Dim: 100, Indices: []uint32{2, 3, 6, 7, 10, 11, 14, 15, 17}, Values: []float32{1, -2, 3, -4, 5, -6, 7, -8, 9}}},
	}
	for trial := 0; trial < 200; trial++ {
		na := 1 + rng.Intn(120)
		nb := 1 + rng.Intn(120)
		if trial%5 == 0 {
			na = 3 + rng.Intn(10)
			nb = 80 + rng.Intn(200) // skewed for galloping path
		}
		dim := uint32(256)
		if trial%3 == 0 {
			dim = DefaultBGEM3Dim
		}
		a := makeRandomSignedVec(rng, dim, na, trial%4 == 0)
		b := makeRandomSignedVec(rng, dim, nb, trial%4 == 0)
		pairs = append(pairs, [2]SparseVec{a, b})
	}

	for idx, p := range pairs {
		a, b := p[0], p[1]

		gotDot := Dot(a, b)
		wantDot := dotScalar(a.Indices, a.Values, b.Indices, b.Values)
		if !almostEqual(gotDot, wantDot, 1e-4) {
			t.Fatalf("pair %d: Dot SIMD=%v scalar=%v", idx, gotDot, wantDot)
		}

		gotNIP := NegativeInnerProduct(a, b)
		wantNIP := -wantDot
		if wantNIP == 0 {
			wantNIP = 0
		}
		if !almostEqual(gotNIP, wantNIP, 1e-4) {
			t.Fatalf("pair %d: NIP SIMD=%v scalar=%v", idx, gotNIP, wantNIP)
		}

		gotNorm := NormSq(a)
		wantNorm := normSqScalar(a.Values)
		if !almostEqual(gotNorm, wantNorm, 1e-4) {
			t.Fatalf("pair %d: NormSq SIMD=%v scalar=%v", idx, gotNorm, wantNorm)
		}

		gotL2Sq := L2SqDistance(a, b)
		wantL2Sq := l2SqScalar(a.Indices, a.Values, b.Indices, b.Values)
		if !almostEqual(gotL2Sq, wantL2Sq, 1e-4) {
			t.Fatalf("pair %d: L2Sq SIMD=%v scalar=%v", idx, gotL2Sq, wantL2Sq)
		}

		gotL2 := L2Distance(a, b)
		wantL2 := float32(math.Sqrt(float64(wantL2Sq)))
		if !almostEqual(gotL2, wantL2, 1e-4) {
			t.Fatalf("pair %d: L2 SIMD=%v scalar=%v", idx, gotL2, wantL2)
		}

		gotCos := CosineDistance(a, b)
		wantCos := cosineScalarRef(a, b)
		if !almostEqual(gotCos, wantCos, 1e-4) {
			t.Fatalf("pair %d: Cosine SIMD=%v scalar=%v", idx, gotCos, wantCos)
		}
	}
}

func cosineScalarRef(a, b SparseVec) float32 {
	if len(a.Indices) == 0 || len(b.Indices) == 0 {
		return 1
	}
	na := float64(normSqScalar(a.Values))
	nb := float64(normSqScalar(b.Values))
	denom := math.Sqrt(na * nb)
	if denom == 0 {
		return 1
	}
	cos := float64(dotScalar(a.Indices, a.Values, b.Indices, b.Values)) / denom
	if cos > 1 {
		cos = 1
	} else if cos < -1 {
		cos = -1
	}
	return float32(1 - cos)
}

func almostEqual(a, b float32, rel float64) bool {
	diff := math.Abs(float64(a) - float64(b))
	scale := math.Max(1.0, math.Max(math.Abs(float64(a)), math.Abs(float64(b))))
	return diff <= rel*scale
}

func TestSparseIndexExactWANDRecallAndFiltering(t *testing.T) {
	rng := rand.New(rand.NewSource(2026))
	const (
		numDocs = 1500
		dim     = DefaultBGEM3Dim
		k       = 10
	)
	docs := makeBGEM3Corpus(rng, numDocs, dim, 60)
	queries := makeBGEM3Corpus(rng, 25, dim, 28)

	for _, quant := range []Quantization{QuantU16, QuantU8} {
		t.Run(quant.String(), func(t *testing.T) {
			idx, err := NewIndex(Config{Dim: dim, Quantization: quant, InitialCapacity: numDocs})
			if err != nil {
				t.Fatalf("NewIndex: %v", err)
			}
			for i, d := range docs {
				if err := idx.Insert(uint64(i+100), d); err != nil {
					t.Fatalf("Insert(%d): %v", i, err)
				}
			}
			// Exercise update (replace) + delete tombstones.
			deletedSet := make(map[uint64]bool)
			for i := 0; i < numDocs; i += 10 {
				id := uint64(i + 100)
				if !idx.Delete(id) {
					t.Fatalf("Delete(%d) = false", id)
				}
				deletedSet[id] = true
			}
			// Re-insert doc 100 with a fresh vector.
			replacement := makeBGEM3Corpus(rng, 1, dim, 50)[0]
			if err := idx.Insert(100, replacement); err != nil {
				t.Fatalf("reinsert: %v", err)
			}
			docs[0] = replacement
			delete(deletedSet, 100)

			idx.Seal()
			if idx.Len() != numDocs-len(deletedSet) {
				t.Fatalf("Len = %d, want %d", idx.Len(), numDocs-len(deletedSet))
			}

			scratch := NewSearchScratch()
			var totalRecall float64
			for qi, q := range queries {
				got, err := idx.SearchInto(q, k, nil, scratch)
				if err != nil {
					t.Fatalf("SearchInto(%d): %v", qi, err)
				}
				want := bruteForceTopK(docs, 100, deletedSet, nil, q, k)
				rec := recallAtK(got, want)
				totalRecall += rec
				if quant == QuantU16 && rec < 1.0 {
					t.Fatalf("query %d exact WAND QuantU16 recall@%d = %.4f\ngot:  %v\nwant: %v", qi, k, rec, got, want)
				}
			}
			avgRecall := totalRecall / float64(len(queries))
			if quant == QuantU8 && avgRecall < 0.96 {
				t.Fatalf("QuantU8 avg recall@%d = %.4f, want >= 0.96", k, avgRecall)
			}

			// Filtered search exactness check.
			filter := func(docID uint64) bool { return docID%3 == 0 }
			for qi := 0; qi < 10; qi++ {
				got, err := idx.SearchInto(queries[qi], k, filter, scratch)
				if err != nil {
					t.Fatalf("filtered SearchInto(%d): %v", qi, err)
				}
				want := bruteForceTopK(docs, 100, deletedSet, filter, queries[qi], k)
				rec := recallAtK(got, want)
				if quant == QuantU16 && rec < 1.0 {
					t.Fatalf("filtered query %d QuantU16 recall@%d = %.4f\ngot:  %v\nwant: %v", qi, k, rec, got, want)
				}
				for _, h := range got {
					if !filter(h.DocID) || deletedSet[h.DocID] {
						t.Fatalf("filtered query returned forbidden doc %d", h.DocID)
					}
				}
			}

			// Approximate Seismic / BMW-alpha fast mode sanity check.
			approxHits, err := idx.SearchWithOptionsInto(queries[0], k, nil, SearchOptions{
				PruningFactor: 0.85,
				QueryMassCut:  0.95,
			}, scratch)
			if err != nil || len(approxHits) == 0 {
				t.Fatalf("approx SearchWithOptionsInto: len=%d err=%v", len(approxHits), err)
			}
		})
	}
}

func TestSparseIndexNegativeWeightsExact(t *testing.T) {
	idx, err := NewIndex(Config{Dim: 100})
	if err != nil {
		t.Fatal(err)
	}
	v1 := SparseVec{Dim: 100, Indices: []uint32{1, 5, 10}, Values: []float32{2.0, -1.0, 3.0}}
	v2 := SparseVec{Dim: 100, Indices: []uint32{1, 5, 10}, Values: []float32{-1.0, 4.0, 1.0}}
	_ = idx.Insert(1, v1)
	_ = idx.Insert(2, v2)
	q := SparseVec{Dim: 100, Indices: []uint32{1, 5, 10}, Values: []float32{1.0, 2.0, -0.5}}
	hits, err := idx.Search(q, 2)
	if err != nil {
		t.Fatal(err)
	}
	// dot(q, v2) = -1 + 8 - 0.5 = 6.5; dot(q, v1) = 2 - 2 - 1.5 = -1.5
	if len(hits) != 2 || hits[0].DocID != 2 || hits[1].DocID != 1 {
		t.Fatalf("signed hits = %v, want doc 2 then doc 1", hits)
	}
	if !almostEqual(hits[0].Score, 6.5, 1e-4) || !almostEqual(hits[1].Score, -1.5, 1e-4) {
		t.Fatalf("signed scores = %v, want 6.5 and -1.5", hits)
	}
}

func TestPersistenceVSPVRoundTripAndCorruption(t *testing.T) {
	rng := rand.New(rand.NewSource(777))
	docs := makeBGEM3Corpus(rng, 400, DefaultBGEM3Dim, 50)
	queries := makeBGEM3Corpus(rng, 10, DefaultBGEM3Dim, 24)

	for _, quant := range []Quantization{QuantU16, QuantU8} {
		t.Run(quant.String(), func(t *testing.T) {
			idx, err := NewIndex(Config{Dim: DefaultBGEM3Dim, Quantization: quant})
			if err != nil {
				t.Fatal(err)
			}
			for i, d := range docs {
				if err := idx.Insert(uint64(i+1), d); err != nil {
					t.Fatal(err)
				}
			}
			idx.Delete(5)
			idx.Delete(200)

			path := filepath.Join(t.TempDir(), "index.vspv")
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
				h1, err := idx.SearchInto(q, 10, nil, s1)
				if err != nil {
					t.Fatal(err)
				}
				h2, err := reopened.SearchInto(q, 10, nil, s2)
				if err != nil {
					t.Fatal(err)
				}
				if len(h1) != len(h2) {
					t.Fatalf("query %d len mismatch: %d vs %d", qi, len(h1), len(h2))
				}
				for i := range h1 {
					if h1[i].DocID != h2[i].DocID || !almostEqual(h1[i].Score, h2[i].Score, 1e-6) {
						t.Fatalf("query %d hit[%d] mismatch: %v vs %v", qi, i, h1[i], h2[i])
					}
				}
			}

			// Corrupt header, body, footer, truncation, and trailing bytes must fail closed.
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			corruptCases := []struct {
				name string
				mod  func([]byte) []byte
				want error
			}{
				{"bad-magic", func(b []byte) []byte { b[0] ^= 0xff; return b }, ErrBadMagic},
				{"corrupt-header", func(b []byte) []byte { b[20] ^= 0x01; return b }, ErrChecksumMismatch},
				{"corrupt-body", func(b []byte) []byte { b[vspvHeaderSize+10] ^= 0x55; return b }, ErrChecksumMismatch},
				{"corrupt-footer-magic", func(b []byte) []byte { b[len(b)-1] ^= 0x01; return b }, ErrCorruptFile},
				{"truncated-header", func(b []byte) []byte { return b[:vspvHeaderSize-1] }, ErrCorruptFile},
				{"truncated-tail", func(b []byte) []byte { return b[:len(b)-5] }, ErrCorruptFile},
				{"trailing-garbage", func(b []byte) []byte { return append(b, 0xaa) }, ErrCorruptFile},
			}
			for _, cc := range corruptCases {
				cp := append([]byte(nil), raw...)
				cp = cc.mod(cp)
				badPath := filepath.Join(t.TempDir(), cc.name+".vspv")
				if err := os.WriteFile(badPath, cp, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := Verify(badPath); !errors.Is(err, cc.want) {
					t.Errorf("%s: Verify err = %v, want %v", cc.name, err, cc.want)
				}
			}
		})
	}
}

func TestZeroAllocHotPaths(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping zero-alloc assertions under -race")
	}

	rng := rand.New(rand.NewSource(999))
	a := makeRandomBGEM3Vec(rng, DefaultBGEM3Dim, 64)
	b := makeRandomBGEM3Vec(rng, DefaultBGEM3Dim, 64)

	textBytes := FormatAppend(make([]byte, 0, 2048), a)
	textStr := string(textBytes)
	binF32, err := EncodeAppend(make([]byte, 0, 1024), a, ValueFloat32)
	if err != nil {
		t.Fatal(err)
	}
	binF16, err := EncodeAppend(make([]byte, 0, 1024), a, ValueFloat16)
	if err != nil {
		t.Fatal(err)
	}
	viewA, err := DecodeView(binF16)
	if err != nil {
		t.Fatal(err)
	}
	binB, err := EncodeAppend(make([]byte, 0, 1024), b, ValueFloat16)
	if err != nil {
		t.Fatal(err)
	}
	viewB, err := DecodeView(binB)
	if err != nil {
		t.Fatal(err)
	}

	var parsed SparseVec
	parsed.Indices = make([]uint32, 0, 128)
	parsed.Values = make([]float32, 0, 128)
	fmtBuf := make([]byte, 0, 2048)
	encBuf := make([]byte, 0, 1024)

	check := func(name string, fn func()) {
		t.Helper()
		allocs := testing.AllocsPerRun(100, fn)
		if allocs != 0 {
			t.Errorf("%s allocated %v allocs/op, want 0", name, allocs)
		}
	}

	var sink float32
	check("Dot", func() { sink = Dot(a, b) })
	check("NegativeInnerProduct", func() { sink = NegativeInnerProduct(a, b) })
	check("CosineDistance", func() { sink = CosineDistance(a, b) })
	check("L2Distance", func() { sink = L2Distance(a, b) })
	check("NormSq", func() { sink = NormSq(a) })
	check("DotView", func() { sink = DotView(viewA, viewB) })
	check("ParseInto", func() {
		if err := ParseInto(&parsed, textStr); err != nil {
			panic(err)
		}
	})
	check("ParseBytesInto", func() {
		if err := ParseBytesInto(&parsed, textBytes); err != nil {
			panic(err)
		}
	})
	check("FormatAppend", func() { fmtBuf = FormatAppend(fmtBuf[:0], a) })
	check("FormatViewAppend", func() { fmtBuf = FormatViewAppend(fmtBuf[:0], viewA) })
	check("EncodeAppend_F32", func() {
		var e error
		encBuf, e = EncodeAppend(encBuf[:0], a, ValueFloat32)
		if e != nil {
			panic(e)
		}
	})
	check("EncodeAppend_F16", func() {
		var e error
		encBuf, e = EncodeAppend(encBuf[:0], a, ValueFloat16)
		if e != nil {
			panic(e)
		}
	})
	check("DecodeView_F32", func() {
		v, e := DecodeView(binF32)
		if e != nil || v.NNZ() == 0 {
			panic("decode failed")
		}
	})
	check("DecodeView_F16", func() {
		v, e := DecodeView(binF16)
		if e != nil || v.NNZ() == 0 {
			panic("decode failed")
		}
	})
	check("DecodeInto", func() {
		if err := viewA.DecodeInto(&parsed); err != nil {
			panic(err)
		}
	})

	// Index SearchInto zero-alloc check.
	docs := makeBGEM3Corpus(rng, 1000, DefaultBGEM3Dim, 64)
	idx, err := NewIndex(Config{Dim: DefaultBGEM3Dim, Quantization: QuantU16, InitialCapacity: 1000})
	if err != nil {
		t.Fatal(err)
	}
	for i, d := range docs {
		if err := idx.Insert(uint64(i+1), d); err != nil {
			t.Fatal(err)
		}
	}
	idx.Seal()
	query := makeBGEM3Corpus(rng, 1, DefaultBGEM3Dim, 32)[0]
	scratch := NewSearchScratch()
	// Warm up scratch.
	hits, err := idx.SearchInto(query, 10, nil, scratch)
	if err != nil || len(hits) == 0 {
		t.Fatalf("warmup SearchInto: len=%d err=%v", len(hits), err)
	}
	check("SearchInto_Unfiltered", func() {
		h, e := idx.SearchInto(query, 10, nil, scratch)
		if e != nil || len(h) == 0 {
			panic("search failed")
		}
	})
	filterFn := func(docID uint64) bool { return docID%2 == 0 }
	_, _ = idx.SearchInto(query, 10, filterFn, scratch)
	check("SearchInto_Filtered", func() {
		h, e := idx.SearchInto(query, 10, filterFn, scratch)
		if e != nil || len(h) == 0 {
			panic("filtered search failed")
		}
	})
	_, _ = idx.SearchWithOptionsInto(query, 10, nil, SearchOptions{PruningFactor: 0.85, QueryMassCut: 0.9}, scratch)
	check("SearchWithOptionsInto_Seismic", func() {
		h, e := idx.SearchWithOptionsInto(query, 10, nil, SearchOptions{PruningFactor: 0.85, QueryMassCut: 0.9}, scratch)
		if e != nil || len(h) == 0 {
			panic("seismic search failed")
		}
	})
	_ = sink
}

// --- Test Corpus Generators & Brute-Force Oracle -----------------------------

// makeBGEM3Corpus generates realistic power-law (Zipfian) BGE-M3-shaped sparse
// vectors over a 250,002-token vocabulary with higher weights on rarer tokens.
func makeBGEM3Corpus(rng *rand.Rand, n int, dim uint32, avgNNZ int) []SparseVec {
	zipf := rand.NewZipf(rng, 1.15, 5.0, uint64(dim-1))
	out := make([]SparseVec, n)
	seen := make(map[uint32]struct{}, avgNNZ*2)

	for d := 0; d < n; d++ {
		clear(seen)
		nnz := avgNNZ/2 + rng.Intn(avgNNZ)
		if nnz < 8 {
			nnz = 8
		}
		if uint32(nnz) > dim {
			nnz = int(dim)
		}
		idx := make([]uint32, 0, nnz)
		for len(idx) < nnz {
			t := uint32(zipf.Uint64())
			if _, ok := seen[t]; ok {
				continue
			}
			seen[t] = struct{}{}
			idx = append(idx, t)
		}
		sort.Slice(idx, func(i, j int) bool { return idx[i] < idx[j] })
		val := make([]float32, len(idx))
		for i, t := range idx {
			// Realistic BGE-M3 lexical weight: rarer tokens carry higher IDF-like weight.
			idfBoost := 0.25 + 0.35*math.Log1p(float64(t+1))/math.Log1p(float64(dim))
			w := float32((0.1 + rng.Float64()*2.5) * idfBoost)
			val[i] = w
		}
		out[d] = SparseVec{Dim: dim, Indices: idx, Values: val}
	}
	return out
}

func makeRandomBGEM3Vec(rng *rand.Rand, dim uint32, nnz int) SparseVec {
	return makeBGEM3Corpus(rng, 1, dim, nnz)[0]
}

func makeRandomSignedVec(rng *rand.Rand, dim uint32, nnz int, allowNeg bool) SparseVec {
	if uint32(nnz) > dim {
		nnz = int(dim)
	}
	seen := make(map[uint32]struct{}, nnz)
	idx := make([]uint32, 0, nnz)
	for len(idx) < nnz {
		t := uint32(rng.Intn(int(dim)))
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		idx = append(idx, t)
	}
	sort.Slice(idx, func(i, j int) bool { return idx[i] < idx[j] })
	val := make([]float32, nnz)
	for i := range val {
		v := float32(0.05 + rng.Float64()*4.0)
		if allowNeg && rng.Intn(2) == 0 {
			v = -v
		}
		val[i] = v
	}
	return SparseVec{Dim: dim, Indices: idx, Values: val}
}

func bruteForceTopK(docs []SparseVec, idBase uint64, deleted map[uint64]bool, filter func(uint64) bool, q SparseVec, k int) []Hit {
	hits := make([]Hit, 0, len(docs))
	for i, d := range docs {
		id := idBase + uint64(i)
		if deleted[id] {
			continue
		}
		if filter != nil && !filter(id) {
			continue
		}
		s := Dot(q, d)
		if s > 0 {
			hits = append(hits, Hit{DocID: id, Score: s})
		}
	}
	sort.Slice(hits, func(i, j int) bool {
		return idxutil.NaNLast.Better(hits[i], hits[j])
	})
	if len(hits) > k {
		hits = hits[:k]
	}
	return hits
}

func recallAtK(got, want []Hit) float64 {
	if len(want) == 0 {
		if len(got) == 0 {
			return 1.0
		}
		return 0.0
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
