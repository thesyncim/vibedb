package pgfts

import (
	"math"
	"math/rand"
	"slices"
	"testing"
)

func TestBP128PackUnpackAndRoundTrip(t *testing.T) {
	// 1. Differential parity across every bit width 0..32.
	rng := rand.New(rand.NewSource(12345))
	var vals, got, want [bp128BlockDocs]uint32
	for bw := uint8(0); bw <= 32; bw++ {
		var mask uint32
		if bw == 32 {
			mask = math.MaxUint32
		} else if bw > 0 {
			mask = (uint32(1) << bw) - 1
		}
		for i := range vals {
			vals[i] = rng.Uint32() & mask
		}
		packed := bp128PackBlock(nil, vals[:], bw)
		bp128Unpack128Impl(packed, bw, &got)
		bp128Unpack128Scalar(packed, bw, &want)
		if got != vals || want != vals {
			t.Fatalf("bw=%d mismatch: got[0..3]=%v want[0..3]=%v orig[0..3]=%v", bw, got[:4], want[:4], vals[:4])
		}
	}

	// 2. Build on lexSimplexCorpus(2000), verify exact BM25 parity vs exhaustive scan,
	//    round-trip MarshalAppend / UnmarshalBP128Index, and fail-closed corruption checks.
	const numDocs = 2000
	docs := lexSimplexCorpus(numDocs)
	builder := NewBP128Builder(ConfigPortuguese)
	vecs := make([]TSVector, numDocs)
	for i, doc := range docs {
		ToTSVectorInto(&vecs[i], ConfigPortuguese, doc)
		builder.AddTSVector(&vecs[i])
	}
	idx := builder.Build()
	t.Logf("BP128 corpus=%d docs=%d terms=%d postings=%d raw=%.2f B/post bp128=%.2f B/post (%.2fx)",
		numDocs, idx.NumDocs(), idx.NumTerms(), idx.TotalPostings(), 8.0, idx.BytesPerPosting(), 8.0/idx.BytesPerPosting())

	raw := idx.MarshalAppend(nil)
	dec, err := UnmarshalBP128Index(raw)
	if err != nil {
		t.Fatalf("UnmarshalBP128Index: %v", err)
	}

	// Fail-closed corruption checks.
	for cut := 0; cut < len(raw); cut += 1397 {
		if _, err := UnmarshalBP128Index(raw[:cut]); err == nil {
			t.Fatalf("expected error on truncation cut=%d", cut)
		}
	}
	bad := slices.Clone(raw)
	bad[len(bad)-1] ^= 0x01
	if _, err := UnmarshalBP128Index(bad); err == nil {
		t.Fatal("expected CRC failure")
	}
	bad = slices.Clone(raw)
	bad[6] = 1 // reserved byte
	if _, err := UnmarshalBP128Index(bad); err == nil {
		t.Fatal("expected reserved byte failure")
	}

	var sc BP128Scratch
	for _, qText := range []string{
		"arrendamento urbano indemnização",
		"responsabilidade civil contrato",
		"hipoteca penhora banco",
		"tribunal acórdão recurso",
	} {
		var q TSQuery
		PlainToTSQueryInto(&q, ConfigPortuguese, qText)
		gotHits, err := idx.SearchBM25Into(&q, 10, nil, &sc)
		if err != nil {
			t.Fatal(err)
		}
		decHits, err := dec.SearchBM25Into(&q, 10, nil, &sc)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(gotHits, decHits) {
			t.Fatalf("query %q roundtrip mismatch: %v vs %v", qText, gotHits, decHits)
		}
		wantHits := naiveBM25TopK(vecs, &q, 10)
		if len(gotHits) != len(wantHits) {
			t.Fatalf("query %q len mismatch: got %d want %d", qText, len(gotHits), len(wantHits))
		}
		for i := range wantHits {
			if gotHits[i].DocID != wantHits[i].DocID || math.Abs(float64(gotHits[i].Score-wantHits[i].Score)) > 1e-4 {
				t.Fatalf("query %q rank %d mismatch: got %+v want %+v", qText, i, gotHits[i], wantHits[i])
			}
		}
	}
}

func naiveBM25TopK(vecs []TSVector, q *TSQuery, k int) []BM25Hit {
	numDocs := len(vecs)
	docLens := make([]uint32, numDocs)
	var total uint64
	for i := range vecs {
		var dl uint32
		for j := range vecs[i].Entries {
			tf := vecs[i].Entries[j].PosLen
			if tf == 0 {
				tf = 1
			}
			dl += tf
		}
		docLens[i] = dl
		total += uint64(dl)
	}
	avgLen := float64(total) / float64(numDocs)

	// Collect unique positive non-prefix lexemes from q.
	seen := make(map[string]struct{})
	var walk func(int32)
	walk = func(ni int32) {
		n := q.Nodes[ni]
		switch n.Op {
		case OpLexeme:
			seen[string(q.LexemeBytes(ni))] = struct{}{}
		case OpNot:
			return
		case OpAnd, OpOr, OpPhrase:
			walk(n.Left)
			walk(n.Right)
		}
	}
	walk(q.Root)

	scores := make([]float64, numDocs)
	for term := range seen {
		tb := []byte(term)
		df := 0
		for i := range vecs {
			if vecs[i].FindLexeme(tb) >= 0 {
				df++
			}
		}
		if df == 0 {
			continue
		}
		idf := bm25IDF(numDocs, df)
		for i := range vecs {
			if ei := vecs[i].FindLexeme(tb); ei >= 0 {
				tf := vecs[i].Entries[ei].PosLen
				if tf == 0 {
					tf = 1
				}
				scores[i] += bm25Score(idf, tf, docLens[i], avgLen)
			}
		}
	}
	var hits []BM25Hit
	for i, sc := range scores {
		if sc > 0 {
			hits = append(hits, BM25Hit{DocID: uint32(i), Score: float32(sc)})
		}
	}
	slices.SortFunc(hits, func(a, b BM25Hit) int {
		if a.Score > b.Score {
			return -1
		}
		if a.Score < b.Score {
			return 1
		}
		if a.DocID < b.DocID {
			return -1
		}
		if a.DocID > b.DocID {
			return 1
		}
		return 0
	})
	if len(hits) > k {
		hits = hits[:k]
	}
	return hits
}

func TestBP128ZeroAllocs(t *testing.T) {
	const numDocs = 2000
	docs := lexSimplexCorpus(numDocs)
	builder := NewBP128Builder(ConfigPortuguese)
	var v TSVector
	for _, doc := range docs {
		ToTSVectorInto(&v, ConfigPortuguese, doc)
		builder.AddTSVector(&v)
	}
	idx := builder.Build()
	var q TSQuery
	PlainToTSQueryInto(&q, ConfigPortuguese, "arrendamento urbano indemnização")
	var sc BP128Scratch
	hits := make([]BM25Hit, 0, 10)
	run := func() {
		var err error
		hits, err = idx.SearchBM25Into(&q, 10, hits, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		run()
	}
	if allocs := testing.AllocsPerRun(50, run); allocs != 0 {
		t.Fatalf("BP128Index.SearchBM25Into: %.2f allocs/run, want 0", allocs)
	}
}

func FuzzBP128(f *testing.F) {
	f.Add([]byte{8, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	f.Add([]byte{16, 0xff, 0xaa, 0x55, 0x00, 0x13, 0x37, 0xde, 0xad, 0xbe, 0xef})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = UnmarshalBP128Index(data)
		if len(data) < 2 {
			return
		}
		bw := data[0] % 33
		var vals, got, want [bp128BlockDocs]uint32
		var mask uint32
		if bw == 32 {
			mask = math.MaxUint32
		} else if bw > 0 {
			mask = (uint32(1) << bw) - 1
		}
		pos := 1
		for i := range vals {
			v := uint32(data[pos%len(data)]) |
				(uint32(data[(pos+1)%len(data)]) << 8) |
				(uint32(data[(pos+2)%len(data)]) << 16) |
				(uint32(data[(pos+3)%len(data)]) << 24)
			vals[i] = v & mask
			pos += 3
		}
		packed := bp128PackBlock(nil, vals[:], bw)
		bp128Unpack128Impl(packed, bw, &got)
		bp128Unpack128Scalar(packed, bw, &want)
		if got != vals || want != vals {
			t.Fatalf("bw=%d mismatch", bw)
		}
	})
}

func BenchmarkBP128BM25Corpus2000(b *testing.B) {
	const numDocs = 2000
	docs := lexSimplexCorpus(numDocs)
	builder := NewBP128Builder(ConfigPortuguese)
	var v TSVector
	for _, doc := range docs {
		ToTSVectorInto(&v, ConfigPortuguese, doc)
		builder.AddTSVector(&v)
	}
	idx := builder.Build()
	var q TSQuery
	PlainToTSQueryInto(&q, ConfigPortuguese, "arrendamento urbano indemnização")
	var sc BP128Scratch
	hits := make([]BM25Hit, 0, 10)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		hits, _ = idx.SearchBM25Into(&q, 10, hits, &sc)
	}
	b.ReportMetric(idx.BytesPerPosting(), "B/post")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N), "ns/q")
	benchIntSink = len(hits)
}
