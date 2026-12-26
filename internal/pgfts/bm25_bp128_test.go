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

func naiveBM25ExactTopK(vecs []TSVector, q *TSQuery, k int) []BM25Hit {
	numDocs := len(vecs)
	if numDocs == 0 || k <= 0 {
		return nil
	}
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

	posTerms := make(map[string]struct{})
	var collectPos func(int32, bool)
	collectPos = func(ni int32, neg bool) {
		n := q.Nodes[ni]
		switch n.Op {
		case OpLexeme:
			if !neg {
				posTerms[string(q.LexemeBytes(ni))] = struct{}{}
			}
		case OpNot:
			collectPos(n.Left, !neg)
		case OpAnd, OpOr:
			collectPos(n.Left, neg)
			collectPos(n.Right, neg)
		}
	}
	collectPos(q.Root, false)

	dfs := make(map[string]int, len(posTerms))
	for term := range posTerms {
		tb := []byte(term)
		for i := range vecs {
			if vecs[i].FindLexeme(tb) >= 0 {
				dfs[term]++
			}
		}
	}

	var hits []BM25Hit
	for i := range vecs {
		if !Match(&vecs[i], q) {
			continue
		}
		score := 0.0
		for term := range posTerms {
			df := dfs[term]
			if df == 0 {
				continue
			}
			if ei := vecs[i].FindLexeme([]byte(term)); ei >= 0 {
				tf := vecs[i].Entries[ei].PosLen
				if tf == 0 {
					tf = 1
				}
				score += bm25Score(bm25IDF(numDocs, df), tf, docLens[i], avgLen)
			}
		}
		hits = append(hits, BM25Hit{DocID: uint32(i), Score: float32(score)})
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

func TestBP128ExactBooleanAndGlobalBM25ParityAndZeroAllocs(t *testing.T) {
	const numDocs = 2000
	docs := lexSimplexCorpus(numDocs)
	builder := NewBP128Builder(ConfigPortuguese)
	vecs := make([]TSVector, numDocs)
	for i, doc := range docs {
		ToTSVectorInto(&vecs[i], ConfigPortuguese, doc)
		builder.AddDocBytes([]byte(doc))
	}
	idx := builder.Build()

	var sc BP128Scratch
	// Eligible exact boolean queries.
	for _, expr := range []string{
		"arrendamento | urbano",
		"arrendamento & urbano",
		"contrato & !hipoteca",
		"(arrendamento | hipoteca) & !penhora",
		"tribunal & recurso & !banco",
		"arrendamento & arrendamento",
		"arrendamento & missingtermxyz",
		"arrendamento & !missingtermxyz",
		"arrendamento & !arrendamento",
		"!!arrendamento",
	} {
		var q TSQuery
		if err := ToTSQueryInto(&q, ConfigPortuguese, expr); err != nil {
			t.Fatalf("ToTSQueryInto(%q): %v", expr, err)
		}
		got, handled, err := idx.SearchBM25ExactInto(&q, 10, nil, &sc)
		if err != nil || !handled {
			t.Fatalf("query %q: handled=%v err=%v", expr, handled, err)
		}
		want := naiveBM25ExactTopK(vecs, &q, 10)
		if len(got) != len(want) {
			t.Fatalf("query %q len=%d want=%d", expr, len(got), len(want))
		}
		for i := range want {
			if got[i].DocID != want[i].DocID || math.Abs(float64(got[i].Score-want[i].Score)) > 1e-4 {
				t.Fatalf("query %q rank %d: got %+v want %+v", expr, i, got[i], want[i])
			}
		}
	}

	// Unsupported queries must decline fail-closed (handled=false).
	for _, expr := range []string{
		"arrendamento <-> urbano",
		"arrendamento:*",
		"arrendamento:A",
		"!arrendamento",
	} {
		var q TSQuery
		if err := ToTSQueryInto(&q, ConfigPortuguese, expr); err != nil {
			t.Fatalf("ToTSQueryInto(%q): %v", expr, err)
		}
		if _, handled, err := idx.SearchBM25ExactInto(&q, 10, nil, &sc); err != nil || handled {
			t.Fatalf("expected fallback for %q, got handled=%v err=%v", expr, handled, err)
		}
	}

	// Single-doc and empty-corpus edge cases.
	empty := NewBP128Builder(ConfigEnglish).Build()
	var qSingle TSQuery
	PlainToTSQueryInto(&qSingle, ConfigEnglish, "alpha")
	if hits, handled, err := empty.SearchBM25ExactInto(&qSingle, 5, nil, &sc); err != nil || !handled || len(hits) != 0 {
		t.Fatalf("empty corpus: hits=%v handled=%v err=%v", hits, handled, err)
	}
	oneBuilder := NewBP128Builder(ConfigEnglish)
	oneBuilder.AddDocBytes([]byte("alpha beta"))
	one := oneBuilder.Build()
	if hits, handled, err := one.SearchBM25ExactInto(&qSingle, 5, nil, &sc); err != nil || !handled || len(hits) != 1 || hits[0].DocID != 0 {
		t.Fatalf("single doc: hits=%v handled=%v err=%v", hits, handled, err)
	}

	// Zero-alloc gate on warm exact boolean AND NOT query.
	var qBool TSQuery
	if err := ToTSQueryInto(&qBool, ConfigPortuguese, "(arrendamento | hipoteca) & !penhora"); err != nil {
		t.Fatal(err)
	}
	hits := make([]BM25Hit, 0, 10)
	run := func() {
		var handled bool
		var err error
		hits, handled, err = idx.SearchBM25ExactInto(&qBool, 10, hits, &sc)
		if err != nil || !handled {
			t.Fatalf("handled=%v err=%v", handled, err)
		}
	}
	for range 4 {
		run()
	}
	if allocs := testing.AllocsPerRun(50, run); allocs != 0 {
		t.Fatalf("SearchBM25ExactInto boolean allocs=%v, want 0", allocs)
	}
}

func TestBP128CountExactParityAndZeroAllocs(t *testing.T) {
	b := NewBP128Builder(ConfigEnglish)
	vocab := []string{"consensus", "raft", "paxos", "quorum", "wal", "mvcc", "snapshot", "btree"}
	for d := range 2000 {
		var buf []byte
		if d%3 == 0 {
			buf = append(buf, "consensus "...)
		}
		if d%5 == 0 {
			buf = append(buf, "raft "...)
		}
		if d%7 == 0 {
			buf = append(buf, "paxos "...)
		}
		buf = append(buf, vocab[d%len(vocab)]...)
		b.AddDocBytes(buf)
	}
	idx := b.Build()
	var sc BP128Scratch
	var hits []BM25Hit
	queries := []string{
		"consensus",
		"consensus & raft",
		"raft & consensus & paxos",
		"consensus | paxos",
		"(consensus | raft) & !paxos",
		"consensus & missingterm",
		"raft & raft",
		"!missingterm",
	}
	isDead := func(id uint32) bool { return id%11 == 0 }
	for _, qs := range queries {
		var q TSQuery
		if err := ToTSQueryInto(&q, ConfigEnglish, qs); err != nil {
			t.Fatalf("parse %q: %v", qs, err)
		}
		wantHits, wantOK, err := idx.SearchBM25ExactInto(&q, idx.NumDocs(), hits[:0], &sc)
		if err != nil {
			t.Fatalf("SearchBM25ExactInto(%q): %v", qs, err)
		}
		hits = wantHits
		got, gotOK, err := idx.CountExactInto(&q, &sc, nil)
		if err != nil {
			t.Fatalf("CountExactInto(%q): %v", qs, err)
		}
		if gotOK != wantOK || (wantOK && got != int64(len(wantHits))) {
			t.Fatalf("query %q: got=(%d,%v) want=(%d,%v)", qs, got, gotOK, len(wantHits), wantOK)
		}
		if !wantOK {
			continue
		}
		var wantLive int64
		for _, h := range wantHits {
			if !isDead(h.DocID) {
				wantLive++
			}
		}
		gotLive, liveOK, err := idx.CountExactInto(&q, &sc, isDead)
		if err != nil || !liveOK || gotLive != wantLive {
			t.Fatalf("query %q (dead filter): got=(%d,%v) want=%d err=%v", qs, gotLive, liveOK, wantLive, err)
		}
		// Warm 0-alloc gate for clean CountExactInto (isDead == nil).
		for range 4 {
			_, _, _ = idx.CountExactInto(&q, &sc, nil)
		}
		if allocs := testing.AllocsPerRun(50, func() {
			if _, ok, err := idx.CountExactInto(&q, &sc, nil); err != nil || !ok {
				t.Fatalf("CountExactInto(%q): ok=%v err=%v", qs, ok, err)
			}
		}); allocs != 0 {
			t.Fatalf("CountExactInto(%q) warm allocs=%.2f, want 0", qs, allocs)
		}
	}
}

func BenchmarkBP128CountVsSearch(b *testing.B) {
	builder := NewBP128Builder(ConfigEnglish)
	vocab := []string{"storage", "index", "query", "btree", "journal", "cache", "raft", "consensus", "shard", "tablet"}
	for d := range 10000 {
		var buf []byte
		if d%3 == 0 {
			buf = append(buf, "consensus "...)
		}
		if d%4 == 0 {
			buf = append(buf, "raft "...)
		}
		buf = append(buf, vocab[d%len(vocab)]...)
		builder.AddDocBytes(buf)
	}
	idx := builder.Build()
	var q TSQuery
	if err := ToTSQueryInto(&q, ConfigEnglish, "consensus & raft"); err != nil {
		b.Fatal(err)
	}
	var sc BP128Scratch
	hits := make([]BM25Hit, 0, idx.NumDocs())
	b.Run("SearchBM25ExactInto", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			hits, _, err = idx.SearchBM25ExactInto(&q, idx.NumDocs(), hits[:0], &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("CountExactInto", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := idx.CountExactInto(&q, &sc, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestBP128LaterBlockTopKRegression(t *testing.T) {
	// Place low-scoring tf=1 docs across early BP128 blocks and high-scoring
	// tf=5 short docs in later blocks. Previously SearchBM25Into and
	// searchBM25ExactInternal pruned globally using only block 0's blockMax and
	// terminated before reaching the true top-K documents.
	builder := NewBP128Builder(ConfigSimple)
	const totalDocs = 1024
	for d := range totalDocs {
		switch d {
		case 700:
			builder.AddDocBytes([]byte("alpha alpha alpha alpha alpha"))
		case 850:
			builder.AddDocBytes([]byte("alpha alpha alpha beta beta"))
		case 950:
			builder.AddDocBytes([]byte("alpha alpha alpha alpha gamma"))
		default:
			if d%3 == 0 {
				builder.AddDocBytes([]byte("alpha beta pad1 pad2 pad3 pad4 pad5 pad6 pad7 pad8"))
			} else {
				builder.AddDocBytes([]byte("alpha gamma pad1 pad2 pad3 pad4 pad5 pad6 pad7 pad8 pad9 pad10"))
			}
		}
	}
	idx := builder.Build()
	var sc BP128Scratch

	for _, qs := range []string{"alpha", "alpha | beta", "alpha & gamma", "alpha & !beta"} {
		var q TSQuery
		if err := ParseTSQueryInto(&q, qs); err != nil {
			t.Fatalf("parse %q: %v", qs, err)
		}
		exhaustive, handled, err := idx.SearchBM25ExactInto(&q, idx.NumDocs(), nil, &sc)
		if err != nil || !handled {
			t.Fatalf("exhaustive %q: handled=%v err=%v", qs, handled, err)
		}
		for _, k := range []int{1, 2, 5} {
			got, gHandled, gErr := idx.SearchBM25ExactInto(&q, k, nil, &sc)
			if gErr != nil || !gHandled {
				t.Fatalf("query %q k=%d: handled=%v err=%v", qs, k, gHandled, gErr)
			}
			want := exhaustive
			if len(want) > k {
				want = want[:k]
			}
			if len(got) != len(want) {
				t.Fatalf("query %q k=%d: len got=%d want=%d", qs, k, len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("query %q k=%d hit[%d]: got=%+v want=%+v", qs, k, i, got[i], want[i])
				}
			}
		}
		// Warm 0.00 allocs/run check.
		hits := make([]BM25Hit, 0, 5)
		for range 5 {
			hits, _, err = idx.SearchBM25ExactInto(&q, 5, hits[:0], &sc)
			if err != nil {
				t.Fatal(err)
			}
		}
		allocs := testing.AllocsPerRun(50, func() {
			var err error
			hits, _, err = idx.SearchBM25ExactInto(&q, 5, hits[:0], &sc)
			if err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("query %q: got %.2f allocs/run, want 0.00", qs, allocs)
		}
	}
}

func BenchmarkBP128Unpack128(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	var dst [bp128BlockDocs]uint32
	for _, bw := range []uint8{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 16, 20, 32} {
		var mask uint32
		if bw == 32 {
			mask = math.MaxUint32
		} else {
			mask = (uint32(1) << bw) - 1
		}
		var vals [bp128BlockDocs]uint32
		for i := range vals {
			vals[i] = rng.Uint32() & mask
		}
		packed := bp128PackBlock(nil, vals[:], bw)
		b.Run("bw="+string(rune('0'+bw/10))+string(rune('0'+bw%10)), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				bp128Unpack128Impl(packed, bw, &dst)
			}
			benchIntSink = int(dst[0] ^ dst[127])
		})
	}
}

func BenchmarkBP128DecodeBlockDelta1(b *testing.B) {
	rng := rand.New(rand.NewSource(99))
	var dst [bp128BlockDocs]uint32
	for _, bw := range []uint8{1, 4, 5, 8, 12, 16} {
		mask := (uint32(1) << bw) - 1
		var vals [bp128BlockDocs]uint32
		for i := range vals {
			vals[i] = rng.Uint32() & mask
		}
		packed := bp128PackBlock(nil, vals[:], bw)
		b.Run("bw="+string(rune('0'+bw/10))+string(rune('0'+bw%10)), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				bp128Unpack128Delta1(packed, bw, true, 100, &dst)
			}
			benchIntSink = int(dst[0] ^ dst[127])
		})
	}
}

func TestBP128Unpack128Delta1AndAdd1Parity(t *testing.T) {
	rng := rand.New(rand.NewSource(2026))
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
		for _, hasPrev := range []bool{false, true} {
			prevInit := uint32(0)
			if hasPrev {
				prevInit = 12345
			}
			bp128Unpack128Delta1(packed, bw, hasPrev, prevInit, &got)
			prev := prevInit
			hp := hasPrev
			for i := range vals {
				if hp {
					prev = prev + vals[i] + 1
				} else {
					prev = vals[i]
					hp = true
				}
				want[i] = prev
			}
			if got != want {
				t.Fatalf("delta1 bw=%d hasPrev=%v mismatch: got[0..3]=%v want[0..3]=%v", bw, hasPrev, got[:4], want[:4])
			}
		}
		bp128Unpack128Add1(packed, bw, &got)
		for i := range vals {
			want[i] = vals[i] + 1
		}
		if got != want {
			t.Fatalf("add1 bw=%d mismatch: got[0..3]=%v want[0..3]=%v", bw, got[:4], want[:4])
		}
	}
}
