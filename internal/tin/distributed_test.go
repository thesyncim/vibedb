package tin

import (
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"
)

func TestShardAndGlobalStatsWireRoundTripAndZeroAlloc(t *testing.T) {
	ss := ShardStats{
		ShardID:     7,
		DocCount:    12345,
		TotalDocLen: 987654,
		TermDFs: []TermDF{
			{Term: 100, DF: 42},
			{Term: 200, DF: 9001},
			{Term: 300, DF: 0},
		},
	}
	buf := ss.AppendEncode(nil)
	var dec ShardStats
	if err := dec.Decode(buf); err != nil {
		t.Fatalf("ShardStats.Decode: %v", err)
	}
	if dec.ShardID != ss.ShardID || dec.DocCount != ss.DocCount || dec.TotalDocLen != ss.TotalDocLen || len(dec.TermDFs) != len(ss.TermDFs) {
		t.Fatalf("ShardStats mismatch: got %+v, want %+v", dec, ss)
	}
	for i := range ss.TermDFs {
		if dec.TermDFs[i] != ss.TermDFs[i] {
			t.Fatalf("TermDF[%d] mismatch: got %+v, want %+v", i, dec.TermDFs[i], ss.TermDFs[i])
		}
	}

	// Zero-alloc encode & decode when warm.
	if allocs := testing.AllocsPerRun(50, func() {
		buf = ss.AppendEncode(buf[:0])
		if err := dec.Decode(buf); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("ShardStats wire round-trip allocated %v, want 0", allocs)
	}

	// Corrupt payloads fail closed.
	if err := dec.Decode(nil); err == nil {
		t.Fatal("empty ShardStats accepted")
	}
	bad := append([]byte(nil), buf...)
	bad[0] ^= 0xFF
	if err := dec.Decode(bad); err == nil {
		t.Fatal("bad magic ShardStats accepted")
	}
	if err := dec.Decode(buf[:len(buf)-1]); err == nil {
		t.Fatal("truncated ShardStats accepted")
	}

	// GlobalStats round-trip + zero alloc.
	var gs, gsDec GlobalStats
	MergeGlobalStats([]ShardStats{ss, {
		ShardID:     8,
		DocCount:    5000,
		TotalDocLen: 400000,
		TermDFs: []TermDF{
			{Term: 100, DF: 58},
			{Term: 200, DF: 999},
			{Term: 300, DF: 10},
		},
	}}, &gs)
	gbuf := gs.AppendEncode(nil)
	if err := gsDec.Decode(gbuf); err != nil {
		t.Fatalf("GlobalStats.Decode: %v", err)
	}
	if gsDec.DocCount != gs.DocCount || gsDec.TotalDocLen != gs.TotalDocLen || gsDec.AvgDocLen != gs.AvgDocLen {
		t.Fatalf("GlobalStats header mismatch: got %+v, want %+v", gsDec, gs)
	}
	for i := range gs.Terms {
		if gsDec.Terms[i] != gs.Terms[i] {
			t.Fatalf("GlobalStats term[%d] mismatch: got %+v, want %+v", i, gsDec.Terms[i], gs.Terms[i])
		}
	}
	if allocs := testing.AllocsPerRun(50, func() {
		gbuf = gs.AppendEncode(gbuf[:0])
		if err := gsDec.Decode(gbuf); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("GlobalStats wire round-trip allocated %v, want 0", allocs)
	}
}

func buildDistributedCorpus(nDocs int) []struct {
	id   DocID
	text string
} {
	rng := rand.New(rand.NewSource(42))
	vocab := []string{
		"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta",
		"database", "search", "vector", "shard", "raft", "index", "query", "score",
	}
	docs := make([]struct {
		id   DocID
		text string
	}, nDocs)
	var sb strings.Builder
	for i := 0; i < nDocs; i++ {
		sb.Reset()
		sb.WriteString("common ")
		if i%3 == 0 {
			sb.WriteString("alpha ")
		}
		if i%5 == 0 {
			sb.WriteString("beta ")
		}
		if i%17 == 0 {
			sb.WriteString("rare ")
		}
		if i%41 == 0 {
			sb.WriteString("alpha alpha alpha rare ")
		}
		extra := 4 + rng.Intn(16)
		for j := 0; j < extra; j++ {
			sb.WriteString(vocab[rng.Intn(len(vocab))])
			sb.WriteByte(' ')
		}
		docs[i] = struct {
			id   DocID
			text string
		}{id: DocID(i + 1), text: sb.String()}
	}
	return docs
}

func TestDistributedExactParityWithSingleNode(t *testing.T) {
	docs := buildDistributedCorpus(1200)
	mono := NewIndex()
	for _, d := range docs {
		mono.Add(d.id, d.text)
	}
	mono.Seal()

	hCommon, _ := FoldTerm("common")
	hAlpha, _ := FoldTerm("alpha")
	hBeta, _ := FoldTerm("beta")
	hRare, _ := FoldTerm("rare")
	hMissing, _ := FoldTerm("nonexistentterm")

	queries := []struct {
		name string
		q    Query
	}{
		{"single_common", Query{Op: OpTerm, Term: hCommon}},
		{"single_alpha_boost", Query{Op: OpTerm, Term: hAlpha, Boost: 2.5}},
		{"single_rare", Query{Op: OpTerm, Term: hRare}},
		{"single_missing", Query{Op: OpTerm, Term: hMissing}},
		{"and_selective", Query{Op: OpAnd, Kids: []Query{{Op: OpTerm, Term: hRare}, {Op: OpTerm, Term: hCommon}}}},
		{"and_unselective", Query{Op: OpAnd, Kids: []Query{{Op: OpTerm, Term: hCommon}, {Op: OpTerm, Term: hAlpha}}}},
		{"and_3way", Query{Op: OpAnd, Kids: []Query{{Op: OpTerm, Term: hCommon}, {Op: OpTerm, Term: hAlpha}, {Op: OpTerm, Term: hBeta}}}},
		{"and_duplicate_term", Query{Op: OpAnd, Kids: []Query{{Op: OpTerm, Term: hAlpha}, {Op: OpTerm, Term: hAlpha}}}},
		{"or_skewed", Query{Op: OpOr, Kids: []Query{{Op: OpTerm, Term: hRare, Boost: 3.0}, {Op: OpTerm, Term: hAlpha}}}},
		{"or_3way", Query{Op: OpOr, Kids: []Query{{Op: OpTerm, Term: hRare}, {Op: OpTerm, Term: hBeta}, {Op: OpTerm, Term: hCommon}}}},
		{"or_with_missing", Query{Op: OpOr, Kids: []Query{{Op: OpTerm, Term: hMissing}, {Op: OpTerm, Term: hRare}}}},
	}

	monoExec := NewShardFanoutExecutor([]*Index{mono}, 1)
	defer monoExec.Close()

	for _, nShards := range []int{2, 4, 8} {
		// Partition docs across nShards (hash-striped so every shard has a mix),
		// plus append one completely empty shard to test zero-doc shard handling.
		shards := make([]*Index, nShards+1)
		for i := range shards {
			shards[i] = NewIndex()
		}
		for i, d := range docs {
			shards[i%nShards].Add(d.id, d.text)
		}
		for _, s := range shards {
			s.Seal()
		}

		exec := NewShardFanoutExecutor(shards, nShards)
		for _, tc := range queries {
			for _, topK := range []int{0, 1, 10, 50, 2000} {
				wantMonoExec, ok := monoExec.Search(tc.q, topK, nil)
				if !ok {
					t.Fatalf("1-shard %s topK=%d: Search returned ok=false", tc.name, topK)
				}
				got, ok := exec.Search(tc.q, topK, nil)
				if !ok {
					t.Fatalf("N=%d %s topK=%d: Search returned ok=false", nShards, tc.name, topK)
				}
				// 1. Exact bit-for-bit parity between 1-shard and N-shard executors.
				if len(got) != len(wantMonoExec) {
					t.Fatalf("N=%d %s topK=%d: len=%d, want %d", nShards, tc.name, topK, len(got), len(wantMonoExec))
				}
				for i := range wantMonoExec {
					if got[i].Doc != wantMonoExec[i].Doc ||
						math.Float64bits(got[i].Score) != math.Float64bits(wantMonoExec[i].Score) {
						t.Fatalf("N=%d vs 1-shard %s topK=%d rank %d: got %+v (%x), want %+v (%x)",
							nShards, tc.name, topK, i,
							got[i], math.Float64bits(got[i].Score),
							wantMonoExec[i], math.Float64bits(wantMonoExec[i].Score))
					}
				}
				// 2. Parity against monolithic Index.Score.
				if topK > 0 {
					want := mono.Score(tc.q, topK, nil)
					if len(got) != len(want) {
						t.Fatalf("N=%d %s topK=%d vs mono.Score: len=%d, want %d", nShards, tc.name, topK, len(got), len(want))
					}
					for i := range want {
						if tc.q.Op == OpTerm || len(tc.q.Kids) <= 2 {
							if got[i].Doc != want[i].Doc ||
								math.Float64bits(got[i].Score) != math.Float64bits(want[i].Score) {
								t.Fatalf("N=%d %s topK=%d rank %d vs mono.Score: got %+v, want %+v",
									nShards, tc.name, topK, i, got[i], want[i])
							}
						} else if math.Abs(got[i].Score-want[i].Score) > 1e-12*math.Max(1, math.Abs(want[i].Score)) {
							t.Fatalf("N=%d %s topK=%d rank %d vs mono.Score: score %.17g != %.17g",
								nShards, tc.name, topK, i, got[i].Score, want[i].Score)
						}
					}
				}
			}
		}
		exec.Close()
	}
}

func TestDistributedTopKMergerDeterministicTieBreak(t *testing.T) {
	results := []ShardResult{
		{ShardID: 2, Hits: []Scored{{Doc: 1, Score: 5.0}, {Doc: 9, Score: 3.0}}},
		{ShardID: 0, Hits: []Scored{{Doc: 10, Score: 5.0}, {Doc: 2, Score: 3.0}}},
		{ShardID: 1, Hits: []Scored{{Doc: 5, Score: 5.0}, {Doc: 6, Score: 5.0}}},
	}
	var merger DistributedTopKMerger
	got := merger.Merge(results, 5, nil)
	want := []ShardHit{
		{ShardID: 0, Doc: 10, Score: 5.0},
		{ShardID: 1, Doc: 5, Score: 5.0},
		{ShardID: 1, Doc: 6, Score: 5.0},
		{ShardID: 2, Doc: 1, Score: 5.0},
		{ShardID: 0, Doc: 2, Score: 3.0},
	}
	if len(got) != len(want) {
		t.Fatalf("len=%d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("rank %d: got %+v, want %+v", i, got[i], want[i])
		}
	}

	out := make([]ShardHit, 0, 16)
	if allocs := testing.AllocsPerRun(100, func() {
		out = merger.Merge(results, 5, out[:0])
	}); allocs != 0 {
		t.Fatalf("warm DistributedTopKMerger.Merge allocated %v, want 0", allocs)
	}
}

func TestDistributedZeroAllocHotPaths(t *testing.T) {
	docs := buildDistributedCorpus(800)
	shards := make([]*Index, 4)
	for i := range shards {
		shards[i] = NewIndex()
	}
	for i, d := range docs {
		shards[i%4].Add(d.id, d.text)
	}
	for _, s := range shards {
		s.Seal()
	}

	hAlpha, _ := FoldTerm("alpha")
	hBeta, _ := FoldTerm("beta")
	hRare, _ := FoldTerm("rare")

	qTerm := Query{Op: OpTerm, Term: hAlpha}
	qAnd := Query{Op: OpAnd, Kids: []Query{{Op: OpTerm, Term: hRare}, {Op: OpTerm, Term: hAlpha}}}
	qOr := Query{Op: OpOr, Kids: []Query{{Op: OpTerm, Term: hRare}, {Op: OpTerm, Term: hBeta}}}

	exec := NewShardFanoutExecutor(shards, 4)
	defer exec.Close()

	out := make([]Scored, 0, 32)
	for _, q := range []Query{qTerm, qAnd, qOr} {
		// Warm up caches & buffers.
		out, _ = exec.Search(q, 10, out[:0])
		if allocs := testing.AllocsPerRun(50, func() {
			out, _ = exec.Search(q, 10, out[:0])
		}); allocs != 0 {
			t.Fatalf("warm ShardFanoutExecutor.Search(op=%d) allocated %v, want 0", q.Op, allocs)
		}
	}

	// Verify warm scanString / scanPairs / ScoreSingle are all 0 allocs/op.
	var totalHash uint64
	if allocs := testing.AllocsPerRun(50, func() {
		scanString(benchCorpus, func(h uint64, _ uint32) { totalHash += h })
	}); allocs != 0 {
		t.Fatalf("scanString allocated %v, want 0", allocs)
	}
	_ = totalHash

	var scratch TextScratch
	st := shards[0].RefreshScoreStats(qAnd, nil)
	_ = ScoreSingle("alpha rare beta common", qAnd, st, &scratch)
	if allocs := testing.AllocsPerRun(50, func() {
		_ = ScoreSingle("alpha rare beta common", qAnd, st, &scratch)
	}); allocs != 0 {
		t.Fatalf("warm ScoreSingle allocated %v, want 0", allocs)
	}
}

// BenchmarkDistributedFTSScale proves horizontal scaling as a fixed 32,000-doc
// corpus is partitioned across 1, 2, 4, 8, and 16 shards searched in parallel
// with exact cluster-wide BM25 scoring and 0 B/op, 0 allocs/op when warm.
func BenchmarkDistributedFTSScale(b *testing.B) {
	const totalDocs = 32000
	docs := buildDistributedCorpus(totalDocs)
	hCommon, _ := FoldTerm("common")
	hAlpha, _ := FoldTerm("alpha")
	hRare, _ := FoldTerm("rare")

	queries := []struct {
		name string
		q    Query
	}{
		{"TermTop10", Query{Op: OpTerm, Term: hCommon}},
		{"OrWANDTop10", Query{Op: OpOr, Kids: []Query{{Op: OpTerm, Term: hRare, Boost: 2}, {Op: OpTerm, Term: hAlpha}}}},
		{"AndTop10", Query{Op: OpAnd, Kids: []Query{{Op: OpTerm, Term: hRare}, {Op: OpTerm, Term: hCommon}}}},
	}

	for _, nShards := range []int{1, 2, 4, 8, 16} {
		shards := make([]*Index, nShards)
		for i := range shards {
			shards[i] = NewIndex()
		}
		for i, d := range docs {
			shards[i*nShards/totalDocs].Add(d.id, d.text)
		}
		for _, s := range shards {
			s.Seal()
		}
		exec := NewShardFanoutExecutor(shards, nShards)

		for _, tc := range queries {
			b.Run(fmt.Sprintf("%s/shards=%d", tc.name, nShards), func(b *testing.B) {
				out := make([]Scored, 0, 16)
				out, _ = exec.Search(tc.q, 10, out[:0])
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, _ = exec.Search(tc.q, 10, out[:0])
				}
				_ = out
			})
		}
		exec.Close()
	}
}

func BenchmarkDistributedMerge(b *testing.B) {
	for _, nShards := range []int{8, 16} {
		b.Run(fmt.Sprintf("shards=%d", nShards), func(b *testing.B) {
			results := make([]ShardResult, nShards)
			for s := 0; s < nShards; s++ {
				hits := make([]Scored, 20)
				for i := range hits {
					hits[i] = Scored{Doc: DocID(s*1000 + i), Score: float64(100-i) - float64(s)*0.01}
				}
				results[s] = ShardResult{ShardID: uint32(s), Hits: hits}
			}
			var merger DistributedTopKMerger
			out := make([]ShardHit, 0, 20)
			out = merger.Merge(results, 10, out[:0])
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out = merger.Merge(results, 10, out[:0])
			}
			_ = out
		})
	}
}

func TestShardFanoutExecutorEdgeCases(t *testing.T) {
	hAlpha, _ := FoldTerm("alpha")
	hBeta, _ := FoldTerm("beta")

	// 1. Empty shards list and workers > len(shards).
	emptyExec := NewShardFanoutExecutor(nil, 8)
	got, ok := emptyExec.Search(Query{Op: OpTerm, Term: hAlpha}, 10, nil)
	if !ok || len(got) != 0 {
		t.Fatalf("empty shards Search: ok=%v len=%d", ok, len(got))
	}
	// Idempotent double Close and Search after Close.
	emptyExec.Close()
	emptyExec.Close()
	if _, ok := emptyExec.Search(Query{Op: OpTerm, Term: hAlpha}, 10, nil); ok {
		t.Fatal("expected Search after Close to return ok=false")
	}

	// 2. Mix of nil shard, empty shard, populated shards, workers > len(shards),
	// and duplicate query terms in OpAnd / OpOr.
	s1 := NewIndex()
	s1.Add(1, "alpha beta alpha")
	s1.Add(2, "alpha gamma")
	s1.Seal()
	s2 := NewIndex() // empty shard
	s2.Seal()
	s3 := NewIndex()
	s3.Add(3, "alpha beta")
	s3.Add(4, "beta delta")
	s3.Seal()

	mono := NewIndex()
	mono.Add(1, "alpha beta alpha")
	mono.Add(2, "alpha gamma")
	mono.Add(3, "alpha beta")
	mono.Add(4, "beta delta")
	mono.Seal()

	exec := NewShardFanoutExecutor([]*Index{nil, s1, s2, s3}, 16)
	defer exec.Close()

	dupAnd := Query{Op: OpAnd, Kids: []Query{{Op: OpTerm, Term: hAlpha}, {Op: OpTerm, Term: hAlpha}}}
	dupOr := Query{Op: OpOr, Kids: []Query{{Op: OpTerm, Term: hAlpha}, {Op: OpTerm, Term: hAlpha}, {Op: OpTerm, Term: hBeta}}}
	for _, tc := range []struct {
		name string
		q    Query
	}{
		{"dupAnd", dupAnd},
		{"dupOr", dupOr},
	} {
		want := mono.Score(tc.q, 10, nil)
		got, ok := exec.Search(tc.q, 10, nil)
		if !ok {
			t.Fatalf("%s: ok=false", tc.name)
		}
		if len(got) != len(want) {
			t.Fatalf("%s: len=%d, want %d", tc.name, len(got), len(want))
		}
		for i := range want {
			if got[i].Doc != want[i].Doc || math.Float64bits(got[i].Score) != math.Float64bits(want[i].Score) {
				t.Fatalf("%s rank %d: got %+v, want %+v", tc.name, i, got[i], want[i])
			}
		}
	}
}
