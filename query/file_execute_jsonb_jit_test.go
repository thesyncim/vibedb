package query

import (
	"math"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/exprjit"
)

func buildJSONBJITTestFixture(rows int) (
	docIDs []int64,
	vals []int64,
	groups []int64,
	scores []float64,
	prefixes []int64,
	bitsets [exprjit.MaxBitsets][]uint64,
	bitsetBits [exprjit.MaxBitsets]uint64,
) {
	words := (rows + 63) >> 6
	docIDs = make([]int64, rows)
	vals = make([]int64, rows)
	groups = make([]int64, rows)
	scores = make([]float64, rows)
	prefixes = make([]int64, rows)
	for s := range exprjit.MaxBitsets {
		bitsets[s] = make([]uint64, words)
		bitsetBits[s] = uint64(rows)
	}
	tags := []string{"alpha", "beta", "gamma", "delta"}
	for r := range rows {
		docIDs[r] = int64(r)
		vals[r] = int64((r*37)%1000 - 200)
		groups[r] = int64(r % 16)
		scores[r] = float64(r%200) * 0.5
		prefixes[r] = exprjit.EncodePrefixBE(tags[r%len(tags)])
		w, b := r>>6, uint(r&63)
		if r%2 == 0 {
			bitsets[0][w] |= 1 << b
		}
		if r%3 == 0 {
			bitsets[1][w] |= 1 << b
		}
		if r%5 == 0 {
			bitsets[2][w] |= 1 << b
		}
	}
	return
}

func TestIndexedJSONBJITParityAndFallbacks(t *testing.T) {
	const rows = 2048
	docIDs, vals, groups, scores, prefixes, bitsets, bitsetBits := buildJSONBJITTestFixture(rows)

	baseInput := func() exprjit.EvalInput {
		in := exprjit.EvalInput{
			RowCount:        rows,
			Bitsets:         bitsets,
			BitsetSlotsBits: bitsetBits,
		}
		in.Cols[0] = docIDs
		in.Cols[1] = vals
		in.Cols[2] = groups
		in.Cols[3] = docIDs
		in.F64Cols[3] = scores
		in.Cols[4] = prefixes
		return in
	}

	preds := []exprjit.JSONBPredicate{
		{Kind: exprjit.JSONBPredBitsetAll, Slots: []uint8{0, 1}},
		{Kind: exprjit.JSONBPredBitsetSlot, Slots: []uint8{2}, Negate: true},
		{Kind: exprjit.JSONBPredIntRange, Col: 1, IntLo: -50, IntHi: 500},
		{Kind: exprjit.JSONBPredF64Range, Col: 3, F64Lo: 10.0, F64Hi: 80.0},
		{Kind: exprjit.JSONBPredPrefixEq, Col: 4, PrefixVal: "alpha"},
	}

	// 1. SinkCount
	t.Run("count", func(t *testing.T) {
		spec := exprjit.IndexedJSONBSpec{
			NumCols: 5, DocIDCol: 0, Predicates: preds, Sink: exprjit.SinkCount,
		}
		cp, err := CompileIndexedJSONB(spec)
		if err != nil {
			t.Fatal(err)
		}
		prog, _ := exprjit.BuildIndexedJSONBProgram(spec)
		in := baseInput()
		var got, want exprjit.EvalResult
		if err := EvalIndexedJSONBInto(cp, &in, &got); err != nil {
			t.Fatal(err)
		}
		if err := exprjit.EvalInterpreted(prog, &in, &want); err != nil {
			t.Fatal(err)
		}
		if got.Count != want.Count {
			t.Fatalf("count mismatch: got %d want %d", got.Count, want.Count)
		}
	})

	// 2. SinkFilterIndices
	t.Run("filter_indices", func(t *testing.T) {
		spec := exprjit.IndexedJSONBSpec{
			NumCols: 5, DocIDCol: 0, Predicates: preds, Sink: exprjit.SinkFilterIndices,
		}
		cp, err := CompileIndexedJSONB(spec)
		if err != nil {
			t.Fatal(err)
		}
		prog, _ := exprjit.BuildIndexedJSONBProgram(spec)
		inA, inB := baseInput(), baseInput()
		inA.OutIndices = make([]uint32, rows)
		inB.OutIndices = make([]uint32, rows)
		var got, want exprjit.EvalResult
		if err := EvalIndexedJSONBInto(cp, &inA, &got); err != nil {
			t.Fatal(err)
		}
		if err := exprjit.EvalInterpreted(prog, &inB, &want); err != nil {
			t.Fatal(err)
		}
		if got.Count != want.Count || !slices.Equal(inA.OutIndices[:got.Count], inB.OutIndices[:want.Count]) {
			t.Fatalf("indices mismatch: got %d want %d", got.Count, want.Count)
		}
	})

	// 3. SinkFilterBitmask with ?| (BitsetAny) and PrefixLt
	t.Run("filter_bitmask_any", func(t *testing.T) {
		spec := exprjit.IndexedJSONBSpec{
			NumCols: 5, DocIDCol: 0,
			Predicates: []exprjit.JSONBPredicate{
				{Kind: exprjit.JSONBPredBitsetAny, Slots: []uint8{0, 2}},
				{Kind: exprjit.JSONBPredPrefixLt, Col: 4, PrefixVal: "gamma"},
			},
			Sink: exprjit.SinkFilterBitmask,
		}
		cp, err := CompileIndexedJSONB(spec)
		if err != nil {
			t.Fatal(err)
		}
		prog, _ := exprjit.BuildIndexedJSONBProgram(spec)
		words := (rows + 63) >> 6
		inA, inB := baseInput(), baseInput()
		inA.OutBitmask = make([]uint64, words)
		inB.OutBitmask = make([]uint64, words)
		var got, want exprjit.EvalResult
		if err := EvalIndexedJSONBInto(cp, &inA, &got); err != nil {
			t.Fatal(err)
		}
		if err := exprjit.EvalInterpreted(prog, &inB, &want); err != nil {
			t.Fatal(err)
		}
		if got.Count != want.Count || !slices.Equal(inA.OutBitmask, inB.OutBitmask) {
			t.Fatalf("bitmask mismatch: got %d want %d", got.Count, want.Count)
		}
	})

	// 4. SinkSumI64
	t.Run("sum_i64", func(t *testing.T) {
		spec := exprjit.IndexedJSONBSpec{
			NumCols: 5, DocIDCol: 0, Predicates: preds, Sink: exprjit.SinkSumI64, ValueCol: 1,
		}
		cp, err := CompileIndexedJSONB(spec)
		if err != nil {
			t.Fatal(err)
		}
		prog, _ := exprjit.BuildIndexedJSONBProgram(spec)
		in := baseInput()
		var got, want exprjit.EvalResult
		if err := EvalIndexedJSONBInto(cp, &in, &got); err != nil {
			t.Fatal(err)
		}
		if err := exprjit.EvalInterpreted(prog, &in, &want); err != nil {
			t.Fatal(err)
		}
		if got.Count != want.Count || got.Sum != want.Sum {
			t.Fatalf("sum mismatch: got (%d,%d) want (%d,%d)", got.Count, got.Sum, want.Count, want.Sum)
		}
	})

	// 5. SinkHashGroupSum
	t.Run("hash_group_sum", func(t *testing.T) {
		spec := exprjit.IndexedJSONBSpec{
			NumCols: 5, DocIDCol: 0, Predicates: preds,
			Sink: exprjit.SinkHashGroupSum, ValueCol: 1, GroupCol: 2,
		}
		prog, _ := exprjit.BuildIndexedJSONBProgram(spec)
		const hcap = 64
		inA, inB := baseInput(), baseInput()
		inA.HashKeys, inA.HashSums, inA.HashCounts = make([]int64, hcap), make([]int64, hcap), make([]uint64, hcap)
		inB.HashKeys, inB.HashSums, inB.HashCounts = make([]int64, hcap), make([]int64, hcap), make([]uint64, hcap)
		var got, want exprjit.EvalResult
		if err := EvalIndexedJSONBSpecInto(spec, &inA, &got); err != nil {
			t.Fatal(err)
		}
		if err := exprjit.EvalInterpreted(prog, &inB, &want); err != nil {
			t.Fatal(err)
		}
		if got.Count != want.Count || !slices.Equal(inA.HashKeys, inB.HashKeys) ||
			!slices.Equal(inA.HashSums, inB.HashSums) || !slices.Equal(inA.HashCounts, inB.HashCounts) {
			t.Fatalf("hash group sum mismatch: got count=%d want=%d", got.Count, want.Count)
		}
	})

	// 6. Fail-closed invalid spec
	if _, err := CompileIndexedJSONB(exprjit.IndexedJSONBSpec{NumCols: 2, DocIDCol: 5, Sink: exprjit.SinkCount}); err == nil {
		t.Fatal("expected error for invalid DocIDCol")
	}

	// 7. Concurrent -race check
	spec := exprjit.IndexedJSONBSpec{
		NumCols: 5, DocIDCol: 0, Predicates: preds, Sink: exprjit.SinkSumI64, ValueCol: 1,
	}
	cp, err := CompileIndexedJSONB(spec)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			in := baseInput()
			for range 20 {
				var res exprjit.EvalResult
				if err := EvalIndexedJSONBInto(cp, &in, &res); err != nil {
					t.Errorf("concurrent eval: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	entries, bytes := JSONBJITCacheStats()
	t.Logf("JSONB JIT native=%v entries=%d bytes=%d", exprjit.NativeJITSupported(), entries, bytes)
}

func TestIndexedJSONBJITZeroAllocsWarm(t *testing.T) {
	const rows = 2048
	docIDs, vals, groups, scores, prefixes, bitsets, bitsetBits := buildJSONBJITTestFixture(rows)
	spec := exprjit.IndexedJSONBSpec{
		NumCols: 5, DocIDCol: 0,
		Predicates: []exprjit.JSONBPredicate{
			{Kind: exprjit.JSONBPredBitsetAll, Slots: []uint8{0, 1}},
			{Kind: exprjit.JSONBPredIntRange, Col: 1, IntLo: -50, IntHi: 500},
		},
		Sink:     exprjit.SinkSumI64,
		ValueCol: 1,
	}
	cp, err := CompileIndexedJSONB(spec)
	if err != nil {
		t.Fatal(err)
	}
	in := exprjit.EvalInput{
		RowCount:        rows,
		Bitsets:         bitsets,
		BitsetSlotsBits: bitsetBits,
	}
	in.Cols[0] = docIDs
	in.Cols[1] = vals
	in.Cols[2] = groups
	in.Cols[3] = docIDs
	in.F64Cols[3] = scores
	in.Cols[4] = prefixes
	var res exprjit.EvalResult
	if err := EvalIndexedJSONBInto(cp, &in, &res); err != nil {
		t.Fatal(err)
	}
	allocs := alloctest.PerRun(100, func() {
		res = exprjit.EvalResult{}
		if err := EvalIndexedJSONBInto(cp, &in, &res); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("EvalIndexedJSONBInto warm allocs = %.2f, want 0", allocs)
	}
}

func TestFileBP128JITParityAndZeroAllocsWarm(t *testing.T) {
	const rows = 1024
	tablePath, tbl, snap := buildFileBP128TestTable(t, rows)
	sidecar := durableSidecarForTest(tablePath)
	_ = sidecar
	_ = tbl
	_ = snap

	// Build a standalone BM25 Top-K program via CompileFileBP128JIT and verify
	// exact parity against exprjit.EvalInterpreted + 0 allocs/run warm.
	words := (rows + 63) >> 6
	docIDs := make([]int64, rows)
	docLens := make([]float64, rows)
	tf0 := make([]float64, rows)
	tf1 := make([]float64, rows)
	var bitsets [exprjit.MaxBitsets][]uint64
	var bitsetBits [exprjit.MaxBitsets]uint64
	bitsets[0] = make([]uint64, words)
	bitsets[1] = make([]uint64, words)
	bitsetBits[0] = uint64(rows)
	bitsetBits[1] = uint64(rows)
	for r := range rows {
		docIDs[r] = int64(r)
		docLens[r] = float64(5 + r%20)
		w, b := r>>6, uint(r&63)
		if r%3 == 0 {
			bitsets[0][w] |= 1 << b
			tf0[r] = float64(1 + r%4)
		}
		if r%5 == 0 {
			bitsets[1][w] |= 1 << b
			tf1[r] = float64(1 + r%3)
		}
	}
	spec := exprjit.BM25TopKSpec{
		NumCols: 4, DocIDCol: 0, DocLenCol: 1,
		Terms: []exprjit.BM25TermSpec{
			{Slot: 0, TFCol: 2, IDF: 1.45},
			{Slot: 1, TFCol: 3, IDF: 2.10},
		},
		K1: 1.2, B: 0.75, AvgDL: 14.5,
	}
	cp, err := CompileFileBP128JIT(spec)
	if err != nil {
		t.Fatal(err)
	}
	prog, err := exprjit.BuildTINBM25TopKProgram(spec)
	if err != nil {
		t.Fatal(err)
	}
	const k = 10
	inA := exprjit.EvalInput{
		RowCount: rows, TopK: k,
		OutTopKIdx: make([]int32, k), OutTopKScore: make([]float64, k),
		Bitsets: bitsets, BitsetSlotsBits: bitsetBits,
	}
	inA.Cols[0] = docIDs
	inA.F64Cols[1] = docLens
	inA.F64Cols[2] = tf0
	inA.F64Cols[3] = tf1
	inB := exprjit.EvalInput{
		RowCount: rows, TopK: k,
		OutTopKIdx: make([]int32, k), OutTopKScore: make([]float64, k),
		Bitsets: bitsets, BitsetSlotsBits: bitsetBits,
	}
	inB.Cols[0] = docIDs
	inB.F64Cols[1] = docLens
	inB.F64Cols[2] = tf0
	inB.F64Cols[3] = tf1
	var got, want exprjit.EvalResult
	if err := cp.Eval(&inA, &got); err != nil {
		t.Fatal(err)
	}
	if err := exprjit.EvalInterpreted(prog, &inB, &want); err != nil {
		t.Fatal(err)
	}
	if got.Count != want.Count {
		t.Fatalf("BM25 count mismatch: got %d want %d", got.Count, want.Count)
	}
	for i := range int(got.Count) {
		if inA.OutTopKIdx[i] != inB.OutTopKIdx[i] || math.Abs(inA.OutTopKScore[i]-inB.OutTopKScore[i]) > 1e-12 {
			t.Fatalf("BM25 heap[%d] mismatch: got (%d,%v) want (%d,%v)",
				i, inA.OutTopKIdx[i], inA.OutTopKScore[i], inB.OutTopKIdx[i], inB.OutTopKScore[i])
		}
	}
	allocs := alloctest.PerRun(100, func() {
		got = exprjit.EvalResult{}
		if err := cp.Eval(&inA, &got); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("CompileFileBP128JIT Eval warm allocs = %.2f, want 0", allocs)
	}
}

func durableSidecarForTest(p string) string { return p + ".bp128" }

func BenchmarkIndexedJSONBJIT(b *testing.B) {
	const rows = 16384
	docIDs, vals, groups, scores, prefixes, bitsets, bitsetBits := buildJSONBJITTestFixture(rows)
	spec := exprjit.IndexedJSONBSpec{
		NumCols: 5, DocIDCol: 0,
		Predicates: []exprjit.JSONBPredicate{
			{Kind: exprjit.JSONBPredBitsetAll, Slots: []uint8{0, 1}},
			{Kind: exprjit.JSONBPredBitsetSlot, Slots: []uint8{2}, Negate: true},
			{Kind: exprjit.JSONBPredIntRange, Col: 1, IntLo: -50, IntHi: 500},
		},
		Sink:     exprjit.SinkSumI64,
		ValueCol: 1,
	}
	cp, err := CompileIndexedJSONB(spec)
	if err != nil {
		b.Fatal(err)
	}
	prog, _ := exprjit.BuildIndexedJSONBProgram(spec)
	in := exprjit.EvalInput{
		RowCount: rows, Bitsets: bitsets, BitsetSlotsBits: bitsetBits,
	}
	in.Cols[0] = docIDs
	in.Cols[1] = vals
	in.Cols[2] = groups
	in.Cols[3] = docIDs
	in.F64Cols[3] = scores
	in.Cols[4] = prefixes
	b.Run("jit", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var res exprjit.EvalResult
			if err := EvalIndexedJSONBInto(cp, &in, &res); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("interpreted", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var res exprjit.EvalResult
			if err := exprjit.EvalInterpreted(prog, &in, &res); err != nil {
				b.Fatal(err)
			}
		}
	})
}
