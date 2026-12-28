package exprjit

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"testing"
)

func TestOpBitsetSlotAllBackendsAndEmulators(t *testing.T) {
	cache := NewCodeCache(0)
	defer func() { _ = cache.Close() }()

	const rows = 131
	docIDs := make([]int64, rows)
	vals := make([]int64, rows)
	fvals := make([]float64, rows)
	var bitsets [MaxBitsets][]uint64
	var slotBits [MaxBitsets]uint64
	for s := range MaxBitsets {
		bm := make([]uint64, 2) // 128 bits
		for b := range 120 {
			if (b+s)%3 == 0 {
				bm[b>>6] |= uint64(1) << uint(b&63)
			}
		}
		bitsets[s] = bm
		slotBits[s] = 120 // strict logical cap < 128
	}
	for r := range rows {
		switch r % 7 {
		case 0:
			docIDs[r] = -1
		case 1:
			docIDs[r] = math.MinInt64
		case 2:
			docIDs[r] = math.MaxInt64
		case 3:
			docIDs[r] = 120 // exact OOB edge
		case 4:
			docIDs[r] = 127 // inside backing slice, outside logical BitsetSlotsBits
		default:
			docIDs[r] = int64((r * 5) % 120)
		}
		vals[r] = int64(r - 40)
		fvals[r] = float64(r) * 0.5
	}

	// Probe all 8 slots together in one DAG and verify every backend emitter + verifier.
	nodes := []Node{ColRef(0)}
	var comb int32 = -1
	for s := range MaxBitsets {
		pIdx := int32(len(nodes))
		nodes = append(nodes, BitsetSlot(uint8(s), 0))
		if comb < 0 {
			comb = pIdx
		} else {
			op := OpOr
			if s&1 == 1 {
				op = OpAnd
			}
			cIdx := int32(len(nodes))
			nodes = append(nodes, Binary(op, comb, pIdx))
			comb = cIdx
		}
	}
	valNode := int32(len(nodes))
	nodes = append(nodes, ColRef(1))
	fvalNode := int32(len(nodes))
	nodes = append(nodes, F64ColRef(2))

	nullMask := make([]uint64, (rows+63)>>6)
	for r := 0; r < rows; r += 5 {
		nullMask[r>>6] |= uint64(1) << uint(r&63)
	}

	hashNodes := append([]Node(nil), nodes[:len(nodes)-1]...)
	programs := []struct {
		name string
		p    *Program
	}{
		{"Count", &Program{Nodes: nodes, NumCols: 3, FilterNode: int(comb), ValueNode: -1, Sink: SinkCount}},
		{"SumI64", &Program{Nodes: nodes, NumCols: 3, FilterNode: int(comb), ValueNode: int(valNode), Sink: SinkSumI64}},
		{"FilterIndices", &Program{Nodes: nodes, NumCols: 3, FilterNode: int(comb), ValueNode: -1, Sink: SinkFilterIndices}},
		{"FilterBitmask", &Program{Nodes: nodes, NumCols: 3, FilterNode: int(comb), ValueNode: -1, Sink: SinkFilterBitmask}},
		{"SumF64", &Program{Nodes: nodes, NumCols: 3, FilterNode: int(comb), ValueNode: int(fvalNode), Sink: SinkSumF64}},
		{"HashGroupSum", &Program{Nodes: hashNodes, NumCols: 2, FilterNode: int(comb), ValueNode: int(valNode), GroupCol: 1, Sink: SinkHashGroupSum}},
	}

	for _, tc := range programs {
		t.Run(tc.name, func(t *testing.T) {
			vp, err := VerifyIR(tc.p)
			if err != nil {
				t.Fatalf("VerifyIR: %v", err)
			}
			if vp.BitsetSlotMask != 0xFF {
				t.Fatalf("BitsetSlotMask=%#x, want 0xFF", vp.BitsetSlotMask)
			}

			// Cross-architecture emission and formal verification.
			switch {
			case tc.p.Sink == SinkHashGroupSum:
				if _, _, _, err := vp.EmitARM64Hash(); err != nil {
					t.Fatalf("EmitARM64Hash: %v", err)
				}
				if _, err := vp.EmitAMD64Hash(); err != nil {
					t.Fatalf("EmitAMD64Hash: %v", err)
				}
				if _, _, err := vp.EmitRISCV64Hash(); err != nil {
					t.Fatalf("EmitRISCV64Hash: %v", err)
				}
			case vp.UsesF64:
				if _, _, err := vp.EmitARM64F64(); err != nil {
					t.Fatalf("EmitARM64F64: %v", err)
				}
				if _, err := vp.EmitAMD64F64(); err != nil {
					t.Fatalf("EmitAMD64F64: %v", err)
				}
				if _, _, err := vp.EmitRISCV64F64(); err != nil {
					t.Fatalf("EmitRISCV64F64: %v", err)
				}
			default:
				if _, _, err := vp.EmitARM64(); err != nil {
					t.Fatalf("EmitARM64: %v", err)
				}
				if _, _, err := vp.EmitARM64NoNull(); err != nil {
					t.Fatalf("EmitARM64NoNull: %v", err)
				}
				if _, err := vp.EmitAMD64(); err != nil {
					t.Fatalf("EmitAMD64: %v", err)
				}
				if _, err := vp.EmitAMD64NoNull(); err != nil {
					t.Fatalf("EmitAMD64NoNull: %v", err)
				}
				if _, _, err := vp.EmitRISCV64(); err != nil {
					t.Fatalf("EmitRISCV64: %v", err)
				}
				if _, _, err := vp.EmitRISCV64NoNull(); err != nil {
					t.Fatalf("EmitRISCV64NoNull: %v", err)
				}
			}

			cp, err := cache.Compile(tc.p)
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			defer cp.Release()

			if NativeJITSupported() && !cp.IsNative() {
				t.Fatalf("expected native JIT execution for %s", tc.name)
			}

			for _, withNulls := range []bool{false, true} {
				makeIn := func() EvalInput {
					in := EvalInput{
						RowCount:        rows,
						RowBase:         11,
						Bitsets:         bitsets,
						BitsetSlotsBits: slotBits,
					}
					in.Cols[0] = docIDs
					in.Cols[1] = vals
					in.F64Cols[2] = fvals
					if withNulls {
						in.ColNulls[0] = nullMask
					}
					switch tc.p.Sink {
					case SinkFilterIndices:
						in.OutIndices = make([]uint32, rows)
					case SinkFilterBitmask:
						in.OutBitmask = make([]uint64, (rows+63)>>6)
					case SinkHashGroupSum:
						in.HashKeys = make([]int64, 256)
						in.HashSums = make([]int64, 256)
						in.HashCounts = make([]uint64, 256)
					}
					return in
				}
				inGot, inWant := makeIn(), makeIn()
				var got, want EvalResult
				if err := cp.Eval(&inGot, &got); err != nil {
					t.Fatalf("cp.Eval(nulls=%v): %v", withNulls, err)
				}
				if err := EvalInterpreted(tc.p, &inWant, &want); err != nil {
					t.Fatalf("EvalInterpreted(nulls=%v): %v", withNulls, err)
				}
				if got != want {
					t.Fatalf("nulls=%v mismatch got=%+v want=%+v", withNulls, got, want)
				}
				if tc.p.Sink == SinkFilterIndices {
					for i := range int(want.Count) {
						if inGot.OutIndices[i] != inWant.OutIndices[i] {
							t.Fatalf("OutIndices[%d] got=%d want=%d", i, inGot.OutIndices[i], inWant.OutIndices[i])
						}
					}
				}
				if tc.p.Sink == SinkFilterBitmask {
					for w := range inWant.OutBitmask {
						if inGot.OutBitmask[w] != inWant.OutBitmask[w] {
							t.Fatalf("OutBitmask[%d] got=%#x want=%#x", w, inGot.OutBitmask[w], inWant.OutBitmask[w])
						}
					}
				}
				if tc.p.Sink == SinkHashGroupSum {
					for s := range inWant.HashCounts {
						if inGot.HashCounts[s] != inWant.HashCounts[s] ||
							inGot.HashKeys[s] != inWant.HashKeys[s] ||
							inGot.HashSums[s] != inWant.HashSums[s] {
							t.Fatalf("HashSlot[%d] mismatch", s)
						}
					}
				}
			}
		})
	}
}

func TestIndexedJSONBAndBM25TopKDifferential50K(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261224, 987654))
	cache := NewCodeCache(0)
	defer func() { _ = cache.Close() }()

	// Phase 1: 25,000 indexed JSONB differential row checks across all predicate kinds & sinks.
	const jsonbRows = 500
	const jsonbIters = 50
	for iter := range jsonbIters {
		var bitsets [MaxBitsets][]uint64
		var slotBits [MaxBitsets]uint64
		for s := range MaxBitsets {
			bm := make([]uint64, 8) // 512 bits
			for b := range 500 {
				if rng.IntN(100) < 40 {
					bm[b>>6] |= uint64(1) << uint(b&63)
				}
			}
			bitsets[s] = bm
			slotBits[s] = 500
		}
		docIDs := make([]int64, jsonbRows)
		intCol := make([]int64, jsonbRows)
		pfxCol := make([]int64, jsonbRows)
		grpCol := make([]int64, jsonbRows)
		f64Col := make([]float64, jsonbRows)
		prefixes := []string{"alpha", "beta", "gamma", "delta", "zebra"}
		for r := range jsonbRows {
			docIDs[r] = int64(rng.IntN(520) - 10) // includes negative & OOB
			intCol[r] = int64(rng.IntN(100) - 20)
			pfxCol[r] = EncodePrefixBE(prefixes[rng.IntN(len(prefixes))])
			grpCol[r] = int64(rng.IntN(64))
			f64Col[r] = float64(rng.IntN(200)-50) * 0.25
		}
		var nulls [MaxCols][]uint64
		if iter%2 == 1 {
			for _, c := range []int{0, 1, 2, 3, 4} {
				nm := make([]uint64, (jsonbRows+63)>>6)
				for r := range jsonbRows {
					if rng.IntN(10) == 0 {
						nm[r>>6] |= uint64(1) << uint(r&63)
					}
				}
				nulls[c] = nm
			}
		}

		sinks := []SinkKind{SinkCount, SinkFilterIndices, SinkFilterBitmask, SinkSumI64, SinkHashGroupSum}
		sink := sinks[iter%len(sinks)]
		preds := []JSONBPredicate{
			{Kind: JSONBPredBitsetAll, Slots: []uint8{uint8(iter % 4), uint8((iter + 1) % 4)}},
			{Kind: JSONBPredBitsetAny, Slots: []uint8{4, 5}, Negate: iter%5 == 0},
			{Kind: JSONBPredBitsetSlot, Slots: []uint8{6}, Negate: iter%7 == 0},
			{Kind: JSONBPredIntRange, Col: 1, IntLo: -5, IntHi: 50},
			{Kind: JSONBPredPrefixLt, Col: 2, PrefixVal: "gamma"},
		}
		numCols := 5
		if sink != SinkHashGroupSum {
			preds = append(preds, JSONBPredicate{Kind: JSONBPredF64Range, Col: 4, F64Lo: -10.0, F64Hi: 25.0})
		} else {
			numCols = 4
		}
		p, err := BuildIndexedJSONBProgram(IndexedJSONBSpec{
			NumCols:    numCols,
			DocIDCol:   0,
			Predicates: preds,
			Sink:       sink,
			ValueCol:   1,
			GroupCol:   3,
		})
		if err != nil {
			t.Fatalf("iter=%d BuildIndexedJSONBProgram: %v", iter, err)
		}
		cp, err := cache.Compile(p)
		if err != nil {
			t.Fatalf("iter=%d Compile: %v", iter, err)
		}
		makeIn := func() EvalInput {
			in := EvalInput{RowCount: jsonbRows, RowBase: iter * 3, Bitsets: bitsets, BitsetSlotsBits: slotBits, ColNulls: nulls}
			in.Cols[0] = docIDs
			in.Cols[1] = intCol
			in.Cols[2] = pfxCol
			in.Cols[3] = grpCol
			in.F64Cols[4] = f64Col
			switch sink {
			case SinkFilterIndices:
				in.OutIndices = make([]uint32, jsonbRows)
			case SinkFilterBitmask:
				in.OutBitmask = make([]uint64, (jsonbRows+63)>>6)
			case SinkHashGroupSum:
				in.HashKeys = make([]int64, 128)
				in.HashSums = make([]int64, 128)
				in.HashCounts = make([]uint64, 128)
			}
			return in
		}
		inGot, inWant := makeIn(), makeIn()
		var got, want EvalResult
		if err := cp.Eval(&inGot, &got); err != nil {
			cp.Release()
			t.Fatalf("iter=%d cp.Eval: %v", iter, err)
		}
		if err := EvalInterpreted(p, &inWant, &want); err != nil {
			cp.Release()
			t.Fatalf("iter=%d EvalInterpreted: %v", iter, err)
		}
		cp.Release()
		if got != want {
			t.Fatalf("iter=%d sink=%d got=%+v want=%+v", iter, sink, got, want)
		}
	}

	// Phase 2: 25,000+ BM25 Top-K differential row checks vs independent scalar Go oracle.
	const bmRows = 500
	const bmIters = 55
	type ranked struct {
		idx   int32
		score float64
	}
	for iter := range bmIters {
		nTerms := 1 + rng.IntN(4)
		var bitsets [MaxBitsets][]uint64
		var slotBits [MaxBitsets]uint64
		docIDs := make([]int64, bmRows)
		docLens := make([]float64, bmRows)
		tagCol := make([]int64, bmRows)
		var tfCols [4][]float64
		terms := make([]BM25TermSpec, nTerms)
		for ti := range nTerms {
			bm := make([]uint64, 8)
			for b := range 500 {
				if rng.IntN(100) < 30 {
					bm[b>>6] |= uint64(1) << uint(b&63)
				}
			}
			bitsets[ti] = bm
			slotBits[ti] = 500
			tf := make([]float64, bmRows)
			for r := range bmRows {
				tf[r] = float64(rng.IntN(6))
			}
			tfCols[ti] = tf
			terms[ti] = BM25TermSpec{
				Slot:  uint8(ti),
				TFCol: uint8(3 + ti),
				IDF:   0.5 + float64(rng.IntN(30))*0.1,
			}
		}
		jsonbSlot := uint8(7)
		jbm := make([]uint64, 8)
		for b := range 500 {
			if rng.IntN(100) < 55 {
				jbm[b>>6] |= uint64(1) << uint(b&63)
			}
		}
		bitsets[jsonbSlot] = jbm
		slotBits[jsonbSlot] = 500

		for r := range bmRows {
			docIDs[r] = int64(r)
			if r%25 == 0 {
				docIDs[r] = -1 // OOB safety
			}
			docLens[r] = float64(10 + rng.IntN(90))
			tagCol[r] = int64(rng.IntN(10))
		}
		// Force exact score ties to verify deterministic lowest-rowID tie-breaking.
		if bmRows >= 10 {
			for _, r := range []int{2, 3, 4} {
				docIDs[r] = 1
				docLens[r] = 50
				for ti := range nTerms {
					bitsets[ti][0] |= 1 << 1
					tfCols[ti][r] = 2
				}
				bitsets[jsonbSlot][0] |= 1 << 1
				tagCol[r] = 5
			}
		}
		const k1, b, avgDL = 1.2, 0.75, 48.0
		topK := 1 + rng.IntN(16)
		useHybrid := iter%2 == 1
		var hybrid []JSONBPredicate
		if useHybrid {
			hybrid = []JSONBPredicate{
				{Kind: JSONBPredBitsetSlot, Slots: []uint8{jsonbSlot}},
				{Kind: JSONBPredIntRange, Col: 1, IntLo: 2, IntHi: 8},
			}
		}
		p, err := BuildTINBM25TopKProgram(BM25TopKSpec{
			NumCols:   3 + nTerms,
			DocIDCol:  0,
			DocLenCol: 2,
			Terms:     terms,
			K1:        k1,
			B:         b,
			AvgDL:     avgDL,
			Filter:    hybrid,
		})
		if err != nil {
			t.Fatalf("bm25 iter=%d build: %v", iter, err)
		}
		cp, err := cache.Compile(p)
		if err != nil {
			t.Fatalf("bm25 iter=%d compile: %v", iter, err)
		}
		rowBase := iter * 7
		in := EvalInput{
			RowCount:        bmRows,
			RowBase:         rowBase,
			Bitsets:         bitsets,
			BitsetSlotsBits: slotBits,
			TopK:            topK,
			OutTopKIdx:      make([]int32, topK),
			OutTopKScore:    make([]float64, topK),
		}
		in.Cols[0] = docIDs
		in.Cols[1] = tagCol
		in.F64Cols[2] = docLens
		for ti := range nTerms {
			in.F64Cols[3+ti] = tfCols[ti]
		}
		var res EvalResult
		if err := cp.Eval(&in, &res); err != nil {
			cp.Release()
			t.Fatalf("bm25 iter=%d eval: %v", iter, err)
		}
		cp.Release()

		// Independent scalar oracle.
		var cands []ranked
		for r := range bmRows {
			id := docIDs[r]
			if id < 0 || uint64(id) >= 500 {
				continue
			}
			if useHybrid {
				if ((bitsets[jsonbSlot][id>>6] >> uint(id&63)) & 1) == 0 {
					continue
				}
				if tagCol[r] < 2 || tagCol[r] > 8 {
					continue
				}
			}
			matched := false
			s := 0.0
			ln := k1 * (1.0 - b + b*(docLens[r]/avgDL))
			for ti, tm := range terms {
				if ((bitsets[tm.Slot][id>>6] >> uint(id&63)) & 1) != 0 {
					matched = true
					tf := tfCols[ti][r]
					s += tm.IDF * (tf * (k1 + 1.0)) / (tf + ln)
				}
			}
			if matched && !math.IsNaN(s) {
				cands = append(cands, ranked{idx: int32(rowBase + r), score: s})
			}
		}
		sort.Slice(cands, func(i, j int) bool {
			if cands[i].score != cands[j].score {
				return cands[i].score > cands[j].score
			}
			return cands[i].idx < cands[j].idx
		})
		if len(cands) > topK {
			cands = cands[:topK]
		}
		if int(res.Count) != len(cands) {
			t.Fatalf("bm25 iter=%d count got=%d want=%d", iter, res.Count, len(cands))
		}
		gotIdx := in.OutTopKIdx[:res.Count]
		gotScore := in.OutTopKScore[:res.Count]
		SortTopKF64Desc(gotIdx, gotScore)
		for i, want := range cands {
			if gotIdx[i] != want.idx || math.Abs(gotScore[i]-want.score) > 1e-12 {
				t.Fatalf("bm25 iter=%d rank=%d got=(%d,%.15g) want=(%d,%.15g)",
					iter, i, gotIdx[i], gotScore[i], want.idx, want.score)
			}
		}
	}
}

func TestIndexedJSONBAndBM25RejectionAttacks(t *testing.T) {
	badSpecs := []IndexedJSONBSpec{
		{NumCols: 0, Sink: SinkCount},
		{NumCols: MaxCols + 1, Sink: SinkCount},
		{NumCols: 2, DocIDCol: 2, Sink: SinkCount},
		{NumCols: 2, Sink: SinkSumF64},
		{NumCols: 2, Sink: SinkCount, Predicates: []JSONBPredicate{{Kind: JSONBPredBitsetSlot, Slots: []uint8{8}}}},
		{NumCols: 2, Sink: SinkCount, Predicates: []JSONBPredicate{{Kind: JSONBPredBitsetSlot, Slots: []uint8{0, 1}}}},
		{NumCols: 2, Sink: SinkCount, Predicates: []JSONBPredicate{{Kind: JSONBPredBitsetAll}}},
		{NumCols: 2, Sink: SinkCount, Predicates: []JSONBPredicate{{Kind: JSONBPredIntEq, Col: 2}}},
		{NumCols: 2, Sink: SinkSumI64, ValueCol: 2},
		{NumCols: 2, Sink: SinkHashGroupSum, ValueCol: 0, GroupCol: 2},
	}
	for i, sp := range badSpecs {
		if _, err := BuildIndexedJSONBProgram(sp); err == nil {
			t.Fatalf("bad JSONB spec[%d] unexpectedly accepted", i)
		}
	}
	badBM := []BM25TopKSpec{
		{NumCols: 4, DocIDCol: 0, DocLenCol: 1, K1: 1.2, B: 0.75, AvgDL: 50},
		{NumCols: 4, DocIDCol: 0, DocLenCol: 1, K1: 0, B: 0.75, AvgDL: 50, Terms: []BM25TermSpec{{Slot: 0, TFCol: 2, IDF: 1}}},
		{NumCols: 4, DocIDCol: 0, DocLenCol: 1, K1: 1.2, B: 1.5, AvgDL: 50, Terms: []BM25TermSpec{{Slot: 0, TFCol: 2, IDF: 1}}},
		{NumCols: 4, DocIDCol: 0, DocLenCol: 1, K1: 1.2, B: 0.75, AvgDL: 0, Terms: []BM25TermSpec{{Slot: 0, TFCol: 2, IDF: 1}}},
		{NumCols: 4, DocIDCol: 0, DocLenCol: 1, K1: 1.2, B: 0.75, AvgDL: 50, Terms: []BM25TermSpec{{Slot: 8, TFCol: 2, IDF: 1}}},
		{NumCols: 4, DocIDCol: 0, DocLenCol: 1, K1: 1.2, B: 0.75, AvgDL: 50, Terms: []BM25TermSpec{{Slot: 0, TFCol: 2, IDF: -0.1}}},
		{NumCols: 4, DocIDCol: 0, DocLenCol: 1, K1: 1.2, B: 0.75, AvgDL: 50, Terms: []BM25TermSpec{{Slot: 0, TFCol: 2, IDF: math.NaN()}}},
	}
	for i, sp := range badBM {
		if _, err := BuildTINBM25TopKProgram(sp); err == nil {
			t.Fatalf("bad BM25 spec[%d] unexpectedly accepted", i)
		}
	}
	// VerifyIR rejects out-of-range OpBitsetSlot imm.
	badProg := &Program{
		NumCols: 1, FilterNode: 1, ValueNode: -1, Sink: SinkCount,
		Nodes: []Node{ColRef(0), BitsetSlot(MaxBitsets, 0)},
	}
	if _, err := VerifyIR(badProg); err == nil {
		t.Fatal("VerifyIR accepted OpBitsetSlot >= MaxBitsets")
	}
	// CheckBounds rejects short OutTopKIdx / OutTopKScore and short Bitsets[s].
	goodBM, err := BuildTINBM25TopKProgram(BM25TopKSpec{
		NumCols: 3, DocIDCol: 0, DocLenCol: 1, K1: 1.2, B: 0.75, AvgDL: 50,
		Terms: []BM25TermSpec{{Slot: 0, TFCol: 2, IDF: 1.0}},
	})
	if err != nil {
		t.Fatal(err)
	}
	in := EvalInput{RowCount: 4, TopK: 2, OutTopKIdx: make([]int32, 1), OutTopKScore: make([]float64, 2)}
	in.Cols[0] = make([]int64, 4)
	in.F64Cols[1] = make([]float64, 4)
	in.F64Cols[2] = make([]float64, 4)
	if err := goodBM.CheckBounds(&in); err == nil {
		t.Fatal("CheckBounds accepted short OutTopKIdx")
	}
	in.OutTopKIdx = make([]int32, 2)
	in.BitsetSlotsBits[0] = 128 // len(Bitsets[0]) == 0
	if err := goodBM.CheckBounds(&in); err == nil {
		t.Fatal("CheckBounds accepted BitsetSlotsBits > len(Bitsets)*64")
	}
}

func TestIndexedJSONBAndBM25ZeroAllocsWarm(t *testing.T) {
	cache := NewCodeCache(0)
	defer func() { _ = cache.Close() }()

	const rows = 4096
	docIDs := make([]int64, rows)
	intCol := make([]int64, rows)
	pfxCol := make([]int64, rows)
	docLen := make([]float64, rows)
	tf0 := make([]float64, rows)
	tf1 := make([]float64, rows)
	var bitsets [MaxBitsets][]uint64
	for s := range 3 {
		bm := make([]uint64, (rows+63)>>6)
		for r := range rows {
			if (r+s)%4 == 0 {
				bm[r>>6] |= uint64(1) << uint(r&63)
			}
		}
		bitsets[s] = bm
	}
	pfx := EncodePrefixBE("prod")
	for r := range rows {
		docIDs[r] = int64(r)
		intCol[r] = int64(r % 100)
		pfxCol[r] = pfx
		docLen[r] = float64(20 + r%80)
		tf0[r] = float64(1 + r%5)
		tf1[r] = float64(r % 3)
	}

	jProg, err := BuildIndexedJSONBProgram(IndexedJSONBSpec{
		NumCols:  3,
		DocIDCol: 0,
		Predicates: []JSONBPredicate{
			{Kind: JSONBPredBitsetAll, Slots: []uint8{0, 1}},
			{Kind: JSONBPredIntRange, Col: 1, IntLo: 10, IntHi: 80},
			{Kind: JSONBPredPrefixEq, Col: 2, PrefixVal: "prod"},
		},
		Sink: SinkFilterBitmask,
	})
	if err != nil {
		t.Fatal(err)
	}
	jCP, err := cache.Compile(jProg)
	if err != nil {
		t.Fatal(err)
	}
	defer jCP.Release()

	jIn := EvalInput{RowCount: rows, Bitsets: bitsets, OutBitmask: make([]uint64, (rows+63)>>6)}
	jIn.Cols[0] = docIDs
	jIn.Cols[1] = intCol
	jIn.Cols[2] = pfxCol
	var jRes EvalResult
	if allocs := testing.AllocsPerRun(50, func() {
		jRes = EvalResult{}
		if err := jCP.Eval(&jIn, &jRes); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("indexed JSONB warm allocs=%v, want 0", allocs)
	}

	bProg, err := BuildTINBM25TopKProgram(BM25TopKSpec{
		NumCols: 4, DocIDCol: 0, DocLenCol: 1, K1: 1.2, B: 0.75, AvgDL: 50.0,
		Terms: []BM25TermSpec{{Slot: 0, TFCol: 2, IDF: 2.1}, {Slot: 1, TFCol: 3, IDF: 1.7}},
	})
	if err != nil {
		t.Fatal(err)
	}
	bCP, err := cache.Compile(bProg)
	if err != nil {
		t.Fatal(err)
	}
	defer bCP.Release()

	bIn := EvalInput{
		RowCount: rows, Bitsets: bitsets, TopK: 10,
		OutTopKIdx: make([]int32, 10), OutTopKScore: make([]float64, 10),
	}
	bIn.Cols[0] = docIDs
	bIn.F64Cols[1] = docLen
	bIn.F64Cols[2] = tf0
	bIn.F64Cols[3] = tf1
	var bRes EvalResult
	if allocs := testing.AllocsPerRun(50, func() {
		bRes = EvalResult{}
		if err := bCP.Eval(&bIn, &bRes); err != nil {
			t.Fatal(err)
		}
		SortTopKF64Desc(bIn.OutTopKIdx[:bRes.Count], bIn.OutTopKScore[:bRes.Count])
	}); allocs != 0 {
		t.Fatalf("BM25 Top-K warm allocs=%v, want 0", allocs)
	}
}

func BenchmarkJITIndexedJSONB(b *testing.B) {
	const rows = 100_000
	docIDs := make([]int64, rows)
	prices := make([]int64, rows)
	cats := make([]int64, rows)
	var bitsets [MaxBitsets][]uint64
	for s := range 3 {
		bm := make([]uint64, (rows+63)>>6)
		for r := range rows {
			if (r*(s+3))%7 < 3 {
				bm[r>>6] |= uint64(1) << uint(r&63)
			}
		}
		bitsets[s] = bm
	}
	pProd := EncodePrefixBE("product_")
	pOther := EncodePrefixBE("archive_")
	for r := range rows {
		docIDs[r] = int64(r)
		prices[r] = int64(10 + (r*17)%1000)
		if r%3 == 0 {
			cats[r] = pOther
		} else {
			cats[r] = pProd
		}
	}

	b.Run("ScalarGo", func(b *testing.B) {
		bm0, bm1, bm2 := bitsets[0], bitsets[1], bitsets[2]
		b.ReportAllocs()
		var sink uint64
		for b.Loop() {
			var cnt uint64
			for r := range rows {
				id := uint64(docIDs[r])
				if ((bm0[id>>6]>>(id&63))&1) != 0 &&
					((bm1[id>>6]>>(id&63))&1) != 0 &&
					((bm2[id>>6]>>(id&63))&1) == 0 &&
					prices[r] >= 100 && prices[r] <= 600 &&
					cats[r] == pProd {
					cnt++
				}
			}
			sink += cnt
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
		_ = sink
	})

	prog, err := BuildIndexedJSONBProgram(IndexedJSONBSpec{
		NumCols:  3,
		DocIDCol: 0,
		Predicates: []JSONBPredicate{
			{Kind: JSONBPredBitsetAll, Slots: []uint8{0, 1}},
			{Kind: JSONBPredBitsetSlot, Slots: []uint8{2}, Negate: true},
			{Kind: JSONBPredIntRange, Col: 1, IntLo: 100, IntHi: 600},
			{Kind: JSONBPredPrefixEq, Col: 2, PrefixVal: "product_"},
		},
		Sink: SinkCount,
	})
	if err != nil {
		b.Fatal(err)
	}
	cache := NewCodeCache(0)
	defer func() { _ = cache.Close() }()
	cp, err := cache.Compile(prog)
	if err != nil {
		b.Fatal(err)
	}
	defer cp.Release()

	in := EvalInput{RowCount: rows, Bitsets: bitsets}
	in.Cols[0] = docIDs
	in.Cols[1] = prices
	in.Cols[2] = cats
	b.Run("ExprJIT", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var res EvalResult
			if err := cp.Eval(&in, &res); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})
}

func TestShortCircuitConjunctsAndVerifierRejection(t *testing.T) {
	cache := NewCodeCache(0)
	defer func() { _ = cache.Close() }()

	const rows = 257
	docIDs := make([]int64, rows)
	vals := make([]int64, rows)
	grps := make([]int64, rows)
	var bitsets [MaxBitsets][]uint64
	var slotBits [MaxBitsets]uint64
	for s := range 4 {
		bm := make([]uint64, 4) // 256 bits
		for b := range 200 {
			if (b+s)%3 == 0 {
				bm[b>>6] |= uint64(1) << uint(b&63)
			}
		}
		bitsets[s] = bm
		slotBits[s] = 200
	}
	for r := range rows {
		switch r % 9 {
		case 0:
			docIDs[r] = -5
		case 1:
			docIDs[r] = 200 // exact OOB edge
		case 2:
			docIDs[r] = 250 // inside slice, outside logical cap
		default:
			docIDs[r] = int64((r * 7) % 200)
		}
		vals[r] = int64(r - 100)
		grps[r] = int64(r % 8)
	}

	// Build a conjunctive DAG with shared OpColRef, negated OpBitsetSlot,
	// OpBetween, and ValueNode reusing col 1 across SinkCount..SinkGroupMinMaxSumCount.
	baseNodes := []Node{
		ColRef(0),                   // 0: docID
		BitsetSlot(0, 0),            // 1: slot 0
		BitsetSlot(1, 0),            // 2: slot 1
		Unary(OpNot, 2),             // 3: NOT slot 1
		Binary(OpAnd, 1, 3),         // 4: slot 0 AND NOT slot 1
		ColRef(1),                   // 5: vals (shared between filter and value)
		ConstI64(-80),               // 6
		ConstI64(80),                // 7
		Ternary(OpBetween, 5, 6, 7), // 8: vals BETWEEN -80 AND 80
		Binary(OpAnd, 4, 8),         // 9: root filter
		BitsetSlot(2, 0),            // 10: slot 2
		Binary(OpAnd, 9, 10),        // 11: full filter
	}

	sinks := []struct {
		name string
		sink SinkKind
	}{
		{"Count", SinkCount},
		{"SumI64", SinkSumI64},
		{"MinMaxSumCount", SinkMinMaxSumCount},
		{"FilterIndices", SinkFilterIndices},
		{"GroupCodeSum", SinkGroupCodeSum},
		{"GroupMinMaxSumCount", SinkGroupMinMaxSumCount},
	}

	var armWords []uint32
	var amdBytes []byte
	for _, sc := range sinks {
		t.Run(sc.name, func(t *testing.T) {
			valNode := 5
			if sc.sink == SinkCount || sc.sink == SinkFilterIndices {
				valNode = -1
			}
			p := &Program{
				Nodes:      baseNodes,
				NumCols:    3,
				FilterNode: 11,
				ValueNode:  valNode,
				GroupCol:   2,
				MaxGroups:  8,
				Sink:       sc.sink,
			}
			vp, err := VerifyIR(p)
			if err != nil {
				t.Fatalf("VerifyIR: %v", err)
			}
			if p.buildConjunctPlan() == nil {
				t.Fatal("expected buildConjunctPlan to activate")
			}
			aw, _, err := vp.EmitARM64NoNull()
			if err != nil {
				t.Fatalf("EmitARM64NoNull: %v", err)
			}
			xb, err := vp.EmitAMD64NoNull()
			if err != nil {
				t.Fatalf("EmitAMD64NoNull: %v", err)
			}
			if sc.sink == SinkCount {
				armWords = aw
				amdBytes = xb
			}
			cp, err := cache.Compile(p)
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			defer cp.Release()

			makeIn := func() EvalInput {
				in := EvalInput{RowCount: rows, RowBase: 19, Bitsets: bitsets, BitsetSlotsBits: slotBits}
				in.Cols[0] = docIDs
				in.Cols[1] = vals
				in.Cols[2] = grps
				switch sc.sink {
				case SinkFilterIndices:
					in.OutIndices = make([]uint32, rows)
				case SinkGroupCodeSum:
					in.GroupSums = make([]int64, 8)
					in.GroupCounts = make([]uint64, 8)
				case SinkGroupMinMaxSumCount:
					in.GroupSums = make([]int64, 8)
					in.GroupCounts = make([]uint64, 8)
					in.GroupMins = make([]int64, 8)
					in.GroupMaxs = make([]int64, 8)
				}
				return in
			}
			inGot, inWant := makeIn(), makeIn()
			var got, want EvalResult
			if err := cp.Eval(&inGot, &got); err != nil {
				t.Fatalf("cp.Eval: %v", err)
			}
			if err := EvalInterpreted(p, &inWant, &want); err != nil {
				t.Fatalf("EvalInterpreted: %v", err)
			}
			if got != want {
				t.Fatalf("got=%+v want=%+v", got, want)
			}
			if sc.sink == SinkFilterIndices {
				for i := range int(got.Count) {
					if inGot.OutIndices[i] != inWant.OutIndices[i] {
						t.Fatalf("idx[%d] got=%d want=%d", i, inGot.OutIndices[i], inWant.OutIndices[i])
					}
				}
			}
			if sc.sink == SinkGroupCodeSum || sc.sink == SinkGroupMinMaxSumCount {
				for g := range 8 {
					if inGot.GroupCounts[g] != inWant.GroupCounts[g] || inGot.GroupSums[g] != inWant.GroupSums[g] {
						t.Fatalf("grp[%d] got=(%d,%d) want=(%d,%d)", g, inGot.GroupCounts[g], inGot.GroupSums[g], inWant.GroupCounts[g], inWant.GroupSums[g])
					}
				}
			}
			if sc.sink == SinkCount {
				if allocs := testing.AllocsPerRun(50, func() {
					var r EvalResult
					if err := cp.Eval(&inGot, &r); err != nil {
						t.Fatal(err)
					}
				}); allocs != 0 {
					t.Fatalf("short-circuit Count warm allocs=%v, want 0", allocs)
				}
			}
		})
	}

	// Shared OpAnd spine node (refCount > 1) must NOT be collapsed unsafely.
	sharedProg := &Program{
		NumCols:    2,
		FilterNode: 5,
		ValueNode:  2, // references OpAnd node 2 directly
		Sink:       SinkSumI64,
		Nodes: []Node{
			ColRef(0),           // 0
			BitsetSlot(0, 0),    // 1
			Binary(OpAnd, 1, 1), // 2: shared between FilterNode and ValueNode
			ColRef(1),           // 3
			ConstI64(1),         // 4
			Binary(OpAnd, 2, 3), // 5
		},
	}
	if vp, err := VerifyIR(sharedProg); err == nil {
		cp := sharedProg.buildConjunctPlan()
		if cp != nil && cp.spineMask[2] {
			t.Fatal("shared OpAnd node 2 was unsafely collapsed into spineMask")
		}
		if _, _, err := vp.EmitARM64NoNull(); err != nil {
			t.Fatalf("shared.EmitARM64NoNull(): %v", err)
		}
		if _, err := vp.EmitAMD64NoNull(); err != nil {
			t.Fatalf("shared.EmitAMD64NoNull(): %v", err)
		}
	}

	// Forged jump attacks against ARM64 and AMD64 formal verifiers.
	t.Run("VerifierRejectsForgedJumps", func(t *testing.T) {
		if len(armWords) == 0 || len(amdBytes) == 0 {
			t.Fatal("missing emitted streams for verifier attack tests")
		}
		// 1. ARM64 forged backward CBZ.
		cbzIdx := -1
		for i, w := range armWords {
			if (w & 0xFF000000) == 0xB4000000 {
				cbzIdx = i
				break
			}
		}
		if cbzIdx < 0 {
			t.Fatal("no CBZ found in ARM64 stream")
		}
		badBack := append([]uint32(nil), armWords...)
		badBack[cbzIdx] = (badBack[cbzIdx] &^ (0x7FFFF << 5)) | (0x7FFFF << 5) // imm19 = -1
		if err := VerifyARM64Code(badBack); err == nil {
			t.Fatal("VerifyARM64Code accepted forged backward CBZ")
		}
		// 2. ARM64 forged out-of-bounds CBZ target.
		badOOB := append([]uint32(nil), armWords...)
		badOOB[cbzIdx] = (badOOB[cbzIdx] &^ (0x7FFFF << 5)) | ((uint32(len(armWords)+5) & 0x7FFFF) << 5)
		if err := VerifyARM64Code(badOOB); err == nil {
			t.Fatal("VerifyARM64Code accepted forged out-of-bounds CBZ")
		}
		// 3. AMD64 forged unaligned mid-instruction JZ target.
		jzIdx := -1
		for i := 0; i < len(amdBytes)-6; i++ {
			if amdBytes[i] == 0x0F && amdBytes[i+1] == 0x84 {
				jzIdx = i
				break
			}
		}
		if jzIdx < 0 {
			t.Fatal("no JZ rel32 found in AMD64 stream")
		}
		badAlign := append([]byte(nil), amdBytes...)
		badAlign[jzIdx+2]++
		if err := VerifyAMD64Code(badAlign); err == nil {
			t.Fatal("VerifyAMD64Code accepted forged unaligned JZ target")
		}
		// 4. AMD64 forged backward JZ (non-loop-tail back-edge).
		badAMDBack := append([]byte(nil), amdBytes...)
		backOff := int32(-jzIdx)
		badAMDBack[jzIdx+2] = byte(backOff)
		badAMDBack[jzIdx+3] = byte(backOff >> 8)
		badAMDBack[jzIdx+4] = byte(backOff >> 16)
		badAMDBack[jzIdx+5] = byte(backOff >> 24)
		if err := VerifyAMD64Code(badAMDBack); err == nil {
			t.Fatal("VerifyAMD64Code accepted forged backward JZ")
		}
	})
}

func BenchmarkJITTINBM25TopK(b *testing.B) {
	const rows = 100_000
	const topK = 10
	const k1, bParam, avgDL = 1.2, 0.75, 64.0
	docIDs := make([]int64, rows)
	docLens := make([]float64, rows)
	tf0 := make([]float64, rows)
	tf1 := make([]float64, rows)
	tf2 := make([]float64, rows)
	var bitsets [MaxBitsets][]uint64
	for s := range 3 {
		bm := make([]uint64, (rows+63)>>6)
		for r := range rows {
			if (r*(s+5))%19 == 0 { // ~5.3% term posting density
				bm[r>>6] |= uint64(1) << uint(r&63)
			}
		}
		bitsets[s] = bm
	}
	for r := range rows {
		docIDs[r] = int64(r)
		docLens[r] = float64(20 + (r*13)%100)
		tf0[r] = float64(1 + r%4)
		tf1[r] = float64(1 + (r*3)%5)
		tf2[r] = float64(1 + (r*7)%3)
	}
	terms := []BM25TermSpec{
		{Slot: 0, TFCol: 2, IDF: 2.8},
		{Slot: 1, TFCol: 3, IDF: 3.1},
		{Slot: 2, TFCol: 4, IDF: 2.4},
	}

	b.Run("ScalarGoFullSort", func(b *testing.B) {
		type item struct {
			id    int32
			score float64
		}
		b.ReportAllocs()
		for b.Loop() {
			var list []item
			for r := range rows {
				id := uint64(docIDs[r])
				m0 := ((bitsets[0][id>>6] >> (id & 63)) & 1) != 0
				m1 := ((bitsets[1][id>>6] >> (id & 63)) & 1) != 0
				m2 := ((bitsets[2][id>>6] >> (id & 63)) & 1) != 0
				if !m0 && !m1 && !m2 {
					continue
				}
				ln := k1 * (1.0 - bParam + bParam*(docLens[r]/avgDL))
				s := 0.0
				if m0 {
					s += terms[0].IDF * (tf0[r] * (k1 + 1)) / (tf0[r] + ln)
				}
				if m1 {
					s += terms[1].IDF * (tf1[r] * (k1 + 1)) / (tf1[r] + ln)
				}
				if m2 {
					s += terms[2].IDF * (tf2[r] * (k1 + 1)) / (tf2[r] + ln)
				}
				list = append(list, item{id: int32(r), score: s})
			}
			sort.Slice(list, func(i, j int) bool {
				if list[i].score != list[j].score {
					return list[i].score > list[j].score
				}
				return list[i].id < list[j].id
			})
			_ = list[:min(topK, len(list))]
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	prog, err := BuildTINBM25TopKProgram(BM25TopKSpec{
		NumCols: 5, DocIDCol: 0, DocLenCol: 1, K1: k1, B: bParam, AvgDL: avgDL, Terms: terms,
	})
	if err != nil {
		b.Fatal(err)
	}
	cache := NewCodeCache(0)
	defer func() { _ = cache.Close() }()
	cp, err := cache.Compile(prog)
	if err != nil {
		b.Fatal(err)
	}
	defer cp.Release()

	in := EvalInput{
		RowCount: rows, Bitsets: bitsets, TopK: topK,
		OutTopKIdx: make([]int32, topK), OutTopKScore: make([]float64, topK),
	}
	in.Cols[0] = docIDs
	in.F64Cols[1] = docLens
	in.F64Cols[2] = tf0
	in.F64Cols[3] = tf1
	in.F64Cols[4] = tf2
	b.Run("ExprJITTopKF64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var res EvalResult
			if err := cp.Eval(&in, &res); err != nil {
				b.Fatal(err)
			}
			SortTopKF64Desc(in.OutTopKIdx[:res.Count], in.OutTopKScore[:res.Count])
		}
		b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
	})
}

func ExampleBuildIndexedJSONBProgram() {
	p, err := BuildIndexedJSONBProgram(IndexedJSONBSpec{
		NumCols:  2,
		DocIDCol: 0,
		Predicates: []JSONBPredicate{
			{Kind: JSONBPredBitsetAll, Slots: []uint8{0, 1}},
			{Kind: JSONBPredIntRange, Col: 1, IntLo: 10, IntHi: 100},
		},
		Sink: SinkCount,
	})
	fmt.Println(err == nil, p.Sink == SinkCount)
	// Output: true true
}
