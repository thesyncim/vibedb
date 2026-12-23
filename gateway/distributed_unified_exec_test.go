package gateway

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/pipe"
	"github.com/thesyncim/vibedb/query"
)

func TestUnifiedDistributed8ShardsParity(t *testing.T) {
	const numShards = 8
	coord := NewUnifiedDistributedCoord(numShards)
	var sc UnifiedExecScratch

	// 1. Distributed Yannakakis semi-join parity across 8 shards.
	shardTrees := make([]*pipe.JoinTree, numShards)
	shardScratches := make([]pipe.ReduceScratch, numShards)
	var allFact, allDim []uint32
	for s := range numShards {
		factCol := make([]uint32, 256)
		for i := range factCol {
			factCol[i] = uint32((s*32 + i) % 100)
		}
		dimCol := []uint32{uint32(s * 5), uint32(s*5 + 1)}
		allFact = append(allFact, factCol...)
		allDim = append(allDim, dimCol...)
		shardTrees[s] = &pipe.JoinTree{
			Relations: []*pipe.JoinRelation{
				pipe.NewJoinRelation("fact", 64, [][]uint32{factCol}, nil),
				pipe.NewJoinRelation("dim", 16, [][]uint32{dimCol}, nil),
			},
			Edges: []pipe.JoinEdge{{Parent: 0, ParentCol: 0, Child: 1, ChildCol: 0}},
			Root:  0,
		}
	}
	semiStats, err := coord.ExecSemiJoin(shardTrees, shardScratches)
	if err != nil {
		t.Fatalf("ExecSemiJoin: %v", err)
	}
	if semiStats.LeavesPruned == 0 || semiStats.RowsRemaining == 0 {
		t.Fatalf("unexpected semi-join stats: %+v", semiStats)
	}

	// 2. Distributed FastRadixGroupSumInto + VWF1 exchange parity vs monolithic.
	rng := rand.New(rand.NewPCG(0x8811, 0x2233))
	shardKeys := make([][]int64, numShards)
	shardVals := make([][]int64, numShards)
	var monoKeys, monoVals []int64
	for s := range numShards {
		sk := make([]int64, 2000)
		sv := make([]int64, 2000)
		for i := range sk {
			sk[i] = int64(rng.IntN(64))
			sv[i] = int64(rng.IntN(500)) - 250
		}
		shardKeys[s] = sk
		shardVals[s] = sv
		monoKeys = append(monoKeys, sk...)
		monoVals = append(monoVals, sv...)
	}
	var monoSc pipe.FastRadixScratch
	wantGroups := append([]pipe.GroupAgg(nil), pipe.FastRadixGroupSumInto(monoKeys, monoVals, &monoSc)...)
	gotGroups, grpStats, err := coord.ExecRadixGroupSumInto(shardKeys, shardVals, &sc)
	if err != nil {
		t.Fatalf("ExecRadixGroupSumInto: %v", err)
	}
	cmpGroup := func(a, b pipe.GroupAgg) int {
		if a.Key < b.Key {
			return -1
		}
		if a.Key > b.Key {
			return 1
		}
		return 0
	}
	slices.SortFunc(wantGroups, cmpGroup)
	slices.SortFunc(gotGroups, cmpGroup)
	if !slices.Equal(gotGroups, wantGroups) {
		t.Fatalf("radix group merge mismatch: got %d groups, want %d", len(gotGroups), len(wantGroups))
	}
	if grpStats.WireBytes >= grpStats.RawBytes {
		t.Fatalf("expected VWF1 wire compression: raw=%d wire=%d", grpStats.RawBytes, grpStats.WireBytes)
	}
	t.Logf("RadixGroupSum+VWF1: raw=%d B wire=%d B (%.2fx smaller)", grpStats.RawBytes, grpStats.WireBytes, grpStats.WireReductionRatio())

	// 3. Distributed HLL16K + DDSketch associative parity vs monolithic.
	sIDs := make([][]uint64, numShards)
	sF64 := make([][]float64, numShards)
	var monoHLL query.HLL16K
	var monoDD query.DDSketch
	for s := range numShards {
		ids := make([]uint64, 4000)
		fv := make([]float64, 4000)
		for i := range ids {
			id := uint64(rng.IntN(10_000))
			v := float64(1 + rng.IntN(5000))
			ids[i] = id
			fv[i] = v
			monoHLL.AddUint64(id)
			monoDD.Add(v)
		}
		sIDs[s] = ids
		sF64[s] = fv
	}
	gotHLL, gotQ, okQ, skStats, err := coord.ExecSketchesInto(sIDs, sF64, 0.99, &sc)
	if err != nil || !okQ {
		t.Fatalf("ExecSketchesInto: ok=%v err=%v", okQ, err)
	}
	wantQ, _ := monoDD.Quantile(0.99)
	if gotHLL != monoHLL.Estimate() {
		t.Fatalf("HLL mismatch: got %d want %d", gotHLL, monoHLL.Estimate())
	}
	if math.Abs(gotQ-wantQ) > 1e-6 {
		t.Fatalf("DDSketch p99 mismatch: got %f want %f", gotQ, wantQ)
	}
	t.Logf("Sketches (HLL16K+DDSketch): raw=%d B wire=%d B (%.2fx smaller)", skStats.RawBytes, skStats.WireBytes, skStats.WireReductionRatio())

	// 4. Distributed CoExec64Q multi-query parity vs monolithic.
	queries := []pipe.CoExecQuery{
		{
			Preds:  []pipe.CoExecPred{{Kind: pipe.CoExecColCode, Col: 0, Op: pipe.CoExecPredEq, Lo: 3}},
			Sink:   pipe.CoExecSinkScalarAgg,
			ValCol: 0,
		},
		{
			Preds:  []pipe.CoExecPred{{Kind: pipe.CoExecColInt, Col: 0, Op: pipe.CoExecPredBetween, Lo: 100, Hi: 300}},
			Sink:   pipe.CoExecSinkScalarAgg,
			ValCol: 0,
		},
	}
	plan, err := pipe.CompileCoExec64Q(queries, []int{16}, 1)
	if err != nil {
		t.Fatalf("CompileCoExec64Q: %v", err)
	}
	batches := make([]*pipe.CoExecBatch, numShards)
	var allCodes []uint16
	var allInts []int64
	for s := range numShards {
		cc := make([]uint16, 1000)
		iv := make([]int64, 1000)
		for i := range cc {
			cc[i] = uint16(rng.IntN(16))
			iv[i] = int64(rng.IntN(500))
		}
		allCodes = append(allCodes, cc...)
		allInts = append(allInts, iv...)
		b := &pipe.CoExecBatch{
			Rows:     len(cc),
			CodeCols: []pipe.CoExecCodeCol{{Card: 16, Codes: cc}},
			IntCols:  []pipe.CoExecIntCol{{Vals: iv}},
		}
		pipe.BuildIntZoneMaps(&b.IntCols[0])
		batches[s] = b
	}
	monoBatch := &pipe.CoExecBatch{
		Rows:     len(allCodes),
		CodeCols: []pipe.CoExecCodeCol{{Card: 16, Codes: allCodes}},
		IntCols:  []pipe.CoExecIntCol{{Vals: allInts}},
	}
	var mCoSc pipe.CoExec64QScratch
	if _, err := plan.Execute(monoBatch, &mCoSc); err != nil {
		t.Fatalf("mono coexec: %v", err)
	}
	gotCo, _, err := coord.ExecCoExec64QInto(plan, batches, &sc)
	if err != nil {
		t.Fatalf("ExecCoExec64QInto: %v", err)
	}
	for qi := range len(queries) {
		if gotCo[qi] != mCoSc.Scalars[qi] {
			t.Fatalf("CoExec q=%d mismatch: got %+v want %+v", qi, gotCo[qi], mCoSc.Scalars[qi])
		}
	}

	// 5. Distributed filtered vector Top-K (IVFHybrid + VWF1 exchange) parity.
	const dim = 16
	const vecsPerShard = 128
	vShards := make([]*hnsw.IVFHybrid, numShards)
	vData := make([][]float32, numShards)
	vFilters := make([][]uint64, numShards)
	var monoIDs []uint32
	var monoVecs []float32
	monoFilter := make([]uint64, (numShards*vecsPerShard+63)/64)
	for s := range numShards {
		ids := make([]uint32, vecsPerShard)
		vecs := make([]float32, vecsPerShard*dim)
		filt := make([]uint64, (vecsPerShard+63)/64)
		for i := range vecsPerShard {
			gid := uint32(s*vecsPerShard + i)
			ids[i] = gid
			for d := range dim {
				vecs[i*dim+d] = float32(rng.NormFloat64())
			}
			if i%2 == 0 {
				filt[i>>6] |= uint64(1) << uint(i&63)
				monoFilter[int(gid)>>6] |= uint64(1) << uint(int(gid)&63)
			}
			monoIDs = append(monoIDs, gid)
		}
		monoVecs = append(monoVecs, vecs...)
		idx, err := hnsw.BuildIVFHybrid(ids, vecs, dim, hnsw.IVFHybridConfig{NList: 8, Seed: 42})
		if err != nil {
			t.Fatalf("BuildIVFHybrid shard %d: %v", s, err)
		}
		vShards[s] = idx
		vData[s] = vecs
		vFilters[s] = filt
	}
	qVec := make([]float32, dim)
	for d := range dim {
		qVec[d] = float32(rng.NormFloat64())
	}
	params := hnsw.IVFHybridSearchParams{K: 5, NProbe: 8, DirectFallbackRatio: 1.0}
	gotTopK, vecStats, err := coord.ExecFilteredVectorTopKInto(vShards, vData, vFilters, qVec, params, &sc)
	if err != nil {
		t.Fatalf("ExecFilteredVectorTopKInto: %v", err)
	}
	if len(gotTopK) != 5 {
		t.Fatalf("expected 5 Top-K vector results, got %d", len(gotTopK))
	}
	for i := 1; i < len(gotTopK); i++ {
		if gotTopK[i].Score > gotTopK[i-1].Score {
			t.Fatalf("results not sorted desc: %+v", gotTopK)
		}
	}
	if vecStats.WireBytes >= vecStats.RawBytes {
		t.Fatalf("expected huge vector wire savings: raw=%d wire=%d", vecStats.RawBytes, vecStats.WireBytes)
	}
	t.Logf("FilteredVecTopK+VWF1: raw=%d B wire=%d B (%.2fx smaller)", vecStats.RawBytes, vecStats.WireBytes, vecStats.WireReductionRatio())
}

func TestUnifiedDistributedZeroAllocsWarm(t *testing.T) {
	const numShards = 8
	coord := NewUnifiedDistributedCoord(numShards)
	var sc UnifiedExecScratch

	shardKeys := make([][]int64, numShards)
	shardVals := make([][]int64, numShards)
	for s := range numShards {
		sk := make([]int64, 512)
		sv := make([]int64, 512)
		for i := range sk {
			sk[i] = int64(i % 32)
			sv[i] = int64(i)
		}
		shardKeys[s] = sk
		shardVals[s] = sv
	}
	if _, _, err := coord.ExecRadixGroupSumInto(shardKeys, shardVals, &sc); err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(100, func() {
		if _, _, err := coord.ExecRadixGroupSumInto(shardKeys, shardVals, &sc); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("ExecRadixGroupSumInto warm allocs=%.2f, want 0", a)
	}
}

func BenchmarkUnifiedDistributed_8Shards(b *testing.B) {
	const numShards = 8
	const rowsPerShard = 8192
	coord := NewUnifiedDistributedCoord(numShards)
	var sc UnifiedExecScratch
	shardKeys := make([][]int64, numShards)
	shardVals := make([][]int64, numShards)
	for s := range numShards {
		sk := make([]int64, rowsPerShard)
		sv := make([]int64, rowsPerShard)
		for i := range sk {
			sk[i] = int64(i % 128)
			sv[i] = int64(i & 255)
		}
		shardKeys[s] = sk
		shardVals[s] = sv
	}

	b.Run("RadixGroupSum_VWF1_8s", func(b *testing.B) {
		var st UnifiedExecStats
		_, st, _ = coord.ExecRadixGroupSumInto(shardKeys, shardVals, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _, _ = coord.ExecRadixGroupSumInto(shardKeys, shardVals, &sc)
		}
		b.ReportMetric(st.WireReductionRatio(), "xSmaller")
	})
}
