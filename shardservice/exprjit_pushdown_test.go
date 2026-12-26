package shardservice

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/exprjit"
)

func makeShardedColumns(numShards, rowsPerShard int) ([]ShardColumnView, ShardColumnView) {
	rng := rand.New(rand.NewPCG(2026, 909))
	shards := make([]ShardColumnView, numShards)
	total := numShards * rowsPerShard
	allK := make([]int64, 0, total)
	allV := make([]int64, 0, total)
	allG := make([]int64, 0, total)

	for s := range numShards {
		k := make([]int64, rowsPerShard)
		v := make([]int64, rowsPerShard)
		g := make([]int64, rowsPerShard)
		for i := range rowsPerShard {
			kv := int64(rng.IntN(10_000))
			vv := int64(rng.IntN(50_000) - 5_000)
			gv := int64(rng.IntN(128))
			k[i], v[i], g[i] = kv, vv, gv
		}
		allK = append(allK, k...)
		allV = append(allV, v...)
		allG = append(allG, g...)
		shards[s] = ShardColumnView{
			RowCount: rowsPerShard,
			Cols:     [exprjit.MaxCols][]int64{k, v, g},
		}
	}
	return shards, ShardColumnView{
		RowCount: total,
		Cols:     [exprjit.MaxCols][]int64{allK, allV, allG},
	}
}

func TestShardExprJITPushdownParityAndSecurity(t *testing.T) {
	const numShards = 8
	const rowsPerShard = 8192
	shards, full := makeShardedColumns(numShards, rowsPerShard)

	exec := NewShardExprJITExecutor(exprjit.DefaultCodeCacheBytes)
	defer func() { _ = exec.Close() }()

	// 1) Scalar MinMaxSumCount pushdown with BETWEEN predicate.
	scalarProg := exprjit.Program{
		NumCols: 3,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(1000),
			exprjit.ConstI64(3000),
			exprjit.Ternary(exprjit.OpBetween, 0, 1, 2),
			exprjit.ColRef(1),
		},
		FilterNode: 3,
		ValueNode:  4,
		GroupCol:   -1,
		Sink:       exprjit.SinkMinMaxSumCount,
	}
	scalarIR, err := exprjit.EncodeIRFrame(nil, &scalarProg)
	if err != nil {
		t.Fatalf("EncodeIRFrame(scalar): %v", err)
	}
	partialFrames := make([][]byte, numShards)
	totalWire := 0
	var usedNative bool
	for s := range numShards {
		pf, st, err := exec.ExecuteIRInto(nil, scalarIR, &shards[s])
		if err != nil {
			t.Fatalf("shard %d ExecuteIRInto(scalar): %v", s, err)
		}
		partialFrames[s] = pf
		totalWire += len(pf)
		usedNative = st.UsedNative
	}
	merged, err := MergePartialAggs(partialFrames)
	if err != nil {
		t.Fatalf("MergePartialAggs(scalar): %v", err)
	}

	// Compare vs centralized reference full scan.
	var wantCnt uint64
	var wantSum int64
	wantMin, wantMax := int64(math.MaxInt64), int64(math.MinInt64)
	for i := range full.RowCount {
		if full.Cols[0][i] >= 1000 && full.Cols[0][i] <= 3000 {
			v := full.Cols[1][i]
			wantCnt++
			wantSum += v
			if v < wantMin {
				wantMin = v
			}
			if v > wantMax {
				wantMax = v
			}
		}
	}
	if merged.Count != wantCnt || merged.SumI64 != wantSum || merged.MinI64 != wantMin || merged.MaxI64 != wantMax || !merged.HasMin {
		t.Fatalf("scalar parity mismatch: got %+v want cnt=%d sum=%d min=%d max=%d", merged, wantCnt, wantSum, wantMin, wantMax)
	}
	rowShipBytes := full.RowCount * 24
	t.Logf("Scalar 8-shard pushdown: ir=%d B partial_wire=%d B vs row_ship=%d B (%.0fx reduction) native=%v",
		len(scalarIR), totalWire, rowShipBytes, float64(rowShipBytes)/float64(totalWire), usedNative)

	// 2) HashGroupSum pushdown with UCT1 compression when beneficial.
	grpProg := exprjit.Program{
		NumCols: 3,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(2500),
			exprjit.Binary(exprjit.OpLt, 0, 1),
			exprjit.ColRef(1),
		},
		FilterNode: 2,
		ValueNode:  3,
		GroupCol:   2,
		Sink:       exprjit.SinkHashGroupSum,
	}
	grpIR, err := exprjit.EncodeIRFrame(nil, &grpProg)
	if err != nil {
		t.Fatalf("EncodeIRFrame(group): %v", err)
	}
	grpFrames := make([][]byte, numShards)
	grpWire := 0
	uctUsed := 0
	for s := range numShards {
		pf, st, err := exec.ExecuteIRInto(nil, grpIR, &shards[s])
		if err != nil {
			t.Fatalf("shard %d ExecuteIRInto(group): %v", s, err)
		}
		grpFrames[s] = pf
		grpWire += len(pf)
		if st.UsedUCT1 {
			uctUsed++
		}
	}
	mergedGrp, err := MergePartialAggs(grpFrames)
	if err != nil {
		t.Fatalf("MergePartialAggs(group): %v", err)
	}
	wantGrp := make(map[int64]GroupAgg, 128)
	for i := range full.RowCount {
		if full.Cols[0][i] < 2500 {
			g := full.Cols[2][i]
			p := wantGrp[g]
			p.Sum += full.Cols[1][i]
			p.Count++
			wantGrp[g] = p
		}
	}
	if len(mergedGrp.Groups) != len(wantGrp) {
		t.Fatalf("group cardinality mismatch: got %d want %d", len(mergedGrp.Groups), len(wantGrp))
	}
	for k, w := range wantGrp {
		if g := mergedGrp.Groups[k]; g != w {
			t.Fatalf("group[%d]: got %+v want %+v", k, g, w)
		}
	}
	t.Logf("HashGroupSum 8-shard pushdown: ir=%d B wire=%d B uct1_shards=%d/%d vs row_ship=%d B (%.1fx reduction)",
		len(grpIR), grpWire, uctUsed, numShards, rowShipBytes, float64(rowShipBytes)/float64(grpWire))

	// 3) Fail-closed forged IR & corrupted PJA1 frame checks.
	badIR := bytes.Clone(scalarIR)
	badIR[len(badIR)-1] ^= 0x40
	if _, _, err := exec.ExecuteIRInto(nil, badIR, &shards[0]); err == nil {
		t.Fatal("corrupted EJI1 frame executed")
	}
	badPJA := bytes.Clone(partialFrames[0])
	badPJA[12] ^= 0x10
	if _, err := MergePartialAggs([][]byte{badPJA}); err == nil {
		t.Fatal("corrupted PJA1 frame accepted")
	}
	if _, err := MergePartialAggs([][]byte{partialFrames[0], grpFrames[0]}); err == nil {
		t.Fatal("mismatched PJA1 sinks merged")
	}

	// 4) Zero-alloc warm gate (ExecuteIRInto + MergePartialAggInto).
	outBuf := make([]byte, 0, 128)
	outBuf, _, err = exec.ExecuteIRInto(outBuf[:0], scalarIR, &shards[0])
	if err != nil {
		t.Fatal(err)
	}
	if a := alloctest.PerRun(100, func() {
		var e error
		outBuf, _, e = exec.ExecuteIRInto(outBuf[:0], scalarIR, &shards[0])
		if e != nil {
			panic(e)
		}
	}); a != 0 {
		t.Fatalf("ExecuteIRInto(scalar) warm allocs: got %.2f, want 0", a)
	}
	var msa MergedScalarAgg
	if a := alloctest.PerRun(100, func() {
		msa = MergedScalarAgg{}
		if e := MergePartialAggInto(&msa, outBuf); e != nil {
			panic(e)
		}
	}); a != 0 {
		t.Fatalf("MergePartialAggInto warm allocs: got %.2f, want 0", a)
	}
}

func TestMergePartialAggsRejectsNegativeUCT1Count(t *testing.T) {
	keys := []int64{1}
	sums := []int64{10}
	cnts := []int64{-1}
	cols := [3]codec.UnifiedColumn{
		{Kind: codec.UnifiedInt64, Ints: keys},
		{Kind: codec.UnifiedInt64, Ints: sums},
		{Kind: codec.UnifiedInt64, Ints: cnts},
	}
	var sc codec.UnifiedTableScratch
	body, _, err := codec.EncodeUnifiedTableInto(nil, cols[:], &sc)
	if err != nil {
		t.Fatalf("EncodeUnifiedTableInto: %v", err)
	}
	frame := make([]byte, pjaHeaderLen+len(body)+pjaCRCLen)
	copy(frame[:4], PartialAggMagic)
	frame[4] = PartialAggVersion
	frame[5] = pjaFlagUCT1
	frame[6] = byte(exprjit.SinkHashGroupSum)
	frame[7] = 0
	binary.LittleEndian.PutUint64(frame[8:16], 1)
	binary.LittleEndian.PutUint32(frame[16:20], uint32(len(body)))
	copy(frame[pjaHeaderLen:], body)
	binary.LittleEndian.PutUint32(frame[len(frame)-pjaCRCLen:], crc32c.Checksum(frame[:len(frame)-pjaCRCLen]))
	if _, err := MergePartialAggs([][]byte{frame}); err != ErrPartialAggCorrupt {
		t.Fatalf("got err=%v, want ErrPartialAggCorrupt", err)
	}
}

func BenchmarkShardExprJITPushdown(b *testing.B) {
	const numShards = 8
	const rowsPerShard = 8192
	shards, full := makeShardedColumns(numShards, rowsPerShard)
	exec := NewShardExprJITExecutor(exprjit.DefaultCodeCacheBytes)
	defer func() { _ = exec.Close() }()

	prog := exprjit.Program{
		NumCols: 3,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(1000),
			exprjit.ConstI64(3000),
			exprjit.Ternary(exprjit.OpBetween, 0, 1, 2),
			exprjit.ColRef(1),
		},
		FilterNode: 3,
		ValueNode:  4,
		GroupCol:   -1,
		Sink:       exprjit.SinkMinMaxSumCount,
	}
	irFrame, _ := exprjit.EncodeIRFrame(nil, &prog)
	dst := make([]byte, 0, 128)
	dst, _, _ = exec.ExecuteIRInto(dst[:0], irFrame, &shards[0])

	b.Run("Pushdown_8Shards_64k", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(full.RowCount * 24))
		for range b.N {
			var m MergedScalarAgg
			for s := range numShards {
				dst, _, _ = exec.ExecuteIRInto(dst[:0], irFrame, &shards[s])
				_ = MergePartialAggInto(&m, dst)
			}
		}
	})
	b.Run("Baseline_RowScan_64k", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(full.RowCount * 24))
		for range b.N {
			var cnt uint64
			var sum int64
			mn, mx := int64(math.MaxInt64), int64(math.MinInt64)
			k := full.Cols[0]
			v := full.Cols[1]
			for i := range full.RowCount {
				if k[i] >= 1000 && k[i] <= 3000 {
					x := v[i]
					cnt++
					sum += x
					if x < mn {
						mn = x
					}
					if x > mx {
						mx = x
					}
				}
			}
			_ = cnt + uint64(sum+mn+mx)
		}
	})
}
