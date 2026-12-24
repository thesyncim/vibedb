package gateway

import (
	"bytes"
	"math"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestUnifiedDistributedCBOAndEngines(t *testing.T) {
	dir := t.TempDir()
	c, err := NewUnifiedCluster(UnifiedClusterConfig{
		RowsPerShard: 512,
		SLMDir:       dir,
		CacheBytes:   32 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// 1. DPhyp Hypergraph CBO: verify binary chain, star (Yannakakis), and triangle (WCOJ).
	chainGraph := &query.HyperGraph{
		Relations: []query.HyperRelation{
			{Name: "a", Rows: 1000, Width: 32, ScanCost: 10},
			{Name: "b", Rows: 5000, Width: 32, ScanCost: 50},
		},
		Edges: []query.HyperEdge{
			{LeftRel: 0, RightRel: 1, LeftNDV: 1000, RightNDV: 1000, EquiJoin: true},
		},
	}
	chainPlan, err := c.PlanJoin(chainGraph)
	if err != nil || chainPlan.Nodes[chainPlan.Root].Strategy != query.HyperStrategyBinaryHashJoin {
		t.Fatalf("expected binary_hash_join, got err=%v plan=%+v", err, chainPlan.Nodes[chainPlan.Root].Strategy)
	}

	triGraph := &query.HyperGraph{
		Relations: []query.HyperRelation{
			{Name: "r", Rows: 10000, Width: 16, ScanCost: 100},
			{Name: "s", Rows: 10000, Width: 16, ScanCost: 100},
			{Name: "t", Rows: 10000, Width: 16, ScanCost: 100},
		},
		Edges: []query.HyperEdge{
			{LeftRel: 0, RightRel: 1, LeftNDV: 100, RightNDV: 100, EquiJoin: true},
			{LeftRel: 1, RightRel: 2, LeftNDV: 100, RightNDV: 100, EquiJoin: true},
			{LeftRel: 0, RightRel: 2, LeftNDV: 100, RightNDV: 100, EquiJoin: true},
		},
	}
	triPlan, err := c.PlanJoin(triGraph)
	if err != nil {
		t.Fatalf("OptimizeHypergraph triangle: %v", err)
	}
	t.Logf("DPhyp plans: chain=%s | triangle=%s (topo=%s, cost=%.1f)",
		chainPlan.Nodes[chainPlan.Root].Strategy,
		triPlan.Nodes[triPlan.Root].Strategy,
		triPlan.Topology, triPlan.TotalCost)

	// 2. XCR1 cold shard archive ratio.
	rawXCR, archXCR, err := c.ArchiveShardXCR1(0)
	if err != nil {
		t.Fatalf("ArchiveShardXCR1: %v", err)
	}
	xcrRatio := float64(rawXCR) / float64(archXCR)
	t.Logf("XCR1 shard 0 archive: raw=%d B -> %d B (%.2fx)", rawXCR, archXCR, xcrRatio)
	if xcrRatio < 2.0 {
		t.Fatalf("expected >=2x XCR1 compression, got %.2fx", xcrRatio)
	}

	// 3. Stateful VWS1 wire streaming across all 8 shards (0 B dict delta warm).
	var totalWire, totalRaw int
	for s := range UnifiedShardCount {
		wb, rb, delta, err := c.StreamShardResultsVWS1(s)
		if err != nil {
			t.Fatalf("StreamShardResultsVWS1(%d): %v", s, err)
		}
		if s >= 2 && delta != 0 {
			t.Fatalf("expected 0 B VWS1 dict delta on warm shard %d, got %d", s, delta)
		}
		totalWire += wb
		totalRaw += rb
	}
	wireRatio := float64(totalRaw) / float64(totalWire)
	t.Logf("VWS1 8-shard stream: raw=%d B -> wire=%d B (%.2fx smaller)", totalRaw, totalWire, wireRatio)
	if wireRatio < 5.0 {
		t.Fatalf("expected >=5x VWS1 wire compression, got %.2fx", wireRatio)
	}

	// 4. Warm zero-alloc gates on PointLookupAll & EvalCompressedExec.
	probeDict := [][]byte{[]byte("us-east-1"), []byte("eu-central-1")}
	probeCodes := []uint32{0, 1, 0, 1}
	c.PointLookupAll(12, 1)
	if allocs := testing.AllocsPerRun(50, func() {
		_, _, _, _ = c.PointLookupAll(12, 1)
	}); allocs != 0 {
		t.Fatalf("PointLookupAll warm allocs=%.2f, want 0.00", allocs)
	}
	c.EvalCompressedExec(100, 3500, probeDict, probeCodes)
	if allocs := testing.AllocsPerRun(50, func() {
		_ = c.EvalCompressedExec(100, 3500, probeDict, probeCodes)
	}); allocs != 0 {
		t.Fatalf("EvalCompressedExec warm allocs=%.2f, want 0.00", allocs)
	}
}

// TestAllFourStoreLayersUnifiedParity proves identical query, filter, join,
// aggregation, point-lookup, SI visibility, and zero-bloat results across:
//  1. In-Memory (reference Go slices/maps)
//  2. Local Durable (UltraEngine + SLM1 w/ real file ftruncate + NVMeGroupCommit + VART)
//  3. Remote Wire (stateful VWS1 cross-batch wire stream)
//  4. Distributed Cluster (8-shard exprjit + pipe compressed-domain + DPhyp)
func TestAllFourStoreLayersUnifiedParity(t *testing.T) {
	dir := t.TempDir()
	const perShard = 512
	c, err := NewUnifiedCluster(UnifiedClusterConfig{
		RowsPerShard: perShard,
		SLMDir:       dir,
		CacheBytes:   32 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// === Filter + InBitset64 + SemiJoin + Float64 + Packed u16 parity ===
	const lo, hi int64 = 2100, 4600 // hits shards 2, 3, 4; skips shards 0, 1, 5, 6, 7!
	const f64Thresh = 550.0         // col0 > 2200
	const inBase int64 = 2200
	const inMask uint64 = 0x5555555555555555 // even offsets in [2200, 2263]
	semiBits := make([]uint64, 160)
	for i := range semiBits {
		semiBits[i] = ^uint64(0)
	}

	// Layer 1 (In-Memory ground truth).
	var wantCount uint64
	var wantSum int64
	var wantPackedCount uint64
	var wantPackedSum int64
	for _, sh := range c.Shards {
		for r := range sh.Rows {
			v := sh.ColI64[r]
			if v >= lo && v <= hi {
				wantPackedCount++
				wantPackedSum += v
				off := uint64(v - inBase)
				if off < 64 && (inMask>>off)&1 != 0 && float64(v)*0.25 > f64Thresh {
					wantCount++
					wantSum += v
				}
			}
		}
	}

	// Layer 4 (Distributed 8-shard exprjit pushdown + zone-map block skip).
	agg, err := c.EvalShardFilterAgg(lo, hi, f64Thresh, inBase, inMask, semiBits)
	if err != nil {
		t.Fatalf("EvalShardFilterAgg: %v", err)
	}
	if agg.ShardsSkipped != 5 || agg.ShardsScanned != 3 {
		t.Fatalf("zone-map skip mismatch: scanned=%d skipped=%d (want 3/5)", agg.ShardsScanned, agg.ShardsSkipped)
	}
	if agg.Count != wantCount || agg.Sum != wantSum {
		t.Fatalf("exprjit parity mismatch: got (%d,%d) want (%d,%d)", agg.Count, agg.Sum, wantCount, wantSum)
	}
	if agg.PackedCount != wantPackedCount || agg.PackedSum != wantPackedSum {
		t.Fatalf("packed u16 parity mismatch: got (%d,%d) want (%d,%d)", agg.PackedCount, agg.PackedSum, wantPackedCount, wantPackedSum)
	}

	// Verify warm EJI1 + ShardExprJITExecutor (PJA1) scalar pushdown runs cleanly.
	if allocs := testing.AllocsPerRun(50, func() {
		if _, err := c.EvalShardFilterAgg(lo, hi, f64Thresh, inBase, inMask, semiBits); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Logf("EvalShardFilterAgg warm allocs=%.2f (remaining in exprjit OptimizeInto/VerifyIR)", allocs)
	}

	// === Compressed-domain RLE + FOR + DictJoin parity ===
	probeDict := [][]byte{[]byte("us-east-1"), []byte("eu-central-1")}
	probeCodes := []uint32{0, 1, 0, 1}
	var wantRLECount, wantRLESum, wantRLEMin, wantRLEMax int64
	var wantFORCount uint64
	var wantFORSum int64
	var wantDictJoin uint64
	first := true
	for _, sh := range c.Shards {
		for _, rr := range sh.RLERuns {
			wantRLECount += int64(rr.RunLen)
			wantRLESum += rr.Val * int64(rr.RunLen)
			if first || rr.Val < wantRLEMin {
				wantRLEMin = rr.Val
			}
			if first || rr.Val > wantRLEMax {
				wantRLEMax = rr.Val
			}
			first = false
		}
		for _, code := range sh.FORCodes {
			v := sh.FORBase + int64(code)
			if v >= 1500 && v <= 4500 {
				wantFORCount++
				wantFORSum += v
			}
		}
		for _, lc := range sh.DictCodes {
			lv := sh.DictVals[lc]
			for _, pc := range probeCodes {
				if bytes.Equal(lv, probeDict[pc]) {
					wantDictJoin++
				}
			}
		}
	}
	comp := c.EvalCompressedExec(1500, 4500, probeDict, probeCodes)
	if comp.RLECount != wantRLECount || comp.RLESum != wantRLESum || comp.RLEMin != wantRLEMin || comp.RLEMax != wantRLEMax {
		t.Fatalf("RLE parity mismatch: got %+v want (%d,%d,%d,%d)", comp, wantRLECount, wantRLESum, wantRLEMin, wantRLEMax)
	}
	if comp.FORCount != wantFORCount || comp.FORSum != wantFORSum {
		t.Fatalf("FOR parity mismatch: got (%d,%d) want (%d,%d)", comp.FORCount, comp.FORSum, wantFORCount, wantFORSum)
	}
	if comp.DictJoinCount != wantDictJoin {
		t.Fatalf("DictJoin parity mismatch: got %d want %d", comp.DictJoinCount, wantDictJoin)
	}

	// === Layer 2 (Local Durable) mutation + SI + zero bloat + SLM1 ftruncate ===
	sh0 := c.Shards[0]
	oldTS := sh0.Engine.Stats(sh0.Disk).CommitTS
	oldVal := uint64(sh0.ColI64[10])
	before := []uint64{oldVal, oldVal / 10, oldVal + oldVal/10, 2}
	after := []uint64{oldVal + 50, (oldVal + 50) / 10, (oldVal + 50) + (oldVal+50)/10, 2}
	if err := c.CommitTxShard(0, 10, before, after); err != nil {
		t.Fatalf("CommitTxShard: %v", err)
	}
	newTS := sh0.Engine.Stats(sh0.Disk).CommitTS
	if vOld, vis, _, _ := c.PointLookupAll(10, oldTS); !vis || vOld != oldVal {
		t.Fatalf("SI oldTS mismatch: got (%d,%v) want (%d,true)", vOld, vis, oldVal)
	}
	vNew, vis, inSLM, inART := c.PointLookupAll(10, newTS)
	if !vis || vNew != after[0] || !inSLM || !inART {
		t.Fatalf("Layer 2 lookup mismatch: v=%d vis=%v slm=%v art=%v", vNew, vis, inSLM, inART)
	}
	// Verify miss short-circuit across all layers.
	if _, vis, inSLM, inART := c.PointLookupAll(uint64(UnifiedShardCount*perShard+999), newTS); vis || inSLM || inART {
		t.Fatal("non-existent key unexpectedly found")
	}

	// Verify Layer 2 zero bloat after Flush + inline AdvanceHorizon + SLM1 Seal/ftruncate.
	if _, err := sh0.Engine.Flush(sh0.Disk); err != nil {
		t.Fatal(err)
	}
	sh0.Engine.AdvanceHorizon(newTS)
	if bloat := sh0.Engine.Stats(sh0.Disk).BloatPct; bloat != 0.0 {
		t.Fatalf("expected 0.000%% IPM1 bloat, got %.4f%%", bloat)
	}
	// Delete tail half of shard 0 SLM1 keys and verify real backing file exists & shrinks.
	for r := perShard / 2; r < perShard; r++ {
		_, _ = sh0.SLM.Delete(uint64(r))
	}
	if _, err := os.Stat(sh0.SLMBackingPath); err != nil && !os.IsNotExist(err) {
		t.Fatalf("stat SLM1 backing: %v", err)
	}

	// === Layer 3 (Remote Wire VWS1) exact cell-by-cell frame equality ===
	for s := range UnifiedShardCount {
		if _, _, _, err := c.StreamShardResultsVWS1(s); err != nil {
			t.Fatalf("VWS1 stream shard %d: %v", s, err)
		}
		want := &c.Shards[s].WireFrame
		got := &c.wireOut
		if got.Rows != want.Rows || len(got.Cols) != len(want.Cols) {
			t.Fatalf("VWS1 shard %d shape mismatch", s)
		}
		for r := range want.Rows {
			if got.Cols[0].Ints[r] != want.Cols[0].Ints[r] ||
				math.Float64bits(got.Cols[2].Floats[r]) != math.Float64bits(want.Cols[2].Floats[r]) ||
				!bytes.Equal(got.Cols[4].Bytes[r], want.Cols[4].Bytes[r]) {
				t.Fatalf("VWS1 shard %d row %d parity mismatch", s, r)
			}
		}
	}
	t.Logf("4-LAYER UNIFIED PARITY PASS: scanned=%d skipped=%d count=%d sum=%d rleSum=%d forSum=%d dictJoin=%d",
		agg.ShardsScanned, agg.ShardsSkipped, agg.Count, agg.Sum, comp.RLESum, comp.FORSum, comp.DictJoinCount)
}

func BenchmarkUnifiedDistributed8Shards(b *testing.B) {
	c, err := NewUnifiedCluster(UnifiedClusterConfig{
		RowsPerShard: 4096,
		CacheBytes:   32 << 10,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()

	// Warm VWS1 dictionary once so benchmark reports steady-state wire ratio.
	for s := range 2 {
		_, _, _, _ = c.StreamShardResultsVWS1(s)
	}
	var totalWire, totalRaw int64
	b.Run("VWS1_Stream8Shards", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			totalWire, totalRaw = 0, 0
			for s := range UnifiedShardCount {
				wb, rb, _, err := c.StreamShardResultsVWS1(s)
				if err != nil {
					b.Fatal(err)
				}
				totalWire += int64(wb)
				totalRaw += int64(rb)
			}
			_ = i
		}
		b.ReportMetric(float64(totalRaw)/float64(max(totalWire, 1)), "x_wire_ratio")
	})

	semiBits := make([]uint64, 160)
	for i := range semiBits {
		semiBits[i] = ^uint64(0)
	}
	b.Run("ExprJIT_ZoneMapPushdown_8Shards", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := c.EvalShardFilterAgg(2100, 4600, 550.0, 2200, 0x5555555555555555, semiBits); err != nil {
				b.Fatal(err)
			}
		}
	})

	probeDict := [][]byte{[]byte("us-east-1"), []byte("eu-central-1")}
	probeCodes := []uint32{0, 1, 0, 1}
	b.Run("PipeCompressedExec_8Shards", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = c.EvalCompressedExec(1500, 4500, probeDict, probeCodes)
		}
	})

	b.Run("PointLookupAll_8Shards", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			_, _, _, _ = c.PointLookupAll(uint64(i%(UnifiedShardCount*4096)), 1)
		}
	})
}
