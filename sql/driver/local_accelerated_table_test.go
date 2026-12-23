package driver

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/pipe"
	"github.com/thesyncim/vibedb/internal/sim"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func openTestLocalTable(t *testing.T) *LocalAcceleratedTable {
	t.Helper()
	path := filepath.Join(t.TempDir(), "local.vdb")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := OpenLocalAcceleratedTable(f, LocalTableConfig{
		NumLeaves:      32,
		LeafSpan:       32,
		DurableOptions: durable.Options{},
	})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })
	return tbl
}

func TestLocalAcceleratedTableEndToEndParity(t *testing.T) {
	tbl := openTestLocalTable(t)

	const total = 512
	type refRow struct {
		metric int64
		text   string
	}
	ref := make(map[uint64]refRow, total)

	// Insert initial dataset.
	for i := range total {
		id := uint64(i)
		metric := int64((i * 17) % 1000)
		txt := fmt.Sprintf("tenant-%02d path=/api/v1/item-%04d", i%8, i)
		if i%23 == 0 {
			txt = fmt.Sprintf("needle-hit-%03d alpha-beta", i)
		}
		if err := tbl.Put(id, metric, []byte(txt)); err != nil {
			t.Fatalf("Put(%d): %v", id, err)
		}
		ref[id] = refRow{metric: metric, text: txt}
	}

	// Build trigram index synchronously and verify Maintain retires debt.
	if err := tbl.BuildTrigram(); err != nil {
		t.Fatal(err)
	}

	// Apply live Updates and Deletes (testing inline VAC1 + TRG1 delta parity!).
	for id := uint64(0); id < total; id += 11 {
		newM := int64(500 + (id % 250))
		newT := fmt.Sprintf("updated-needle-hit-%03d", id)
		if err := tbl.Put(id, newM, []byte(newT)); err != nil {
			t.Fatalf("Update(%d): %v", id, err)
		}
		ref[id] = refRow{metric: newM, text: newT}
	}
	for id := uint64(5); id < total; id += 19 {
		ok, err := tbl.Delete(id)
		if err != nil || !ok {
			t.Fatalf("Delete(%d): ok=%v err=%v", id, ok, err)
		}
		delete(ref, id)
	}
	// Extra new row after last BuildTrigram.
	if err := tbl.Put(999, 777, []byte("brand-new-needle-hit-999")); err != nil {
		t.Fatal(err)
	}
	ref[999] = refRow{metric: 777, text: "brand-new-needle-hit-999"}

	// 1) Primary durable point reads match reference map.
	var textBuf []byte
	for id := uint64(0); id < total; id += 7 {
		m, txt, ok, err := tbl.Get(id, textBuf[:0])
		if err != nil {
			t.Fatalf("Get(%d): %v", id, err)
		}
		r, wantOK := ref[id]
		if ok != wantOK || (ok && (m != r.metric || string(txt) != r.text)) {
			t.Fatalf("Get(%d): got (%d,%q,%v) want (%+v,%v)", id, m, txt, ok, r, wantOK)
		}
	}

	// 2) VAC1 RangeCube parity across aligned, unaligned, and single-leaf intervals.
	ranges := [][2]uint64{
		{0, 1023},
		{32, 159},
		{17, 290},
		{64, 64},
		{900, 1023},
	}
	for _, rg := range ranges {
		got, err := tbl.RangeCube(rg[0], rg[1])
		if err != nil {
			t.Fatalf("RangeCube(%v): %v", rg, err)
		}
		var wantCnt uint64
		var wantSum int64
		wantMin, wantMax := int64(math.MaxInt64), int64(math.MinInt64)
		for id, r := range ref {
			if id >= rg[0] && id <= rg[1] {
				wantCnt++
				wantSum += r.metric
				if r.metric < wantMin {
					wantMin = r.metric
				}
				if r.metric > wantMax {
					wantMax = r.metric
				}
			}
		}
		if got.Count != wantCnt || int64(got.Sum.Lo) != wantSum {
			t.Fatalf("RangeCube(%v): got cnt=%d sum=%d want cnt=%d sum=%d", rg, got.Count, int64(got.Sum.Lo), wantCnt, wantSum)
		}
		if wantCnt > 0 && (got.Min != wantMin || got.Max != wantMax) {
			t.Fatalf("RangeCube(%v): got min=%d max=%d want min=%d max=%d", rg, got.Min, got.Max, wantMin, wantMax)
		}
	}

	// 3) TRG1 LikeTrigram exact parity (before AND after Maintain rebuild).
	needle := []byte("needle-hit")
	var wantHits []uint64
	for id, r := range ref {
		if bytes.Contains([]byte(r.text), needle) {
			wantHits = append(wantHits, id)
		}
	}
	slices.Sort(wantHits)

	gotPre, err := tbl.LikeTrigram(needle, nil)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(gotPre)
	if !slices.Equal(gotPre, wantHits) {
		t.Fatalf("LikeTrigram(pre-Maintain): got %v want %v", gotPre, wantHits)
	}

	// 4) Maintain(budget) retires debt, rebuilds TRG1, and refreshes CTR1 snapshot.
	if tbl.LedgerStats().ActiveDebtBytes == 0 {
		t.Fatal("expected non-zero active ledger debt before Maintain")
	}
	maint := tbl.Maintain(1 << 20)
	if maint.RetiredBytes == 0 {
		t.Fatal("expected Maintain to retire ledger debt")
	}
	if tbl.LedgerStats().ActiveDebtBytes != 0 {
		t.Fatalf("expected 0 active debt after large Maintain, got %d", tbl.LedgerStats().ActiveDebtBytes)
	}
	gotPost, err := tbl.LikeTrigram(needle, nil)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(gotPost)
	if !slices.Equal(gotPost, wantHits) {
		t.Fatalf("LikeTrigram(post-Maintain): got %v want %v", gotPost, wantHits)
	}

	// 5) Verify CTR1 snapshot created by Maintain opens cleanly and matches row count.
	arch := tbl.LastArchive()
	if len(arch) == 0 {
		t.Fatal("expected non-empty CTR1 archive after Maintain")
	}
	tf, err := codec.OpenTree(arch)
	if err != nil {
		t.Fatalf("OpenTree: %v", err)
	}
	if tf.RowCount() != len(ref) {
		t.Fatalf("CTR1 row count: got %d want %d", tf.RowCount(), len(ref))
	}

	// 6) Verify exprjit native (or fallback) predicate+agg pushdown exact parity.
	const loM, hiM int64 = 200, 700
	jitRes, usedNative, err := tbl.JITAgg(loM, hiM)
	if err != nil {
		t.Fatalf("JITAgg: %v", err)
	}
	var wCnt uint64
	var wSum int64
	wMin, wMax := int64(math.MaxInt64), int64(math.MinInt64)
	for _, r := range ref {
		if r.metric >= loM && r.metric <= hiM {
			wCnt++
			wSum += r.metric
			if r.metric < wMin {
				wMin = r.metric
			}
			if r.metric > wMax {
				wMax = r.metric
			}
		}
	}
	if jitRes.Count != wCnt || jitRes.Sum != wSum || jitRes.Min != wMin || jitRes.Max != wMax {
		t.Fatalf("JITAgg(native=%v): got %+v want cnt=%d sum=%d min=%d max=%d", usedNative, jitRes, wCnt, wSum, wMin, wMax)
	}
	t.Logf("LocalAcceleratedTable verified: rows=%d trigram_hits=%d ctr1=%d B jit_native=%v", len(ref), len(wantHits), len(arch), usedNative)

	// 7) Zero-alloc warm query gates (RangeCube, JITAgg, LikeTrigram).
	if a := testing.AllocsPerRun(50, func() {
		if _, err := tbl.RangeCube(32, 255); err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("RangeCube warm allocs: got %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		if _, _, err := tbl.JITAgg(loM, hiM); err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("JITAgg warm allocs: got %.2f, want 0", a)
	}
	likeBuf := make([]uint64, 0, 64)
	likeBuf, err = tbl.LikeTrigram(needle, likeBuf)
	if err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(50, func() {
		var e error
		likeBuf, e = tbl.LikeTrigram(needle, likeBuf[:0])
		if e != nil {
			panic(e)
		}
	}); a != 0 {
		t.Fatalf("LikeTrigram warm allocs: got %.2f, want 0", a)
	}
}

func TestLocalAcceleratedTableAllEnginesWired(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "all.vdb")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	slmPath := filepath.Join(dir, "all.slm")
	tbl, err := OpenLocalAcceleratedTable(f, LocalTableConfig{
		NumLeaves:      32,
		LeafSpan:       32,
		SLMBackingPath: slmPath,
	})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	const rows = 256
	for i := range rows {
		txt := fmt.Sprintf("region-%02d", i%8)
		if err := tbl.Put(uint64(i), int64(100+i*3), []byte(txt)); err != nil {
			t.Fatal(err)
		}
	}
	for id := uint64(0); id < rows; id += 4 {
		if _, err := tbl.Delete(id); err != nil {
			t.Fatal(err)
		}
	}

	// 1. VART SWAR Adaptive Radix Tree SeekGE + RangeScan.
	gotID, gotM, ok := tbl.SeekGEART(20)
	if !ok || gotID != 21 || gotM != 100+21*3 {
		t.Fatalf("SeekGEART(20) got (%d,%d,%v) want (21,163,true)", gotID, gotM, ok)
	}
	var scanCnt int
	tbl.RangeScanART(10, 30, func(id uint64, _ int64) bool {
		if id%4 == 0 {
			t.Fatalf("deleted id %d visible in ART", id)
		}
		scanCnt++
		return true
	})
	if scanCnt == 0 {
		t.Fatal("expected non-empty ART range scan")
	}

	// 2. SLM1 zero-bloat slotted extent store + Seal().
	if err := tbl.SLMSeal(); err != nil {
		t.Fatal(err)
	}
	sst := tbl.SLMStats()
	if sst.LiveRows != rows*3/4 {
		t.Fatalf("SLM1 LiveRows=%d want %d", sst.LiveRows, rows*3/4)
	}
	if sst.BloatPct != 0 {
		t.Fatalf("SLM1 BloatPct=%.3f%% want 0.000%%", sst.BloatPct)
	}
	if v, ok := tbl.SLMGet(21); !ok || v != 100+21*3 {
		t.Fatalf("SLMGet(21) got (%d,%v)", v, ok)
	}

	// 3. XCR1 FD-quotient columnar archival round-trip + 0 allocs warm.
	var xcrBuf []byte
	xcrBuf, err = tbl.ArchiveXCR1(xcrBuf)
	if err != nil {
		t.Fatal(err)
	}
	var dec codec.XCR1Decoded
	var xcrSc codec.XCR1Scratch
	if err := codec.DecodeXCR1Into(&dec, xcrBuf, &xcrSc); err != nil {
		t.Fatal(err)
	}
	if dec.Rows != rows*3/4 || dec.Cols != 3 {
		t.Fatalf("XCR1 shape got (%d,%d)", dec.Rows, dec.Cols)
	}

	// 4. UltraEngine unified snapshot (WEL1+CWL1+IPM1+MBS1+MVB1+CPC1+BFF1+FRL1).
	disk := sim.NewDisk(64 << 20)
	ultra, err := tbl.BuildUltraSnapshot(disk)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ultra.Flush(disk); err != nil {
		t.Fatal(err)
	}
	ust := ultra.Stats(disk)
	if ust.BloatPct != 0 || ust.Rows != rows*3/4 {
		t.Fatalf("UltraEngine stats=%+v", ust)
	}

	// 5. Compressed-domain pipe ops (RLE, DictJoin, FORRange).
	runs := []pipe.RLEGroupRun{
		{GroupCode: 0, Val: 10, RunLen: 5},
		{GroupCode: 1, Val: 20, RunLen: 3},
		{GroupCode: 0, Val: 10, RunLen: 2},
	}
	aggs := tbl.RLEGroupSumCountMinMax(runs)
	if len(aggs) != 2 || aggs[0].Sum != 70 || aggs[1].Sum != 60 {
		t.Fatalf("RLE aggs=%+v", aggs)
	}
	lDict := [][]byte{[]byte("a"), []byte("b")}
	rDict := [][]byte{[]byte("b"), []byte("c")}
	lCodes := []uint32{0, 1, 1}
	rCodes := []uint32{0, 0, 1}
	jc := tbl.DictJoinCount(lDict, lCodes, rDict, rCodes)
	if jc != 4 {
		t.Fatalf("DictJoinCount=%d want 4", jc)
	}
	forCodes := []uint16{1, 2, 5, 10}
	fr := tbl.FORRangeSumCountU16(forCodes, 100, 102, 105)
	if fr.Count != 2 || fr.Sum != 207 {
		t.Fatalf("FORRange=%+v want (2,207)", fr)
	}

	// 6. DPhyp hypergraph CBO join optimization.
	g := &query.HyperGraph{
		Relations: []query.HyperRelation{
			{Name: "accounts", Rows: 1000, Width: 32},
			{Name: "orders", Rows: 10000, Width: 48},
		},
		Edges: []query.HyperEdge{
			{LeftMask: 1, RightMask: 2, LeftRel: 0, RightRel: 1, Selectivity: 0.01, EquiJoin: true},
		},
	}
	if _, err := tbl.OptimizeJoinGraph(g); err != nil {
		t.Fatalf("OptimizeJoinGraph: %v", err)
	}

	// 7. Warm zero-alloc gates for all newly wired paths.
	if a := testing.AllocsPerRun(50, func() {
		_, _, _ = tbl.SeekGEART(20)
	}); a != 0 {
		t.Fatalf("SeekGEART allocs=%.2f want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		var e error
		xcrBuf, e = tbl.ArchiveXCR1(xcrBuf[:0])
		if e != nil {
			panic(e)
		}
	}); a != 0 {
		t.Fatalf("ArchiveXCR1 allocs=%.2f want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		_ = tbl.RLEGroupSumCountMinMax(runs)
	}); a != 0 {
		t.Fatalf("RLEGroupSumCountMinMax allocs=%.2f want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		_ = tbl.DictJoinCount(lDict, lCodes, rDict, rCodes)
	}); a != 0 {
		t.Fatalf("DictJoinCount allocs=%.2f want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		_ = tbl.FORRangeSumCountU16(forCodes, 100, 102, 105)
	}); a != 0 {
		t.Fatalf("FORRangeSumCountU16 allocs=%.2f want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		if _, err := tbl.OptimizeJoinGraph(g); err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("OptimizeJoinGraph allocs=%.2f want 0", a)
	}
}
