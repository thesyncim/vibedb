package query

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb-ext/alloctest"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
)

func columnarScratchCases(t testing.TB, run func(string, func())) {
	t.Helper()
	_, snap, _ := buildMultiStripeFORALPTable(t, 256, 256, false)
	var sc CompressedExecScratch
	defer sc.Release()
	var preds [32]CompressedPredicate
	for i := range preds {
		preds[i] = CompressedPredicate{Kind: PredIsNotNull, Col: i % 3}
	}
	run("Scan32Predicates", func() {
		stats, err := ScanCompressedFiltered(snap, preds[:], nil, &sc, nil)
		if err != nil || stats.RowsMatched != 256 {
			t.Fatalf("scan rows=%d err=%v", stats.RowsMatched, err)
		}
	})
	tree, err := sqlast.Parse("SELECT * FROM metrics WHERE service IN ('one','two') AND status IN (1,2,3) AND (service='four' OR service='five') AND (status=6 OR status=7)")
	if err != nil {
		t.Fatal(err)
	}
	schema := &ColumnarSchema{Columns: []string{"service", "status"}, Types: []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeInt64}}
	var ms tbMergeScratch
	run("INAndOR", func() {
		defer ms.releaseInputs()
		var unhandled, alwaysFalse bool
		ms.preds, unhandled, alwaysFalse = ms.extractASTCompressedPreds(tree.Where, schema, nil)
		if unhandled || alwaysFalse || len(ms.preds) != 4 || string(ms.preds[0].BytesIn[0]) != "one" || ms.preds[1].I64In[0] != 1 || string(ms.preds[2].BytesIn[1]) != "five" || ms.preds[3].I64In[1] != 7 {
			t.Fatalf("wrong predicates %+v", ms.preds)
		}
	})
	stmt, err := PrepareStatement("SELECT id, COUNT(*) FROM metrics GROUP BY id ORDER BY id DESC")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	var e Exec
	defer e.Release()
	e.Result.beginResultBudget(DefaultResultRows, DefaultResultBytes)
	res := exprjit.RadixGroupAggResult{Keys: make([]int64, 1024), Counts: make([]uint64, 1024)}
	for i := range res.Keys {
		res.Keys[i] = int64(i)
		res.Counts[i] = uint64(i + 1)
	}
	run("Order1024Groups", func() {
		if err := p.emitColumnarRadixGroups(&e, res, columnarDenseInt64GroupSpec{orderByGroup: true, orderDesc: true}); err != nil {
			t.Fatal(err)
		}
		if got, _ := e.Result.Columns[1].Cells[0].Int64(); got != 1024 {
			t.Fatalf("got count %d", got)
		}
	})
}

func BenchmarkColumnarScratch(b *testing.B) {
	columnarScratchCases(b, func(name string, fn func()) {
		b.Run(name, func(b *testing.B) {
			fn()
			b.ReportAllocs()
			for b.Loop() {
				fn()
			}
		})
	})
}

func TestColumnarScratchZeroAlloc(t *testing.T) {
	columnarScratchCases(t, func(name string, fn func()) {
		// Count a whole batch so a single intermittent allocation is visible.
		if a := alloctest.PerRun(1, func() {
			for range 8 {
				fn()
			}
		}); a != 0 {
			t.Fatalf("%s: %.0f allocations across 8 runs", name, a)
		}
	})
}

func TestColumnarScanScratchLifetime(t *testing.T) {
	_, snap, _ := buildMultiStripeFORALPTable(t, 256, 256, false)
	var sc CompressedExecScratch
	defer sc.Release()
	stop := errors.New("stop")
	preds := []CompressedPredicate{{Kind: PredFloat64Range, Col: 5, HasHi: true, HiF64: 1e10, StrictHi: true}}
	for _, fail := range []error{stop, nil} {
		called := false
		_, err := ScanCompressedFiltered(snap, preds, []int{5}, &sc, func(b *columnbatch.Batch, sel []uint32) error {
			called = true
			if len(sc.verified.SourceBytes()) == 0 || len(sel) != b.Rows || cap(sel) != len(sel) {
				t.Fatal("missing or unclipped selection")
			}
			return fail
		})
		if !called || err != fail {
			t.Fatalf("called=%v err=%v", called, err)
		}
		if sc.verified.SourceBytes() != nil || sc.verified.Rows() != 0 || len(sc.residual) != 0 {
			t.Fatal("stripe borrow escaped callback")
		}
	}
	sc.Release()
	if sc.decodeBatch != nil || sc.stripeBuf != nil || sc.chunkSel != nil {
		t.Fatal("scratch still retained after Release")
	}
}

func TestColumnarResizedWorkerLifetime(t *testing.T) {
	var sc fileColumnarScratch
	w := sc.ensureWorkers(3)
	b := w[2].cSc.ensureDecodeBatch()
	sc.ensureWorkers(1)
	w = sc.ensureWorkers(5)
	if w[2].cSc.decodeBatch != b {
		t.Fatal("lost worker batch during resize")
	}
	sc.ensureWorkers(1)
	sc.release()
	if w[2].cSc.decodeBatch != nil {
		t.Fatal("idle worker still owns a batch")
	}
}

func TestColumnarFallbackZeroAlloc(t *testing.T) {
	_, snap, schema := buildMultiStripeFORALPTable(t, 8192, 4096, false)
	stmt, err := PrepareStatement("SELECT COUNT(*), SUM(val16), MIN(alp_a), MAX(alp_b) FROM metrics WHERE k2=2 AND k8>=200")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	var sc fileColumnarScratch
	defer sc.release()
	run := func() {
		if err := decodeReferenceAgg(p, snap, schema, &sc); err != nil {
			t.Fatal(err)
		}
		if len(sc.aggs) != 4 || sc.aggs[0].count == 0 {
			t.Fatal("missing filtered groups")
		}
	}
	if a := alloctest.PerRun(1, func() {
		for range 4 {
			run()
		}
	}); a != 0 {
		t.Fatalf("%.0f allocations across 4 fallback scans", a)
	}
}
