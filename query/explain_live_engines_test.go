package query

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

type stubRawColumnSink struct {
	rows int
}

func (s *stubRawColumnSink) AppendBlocks(int, []storeio.ColumnBlock, []int) error { return nil }
func (s *stubRawColumnSink) AppendSpellings([][]byte, []int) error                { return nil }
func (s *stubRawColumnSink) SplitShapes() bool                                    { return false }
func (s *stubRawColumnSink) TryStreamRaw(
	*durable.Snapshot, *durable.ProjectionFilter, []byte, []byte, bool, int, int, *CancelFlag,
) (int, bool, error) {
	return s.rows, true, nil
}

func TestLiveExplainEngineHooksAndIsolation(t *testing.T) {
	// 1. Multi-DB isolation + close-cleanliness for instance-owned BSI registry.
	tblA, snapA, _ := buildFileBSITestTable(t, 12288)
	bundleA, err := BuildFileBSIBundle(snapA, []string{"/price"}, []string{"/country", "/plan", "/endpoint"}, 128)
	if err != nil {
		t.Fatal(err)
	}
	tblB, snapB, _ := buildFileBSITestTable(t, 12288)
	bundleB, err := BuildFileBSIBundle(snapB, []string{"/price"}, []string{"/country", "/plan", "/endpoint"}, 128)
	if err != nil {
		t.Fatal(err)
	}
	AttachFileBSI(snapA, bundleA)
	AttachFileBSI(snapB, bundleB)
	if lookupFileBSI(snapA) != bundleA || lookupFileBSI(snapB) != bundleB {
		t.Fatal("expected independent per-Table BSI bundles")
	}
	DetachFileBSI(snapA)
	if lookupFileBSI(snapA) != nil || lookupFileBSI(snapB) != bundleB {
		t.Fatal("detaching table A leaked to table B")
	}
	AttachFileBSI(snapA, bundleA)

	// 2. BSI1 (scalar agg + TopK) and VBD1 (GROUP BY) live EXPLAIN hooks.
	var es ExplainEngineStats
	var e Exec
	e.Options.EngineStats = &es

	qAgg := Select(Count(), Sum("price")).Where(And(Cmp("country", Eq, "US"), Cmp("price", Ge, 1000)))
	es.Reset()
	if err := qAgg.RunInto(&e, FromFile(snapA)); err != nil {
		t.Fatal(err)
	}
	if es.Engine != ExplainEngineBSI1 {
		t.Fatalf("scalar agg engine=%v, want BSI1", es.Engine)
	}
	// Warm zero-alloc gate with live EngineStats enabled.
	if a := alloctest.PerRun(50, func() {
		es.Reset()
		if err := qAgg.RunInto(&e, FromFile(snapA)); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("live ExplainEngineStats BSI1 allocated %.2f allocs/run, want 0", a)
	}

	qGrp := Select(Path("country"), Count(), Sum("price")).GroupBy("country").OrderBy("country", Asc)
	es.Reset()
	if err := qGrp.RunInto(&e, FromFile(snapA)); err != nil {
		t.Fatal(err)
	}
	if es.Engine != ExplainEngineVBD1 {
		t.Fatalf("groupby engine=%v, want VBD1", es.Engine)
	}

	qTopK := Select(Path("price")).OrderBy("price", DescNullsLast).Limit(10)
	es.Reset()
	if err := qTopK.RunInto(&e, FromFile(snapA)); err != nil {
		t.Fatal(err)
	}
	if es.Engine != ExplainEngineBSI1 {
		t.Fatalf("topk engine=%v, want BSI1", es.Engine)
	}

	// 3. VCC1 pure-FD live EXPLAIN hook.
	_, snapVCC, sbVCC := buildFileBSIVCC1TestTable(t, 8192)
	bundleVCC := FileBSIBundleFromSidecar(sbVCC)
	AttachFileBSI(snapVCC, bundleVCC)
	qVCC := Select(Count(), Sum("price")).Where(And(Cmp("service", Eq, "core"), Cmp("price", Ge, 1000)))
	es.Reset()
	if err := qVCC.RunInto(&e, FromFile(snapVCC)); err != nil {
		t.Fatal(err)
	}
	if es.Engine != ExplainEngineVCC1 {
		t.Fatalf("vcc1 engine=%v, want VCC1", es.Engine)
	}

	// 4. LateMat live EXPLAIN hook on clean zero-NULL table without BSI attached.
	dir := t.TempDir()
	lf, err := os.Create(filepath.Join(dir, "latemat.vjc"))
	if err != nil {
		t.Fatal(err)
	}
	defer lf.Close()
	ltbl, err := durable.Create(lf, durable.Options{ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer ltbl.Close()
	if err := ltbl.Update(func(b *durable.WriteBatch) error {
		for i := range 256 {
			if err := b.Put(fmt.Appendf(nil, "k%04d", i), fmt.Appendf(nil, `{"id":%d,"amount":%d,"country":"US"}`, i, i+1)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	lsnap, err := ltbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer lsnap.Close()
	es.Reset()
	if err := Select(Count(), Sum("amount")).Where(Cmp("country", Eq, "US")).RunInto(&e, FromFile(lsnap)); err != nil {
		t.Fatal(err)
	}
	if es.Engine != ExplainEngineLateMat {
		t.Fatalf("latemat engine=%v, want LateMat", es.Engine)
	}

	// 5. DirectPoint live EXPLAIN hook.
	dpStmt, err := PrepareStatement("SELECT id, amount FROM orders WHERE id = ?")
	if err != nil {
		t.Fatal(err)
	}
	defer dpStmt.Release()
	es.Reset()
	if _, handled, err := dpStmt.RunDirectPointRaw(&e, []byte(`{"id":7,"amount":99}`), []any{int64(7)}, FromFile(lsnap)); err != nil || !handled {
		t.Fatalf("DirectPoint handled=%v err=%v", handled, err)
	}
	if es.Engine != ExplainEngineDirectPoint {
		t.Fatalf("direct point engine=%v, want DirectPoint", es.Engine)
	}

	// 6. CWPT live EXPLAIN hook via StreamColumns + RawColumnSink.
	cwptStmt, err := PrepareStatement("SELECT id, amount FROM orders")
	if err != nil {
		t.Fatal(err)
	}
	defer cwptStmt.Release()
	es.Reset()
	sink := &stubRawColumnSink{rows: 256}
	if ok, err := cwptStmt.StreamColumns(&e, FromFile(lsnap), nil, sink); err != nil || !ok {
		t.Fatalf("CWPT StreamColumns ok=%v err=%v", ok, err)
	}
	if es.Engine != ExplainEngineCWPT || es.WireCodec != ExplainWireCWPT {
		t.Fatalf("cwpt engine=%v wire=%v, want CWPT/CWPT", es.Engine, es.WireCodec)
	}

	// 7. Close table A clears A's instance-owned BSI slot without affecting B.
	snapA.Close()
	if err := tblA.Close(); err != nil {
		t.Fatal(err)
	}
	if tblA.AttachedBSI() != nil || lookupFileBSI(snapB) != bundleB {
		t.Fatal("closing table A did not isolate cleanly from table B")
	}
	_ = tblB
}
