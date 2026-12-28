package query

import (
	"fmt"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestFileDataSkippingLikeExtractionAndSafety(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "query-file-skip-like-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	source := &store.Table{}
	for row := range 32 {
		msg := fmt.Sprintf("svc=worker status=ok req=%04d", row)
		if row == 17 {
			msg = "svc=gateway status=err_504_timeout req=0017"
		}
		if _, err := source.Put(fmt.Appendf(nil, "k-%04d", row), fmt.Appendf(nil, `{"id":%d,"msg":%q}`, row, msg)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := durable.CreateFromPrimary(source, file, durable.Options{
		SkipIndexes: []string{"/id", "/msg"},
		Durability:  durable.DurabilityAsyncVisible,
	}); err != nil {
		t.Fatal(err)
	}
	collection, err := durable.Open(file, durable.Options{Durability: durable.DurabilityAsyncVisible})
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()

	// 1. Conjunctive LIKE + ILIKE + Cmp extracts all three.
	qAnd := Select(Path("id")).Where(And(
		Cmp("id", Ge, 10),
		Like("msg", "%err_504%"),
		ILike("msg", "%TIMEOUT%"),
	))
	pAnd, err := qAnd.compile()
	if err != nil {
		t.Fatal(err)
	}
	var storage [8]durable.DataSkippingPredicate
	preds := appendDataSkippingPredicates(storage[:0], pAnd.where, pAnd.valuePaths)
	if len(preds) != 3 {
		t.Fatalf("got %d predicates, want 3: %+v", len(preds), preds)
	}
	if preds[0].Op != durable.DataSkippingGreaterEqual ||
		preds[1].Op != durable.DataSkippingLike || preds[1].Pattern != "%err_504%" ||
		preds[2].Op != durable.DataSkippingILike || preds[2].Pattern != "%TIMEOUT%" {
		t.Fatalf("unexpected extracted predicates: %+v", preds)
	}

	var filter durable.DataSkippingFilter
	enabled, err := pAnd.fileDataSkippingFilter(snapshot, &filter, storage[:])
	if err != nil || !enabled {
		t.Fatalf("fileDataSkippingFilter = %v, %v; want true, nil", enabled, err)
	}
	if filter.TextConstraintCount() != 2 {
		t.Fatalf("TextConstraintCount = %d, want 2", filter.TextConstraintCount())
	}

	// 2. OR and NOT are ignored wholesale fail-closed.
	for _, tc := range []struct {
		name string
		pred Predicate
	}{
		{"OR", Or(Like("msg", "%err_504%"), Like("msg", "%worker%"))},
		{"NOT", Not(Like("msg", "%err_504%"))},
		{"Match", Match("msg", "timeout")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := Select(Path("id")).Where(tc.pred).compile()
			if err != nil {
				t.Fatal(err)
			}
			got := appendDataSkippingPredicates(storage[:0], p.where, p.valuePaths)
			if len(got) != 0 {
				t.Fatalf("%s extracted %+v, want empty (fail-closed)", tc.name, got)
			}
		})
	}

	// 3. Full SQL execution still returns the exact matching row.
	var exec Exec
	if err := qAnd.RunInto(&exec, FromFile(snapshot)); err != nil {
		t.Fatal(err)
	}
	if exec.Result.RowCount != 1 {
		t.Fatalf("RowCount = %d, want 1", exec.Result.RowCount)
	}
	idVal, ok := exec.Result.Columns[0].Cells[0].Int64()
	if !ok || idVal != 17 {
		t.Fatalf("id = %v (%v), want 17", idVal, ok)
	}

	// 4. LIKE-only query compiles cleanly without activating leafSkipper when no VSK1 is attached,
	//    then prunes accurately when a matching VSK1 is attached.
	pLike, err := Select(Path("id")).Where(ILike("msg", "%MISSING_NEEDLE%")).compile()
	if err != nil {
		t.Fatal(err)
	}
	enabled, err = pLike.fileDataSkippingFilter(snapshot, &filter, storage[:])
	if err != nil || enabled {
		t.Fatalf("LIKE-only without VSK1 = %v, %v; want false, nil", enabled, err)
	}
	if filter.TextConstraintCount() != 1 {
		t.Fatalf("TextConstraintCount = %d, want 1", filter.TextConstraintCount())
	}

	var sc storeio.VSK1TokenScratch
	b, err := storeio.NewVSK1Builder(storeio.VSK1Config{NumCols: 2})
	if err != nil {
		t.Fatal(err)
	}
	_ = b.AddLeaf(storeio.VSK1LeafInput{RowCount: 32, Cols: []storeio.VSK1ColInput{{}, {IsString: true}}})
	if err := b.AddLeafTrigrams(0, 1, [][]byte{[]byte("svc=gateway status=err_504_timeout req=0017")}, &sc); err != nil {
		t.Fatal(err)
	}
	rawVSK1, err := b.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	view, err := storeio.OpenVSK1ZeroCopy(rawVSK1)
	if err != nil {
		t.Fatal(err)
	}
	if !filter.AttachVSK1(view, 0) {
		t.Fatal("expected AttachVSK1 to return true")
	}
	if keep, err := filter.MayContainLeaf(0, nil); err != nil || keep {
		t.Fatalf("expected non-matching leaf skipped: %v, %v", keep, err)
	}
}
