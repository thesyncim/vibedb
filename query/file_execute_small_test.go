package query

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

func TestMaskAggregatePlansAndOverflow(t *testing.T) {
	p := plan{
		singleRow: true,
		columns:   []planColumn{{agg: aggCount, value: -1}, {agg: aggCount, value: 0}, {agg: aggSum, num: 0}},
		where:     &compiledPredicate{kind: predNot, kids: []*compiledPredicate{{kind: predIsNull, col: 0}}},
	}
	vals, nums := []int{2}, []int{3}
	single, ok := p.compileMaskSingleRowAgg(vals, nums, nil)
	if !ok || single.predCount != 1 || single.preds[0].kind != maskAggPredIsNotNull ||
		single.preds[0].col != 2 || single.aggCol[0] != -1 || single.aggCol[1] != 2 || single.aggCol[2] != 3 {
		t.Fatal("single-row mask lost a column or predicate")
	}
	in := &compiledPredicate{kind: predIn, col: 0, lits: []scalar{{kind: kindString, sval: "a"}}}
	p.where = &compiledPredicate{kind: predAnd, kids: []*compiledPredicate{p.where, in}}
	if _, ok := p.compileMaskSingleRowAgg(vals, nums, nil); ok {
		t.Fatal("single-row mask accepted a grouped IN predicate")
	}
	p.singleRow, p.grouped, p.groupCols = false, true, []int{0}
	p.columns = append(p.columns, planColumn{agg: aggNone, value: 0})
	group, ok := p.compileMaskGroupAgg(vals, nums, nil)
	if !ok || group.aggCol[3] != 0 || group.preds[0] != single.preds[0] ||
		group.in.n != 1 || group.in.sets[0].col != 2 || group.in.sets[0].svals[0] != "a" {
		t.Fatal("grouped mask lost a key or predicate")
	}
	var totals maskAggTotals
	if !totals.addInt(2, 0) || !totals.addInt(2, math.MaxInt64) || totals.addInt(2, 1) ||
		totals.counts[2] != 2 || totals.sums[2] != math.MaxInt64 {
		t.Fatal("SUM overflow must decline without counting the overflowing input")
	}
}

func TestFileSmallIndexedPages(t *testing.T) {
	const count = 4096
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	docs := &store.Segment{}
	for i := range count {
		key := fmt.Sprintf("%05d", i)
		// Secondary ordering deliberately disagrees with physical key order.
		raw := fmt.Appendf(nil, `{"id":%q,"score":%d,"active":%t,"text":%q}`, key, (i*7919)%count, i%7 == 0, strings.Repeat("a\"é", i%23))
		if err := builder.Append([]byte(key), raw); err != nil {
			t.Fatal(err)
		}
		if _, err := docs.Append(raw); err != nil {
			t.Fatal(err)
		}
	}
	built, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.CreateTemp(t.TempDir(), "pages")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	opts := durable.Options{Indexes: []store.IndexDefinition{{Name: "score", Paths: []string{"/score"}}}}
	if _, err := durable.CreateFromPrimary(built, f, opts); err != nil {
		t.Fatal(err)
	}
	fs, err := durable.Open(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	snap, err := fs.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	var e Exec
	defer e.Release()
	for _, n := range []int{1, 32, 64, 256} {
		for _, residual := range []bool{false, true} {
			t.Run(fmt.Sprintf("primary/%d/residual=%t", n, residual), func(t *testing.T) {
				pred := And(Cmp("/id", Gt, "00500"), Cmp("/id", Lt, "04000"))
				if residual {
					pred = And(pred, Cmp("/active", Eq, true))
				}
				q := Select(Path("/id"), Path("/text")).Where(pred).OrderBy("/id", Asc).Limit(n)
				want, err := q.Run(FromSegment(docs))
				if err != nil {
					t.Fatal(err)
				}
				span := NewFileRangeSource([]byte("00500"), []byte("04000"), true)
				span.BindPrimaryOrder("/id")
				if !residual {
					span.BindPrimaryPredicate("/id")
				}
				// Multiple batches, including a final partially filled page.
				e.Options = ExecOptions{BatchRows: 11, BatchBytes: 512}
				for range 3 {
					if err := q.RunInto(&e, FromFileRange(snap, &span)); err != nil {
						t.Fatal(err)
					}
					if resultKey(e.Result) != resultKey(want) {
						t.Fatalf("got %s want %s", resultKey(e.Result), resultKey(want))
					}
					if e.Stats.Workers != 1 || !e.Stats.PrimaryRangeBounded {
						t.Fatalf("stats %+v", e.Stats)
					}
					if !residual && e.Stats.RowsScanned != uint64(n) {
						t.Fatalf("overread: %+v", e.Stats)
					}
				}
			})
		}
		t.Run(fmt.Sprintf("secondary/%d", n), func(t *testing.T) {
			q := Select(Path("/id"), Path("/score"), Path("/text")).Where(And(Cmp("/score", Ge, 1000), Cmp("/score", Lt, 1000+n))).OrderBy("/score", Desc).Limit(n)
			want, err := q.Run(FromSegment(docs))
			if err != nil {
				t.Fatal(err)
			}
			for _, bytes := range []int64{1 << 20, 1, 1 << 20} {
				e.Options = ExecOptions{BatchBytes: bytes}
				if err := q.RunInto(&e, FromFile(snap)); err != nil {
					t.Fatal(err)
				}
				if resultKey(e.Result) != resultKey(want) {
					t.Fatalf("got %s want %s", resultKey(e.Result), resultKey(want))
				}
				if !e.Stats.IndexBounded || e.Stats.RowsScanned != uint64(n) {
					t.Fatalf("stats %+v", e.Stats)
				}
			}
		})
	}
	q := Select(Path("/id"), Path("/text")).OrderBy("/id", Asc).Limit(32)
	span := NewFileRangeSource([]byte("00500"), nil, false)
	span.BindPrimaryOrder("/id")
	for _, opts := range []ExecOptions{{ResultRows: 1}, {ResultBytes: 128}} {
		e.Options = opts
		if err := q.RunInto(&e, FromFileRange(snap, &span)); !errors.Is(err, ErrResultBudget) {
			t.Fatalf("budget error: %v", err)
		}
	}
	var flag CancelFlag
	flag.Cancel()
	e.Options = ExecOptions{Cancel: &flag}
	if err := q.RunInto(&e, FromFileRange(snap, &span)); !errors.Is(err, ErrCanceled) {
		t.Fatalf("cancel: %v", err)
	}
	flag.Reset()
	if err := q.RunInto(&e, FromFileRange(snap, &span)); err != nil {
		t.Fatal(err)
	}
	if e.Result.RowCount != 32 {
		t.Fatalf("reuse rows %d", e.Result.RowCount)
	}
	e.Options = ExecOptions{}
	if err := q.RunInto(&e, FromFileRange(snap, &span)); err != nil {
		t.Fatal(err)
	}
	allocs := alloctest.PerRun(100, func() {
		if err := q.RunInto(&e, FromFileRange(snap, &span)); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm page allocations %g", allocs)
	}
	// Materialized variable-width cells outlive the snapshot and its leases.
	want := resultKey(e.Result)
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	if resultKey(e.Result) != want {
		t.Fatal("result lost ownership")
	}
}

func TestValidatedRawPointMatchesSegment(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		q    *Query
	}{
		{
			name: "projection and residual",
			raw:  `{"id":"first","score":7,"active":true,"id":"last"}`,
			q: Select(Path("/id"), Path("/score")).
				Where(And(Cmp("/id", Eq, "last"), Cmp("/active", Eq, true))),
		},
		{
			name: "escaped unrelated key falls back",
			raw:  `{"id":"a","we\\u0069rd":1,"score":9}`,
			q:    Select(Path("/id"), Path("/score")).Where(Cmp("/id", Eq, "a")),
		},
		{
			name: "nested pointer falls back",
			raw:  `{"id":"a","nested":{"score":11}}`,
			q:    Select(Path("/id"), Path("/nested/score")),
		},
		{
			name: "array root preserves pointer semantics",
			raw:  `["a",13]`,
			q:    Select(Path("/0"), Path("/1")),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var docs store.Segment
			if _, err := docs.Append([]byte(test.raw)); err != nil {
				t.Fatal(err)
			}
			want, err := test.q.Run(FromSegment(&docs))
			if err != nil {
				t.Fatal(err)
			}
			var source ValidatedRawSource
			source.Bind([]byte(test.raw))
			var exec Exec
			defer exec.Release()
			if err := test.q.RunInto(&exec, FromValidatedRaw(&source)); err != nil {
				t.Fatal(err)
			}
			if got := resultKey(exec.Result); got != resultKey(want) {
				t.Fatalf("got %s want %s", got, resultKey(want))
			}
			if test.name == "projection and residual" &&
				(cap(exec.file.small.arena.heads) != 0 || cap(exec.file.small.slots[0].rows) != 0) {
				t.Fatal("direct point projection allocated the intermediate row arena")
			}
		})
	}

	raw := []byte(`{"id":"a","score":7,"active":true}`)
	q := Select(Path("/id"), Path("/score")).Where(Cmp("/active", Eq, true))
	var source ValidatedRawSource
	source.Bind(raw)
	var exec Exec
	defer exec.Release()
	if err := q.RunInto(&exec, FromValidatedRaw(&source)); err != nil {
		t.Fatal(err)
	}
	want := resultKey(exec.Result)
	allocs := alloctest.PerRun(200, func() {
		if err := q.RunInto(&exec, FromValidatedRaw(&source)); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm validated raw allocations %g", allocs)
	}
	clear(raw)
	if got := resultKey(exec.Result); got != want {
		t.Fatalf("result retained borrowed bytes: got %s want %s", got, want)
	}
}

func TestValidatedRawSingleRowLimitsCancellationAndFallbackReuse(t *testing.T) {
	raw := []byte(`{"id":"a","score":7,"text":"a\"é","nullable":null}`)
	var docs store.Segment
	if _, err := docs.Append(raw); err != nil {
		t.Fatal(err)
	}
	base := Select(Path("/id"), Path("/score"), Path("/text"), Path("/nullable"), Path("/missing")).
		Where(Cmp("/id", Eq, "a"))
	want, err := base.Run(FromSegment(&docs))
	if err != nil {
		t.Fatal(err)
	}
	defer want.Release()
	var source ValidatedRawSource
	source.Bind(raw)
	var exec Exec
	defer exec.Release()

	exec.Options = ExecOptions{ResultRows: 1}
	if err := base.RunInto(&exec, FromValidatedRaw(&source)); err != nil {
		t.Fatal(err)
	}
	if got := resultKey(exec.Result); got != resultKey(want) {
		t.Fatalf("direct result = %s, want %s", got, resultKey(want))
	}
	if exec.file.small.docs.Len() != 0 {
		t.Fatal("supported single row rebuilt a Segment")
	}
	if cap(exec.file.small.arena.heads) != 0 || cap(exec.file.small.slots[0].rows) != 0 {
		t.Fatal("supported single row allocated the intermediate row arena")
	}
	if docs := &exec.file.small.slots[0].docs; docs.Len() != 0 || docs.Bytes() != 0 {
		t.Fatal("raw source remained parked as a writable batch buffer")
	}
	for _, column := range exec.file.small.work.raws {
		if len(column) != 0 {
			t.Fatal("raw workspace retained source views")
		}
	}
	// The result must survive mutation of the source after synchronous return.
	original := append([]byte(nil), raw...)
	clear(raw)
	if got := resultKey(exec.Result); got != resultKey(want) {
		t.Fatalf("source mutation changed owned point cells: %s", got)
	}
	copy(raw, original)

	for _, direction := range []Direction{Asc, Desc, AscNullsFirst, DescNullsLast} {
		ordered := Select(Path("/id"), Path("/nullable")).Where(Cmp("/id", Eq, "a")).OrderBy("/nullable", direction).Limit(1)
		oracle, err := ordered.Run(FromSegment(&docs))
		if err != nil {
			t.Fatal(err)
		}
		if err := ordered.RunInto(&exec, FromValidatedRaw(&source)); err != nil {
			t.Fatal(err)
		}
		got, expected := resultKey(exec.Result), resultKey(oracle)
		oracle.Release()
		if got != expected {
			t.Fatalf("order %v: got %s, want %s", direction, got, expected)
		}
	}
	rejected := Select(Path("/id")).Where(Cmp("/score", Gt, 7))
	if err := rejected.RunInto(&exec, FromValidatedRaw(&source)); err != nil || exec.Result.RowCount != 0 {
		t.Fatalf("residual-rejected point: rows=%d err=%v", exec.Result.RowCount, err)
	}

	zero := Select(Path("/id"), Path("/score"), Path("/text"), Path("/nullable"), Path("/missing")).
		Where(Cmp("/id", Eq, "a")).Limit(0)
	exec.Options = ExecOptions{}
	if err := zero.RunInto(&exec, FromValidatedRaw(&source)); err != nil {
		t.Fatal(err)
	}
	if exec.Result.RowCount != 0 {
		t.Fatalf("LIMIT 0 returned %d rows", exec.Result.RowCount)
	}

	exec.Options = ExecOptions{ResultBytes: 1}
	if err := base.RunInto(&exec, FromValidatedRaw(&source)); !errors.Is(err, ErrResultBudget) {
		t.Fatalf("result byte budget = %v, want ErrResultBudget", err)
	}
	if exec.Result.RowCount != 0 {
		t.Fatal("result budget published a partial row")
	}

	var cancel CancelFlag
	cancel.Cancel()
	exec.Options = ExecOptions{Cancel: &cancel}
	if err := base.RunInto(&exec, FromValidatedRaw(&source)); !errors.Is(err, ErrCanceled) {
		t.Fatalf("canceled direct row = %v, want ErrCanceled", err)
	}
	cancel.Reset()
	exec.Options = ExecOptions{}
	nested := Select(Path("/nested/score")).Where(Cmp("/id", Eq, "a"))
	if err := nested.RunInto(&exec, FromValidatedRaw(&source)); err != nil {
		t.Fatal(err)
	}
	if err := base.RunInto(&exec, FromValidatedRaw(&source)); err != nil {
		t.Fatalf("direct row after structural fallback: %v", err)
	}
	if got := resultKey(exec.Result); got != resultKey(want) {
		t.Fatalf("reused direct result = %s, want %s", got, resultKey(want))
	}
}

func TestPrimaryOrderedLimitSurvivesSpills(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "spill-limit")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 4096 {
		key := fmt.Sprintf("%05d", i)
		if err := builder.Append([]byte(key), fmt.Appendf(nil, `{"id":%q,"padding":%q}`, key, strings.Repeat("x", 256))); err != nil {
			t.Fatal(err)
		}
	}
	built, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := durable.CreateFromPrimary(built, file, durable.Options{}); err != nil {
		t.Fatal(err)
	}
	fs, err := durable.Open(file, durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	snap, err := fs.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	q := Select(Path("/id"), Path("/padding")).OrderBy("/id", Asc).Limit(512)
	span := NewFileRangeSource([]byte("00000"), nil, false)
	span.BindPrimaryOrder("/id")
	e := Exec{Options: ExecOptions{Workers: 1, MemoryBytes: 64 << 10, BatchRows: 32, SpillDirectory: t.TempDir()}}
	defer e.Release()
	for range 2 {
		if err := q.RunInto(&e, FromFileRange(snap, &span)); err != nil {
			t.Fatal(err)
		}
		if e.Result.RowCount != 512 || e.Stats.SpillRuns == 0 || e.Stats.RowsScanned > 576 {
			t.Fatalf("limit lost across spills: rows=%d stats=%+v", e.Result.RowCount, e.Stats)
		}
		for i, cell := range e.Result.Columns[0].Cells {
			if got := string(cell.AppendJSON(nil)); got != fmt.Sprintf("%q", fmt.Sprintf("%05d", i)) {
				t.Fatalf("row %d: %s", i, got)
			}
		}
	}
}

func TestFindRangeBoundsNoAllocParityAndZeroAllocs(t *testing.T) {
	q := Select(Path("/event_id"), Path("/created_at")).
		Where(And(
			Cmp("/tenant_id", Eq, 1),
			Cmp("/entity_id", Eq, "ent-000020"),
			Or(
				Cmp("/created_at", Lt, int64(1700000450000)),
				And(
					Cmp("/created_at", Eq, int64(1700000450000)),
					Cmp("/event_id", Lt, "evt-99999999"),
				),
			),
		)).
		OrderBy("/created_at", Desc).
		OrderBy("/event_id", Desc).
		Limit(50)
	p, err := q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	var w Workspace
	want, wantOK := p.where.findRangeBounds("/created_at", p.valuePaths, &w)
	got, gotOK := p.where.findRangeBoundsNoAlloc("/created_at", p.valuePaths, &w)
	if wantOK != gotOK || want.HasLower != got.HasLower || want.HasUpper != got.HasUpper ||
		want.LowerInclusive != got.LowerInclusive || want.UpperInclusive != got.UpperInclusive {
		t.Fatalf("bounds mismatch: want=(%+v,%v) got=(%+v,%v)", want, wantOK, got, gotOK)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		sp, ok := p.where.findRangeBoundsNoAlloc("/created_at", p.valuePaths, &w)
		if !ok || !sp.HasUpper {
			t.Fatal("expected upper bound")
		}
	}); allocs != 0 {
		t.Fatalf("findRangeBoundsNoAlloc warm allocs = %.2f, want 0.00", allocs)
	}
}

func TestTopKFlatSinglePairContains(t *testing.T) {
	build := func(raw string) vibejson.Index {
		t.Helper()
		idx, err := vibejson.BuildIndex([]byte(raw), make([]vibejson.IndexEntry, 8))
		if err != nil {
			t.Fatal(err)
		}
		return idx
	}
	k, v, isStr, ok := extractTopKFlatSinglePair(build(`{"priority":"high"}`))
	if !ok || !isStr || k != "priority" || v != "high" {
		t.Fatalf("unexpected parse: k=%q v=%q isStr=%t ok=%t", k, v, isStr, ok)
	}
	if _, _, _, ok := extractTopKFlatSinglePair(build(`{"a":1}`)); ok {
		t.Fatal("expected int value to decline flat single-pair fast path")
	}
	if _, _, _, ok := extractTopKFlatSinglePair(build(`{"a":"x","b":"y"}`)); ok {
		t.Fatal("expected multi-key object to decline flat single-pair fast path")
	}

	cases := []struct {
		raw   string
		key   string
		val   string
		isStr bool
		wantM bool
		wantO bool
	}{
		{`{"priority":"high","x":1}`, "priority", "high", true, true, true},
		{`{"priority" : "normal","nested":{"priority":"high"}}`, "priority", "high", true, false, true},
		{`{"nested":{"priority":"high"},"other":[1,2]}`, "priority", "high", true, false, true},
		{`{"priority":"high","priority":"normal"}`, "priority", "high", true, false, false},
		{`{"priority":"hi\u0067h"}`, "priority", "high", true, false, false},
		{`{"active": true, "n": 2}`, "active", "true", false, true, true},
		{`{"active": false}`, "active", "true", false, false, true},
		{`{"note": null}`, "note", "null", false, true, true},
		{`[1,2,3]`, "priority", "high", true, false, false},
	}
	for _, tc := range cases {
		m, ok := matchTopKFlatSinglePair([]byte(tc.raw), tc.key, tc.val, tc.isStr)
		if ok != tc.wantO || (ok && m != tc.wantM) {
			t.Errorf("matchTopKFlatSinglePair(%q, %q, %q, %t) = (%t, %t), want (%t, %t)",
				tc.raw, tc.key, tc.val, tc.isStr, m, ok, tc.wantM, tc.wantO)
		}
	}
	needleIdx := build(`{"priority":"high"}`)
	if allocs := testing.AllocsPerRun(500, func() {
		_, _, _, ok := extractTopKFlatSinglePair(needleIdx)
		if !ok {
			t.Fatal("expected ok")
		}
	}); allocs != 0 {
		t.Fatalf("extractTopKFlatSinglePair allocs = %.2f, want 0.00", allocs)
	}
}
