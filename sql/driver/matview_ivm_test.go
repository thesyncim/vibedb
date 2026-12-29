package driver

import (
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestIVMClassifyShapes(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		want MatViewIVMKind
	}{
		{"filter_project", "SELECT a, b FROM t WHERE b > 10", MatViewIVMFilterProject},
		{"group_agg", "SELECT k, COUNT(*), SUM(v), AVG(v), MIN(v), MAX(v) FROM t GROUP BY k", MatViewIVMGroupAgg},
		{"equijoin", "SELECT a.k, a.v, b.v FROM a INNER JOIN b ON a.k = b.k", MatViewIVMEquiJoin},
		{"left_join_unsupported", "SELECT a.k, b.v FROM a LEFT JOIN b ON a.k = b.k", MatViewIVMUnsupported},
		{"having_unsupported", "SELECT k, COUNT(*) FROM t GROUP BY k HAVING COUNT(*) > 1", MatViewIVMUnsupported},
		{"distinct_unsupported", "SELECT DISTINCT k FROM t", MatViewIVMUnsupported},
		{"union_unsupported", "SELECT k FROM a UNION SELECT k FROM b", MatViewIVMUnsupported},
		{"window_unsupported", "SELECT k, ROW_NUMBER() OVER (ORDER BY k) FROM t", MatViewIVMUnsupported},
		{"limit_unsupported", "SELECT k FROM t LIMIT 5", MatViewIVMUnsupported},
		{"count_distinct_unsupported", "SELECT k, COUNT(DISTINCT v) FROM t GROUP BY k", MatViewIVMUnsupported},
		{"join_agg_unsupported", "SELECT a.k, COUNT(*) FROM a INNER JOIN b ON a.k = b.k GROUP BY a.k", MatViewIVMUnsupported},
		{"three_table_unsupported", "SELECT a.k FROM a INNER JOIN b ON a.k = b.k INNER JOIN c ON b.k = c.k", MatViewIVMUnsupported},
		{"residual_join_unsupported", "SELECT a.k FROM a INNER JOIN b ON a.k = b.k AND a.v > b.v", MatViewIVMUnsupported},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := ClassifyMatViewIVM(tc.sql)
			if plan.Kind != tc.want {
				t.Fatalf("ClassifyMatViewIVM(%q) = %s (reason=%q), want %s", tc.sql, plan.Kind, plan.Reason, tc.want)
			}
		})
	}
}

func TestIVMTrackerParityAndFallback(t *testing.T) {
	// 1. Filter/project incremental parity + reset.
	fp := NewMatViewIVMTracker("mv_fp", "SELECT k, v FROM t WHERE v >= 0")
	defer fp.Close()
	fp.SetFilter(func(r query.ZRow) bool { return !r.ValNull && r.Val >= 0 })
	fp.SetProject(func(r query.ZRow) query.ZRow { return query.ZRow{Key: r.Key, Val: r.Val * 10} })

	d1 := query.NewZSet(4)
	defer d1.Close()
	d1.Apply(query.ZRow{Key: 1, Val: 2}, 1)
	d1.Apply(query.ZRow{Key: 2, Val: -5}, 1)
	d1.Apply(query.ZRow{Key: 3, ValNull: true}, 1)
	if ok, changed := fp.RefreshIncremental(d1); !ok || changed != 1 {
		t.Fatalf("fp d1: ok=%v changed=%d", ok, changed)
	}
	wantFP := []query.ZEntry{{Row: query.ZRow{Key: 1, Val: 20}, Weight: 1}}
	if !slices.Equal(fp.MaterializedRows(), wantFP) {
		t.Fatalf("fp rows = %+v, want %+v", fp.MaterializedRows(), wantFP)
	}

	// MarkNeedsFullRefresh triggers fallback flag until ResetIncrementalState clears it.
	fp.MarkNeedsFullRefresh("schema altered")
	if ok, _ := fp.RefreshIncremental(d1); ok || !fp.NeedsFullRefresh() {
		t.Fatalf("expected fallback after MarkNeedsFullRefresh, stats=%+v", fp.Stats())
	}
	fp.ResetIncrementalState(d1)
	if fp.NeedsFullRefresh() || fp.Stats().FullRefreshes != 1 {
		t.Fatalf("expected ResetIncrementalState to clear fallback, stats=%+v", fp.Stats())
	}

	// 2. Group/agg incremental parity incl. NULLs & extrema deletion.
	ga := NewMatViewIVMTracker("mv_agg", "SELECT k, COUNT(*), SUM(v), MIN(v), MAX(v) FROM t GROUP BY k")
	defer ga.Close()
	gd1 := query.NewZSet(4)
	defer gd1.Close()
	gd1.Apply(query.ZRow{Key: 10, Val: 5}, 1)
	gd1.Apply(query.ZRow{Key: 10, Val: 20}, 1)
	gd1.Apply(query.ZRow{Key: 10, ValNull: true}, 1)
	if ok, _ := ga.RefreshIncremental(gd1); !ok {
		t.Fatal("expected group agg incremental refresh")
	}
	gd2 := query.NewZSet(2)
	defer gd2.Close()
	gd2.Apply(query.ZRow{Key: 10, Val: 5}, -1)
	if ok, _ := ga.RefreshIncremental(gd2); !ok {
		t.Fatal("expected group agg delete refresh")
	}
	res := ga.GroupResults()
	if len(res) != 1 || res[0].CountAll != 2 || res[0].CountVal != 1 || res[0].Sum != 20 || res[0].Min != 20 || res[0].Max != 20 {
		t.Fatalf("unexpected group results: %+v", res)
	}

	// 3. Bilinear equijoin parity against query.JoinFull.
	jm := NewMatViewIVMTracker("mv_join", "SELECT a.k, a.v, b.v FROM a INNER JOIN b ON a.k = b.k")
	defer jm.Close()
	a1 := query.NewZSet(4)
	b1 := query.NewZSet(4)
	defer a1.Close()
	defer b1.Close()
	a1.Apply(query.ZRow{Key: 1, Val: 10}, 1)
	b1.Apply(query.ZRow{Key: 1, Val: 100}, 1)
	if ok, _ := jm.RefreshJoinIncremental(a1, b1); !ok {
		t.Fatal("expected join incremental refresh")
	}
	a2 := query.NewZSet(4)
	b2 := query.NewZSet(4)
	defer a2.Close()
	defer b2.Close()
	a2.Apply(query.ZRow{Key: 1, Val: 10}, -1)
	a2.Apply(query.ZRow{Key: 1, Val: 20}, 1)
	b2.Apply(query.ZRow{Key: 1, Val: 200}, 1)
	if ok, _ := jm.RefreshJoinIncremental(a2, b2); !ok {
		t.Fatal("expected join update refresh")
	}
	baseA := a1.Clone()
	baseA.Merge(a2)
	defer baseA.Close()
	baseB := b1.Clone()
	baseB.Merge(b2)
	defer baseB.Close()
	wantJ := query.JoinFull(baseA, baseB).Entries()
	if !slices.Equal(jm.JoinResults(), wantJ) {
		t.Fatalf("join mismatch:\n got=%+v\nwant=%+v", jm.JoinResults(), wantJ)
	}

	// 4. Unsupported view falls back to full matViewRows refresh on a real DB.
	db, err := OpenPool(filepath.Join(t.TempDir(), "ivm.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	refreshExec(t, db, "CREATE TABLE src (id INTEGER PRIMARY KEY, n INTEGER)")
	refreshExec(t, db, "INSERT INTO src VALUES (1, 10), (2, 20), (3, 10)")
	refreshExec(t, db, "CREATE MATERIALIZED VIEW mv_dist AS SELECT DISTINCT n FROM src")

	unsup := NewMatViewIVMTracker("mv_dist", "SELECT DISTINCT n FROM src")
	defer unsup.Close()
	if unsup.SupportsIncremental() || !unsup.NeedsFullRefresh() {
		t.Fatalf("expected unsupported tracker to require full refresh: %+v", unsup.Stats())
	}
	if ok, _ := unsup.RefreshIncremental(d1); ok {
		t.Fatal("unsupported tracker must not accept incremental refresh")
	}
	sc, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sc.Close() }()
	var gotDocs int
	err = sc.Raw(func(raw any) error {
		docs, err := unsup.FallbackRefresh(t.Context(), raw.(*conn), []string{"n"})
		gotDocs = len(docs)
		return err
	})
	if err != nil || gotDocs != 2 {
		t.Fatalf("FallbackRefresh docs=%d err=%v, want 2 docs", gotDocs, err)
	}
	if unsup.Stats().FullRefreshes != 1 {
		t.Fatalf("expected FullRefreshes=1, got %+v", unsup.Stats())
	}
}

func TestIVMTrackerConcurrentRace(t *testing.T) {
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			tr := NewMatViewIVMTracker("mv", "SELECT k, COUNT(*), SUM(v) FROM t GROUP BY k")
			defer tr.Close()
			for i := range 40 {
				d := query.NewZSet(4)
				d.Apply(query.ZRow{Key: int64((i + g) % 5), Val: int64(i)}, 1)
				if ok, _ := tr.RefreshIncremental(d); !ok {
					t.Error("expected incremental refresh to succeed")
				}
				_ = tr.GroupResults()
				_ = tr.Stats()
				d.Close()
			}
		})
	}
	wg.Wait()
}
