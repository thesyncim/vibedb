package query

import (
	"context"
	"fmt"
	"math"
	"os"
	"testing"

	"github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestAppendCanonicalStatInt64MatchesPlanner(t *testing.T) {
	values := []int64{
		0, 1, -1, 5, -9, 10, -10, 42, -42, 100, -100, 1050, -1050,
		999999, -999999, 1000000000, math.MaxInt64, math.MinInt64,
	}
	var buf [64]byte
	for _, v := range values {
		got := string(appendCanonicalStatInt64(buf[:0], v))
		want, err := planner.CanonicalStatisticNumber(fmt.Sprintf("%d", v))
		if err != nil {
			t.Fatalf("CanonicalStatisticNumber(%d): %v", v, err)
		}
		if got != want {
			t.Fatalf("appendCanonicalStatInt64(%d) = %q, want %q", v, got, want)
		}
	}
}

func TestSingleColumnIndexPrefersUniqueAndDeterministicName(t *testing.T) {
	indexes := []store.IndexInfo{
		{Name: "idx_z_nonuniq", Kind: store.IndexExact, State: store.IndexReady, ColumnCount: 1, Columns: [store.MaxIndexColumns]string{"/user_id"}},
		{Name: "idx_a_nonuniq", Kind: store.IndexExact, State: store.IndexReady, ColumnCount: 1, Columns: [store.MaxIndexColumns]string{"/user_id"}},
		{Name: "idx_m_uniq", Kind: store.IndexExact, State: store.IndexReady, Unique: true, ColumnCount: 1, Columns: [store.MaxIndexColumns]string{"/user_id"}},
		{Name: "idx_b_uniq", Kind: store.IndexExact, State: store.IndexReady, Unique: true, ColumnCount: 1, Columns: [store.MaxIndexColumns]string{"/user_id"}},
		{Name: "idx_building_uniq", Kind: store.IndexExact, State: store.IndexBuilding, Unique: true, ColumnCount: 1, Columns: [store.MaxIndexColumns]string{"/user_id"}},
	}
	got, ok := singleColumnIndex("/user_id", indexes)
	if !ok || got.Name != "idx_b_uniq" || !got.Unique {
		t.Fatalf("singleColumnIndex = (%+v, %v), want idx_b_uniq (unique)", got, ok)
	}

	nonUniqueOnly := indexes[:2]
	got, ok = singleColumnIndex("/user_id", nonUniqueOnly)
	if !ok || got.Name != "idx_a_nonuniq" {
		t.Fatalf("singleColumnIndex(non-unique) = (%+v, %v), want idx_a_nonuniq", got, ok)
	}
}

func TestBestRangeIndexSelectivityAware(t *testing.T) {
	cat, err := planner.NewStatisticsCatalog(1, []planner.TableStatistics{
		{
			Table:    "events",
			Rows:     planner.ExactEstimate(10000),
			RowBytes: planner.ExactEstimate(64),
			Columns: []planner.ColumnStatistics{
				{
					Path:     "/age",
					Distinct: planner.ExactEstimate(50),
					Histogram: []planner.HistogramBucket{
						{Upper: "10", Frequency: 0.05, Distinct: 5},
						{Upper: "70", Frequency: 0.95, Distinct: 45},
						{Upper: "100", Frequency: 1.0, Distinct: 50},
					},
				},
				{
					Path:     "/day",
					Distinct: planner.ExactEstimate(1000),
					Histogram: []planner.HistogramBucket{
						{Upper: "99", Frequency: 0.10, Distinct: 100},
						{Upper: "102", Frequency: 0.11, Distinct: 103},
						{Upper: "1000", Frequency: 1.0, Distinct: 1000},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	tableStats, ok := cat.Table("events")
	if !ok {
		t.Fatal("missing events stats")
	}

	// idx_age is deliberately listed BEFORE idx_day in catalog order.
	indexes := []store.IndexInfo{
		{Name: "idx_age", Kind: store.IndexExact, State: store.IndexReady, ColumnCount: 1, Columns: [store.MaxIndexColumns]string{"/age"}},
		{Name: "idx_day", Kind: store.IndexExact, State: store.IndexReady, ColumnCount: 1, Columns: [store.MaxIndexColumns]string{"/day"}},
	}

	q := Select(Path("id")).Where(And(
		Cmp("age", Ge, 15),
		Cmp("age", Le, 65),
		Cmp("day", Ge, 100),
		Cmp("day", Le, 102),
	))
	p, err := q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	var w Workspace
	chosen, _, ok := p.where.bestRangeIndex(p.valuePaths, indexes, &w, compoundPlan{}, false, tableStats)
	if !ok {
		t.Fatal("expected bestRangeIndex to select a closed range index")
	}
	if chosen.Name != "idx_day" {
		t.Fatalf("bestRangeIndex picked %q, want %q (narrow 1%% range over 90%% range)", chosen.Name, "idx_day")
	}

	// Without histograms, higher distinct count still wins over catalog order.
	catNoHist, err := planner.NewStatisticsCatalog(2, []planner.TableStatistics{
		{
			Table:    "events",
			Rows:     planner.ExactEstimate(10000),
			RowBytes: planner.ExactEstimate(64),
			Columns: []planner.ColumnStatistics{
				{Path: "/age", Distinct: planner.ExactEstimate(5)},
				{Path: "/day", Distinct: planner.ExactEstimate(5000)},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	noHistStats, _ := catNoHist.Table("events")
	chosen, _, ok = p.where.bestRangeIndex(p.valuePaths, indexes, &w, compoundPlan{}, false, noHistStats)
	if !ok || chosen.Name != "idx_day" {
		t.Fatalf("bestRangeIndex (no histogram) picked %q, want idx_day (higher distinct)", chosen.Name)
	}
}

func TestAndCandidatesSelectivityOrderAndShortCircuitHeap(t *testing.T) {
	const totalRows = 4096

	buildTable := func() (*store.Table, *store.Segment, planner.TableStatistic) {
		t.Helper()
		col, err := store.New(store.Options{ChunkDocuments: 64, ShapeTapes: true})
		if err != nil {
			t.Fatal(err)
		}
		seg := &store.Segment{ShapeTapes: true}
		for i := 0; i < totalRows; i++ {
			status := "active"
			if i%20 == 0 {
				status = "inactive"
			}
			skew := "hot"
			if i%10 == 0 {
				skew = fmt.Sprintf("cold_%d", i%99)
			}
			rare := fmt.Sprintf("common_%d", i%9)
			if i == 42 || i == 1042 {
				rare = "rare"
			}
			doc := fmt.Sprintf(
				`{"user_id":%d,"status":"%s","skew":"%s","rare":"%s","payload":%d}`,
				i, status, skew, rare, i*3,
			)
			if _, err := col.Put(fmt.Appendf(nil, "k%05d", i), []byte(doc)); err != nil {
				t.Fatal(err)
			}
			if _, err := seg.Append([]byte(doc)); err != nil {
				t.Fatal(err)
			}
		}

		// Declare low-selectivity indexes alphabetically BEFORE high-selectivity indexes.
		defs := []store.IndexDefinition{
			{Name: "idx_a_status", Paths: []string{"/status"}},
			{Name: "idx_b_skew", Paths: []string{"/skew"}},
			{Name: "idx_y_rare", Paths: []string{"/rare"}},
			{Name: "idx_z_user_id", Paths: []string{"/user_id"}},
		}
		for _, def := range defs {
			info, err := col.CreateIndex(def)
			if err != nil {
				t.Fatal(err)
			}
			for info.State != store.IndexReady {
				info, err = col.BackfillIndex(def.Name, 0)
				if err != nil {
					t.Fatal(err)
				}
			}
		}

		snap, _ := col.Snapshot()
		analyzed, err := snap.Analyze(
			context.Background(), 1, "users", "p0",
			[]string{"/status", "/user_id", "/skew", "/rare"},
			nil,
			planner.AnalyzeOptions{SampleRows: totalRows, DistinctEntries: 8192, MostCommon: 16},
		)
		if err != nil {
			t.Fatal(err)
		}
		merged, err := planner.MergePartitionStatistics(context.Background(), analyzed)
		if err != nil {
			t.Fatal(err)
		}
		// Overlay exact MCV frequencies onto the analyzed TableStatistics so both
		// Analyze-derived distinct counts and MCV skew selection are exercised.
		ts := planner.TableStatistics{
			Table:    "users",
			Rows:     merged.Rows,
			RowBytes: merged.RowBytes,
			Columns: []planner.ColumnStatistics{
				{
					Path:     "/status",
					Distinct: planner.ExactEstimate(2),
					MostCommon: []planner.ValueFrequency{
						{Value: `"active"`, Frequency: 0.95},
						{Value: `"inactive"`, Frequency: 0.05},
					},
				},
				{
					Path:     "/user_id",
					Distinct: planner.ExactEstimate(totalRows),
				},
				{
					Path:     "/skew",
					Distinct: planner.ExactEstimate(100),
					MostCommon: []planner.ValueFrequency{
						{Value: `"hot"`, Frequency: 0.90},
					},
				},
				{
					Path:     "/rare",
					Distinct: planner.ExactEstimate(10),
					MostCommon: []planner.ValueFrequency{
						{Value: `"rare"`, Frequency: 2.0 / totalRows},
					},
				},
			},
		}
		cat, err := planner.NewStatisticsCatalog(1, []planner.TableStatistics{ts})
		if err != nil {
			t.Fatal(err)
		}
		stats, ok := cat.Table("users")
		if !ok {
			t.Fatal("missing users stats")
		}
		return col, seg, stats
	}

	t.Run("durable_unique_short_circuit_without_stats", func(t *testing.T) {
		dir := t.TempDir()
		f, err := os.CreateTemp(dir, "selectivity-unique-*")
		if err != nil {
			t.Fatal(err)
		}
		durCol, err := durable.Create(f, durable.Options{
			Indexes: []store.IndexDefinition{
				{Name: "idx_a_status", Paths: []string{"/status"}},
				{Name: "idx_z_user_id", Paths: []string{"/user_id"}, Unique: true},
			},
			Durability: durable.DurabilityBufferedVisible,
		})
		if err != nil {
			f.Close()
			t.Fatal(err)
		}
		defer func() {
			_ = durCol.Close()
			_ = f.Close()
		}()
		seg := &store.Segment{ShapeTapes: true}
		for base := 0; base < totalRows; base += 64 {
			end := min(base+64, totalRows)
			if err := durCol.Update(func(b *durable.WriteBatch) error {
				for i := base; i < end; i++ {
					status := "active"
					if i%20 == 0 {
						status = "inactive"
					}
					doc := fmt.Sprintf(`{"user_id":%d,"status":"%s","payload":%d}`, i, status, i*3)
					docBytes := []byte(doc)
					if _, err := seg.Append(docBytes); err != nil {
						return err
					}
					if err := b.Put([]byte(fmt.Sprintf("k%05d", i)), docBytes); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := durCol.Flush(); err != nil {
			t.Fatal(err)
		}
		snap, err := durCol.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()

		// Positive match: status='active' written first, idx_a_status declared before idx_z_user_id.
		// Even WITHOUT TableStats, idx_z_user_id (Unique: true) sorts first and short-circuits!
		qHit := Select(Path("user_id"), Path("payload")).Where(And(
			Cmp("status", Eq, "active"),
			Cmp("user_id", Eq, 42),
		))
		wantHit, err := qHit.Run(FromSegment(seg))
		if err != nil {
			t.Fatal(err)
		}
		e := Exec{Options: ExecOptions{Workers: 2, MemoryBytes: 4 << 20}}
		if err := qHit.RunInto(&e, FromFile(snap)); err != nil {
			t.Fatal(err)
		}
		if resultKey(e.Result) != resultKey(wantHit) || e.Result.RowCount != 1 {
			t.Fatalf("positive mismatch: got=%s want=%s", resultKey(e.Result), resultKey(wantHit))
		}
		if e.Stats.IndexLookups != 1 {
			t.Fatalf("IndexLookups = %d, want 1 (unique index first + short-circuit)", e.Stats.IndexLookups)
		}

		// Negative recheck soundness: row 42 has status='active', NOT 'inactive'.
		// Short-circuiting idx_a_status MUST still recheck status='inactive' and return 0 rows!
		qMiss := Select(Path("user_id"), Path("payload")).Where(And(
			Cmp("status", Eq, "inactive"),
			Cmp("user_id", Eq, 42),
		))
		eMiss := Exec{Options: ExecOptions{Workers: 2, MemoryBytes: 4 << 20}}
		if err := qMiss.RunInto(&eMiss, FromFile(snap)); err != nil {
			t.Fatal(err)
		}
		if eMiss.Result.RowCount != 0 {
			t.Fatalf("recheck failed to reject skipped conjunct: got %d rows, want 0", eMiss.Result.RowCount)
		}
		if eMiss.Stats.IndexLookups != 1 {
			t.Fatalf("miss IndexLookups = %d, want 1", eMiss.Stats.IndexLookups)
		}

		// Durable direct indexed COUNT(*) uses requireExact=true -> must NOT skip status='inactive'!
		qCountMiss := Select(Count()).Where(And(
			Cmp("status", Eq, "inactive"),
			Cmp("user_id", Eq, 42),
		))
		eCount := Exec{Options: ExecOptions{Workers: 2, MemoryBytes: 4 << 20}}
		if err := qCountMiss.RunInto(&eCount, FromFile(snap)); err != nil {
			t.Fatal(err)
		}
		if c, _ := eCount.Result.Column("count(*)"); !countIs(c.Cells[0], 0) {
			t.Fatalf("durable exact COUNT(*) = %s, want 0", c.Cells[0])
		}
		if eCount.Stats.IndexLookups != 2 {
			t.Fatalf("durable exact non-empty AND IndexLookups = %d, want 2", eCount.Stats.IndexLookups)
		}
	})

	t.Run("non_unique_with_table_stats_and_mcv_skew", func(t *testing.T) {
		col, seg, stats := buildTable()
		snap, _ := col.Snapshot()

		// Both indexes are non-unique; TableStats drives ordering to idx_z_user_id first.
		q := Select(Path("user_id"), Path("payload")).Where(And(
			Cmp("status", Eq, "active"),
			Cmp("user_id", Eq, 42),
		))
		want, err := q.Run(FromSegment(seg))
		if err != nil {
			t.Fatal(err)
		}
		e := Exec{Options: ExecOptions{TableStats: stats}}
		if err := q.RunInto(&e, FromSnapshot(snap)); err != nil {
			t.Fatal(err)
		}
		if resultKey(e.Result) != resultKey(want) || e.Result.RowCount != 1 {
			t.Fatalf("stats-guided mismatch: got=%s want=%s", resultKey(e.Result), resultKey(want))
		}
		if e.Workspace.storeIndexProbes != 1 {
			t.Fatalf("stats-guided probes = %d, want 1 (high-distinct index first + short-circuit)", e.Workspace.storeIndexProbes)
		}

		// Negative recheck soundness on heap snapshot: row 42 has status='active', NOT 'inactive'.
		qMiss := Select(Path("user_id"), Path("payload")).Where(And(
			Cmp("status", Eq, "inactive"),
			Cmp("user_id", Eq, 42),
		))
		eMiss := Exec{Options: ExecOptions{TableStats: stats}}
		if err := qMiss.RunInto(&eMiss, FromSnapshot(snap)); err != nil {
			t.Fatal(err)
		}
		if eMiss.Result.RowCount != 0 {
			t.Fatalf("heap recheck failed to reject skipped conjunct: got %d rows, want 0", eMiss.Result.RowCount)
		}
		if eMiss.Workspace.storeIndexProbes != 1 {
			t.Fatalf("heap miss probes = %d, want 1", eMiss.Workspace.storeIndexProbes)
		}

		// MCV skew: skew has higher Distinct (100 vs 10) but "hot" has 90% MCV freq,
		// while rare="rare" has 0.05% MCV freq -> must probe idx_y_rare first and short-circuit!
		qSkew := Select(Path("user_id")).Where(And(
			Cmp("skew", Eq, "hot"),
			Cmp("rare", Eq, "rare"),
		)).OrderBy("user_id", Asc)
		wantSkew, err := qSkew.Run(FromSegment(seg))
		if err != nil {
			t.Fatal(err)
		}
		eSkew := Exec{Options: ExecOptions{TableStats: stats}}
		if err := qSkew.RunInto(&eSkew, FromSnapshot(snap)); err != nil {
			t.Fatal(err)
		}
		if resultKey(eSkew.Result) != resultKey(wantSkew) || eSkew.Result.RowCount != 2 {
			t.Fatalf("MCV skew mismatch: got=%s want=%s", resultKey(eSkew.Result), resultKey(wantSkew))
		}
		if eSkew.Workspace.storeIndexProbes != 1 {
			t.Fatalf("MCV skew probes = %d, want 1", eSkew.Workspace.storeIndexProbes)
		}
	})

	t.Run("exact_count_and_not_never_short_circuit_non_empty", func(t *testing.T) {
		col, _, stats := buildTable()
		snap, _ := col.Snapshot()

		// Direct indexed COUNT(*) uses requireExact=true -> must NOT skip status='inactive'
		// when user_id=42 matches 1 row!
		qExactFalse := Select(Count()).Where(And(
			Cmp("status", Eq, "inactive"),
			Cmp("user_id", Eq, 42),
		))
		e := Exec{Options: ExecOptions{TableStats: stats}}
		if err := qExactFalse.RunInto(&e, FromSnapshot(snap)); err != nil {
			t.Fatal(err)
		}
		if c, _ := e.Result.Column("count(*)"); !countIs(c.Cells[0], 0) {
			t.Fatalf("exact COUNT(*) = %s, want 0", c.Cells[0])
		}
		if len(e.Workspace.raws) != 0 {
			t.Fatal("exact COUNT(*) unexpectedly materialized JSON columns")
		}
		if e.Workspace.storeIndexProbes != 2 {
			t.Fatalf("exact non-empty AND probes = %d, want 2", e.Workspace.storeIndexProbes)
		}

		// Empty hit under requireExact=true CAN safely short-circuit (0 AND X = 0).
		qExactEmpty := Select(Count()).Where(And(
			Cmp("status", Eq, "active"),
			Cmp("user_id", Eq, 999999),
		))
		eEmpty := Exec{Options: ExecOptions{TableStats: stats}}
		if err := qExactEmpty.RunInto(&eEmpty, FromSnapshot(snap)); err != nil {
			t.Fatal(err)
		}
		if c, _ := eEmpty.Result.Column("count(*)"); !countIs(c.Cells[0], 0) {
			t.Fatalf("exact empty COUNT(*) = %s, want 0", c.Cells[0])
		}
		if eEmpty.Workspace.storeIndexProbes != 1 {
			t.Fatalf("exact empty AND probes = %d, want 1 (empty short-circuit)", eEmpty.Workspace.storeIndexProbes)
		}

		// NOT(status='inactive' AND user_id=42): row 42 has status='active', so the inner
		// AND matches 0 rows and NOT must keep ALL 4096 rows!
		qNot := Select(Count()).Where(Not(And(
			Cmp("status", Eq, "inactive"),
			Cmp("user_id", Eq, 42),
		)))
		eNot := Exec{Options: ExecOptions{TableStats: stats}}
		if err := qNot.RunInto(&eNot, FromSnapshot(snap)); err != nil {
			t.Fatal(err)
		}
		if c, _ := eNot.Result.Column("count(*)"); !countIs(c.Cells[0], totalRows) {
			t.Fatalf("NOT(AND) COUNT(*) = %s, want %d", c.Cells[0], totalRows)
		}

		// NOT(status='active' AND user_id=42): inner AND matches row 42, so NOT keeps 4095 rows.
		qNotHit := Select(Count()).Where(Not(And(
			Cmp("status", Eq, "active"),
			Cmp("user_id", Eq, 42),
		)))
		eNotHit := Exec{Options: ExecOptions{TableStats: stats}}
		if err := qNotHit.RunInto(&eNotHit, FromSnapshot(snap)); err != nil {
			t.Fatal(err)
		}
		if c, _ := eNotHit.Result.Column("count(*)"); !countIs(c.Cells[0], totalRows-1) {
			t.Fatalf("NOT(AND hit) COUNT(*) = %s, want %d", c.Cells[0], totalRows-1)
		}
	})
}

func (p *compiledPredicate) bestRangeIndex(
	paths []compiledPath,
	indexes []store.IndexInfo,
	w *Workspace,
	compound compoundPlan,
	haveCompound bool,
	stats planner.TableStatistic,
) (
	store.IndexInfo,
	store.IndexRange,
	bool,
) {
	if p == nil || p.kind != predAnd {
		return store.IndexInfo{}, store.IndexRange{}, false
	}
	var bestIdx store.IndexInfo
	var bestSpan store.IndexRange
	var bestScore candidateScore
	have := false
	for _, index := range indexes {
		if index.Kind != store.IndexExact || index.State != store.IndexReady ||
			index.ColumnCount != 1 {
			continue
		}
		if haveCompound && compound.hasRange &&
			compound.prefixLen < int(compound.index.ColumnCount) &&
			compound.index.Columns[compound.prefixLen] == index.Columns[0] {
			continue
		}
		span, loScalar, hiScalar, ok := p.findRangeBoundsWithScalars(index.Columns[0], paths, w)
		if !ok || !span.HasLower || !span.HasUpper {
			continue
		}
		candScore := scoreRange(index, span, loScalar, hiScalar, stats)
		if !have || betterCandidateScore(candScore, bestScore) {
			bestIdx, bestSpan, bestScore, have = index, span, candScore, true
		}
	}
	if !have {
		return store.IndexInfo{}, store.IndexRange{}, false
	}
	return bestIdx, bestSpan, true
}
