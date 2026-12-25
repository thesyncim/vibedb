package query

import (
	"context"
	"fmt"
	"math"
	"os"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/planner"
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
			if _, err := col.Put(fmt.Sprintf("k%05d", i), []byte(doc)); err != nil {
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

func TestAndCandidatesSelectivityDifferentialHeapAndDurable(t *testing.T) {
	const totalRows = 512

	heapIndexDefs := []store.IndexDefinition{
		{Name: "idx_a_status", Paths: []string{"/status"}},
		{Name: "idx_b_bucket", Paths: []string{"/bucket"}},
		{Name: "idx_c_score", Paths: []string{"/score"}},
		{Name: "idx_d_day", Paths: []string{"/day"}},
		{Name: "idx_e_status_bucket", Paths: []string{"/status", "/bucket"}},
		{Name: "idx_z_uid", Paths: []string{"/uid"}},
	}
	durIndexDefs := []store.IndexDefinition{
		{Name: "idx_a_status", Paths: []string{"/status"}},
		{Name: "idx_b_bucket", Paths: []string{"/bucket"}},
		{Name: "idx_c_score", Paths: []string{"/score"}},
		{Name: "idx_d_day", Paths: []string{"/day"}},
		{Name: "idx_e_status_bucket", Paths: []string{"/status", "/bucket"}},
		{Name: "idx_z_uid", Paths: []string{"/uid"}, Unique: true},
	}

	// Build heap store, full-scan Segment, Postings Segment, and durable store.
	heapCol, err := store.New(store.Options{ChunkDocuments: 16, ShapeTapes: true})
	if err != nil {
		t.Fatal(err)
	}
	fullSeg := &store.Segment{ShapeTapes: true}
	postSeg := &store.Segment{ShapeTapes: true, Postings: true}

	dir := t.TempDir()
	fDur, err := os.CreateTemp(dir, "selectivity-durable-*")
	if err != nil {
		t.Fatal(err)
	}
	durCol, err := durable.Create(fDur, durable.Options{
		Indexes:    durIndexDefs,
		Durability: durable.DurabilityBufferedVisible,
	})
	if err != nil {
		fDur.Close()
		t.Fatal(err)
	}
	defer func() {
		_ = durCol.Close()
		_ = fDur.Close()
	}()

	keys := make([][]byte, 0, totalRows)
	docs := make([][]byte, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		var doc string
		switch {
		case i%37 == 0:
			// Explicit NULLs and missing fields.
			doc = fmt.Sprintf(`{"uid":%d,"status":null,"score":%d}`, i, i)
		case i%41 == 0:
			// Duplicate values in bucket/day, missing status.
			doc = fmt.Sprintf(`{"uid":%d,"bucket":3,"score":%d,"day":%d}`, i, i%50, i%20)
		default:
			status := "active"
			if i%5 == 0 {
				status = "paused"
			}
			doc = fmt.Sprintf(
				`{"uid":%d,"status":"%s","bucket":%d,"score":%d,"day":%d,"extra":%d}`,
				i, status, i%8, i%100, i%256, i*7,
			)
		}
		key := fmt.Sprintf("k%04d", i)
		docBytes := []byte(doc)
		if _, err := heapCol.Put(key, docBytes); err != nil {
			t.Fatal(err)
		}
		if _, err := fullSeg.Append(docBytes); err != nil {
			t.Fatal(err)
		}
		if _, err := postSeg.Append(docBytes); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, []byte(key))
		docs = append(docs, docBytes)
	}
	for _, def := range heapIndexDefs {
		info, err := heapCol.CreateIndex(def)
		if err != nil {
			t.Fatal(err)
		}
		for info.State != store.IndexReady {
			info, err = heapCol.BackfillIndex(def.Name, 0)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	for start := 0; start < len(keys); start += 64 {
		end := min(start+64, len(keys))
		if err := durCol.Update(func(b *durable.WriteBatch) error {
			for i := start; i < end; i++ {
				if err := b.Put(keys[i], docs[i]); err != nil {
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

	heapSnap, _ := heapCol.Snapshot()
	durSnap, err := durCol.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer durSnap.Close()

	cat, err := planner.NewStatisticsCatalog(1, []planner.TableStatistics{
		{
			Table:    "items",
			Rows:     planner.ExactEstimate(totalRows),
			RowBytes: planner.ExactEstimate(64),
			Columns: []planner.ColumnStatistics{
				{
					Path:         "/status",
					Distinct:     planner.ExactEstimate(2),
					NullFraction: 0.05,
					MostCommon: []planner.ValueFrequency{
						{Value: `"active"`, Frequency: 0.76},
						{Value: `"paused"`, Frequency: 0.19},
					},
				},
				{Path: "/bucket", Distinct: planner.ExactEstimate(8)},
				{
					Path:     "/score",
					Distinct: planner.ExactEstimate(100),
					Histogram: []planner.HistogramBucket{
						{Upper: "25", Frequency: 0.25, Distinct: 25},
						{Upper: "50", Frequency: 0.50, Distinct: 50},
						{Upper: "75", Frequency: 0.75, Distinct: 75},
						{Upper: "100", Frequency: 1.0, Distinct: 100},
					},
				},
				{
					Path:     "/day",
					Distinct: planner.ExactEstimate(256),
					Histogram: []planner.HistogramBucket{
						{Upper: "10", Frequency: 0.04, Distinct: 10},
						{Upper: "20", Frequency: 0.08, Distinct: 20},
						{Upper: "256", Frequency: 1.0, Distinct: 256},
					},
				},
				{Path: "/uid", Distinct: planner.ExactEstimate(totalRows)},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	tableStats, _ := cat.Table("items")

	preds := []struct {
		name string
		pred Predicate
	}{
		{"low_and_unique_hit", And(Cmp("status", Eq, "active"), Cmp("uid", Eq, 17))},
		{"low_and_unique_miss", And(Cmp("status", Eq, "paused"), Cmp("uid", Eq, 17))},
		{"low_and_null_row_uid", And(Cmp("status", Eq, "active"), Cmp("uid", Eq, 37))},
		{"low_and_small_in", And(Cmp("status", Eq, "active"), In("uid", 1, 2, 3, 4))},
		{"low_and_large_in", And(Cmp("status", Eq, "active"), In("uid", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12))},
		{"two_closed_ranges", And(Cmp("score", Ge, 10), Cmp("score", Le, 90), Cmp("day", Ge, 5), Cmp("day", Le, 8))},
		{"open_range_and_eq", And(Cmp("score", Gt, 10), Cmp("uid", Eq, 17))},
		{"closed_range_and_eq", And(Cmp("score", Ge, 10), Cmp("score", Le, 90), Cmp("bucket", Eq, 3))},
		{"compound_and_unique", And(Cmp("status", Eq, "active"), Cmp("bucket", Eq, 1), Cmp("uid", Eq, 17))},
		{"compound_and_unindexed", And(Cmp("status", Eq, "active"), Cmp("bucket", Eq, 1), Cmp("extra", Gt, 100))},
		{"nested_and", And(And(Cmp("status", Eq, "active"), Cmp("score", Ge, 10)), And(Cmp("uid", Eq, 17), Cmp("day", Le, 200)))},
		{"and_with_or", And(Cmp("uid", Eq, 17), Or(Cmp("status", Eq, "active"), Cmp("bucket", Eq, 3)))},
		{"or_of_ands", Or(And(Cmp("status", Eq, "active"), Cmp("uid", Eq, 17)), And(Cmp("status", Eq, "paused"), Cmp("uid", Eq, 20)))},
		{"and_with_not", And(Cmp("uid", Eq, 17), Not(Cmp("status", Eq, "paused")))},
		{"not_of_and", Not(And(Cmp("status", Eq, "paused"), Cmp("uid", Eq, 17)))},
		{"and_with_is_null", And(Cmp("uid", Eq, 37), IsNull("status"))},
		{"contains_and_eq", And(Cmp("status", Eq, "active"), Contains("", `{"uid":17}`))},
		{"empty_in_and_eq", And(Cmp("status", Eq, "active"), In("uid"))},
	}

	for _, tc := range preds {
		for _, agg := range []bool{false, true} {
			name := tc.name
			var q *Query
			if agg {
				name += "/count"
				q = Select(Count()).Where(tc.pred)
			} else {
				name += "/proj"
				q = Select(Path("uid"), Path("status"), Path("score")).Where(tc.pred).OrderBy("uid", Asc)
			}
			t.Run(name, func(t *testing.T) {
				want, err := q.Run(FromSegment(fullSeg))
				if err != nil {
					t.Fatalf("full scan: %v", err)
				}
				wantKey := resultKey(want)

				// 1. Segment with postings.
				gotPost, err := q.Run(FromSegment(postSeg))
				if err != nil {
					t.Fatalf("postings segment: %v", err)
				}
				if resultKey(gotPost) != wantKey {
					t.Fatalf("postings mismatch:\n got: %s\nwant: %s", resultKey(gotPost), wantKey)
				}

				// 2. Heap snapshot without stats and with stats.
				for _, withStats := range []bool{false, true} {
					var e Exec
					if withStats {
						e.Options.TableStats = tableStats
					}
					if err := q.RunInto(&e, FromSnapshot(heapSnap)); err != nil {
						t.Fatalf("heap (stats=%v): %v", withStats, err)
					}
					if resultKey(e.Result) != wantKey {
						t.Fatalf("heap (stats=%v) mismatch:\n got: %s\nwant: %s", withStats, resultKey(e.Result), wantKey)
					}
				}

				// 3. Durable snapshot without stats and with stats.
				for _, withStats := range []bool{false, true} {
					e := Exec{Options: ExecOptions{Workers: 2, MemoryBytes: 4 << 20}}
					if withStats {
						e.Options.TableStats = tableStats
					}
					if err := q.RunInto(&e, FromFile(durSnap)); err != nil {
						t.Fatalf("durable (stats=%v): %v", withStats, err)
					}
					if resultKey(e.Result) != wantKey {
						t.Fatalf("durable (stats=%v) mismatch:\n got: %s\nwant: %s", withStats, resultKey(e.Result), wantKey)
					}
				}
			})
		}
	}
}

func TestAndCandidatesSelectivitySteadyAllocs(t *testing.T) {
	col, err := store.New(store.Options{ChunkDocuments: 32, ShapeTapes: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 512; i++ {
		status := "active"
		if i%10 == 0 {
			status = "inactive"
		}
		doc := fmt.Sprintf(`{"user_id":%d,"status":"%s","v":%d}`, i, status, i*2)
		if _, err := col.Put(fmt.Sprintf("k%04d", i), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	for _, def := range []store.IndexDefinition{
		{Name: "idx_a_status", Paths: []string{"/status"}},
		{Name: "idx_z_user_id", Paths: []string{"/user_id"}},
	} {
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

	cat, err := planner.NewStatisticsCatalog(1, []planner.TableStatistics{
		{
			Table:    "users",
			Rows:     planner.ExactEstimate(512),
			RowBytes: planner.ExactEstimate(48),
			Columns: []planner.ColumnStatistics{
				{
					Path:     "/status",
					Distinct: planner.ExactEstimate(2),
					MostCommon: []planner.ValueFrequency{
						{Value: `"active"`, Frequency: 0.90},
						{Value: `"inactive"`, Frequency: 0.10},
					},
				},
				{Path: "/user_id", Distinct: planner.ExactEstimate(512)},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	stats, _ := cat.Table("users")

	q := Select(Path("user_id"), Path("v")).Where(And(
		Cmp("status", Eq, "active"),
		Cmp("user_id", Eq, 42),
	))
	src := FromSnapshot(snap)

	for _, tc := range []struct {
		name  string
		stats planner.TableStatistic
	}{
		{"without_stats", planner.TableStatistic{}},
		{"with_stats", stats},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := Exec{Options: ExecOptions{TableStats: tc.stats}}
			if err := q.RunInto(&e, src); err != nil {
				t.Fatal(err)
			}
			allocs := alloctest.PerRun(100, func() {
				if err := q.RunInto(&e, src); err != nil {
					panic(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s: RunInto allocated %.2f times, want 0", tc.name, allocs)
			}
		})
	}
}

func TestAndCandidatesSelectivityConcurrentRace(t *testing.T) {
	col, err := store.New(store.Options{ChunkDocuments: 32, ShapeTapes: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1024; i++ {
		status := "active"
		if i%20 == 0 {
			status = "inactive"
		}
		doc := fmt.Sprintf(`{"user_id":%d,"status":"%s","v":%d}`, i, status, i)
		if _, err := col.Put(fmt.Sprintf("k%04d", i), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	for _, def := range []store.IndexDefinition{
		{Name: "idx_a_status", Paths: []string{"/status"}},
		{Name: "idx_z_user_id", Paths: []string{"/user_id"}},
	} {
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
	cat, err := planner.NewStatisticsCatalog(1, []planner.TableStatistics{
		{
			Table:    "users",
			Rows:     planner.ExactEstimate(1024),
			RowBytes: planner.ExactEstimate(48),
			Columns: []planner.ColumnStatistics{
				{
					Path:     "/status",
					Distinct: planner.ExactEstimate(2),
					MostCommon: []planner.ValueFrequency{
						{Value: `"active"`, Frequency: 0.95},
					},
				},
				{Path: "/user_id", Distinct: planner.ExactEstimate(1024)},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	stats, _ := cat.Table("users")
	q := Select(Path("user_id"), Path("v")).Where(And(
		Cmp("status", Eq, "active"),
		Cmp("user_id", Eq, 42),
	))
	src := FromSnapshot(snap)

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e := Exec{Options: ExecOptions{TableStats: stats}}
			for iter := 0; iter < 50; iter++ {
				if err := q.RunInto(&e, src); err != nil {
					errCh <- err
					return
				}
				if e.Result.RowCount != 1 || e.Workspace.storeIndexProbes != 1 {
					errCh <- fmt.Errorf("rows=%d probes=%d, want 1, 1", e.Result.RowCount, e.Workspace.storeIndexProbes)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkAndCandidatesSelectivityLowBeforeHigh(b *testing.B) {
	const totalRows = 50000

	col, err := store.New(store.Options{ChunkDocuments: 64, ShapeTapes: true})
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < totalRows; i++ {
		status := "active"
		if i%10 == 0 {
			status = "inactive"
		}
		doc := fmt.Sprintf(`{"status":"%s","user_id":%d,"payload":%d}`, status, i, i*3)
		if _, err := col.Put(fmt.Sprintf("k%06d", i), []byte(doc)); err != nil {
			b.Fatal(err)
		}
	}
	// Declare low-selectivity index alphabetically BEFORE high-selectivity index.
	for _, def := range []store.IndexDefinition{
		{Name: "idx_a_status", Paths: []string{"/status"}},
		{Name: "idx_z_user_id", Paths: []string{"/user_id"}},
	} {
		info, err := col.CreateIndex(def)
		if err != nil {
			b.Fatal(err)
		}
		for info.State != store.IndexReady {
			info, err = col.BackfillIndex(def.Name, 0)
			if err != nil {
				b.Fatal(err)
			}
		}
	}
	snap, _ := col.Snapshot()

	cat, err := planner.NewStatisticsCatalog(1, []planner.TableStatistics{
		{
			Table:    "users",
			Rows:     planner.ExactEstimate(totalRows),
			RowBytes: planner.ExactEstimate(48),
			Columns: []planner.ColumnStatistics{
				{
					Path:     "/status",
					Distinct: planner.ExactEstimate(2),
					MostCommon: []planner.ValueFrequency{
						{Value: `"active"`, Frequency: 0.90},
						{Value: `"inactive"`, Frequency: 0.10},
					},
				},
				{Path: "/user_id", Distinct: planner.ExactEstimate(totalRows)},
			},
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	stats, _ := cat.Table("users")

	q := Select(Path("user_id"), Path("payload")).Where(And(
		Cmp("status", Eq, "active"),
		Cmp("user_id", Eq, 42),
	))
	src := FromSnapshot(snap)

	b.Run("Heap_WithoutStats_LowCardFirst", func(b *testing.B) {
		var e Exec
		if err := q.RunInto(&e, src); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := q.RunInto(&e, src); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(e.Workspace.storeIndexProbes), "probes/op")
	})

	b.Run("Heap_WithStats_SelectivityOrderedShortCircuit", func(b *testing.B) {
		e := Exec{Options: ExecOptions{TableStats: stats}}
		if err := q.RunInto(&e, src); err != nil {
			b.Fatal(err)
		}
		if e.Result.RowCount != 1 || e.Workspace.storeIndexProbes != 1 {
			b.Fatalf("rows=%d probes=%d, want 1, 1", e.Result.RowCount, e.Workspace.storeIndexProbes)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := q.RunInto(&e, src); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(e.Workspace.storeIndexProbes), "probes/op")
	})

	// Also benchmark durable non-unique (WithStats vs WithoutStats) and durable unique (structural short-circuit).
	dir := b.TempDir()
	buildDurableBench := func(prefix string, uniqueUserID bool) *durable.Snapshot {
		b.Helper()
		fDur, err := os.CreateTemp(dir, prefix)
		if err != nil {
			b.Fatal(err)
		}
		durCol, err := durable.Create(fDur, durable.Options{
			Indexes: []store.IndexDefinition{
				{Name: "idx_a_status", Paths: []string{"/status"}},
				{Name: "idx_z_user_id", Paths: []string{"/user_id"}, Unique: uniqueUserID},
			},
			Durability: durable.DurabilityBufferedVisible,
		})
		if err != nil {
			fDur.Close()
			b.Fatal(err)
		}
		b.Cleanup(func() {
			_ = durCol.Close()
			_ = fDur.Close()
		})
		const durRows = 8192
		batchSize := durCol.MaxBatchDocuments()
		if batchSize <= 0 || batchSize > 64 {
			batchSize = 64
		}
		for base := 0; base < durRows; base += batchSize {
			end := min(base+batchSize, durRows)
			if err := durCol.Update(func(wb *durable.WriteBatch) error {
				for i := base; i < end; i++ {
					status := "active"
					if i%10 == 0 {
						status = "inactive"
					}
					doc := fmt.Sprintf(`{"status":"%s","user_id":%d,"payload":%d}`, status, i, i*3)
					if err := wb.Put([]byte(fmt.Sprintf("k%06d", i)), []byte(doc)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
		if err := durCol.Flush(); err != nil {
			b.Fatal(err)
		}
		durSnap, err := durCol.Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = durSnap.Close() })
		return durSnap
	}

	durNonUniqSrc := FromFile(buildDurableBench("bench-sel-dur-nonuniq-*", false))
	durUniqSrc := FromFile(buildDurableBench("bench-sel-dur-uniq-*", true))

	b.Run("Durable_WithoutStats_LowCardFirst", func(b *testing.B) {
		e := Exec{Options: ExecOptions{Workers: 1, MemoryBytes: 8 << 20}}
		if err := q.RunInto(&e, durNonUniqSrc); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := q.RunInto(&e, durNonUniqSrc); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(e.Stats.IndexLookups), "lookups/op")
		b.ReportMetric(float64(e.Stats.IndexPostingPages), "posting_pages/op")
	})

	b.Run("Durable_WithStats_SelectivityOrderedShortCircuit", func(b *testing.B) {
		e := Exec{Options: ExecOptions{Workers: 1, MemoryBytes: 8 << 20, TableStats: stats}}
		if err := q.RunInto(&e, durNonUniqSrc); err != nil {
			b.Fatal(err)
		}
		if e.Result.RowCount != 1 || e.Stats.IndexLookups != 1 {
			b.Fatalf("rows=%d lookups=%d, want 1, 1", e.Result.RowCount, e.Stats.IndexLookups)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := q.RunInto(&e, durNonUniqSrc); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(e.Stats.IndexLookups), "lookups/op")
		b.ReportMetric(float64(e.Stats.IndexPostingPages), "posting_pages/op")
	})

	b.Run("Durable_UniqueIndex_StructuralShortCircuit", func(b *testing.B) {
		e := Exec{Options: ExecOptions{Workers: 1, MemoryBytes: 8 << 20}}
		if err := q.RunInto(&e, durUniqSrc); err != nil {
			b.Fatal(err)
		}
		if e.Result.RowCount != 1 || e.Stats.IndexLookups != 1 {
			b.Fatalf("rows=%d lookups=%d, want 1, 1", e.Result.RowCount, e.Stats.IndexLookups)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := q.RunInto(&e, durUniqSrc); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(e.Stats.IndexLookups), "lookups/op")
		b.ReportMetric(float64(e.Stats.IndexPostingPages), "posting_pages/op")
	})
}
