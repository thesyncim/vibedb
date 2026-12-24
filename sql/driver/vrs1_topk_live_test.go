package driver

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func openVRS1TopKTestDB(t testing.TB, ddl string) (*Database, *sql.DB) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "topk.vdb")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	sqlDB := sql.OpenDB(db.connector)
	t.Cleanup(func() { _ = sqlDB.Close() })
	sqlDB.SetMaxOpenConns(1)
	if _, err := sqlDB.Exec(ddl); err != nil {
		t.Fatal(err)
	}
	return db, sqlDB
}

func queryIDs(t *testing.T, sqlDB *sql.DB, q string) []int64 {
	t.Helper()
	rows, err := sqlDB.Query(q)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan %q: %v", q, err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows %q: %v", q, err)
	}
	return ids
}

func TestVRS1LiveTopKInt64Float64TextParity(t *testing.T) {
	db, sqlDB := openVRS1TopKTestDB(t,
		"CREATE TABLE metrics (id BIGINT PRIMARY KEY, val BIGINT, score DOUBLE PRECISION, tag TEXT) USING columnar",
	)

	tags := []string{"delta", "alpha", "charlie", "bravo", "echo"}
	type row struct {
		id    int64
		val   sql.NullInt64
		score sql.NullFloat64
		tag   sql.NullString
	}
	var seed []row
	for start := int64(1); start <= 600; start += 64 {
		end := min(start+63, 600)
		tx, err := sqlDB.Begin()
		if err != nil {
			t.Fatal(err)
		}
		ins, err := tx.Prepare("INSERT INTO metrics (id, val, score, tag) VALUES (?, ?, ?, ?)")
		if err != nil {
			t.Fatal(err)
		}
		for i := start; i <= end; i++ {
			var r row
			r.id = i
			switch {
			case i%17 == 0:
				// NULL across all three columns.
			case i%29 == 0:
				r.val = sql.NullInt64{Int64: 500, Valid: true} // tie!
				r.score = sql.NullFloat64{Float64: math.Copysign(0, -1), Valid: true}
				r.tag = sql.NullString{String: "charlie", Valid: true}
			case i == 101:
				r.val = sql.NullInt64{Int64: -999, Valid: true}
				r.score = sql.NullFloat64{Float64: -1e300, Valid: true}
				r.tag = sql.NullString{String: "aaa", Valid: true}
			case i == 202:
				r.val = sql.NullInt64{Int64: 9999, Valid: true}
				r.score = sql.NullFloat64{Float64: 1e300, Valid: true}
				r.tag = sql.NullString{String: "zzz", Valid: true}
			case i == 303 || i == 404:
				r.val = sql.NullInt64{Int64: 42, Valid: true}
				r.score = sql.NullFloat64{Float64: 0.0, Valid: true}
				r.tag = sql.NullString{String: "mid", Valid: true}
			default:
				v := (i*73)%500 - 150
				r.val = sql.NullInt64{Int64: v, Valid: true}
				r.score = sql.NullFloat64{Float64: float64(v) * 0.5, Valid: true}
				r.tag = sql.NullString{String: tags[int(i)%len(tags)], Valid: true}
			}
			if _, err := ins.Exec(r.id, r.val, r.score, r.tag); err != nil {
				t.Fatal(err)
			}
			seed = append(seed, r)
		}
		_ = ins.Close()
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	idx, err := db.RefreshTableVRS1("metrics")
	if err != nil {
		t.Fatal(err)
	}
	if idx == nil || idx.RowCount != len(seed) {
		t.Fatalf("unexpected VRS1 index: %+v", idx)
	}

	// Verify PostgreSQL exact ordering for every combination of direction & null placement.
	cmpFloatPG := func(a, b float64) int {
		an, bn := math.IsNaN(a), math.IsNaN(b)
		if an && bn {
			return 0
		}
		if an {
			return 1
		}
		if bn {
			return -1
		}
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	}
	expectTopK := func(kind string, desc, nullsFirst bool, k int) []int64 {
		cp := slices.Clone(seed)
		slices.SortFunc(cp, func(a, b row) int {
			var aNull, bNull bool
			var c int
			switch kind {
			case "val":
				aNull, bNull = !a.val.Valid, !b.val.Valid
				if !aNull && !bNull {
					switch {
					case a.val.Int64 < b.val.Int64:
						c = -1
					case a.val.Int64 > b.val.Int64:
						c = 1
					}
				}
			case "score":
				aNull, bNull = !a.score.Valid, !b.score.Valid
				if !aNull && !bNull {
					c = cmpFloatPG(a.score.Float64, b.score.Float64)
				}
			case "tag":
				aNull, bNull = !a.tag.Valid, !b.tag.Valid
				if !aNull && !bNull {
					switch {
					case a.tag.String < b.tag.String:
						c = -1
					case a.tag.String > b.tag.String:
						c = 1
					}
				}
			}
			if aNull != bNull {
				if aNull == nullsFirst {
					return -1
				}
				return 1
			}
			if c != 0 {
				if desc {
					return -c
				}
				return c
			}
			if a.id < b.id {
				return -1
			}
			if a.id > b.id {
				return 1
			}
			return 0
		})
		out := make([]int64, k)
		for i := range k {
			out[i] = cp[i].id
		}
		return out
	}

	const k = 25
	for _, col := range []string{"val", "score", "tag"} {
		for _, desc := range []bool{false, true} {
			dir := "ASC"
			if desc {
				dir = "DESC"
			}
			for _, nf := range []bool{false, true} {
				nullClause := "NULLS LAST"
				if nf {
					nullClause = "NULLS FIRST"
				}
				q := fmt.Sprintf("SELECT id FROM metrics ORDER BY %s %s %s LIMIT %d", col, dir, nullClause, k)
				want := expectTopK(col, desc, nf, k)
				got := queryIDs(t, sqlDB, q)
				if !slices.Equal(got, want) {
					t.Fatalf("%s mismatch:\n  got =%v\n  want=%v", q, got, want)
				}
			}
		}
	}

	// Verify zone-map pruning actually engages on a clustered 10K-row column.
	db2, sqlDB2 := openVRS1TopKTestDB(t,
		"CREATE TABLE clustered (id BIGINT PRIMARY KEY, val BIGINT, note TEXT) USING columnar",
	)
	for start := int64(1); start <= 4096; start += 64 {
		end := min(start+63, 4096)
		tx2, err := sqlDB2.Begin()
		if err != nil {
			t.Fatal(err)
		}
		ins2, err := tx2.Prepare("INSERT INTO clustered (id, val, note) VALUES (?, ?, ?)")
		if err != nil {
			t.Fatal(err)
		}
		for i := start; i <= end; i++ {
			if _, err := ins2.Exec(i, i*10, "payload"); err != nil {
				t.Fatal(err)
			}
		}
		_ = ins2.Close()
		if err := tx2.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	idx2, err := db2.RefreshTableVRS1("clustered")
	if err != nil {
		t.Fatal(err)
	}
	var vc stmtVRS1Cache
	colIdx := 1
	kind, err := idx2.Schema().ColumnKind(colIdx)
	if err != nil {
		t.Fatal(err)
	}
	if !vc.topKCache.ensure(vcPtr(&vc), idx2, colIdx, kind) {
		t.Fatalf("expected topKCache eligible on clustered int64 column")
	}
	winners, stats, err := vc.topKCache.scanner.Scan(nil, vc.topKCache.col, &vc.topKCache.zm, 10, query.OrderSpec{Desc: true, NullsLast: true, TieBreakAsc: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(winners) != 10 || !stats.EarlyStopped || stats.BlocksSkipped == 0 {
		t.Fatalf("expected early stop with skipped blocks, got winners=%d stats=%+v", len(winners), stats)
	}

	// Verify PostgreSQL NaN > +Inf > finite > -Inf, -0.0 == +0.0 ordering
	// directly via DynamicTopKScanner (SQL INSERT rejects non-finite JSON numbers).
	nanVals := []float64{math.Inf(-1), math.Copysign(0, -1), 0.0, 42.0, math.Inf(1), math.NaN(), math.NaN()}
	nanCol := colview.ColView{Kind: colview.ColFloat64, RowCount: len(nanVals), Floats: nanVals}
	var nanZM query.ZoneMapIndex
	var nanSC query.DynamicTopKScanner
	if err := query.BuildZoneMapIndexInto(&nanZM, nanCol, 2); err != nil {
		t.Fatal(err)
	}
	gotDesc, _, err := nanSC.Scan(nil, nanCol, &nanZM, 5, query.OrderSpec{Desc: true, NullsLast: true, TieBreakAsc: true})
	if err != nil {
		t.Fatal(err)
	}
	wantDesc := []uint32{5, 6, 4, 3, 1}
	if !slices.Equal(gotDesc, wantDesc) {
		t.Fatalf("NaN/Inf DESC mismatch: got=%v want=%v", gotDesc, wantDesc)
	}
	gotAsc, _, err := nanSC.Scan(nil, nanCol, &nanZM, 5, query.OrderSpec{Desc: false, NullsLast: true, TieBreakAsc: true})
	if err != nil {
		t.Fatal(err)
	}
	wantAsc := []uint32{0, 1, 2, 3, 4}
	if !slices.Equal(gotAsc, wantAsc) {
		t.Fatalf("NaN/Inf ASC mismatch: got=%v want=%v", gotAsc, wantAsc)
	}
}

func vcPtr(vc *stmtVRS1Cache) *stmtVRS1Cache { return vc }

func TestVRS1LiveTopKZeroAllocsWarm(t *testing.T) {
	if raceDetectorEnabled() {
		t.Skip("skipping AllocsPerRun check under -race")
	}
	db, sqlDB := openVRS1TopKTestDB(t,
		"CREATE TABLE alloc_topk (id BIGINT PRIMARY KEY, val BIGINT, score DOUBLE PRECISION, tag TEXT) USING columnar",
	)
	tags := []string{"a", "b", "c", "d", "e"}
	for start := int64(1); start <= 4096; start += 64 {
		end := min(start+63, 4096)
		tx, err := sqlDB.Begin()
		if err != nil {
			t.Fatal(err)
		}
		ins, err := tx.Prepare("INSERT INTO alloc_topk (id, val, score, tag) VALUES (?, ?, ?, ?)")
		if err != nil {
			t.Fatal(err)
		}
		for i := start; i <= end; i++ {
			if _, err := ins.Exec(i, (i*31)%10000, float64(i)*0.25, tags[i%5]); err != nil {
				t.Fatal(err)
			}
		}
		_ = ins.Close()
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	idx, err := db.RefreshTableVRS1("alloc_topk")
	if err != nil {
		t.Fatal(err)
	}

	var vc stmtVRS1Cache
	var r vrs1Rows
	for _, tc := range []struct {
		name string
		col  int
	}{
		{"int64", 1},
		{"float64", 2},
		{"text", 3},
	} {
		kind, err := idx.Schema().ColumnKind(tc.col)
		if err != nil {
			t.Fatal(err)
		}
		pkKind, err := idx.Schema().ColumnKind(0)
		if err != nil {
			t.Fatal(err)
		}
		plan := vrs1QueryPlan{
			shape:           vrs1ShapeOrderLimit,
			projCols:        []int{0},
			colKinds:        []durable.TypedColumnKind{pkKind},
			hasOrder:        true,
			orderCol:        tc.col,
			orderKind:       kind,
			orderDesc:       true,
			orderNullsFirst: false,
			hasLimit:        true,
		}
		// Warm cache and scratch slices.
		if handled, err := r.tryExecVRS1DynamicTopK(&vc, idx, plan, 0, idx.RowCount, 20); err != nil || !handled {
			t.Fatalf("%s warmup: handled=%v err=%v", tc.name, handled, err)
		}
		allocs := testing.AllocsPerRun(100, func() {
			handled, err := r.tryExecVRS1DynamicTopK(&vc, idx, plan, 0, idx.RowCount, 20)
			if err != nil || !handled {
				t.Fatalf("%s: handled=%v err=%v", tc.name, handled, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s warm allocs/run = %.2f, want 0", tc.name, allocs)
		}
	}
	_ = context.Background()
}

func BenchmarkVRS1LiveTopKDynamicVsFullHeap(b *testing.B) {
	db, sqlDB := openVRS1TopKTestDB(b,
		"CREATE TABLE bench_topk (id BIGINT PRIMARY KEY, val BIGINT, note TEXT) USING columnar",
	)
	const nRows = 16384
	for start := int64(1); start <= nRows; start += 64 {
		end := min(start+63, nRows)
		tx, err := sqlDB.Begin()
		if err != nil {
			b.Fatal(err)
		}
		ins, err := tx.Prepare("INSERT INTO bench_topk (id, val, note) VALUES (?, ?, ?)")
		if err != nil {
			b.Fatal(err)
		}
		for i := start; i <= end; i++ {
			if _, err := ins.Exec(i, i*10, "payload-data-item"); err != nil {
				b.Fatal(err)
			}
		}
		_ = ins.Close()
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
	idx, err := db.RefreshTableVRS1("bench_topk")
	if err != nil {
		b.Fatal(err)
	}
	var vc stmtVRS1Cache
	var r vrs1Rows
	kind, err := idx.Schema().ColumnKind(1)
	if err != nil {
		b.Fatal(err)
	}
	pkKind, err := idx.Schema().ColumnKind(0)
	if err != nil {
		b.Fatal(err)
	}
	cb, _, _, err := vc.ensureCachedWorkCol(idx, 1, kind)
	if err != nil {
		b.Fatal(err)
	}
	plan := vrs1QueryPlan{
		shape:           vrs1ShapeOrderLimit,
		projCols:        []int{0},
		colKinds:        []durable.TypedColumnKind{pkKind},
		hasOrder:        true,
		orderCol:        1,
		orderKind:       kind,
		orderDesc:       true,
		orderNullsFirst: false,
		hasLimit:        true,
	}

	b.Run("DynamicTopK_ZoneMap", func(b *testing.B) {
		_, _ = r.tryExecVRS1DynamicTopK(&vc, idx, plan, 0, idx.RowCount, 20)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if handled, err := r.tryExecVRS1DynamicTopK(&vc, idx, plan, 0, idx.RowCount, 20); err != nil || !handled {
				b.Fatalf("handled=%v err=%v", handled, err)
			}
		}
	})
	b.Run("FullHeapNoZoneMap", func(b *testing.B) {
		_ = r.topKInt64NoNull(cb.ints, 0, idx.RowCount, 20, true)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			rows := r.topKInt64NoNull(cb.ints, 0, idx.RowCount, 20, true)
			if err := r.prepareSelectedOutput(idx, plan, rows); err != nil {
				b.Fatal(err)
			}
		}
	})
}
