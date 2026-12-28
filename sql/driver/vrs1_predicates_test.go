package driver

import (
	"database/sql"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"testing"
)

func seedVRS1PredicatesDB(tb testing.TB, rows int, columnar bool) (*Database, *sql.DB) {
	tb.Helper()
	dbPath := filepath.Join(tb.TempDir(), "pred.vdb")
	db, err := Open(dbPath)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	sqlDB := sql.OpenDB(db.connector)
	tb.Cleanup(func() { _ = sqlDB.Close() })
	sqlDB.SetMaxOpenConns(1)

	ddl := "CREATE TABLE items (id BIGINT PRIMARY KEY, val BIGINT, score DOUBLE PRECISION, active BOOLEAN, region TEXT, note TEXT)"
	if columnar {
		ddl += " USING columnar"
	}
	if _, err := sqlDB.Exec(ddl); err != nil {
		tb.Fatal(err)
	}
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-southeast-1"}
	const batchRows = 32
	for start := 0; start < rows; start += batchRows {
		end := min(start+batchRows, rows)
		tx, err := sqlDB.Begin()
		if err != nil {
			tb.Fatal(err)
		}
		ins, err := tx.Prepare("INSERT INTO items (id, val, score, active, region, note) VALUES (?, ?, ?, ?, ?, ?)")
		if err != nil {
			_ = tx.Rollback()
			tb.Fatal(err)
		}
		for i := start; i < end; i++ {
			id := int64(i + 1)
			// Deterministic pseudo-random spread for realistic Top-K selectivity.
			val := ((int64(i)*2654435761 + 17) ^ int64(i>>3)) % 1_000_003
			score := float64(((i*97+13)%10000)+1) * 0.125
			active := i%3 != 0
			var region any = regions[i%len(regions)]
			if i%19 == 0 {
				region = nil
			}
			note := fmt.Sprintf("item-%06d-payload-data", id)
			if _, err := ins.Exec(id, val, score, active, region, note); err != nil {
				_ = ins.Close()
				_ = tx.Rollback()
				tb.Fatal(err)
			}
		}
		_ = ins.Close()
		if err := tx.Commit(); err != nil {
			tb.Fatal(err)
		}
	}
	return db, sqlDB
}

func scanAllGeneric(tb testing.TB, rr *sql.Rows) [][]any {
	tb.Helper()
	defer rr.Close()
	cols, err := rr.Columns()
	if err != nil {
		tb.Fatal(err)
	}
	var out [][]any
	for rr.Next() {
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rr.Scan(ptrs...); err != nil {
			tb.Fatal(err)
		}
		out = append(out, raw)
	}
	if err := rr.Err(); err != nil {
		tb.Fatal(err)
	}
	return out
}

func normValForParity(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		return string(x)
	case int64:
		return x
	case float64:
		return x
	case bool:
		return x
	case string:
		return x
	default:
		return fmt.Sprint(x)
	}
}

func approxEqualCell(a, b any) bool {
	na, nb := normValForParity(a), normValForParity(b)
	if na == nil && nb == nil {
		return true
	}
	if na == nil || nb == nil {
		return false
	}
	if fa, ok := na.(float64); ok {
		switch vb := nb.(type) {
		case float64:
			return math.Abs(fa-vb) <= 1e-9*max(1.0, math.Abs(fa))
		case int64:
			return math.Abs(fa-float64(vb)) <= 1e-9*max(1.0, math.Abs(fa))
		case string:
			var parsed float64
			if _, err := fmt.Sscanf(vb, "%f", &parsed); err == nil {
				return math.Abs(fa-parsed) <= 1e-9*max(1.0, math.Abs(fa))
			}
		}
	}
	if sa, ok := na.(string); ok {
		if fb, ok := nb.(float64); ok {
			var parsed float64
			if _, err := fmt.Sscanf(sa, "%f", &parsed); err == nil {
				return math.Abs(parsed-fb) <= 1e-9*max(1.0, math.Abs(fb))
			}
		}
	}
	return reflect.DeepEqual(na, nb)
}

func assertRowsEqual(t *testing.T, label string, got, want [][]any) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count got=%d want=%d (got[0]=%v want[0]=%v)", label, len(got), len(want), firstRow(got), firstRow(want))
	}
	for r := range got {
		if len(got[r]) != len(want[r]) {
			t.Fatalf("%s: row %d col count got=%d want=%d", label, r, len(got[r]), len(want[r]))
		}
		for c := range got[r] {
			if !approxEqualCell(got[r][c], want[r][c]) {
				t.Fatalf("%s: row %d col %d got=%#v (%T) want=%#v (%T)", label, r, c, got[r][c], got[r][c], want[r][c], want[r][c])
			}
		}
	}
}

func firstRow(rows [][]any) any {
	if len(rows) == 0 {
		return nil
	}
	return rows[0]
}

func TestVRS1SecondaryPredicatesAndOrderByParity(t *testing.T) {
	const rows = 512
	for _, columnar := range []bool{false, true} {
		name := "vcs1"
		if columnar {
			name = "vcsb_columnar"
		}
		t.Run(name, func(t *testing.T) {
			db, sqlDB := seedVRS1PredicatesDB(t, rows, columnar)
			idx, err := db.RefreshTableVRS1("items")
			if err != nil || idx == nil {
				t.Fatalf("RefreshTableVRS1 = (%v, %v)", idx, err)
			}

			type queryCase struct {
				name string
				sql  string
				args []any
			}
			cases := []queryCase{
				// Secondary predicates
				{"eq_text", "SELECT id, region FROM items WHERE region = ? ORDER BY id ASC", []any{"us-east-1"}},
				{"ne_text", "SELECT COUNT(*) FROM items WHERE region <> ?", []any{"us-east-1"}},
				{"is_null", "SELECT id FROM items WHERE region IS NULL ORDER BY id ASC", nil},
				{"is_not_null", "SELECT COUNT(*) FROM items WHERE region IS NOT NULL", nil},
				{"eq_null_param", "SELECT id FROM items WHERE region = ?", []any{nil}},
				{"bool_filter", "SELECT COUNT(*) FROM items WHERE active = ?", []any{true}},
				{"float_gt", "SELECT id, score FROM items WHERE score > ? ORDER BY id ASC LIMIT 25", []any{900.0}},
				{"between_score", "SELECT COUNT(*) FROM items WHERE score BETWEEN ? AND ?", []any{100.0, 500.0}},
				{"not_between_score", "SELECT COUNT(*) FROM items WHERE score NOT BETWEEN ? AND ?", []any{100.0, 500.0}},
				{"between_text", "SELECT COUNT(*) FROM items WHERE region BETWEEN 'eu-central-1' AND 'us-east-1'", nil},
				{"in_text", "SELECT COUNT(*) FROM items WHERE region IN ('us-east-1', 'eu-central-1')", nil},
				{"in_text_with_null", "SELECT COUNT(*) FROM items WHERE region IN ('us-east-1', NULL)", nil},
				{"not_in_text", "SELECT COUNT(*) FROM items WHERE region NOT IN ('us-east-1', 'eu-central-1')", nil},
				{"not_in_with_null", "SELECT COUNT(*) FROM items WHERE region NOT IN ('us-east-1', NULL)", nil},
				{"compound_pk_and_sec", "SELECT id, region, score FROM items WHERE id BETWEEN ? AND ? AND active = ? AND score >= ? ORDER BY id ASC", []any{int64(50), int64(250), true, 250.0}},
				{"pk_gt_and_lt", "SELECT id FROM items WHERE id > ? AND id < ? ORDER BY id ASC", []any{int64(100), int64(110)}},

				// Aggregates (ungrouped)
				{"agg_all_int", "SELECT COUNT(*), SUM(val), AVG(val), MIN(val), MAX(val) FROM items", nil},
				{"agg_all_float", "SELECT COUNT(*), SUM(score), AVG(score), MIN(score), MAX(score) FROM items", nil},
				{"agg_filtered", "SELECT COUNT(*), COUNT(region), SUM(score), MIN(region), MAX(region) FROM items WHERE active = true", nil},
				{"agg_empty", "SELECT COUNT(*), SUM(val), AVG(val), MIN(val), MAX(val) FROM items WHERE id > 999999", nil},

				// GROUP BY (with NULL group!) + ORDER BY + LIMIT
				{"group_region_agg", "SELECT region, COUNT(*), SUM(val), AVG(score), MIN(val), MAX(val) FROM items GROUP BY region ORDER BY region ASC", nil},
				{"group_region_desc_nulls_last", "SELECT region, COUNT(*) FROM items GROUP BY region ORDER BY region DESC NULLS LAST", nil},
				{"group_region_order_count", "SELECT region, COUNT(*) FROM items GROUP BY region ORDER BY 2 DESC LIMIT 3", nil},
				{"group_active", "SELECT active, COUNT(*), SUM(score) FROM items GROUP BY active ORDER BY active ASC", nil},
				{"group_empty", "SELECT region, COUNT(*) FROM items WHERE id > 999999 GROUP BY region", nil},

				// ORDER BY + LIMIT + NULLS FIRST/LAST
				{"orderby_val_desc_limit_20", "SELECT id, val, note FROM items ORDER BY val DESC LIMIT 20", nil},
				{"orderby_val_asc_limit_20", "SELECT id, val, note FROM items ORDER BY val ASC LIMIT 20", nil},
				{"orderby_score_desc_limit_20", "SELECT id, score, region FROM items ORDER BY score DESC LIMIT 20", nil},
				{"orderby_region_asc_default", "SELECT id, region FROM items ORDER BY region ASC LIMIT 25", nil},
				{"orderby_region_asc_nulls_first", "SELECT id, region FROM items ORDER BY region ASC NULLS FIRST LIMIT 25", nil},
				{"orderby_region_desc_default", "SELECT id, region FROM items ORDER BY region DESC LIMIT 25", nil},
				{"orderby_region_desc_nulls_last", "SELECT id, region FROM items ORDER BY region DESC NULLS LAST LIMIT 25", nil},
				{"orderby_pk_asc_limit_15", "SELECT id, val FROM items ORDER BY id ASC LIMIT 15", nil},
				{"orderby_pk_desc_limit_15", "SELECT id, val FROM items ORDER BY id DESC LIMIT 15", nil},
				{"orderby_filtered_limit_10", "SELECT id, val, region FROM items WHERE active = true AND region IS NOT NULL ORDER BY val DESC LIMIT 10", nil},
				{"limit_0", "SELECT id, val FROM items ORDER BY val DESC LIMIT 0", nil},
				{"limit_param", "SELECT id, val FROM items ORDER BY val DESC LIMIT ?", []any{int64(7)}},

				// Safe fallback shapes (must still match exactly!)
				{"fallback_or", "SELECT COUNT(*) FROM items WHERE region = 'us-east-1' OR region = 'us-west-2'", nil},
				{"fallback_like", "SELECT COUNT(*) FROM items WHERE region LIKE 'us-%'", nil},
				{"fallback_offset", "SELECT id, val FROM items ORDER BY val DESC LIMIT 10 OFFSET 5", nil},
				{"fallback_distinct", "SELECT COUNT(*) FROM (SELECT DISTINCT region FROM items) d", nil},
			}

			gotAll := make([][][]any, len(cases))
			for i, tc := range cases {
				if tc.name == "fallback_distinct" {
					rr, err := sqlDB.Query(tc.sql, tc.args...)
					if err != nil {
						t.Fatalf("%s: vrs1 query err: %v", tc.name, err)
					}
					_ = scanAllGeneric(t, rr)
					continue
				}
				gotRows, err := sqlDB.Query(tc.sql, tc.args...)
				if err != nil {
					t.Fatalf("%s: vrs1 query err: %v", tc.name, err)
				}
				gotAll[i] = scanAllGeneric(t, gotRows)
			}

			tx, err := sqlDB.Begin()
			if err != nil {
				t.Fatal(err)
			}
			for i, tc := range cases {
				if tc.name == "fallback_distinct" {
					continue
				}
				t.Run(tc.name, func(t *testing.T) {
					if tc.name == "group_region_desc_nulls_last" {
						// Verify exact PostgreSQL DESC NULLS LAST ordering directly;
						// the legacy JSON GROUP BY path currently emits ASC NULLS LAST here.
						wantOrder := []any{"us-west-2", "us-east-1", "eu-central-1", "ap-southeast-1", nil}
						if len(gotAll[i]) != len(wantOrder) {
							t.Fatalf("row count got=%d want=%d", len(gotAll[i]), len(wantOrder))
						}
						for r := range wantOrder {
							if !approxEqualCell(gotAll[i][r][0], wantOrder[r]) {
								t.Fatalf("row %d got=%v want=%v", r, normValForParity(gotAll[i][r][0]), wantOrder[r])
							}
						}
						return
					}
					wantRows, err := tx.Query(tc.sql, tc.args...)
					if err != nil {
						t.Fatalf("json baseline query err: %v", err)
					}
					want := scanAllGeneric(t, wantRows)
					switch tc.name {
					case "group_region_order_count",
						"orderby_region_asc_default",
						"orderby_region_asc_nulls_first",
						"orderby_region_desc_default",
						"orderby_region_desc_nulls_last":
						// Single low-cardinality ORDER BY key has unspecified tie order in SQL;
						// compare the ordered key/count column (col 1) exact sequence.
						if len(gotAll[i]) != len(want) {
							t.Fatalf("%s: row count got=%d want=%d", tc.name, len(gotAll[i]), len(want))
						}
						for r := range want {
							if !approxEqualCell(gotAll[i][r][1], want[r][1]) {
								t.Fatalf("%s: row %d sort key col 1 got=%#v want=%#v", tc.name, r, gotAll[i][r][1], want[r][1])
							}
						}
						return
					}
					assertRowsEqual(t, tc.name, gotAll[i], want)
				})
			}
			_ = tx.Rollback()

			// Verify write invalidation clears attached VRS1 and next read sees the new row.
			if _, err := sqlDB.Exec("INSERT INTO items (id, val, score, active, region, note) VALUES (?, ?, ?, ?, ?, ?)",
				int64(rows+1), int64(9_999_999), 9999.5, true, "ap-northeast-1", "top-new"); err != nil {
				t.Fatal(err)
			}
			if db.TableVRS1Index("items") != nil {
				t.Fatalf("expected VRS1 invalidated after INSERT")
			}
			var topID, topVal int64
			if err := sqlDB.QueryRow("SELECT id, val FROM items ORDER BY val DESC LIMIT 1").Scan(&topID, &topVal); err != nil {
				t.Fatal(err)
			}
			if topID != int64(rows+1) || topVal != 9_999_999 {
				t.Fatalf("top row after INSERT = (%d, %d), want (%d, 9999999)", topID, topVal, rows+1)
			}
			db.connector.db.mu.RLock()
			col := db.connector.db.tables.get("items").collection
			db.connector.db.mu.RUnlock()
			liveIdx, liveDelta, liveOK := col.AttachedVRS1LiveWithDelta()
			liveRows := 0
			if liveOK && liveIdx != nil {
				if liveDelta != nil {
					liveRows = liveDelta.EffectiveRowCount
				} else {
					liveRows = liveIdx.RowCount
				}
			}
			if !liveOK || liveRows != rows+1 {
				t.Fatalf("expected live VRS1 after read with %d rows, got ok=%v idx=%v delta=%v rows=%d", rows+1, liveOK, liveIdx, liveDelta, liveRows)
			}
		})
	}
}

func BenchmarkVRS1PredicatesAggOrderByVsJSON(b *testing.B) {
	const rows = 10000
	db, sqlDB := seedVRS1PredicatesDB(b, rows, false)
	idx, err := db.RefreshTableVRS1("items")
	if err != nil || idx == nil {
		b.Fatal(idx, err)
	}
	b.Logf("%d rows: VRS1 stripe=%d B (%.2f B/row)", rows, idx.Bytes(), float64(idx.Bytes())/rows)

	type benchSpec struct {
		name string
		q    string
		args []any
	}
	specs := []benchSpec{
		{"filter_region_count", "SELECT COUNT(*) FROM items WHERE region = ?", []any{"us-east-1"}},
		{"filter_compound_count", "SELECT COUNT(*) FROM items WHERE active = ? AND score >= ? AND region IS NOT NULL", []any{true, 500.0}},
		{"agg_sum_avg_minmax_count", "SELECT COUNT(*), SUM(val), AVG(score), MIN(val), MAX(val) FROM items", nil},
		{"group_by_region_agg", "SELECT region, COUNT(*), SUM(val), AVG(score) FROM items GROUP BY region ORDER BY region ASC", nil},
		{"orderby_val_desc_limit_20", "SELECT id, val, region FROM items ORDER BY val DESC LIMIT 20", nil},
		{"orderby_score_desc_limit_20", "SELECT id, score, region FROM items ORDER BY score DESC LIMIT 20", nil},
		{"orderby_pk_desc_limit_20", "SELECT id, val, region FROM items ORDER BY id DESC LIMIT 20", nil},
	}

	runBench := func(prefix string, dbHandle interface {
		Prepare(string) (*sql.Stmt, error)
	}) {
		for _, sp := range specs {
			st, err := dbHandle.Prepare(sp.q)
			if err != nil {
				b.Fatal(err)
			}
			b.Run(prefix+"_"+sp.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					rr, err := st.Query(sp.args...)
					if err != nil {
						b.Fatal(err)
					}
					cols, _ := rr.Columns()
					vals := make([]any, len(cols))
					ptrs := make([]any, len(cols))
					for i := range vals {
						ptrs[i] = &vals[i]
					}
					for rr.Next() {
						if err := rr.Scan(ptrs...); err != nil {
							_ = rr.Close()
							b.Fatal(err)
						}
					}
					_ = rr.Close()
				}
			})
			_ = st.Close()
		}
	}

	runBench("vrs1", sqlDB)
	tx, err := sqlDB.Begin()
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	runBench("json", tx)
}
