package driver

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func seedRuntimeFastPathDB(tb testing.TB, withTSVector bool, withGIN bool, rows int) (*Database, *sql.DB, string) {
	tb.Helper()
	dbPath := filepath.Join(tb.TempDir(), "runtime_fastpath.vdb")
	db, err := Open(dbPath)
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	sqlDB := sql.OpenDB(db.connector)
	tb.Cleanup(func() { _ = sqlDB.Close() })
	sqlDB.SetMaxOpenConns(1)

	var ddl string
	if withTSVector {
		ddl = `CREATE TABLE items (
			id BIGINT PRIMARY KEY,
			grp BIGINT NOT NULL,
			val BIGINT NOT NULL,
			score DOUBLE PRECISION NOT NULL,
			active BOOLEAN NOT NULL,
			region TEXT,
			body TEXT NOT NULL,
			tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED
		)`
	} else {
		ddl = `CREATE TABLE items (
			id BIGINT PRIMARY KEY,
			grp BIGINT NOT NULL,
			val BIGINT NOT NULL,
			score DOUBLE PRECISION NOT NULL,
			active BOOLEAN NOT NULL,
			region TEXT,
			body TEXT NOT NULL
		)`
	}
	if _, err := sqlDB.Exec(ddl); err != nil {
		tb.Fatalf("create table: %v", err)
	}
	if withTSVector && withGIN {
		if _, err := sqlDB.Exec(`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`); err != nil {
			tb.Fatalf("create gin index: %v", err)
		}
	}

	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-southeast-1"}
	const batchRows = 50
	for start := 0; start < rows; start += batchRows {
		end := min(start+batchRows, rows)
		tx, err := sqlDB.Begin()
		if err != nil {
			tb.Fatalf("begin: %v", err)
		}
		var sb strings.Builder
		sb.WriteString(`INSERT INTO items (id, grp, val, score, active, region, body) VALUES `)
		for i := start; i < end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			id := int64(i + 1)
			grp := int64(i % 50)
			val := int64((i*73 + 19) % 10000)
			score := float64((i%100)*4+1) * 0.25
			active := i%2 == 0
			regionSQL := "'" + regions[i%len(regions)] + "'"
			if i%17 == 0 {
				regionSQL = "NULL"
			}
			var body string
			switch {
			case i%40 == 0:
				body = "consensus raft quorum durability leader election"
			case i%10 == 0:
				body = "paxos consensus state machine replication"
			case i%7 == 0:
				body = "raft log compaction wal fsync"
			case i%19 == 0:
				body = "unicode café résumé naive"
			default:
				body = "columnar vector scan predicate pushdown"
			}
			fmt.Fprintf(&sb, "(%d, %d, %d, %.4f, %t, %s, '%s')", id, grp, val, score, active, regionSQL, body)
		}
		if _, err := tx.Exec(sb.String()); err != nil {
			_ = tx.Rollback()
			tb.Fatalf("insert batch %d: %v", start, err)
		}
		if err := tx.Commit(); err != nil {
			tb.Fatalf("commit: %v", err)
		}
	}
	return db, sqlDB, dbPath
}

func TestRuntimeQueryIntoVRS1JoinParity(t *testing.T) {
	ctx := context.Background()
	db, sqlDB := seedVRS1JoinDB(t, 2000, 400, 25, false)
	for _, tbl := range []string{"orders", "items", "categories"} {
		if _, err := db.RefreshTableVRS1(tbl); err != nil {
			t.Fatal(err)
		}
	}

	fastSess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer fastSess.Close()

	// Explicit transaction bypasses VRS1Join fast path while preserving query.Cell types.
	refSess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer refSess.Close()
	if err := refSess.Begin(ctx, TxOptions{Isolation: IsolationReadCommitted}); err != nil {
		t.Fatal(err)
	}
	defer refSess.Rollback(ctx)

	run := func(sess *Session, sqlText string, args []any, checkSnap bool) ([][]capturedCell, []string) {
		t.Helper()
		p, err := sess.Prepare(ctx, sqlText)
		if err != nil {
			t.Fatalf("Prepare(%s): %v", sqlText, err)
		}
		defer p.Close()
		var cur Cursor
		if err := p.QueryInto(ctx, args, &cur); err != nil {
			t.Fatalf("QueryInto(%s): %v", sqlText, err)
		}
		defer cur.Close()
		if checkSnap {
			snap := cur.Snapshot()
			snapCount := 0
			for snap.Next() {
				snapCount++
			}
			got, cols := captureCursorRows(t, &cur)
			if snapCount != len(got) {
				t.Fatalf("%s: snapshot rows=%d cursor rows=%d", sqlText, snapCount, len(got))
			}
			return got, cols
		}
		return captureCursorRows(t, &cur)
	}

	cases := []struct {
		name string
		sql  string
		args []any
	}{
		{"3way_sum_limit", `SELECT c.name, SUM(o.amount) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 2 DESC LIMIT 10`, nil},
		{"3way_all_aggs", `SELECT c.name, COUNT(*), COUNT(o.amount), SUM(o.amount), AVG(o.amount), MIN(o.amount), MAX(o.amount) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 1 ASC NULLS FIRST`, nil},
		{"3way_filters", `SELECT c.name, SUM(o.amount), COUNT(*) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id WHERE o.amount > $1 AND i.active = true AND c.tier IN (1, 3, 5) GROUP BY c.name ORDER BY 2 DESC LIMIT 5`, []any{int64(2500)}},
		{"2way_bool_groupby", `SELECT i.active, COUNT(*), SUM(o.amount), AVG(i.price) FROM orders o INNER JOIN items i ON o.item_id = i.id GROUP BY i.active ORDER BY 1 ASC`, nil},
		{"ungrouped_3way", `SELECT COUNT(*), SUM(o.amount), AVG(o.amount), MIN(o.qty), MAX(o.qty) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id`, nil},
		{"ungrouped_empty", `SELECT COUNT(*), SUM(o.amount), AVG(o.amount) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id WHERE o.amount < 0`, nil},
		{"dim_agg_general", `SELECT c.name, SUM(i.price), COUNT(*) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 2 DESC`, nil},
	}
	for _, qc := range cases {
		want, wantCols := run(refSess, qc.sql, qc.args, false)
		got, gotCols := run(fastSess, qc.sql, qc.args, true)
		if len(gotCols) != len(wantCols) {
			t.Fatalf("%s: cols got=%v want=%v", qc.name, gotCols, wantCols)
		}
		assertCapturedEqual(t, qc.name, got, want)
	}

	// Verify write invalidation is live through Prepared.QueryInto.
	if _, err := sqlDB.Exec("INSERT INTO orders (id, item_id, amount, qty, discount, note) VALUES (99999, 2, 500000, 1, 0.0, 'fresh')"); err != nil {
		t.Fatal(err)
	}
	_ = refSess.Rollback(ctx)
	if err := refSess.Begin(ctx, TxOptions{Isolation: IsolationReadCommitted}); err != nil {
		t.Fatal(err)
	}
	qMut := `SELECT c.name, SUM(o.amount), COUNT(*) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 2 DESC LIMIT 10`
	want, _ := run(refSess, qMut, nil, false)
	got, _ := run(fastSess, qMut, nil, true)
	assertCapturedEqual(t, "after_insert", got, want)
}

func TestRuntimeQueryIntoVRS1JoinZeroAllocs(t *testing.T) {
	ctx := context.Background()
	db, _ := seedVRS1JoinDB(t, 2000, 400, 25, false)
	for _, tbl := range []string{"orders", "items", "categories"} {
		if _, err := db.RefreshTableVRS1(tbl); err != nil {
			t.Fatal(err)
		}
	}
	fastSess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer fastSess.Close()
	q := `SELECT c.name, SUM(o.amount) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 2 DESC LIMIT 10`
	p, err := fastSess.Prepare(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var cur Cursor
	warm := func() {
		if err := p.QueryInto(ctx, nil, &cur); err != nil {
			t.Fatal(err)
		}
		for cur.Next() {
		}
		_ = cur.Close()
	}
	for range 5 {
		warm()
	}
	if allocs := testing.AllocsPerRun(50, warm); allocs != 0 {
		t.Fatalf("expected 0 allocs/run warm on live Prepared.QueryInto VRS1Join, got %.2f", allocs)
	}
}

func TestVRS1PointRangeCacheInvalidationAndZeroAllocs(t *testing.T) {
	ctx := context.Background()
	db, sqlDB, _ := seedRuntimeFastPathDB(t, false, false, 1000)
	if _, err := db.RefreshTableVRS1("items"); err != nil {
		t.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	pPoint, err := sess.Prepare(ctx, "SELECT id, grp, val, score, active, region, body FROM items WHERE id = $1")
	if err != nil {
		t.Fatal(err)
	}
	defer pPoint.Close()
	pRange, err := sess.Prepare(ctx, "SELECT id, val, score, active, region FROM items WHERE id BETWEEN $1 AND $2")
	if err != nil {
		t.Fatal(err)
	}
	defer pRange.Close()

	var cur Cursor
	pointArgs := []any{int64(42)}
	rangeArgs := []any{int64(100), int64(163)}
	// Verify 0.00 allocs/run warm on both point_select and range_between_64r.
	pointOnce := func() {
		if err := pPoint.QueryInto(ctx, pointArgs, &cur); err != nil {
			t.Fatal(err)
		}
		for cur.Next() {
		}
		_ = cur.Close()
	}
	rangeOnce := func() {
		if err := pRange.QueryInto(ctx, rangeArgs, &cur); err != nil {
			t.Fatal(err)
		}
		for cur.Next() {
		}
		_ = cur.Close()
	}
	for range 5 {
		pointOnce()
		rangeOnce()
	}
	if a := testing.AllocsPerRun(100, pointOnce); a != 0 {
		t.Fatalf("point_select warm allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(100, rangeOnce); a != 0 {
		t.Fatalf("range_between_64r warm allocs = %.2f, want 0", a)
	}

	// Mutate row 42 and row 100 and verify instant cache invalidation.
	if _, err := sqlDB.Exec("UPDATE items SET val = 777777, body = 'updated-row-42' WHERE id = 42"); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.Exec("UPDATE items SET val = 888888 WHERE id = 100"); err != nil {
		t.Fatal(err)
	}
	if err := pPoint.QueryInto(ctx, []any{int64(42)}, &cur); err != nil {
		t.Fatal(err)
	}
	rows, _ := captureCursorRows(t, &cur)
	_ = cur.Close()
	if len(rows) != 1 || rows[0][2].i64 != 777777 || rows[0][6].str != "updated-row-42" {
		t.Fatalf("point_select stale after update: %+v", rows)
	}

	if err := pRange.QueryInto(ctx, []any{int64(100), int64(100)}, &cur); err != nil {
		t.Fatal(err)
	}
	rows, _ = captureCursorRows(t, &cur)
	_ = cur.Close()
	if len(rows) != 1 || rows[0][1].i64 != 888888 {
		t.Fatalf("range_between stale after update: %+v", rows)
	}
}

func BenchmarkRuntimeQueryIntoVRS1Join(b *testing.B) {
	ctx := context.Background()
	db, _ := seedVRS1JoinDB(b, 20000, 10000, 200, false)
	for _, tbl := range []string{"orders", "items", "categories"} {
		if _, err := db.RefreshTableVRS1(tbl); err != nil {
			b.Fatal(err)
		}
	}
	q := `SELECT c.name, SUM(o.amount) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 2 DESC LIMIT 10`

	b.Run("baseline-explicit-tx", func(b *testing.B) {
		sess, err := db.NewSession(ctx)
		if err != nil {
			b.Fatal(err)
		}
		defer sess.Close()
		if err := sess.Begin(ctx, TxOptions{Isolation: IsolationReadCommitted}); err != nil {
			b.Fatal(err)
		}
		defer sess.Rollback(ctx)
		p, err := sess.Prepare(ctx, q)
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		var cur Cursor
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := p.QueryInto(ctx, nil, &cur); err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
			_ = cur.Close()
		}
	})

	b.Run("vrs1-join-live", func(b *testing.B) {
		sess, err := db.NewSession(ctx)
		if err != nil {
			b.Fatal(err)
		}
		defer sess.Close()
		p, err := sess.Prepare(ctx, q)
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		var cur Cursor
		if err := p.QueryInto(ctx, nil, &cur); err != nil {
			b.Fatal(err)
		}
		for cur.Next() {
		}
		_ = cur.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := p.QueryInto(ctx, nil, &cur); err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
			_ = cur.Close()
		}
	})
}

type capturedCell struct {
	kind query.ValueType
	i64  int64
	f64  float64
	bol  bool
	str  string
}

func captureCursorRows(tb testing.TB, cur *Cursor) ([][]capturedCell, []string) {
	tb.Helper()
	cols := append([]string(nil), cur.Columns()...)
	ncols := len(cols)
	var out [][]capturedCell
	for cur.Next() {
		row := make([]capturedCell, ncols)
		for c := range ncols {
			cell := cur.Cell(c)
			cc := capturedCell{kind: cell.Kind()}
			switch cell.Kind() {
			case query.TypeNull:
			case query.TypeBool:
				cc.bol, _ = cell.Bool()
			case query.TypeNumber:
				if v, ok := cell.Int64(); ok {
					cc.i64 = v
				} else {
					cc.f64, _ = cell.Float64()
				}
			case query.TypeString:
				raw, _ := cell.TextBytes()
				cc.str = string(raw)
			default:
				cc.str = string(cell.JSON())
			}
			row[c] = cc
		}
		out = append(out, row)
	}
	return out, cols
}

func assertCapturedEqual(t *testing.T, label string, got, want [][]capturedCell) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count got=%d want=%d", label, len(got), len(want))
	}
	for r := range want {
		if len(got[r]) != len(want[r]) {
			t.Fatalf("%s: row %d col count got=%d want=%d", label, r, len(got[r]), len(want[r]))
		}
		for c := range want[r] {
			g, w := got[r][c], want[r][c]
			if g.kind != w.kind {
				t.Fatalf("%s: row %d col %d kind got=%v want=%v (got=%+v want=%+v)", label, r, c, g.kind, w.kind, g, w)
			}
			switch g.kind {
			case query.TypeBool:
				if g.bol != w.bol {
					t.Fatalf("%s: row %d col %d bool got=%v want=%v", label, r, c, g.bol, w.bol)
				}
			case query.TypeNumber:
				if g.i64 != w.i64 || math.Abs(g.f64-w.f64) > 1e-9 {
					// Compare numeric value if one is int and one is float.
					gf := float64(g.i64)
					if g.f64 != 0 {
						gf = g.f64
					}
					wf := float64(w.i64)
					if w.f64 != 0 {
						wf = w.f64
					}
					if math.Abs(gf-wf) > 1e-9 {
						t.Fatalf("%s: row %d col %d num got=%+v want=%+v", label, r, c, g, w)
					}
				}
			default:
				if g.str != w.str {
					t.Fatalf("%s: row %d col %d str got=%q want=%q", label, r, c, g.str, w.str)
				}
			}
		}
	}
}

func TestRuntimeQueryIntoVRS1AndBP128Parity(t *testing.T) {
	ctx := context.Background()
	const rows = 1000
	db, sqlDB, _ := seedRuntimeFastPathDB(t, true, true, rows)

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	// Helper to run via Prepared.QueryInto (same path as pgwire/backend.go:821).
	runQueryInto := func(sqlText string, args []any, checkSnap bool) ([][]capturedCell, []string) {
		t.Helper()
		p, err := sess.Prepare(ctx, sqlText)
		if err != nil {
			t.Fatalf("Prepare(%s): %v", sqlText, err)
		}
		defer p.Close()
		var cur Cursor
		if err := p.QueryInto(ctx, args, &cur); err != nil {
			t.Fatalf("QueryInto(%s): %v", sqlText, err)
		}
		defer cur.Close()
		if checkSnap {
			snap := cur.Snapshot()
			snapCount := 0
			for snap.Next() {
				snapCount++
			}
			got, cols := captureCursorRows(t, &cur)
			if snapCount != len(got) {
				t.Fatalf("%s: snapshot rows=%d cursor rows=%d", sqlText, snapCount, len(got))
			}
			return got, cols
		}
		return captureCursorRows(t, &cur)
	}

	queries := []struct {
		name string
		sql  string
		args []any
	}{
		{"count_all", "SELECT COUNT(*) FROM items", nil},
		{"point_pk", "SELECT id, grp, val, score, active, region, body FROM items WHERE id = $1", []any{int64(42)}},
		{"point_pk_unicode", "SELECT id, body FROM items WHERE id = $1", []any{int64(20)}},
		{"point_pk_null_region", "SELECT id, region, body FROM items WHERE id = $1", []any{int64(18)}},
		{"point_pk_miss", "SELECT id, val FROM items WHERE id = $1", []any{int64(999999)}},
		{"range_pk_64", "SELECT id, val, score, active, region FROM items WHERE id BETWEEN $1 AND $2", []any{int64(100), int64(163)}},
		{"order_val_desc_limit_20", "SELECT id, val, region FROM items ORDER BY val DESC LIMIT 20", nil},
		{"sum_avg_group_by", "SELECT region, COUNT(*), SUM(val), AVG(score) FROM items GROUP BY region ORDER BY region ASC", nil},
		{"filter_region_count", "SELECT COUNT(*) FROM items WHERE region = $1", []any{"us-east-1"}},
		{"fts_count", "SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus & raft')", nil},
		{"fts_count_param", "SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', $1)", []any{"consensus & raft"}},
	}

	// Capture baseline via a second session inside an explicit transaction
	// (always bypasses VRS1 & PGFTS fast paths while returning exact query.Cell types).
	refSess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession ref: %v", err)
	}
	defer refSess.Close()
	if err := refSess.Begin(ctx, TxOptions{Isolation: IsolationReadCommitted}); err != nil {
		t.Fatalf("ref Begin: %v", err)
	}
	defer refSess.Rollback(ctx)
	runRefQueryInto := func(sqlText string, args []any) ([][]capturedCell, []string) {
		t.Helper()
		p, err := refSess.Prepare(ctx, sqlText)
		if err != nil {
			t.Fatalf("ref Prepare(%s): %v", sqlText, err)
		}
		defer p.Close()
		var cur Cursor
		if err := p.QueryInto(ctx, args, &cur); err != nil {
			t.Fatalf("ref QueryInto(%s): %v", sqlText, err)
		}
		defer cur.Close()
		return captureCursorRows(t, &cur)
	}

	for _, qc := range queries {
		want, cols := runRefQueryInto(qc.sql, qc.args)
		got, gotCols := runQueryInto(qc.sql, qc.args, true)
		if len(gotCols) != len(cols) {
			t.Fatalf("%s: cols got=%v want=%v", qc.name, gotCols, cols)
		}
		assertCapturedEqual(t, qc.name, got, want)
	}

	// Verify 100 INSERTs + 100 UPDATEs keep FTS COUNT(*) exact and fresh on BP128.
	txW, err := sqlDB.Begin()
	if err != nil {
		t.Fatalf("begin writes: %v", err)
	}
	for i := 0; i < 100; i++ {
		id := int64(rows + i + 1)
		body := "columnar vector scan"
		if i%4 == 0 {
			body = "consensus raft newly inserted"
		}
		if _, err := txW.Exec(`INSERT INTO items (id, grp, val, score, active, region, body) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			id, int64(i%50), int64(i*7), float64(i)*0.5, i%2 == 0, "us-east-1", body); err != nil {
			_ = txW.Rollback()
			t.Fatalf("insert %d: %v", id, err)
		}
	}
	for i := 1; i <= 100; i++ {
		body := "updated raft consensus quorum"
		if i%2 == 0 {
			body = "updated plain row"
		}
		if _, err := txW.Exec(`UPDATE items SET body = ? WHERE id = ?`, body, int64(i)); err != nil {
			_ = txW.Rollback()
			t.Fatalf("update %d: %v", i, err)
		}
	}
	if err := txW.Commit(); err != nil {
		t.Fatalf("commit writes: %v", err)
	}

	var wantFTS int64
	txRef2, err := sqlDB.Begin()
	if err != nil {
		t.Fatalf("begin ref2: %v", err)
	}
	defer txRef2.Rollback()
	if err := txRef2.QueryRow(`SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus & raft')`).Scan(&wantFTS); err != nil {
		t.Fatalf("ref2 fts: %v", err)
	}
	gotFTSRows, _ := runQueryInto(`SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus & raft')`, nil, true)
	if len(gotFTSRows) != 1 || gotFTSRows[0][0].i64 != wantFTS {
		t.Fatalf("post-writes fts count got=%+v want=%d", gotFTSRows, wantFTS)
	}

	// Verify VRS1 is built/attached when table has TSVECTOR column (via explicit refresh check).
	idx, err := db.RefreshTableVRS1("items")
	if err != nil {
		t.Fatalf("RefreshTableVRS1: %v", err)
	}
	if idx == nil {
		t.Fatalf("expected TSVECTOR table to be VRS1-eligible")
	}

	// Verify AutoSidecar single non-PK equality COUNT(*) parity and deferral helper.
	db.connector.db.mu.RLock()
	tbl := db.connector.db.tables.get("items")
	col := tbl.collection
	meta := tbl.meta
	db.connector.db.mu.RUnlock()
	if _, err := col.RefreshAutoSidecar(); err != nil {
		t.Fatalf("RefreshAutoSidecar: %v", err)
	}
	if sb := col.AutoSidecarBundle(); sb == nil || sb.Dict == nil {
		t.Fatalf("expected AutoSidecarBundle with Dict index after RefreshAutoSidecar")
	} else if _, ok := sb.Dict.Column("/region"); !ok {
		t.Fatalf("expected AutoSidecarBundle Dict index to cover /region")
	} else {
		pRegion, err := sess.Prepare(ctx, "SELECT COUNT(*) FROM items WHERE region = $1")
		if err != nil {
			t.Fatalf("Prepare region: %v", err)
		}
		if r, handled, qErr := pRegion.statement.tryExecVRS1Query(ctx, []any{"us-east-1"}); qErr != nil {
			pRegion.Close()
			t.Fatalf("region tryExecVRS1Query err: %v", qErr)
		} else if handled {
			if r != nil {
				_ = r.Close()
			}
			pRegion.Close()
			t.Fatalf("expected single non-PK equality COUNT(*) to defer to AutoSidecar")
		}
		if vc := pRegion.statement.vrs1Cache; vc == nil || !vc.eligible {
			pRegion.Close()
			t.Fatalf("expected region COUNT(*) to be VRS1-eligible")
		} else if !vrs1ShouldDeferToAutoSidecar(col, meta, idx, vc.plan) {
			pRegion.Close()
			t.Fatalf("expected vrs1ShouldDeferToAutoSidecar=true for region COUNT(*)")
		}
		pRegion.Close()

		pPK, err := sess.Prepare(ctx, "SELECT COUNT(*) FROM items WHERE id = $1")
		if err != nil {
			t.Fatalf("Prepare pk count: %v", err)
		}
		if r, handled, qErr := pPK.statement.tryExecVRS1Query(ctx, []any{int64(42)}); qErr != nil {
			pPK.Close()
			t.Fatalf("pk tryExecVRS1Query err: %v", qErr)
		} else if handled && r != nil {
			_ = r.Close()
		}
		if vc := pPK.statement.vrs1Cache; vc != nil && vc.eligible && vrs1ShouldDeferToAutoSidecar(col, meta, idx, vc.plan) {
			pPK.Close()
			t.Fatalf("expected PK equality COUNT(*) NOT to defer to AutoSidecar")
		}
		pPK.Close()

		gotRegion, _ := runQueryInto("SELECT COUNT(*) FROM items WHERE region = $1", []any{"us-east-1"}, true)
		var wantRegion int64
		if err := txRef2.QueryRow("SELECT COUNT(*) FROM items WHERE region = 'us-east-1'").Scan(&wantRegion); err != nil {
			t.Fatalf("ref2 region: %v", err)
		}
		if len(gotRegion) != 1 || gotRegion[0][0].i64 != wantRegion {
			t.Fatalf("region count with AutoSidecar got=%+v want=%d", gotRegion, wantRegion)
		}
	}
	_ = durable.AutoSidecarMinRows
}

func BenchmarkRuntimeQueryIntoFastPaths(b *testing.B) {
	ctx := context.Background()
	const rows = 1000
	db, sqlDB, _ := seedRuntimeFastPathDB(b, true, true, rows)

	// Apply 100 INSERTs + 100 UPDATEs before measuring post-writes FTS COUNT(*).
	txW, err := sqlDB.Begin()
	if err != nil {
		b.Fatalf("begin writes: %v", err)
	}
	for i := 0; i < 100; i++ {
		id := int64(rows + i + 1)
		body := "columnar vector scan"
		if i%4 == 0 {
			body = "consensus raft newly inserted"
		}
		if _, err := txW.Exec(`INSERT INTO items (id, grp, val, score, active, region, body) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			id, int64(i%50), int64(i*7), float64(i)*0.5, i%2 == 0, "us-east-1", body); err != nil {
			_ = txW.Rollback()
			b.Fatalf("insert %d: %v", id, err)
		}
	}
	for i := 1; i <= 100; i++ {
		body := "updated raft consensus quorum"
		if i%2 == 0 {
			body = "updated plain row"
		}
		if _, err := txW.Exec(`UPDATE items SET body = ? WHERE id = ?`, body, int64(i)); err != nil {
			_ = txW.Rollback()
			b.Fatalf("update %d: %v", i, err)
		}
	}
	if err := txW.Commit(); err != nil {
		b.Fatalf("commit writes: %v", err)
	}

	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	cases := []struct {
		name string
		sql  string
		args []any
	}{
		{"point_select", "SELECT id, grp, val, score, active, region, body FROM items WHERE id = $1", []any{int64(42)}},
		{"range_between_64r", "SELECT id, val, score, active, region FROM items WHERE id BETWEEN $1 AND $2", []any{int64(100), int64(163)}},
		{"order_val_desc_limit_20", "SELECT id, val, region FROM items ORDER BY val DESC LIMIT 20", nil},
		{"sum_avg_group_by", "SELECT region, COUNT(*), SUM(val), AVG(score) FROM items GROUP BY region ORDER BY region ASC", nil},
		{"fts_count_post_writes", "SELECT COUNT(*) FROM items WHERE tsv @@ to_tsquery('english', 'consensus & raft')", nil},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			p, err := sess.Prepare(ctx, tc.sql)
			if err != nil {
				b.Fatalf("Prepare: %v", err)
			}
			defer p.Close()

			var cur Cursor
			// Warmup.
			for range 5 {
				if err := p.QueryInto(ctx, tc.args, &cur); err != nil {
					b.Fatalf("warmup QueryInto: %v", err)
				}
				for cur.Next() {
				}
				if err := cur.Close(); err != nil {
					b.Fatalf("warmup Close: %v", err)
				}
			}

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := p.QueryInto(ctx, tc.args, &cur); err != nil {
					b.Fatalf("QueryInto: %v", err)
				}
				for cur.Next() {
				}
				if err := cur.Close(); err != nil {
					b.Fatalf("Close: %v", err)
				}
			}
		})
	}
}
