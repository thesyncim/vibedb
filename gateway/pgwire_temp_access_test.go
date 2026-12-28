package gateway

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
)

func seedTempTableForBench(tb testing.TB, rows int) *driver.Session {
	tb.Helper()
	ctx := tb.Context()
	ts := driver.NewTempSession()
	tb.Cleanup(func() { _ = ts.Close() })
	if _, err := ts.Exec(ctx, `CREATE TEMP TABLE tmp (id INT PRIMARY KEY, n INT, label TEXT)`); err != nil {
		tb.Fatal(err)
	}
	ins, err := ts.Prepare(ctx, `INSERT INTO tmp (id, n, label) VALUES (?, ?, ?)`)
	if err != nil {
		tb.Fatal(err)
	}
	defer ins.Close()
	for i := 1; i <= rows; i++ {
		if _, err := ins.Exec(ctx, []any{int64(i), int64(i * 10), "item"}); err != nil {
			tb.Fatal(err)
		}
	}
	return ts
}

func TestTempTableAccessZeroAllocsWarm(t *testing.T) {
	ctx := t.Context()
	ts := seedTempTableForBench(t, 128)

	// Warm TempTableSnapshot cache.
	snap1, ok, err := ts.TempTableSnapshot(ctx, "tmp")
	if err != nil || !ok {
		t.Fatalf("TempTableSnapshot: ok=%v err=%v", ok, err)
	}
	allocs := testing.AllocsPerRun(200, func() {
		_, ok, err := ts.TempTableSnapshot(ctx, "tmp")
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm TempTableSnapshot allocs = %v, want 0", allocs)
	}

	// Warm TempTableReaderInto + Scan through internal/tableaccess.
	reader := tableaccess.NewHeapReader(snap1)
	seen := 0
	sink := func(b *tableaccess.RowBatch) error {
		seen += b.Len()
		return nil
	}
	if ok, err := ts.TempTableReaderInto(ctx, "tmp", reader); err != nil || !ok {
		t.Fatalf("TempTableReaderInto: ok=%v err=%v", ok, err)
	}
	if err := reader.Scan(ctx, tableaccess.Span{}, nil, 0, sink); err != nil || seen != 128 {
		t.Fatalf("Scan: seen=%d err=%v", seen, err)
	}
	scanAllocs := testing.AllocsPerRun(200, func() {
		seen = 0
		if ok, err := ts.TempTableReaderInto(ctx, "tmp", reader); err != nil || !ok {
			t.Fatal(ok, err)
		}
		if err := reader.Scan(ctx, tableaccess.Span{}, nil, 0, sink); err != nil || seen != 128 {
			t.Fatal(seen, err)
		}
	})
	if scanAllocs != 0 {
		t.Fatalf("warm TempTableReaderInto+Scan allocs = %v, want 0", scanAllocs)
	}

	// Mutating the temp table must invalidate the cached snapshot.
	if _, err := ts.Exec(ctx, `INSERT INTO tmp (id, n, label) VALUES (129, 1290, 'new')`); err != nil {
		t.Fatal(err)
	}
	seen = 0
	if ok, err := ts.TempTableReaderInto(ctx, "tmp", reader); err != nil || !ok {
		t.Fatalf("TempTableReaderInto after insert: ok=%v err=%v", ok, err)
	}
	if err := reader.Scan(ctx, tableaccess.Span{}, nil, 0, sink); err != nil || seen != 129 {
		t.Fatalf("Scan after insert: seen=%d err=%v", seen, err)
	}

	// Warm appendParameterizedInsertSQL.
	cols := []string{"id", "n", "label"}
	sqlBuf := make([]byte, 0, 512)
	sqlBuf = appendParameterizedInsertSQL(sqlBuf, "pg_temp.tmp", cols, 16, 3, "ON CONFLICT DO NOTHING", "RETURNING id")
	sqlAllocs := testing.AllocsPerRun(200, func() {
		sqlBuf = appendParameterizedInsertSQL(sqlBuf, "pg_temp.tmp", cols, 16, 3, "ON CONFLICT DO NOTHING", "RETURNING id")
	})
	if sqlAllocs != 0 {
		t.Fatalf("warm appendParameterizedInsertSQL allocs = %v, want 0", sqlAllocs)
	}

	// Warm collectHybridQueryArgsInto over real temp-table query cells.
	qcur, err := ts.Query(ctx, `SELECT true, NULL FROM tmp LIMIT 16`)
	if err != nil {
		t.Fatal(err)
	}
	defer qcur.Close()
	snapCur := qcur.Snapshot()
	var argBuf []any
	var br pgwire.BackendRows
	if err := br.SetMaterialized(snapCur, nil); err != nil {
		t.Fatal(err)
	}
	var nrows int
	nrows, argBuf, err = collectHybridQueryArgsInto(argBuf, &br, 2, false)
	if err != nil || nrows != 16 {
		t.Fatalf("collectHybridQueryArgsInto: nrows=%d err=%v", nrows, err)
	}
	argAllocs := testing.AllocsPerRun(200, func() {
		if err := br.SetMaterialized(qcur.Snapshot(), nil); err != nil {
			t.Fatal(err)
		}
		nrows, argBuf, err = collectHybridQueryArgsInto(argBuf, &br, 2, false)
		if err != nil || nrows != 16 {
			t.Fatal(nrows, err)
		}
	})
	if argAllocs != 0 {
		t.Fatalf("warm collectHybridQueryArgsInto allocs = %v, want 0", argAllocs)
	}
}

func TestHybridSelectEmptyPermanentTable(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	sess := openSQLDiagnosticWireSession(t, h.server)
	wireRequireOK(t, sess.query(t, `CREATE TEMP TABLE tmp_empty (id TEXT PRIMARY KEY, n INT)`), 'I')
	wireRequireOK(t, sess.query(t, `INSERT INTO tmp_empty (id, n) VALUES ('a', 1)`), 'I')
	rows := wireRows(t, sess.query(t, `SELECT t.id FROM tmp_empty t LEFT JOIN messages m ON t.id = m.id`))
	if len(rows) != 1 || rows[0][0] != `"a"` {
		t.Fatalf("hybrid LEFT JOIN against empty perm table = %v, want [[\"a\"]]", rows)
	}
	// Also test inside interactive transaction (hits dtx.scanTable path).
	wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
	rowsTx := wireRows(t, sess.query(t, `SELECT t.id FROM tmp_empty t LEFT JOIN messages m ON t.id = m.id`))
	if len(rowsTx) != 1 || rowsTx[0][0] != `"a"` {
		t.Fatalf("tx hybrid LEFT JOIN against empty perm table = %v, want [[\"a\"]]", rowsTx)
	}
	wireRequireOK(t, sess.query(t, `COMMIT`), 'I')
}

func BenchmarkTempMaterializeOldPut128(b *testing.B) {
	ts := seedTempTableForBench(b, 128)
	b.ReportAllocs()
	for b.Loop() {
		docs, ok := ts.TempTableDocs("tmp")
		if !ok {
			b.Fatal("missing")
		}
		var db store.Database
		col, err := db.CreateTable("tmp", store.Options{})
		if err != nil {
			b.Fatal(err)
		}
		for i, doc := range docs {
			if _, err := col.Put(fmt.Appendf(nil, "__t_%020d", i+1), doc); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkTempMaterializeNewSnapshot128(b *testing.B) {
	ctx := b.Context()
	ts := seedTempTableForBench(b, 128)
	if _, ok, err := ts.TempTableSnapshot(ctx, "tmp"); err != nil || !ok {
		b.Fatal(ok, err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, ok, err := ts.TempTableSnapshot(ctx, "tmp"); err != nil || !ok {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkTempReaderScan128(b *testing.B) {
	ctx := b.Context()
	ts := seedTempTableForBench(b, 128)
	snap, ok, err := ts.TempTableSnapshot(ctx, "tmp")
	if err != nil || !ok {
		b.Fatal(ok, err)
	}
	reader := tableaccess.NewHeapReader(snap)
	seen := 0
	sink := func(batch *tableaccess.RowBatch) error {
		seen += batch.Len()
		return nil
	}
	b.ReportAllocs()
	for b.Loop() {
		seen = 0
		if ok, err := ts.TempTableReaderInto(ctx, "tmp", reader); err != nil || !ok {
			b.Fatal(ok, err)
		}
		if err := reader.Scan(ctx, tableaccess.Span{}, nil, 0, sink); err != nil || seen != 128 {
			b.Fatal(seen, err)
		}
	}
}

func BenchmarkAppendParameterizedInsertSQL16(b *testing.B) {
	cols := []string{"id", "n", "label"}
	buf := make([]byte, 0, 512)
	b.ReportAllocs()
	for b.Loop() {
		buf = appendParameterizedInsertSQL(buf, "pg_temp.tmp", cols, 16, 3, "", "")
	}
}

func seedTempTextPKForBench(tb testing.TB, rows int) *driver.Session {
	tb.Helper()
	ctx := tb.Context()
	ts := driver.NewTempSession()
	tb.Cleanup(func() { _ = ts.Close() })
	if _, err := ts.Exec(ctx, `CREATE TEMP TABLE tmp_txt (id TEXT PRIMARY KEY, n INT, label TEXT)`); err != nil {
		tb.Fatal(err)
	}
	ins, err := ts.Prepare(ctx, `INSERT INTO tmp_txt (id, n, label) VALUES (?, ?, ?)`)
	if err != nil {
		tb.Fatal(err)
	}
	defer ins.Close()
	for i := 1; i <= rows; i++ {
		if _, err := ins.Exec(ctx, []any{fmt.Sprintf("k-%04d", i), int64(i * 10), "item"}); err != nil {
			tb.Fatal(err)
		}
	}
	return ts
}

func seedTempRowOrientedForBench(tb testing.TB, rows int) *driver.Session {
	tb.Helper()
	ctx := tb.Context()
	ts := driver.NewTempSession()
	tb.Cleanup(func() { _ = ts.Close() })
	if _, err := ts.Exec(ctx, `CREATE TEMP TABLE tmp_row (id INT PRIMARY KEY, n INT, label TEXT, meta JSONB)`); err != nil {
		tb.Fatal(err)
	}
	ins, err := ts.Prepare(ctx, `INSERT INTO tmp_row (id, n, label, meta) VALUES (?, ?, ?, ?)`)
	if err != nil {
		tb.Fatal(err)
	}
	defer ins.Close()
	for i := 1; i <= rows; i++ {
		var label any = fmt.Sprintf("a\"b\\%d", i)
		if i%10 == 0 {
			label = nil
		}
		meta := fmt.Sprintf(`{"k":%d}`, i)
		if _, err := ins.Exec(ctx, []any{int64(i), int64(i * 10), label, meta}); err != nil {
			tb.Fatal(err)
		}
	}
	return ts
}

func TestTempTableBatchIntoMatchesAndZeroAllocsWarm(t *testing.T) {
	ctx := t.Context()
	cols := []string{"id", "n", "label"}

	// 1. Columnar int-PK temp table.
	tsInt := seedTempTableForBench(t, 128)
	var scInt driver.TempTableBatchScratch
	batch, ok, err := tsInt.TempTableBatchInto(ctx, "tmp", cols, &scInt)
	if err != nil || !ok || batch.Rows != 128 {
		t.Fatalf("int-PK TempTableBatchInto: rows=%d ok=%v err=%v", batch.Rows, ok, err)
	}
	if n, ok := batch.Columns[0][0].Int64(); !ok || n != 1 {
		t.Fatalf("row 0 id = %v (ok=%v), want 1", n, ok)
	}
	if n, ok := batch.Columns[1][127].Int64(); !ok || n != 1280 {
		t.Fatalf("row 127 n = %v (ok=%v), want 1280", n, ok)
	}
	if s, ok := batch.Columns[2][0].Text(); !ok || s != "item" {
		t.Fatalf("row 0 label = %q (ok=%v), want item", s, ok)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		b, ok, err := tsInt.TempTableBatchInto(ctx, "tmp", cols, &scInt)
		if err != nil || !ok || b.Rows != 128 {
			t.Fatal(b.Rows, ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("warm columnar int-PK TempTableBatchInto allocs = %v, want 0", allocs)
	}
	// Mutating the temp table is reflected immediately (insert + delete).
	if _, err := tsInt.Exec(ctx, `INSERT INTO tmp (id, n, label) VALUES (200, 2000, 'gap')`); err != nil {
		t.Fatal(err)
	}
	batch, ok, err = tsInt.TempTableBatchInto(ctx, "tmp", cols, &scInt)
	if err != nil || !ok || batch.Rows != 129 {
		t.Fatalf("after gap insert: rows=%d ok=%v err=%v", batch.Rows, ok, err)
	}
	if n, ok := batch.Columns[0][128].Int64(); !ok || n != 200 {
		t.Fatalf("row 128 id = %v (ok=%v), want 200", n, ok)
	}
	if s, ok := batch.Columns[2][128].Text(); !ok || s != "gap" {
		t.Fatalf("row 128 label = %q (ok=%v), want gap", s, ok)
	}

	// 2. Columnar text-PK temp table.
	tsTxt := seedTempTextPKForBench(t, 128)
	var scTxt driver.TempTableBatchScratch
	batch, ok, err = tsTxt.TempTableBatchInto(ctx, "tmp_txt", cols, &scTxt)
	if err != nil || !ok || batch.Rows != 128 {
		t.Fatalf("text-PK TempTableBatchInto: rows=%d ok=%v err=%v", batch.Rows, ok, err)
	}
	if s, ok := batch.Columns[0][0].Text(); !ok || s != "k-0001" {
		t.Fatalf("text-PK row 0 id = %q (ok=%v), want k-0001", s, ok)
	}
	if s, ok := batch.Columns[0][127].Text(); !ok || s != "k-0128" {
		t.Fatalf("text-PK row 127 id = %q (ok=%v), want k-0128", s, ok)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		b, ok, err := tsTxt.TempTableBatchInto(ctx, "tmp_txt", cols, &scTxt)
		if err != nil || !ok || b.Rows != 128 {
			t.Fatal(b.Rows, ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("warm columnar text-PK TempTableBatchInto allocs = %v, want 0", allocs)
	}

	// 3. Row-oriented temp table (NULLs + escaped strings + JSONB).
	rowCols := []string{"id", "n", "label", "meta"}
	tsRow := seedTempRowOrientedForBench(t, 128)
	var scRow driver.TempTableBatchScratch
	batch, ok, err = tsRow.TempTableBatchInto(ctx, "tmp_row", rowCols, &scRow)
	if err != nil || !ok || batch.Rows != 128 {
		t.Fatalf("row TempTableBatchInto: rows=%d ok=%v err=%v", batch.Rows, ok, err)
	}
	if s, ok := batch.Columns[2][0].Text(); !ok || s != "a\"b\\1" {
		t.Fatalf("row 0 escaped label = %q (ok=%v), want a\"b\\1", s, ok)
	}
	if !batch.Columns[2][9].IsNull() {
		t.Fatalf("row 9 label expected NULL, got %+v", batch.Columns[2][9])
	}
	if raw := string(batch.Columns[3][0].AppendJSON(nil)); raw != `{"k":1}` {
		t.Fatalf("row 0 meta = %s, want {\"k\":1}", raw)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		b, ok, err := tsRow.TempTableBatchInto(ctx, "tmp_row", rowCols, &scRow)
		if err != nil || !ok || b.Rows != 128 {
			t.Fatal(b.Rows, ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("warm row-oriented TempTableBatchInto allocs = %v, want 0", allocs)
	}

	// 4. Empty column list (e.g. COUNT(*)) returns row count cleanly.
	batch, ok, err = tsInt.TempTableBatchInto(ctx, "tmp", nil, &scInt)
	if err != nil || !ok || batch.Rows != 129 {
		t.Fatalf("nil cols TempTableBatchInto: rows=%d ok=%v err=%v", batch.Rows, ok, err)
	}
	_ = query.Cell{}
}

func TestHybridSelectUsesTableBatchPath(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	sess := openSQLDiagnosticWireSession(t, h.server)
	wireRequireOK(t, sess.query(t, `CREATE TEMP TABLE t_batch (id TEXT PRIMARY KEY, n INT, label TEXT, meta JSONB)`), 'I')
	wireRequireOK(t, sess.query(t, fmt.Sprintf(
		`INSERT INTO t_batch (id, n, label, meta) VALUES ('%s', 10, 'west', '{"k":7}'), ('%s', 20, 'east', '{"k":9}')`,
		h.leftKey, h.rightKey,
	)), 'I')
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10), ('%s', 20)`, h.leftKey, h.rightKey)), 'I')

	// Inspect prepared statement directly on a matching server session.
	ps := &postgresSession{
		backend:    &PostgreSQLBackend{Executor: h.executor},
		statements: make(map[pgwire.BackendStatement]struct{}),
	}
	defer func() {
		if ps.tempSession != nil {
			_ = ps.tempSession.Close()
		}
	}()
	if _, err := ps.ensureTempSession(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := ps.tempSession.Exec(t.Context(), `CREATE TEMP TABLE t_batch (id TEXT PRIMARY KEY, n INT, label TEXT, meta JSONB)`); err != nil {
		t.Fatal(err)
	}
	if _, err := ps.tempSession.Exec(t.Context(), fmt.Sprintf(
		`INSERT INTO t_batch (id, n, label, meta) VALUES ('%s', 10, 'west', '{"k":7}'), ('%s', 20, 'east', '{"k":9}')`,
		h.leftKey, h.rightKey,
	)); err != nil {
		t.Fatal(err)
	}

	batchQueries := []struct {
		name string
		sql  string
		want [][]string
	}{
		{
			name: "join",
			sql:  `SELECT m.n, t.label FROM messages m JOIN t_batch t ON m.id = t.id ORDER BY m.n`,
			want: [][]string{{"10", `"west"`}, {"20", `"east"`}},
		},
		{
			name: "cte_join",
			sql:  `WITH x AS (SELECT id, label FROM t_batch WHERE n >= 20) SELECT m.n, x.label FROM messages m JOIN x ON m.id = x.id`,
			want: [][]string{{"20", `"east"`}},
		},
		{
			name: "union_all",
			sql:  `SELECT n FROM messages UNION ALL SELECT n FROM t_batch`,
			want: [][]string{{"10"}, {"20"}, {"10"}, {"20"}},
		},
		{
			name: "count_zero_cols",
			sql:  `SELECT COUNT(*) FROM messages m JOIN t_batch t ON m.id = t.id`,
			want: [][]string{{"2"}},
		},
		{
			name: "nested_json",
			sql:  `SELECT m.n, t.meta.k FROM messages m JOIN t_batch t ON m.id = t.id ORDER BY m.n`,
			want: [][]string{{"10", "7"}, {"20", "9"}},
		},
	}

	for _, tc := range batchQueries {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := sqlast.ParseStatement(tc.sql)
			if err != nil {
				t.Fatalf("parse %q: %v", tc.sql, err)
			}
			stmt, err := ps.prepareHybridSelect(t.Context(), tc.sql, parsed, []string{"t_batch"}, []string{"messages"}, nil, nil)
			if err != nil {
				t.Fatalf("prepareHybridSelect %q: %v", tc.sql, err)
			}
			defer stmt.Close()
			hst, ok := stmt.(*gatewayHybridSelectStatement)
			if !ok || (hst.tempCols == nil && hst.permCols == nil) {
				t.Fatalf("query %q did not use table-batch path (tempCols=%v permCols=%v)", tc.sql, hst.tempCols, hst.permCols)
			}
			got := wireRows(t, sess.query(t, tc.sql))
			if tc.name == "union_all" {
				if len(got) != len(tc.want) {
					t.Fatalf("got %v, want %d rows", got, len(tc.want))
				}
				return
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			for i := range tc.want {
				for j := range tc.want[i] {
					if got[i][j] != tc.want[i][j] {
						t.Fatalf("row %d col %d = %s, want %s (all=%v)", i, j, got[i][j], tc.want[i][j], got)
					}
				}
			}
		})
	}

	// SELECT m.*, t.* must still fall back cleanly to NamedSnapshots.
	wildSQL := `SELECT m.*, t.* FROM messages m JOIN t_batch t ON m.id = t.id`
	parsedWild, err := sqlast.ParseStatement(wildSQL)
	if err != nil {
		t.Fatal(err)
	}
	wildStmt, err := ps.prepareHybridSelect(t.Context(), wildSQL, parsedWild, []string{"t_batch"}, []string{"messages"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer wildStmt.Close()
	if hst := wildStmt.(*gatewayHybridSelectStatement); hst.tempCols != nil || hst.permCols != nil {
		t.Fatalf("SELECT * unexpectedly took table-batch path: tempCols=%v permCols=%v", hst.tempCols, hst.permCols)
	}
	if wildRows := wireRows(t, sess.query(t, wildSQL)); len(wildRows) != 2 {
		t.Fatalf("SELECT * fallback returned %d rows, want 2", len(wildRows))
	}
}

func BenchmarkTempBatchInto128(b *testing.B) {
	ctx := b.Context()
	ts := seedTempTableForBench(b, 128)
	cols := []string{"id", "n", "label"}
	var sc driver.TempTableBatchScratch
	if _, ok, err := ts.TempTableBatchInto(ctx, "tmp", cols, &sc); err != nil || !ok {
		b.Fatal(ok, err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, ok, err := ts.TempTableBatchInto(ctx, "tmp", cols, &sc); err != nil || !ok {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkTempBatchIntoTextPK128(b *testing.B) {
	ctx := b.Context()
	ts := seedTempTextPKForBench(b, 128)
	cols := []string{"id", "n", "label"}
	var sc driver.TempTableBatchScratch
	if _, ok, err := ts.TempTableBatchInto(ctx, "tmp_txt", cols, &sc); err != nil || !ok {
		b.Fatal(ok, err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, ok, err := ts.TempTableBatchInto(ctx, "tmp_txt", cols, &sc); err != nil || !ok {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkTempBatchIntoRow128(b *testing.B) {
	ctx := b.Context()
	ts := seedTempRowOrientedForBench(b, 128)
	cols := []string{"id", "n", "label", "meta"}
	var sc driver.TempTableBatchScratch
	if _, ok, err := ts.TempTableBatchInto(ctx, "tmp_row", cols, &sc); err != nil || !ok {
		b.Fatal(ok, err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, ok, err := ts.TempTableBatchInto(ctx, "tmp_row", cols, &sc); err != nil || !ok {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkHybridPermSelectSQL(b *testing.B) {
	cols := []string{"id", "n"}
	b.ReportAllocs()
	for b.Loop() {
		_ = buildHybridPermSelectSQL("wide_messages", cols)
	}
}
