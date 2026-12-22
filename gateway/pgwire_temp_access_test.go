package gateway

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/pgwire"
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
			if _, err := col.Put(fmt.Sprintf("__t_%020d", i+1), doc); err != nil {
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
