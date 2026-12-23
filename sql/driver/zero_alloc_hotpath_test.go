package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime/debug"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/query"
)

func openZeroAllocBenchConn(tb testing.TB, ddl ...string) sqldriver.Conn {
	tb.Helper()
	connection, err := (Driver{}).Open(filepath.Join(tb.TempDir(), "catalog.vdb"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := connection.Close(); err != nil {
			tb.Error(err)
		}
	})
	for _, s := range ddl {
		directExec(tb, connection, s, nil)
	}
	return connection
}

func prepareZeroAllocStmt(tb testing.TB, connection sqldriver.Conn, sqlText string) sqldriver.Stmt {
	tb.Helper()
	st, err := connection.Prepare(sqlText)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := st.Close(); err != nil {
			tb.Error(err)
		}
	})
	return st
}

func drainDirectQuery(st sqldriver.Stmt, args []sqldriver.Value, dest []sqldriver.Value) (int, error) {
	r, err := st.Query(args)
	if err != nil {
		return 0, err
	}
	count := 0
	for {
		if err := r.Next(dest); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			_ = r.Close()
			return count, err
		}
		count++
	}
	return count, r.Close()
}

func raceDetectorEnabled() bool {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range info.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func assertZeroAllocs(t *testing.T, label string, runs int, fn func()) {
	t.Helper()
	if raceDetectorEnabled() {
		// Under -race, runtime race instrumentation and background workers can
		// add non-deterministic allocations; still exercise the path for races.
		for range 4 {
			fn()
		}
		return
	}
	if allocs := testing.AllocsPerRun(runs, fn); allocs != 0 {
		t.Fatalf("%s allocated %.2f times, want 0", label, allocs)
	}
}

// --- Zero-Alloc Regression Tests ---------------------------------------------

func TestZeroAllocInsertOnConflictDoNothingSingleAndMultiRow(t *testing.T) {
	rawConn := openZeroAllocBenchConn(t,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL CHECK (n > 0))`,
	)
	cn := rawConn.(*conn)
	for _, k := range []string{"e0", "e1", "e2", "e3"} {
		directExec(t, rawConn, `INSERT INTO docs (id, n) VALUES (?, ?)`, []sqldriver.NamedValue{
			{Ordinal: 1, Value: k},
			{Ordinal: 2, Value: int64(10)},
		})
	}

	single := prepareZeroAllocStmt(t, rawConn,
		`INSERT INTO docs (id, n) VALUES (?, ?) ON CONFLICT (id) DO NOTHING`,
	)
	singleArgs := []sqldriver.Value{"e0", int64(10)}
	if _, err := single.Exec(singleArgs); err != nil {
		t.Fatal(err)
	}
	var runErr error
	assertZeroAllocs(t, "warm single-row INSERT ON CONFLICT DO NOTHING", 100, func() {
		_, runErr = single.Exec(singleArgs)
		if runErr != nil {
			panic(runErr)
		}
	})
	if len(cn.insertSeeds) != 0 || len(cn.insertSeen) != 0 || len(cn.insertKeyRaw) != 0 || cn.insertSnapshot.Len() != 0 {
		t.Fatalf("single-row INSERT left dirty scratch: seeds=%d seen=%d keyRaw=%d snap=%d",
			len(cn.insertSeeds), len(cn.insertSeen), len(cn.insertKeyRaw), cn.insertSnapshot.Len())
	}

	multi := prepareZeroAllocStmt(t, rawConn,
		`INSERT INTO docs (id, n) VALUES (?, ?), (?, ?), (?, ?), (?, ?) ON CONFLICT (id) DO NOTHING`,
	)
	multiArgs := []sqldriver.Value{"e0", int64(10), "e1", int64(20), "e2", int64(30), "e3", int64(40)}
	if _, err := multi.Exec(multiArgs); err != nil {
		t.Fatal(err)
	}
	assertZeroAllocs(t, "warm multi-row INSERT ON CONFLICT DO NOTHING", 100, func() {
		_, runErr = multi.Exec(multiArgs)
		if runErr != nil {
			panic(runErr)
		}
	})
	if left := &cn.fileUpsert.changes; left.writes.count() != 0 || len(left.arena) != 0 || cn.insertSnapshot.Len() != 0 {
		t.Fatalf("multi-row INSERT left dirty scratch: writes=%d arena=%d snap=%d",
			left.writes.count(), len(left.arena), cn.insertSnapshot.Len())
	}
}

func TestZeroAllocInsertAndColumnarUpdateScratchCapacityCaps(t *testing.T) {
	rawConn := openZeroAllocBenchConn(t,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
		`CREATE TABLE cdocs (id STRING PRIMARY KEY, n INTEGER NOT NULL) USING columnar`,
	)
	cn := rawConn.(*conn)

	// Build a 300-row columnar INSERT with ON CONFLICT DO NOTHING, more than
	// maxReusableMutations. Columnar tables allow more than 64 rows per batch.
	const bulkRows = 300
	var b []byte
	b = append(b, "INSERT INTO cdocs (id, n) VALUES "...)
	args := make([]sqldriver.Value, 0, bulkRows*2)
	for i := 0; i < bulkRows; i++ {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, "(?,?)"...)
		args = append(args, fmt.Sprintf("b-%04d", i), int64(i))
	}
	b = append(b, " ON CONFLICT (id) DO NOTHING"...)
	bulkStmt := prepareZeroAllocStmt(t, rawConn, string(b))
	if _, err := bulkStmt.Exec(args); err != nil {
		t.Fatalf("bulk insert: %v", err)
	}
	if kept := &cn.fileUpsert.changes; cap(kept.writes.order) > maxReusableMutations || cap(cn.flatInsertBuf) > maxRetainedFlatInsertBuf {
		t.Fatalf("oversized bulk INSERT retained huge scratch: cap(order)=%d cap(flatInsertBuf)=%d",
			cap(kept.writes.order), cap(cn.flatInsertBuf))
	}

	// Follow-up small multi-row INSERT must re-warm and succeed cleanly. A
	// conflict clause keeps it on the path the bulk INSERT used.
	smallStmt := prepareZeroAllocStmt(t, rawConn,
		`INSERT INTO docs (id, n) VALUES (?, ?), (?, ?) ON CONFLICT (id) DO NOTHING`,
	)
	if _, err := smallStmt.Exec([]sqldriver.Value{"s-1", int64(1), "s-2", int64(2)}); err != nil {
		t.Fatalf("follow-up small insert: %v", err)
	}
	if kept := &cn.fileUpsert.changes; len(kept.seeds) != 0 || cap(kept.seeds) == 0 || kept.writes.count() != 0 || cap(kept.arena) == 0 {
		t.Fatalf("small insert did not re-warm scratch cleanly")
	}

	// Columnar whole-document UPDATE reuses colKeys/colDocs and clears them on exit.
	directExec(t, rawConn, `INSERT INTO cdocs VALUES (?)`, []sqldriver.NamedValue{
		{Ordinal: 1, Value: `{"id":"c1","n":1}`},
	})
	colUpd := prepareZeroAllocStmt(t, rawConn, `UPDATE cdocs SET "$doc" = ? WHERE id = ?`)
	if _, err := colUpd.Exec([]sqldriver.Value{`{"id":"c1","n":99}`, "c1"}); err != nil {
		t.Fatalf("columnar update: %v", err)
	}
	if len(cn.colKeys) != 0 || len(cn.colDocs) != 0 || cap(cn.colKeys) == 0 || cap(cn.colDocs) == 0 {
		t.Fatalf("columnar update scratch mismatch: len=(%d,%d) cap=(%d,%d)",
			len(cn.colKeys), len(cn.colDocs), cap(cn.colKeys), cap(cn.colDocs))
	}

	// Oversized colKeys/colDocs are dropped on resetColScratch.
	cn.colKeys = make([][]byte, maxRetainedColScratch+1)
	cn.colDocs = make([][]byte, maxRetainedColScratch+1)
	cn.resetColScratch()
	if cn.colKeys != nil || cn.colDocs != nil {
		t.Fatalf("oversized colKeys/colDocs were not dropped by resetColScratch")
	}
}

func TestZeroAllocUpdateWithForeignKeysStillEnforced(t *testing.T) {
	rawConn := openZeroAllocBenchConn(t,
		`CREATE TABLE parents (id STRING PRIMARY KEY, v INTEGER NOT NULL)`,
		`CREATE TABLE children (id STRING PRIMARY KEY, pid STRING REFERENCES parents(id))`,
	)
	cn := rawConn.(*conn)
	directExec(t, rawConn, `INSERT INTO parents VALUES (?)`, []sqldriver.NamedValue{
		{Ordinal: 1, Value: `{"id":"p1","v":1}`},
	})
	directExec(t, rawConn, `INSERT INTO children VALUES (?)`, []sqldriver.NamedValue{
		{Ordinal: 1, Value: `{"id":"c1","pid":"p1"}`},
	})

	updChild := prepareZeroAllocStmt(t, rawConn, `UPDATE children SET "$doc" = ? WHERE id = ?`)
	if _, err := updChild.Exec([]sqldriver.Value{`{"id":"c1","pid":"missing"}`, "c1"}); err == nil {
		t.Fatal("expected foreign key violation on whole-doc UPDATE, got nil")
	}
	if len(cn.insertSeeds) != 0 {
		t.Fatalf("failed FK update retained insertSeeds len=%d", len(cn.insertSeeds))
	}
	if _, err := updChild.Exec([]sqldriver.Value{`{"id":"c1","pid":"p1"}`, "c1"}); err != nil {
		t.Fatalf("valid FK whole-doc UPDATE failed: %v", err)
	}
	if len(cn.insertSeeds) != 0 {
		t.Fatalf("valid FK update retained insertSeeds len=%d", len(cn.insertSeeds))
	}
}

func TestZeroAllocNonColumnarSelectRangeScanAndMultiPoint(t *testing.T) {
	rawConn := openZeroAllocBenchConn(t,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	cn := rawConn.(*conn)
	ins := prepareZeroAllocStmt(t, rawConn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	for i := 0; i < 32; i++ {
		if _, err := ins.Exec([]sqldriver.Value{
			fmt.Sprintf("tenant-0123456789abcdef-region-us-east-key-%04d", i), int64(i),
		}); err != nil {
			t.Fatal(err)
		}
	}

	dest := make([]sqldriver.Value, 1)
	cases := []struct {
		name string
		sql  string
		args []sqldriver.Value
		want int64
	}{
		{
			name: "primary_point",
			sql:  `SELECT n FROM docs WHERE id = ?`,
			args: []sqldriver.Value{"tenant-0123456789abcdef-region-us-east-key-0005"},
			want: 5,
		},
		{
			name: "multi_point_long_keys",
			sql:  `SELECT n FROM docs WHERE id IN (?, ?)`,
			args: []sqldriver.Value{
				"tenant-0123456789abcdef-region-us-east-key-0005",
				"tenant-0123456789abcdef-region-us-east-key-0010",
			},
			want: 2, // row count check below
		},
		{
			name: "primary_range_count",
			sql:  `SELECT COUNT(*) FROM docs WHERE id >= ? AND id <= ?`,
			args: []sqldriver.Value{
				"tenant-0123456789abcdef-region-us-east-key-0010",
				"tenant-0123456789abcdef-region-us-east-key-0020",
			},
			want: 11,
		},
		{
			name: "full_scan_count",
			sql:  `SELECT COUNT(*) FROM docs WHERE n >= ?`,
			args: []sqldriver.Value{int64(20)},
			want: 12,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := prepareZeroAllocStmt(t, rawConn, tc.sql)
			nRows, err := drainDirectQuery(st, tc.args, dest)
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "multi_point_long_keys" {
				if int64(nRows) != tc.want {
					t.Fatalf("row count = %d, want %d", nRows, tc.want)
				}
			} else if got, ok := dest[0].(int64); !ok || got != tc.want {
				t.Fatalf("result = %v (%T), want %d", dest[0], dest[0], tc.want)
			}
			assertZeroAllocs(t, tc.name, 100, func() {
				if _, err := drainDirectQuery(st, tc.args, dest); err != nil {
					panic(err)
				}
			})
			if cn.querySnapInUse || cn.querySnap.Len() != 0 || cn.rowset.snapshot != nil {
				t.Fatalf("%s left querySnap active: inUse=%v snapLen=%d rowsetSnap=%v",
					tc.name, cn.querySnapInUse, cn.querySnap.Len(), cn.rowset.snapshot != nil)
			}
		})
	}
}

func TestZeroAllocQuerySnapNestedFallbackAndErrorCleanup(t *testing.T) {
	rawConn := openZeroAllocBenchConn(t,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL CHECK (n > 0))`,
	)
	cn := rawConn.(*conn)
	ins := prepareZeroAllocStmt(t, rawConn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	for i := 1; i <= 8; i++ {
		if _, err := ins.Exec([]sqldriver.Value{fmt.Sprintf("k-%02d", i), int64(i)}); err != nil {
			t.Fatal(err)
		}
	}

	sel := prepareZeroAllocStmt(t, rawConn, `SELECT COUNT(*) FROM docs WHERE n >= ?`)

	// 1. Open rows uses embedded &cn.querySnap; overlapping Query on same conn is rejected cleanly
	// while the open rows retains its live snapshot and releases it cleanly in Close().
	r1, err := sel.Query([]sqldriver.Value{int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	if cn.rowset.snapshot != &cn.querySnap {
		_ = r1.Close()
		t.Fatalf("expected non-columnar SELECT to borrow embedded &conn.querySnap")
	}
	if _, overlapErr := sel.Query([]sqldriver.Value{int64(1)}); overlapErr == nil {
		_ = r1.Close()
		t.Fatal("expected overlapping Query on same conn to fail")
	}
	dest := make([]sqldriver.Value, 1)
	if err := r1.Next(dest); err != nil {
		_ = r1.Close()
		t.Fatal(err)
	}
	if got, ok := dest[0].(int64); !ok || got != 8 {
		_ = r1.Close()
		t.Fatalf("count = %v, want 8", dest[0])
	}
	if err := r1.Close(); err != nil {
		t.Fatal(err)
	}
	if cn.querySnapInUse || cn.rowset.snapshot != nil || cn.querySnap.Len() != 0 {
		t.Fatalf("rows.Close did not release embedded querySnap: inUse=%v rowsetSnap=%v snapLen=%d",
			cn.querySnapInUse, cn.rowset.snapshot != nil, cn.querySnap.Len())
	}

	// 2. When querySnapInUse is already true, acquireQuerySnapshot falls back to heap Snapshot()
	// and rows.Close() closes that heap snapshot cleanly without corrupting cn.querySnap.
	cn.querySnapInUse = true
	r2, err := sel.Query([]sqldriver.Value{int64(5)})
	if err != nil {
		cn.querySnapInUse = false
		t.Fatal(err)
	}
	if cn.rowset.snapshot == nil || cn.rowset.snapshot == &cn.querySnap {
		_ = r2.Close()
		cn.querySnapInUse = false
		t.Fatal("expected fallback heap Snapshot() when querySnapInUse is true")
	}
	if err := r2.Next(dest); err != nil {
		_ = r2.Close()
		cn.querySnapInUse = false
		t.Fatal(err)
	}
	if got, ok := dest[0].(int64); !ok || got != 4 {
		_ = r2.Close()
		cn.querySnapInUse = false
		t.Fatalf("fallback count = %v, want 4", dest[0])
	}
	if err := r2.Close(); err != nil {
		cn.querySnapInUse = false
		t.Fatal(err)
	}
	cn.querySnapInUse = false

	// 3. Canceled context cleans up querySnap and leaves subsequent SELECT zero-alloc.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sel.(sqldriver.StmtQueryContext).QueryContext(
		canceledCtx, []sqldriver.NamedValue{{Ordinal: 1, Value: int64(1)}},
	); err == nil {
		t.Fatal("expected canceled QueryContext to fail")
	}
	if cn.querySnapInUse || cn.querySnap.Len() != 0 || cn.open {
		t.Fatalf("canceled QueryContext leaked snapshot state: inUse=%v snapLen=%d open=%v",
			cn.querySnapInUse, cn.querySnap.Len(), cn.open)
	}

	// 4. Error/rollback cleanup on INSERT ON CONFLICT and UPDATE.
	upsert := prepareZeroAllocStmt(t, rawConn,
		`INSERT INTO docs (id, n) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET n = excluded.n`,
	)
	if _, err := upsert.Exec([]sqldriver.Value{"k-01", int64(-5)}); err == nil {
		t.Fatal("expected CHECK constraint failure on upsert")
	}
	if cn.insertSnapshot.Len() != 0 || len(cn.insertSeeds) != 0 || len(cn.insertSeen) != 0 {
		t.Fatalf("failed upsert leaked scratch: snap=%d seeds=%d seen=%d",
			cn.insertSnapshot.Len(), len(cn.insertSeeds), len(cn.insertSeen))
	}

	updCols := prepareZeroAllocStmt(t, rawConn, `UPDATE docs SET n = ? WHERE id = ?`)
	if _, err := updCols.Exec([]sqldriver.Value{int64(-1), "k-01"}); err == nil {
		t.Fatal("expected CHECK constraint failure on column UPDATE")
	}
	if cn.insertSnapshot.Len() != 0 || len(cn.insertSeeds) != 0 {
		t.Fatalf("failed column UPDATE leaked scratch: snap=%d seeds=%d",
			cn.insertSnapshot.Len(), len(cn.insertSeeds))
	}

	// Confirm table still healthy and queryable with embedded querySnap after all error paths.
	if n, err := drainDirectQuery(sel, []sqldriver.Value{int64(1)}, dest); err != nil || n != 1 {
		t.Fatalf("post-error select = (%d, %v), want (1, nil)", n, err)
	}
}

func TestZeroAllocReplicatedDataReadIntoAndTrustedPointLongKey(t *testing.T) {
	f := newReplicatedReadReuseFixture(t)
	params := []ParamType{ParamTypeText, ParamTypeText}
	options := replicatedReadReuseOptions()

	// Nil dst and already-active dst must be rejected.
	if err := f.claim.AcquireReplicatedDataReadInto(
		context.Background(), &f.cut, replicatedReadReuseScoreSQL, params, false, options, nil,
	); !errors.Is(err, ErrReplicatedReadLeaseClosed) {
		t.Fatalf("nil dst err = %v, want ErrReplicatedReadLeaseClosed", err)
	}

	var lease ReplicatedReadLease
	if err := f.claim.AcquireReplicatedDataReadInto(
		context.Background(), &f.cut, replicatedReadReuseScoreSQL, params, false, options, &lease,
	); err != nil {
		t.Fatalf("cold AcquireReplicatedDataReadInto: %v", err)
	}
	if err := f.claim.AcquireReplicatedDataReadInto(
		context.Background(), &f.cut, replicatedReadReuseScoreSQL, params, false, options, &lease,
	); !errors.Is(err, ErrReplicatedReadLeaseClosed) {
		_ = lease.Abort(nil)
		t.Fatalf("active dst err = %v, want ErrReplicatedReadLeaseClosed", err)
	}
	firstSlot := lease.slot
	firstReader := lease.slot.reader
	firstPrepared := lease.slot.prepared
	var cursor Cursor
	if err := lease.QueryInto(context.Background(), []any{"a", "z"}, &cursor); err != nil {
		_ = lease.Abort(err)
		t.Fatal(err)
	}
	if err := cursor.Close(); err != nil {
		_ = lease.Abort(err)
		t.Fatal(err)
	}
	if err := lease.Finish(nil); err != nil {
		t.Fatal(err)
	}

	// Second AcquireReplicatedDataReadInto must hit the warm slot in place.
	if err := f.claim.AcquireReplicatedDataReadInto(
		context.Background(), &f.cut, replicatedReadReuseScoreSQL, params, false, options, &lease,
	); err != nil {
		t.Fatalf("warm AcquireReplicatedDataReadInto: %v", err)
	}
	if lease.slot != firstSlot || lease.slot.reader != firstReader || lease.slot.prepared != firstPrepared {
		_ = lease.Abort(nil)
		t.Fatal("warm AcquireReplicatedDataReadInto did not reuse cached slot/reader/prepared")
	}
	if err := lease.Finish(nil); err != nil {
		t.Fatal(err)
	}

	// Panic on warm AcquireReplicatedDataReadInto must retire the slot and clear dst.
	const panicCause = "injected warm data-read-into panic"
	panicCtx := &readReuseReviewContext{Context: context.Background(), once: func() { panic(panicCause) }}
	func() {
		defer func() {
			if got := recover(); got != panicCause {
				t.Fatalf("panic = %v, want %q", got, panicCause)
			}
		}()
		_ = f.claim.AcquireReplicatedDataReadInto(
			panicCtx, &f.cut, replicatedReadReuseScoreSQL, params, false, options, &lease,
		)
	}()
	if lease.slot != nil || lease.cache != nil {
		t.Fatalf("panicked AcquireReplicatedDataReadInto left dirty lease handle: %+v", lease)
	}

	// Trusted point read with >32-byte key must allocate 0 times once warm!
	manifest, err := f.claim.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	longID := "tenant-0123456789abcdef-region-us-east-key-0000000001"
	longDoc := []byte(fmt.Sprintf(`{"id":%q,"score":42}`, longID))
	f.claim.database.mu.RLock()
	tbl := f.claim.database.tables["docs"]
	longKeyStr, err := documentKey(longDoc, tbl.meta.PrimaryKey, tbl.primary, tbl.collection.MaxKeyBytes())
	f.claim.database.mu.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	longKey := []byte(longKeyStr)
	point := replicatedstate.PointReadResult{
		Found: true,
		Value: longDoc,
		Fence: f.cut.Fence(),
	}
	point.Fence.RelationManifestDigest = manifest
	pointSQL := `SELECT id, score FROM docs WHERE id = ?`
	pointArgs := []any{longID}
	pointKeys := [][]byte{longKey}
	path := primaryPathsBytes(f.base.UserPrimaryKeys)

	runTrustedPoint := func() {
		if err := f.claim.AcquireReplicatedTrustedPointReadInto(
			context.Background(), 1, longKey, point, path,
			pointSQL, nil, false, options, &lease,
		); err != nil {
			panic(err)
		}
		if err := lease.QueryCandidateKeysInto(context.Background(), pointArgs, path, pointKeys, &cursor); err != nil {
			_ = lease.Abort(err)
			panic(err)
		}
		if !cursor.Next() {
			_ = cursor.Close()
			_ = lease.Abort(nil)
			panic("expected 1 row from trusted point read")
		}
		if err := cursor.Close(); err != nil {
			_ = lease.Abort(err)
			panic(err)
		}
		if err := lease.Finish(nil); err != nil {
			panic(err)
		}
	}
	// Warm twice (cold install + first warm hit to stabilize steady-state retainedBytes).
	runTrustedPoint()
	runTrustedPoint()
	assertZeroAllocs(t, "warm AcquireReplicatedTrustedPointReadInto (long key)", 100, runTrustedPoint)

	// Multi-candidate QueryCandidateKeysInto with >32-byte keys uses budget.addBytes (zero-alloc budget check)
	// and preserves multi-candidate segment semantics cleanly.
	budget := pointMaterializationBudget{limit: 1 << 20}
	assertZeroAllocs(t, "pointMaterializationBudget.addBytes (long key)", 200, func() {
		budget.used = 0
		if err := budget.addBytes(len(longKey), longDoc); err != nil {
			panic(err)
		}
	})
	otherLongKey := append(append([]byte(nil), longKey[:len(longKey)-2]...), '9', 0)
	multiKeys := [][]byte{longKey, otherLongKey}
	if err := f.claim.AcquireReplicatedTrustedPointReadInto(
		context.Background(), 1, longKey, point, path,
		pointSQL, nil, false, options, &lease,
	); err != nil {
		t.Fatal(err)
	}
	if err := lease.QueryCandidateKeysInto(context.Background(), pointArgs, path, multiKeys, &cursor); err != nil {
		_ = lease.Abort(err)
		t.Fatal(err)
	}
	if !cursor.Next() {
		_ = cursor.Close()
		_ = lease.Abort(nil)
		t.Fatal("expected 1 row from multi-candidate trusted point read")
	}
	if err := cursor.Close(); err != nil {
		_ = lease.Abort(err)
		t.Fatal(err)
	}
	if err := lease.Finish(nil); err != nil {
		t.Fatal(err)
	}
}

func TestZeroAllocConcurrentSelectAndReplicatedReadReuse(t *testing.T) {
	// Part 1: Concurrent non-columnar SELECTs across multiple connections sharing one catalog.
	dsn := filepath.Join(t.TempDir(), "concurrent.vdb")
	connector, err := (Driver{}).OpenConnector(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := connector.(*dbConnector).Close(); err != nil {
			t.Error(err)
		}
	})
	setupConn, err := connector.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	directExec(t, setupConn, `CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`, nil)
	ins := prepareZeroAllocStmt(t, setupConn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	for i := 0; i < 32; i++ {
		if _, err := ins.Exec([]sqldriver.Value{fmt.Sprintf("k-%04d", i), int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := setupConn.Close(); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			c, err := connector.Connect(context.Background())
			if err != nil {
				errCh <- err
				return
			}
			defer func() { _ = c.Close() }()
			rangeStmt, err := c.Prepare(`SELECT COUNT(*) FROM docs WHERE id >= ? AND id <= ?`)
			if err != nil {
				errCh <- err
				return
			}
			defer func() { _ = rangeStmt.Close() }()
			scanStmt, err := c.Prepare(`SELECT COUNT(*) FROM docs WHERE n >= ?`)
			if err != nil {
				errCh <- err
				return
			}
			defer func() { _ = scanStmt.Close() }()
			dest := make([]sqldriver.Value, 1)
			for iter := 0; iter < 30; iter++ {
				if _, err := drainDirectQuery(rangeStmt, []sqldriver.Value{"k-0005", "k-0015"}, dest); err != nil {
					errCh <- err
					return
				}
				if got, ok := dest[0].(int64); !ok || got != 11 {
					errCh <- fmt.Errorf("worker %d range count = %v, want 11", worker, dest[0])
					return
				}
				if _, err := drainDirectQuery(scanStmt, []sqldriver.Value{int64(20)}, dest); err != nil {
					errCh <- err
					return
				}
				if got, ok := dest[0].(int64); !ok || got != 12 {
					errCh <- fmt.Errorf("worker %d scan count = %v, want 12", worker, dest[0])
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Part 2: Concurrent RF3 AcquireReplicatedDataReadInto & AcquireReplicatedTrustedPointReadInto.
	f := newReplicatedReadReuseFixture(t)
	manifest, err := f.claim.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	longID := "tenant-0123456789abcdef-region-us-east-key-0000000001"
	longDoc := []byte(fmt.Sprintf(`{"id":%q,"score":42}`, longID))
	f.claim.database.mu.RLock()
	tbl := f.claim.database.tables["docs"]
	longKeyStr, err := documentKey(longDoc, tbl.meta.PrimaryKey, tbl.primary, tbl.collection.MaxKeyBytes())
	f.claim.database.mu.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	longKey := []byte(longKeyStr)
	point := replicatedstate.PointReadResult{
		Found: true,
		Value: longDoc,
		Fence: f.cut.Fence(),
	}
	point.Fence.RelationManifestDigest = manifest
	params := []ParamType{ParamTypeText, ParamTypeText}
	options := replicatedReadReuseOptions()
	path := primaryPathsBytes(f.base.UserPrimaryKeys)
	pointSQL := `SELECT id, score FROM docs WHERE id = ?`

	rf3ErrCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			var lease ReplicatedReadLease
			var cursor Cursor
			argsData := []any{"a", "z"}
			argsPoint := []any{longID}
			keysPoint := [][]byte{longKey}
			for iter := 0; iter < 40; iter++ {
				if (worker+iter)%2 == 0 {
					err := f.claim.AcquireReplicatedDataReadInto(
						context.Background(), &f.cut, replicatedReadReuseScoreSQL, params, false, options, &lease,
					)
					if errors.Is(err, ErrReplicatedReadReuseUnsupported) {
						continue
					}
					if err != nil {
						rf3ErrCh <- err
						return
					}
					if err := lease.QueryInto(context.Background(), argsData, &cursor); err != nil {
						_ = lease.Abort(err)
						rf3ErrCh <- err
						return
					}
					if err := cursor.Close(); err != nil {
						_ = lease.Abort(err)
						rf3ErrCh <- err
						return
					}
					if err := lease.Finish(nil); err != nil {
						rf3ErrCh <- err
						return
					}
				} else {
					err := f.claim.AcquireReplicatedTrustedPointReadInto(
						context.Background(), 1, longKey, point, path, pointSQL, nil, false, options, &lease,
					)
					if errors.Is(err, ErrReplicatedReadReuseUnsupported) {
						continue
					}
					if err != nil {
						rf3ErrCh <- err
						return
					}
					if err := lease.QueryCandidateKeysInto(context.Background(), argsPoint, path, keysPoint, &cursor); err != nil {
						_ = lease.Abort(err)
						rf3ErrCh <- err
						return
					}
					if !cursor.Next() {
						_ = cursor.Close()
						_ = lease.Abort(nil)
						rf3ErrCh <- fmt.Errorf("worker %d missing row from trusted point read", worker)
						return
					}
					if err := cursor.Close(); err != nil {
						_ = lease.Abort(err)
						rf3ErrCh <- err
						return
					}
					if err := lease.Finish(nil); err != nil {
						rf3ErrCh <- err
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(rf3ErrCh)
	for err := range rf3ErrCh {
		t.Fatal(err)
	}
}

// --- Hot-Path Benchmarks -----------------------------------------------------

func BenchmarkZeroAllocDriverInsertSingleRow(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL CHECK (n > 0))`,
	)
	ins := prepareZeroAllocStmt(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	if _, err := ins.Exec([]sqldriver.Value{"warm-0", int64(1)}); err != nil {
		b.Fatal(err)
	}
	keys := make([]sqldriver.Value, b.N)
	for i := range keys {
		keys[i] = fmt.Sprintf("k-%09d", i)
	}
	args := []sqldriver.Value{nil, int64(42)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		args[0] = keys[i]
		if _, err := ins.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverInsertMultiRow4(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL CHECK (n > 0))`,
	)
	ins := prepareZeroAllocStmt(b, conn,
		`INSERT INTO docs (id, n) VALUES (?, ?), (?, ?), (?, ?), (?, ?)`,
	)
	if _, err := ins.Exec([]sqldriver.Value{
		"w0", int64(1), "w1", int64(2), "w2", int64(3), "w3", int64(4),
	}); err != nil {
		b.Fatal(err)
	}
	keys := make([]sqldriver.Value, b.N*4)
	for i := range keys {
		keys[i] = fmt.Sprintf("m-%09d", i)
	}
	args := []sqldriver.Value{nil, int64(1), nil, int64(2), nil, int64(3), nil, int64(4)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		base := i * 4
		args[0] = keys[base]
		args[2] = keys[base+1]
		args[4] = keys[base+2]
		args[6] = keys[base+3]
		if _, err := ins.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverInsertOnConflictDoNothing(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL CHECK (n > 0))`,
	)
	directExec(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`, []sqldriver.NamedValue{
		{Ordinal: 1, Value: "existing-key"},
		{Ordinal: 2, Value: int64(10)},
	})
	ins := prepareZeroAllocStmt(b, conn,
		`INSERT INTO docs (id, n) VALUES (?, ?) ON CONFLICT (id) DO NOTHING`,
	)
	args := []sqldriver.Value{"existing-key", int64(10)}
	if _, err := ins.Exec(args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ins.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverInsertOnConflictDoNothingMultiRow4(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL CHECK (n > 0))`,
	)
	for _, k := range []string{"e0", "e1", "e2", "e3"} {
		directExec(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`, []sqldriver.NamedValue{
			{Ordinal: 1, Value: k},
			{Ordinal: 2, Value: int64(10)},
		})
	}
	ins := prepareZeroAllocStmt(b, conn,
		`INSERT INTO docs (id, n) VALUES (?, ?), (?, ?), (?, ?), (?, ?) ON CONFLICT (id) DO NOTHING`,
	)
	args := []sqldriver.Value{"e0", int64(10), "e1", int64(20), "e2", int64(30), "e3", int64(40)}
	if _, err := ins.Exec(args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ins.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverUpdateWholeDoc(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	directExec(b, conn, `INSERT INTO docs VALUES (?)`, []sqldriver.NamedValue{
		{Ordinal: 1, Value: `{"id":"a","n":1}`},
	})
	upd := prepareZeroAllocStmt(b, conn, `UPDATE docs SET "$doc" = ? WHERE id = ?`)
	args := []sqldriver.Value{`{"id":"a","n":2}`, "a"}
	if _, err := upd.Exec(args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := upd.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverUpdateWholeDocColumnar(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE cdocs (id STRING PRIMARY KEY, n INTEGER NOT NULL) USING columnar`,
	)
	directExec(b, conn, `INSERT INTO cdocs VALUES (?)`, []sqldriver.NamedValue{
		{Ordinal: 1, Value: `{"id":"a","n":1}`},
	})
	upd := prepareZeroAllocStmt(b, conn, `UPDATE cdocs SET "$doc" = ? WHERE id = ?`)
	args := []sqldriver.Value{`{"id":"a","n":2}`, "a"}
	if _, err := upd.Exec(args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := upd.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverUpdateColumns(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	directExec(b, conn, `INSERT INTO docs VALUES (?)`, []sqldriver.NamedValue{
		{Ordinal: 1, Value: `{"id":"a","n":1}`},
	})
	upd := prepareZeroAllocStmt(b, conn, `UPDATE docs SET n = ? WHERE id = ?`)
	args := []sqldriver.Value{int64(2), "a"}
	if _, err := upd.Exec(args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := upd.Exec(args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverSelectPoint(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	directExec(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`, []sqldriver.NamedValue{
		{Ordinal: 1, Value: "a"},
		{Ordinal: 2, Value: int64(42)},
	})
	sel := prepareZeroAllocStmt(b, conn, `SELECT n FROM docs WHERE id = ?`)
	args := []sqldriver.Value{"a"}
	dest := make([]sqldriver.Value, 1)
	if n, err := drainDirectQuery(sel, args, dest); err != nil || n != 1 {
		b.Fatalf("warm point select = (%d, %v), want (1, nil)", n, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := drainDirectQuery(sel, args, dest); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverSelectRange(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	ins := prepareZeroAllocStmt(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	for i := 0; i < 64; i++ {
		if _, err := ins.Exec([]sqldriver.Value{fmt.Sprintf("k-%04d", i), int64(i)}); err != nil {
			b.Fatal(err)
		}
	}
	sel := prepareZeroAllocStmt(b, conn, `SELECT id, n FROM docs WHERE id >= ? AND id <= ?`)
	args := []sqldriver.Value{"k-0010", "k-0020"}
	dest := make([]sqldriver.Value, 2)
	if n, err := drainDirectQuery(sel, args, dest); err != nil || n != 11 {
		b.Fatalf("warm range select = (%d, %v), want (11, nil)", n, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := drainDirectQuery(sel, args, dest); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverSelectRangeCount(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	ins := prepareZeroAllocStmt(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	for i := 0; i < 64; i++ {
		if _, err := ins.Exec([]sqldriver.Value{fmt.Sprintf("k-%04d", i), int64(i)}); err != nil {
			b.Fatal(err)
		}
	}
	sel := prepareZeroAllocStmt(b, conn, `SELECT COUNT(*) FROM docs WHERE id >= ? AND id <= ?`)
	args := []sqldriver.Value{"k-0010", "k-0020"}
	dest := make([]sqldriver.Value, 1)
	if n, err := drainDirectQuery(sel, args, dest); err != nil || n != 1 {
		b.Fatalf("warm range count select = (%d, %v), want (1, nil)", n, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := drainDirectQuery(sel, args, dest); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverSelectFullScan(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	ins := prepareZeroAllocStmt(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	for i := 0; i < 64; i++ {
		if _, err := ins.Exec([]sqldriver.Value{fmt.Sprintf("k-%04d", i), int64(i)}); err != nil {
			b.Fatal(err)
		}
	}
	sel := prepareZeroAllocStmt(b, conn, `SELECT COUNT(*) FROM docs WHERE n >= ?`)
	args := []sqldriver.Value{int64(32)}
	dest := make([]sqldriver.Value, 1)
	if n, err := drainDirectQuery(sel, args, dest); err != nil || n != 1 {
		b.Fatalf("warm scan select = (%d, %v), want (1, nil)", n, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := drainDirectQuery(sel, args, dest); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocDriverSelectMultiPointLongKey(b *testing.B) {
	conn := openZeroAllocBenchConn(b,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`,
	)
	k1 := "tenant-0123456789abcdef-region-us-east-key-0001"
	k2 := "tenant-0123456789abcdef-region-us-east-key-0002"
	ins := prepareZeroAllocStmt(b, conn, `INSERT INTO docs (id, n) VALUES (?, ?)`)
	for _, kv := range [][2]any{{k1, int64(1)}, {k2, int64(2)}} {
		if _, err := ins.Exec([]sqldriver.Value{kv[0], kv[1]}); err != nil {
			b.Fatal(err)
		}
	}
	sel := prepareZeroAllocStmt(b, conn, `SELECT n FROM docs WHERE id IN (?, ?)`)
	args := []sqldriver.Value{k1, k2}
	dest := make([]sqldriver.Value, 1)
	if n, err := drainDirectQuery(sel, args, dest); err != nil || n != 2 {
		b.Fatalf("warm multi-point select = (%d, %v), want (2, nil)", n, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := drainDirectQuery(sel, args, dest); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocReplicatedDataRead(b *testing.B) {
	f := newReplicatedReadExecutorBenchFixture(b)
	sqlText := replicatedReadExecutorRangeSQL(32)
	params := []ParamType{ParamTypeText}
	args := []any{f.rangeIDs[0]}
	var cursor Cursor
	lease, err := f.claim.AcquireReplicatedDataRead(f.ctx, &f.cut, sqlText, params, false, f.options)
	if err != nil {
		b.Fatal(err)
	}
	if err := lease.QueryInto(f.ctx, args, &cursor); err != nil {
		b.Fatal(err)
	}
	if err := cursor.Close(); err != nil {
		b.Fatal(err)
	}
	if err := lease.Finish(nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lease, err := f.claim.AcquireReplicatedDataRead(f.ctx, &f.cut, sqlText, params, false, f.options)
		if err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryInto(f.ctx, args, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocReplicatedDataReadInto(b *testing.B) {
	f := newReplicatedReadExecutorBenchFixture(b)
	sqlText := replicatedReadExecutorRangeSQL(32)
	params := []ParamType{ParamTypeText}
	args := []any{f.rangeIDs[0]}
	var lease ReplicatedReadLease
	var cursor Cursor
	for range 2 {
		if err := f.claim.AcquireReplicatedDataReadInto(f.ctx, &f.cut, sqlText, params, false, f.options, &lease); err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryInto(f.ctx, args, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := f.claim.AcquireReplicatedDataReadInto(f.ctx, &f.cut, sqlText, params, false, f.options, &lease); err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryInto(f.ctx, args, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocReplicatedTrustedPointReadInto(b *testing.B) {
	f := newReplicatedReadExecutorBenchFixture(b)
	manifest, err := f.claim.machine.RelationManifestDigest()
	if err != nil {
		b.Fatal(err)
	}
	id, key, raw, found, _ := f.pointAt(0, true)
	point := replicatedstate.PointReadResult{
		Found: found,
		Value: raw,
		Fence: f.cut.Fence(),
	}
	point.Fence.RelationManifestDigest = manifest
	args := []any{id}
	keys := [][]byte{key}
	var lease ReplicatedReadLease
	var cursor Cursor
	for range 2 {
		if err := f.claim.AcquireReplicatedTrustedPointReadInto(
			f.ctx, 1, key, point, f.primaryPath,
			replicatedReadExecutorPointSQL, nil, false, f.options, &lease,
		); err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryCandidateKeysInto(f.ctx, args, f.primaryPath, keys, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := f.claim.AcquireReplicatedTrustedPointReadInto(
			f.ctx, 1, key, point, f.primaryPath,
			replicatedReadExecutorPointSQL, nil, false, f.options, &lease,
		); err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryCandidateKeysInto(f.ctx, args, f.primaryPath, keys, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZeroAllocReplicatedTrustedPointReadIntoLongKey(b *testing.B) {
	f := newReplicatedReadExecutorBenchFixture(b)
	manifest, err := f.claim.machine.RelationManifestDigest()
	if err != nil {
		b.Fatal(err)
	}
	longID := "tenant-0123456789abcdef-region-us-east-key-0000000001"
	longDoc := []byte(fmt.Sprintf(`{"id":%q,"bucket":"b0","score":42,"payload":"hello"}`, longID))
	f.claim.database.mu.RLock()
	tbl := f.claim.database.tables["docs"]
	longKeyStr, err := documentKey(longDoc, tbl.meta.PrimaryKey, tbl.primary, tbl.collection.MaxKeyBytes())
	f.claim.database.mu.RUnlock()
	if err != nil {
		b.Fatal(err)
	}
	longKey := []byte(longKeyStr)
	point := replicatedstate.PointReadResult{
		Found: true,
		Value: longDoc,
		Fence: f.cut.Fence(),
	}
	point.Fence.RelationManifestDigest = manifest
	args := []any{longID}
	keys := [][]byte{longKey}
	var lease ReplicatedReadLease
	var cursor Cursor
	for range 2 {
		if err := f.claim.AcquireReplicatedTrustedPointReadInto(
			f.ctx, 1, longKey, point, f.primaryPath,
			replicatedReadExecutorPointSQL, nil, false, f.options, &lease,
		); err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryCandidateKeysInto(f.ctx, args, f.primaryPath, keys, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := f.claim.AcquireReplicatedTrustedPointReadInto(
			f.ctx, 1, longKey, point, f.primaryPath,
			replicatedReadExecutorPointSQL, nil, false, f.options, &lease,
		); err != nil {
			b.Fatal(err)
		}
		if err := lease.QueryCandidateKeysInto(f.ctx, args, f.primaryPath, keys, &cursor); err != nil {
			b.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
		if err := lease.Finish(nil); err != nil {
			b.Fatal(err)
		}
	}
}

var _ = query.ExecOptions{}
