package driver

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
)

func copyTestNulls(rows int, isNull func(int) bool) ([]uint64, int) {
	words := make([]uint64, (rows+63)/64)
	n := 0
	for r := range rows {
		if isNull(r) {
			words[r>>6] |= uint64(1) << uint(r&63)
			n++
		}
	}
	return words, n
}

func copyTestBytesCol(vals []string, nullFn func(int) bool) CopyColumnBatch {
	nulls, nCount := copyTestNulls(len(vals), nullFn)
	data := make([]byte, 0, len(vals)*16)
	offs := make([]uint32, 1, len(vals)+1)
	for i, s := range vals {
		if !nullFn(i) {
			data = append(data, s...)
		}
		offs = append(offs, uint32(len(data)))
	}
	return CopyColumnBatch{
		Kind:      CopyColumnBytes,
		Data:      data,
		Offsets:   offs,
		Nulls:     nulls,
		NullCount: nCount,
	}
}

func TestCopyBulkWriterRoundTripAndAtomicity(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "copybulk.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	execSQL := func(q string) {
		t.Helper()
		st, err := sess.Prepare(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer st.Close()
		if _, err := st.Exec(ctx, nil); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	execSQL(`CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		score DOUBLE PRECISION,
		active BOOLEAN,
		label TEXT,
		note TEXT,
		ts TIMESTAMPTZ
	)`)

	// Omit nullable column `note` (no default) to verify omission handling.
	cols := []string{"id", "score", "active", "label", "ts"}
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "items", cols)
	if err != nil || !ok || bw == nil {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}
	ids := []int64{10, 20, 30, 40}
	scores := []float64{1.5, 0, -2.25, 3.0}
	flags := []bool{true, false, true, false}
	sNulls, sNC := copyTestNulls(4, func(i int) bool { return i == 2 })
	fNulls, fNC := copyTestNulls(4, func(int) bool { return false })
	iNulls, iNC := copyTestNulls(4, func(int) bool { return false })
	labels := copyTestBytesCol([]string{"plain", "with\ttab\"quote", "", "last"}, func(i int) bool { return i == 2 })
	tss := copyTestBytesCol([]string{"2026-01-15 12:34:56+00", "", "2000-01-01 00:00:00+00", "2026-02-01 01:02:03+00"}, func(i int) bool { return i == 1 })

	batch := []CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: ids, Nulls: iNulls, NullCount: iNC},
		{Kind: CopyColumnFloat64, Floats: scores, Nulls: sNulls, NullCount: sNC},
		{Kind: CopyColumnBool, Bools: flags, Nulls: fNulls, NullCount: fNC},
		labels,
		tss,
	}
	if err := bw.WriteBatch(batch, 4); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Verify duplicate PK against committed snapshot fails and rolls back atomically.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw2, ok, err := sess.BeginCopyBulk(ctx, "items", cols)
	if err != nil || !ok {
		t.Fatalf("BeginCopyBulk 2: ok=%v err=%v", ok, err)
	}
	dupIDs := []int64{50, 20}
	dNulls, dNC := copyTestNulls(2, func(int) bool { return false })
	dupBatch := []CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: dupIDs, Nulls: dNulls, NullCount: dNC},
		{Kind: CopyColumnFloat64, Floats: []float64{1, 2}, Nulls: dNulls, NullCount: dNC},
		{Kind: CopyColumnBool, Bools: []bool{true, false}, Nulls: dNulls, NullCount: dNC},
		copyTestBytesCol([]string{"a", "b"}, func(int) bool { return false }),
		copyTestBytesCol([]string{"2026-01-15 00:00:00+00", "2026-01-15 00:00:01+00"}, func(int) bool { return false }),
	}
	if err := bw2.WriteBatch(dupBatch, 2); err == nil {
		t.Fatal("expected duplicate PK error")
	}
	bw2.Close()
	if err := sess.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Verify row count is still 4 (no partial insert of id=50).
	qst, err := sess.Prepare(ctx, `SELECT COUNT(*) FROM items`)
	if err != nil {
		t.Fatal(err)
	}
	defer qst.Close()
	cur, err := qst.Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatal("expected COUNT row")
	}
	if got, ok := cur.Cell(0).Int64(); !ok || got != 4 {
		t.Fatalf("expected 4 committed rows after rollback, got %d (ok=%v)", got, ok)
	}
}

func TestCopyBulkWriterFailClosedFallbacks(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "copyfallback.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	execSQL := func(q string) {
		t.Helper()
		st, err := sess.Prepare(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer st.Close()
		if _, err := st.Exec(ctx, nil); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	execSQL(`CREATE TABLE with_idx (id BIGINT PRIMARY KEY, v BIGINT)`)
	execSQL(`CREATE INDEX idx_v ON with_idx (v)`)
	execSQL(`CREATE TABLE with_check (id BIGINT PRIMARY KEY, v BIGINT CHECK (v > 0))`)
	execSQL(`CREATE TABLE with_json (id BIGINT PRIMARY KEY, payload JSONB)`)
	execSQL(`CREATE TABLE with_def (id BIGINT PRIMARY KEY, v BIGINT DEFAULT 7, x BIGINT)`)

	for _, tc := range []struct {
		table string
		cols  []string
	}{
		{"with_idx", []string{"id", "v"}},
		{"with_check", []string{"id", "v"}},
		{"with_json", []string{"id", "payload"}},
		{"with_def", []string{"id", "x"}}, // omits column with DEFAULT
	} {
		if err := sess.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		bw, ok, err := sess.BeginCopyBulk(ctx, tc.table, tc.cols)
		if err != nil || ok || bw != nil {
			t.Fatalf("%s: expected fail-closed fallback, got ok=%v err=%v", tc.table, ok, err)
		}
		_ = sess.Rollback(ctx)
	}
}

func TestCopyBulkWriterRotatedDuplicateRollback(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "copyrot.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	st, err := sess.Prepare(ctx, `CREATE TABLE items (id BIGINT PRIMARY KEY, v BIGINT)`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Exec(ctx, nil); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	makeBatch := func(ids, vs []int64) []CopyColumnBatch {
		n, nc := copyTestNulls(len(ids), func(int) bool { return false })
		return []CopyColumnBatch{
			{Kind: CopyColumnInt64, Ints: ids, Nulls: n, NullCount: nc},
			{Kind: CopyColumnInt64, Ints: vs, Nulls: n, NullCount: nc},
		}
	}
	cols := []string{"id", "v"}

	// Case 1: duplicate inside one unsorted/rotated batch.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "items", cols)
	if err != nil || !ok {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch(makeBatch([]int64{50, 10, 30, 10}, []int64{1, 2, 3, 4}), 4); err == nil {
		t.Fatal("expected intra-batch duplicate PK error")
	}
	bw.Close()
	if err := sess.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Case 2: duplicate across two rotated batches ([50,60,70] then [10,60,20]).
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err = sess.BeginCopyBulk(ctx, "items", cols)
	if err != nil || !ok {
		t.Fatalf("BeginCopyBulk 2: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch(makeBatch([]int64{50, 60, 70}, []int64{1, 2, 3}), 3); err != nil {
		t.Fatalf("batch 1: %v", err)
	}
	if err := bw.WriteBatch(makeBatch([]int64{10, 60, 20}, []int64{4, 5, 6}), 3); err == nil {
		t.Fatal("expected cross-batch duplicate PK error")
	}
	bw.Close()
	if err := sess.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	qst, err := sess.Prepare(ctx, `SELECT COUNT(*) FROM items`)
	if err != nil {
		t.Fatal(err)
	}
	defer qst.Close()
	cur, err := qst.Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatal("expected COUNT row")
	}
	if got, ok := cur.Cell(0).Int64(); !ok || got != 0 {
		t.Fatalf("expected 0 committed rows after rollbacks, got %d (ok=%v)", got, ok)
	}
}

func TestWideColumnarCopyNoSkipHighCardMultiBlockAndSeal(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "widecopy.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	execSQL := func(q string) {
		t.Helper()
		st, err := sess.Prepare(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer st.Close()
		if _, err := st.Exec(ctx, nil); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	queryCount := func(q string) int64 {
		t.Helper()
		st, err := sess.Prepare(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer st.Close()
		cur, err := st.Query(ctx, nil)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer cur.Close()
		if !cur.Next() {
			t.Fatalf("expected row from %q", q)
		}
		n, ok := cur.Cell(0).Int64()
		if !ok {
			t.Fatalf("expected int64 from %q", q)
		}
		return n
	}

	// No skip_columns specified: trace_id is unique high-cardinality TEXT.
	execSQL(`CREATE TABLE logs (
		id BIGINT PRIMARY KEY,
		ts BIGINT NOT NULL,
		service TEXT NOT NULL,
		trace_id TEXT NOT NULL,
		body TEXT NOT NULL
	) USING columnar PARTITION BY RANGE (ts) WITH (cluster_by = 'service,ts', partition_interval = '3600000', retention = '7d')`)

	const totalRows = 72_000
	const baseTS int64 = 1_767_225_600_000
	cols := []string{"id", "ts", "service", "trace_id", "body"}

	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "logs", cols)
	if err != nil || !ok || bw == nil {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}
	const chunk = 4096
	for start := 0; start < totalRows; start += chunk {
		n := min(chunk, totalRows-start)
		ids := make([]int64, n)
		tss := make([]int64, n)
		svcs := make([]string, n)
		traces := make([]string, n)
		bodies := make([]string, n)
		for i := range n {
			id := int64(start + i + 1)
			ids[i] = id
			tss[i] = baseTS + id
			svcs[i] = "svc-" + string(rune('a'+id%8))
			traces[i] = "tr-" + string([]byte{
				'0' + byte((id/100000)%10),
				'0' + byte((id/10000)%10),
				'0' + byte((id/1000)%10),
				'0' + byte((id/100)%10),
				'0' + byte((id/10)%10),
				'0' + byte(id%10),
			}) + "-abcdef012345"
			if id == 68_000 {
				bodies[i] = "fatal upstream_timeout needle"
			} else {
				bodies[i] = "request completed ok"
			}
		}
		nulls, nc := copyTestNulls(n, func(int) bool { return false })
		batch := []CopyColumnBatch{
			{Kind: CopyColumnInt64, Ints: ids, Nulls: nulls, NullCount: nc},
			{Kind: CopyColumnInt64, Ints: tss, Nulls: nulls, NullCount: nc},
			copyTestBytesCol(svcs, func(int) bool { return false }),
			copyTestBytesCol(traces, func(int) bool { return false }),
			copyTestBytesCol(bodies, func(int) bool { return false }),
		}
		if err := bw.WriteBatch(batch, n); err != nil {
			t.Fatalf("WriteBatch start=%d: %v", start, err)
		}
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if got := queryCount(`SELECT COUNT(*) FROM logs`); got != totalRows {
		t.Fatalf("COUNT(*) after COPY = %d, want %d", got, totalRows)
	}
	// ALTER TABLE logs SEAL on already-sealed >65,536-row overflowed-key partition must succeed.
	execSQL(`ALTER TABLE logs SEAL`)
	if got := queryCount(`SELECT COUNT(*) FROM logs`); got != totalRows {
		t.Fatalf("COUNT(*) after SEAL = %d, want %d", got, totalRows)
	}
	if got := queryCount(`SELECT COUNT(*) FROM logs WHERE body LIKE '%upstream_timeout%'`); got != 1 {
		t.Fatalf("needle COUNT(*) = %d, want 1", got)
	}

	// Verify duplicate PK crossing the 65,536-row block boundary fails closed with zero partial rows.
	execSQL(`CREATE TABLE logs_dup (
		id BIGINT PRIMARY KEY,
		ts BIGINT NOT NULL,
		service TEXT NOT NULL
	) USING columnar PARTITION BY RANGE (ts) WITH (cluster_by = 'service,ts', partition_interval = '3600000', retention = '7d')`)
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw2, ok, err := sess.BeginCopyBulk(ctx, "logs_dup", []string{"id", "ts", "service"})
	if err != nil || !ok {
		t.Fatalf("BeginCopyBulk dup: ok=%v err=%v", ok, err)
	}
	var dupErr error
	for start := 0; start < 70_000 && dupErr == nil; start += chunk {
		n := min(chunk, 70_000-start)
		ids := make([]int64, n)
		tss := make([]int64, n)
		svcs := make([]string, n)
		for i := range n {
			id := int64(start + i + 1)
			if id == 69_000 {
				id = 123 // duplicate from block 0!
			}
			ids[i] = id
			tss[i] = baseTS + int64(start+i+1)
			svcs[i] = "svc-a"
		}
		nulls, nc := copyTestNulls(n, func(int) bool { return false })
		dupErr = bw2.WriteBatch([]CopyColumnBatch{
			{Kind: CopyColumnInt64, Ints: ids, Nulls: nulls, NullCount: nc},
			{Kind: CopyColumnInt64, Ints: tss, Nulls: nulls, NullCount: nc},
			copyTestBytesCol(svcs, func(int) bool { return false }),
		}, n)
	}
	bw2.Close()
	if dupErr == nil {
		dupErr = sess.Commit(ctx)
	} else {
		_ = sess.Rollback(ctx)
	}
	if dupErr == nil {
		t.Fatal("expected duplicate PK across 65,536-row block boundary to fail")
	}
	if got := queryCount(`SELECT COUNT(*) FROM logs_dup`); got != 0 {
		t.Fatalf("expected 0 committed rows in logs_dup after failed COPY, got %d", got)
	}
}

func TestWideColumnarCopySealThenInsertAndReopen(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "seal_insert.db")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	execSQL := func(s *Session, q string) {
		t.Helper()
		st, err := s.Prepare(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer st.Close()
		if _, err := st.Exec(ctx, nil); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	queryCount := func(s *Session, q string) int64 {
		t.Helper()
		st, err := s.Prepare(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		defer st.Close()
		cur, err := st.Query(ctx, nil)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer cur.Close()
		if !cur.Next() {
			t.Fatalf("expected row from %q", q)
		}
		n, ok := cur.Cell(0).Int64()
		if !ok {
			t.Fatalf("expected int64 from %q", q)
		}
		return n
	}

	execSQL(sess, `CREATE TABLE logs (
		id BIGINT PRIMARY KEY,
		ts BIGINT NOT NULL,
		service TEXT NOT NULL,
		body TEXT NOT NULL
	) USING columnar PARTITION BY RANGE (ts) WITH (cluster_by = 'service,ts', partition_interval = '3600000', retention = '7d', skip_columns = 'body')`)

	const baseTS int64 = 1_767_225_600_000
	const n = 5000
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "logs", []string{"id", "ts", "service", "body"})
	if err != nil || !ok || bw == nil {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}
	ids := make([]int64, n)
	tss := make([]int64, n)
	svcs := make([]string, n)
	bodies := make([]string, n)
	for i := range n {
		ids[i] = int64(i + 1)
		tss[i] = baseTS + int64(i)*100
		svcs[i] = "svc-a"
		bodies[i] = "ok"
	}
	nulls, nc := copyTestNulls(n, func(int) bool { return false })
	if err := bw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: ids, Nulls: nulls, NullCount: nc},
		{Kind: CopyColumnInt64, Ints: tss, Nulls: nulls, NullCount: nc},
		copyTestBytesCol(svcs, func(int) bool { return false }),
		copyTestBytesCol(bodies, func(int) bool { return false }),
	}, n); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	sess.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen DB so child partition tables start with freeLoaded == false.
	db2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	sess2, err := db2.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()

	// SEAL -> INSERT -> SELECT must succeed with zero "reclaimer already holds" errors!
	execSQL(sess2, `ALTER TABLE logs SEAL`)
	execSQL(sess2, `INSERT INTO logs (id, ts, service, body) VALUES (99999, 1767225600500, 'svc-z', 'after_seal_needle')`)
	if got := queryCount(sess2, `SELECT COUNT(*) FROM logs`); got != n+1 {
		t.Fatalf("COUNT(*) after SEAL+INSERT = %d, want %d", got, n+1)
	}
	if got := queryCount(sess2, `SELECT COUNT(*) FROM logs WHERE body LIKE '%after_seal_needle%'`); got != 1 {
		t.Fatalf("needle COUNT(*) after SEAL+INSERT = %d, want 1", got)
	}
}

func TestCopyInputColumnPositions(t *testing.T) {
	cols := []string{"q", "p", "o", "n", "m", "l", "k", "j", "i", "h", "g", "f", "e", "d", "c", "b", "a"}
	for _, n := range []int{1, 16, 17} {
		var input copyInputColumns
		if !input.init(cols[:n]) || input.position("missing") != -1 {
			t.Fatalf("invalid projection of %d columns", n)
		}
		for i, k := range cols[:n] {
			if got := input.position(k); got != i {
				t.Fatalf("position of %q = %d, want %d", k, got, i)
			}
		}
		var duplicate copyInputColumns
		if duplicate.init(append(cols[:n:n], cols[0])) {
			t.Fatalf("accepted duplicate in %d columns", n+1)
		}
	}
}

func TestCopyBulkClockUsesMicroseconds(t *testing.T) {
	ctx := context.Background()
	pinnedStmt := time.Date(2025, 6, 15, 12, 34, 56, 0, time.UTC).UnixMicro()
	pinnedTx := time.Date(2024, 3, 20, 8, 15, 30, 0, time.UTC).UnixMicro()

	cases := []struct {
		name     string
		clock    query.Clock
		wantDate string
		wantTS   string
	}{
		{
			name:     "statement_clock",
			clock:    query.Clock{Statement: pinnedStmt, Transaction: pinnedTx},
			wantDate: "2025-06-15",
			wantTS:   "2025-06-15T12:34:56",
		},
		{
			name:     "transaction_clock_fallback",
			clock:    query.Clock{Statement: 0, Transaction: pinnedTx},
			wantDate: "2024-03-20",
			wantTS:   "2024-03-20T08:15:30",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(filepath.Join(t.TempDir(), "clock.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			sess, err := db.NewSession(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close()
			if _, err := sess.Exec(ctx, `CREATE TABLE clk_items (id BIGINT PRIMARY KEY, d DATE NOT NULL, ts TIMESTAMPTZ NOT NULL)`); err != nil {
				t.Fatal(err)
			}
			sess.SetClock(tc.clock)
			if err := sess.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			bw, ok, err := sess.BeginCopyBulk(ctx, "clk_items", []string{"id", "d", "ts"})
			if err != nil || !ok || bw == nil {
				t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
			}
			noNulls, nc := copyTestNulls(1, func(int) bool { return false })
			batch := []CopyColumnBatch{
				{Kind: CopyColumnInt64, Ints: []int64{1}, Nulls: noNulls, NullCount: nc},
				copyTestBytesCol([]string{"today"}, func(int) bool { return false }),
				copyTestBytesCol([]string{tc.wantTS + "+00"}, func(int) bool { return false }),
			}
			if err := bw.WriteBatch(batch, 1); err != nil {
				t.Fatalf("WriteBatch: %v", err)
			}
			bw.Close()
			if err := sess.Commit(ctx); err != nil {
				t.Fatalf("Commit: %v", err)
			}

			cur, err := sess.Query(ctx, `SELECT d, ts FROM clk_items WHERE id = 1`)
			if err != nil {
				t.Fatalf("select: %v", err)
			}
			defer cur.Close()
			if !cur.Next() {
				t.Fatal("expected 1 row")
			}
			gotDate, okD := cur.Cell(0).Text()
			gotTS, okT := cur.Cell(1).Text()
			if !okD || gotDate != tc.wantDate {
				t.Fatalf("DATE = %q (ok=%v), want %q", cur.Cell(0).String(), okD, tc.wantDate)
			}
			if !okT || !strings.HasPrefix(gotTS, tc.wantTS) {
				t.Fatalf("TIMESTAMPTZ = %q (ok=%v), want prefix %q", cur.Cell(1).String(), okT, tc.wantTS)
			}
		})
	}
}
