package driver

import (
	"context"
	"path/filepath"
	"testing"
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
