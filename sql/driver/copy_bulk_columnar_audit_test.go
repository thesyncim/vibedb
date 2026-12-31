package driver

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestWideColumnarCopyRejectsDuplicateFloat64PKAcrossBlocks(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_dup_f64.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	st, err := sess.Prepare(ctx, `CREATE TABLE f64_wide (id DOUBLE PRECISION PRIMARY KEY, v BIGINT) USING columnar`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Exec(ctx, nil); err != nil {
		st.Close()
		t.Fatal(err)
	}
	st.Close()

	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	cw, ok, err := sess.BeginCopyBulk(ctx, "f64_wide", []string{"id", "v"})
	if err != nil || !ok || cw == nil {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}

	// Block 0: 65,536 strictly ascending float64 PKs (starts at 0.0).
	const blockRows = 65536
	ids := make([]float64, blockRows)
	vals := make([]int64, blockRows)
	for i := range blockRows {
		ids[i] = float64(i)
		vals[i] = int64(i)
	}
	noNulls := make([]uint64, (blockRows+63)/64)
	if err := cw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnFloat64, Floats: ids, Nulls: noNulls},
		{Kind: CopyColumnInt64, Ints: vals, Nulls: noNulls},
	}, blockRows); err != nil {
		t.Fatalf("WriteBatch block 0: %v", err)
	}

	// Block 1: duplicate -0.0 (collides with +0.0) and duplicate 1.0 across blocks.
	dupIDs := []float64{math.Copysign(0, -1), 1.0}
	dupVals := []int64{99, 100}
	if err := cw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnFloat64, Floats: dupIDs, Nulls: make([]uint64, 1)},
		{Kind: CopyColumnInt64, Ints: dupVals, Nulls: make([]uint64, 1)},
	}, 2); err != nil && !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("WriteBatch block 1 unexpected err: %v", err)
	}

	cw.Close()
	baseG := runtime.NumGoroutine()
	if err := sess.Commit(ctx); !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("expected ErrDuplicatePrimaryKey on duplicate float64 PK across wide blocks, got %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseG && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseG+1 {
		t.Fatalf("goroutine leak after failed wide COPY commit: before=%d after=%d", baseG, got)
	}
}

func TestWideColumnarCopyRejectsDuplicateInt64PKAcrossBlocksAndCleansUp(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_dup_i64.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	st, err := sess.Prepare(ctx, `CREATE TABLE i64_wide (id BIGINT PRIMARY KEY, v BIGINT) USING columnar`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Exec(ctx, nil); err != nil {
		st.Close()
		t.Fatal(err)
	}
	st.Close()

	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	cw, ok, err := sess.BeginCopyBulk(ctx, "i64_wide", []string{"id", "v"})
	if err != nil || !ok || cw == nil {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}
	const blockRows = 65536
	ids := make([]int64, blockRows)
	for i := range blockRows {
		ids[i] = int64(i + 1)
	}
	noNulls := make([]uint64, (blockRows+63)/64)
	if err := cw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: ids, Nulls: noNulls},
		{Kind: CopyColumnInt64, Ints: ids, Nulls: noNulls},
	}, blockRows); err != nil {
		t.Fatalf("WriteBatch block 0: %v", err)
	}
	if err := cw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: []int64{42}, Nulls: make([]uint64, 1)},
		{Kind: CopyColumnInt64, Ints: []int64{999}, Nulls: make([]uint64, 1)},
	}, 1); err != nil && !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("WriteBatch block 1 unexpected err: %v", err)
	}
	cw.Close()
	if err := sess.Commit(ctx); !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("expected ErrDuplicatePrimaryKey across wide int64 blocks, got %v", err)
	}
}

func TestWideColumnarCopyRollbackNoGoroutineLeak(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_rb.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	st, err := sess.Prepare(ctx, `CREATE TABLE rb_wide (id BIGINT PRIMARY KEY, s TEXT) USING columnar`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Exec(ctx, nil); err != nil {
		st.Close()
		t.Fatal(err)
	}
	st.Close()

	rollback := func() {
		t.Helper()
		if err := sess.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		cw, ok, err := sess.BeginCopyBulk(ctx, "rb_wide", []string{"id", "s"})
		if err != nil || !ok || cw == nil {
			t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
		}
		const blockRows = 65536
		ids := make([]int64, blockRows)
		ss := make([]string, blockRows)
		for i := range blockRows {
			ids[i] = int64(i + 1)
			ss[i] = strings.Repeat("x", 8)
		}
		noNulls := make([]uint64, (blockRows+63)/64)
		if err := cw.WriteBatch([]CopyColumnBatch{
			{Kind: CopyColumnInt64, Ints: ids, Nulls: noNulls},
			copyTestBytesCol(ss, func(int) bool { return false }),
		}, blockRows); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
		if err := sess.Rollback(ctx); err != nil {
			t.Fatalf("Rollback: %v", err)
		}
	}
	// The first bulk write starts the store's own goroutines, which stay.
	rollback()
	baseG := runtime.NumGoroutine()
	rollback()
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseG && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseG+1 {
		t.Fatalf("goroutine leak after wide COPY rollback: before=%d after=%d", baseG, got)
	}
}

func TestWideColumnarCopyRealAndTextCanonicalAndOIDDecline(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_real_text.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	// OID must be declined from wide columnar COPY.
	mustExecSQL(t, sess, `CREATE TABLE oid_wide (id BIGINT PRIMARY KEY, o OID) USING columnar`)
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if bw, ok, err := sess.BeginCopyBulk(ctx, "oid_wide", []string{"id", "o"}); err != nil || ok || bw != nil {
		t.Fatalf("expected wide COPY decline for OID column, got ok=%v bw=%v err=%v", ok, bw, err)
	}
	_ = sess.Rollback(ctx)

	// REAL PK/value overflow, -0 normalization, VARCHAR(n)/CHAR(n)/NAME rules.
	mustExecSQL(t, sess, `CREATE TABLE real_wide (id REAL PRIMARY KEY, v REAL, vc VARCHAR(4), bp CHAR(4), nm NAME) USING columnar`)
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "real_wide", []string{"id", "v", "vc", "bp", "nm"})
	if err != nil || !ok || bw.wide == nil {
		t.Fatalf("BeginCopyBulk(real_wide): ok=%v err=%v", ok, err)
	}
	longName := strings.Repeat("a", 80)
	if err := bw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnFloat64, Floats: []float64{math.Copysign(0, -1), 1e40}, Nulls: make([]uint64, 1)},
		{Kind: CopyColumnFloat64, Floats: []float64{math.Copysign(0, -1), 1.0}, Nulls: make([]uint64, 1)},
		copyTestBytesCol([]string{"ab  ", "cd"}, func(int) bool { return false }),
		copyTestBytesCol([]string{"xy  ", "zz"}, func(int) bool { return false }),
		copyTestBytesCol([]string{longName, "short"}, func(int) bool { return false }),
	}, 2); err == nil {
		t.Fatal("expected REAL overflow error for 1e40")
	}
	bw.Close()
	_ = sess.Rollback(ctx)

	// Valid row with -0 PK, trailing spaces in BPCHAR, and >63-byte NAME.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err = sess.BeginCopyBulk(ctx, "real_wide", []string{"id", "v", "vc", "bp", "nm"})
	if err != nil || !ok || bw.wide == nil {
		t.Fatalf("BeginCopyBulk(real_wide valid): ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnFloat64, Floats: []float64{math.Copysign(0, -1)}, Nulls: make([]uint64, 1)},
		{Kind: CopyColumnFloat64, Floats: []float64{math.Copysign(0, -1)}, Nulls: make([]uint64, 1)},
		copyTestBytesCol([]string{"ab  "}, func(int) bool { return false }),
		copyTestBytesCol([]string{"xy  "}, func(int) bool { return false }),
		copyTestBytesCol([]string{longName}, func(int) bool { return false }),
	}, 1); err != nil {
		t.Fatalf("WriteBatch valid: %v", err)
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	rows := mustQueryAllStrings(t, sess, `SELECT vc, bp, nm FROM real_wide WHERE id = 0`, 3)
	if len(rows) != 1 || rows[0][0] != `"ab  "` || rows[0][1] != `"xy"` || rows[0][2] != `"`+strings.Repeat("a", 63)+`"` {
		t.Fatalf("unexpected row: %q", rows)
	}
}

func TestWideColumnarCopyArrayLiteralParsingRules(t *testing.T) {
	// Unsupported typed array must decline wide COPY.
	if _, ok := classifyWideDynCol(&schemaFieldMeta{Types: uint16(store.SchemaArray), SQLType: "DOUBLE PRECISION[]"}); ok {
		t.Fatal("expected unsupported typed array to decline classifyWideDynCol")
	}
	// Empty SQLType uses arrElemAuto and preserves int/bool literals.
	ds, ok := classifyWideDynCol(&schemaFieldMeta{Types: uint16(store.SchemaArray)})
	if !ok || ds.elemKind != arrElemAuto {
		t.Fatalf("expected arrElemAuto for empty SQLType, got %+v ok=%v", ds, ok)
	}
	cases := []struct {
		name     string
		src      string
		elemKind arrayElemKind
		boolArr  bool
		want     string
		wantOK   bool
	}{
		{"auto_ints", `{1,2,-3,NULL}`, arrElemAuto, false, `[1,2,-3,null]`, true},
		{"auto_bools", `{t,f,TRUE,false}`, arrElemAuto, false, `[true,false,true,false]`, true},
		{"auto_quoted_stays_str", `{"1","t","NULL"}`, arrElemAuto, false, `["1","t","NULL"]`, true},
		{"int_quoted", `{"1","2",NULL}`, arrElemInt, false, `[1,2,null]`, true},
		{"int_bad_quoted", `{"abc"}`, arrElemInt, false, ``, false},
		{"bool_quoted", `{"t","f"}`, arrElemNone, true, `[true,false]`, true},
		{"unescape_before_trim", `{foo\ }`, arrElemText, false, `["foo "]`, true},
		{"escaped_null_is_str", `{\NULL}`, arrElemText, false, `["NULL"]`, true},
		{"invalid_utf8", "{a,\xff}", arrElemText, false, ``, false},
		{"unescaped_brace", `{a{b}`, arrElemText, false, ``, false},
		{"unescaped_rbrace", `{a}b}`, arrElemText, false, ``, false},
		{"unescaped_quote", `{a"b}`, arrElemText, false, ``, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := appendWidePGArrayToJSON(nil, []byte(tc.src), tc.elemKind, tc.boolArr)
			if ok != tc.wantOK {
				t.Fatalf("src=%q: ok=%v want=%v got=%q", tc.src, ok, tc.wantOK, string(got))
			}
			if ok && string(got) != tc.want {
				t.Fatalf("src=%q: got=%q want=%q", tc.src, string(got), tc.want)
			}
		})
	}
}

func TestWideColumnarCopyConcurrentInsertPreservesDataAndAtomicity(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wide_conc.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s1, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	mustExecSQL(t, s1, `CREATE TABLE conc_wide (id BIGINT PRIMARY KEY, v BIGINT) USING columnar`)

	// s1 starts wide COPY on empty table, s2 inserts id=1 and commits before s1 commits.
	if err := s1.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := s1.BeginCopyBulk(ctx, "conc_wide", []string{"id", "v"})
	if err != nil || !ok || bw.wide == nil {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch([]int64{2, 3}, nil),
		makeWideIntBatch([]int64{20, 30}, nil),
	}, 2); err != nil {
		t.Fatal(err)
	}
	mustExecSQL(t, s2, `INSERT INTO conc_wide (id, v) VALUES (1, 10)`)
	bw.Close()
	if err := s1.Commit(ctx); err != nil {
		t.Fatalf("s1 Commit: %v", err)
	}
	if got := mustQueryInt64(t, s1, `SELECT COUNT(*) FROM conc_wide`); got != 3 {
		t.Fatalf("COUNT(*) after concurrent insert + wide COPY = %d, want 3", got)
	}

	// Atomicity: multi-block (>65536 rows) COPY failing on block 1 leaves zero new rows.
	mustExecSQL(t, s1, `CREATE TABLE atom_wide (id BIGINT PRIMARY KEY, v BIGINT) USING columnar`)
	if err := s1.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err = s1.BeginCopyBulk(ctx, "atom_wide", []string{"id", "v"})
	if err != nil || !ok || bw.wide == nil {
		t.Fatalf("BeginCopyBulk atom_wide: ok=%v err=%v", ok, err)
	}
	const blockRows = 65536
	ids := make([]int64, blockRows)
	for i := range blockRows {
		ids[i] = int64(i + 1)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch(ids, nil),
		makeWideIntBatch(ids, nil),
	}, blockRows); err != nil {
		t.Fatalf("WriteBatch block 0: %v", err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch([]int64{10}, nil),
		makeWideIntBatch([]int64{99}, nil),
	}, 1); err != nil && !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("WriteBatch block 1: %v", err)
	}
	bw.Close()
	_ = s1.Rollback(ctx)
	if got := mustQueryInt64(t, s1, `SELECT COUNT(*) FROM atom_wide`); got != 0 {
		t.Fatalf("COUNT(*) after rolled-back multi-block COPY = %d, want 0", got)
	}
}

func TestCopyBulkRejectsNumericSecondBeginAndBadUTF8AndFloatPK(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "bulk_fixes.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	// NUMERIC must be rejected from BeginCopyBulk.
	mustExecSQL(t, sess, `CREATE TABLE num_tbl (id BIGINT PRIMARY KEY, a NUMERIC)`)
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if bw, ok, err := sess.BeginCopyBulk(ctx, "num_tbl", []string{"id", "a"}); err != nil || ok || bw != nil {
		t.Fatalf("expected NUMERIC decline, got ok=%v bw=%v err=%v", ok, bw, err)
	}
	_ = sess.Rollback(ctx)

	// Second BeginCopyBulk on same table in same tx must be declined.
	mustExecSQL(t, sess, `CREATE TABLE dup_begin (id BIGINT PRIMARY KEY, v BIGINT)`)
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw1, ok, err := sess.BeginCopyBulk(ctx, "dup_begin", []string{"id", "v"})
	if err != nil || !ok || bw1 == nil {
		t.Fatalf("first BeginCopyBulk failed: ok=%v err=%v", ok, err)
	}
	if bw2, ok2, err2 := sess.BeginCopyBulk(ctx, "dup_begin", []string{"id", "v"}); err2 != nil || ok2 || bw2 != nil {
		t.Fatalf("expected second BeginCopyBulk decline, got ok=%v bw=%v err=%v", ok2, bw2, err2)
	}
	bw1.Close()
	_ = sess.Rollback(ctx)

	// REAL PK narrowing and -0 normalization + int64 batch into float64 PK.
	mustExecSQL(t, sess, `CREATE TABLE fpk_tbl (id REAL PRIMARY KEY, v BIGINT)`)
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "fpk_tbl", []string{"id", "v"})
	if err != nil || !ok || bw == nil {
		t.Fatalf("BeginCopyBulk fpk_tbl: ok=%v err=%v", ok, err)
	}
	err = bw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnFloat64, Floats: []float64{math.Copysign(0, -1), 0.0}, Nulls: make([]uint64, 1)},
		makeWideIntBatch([]int64{1, 2}, nil),
	}, 2)
	bw.Close()
	_ = sess.Rollback(ctx)
	if !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("expected dup PK on -0 and +0 REAL PKs, got %v", err)
	}

	mustExecSQL(t, sess, `CREATE TABLE f64_int_tbl (id DOUBLE PRECISION PRIMARY KEY, v BIGINT)`)
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err = sess.BeginCopyBulk(ctx, "f64_int_tbl", []string{"id", "v"})
	if err != nil || !ok || bw == nil {
		t.Fatalf("BeginCopyBulk f64_int_tbl: ok=%v err=%v", ok, err)
	}
	err = bw.WriteBatch([]CopyColumnBatch{
		makeWideIntBatch([]int64{1, 1}, nil),
		makeWideIntBatch([]int64{10, 20}, nil),
	}, 2)
	bw.Close()
	_ = sess.Rollback(ctx)
	if !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("expected dup PK for int64 batch into float64 PK, got %v", err)
	}

	// Invalid UTF-8 rejected in appendOrderedCopyPKBytes and appendCopyBytesJSON.
	if _, err := appendOrderedCopyPKBytes(nil, []byte{0xff, 0xfe}, 64); err == nil {
		t.Fatal("expected error for invalid UTF-8 in appendOrderedCopyPKBytes")
	}
	if _, _, _, err := appendCopyBytesJSON(nil, nil, []byte{0xff}, &typedColumn{kind: typedNone}, time.Time{}); err == nil {
		t.Fatal("expected error for invalid UTF-8 in appendCopyBytesJSON")
	}
	_ = durable.ErrKeyTooLarge
}
