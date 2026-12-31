package driver

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/thesyncim/vibekit/orderedkey"
)

func execBulkSQL(t *testing.T, ctx context.Context, sess *Session, q string) {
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

func queryCountSQL(t *testing.T, ctx context.Context, sess *Session, q string) int64 {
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
		t.Fatalf("query %q returned no rows", q)
	}
	v, ok := cur.Cell(0).Int64()
	if !ok {
		t.Fatalf("query %q returned non-int64", q)
	}
	return v
}

func makeRichBulkBatch(ids []int64, base int) []CopyColumnBatch {
	n := len(ids)
	seqs := make([]int64, n)
	ratios := make([]float64, n)
	flags := make([]bool, n)
	zNulls, zNC := copyTestNulls(n, func(int) bool { return false })
	rNulls, rNC := copyTestNulls(n, func(i int) bool { return (base+i)%7 == 0 })
	bNulls, bNC := copyTestNulls(n, func(i int) bool { return (base+i)%17 == 0 })

	labels := make([]string, n)
	tss := make([]string, n)
	for i := range n {
		k := base + i
		seqs[i] = int64(k*31 - 500)
		if k%19 == 0 {
			ratios[i] = math.Copysign(0, -1) // verify -0.0 normalization
		} else {
			ratios[i] = float64(k) * 0.25
		}
		flags[i] = k%3 == 0
		switch k % 5 {
		case 0:
			labels[i] = fmt.Sprintf("plain_%d", k%97)
		case 1:
			labels[i] = fmt.Sprintf("tab\tquote\"_%d", k%31)
		case 2:
			labels[i] = fmt.Sprintf("line\nback\\_%d", k%29)
		case 3:
			labels[i] = ""
		default:
			labels[i] = fmt.Sprintf("utf8_café_%d", k%19)
		}
		tss[i] = fmt.Sprintf("2026-01-%02d %02d:%02d:%02d+00", (k%28)+1, k%24, k%60, (k*7)%60)
	}

	return []CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: ids, Nulls: zNulls, NullCount: zNC},
		{Kind: CopyColumnInt64, Ints: seqs, Nulls: zNulls, NullCount: zNC},
		{Kind: CopyColumnFloat64, Floats: ratios, Nulls: rNulls, NullCount: rNC},
		{Kind: CopyColumnBool, Bools: flags, Nulls: bNulls, NullCount: bNC},
		copyTestBytesCol(labels, func(i int) bool { return (base+i)%11 == 0 }),
		copyTestBytesCol(tss, func(i int) bool { return (base+i)%13 == 0 }),
	}
}

func TestCopyBulkDirectSlabMonotonicAndReopenParity(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "direct_mono.db")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	const ddl = `CREATE TABLE events (id BIGINT PRIMARY KEY, seq BIGINT, ratio DOUBLE PRECISION, active BOOLEAN, label TEXT, ts TIMESTAMPTZ)`
	execBulkSQL(t, ctx, sess, ddl)

	const total = 10_000
	const batch = 4096
	cols := []string{"id", "seq", "ratio", "active", "label", "ts"}
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "events", cols)
	if err != nil || !ok || bw == nil || bw.slab == nil {
		t.Fatalf("expected direct slab writer, got ok=%v err=%v slab=%v", ok, err, bw != nil && bw.slab != nil)
	}
	for off := 0; off < total; off += batch {
		n := min(batch, total-off)
		ids := make([]int64, n)
		for i := range n {
			ids[i] = int64(off + i + 1)
		}
		if err := bw.WriteBatch(makeRichBulkBatch(ids, off), n); err != nil {
			t.Fatalf("WriteBatch off=%d: %v", off, err)
		}
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := queryCountSQL(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != total {
		t.Fatalf("count before reopen = %d, want %d", got, total)
	}
	_ = sess.Close()
	_ = db.Close()

	// Reopen and verify persistence + exact decoded values including nulls and escapes.
	db2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	sess2, err := db2.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()
	if got := queryCountSQL(t, ctx, sess2, `SELECT COUNT(*) FROM events`); got != total {
		t.Fatalf("count after reopen = %d, want %d", got, total)
	}

	st, err := sess2.Prepare(ctx, `SELECT id, seq, ratio, active, label, ts FROM events ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cur, err := st.Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	row := 0
	for cur.Next() {
		id, ok := cur.Cell(0).Int64()
		if !ok || id != int64(row+1) {
			t.Fatalf("row %d id=%d ok=%v", row, id, ok)
		}
		seq, ok := cur.Cell(1).Int64()
		if !ok || seq != int64(row*31-500) {
			t.Fatalf("row %d seq=%d want %d", row, seq, row*31-500)
		}
		if row%7 == 0 {
			if !cur.Cell(2).IsNull() {
				t.Fatalf("row %d ratio expected NULL", row)
			}
		} else {
			f, ok := cur.Cell(2).Float64()
			want := float64(row) * 0.25
			if row%19 == 0 {
				want = 0
			}
			if !ok || f != want {
				t.Fatalf("row %d ratio=%v want %v", row, f, want)
			}
		}
		if row%17 == 0 {
			if !cur.Cell(3).IsNull() {
				t.Fatalf("row %d active expected NULL", row)
			}
		} else {
			b, ok := cur.Cell(3).Bool()
			if !ok || b != (row%3 == 0) {
				t.Fatalf("row %d active=%v want %v", row, b, row%3 == 0)
			}
		}
		if row%11 == 0 {
			if !cur.Cell(4).IsNull() {
				t.Fatalf("row %d label expected NULL", row)
			}
		}
		if row%13 == 0 {
			if !cur.Cell(5).IsNull() {
				t.Fatalf("row %d ts expected NULL", row)
			}
		}
		row++
	}
	if row != total {
		t.Fatalf("scanned %d rows, want %d", row, total)
	}
}

func TestCopyBulkDirectSlabOutOfOrderAndMultiIntExtremes(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "direct_ooo.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	execBulkSQL(t, ctx, sess, `CREATE TABLE events (id BIGINT PRIMARY KEY, seq BIGINT, ratio DOUBLE PRECISION, active BOOLEAN, label TEXT, ts TIMESTAMPTZ)`)

	cols := []string{"id", "seq", "ratio", "active", "label", "ts"}
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "events", cols)
	if err != nil || !ok || bw.slab == nil {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}
	// Batch 1: rotated high range including MaxInt64.
	b1 := []int64{1000, 900, 950, math.MaxInt64, 800, 850}
	if err := bw.WriteBatch(makeRichBulkBatch(b1, 0), len(b1)); err != nil {
		t.Fatalf("batch 1: %v", err)
	}
	// Batch 2: lower range including MinInt64 and 0.
	b2 := []int64{0, -100, math.MinInt64, 10, -5, 50}
	if err := bw.WriteBatch(makeRichBulkBatch(b2, 10), len(b2)); err != nil {
		t.Fatalf("batch 2: %v", err)
	}
	// Batch 3: overlapping middle range (triggers immediate cross-batch dup check).
	b3 := []int64{75, 825, -1, 920}
	if err := bw.WriteBatch(makeRichBulkBatch(b3, 20), len(b3)); err != nil {
		t.Fatalf("batch 3: %v", err)
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	st, err := sess.Prepare(ctx, `SELECT id FROM events ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cur, err := st.Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	want := []int64{math.MinInt64, -100, -5, -1, 0, 10, 50, 75, 800, 825, 850, 900, 920, 950, 1000, math.MaxInt64}
	var got []int64
	for cur.Next() {
		v, _ := cur.Cell(0).Int64()
		got = append(got, v)
	}
	if len(got) != len(want) {
		t.Fatalf("len=%d want %d: got=%v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("pos %d: got=%d want=%d (all=%v)", i, got[i], want[i], got)
		}
	}
}

func TestCopyBulkDirectSlabLazyMaterializationRYOW(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "direct_ryow.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	execBulkSQL(t, ctx, sess, `CREATE TABLE events (id BIGINT PRIMARY KEY, seq BIGINT, ratio DOUBLE PRECISION, active BOOLEAN, label TEXT, ts TIMESTAMPTZ)`)

	cols := []string{"id", "seq", "ratio", "active", "label", "ts"}
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "events", cols)
	if err != nil || !ok || bw.slab == nil {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}
	ids := make([]int64, 500)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	if err := bw.WriteBatch(makeRichBulkBatch(ids, 0), len(ids)); err != nil {
		t.Fatal(err)
	}
	bw.Close()

	// Intervening read + mutation in the same transaction must materialize the slab cleanly.
	if got := queryCountSQL(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 500 {
		t.Fatalf("in-tx COUNT(*) = %d, want 500", got)
	}
	execBulkSQL(t, ctx, sess, `DELETE FROM events WHERE id = 10`)
	execBulkSQL(t, ctx, sess, `UPDATE events SET seq = 999999 WHERE id = 20`)
	execBulkSQL(t, ctx, sess, `INSERT INTO events (id, seq, ratio, active, label, ts) VALUES (999, 42, 1.5, true, 'extra', '2026-01-01 00:00:00+00')`)
	if got := queryCountSQL(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 500 {
		t.Fatalf("post-mutation in-tx COUNT(*) = %d, want 500", got)
	}
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := queryCountSQL(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 500 {
		t.Fatalf("post-commit COUNT(*) = %d, want 500", got)
	}
	if got := queryCountSQL(t, ctx, sess, `SELECT seq FROM events WHERE id = 20`); got != 999999 {
		t.Fatalf("updated seq = %d, want 999999", got)
	}
}

func TestCopyBulkDirectSlabDuplicateRollbackAndFloatReject(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "direct_dup.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	execBulkSQL(t, ctx, sess, `CREATE TABLE events (id BIGINT PRIMARY KEY, seq BIGINT, ratio DOUBLE PRECISION, active BOOLEAN, label TEXT, ts TIMESTAMPTZ)`)

	cols := []string{"id", "seq", "ratio", "active", "label", "ts"}
	// Non-finite float rejected and rolled back.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "events", cols)
	if err != nil || !ok || bw.slab == nil {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}
	bad := makeRichBulkBatch([]int64{1, 2}, 1)
	bad[2].Floats[1] = math.NaN()
	if err := bw.WriteBatch(bad, 2); err == nil {
		t.Fatal("expected NaN rejection error")
	}
	bw.Close()
	_ = sess.Rollback(ctx)

	// Duplicate across overlapping batches rejected and rolled back.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err = sess.BeginCopyBulk(ctx, "events", cols)
	if err != nil || !ok || bw.slab == nil {
		t.Fatalf("BeginCopyBulk 2: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch(makeRichBulkBatch([]int64{10, 20, 30}, 0), 3); err != nil {
		t.Fatal(err)
	}
	if err := bw.WriteBatch(makeRichBulkBatch([]int64{5, 20, 40}, 3), 3); err == nil {
		t.Fatal("expected duplicate PK error")
	}
	bw.Close()
	_ = sess.Rollback(ctx)

	if got := queryCountSQL(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 0 {
		t.Fatalf("expected 0 rows after rollbacks, got %d", got)
	}
}

func TestCopySmashFastInt64OrderedKeyAndFloatParity(t *testing.T) {
	// Byte-exact parity for orderedkey.AppendInt64Ascending across extremes, powers of 10, and random values.
	checkInt := func(v int64) {
		t.Helper()
		var nb [24]byte
		want, ok := orderedkey.AppendNumber(nil, strconv.AppendInt(nb[:0], v, 10), orderedkey.Ascending)
		if !ok {
			t.Fatalf("AppendNumber failed for %d", v)
		}
		got := orderedkey.AppendInt64Ascending(nil, v)
		if !bytes.Equal(got, want) {
			t.Fatalf("v=%d: got=%x want=%x", v, got, want)
		}
	}
	for _, v := range []int64{math.MinInt64, math.MinInt64 + 1, -1, 0, 1, math.MaxInt64 - 1, math.MaxInt64} {
		checkInt(v)
	}
	for v := int64(-2000); v <= 2000; v++ {
		checkInt(v)
	}
	p := int64(1)
	for range 19 {
		checkInt(p)
		checkInt(-p)
		checkInt(p - 1)
		checkInt(-(p - 1))
		p *= 10
	}
	rng := rand.New(rand.NewPCG(0xc0ffee, 0x12345678))
	for range 20_000 {
		checkInt(int64(rng.Uint64()))
	}

	// Clinger parseFloat64Fast exact parity vs strconv.ParseFloat.
	for _, s := range []string{"0", "-0", "0.0", "0.125", "12345.6789", "-999999999999999", "0.000000000000123", "1.5"} {
		want, err := strconv.ParseFloat(s, 64)
		if err != nil {
			t.Fatalf("ParseFloat(%q): %v", s, err)
		}
		got, ok := parseFloat64Fast([]byte(s))
		if !ok || math.Float64bits(got) != math.Float64bits(want) {
			t.Fatalf("parseFloat64Fast(%q): ok=%v got=%v (%x) want=%v (%x)", s, ok, got, math.Float64bits(got), want, math.Float64bits(want))
		}
	}
	for _, s := range []string{"1e10", "1.2345678901234567", "NaN", "Inf", "-"} {
		if _, ok := parseFloat64Fast([]byte(s)); ok {
			t.Fatalf("expected fallback for %q", s)
		}
	}
}

func TestCopyBulkDirectSlabBatchLargerThanChunkRows(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "slab_large_batch.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	mustExecSQL(t, sess, `CREATE TABLE large_slab (id BIGINT PRIMARY KEY, v BIGINT)`)
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, "large_slab", []string{"id", "v"})
	if err != nil || !ok || bw.slab == nil {
		t.Fatalf("BeginCopyBulk: ok=%v err=%v", ok, err)
	}
	const n1 = copySlabChunkRows + 500
	ids := make([]int64, n1)
	vals := make([]int64, n1)
	for i := range n1 {
		ids[i] = int64(i + 1)
		vals[i] = int64((i + 1) * 2)
	}
	noNulls := make([]uint64, (n1+63)/64)
	if err := bw.WriteBatch([]CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: ids, Nulls: noNulls},
		{Kind: CopyColumnInt64, Ints: vals, Nulls: noNulls},
	}, n1); err != nil {
		t.Fatalf("WriteBatch n1: %v", err)
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := queryCountSQL(t, ctx, sess, `SELECT COUNT(*) FROM large_slab`); got != n1 {
		t.Fatalf("COUNT(*) = %d, want %d", got, n1)
	}
}
