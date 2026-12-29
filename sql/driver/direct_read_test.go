package driver

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

func setupDirectReadItemsDB(tb testing.TB, rows int) *Database {
	tb.Helper()
	db, err := Open(filepath.Join(tb.TempDir(), "direct_items.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(context.Background())
	if err != nil {
		_ = db.Close()
		tb.Fatalf("new session: %v", err)
	}
	defer sess.Close()
	if _, err := sess.Exec(context.Background(), `CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		grp BIGINT NOT NULL,
		val BIGINT NOT NULL
	)`); err != nil {
		_ = db.Close()
		tb.Fatalf("create table: %v", err)
	}
	if err := sess.Begin(context.Background(), TxOptions{}); err != nil {
		_ = db.Close()
		tb.Fatalf("begin: %v", err)
	}
	for i := 1; i <= rows; i++ {
		if _, err := sess.Exec(context.Background(), fmt.Sprintf(`INSERT INTO items (id, grp, val) VALUES (%d, %d, %d)`, i, i%8, i*10)); err != nil {
			_ = db.Close()
			tb.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := sess.Commit(context.Background()); err != nil {
		_ = db.Close()
		tb.Fatalf("commit: %v", err)
	}
	return db
}

func TestDirectReadSizesAndZeroAllocs(t *testing.T) {
	t.Logf("sizeof(directRead)=%d sizeof(PointFieldScratch)=%d sizeof(FieldRangeScratch)=%d",
		reflect.TypeFor[directRead]().Size(),
		reflect.TypeFor[durable.PointFieldScratch]().Size(),
		reflect.TypeFor[durable.FieldRangeScratch]().Size(),
	)
	if sz := reflect.TypeFor[directRead]().Size(); sz > 512 {
		t.Fatalf("sizeof(directRead) = %d, want <= 512 (scratch must not be embedded by value)", sz)
	}

	ctx := context.Background()
	db := setupDirectReadItemsDB(t, 256)
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	colOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	dst := make([]byte, 0, 8192)

	// Point SELECT
	pPt, err := sess.Prepare(ctx, `SELECT id, grp, val FROM items WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	defer pPt.Close()
	for range 4 {
		var rows int64
		var handled bool
		dst, rows, handled, err = pPt.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{42}, 1, nil)
		if err != nil || !handled || rows != 1 {
			t.Fatalf("point warmup: rows=%d handled=%v err=%v", rows, handled, err)
		}
	}
	ptAllocs := testing.AllocsPerRun(200, func() {
		var rows int64
		var handled bool
		dst, rows, handled, err = pPt.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{42}, 1, nil)
		if err != nil || !handled || rows != 1 {
			t.Fatalf("point hot: rows=%d handled=%v err=%v", rows, handled, err)
		}
	})
	if ptAllocs != 0 {
		t.Fatalf("point warm allocs = %.2f, want 0", ptAllocs)
	}
	if d := pPt.statement.direct; d == nil || d.table == nil || d.scratch == nil || d.span != nil {
		t.Fatalf("point plan scratch state invalid: %+v", d)
	}

	// Range SELECT
	pRng, err := sess.Prepare(ctx, `SELECT id, grp, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer pRng.Close()
	for range 4 {
		var rows int64
		var handled bool
		dst, rows, handled, err = pRng.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{10, 73}, 2, nil)
		if err != nil || !handled || rows != 64 {
			t.Fatalf("range warmup: rows=%d handled=%v err=%v", rows, handled, err)
		}
	}
	rngAllocs := testing.AllocsPerRun(200, func() {
		var rows int64
		var handled bool
		dst, rows, handled, err = pRng.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{10, 73}, 2, nil)
		if err != nil || !handled || rows != 64 {
			t.Fatalf("range hot: rows=%d handled=%v err=%v", rows, handled, err)
		}
	})
	if rngAllocs != 0 {
		t.Fatalf("range warm allocs = %.2f, want 0", rngAllocs)
	}
	if d := pRng.statement.direct; d == nil || d.table == nil || d.span == nil || d.scratch != nil || d.vals != nil {
		t.Fatalf("range plan scratch state invalid: %+v", d)
	}

	// Declined SELECT (GROUP BY)
	pDec, err := sess.Prepare(ctx, `SELECT grp, COUNT(*) FROM items GROUP BY grp`)
	if err != nil {
		t.Fatal(err)
	}
	defer pDec.Close()
	_ = pDec.statement.directRead()
	if d := pDec.statement.direct; d == nil || d.table != nil || d.scratch != nil || d.span != nil {
		t.Fatalf("expected declined directRead plan with nil scratches, got %+v", d)
	}
}

// A bound that the statement computes reads the same rows, by the same path,
// as its value does.
func TestDirectReadComputedBounds(t *testing.T) {
	ctx := context.Background()
	db := setupDirectReadItemsDB(t, 600)
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	prepare := func(src string) *Prepared {
		p, err := sess.Prepare(ctx, src)
		if err != nil {
			t.Fatal(src, err)
		}
		t.Cleanup(func() { p.Close() })
		return p
	}
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8}
	read := func(p *Prepared, dst []byte, params [2]int64, n int) ([]byte, int64, bool) {
		dst, rows, ok, err := p.WriteDirectPGv3Int64(ctx, dst[:0], oids, nil, params, n, nil)
		if err != nil {
			t.Fatal(err)
		}
		return dst, rows, ok
	}
	plain := prepare(`SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id`)
	point := prepare(`SELECT id, val FROM items WHERE id = $1`)
	bounds := []struct {
		computed *Prepared
		last     func(a int64) int64
	}{
		{prepare(`SELECT id, val FROM items WHERE id BETWEEN $1 AND $1 + 63 ORDER BY id`), func(a int64) int64 { return a + 63 }},
		{prepare(`SELECT id, val FROM items WHERE id >= $1 AND id <= $1 * 2 - 7`), func(a int64) int64 { return a*2 - 7 }},
	}
	key := prepare(`SELECT id, val FROM items WHERE id = $1 + 5`)

	var got, want []byte
	check := func() {
		t.Helper()
		for a := int64(0); a < 620; a += 7 {
			for i, b := range bounds {
				var gotRows, wantRows int64
				var gotOK, wantOK bool
				got, gotRows, gotOK = read(b.computed, got, [2]int64{a, a}, 2)
				want, wantRows, wantOK = read(plain, want, [2]int64{a, b.last(a)}, 2)
				if !gotOK || !wantOK || gotRows != wantRows || !bytes.Equal(got, want) {
					t.Fatalf("bounds %d of %d: %d rows (direct %v), want %d (direct %v)", i, a, gotRows, gotOK, wantRows, wantOK)
				}
			}
			var gotOK, wantOK bool
			got, _, gotOK = read(key, got, [2]int64{a}, 1)
			want, _, wantOK = read(point, want, [2]int64{a + 5}, 1)
			if !gotOK || !wantOK || !bytes.Equal(got, want) {
				t.Fatalf("key %d + 5: direct %v, want the row of %d", a, gotOK, a+5)
			}
		}
	}
	check()
	// Rows that wait for a fold.
	for _, src := range []string{
		`UPDATE items SET val = val + 1000 WHERE id IN (40, 41, 44, 90, 300, 301)`,
		`DELETE FROM items WHERE id IN (43, 91, 302)`,
		`INSERT INTO items (id, grp, val) VALUES (605, 1, 5), (603, 1, 3), (43, 2, 7)`,
	} {
		p := prepare(src)
		if _, err := p.Exec(ctx, nil); err != nil {
			t.Fatal(src, err)
		}
		check()
	}
	if allocs := testing.AllocsPerRun(100, func() { got, _, _ = read(bounds[0].computed, got, [2]int64{20, 20}, 2) }); allocs != 0 {
		t.Fatalf("%.1f allocations, want 0", allocs)
	}
	// What does not fit the type is for the executor to refuse.
	for _, a := range []int64{math.MaxInt64 - 5, math.MaxInt32 - 5} {
		if _, _, ok := read(bounds[0].computed, got, [2]int64{a, a}, 2); ok {
			t.Fatalf("%d + 63 was answered directly", a)
		}
	}
}
