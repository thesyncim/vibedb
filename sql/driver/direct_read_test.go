package driver

import (
	"context"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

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
	db := setupConcurrentVRS1DB(t, 256)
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
