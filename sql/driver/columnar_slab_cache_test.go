package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
)

func TestColumnarSlabCacheSharingInvalidationAndBudget(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "slabs.vdb"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if _, err := sess.Exec(ctx, `CREATE TABLE metrics (
		id BIGINT PRIMARY KEY,
		a BIGINT,
		b BIGINT,
		c BIGINT,
		d BIGINT,
		tag TEXT
	) USING columnar`); err != nil {
		t.Fatalf("create: %v", err)
	}
	for i := 1; i <= 128; i++ {
		if _, err := sess.Exec(ctx, fmt.Sprintf(
			"INSERT INTO metrics (id, a, b, c, d, tag) VALUES (%d, %d, %d, %d, %d, 'tag-%d')",
			i, i*2, i*3, i*4, i*5, i%8,
		)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	// Query A requests (a, b, c); Query B requests (a, d, c).
	// Shared columns (a, c) must point to the exact same immutable *directColumnarCol.
	pA, err := sess.Prepare(ctx, `SELECT a, b FROM metrics WHERE c > 0`)
	if err != nil {
		t.Fatalf("prepare A: %v", err)
	}
	defer func() { _ = pA.Close() }()

	pB, err := sess.Prepare(ctx, `SELECT a, d FROM metrics WHERE c > 0`)
	if err != nil {
		t.Fatalf("prepare B: %v", err)
	}
	defer func() { _ = pB.Close() }()

	dst := make([]byte, 0, 16<<10)
	if _, rows, handled, err := pA.WriteDirectPGv3(ctx, dst[:0], []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1, 1}, nil, nil); err != nil || !handled || rows != 128 {
		t.Fatalf("exec A: rows=%d handled=%v err=%v", rows, handled, err)
	}
	if _, rows, handled, err := pB.WriteDirectPGv3(ctx, dst[:0], []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1, 1}, nil, nil); err != nil || !handled || rows != 128 {
		t.Fatalf("exec B: rows=%d handled=%v err=%v", rows, handled, err)
	}

	scA := pA.statement.directColScan
	scB := pB.statement.directColScan
	colA_inA := scA.cache.cols[scA.cache.projPos[0]]
	colA_inB := scB.cache.cols[scB.cache.projPos[0]]
	if colA_inA == nil || colA_inA != colA_inB {
		t.Fatalf("expected shared *directColumnarCol for column 'a', got A=%p B=%p", colA_inA, colA_inB)
	}
	colC_inA := scA.cache.cols[scA.whereCols[0]]
	colC_inB := scB.cache.cols[scB.whereCols[0]]
	if colC_inA == nil || colC_inA != colC_inB {
		t.Fatalf("expected shared *directColumnarCol for column 'c', got A=%p B=%p", colC_inA, colC_inB)
	}

	// Write advances generation and invalidates stale slabs cleanly.
	if _, err := sess.Exec(ctx, `INSERT INTO metrics (id, a, b, c, d, tag) VALUES (129, 258, 387, 516, 645, 'tag-1')`); err != nil {
		t.Fatalf("insert 129: %v", err)
	}
	if _, rows, handled, err := pA.WriteDirectPGv3(ctx, dst[:0], []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1, 1}, nil, nil); err != nil || !handled || rows != 129 {
		t.Fatalf("exec A after insert: rows=%d handled=%v err=%v", rows, handled, err)
	}
	if colA_after := scA.cache.cols[scA.cache.projPos[0]]; colA_after == colA_inA {
		t.Fatal("expected new generation slab pointer after INSERT")
	}

	// DROP + CREATE TABLE with identical name gets a fresh slabTableID.
	oldID := scA.tableID
	if _, err := sess.Exec(ctx, `DROP TABLE metrics`); err != nil {
		t.Fatalf("drop: %v", err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE metrics (
		id BIGINT PRIMARY KEY,
		a BIGINT,
		b BIGINT,
		c BIGINT,
		d BIGINT,
		tag TEXT
	) USING columnar`); err != nil {
		t.Fatalf("recreate: %v", err)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO metrics (id, a, b, c, d, tag) VALUES (1, 10, 20, 30, 40, 'fresh')`); err != nil {
		t.Fatalf("insert fresh: %v", err)
	}
	pFresh, err := sess.Prepare(ctx, `SELECT a, b FROM metrics WHERE c > 0`)
	if err != nil {
		t.Fatalf("prepare fresh: %v", err)
	}
	defer func() { _ = pFresh.Close() }()
	if _, rows, handled, err := pFresh.WriteDirectPGv3(ctx, dst[:0], []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{1, 1}, nil, nil); err != nil || !handled || rows != 1 {
		t.Fatalf("exec fresh: rows=%d handled=%v err=%v", rows, handled, err)
	}
	if newID := pFresh.statement.directColScan.tableID; newID == oldID {
		t.Fatalf("expected distinct slabTableID after DROP+CREATE, both=%d", oldID)
	}

	// Budget check.
	if got := sess.conn.db.ensureColSlabs().cache.Bytes(); got > defaultColSlabCacheBytes {
		t.Fatalf("colSlabs Bytes() = %d > budget %d", got, defaultColSlabCacheBytes)
	}

	// Concurrent -race stress: 16 goroutines running WHERE + GROUP BY on string tag column.
	for i := 2; i <= 64; i++ {
		if _, err := sess.Exec(ctx, fmt.Sprintf(
			"INSERT INTO metrics (id, a, b, c, d, tag) VALUES (%d, %d, %d, %d, %d, 'tag-%d')",
			i, i*2, i*3, i*4, i*5, i%4,
		)); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, sErr := db.NewSession(ctx)
			if sErr != nil {
				errs <- sErr
				return
			}
			defer func() { _ = s.Close() }()
			pW, pErr := s.Prepare(ctx, `SELECT id, tag FROM metrics WHERE tag = 'tag-1'`)
			if pErr != nil {
				errs <- pErr
				return
			}
			defer func() { _ = pW.Close() }()
			pG, pErr := s.Prepare(ctx, `SELECT tag, COUNT(*) FROM metrics GROUP BY tag`)
			if pErr != nil {
				errs <- pErr
				return
			}
			defer func() { _ = pG.Close() }()
			buf := make([]byte, 0, 8<<10)
			for range 10 {
				if _, _, handled, e := pW.WriteDirectPGv3(ctx, buf[:0], []int32{pgDirectOIDInt8, pgDirectOIDText}, []int16{0, 0}, nil, nil); e != nil || !handled {
					errs <- fmt.Errorf("where: handled=%v err=%v", handled, e)
					return
				}
				if _, _, handled, e := pG.WriteDirectPGv3(ctx, buf[:0], []int32{pgDirectOIDText, pgDirectOIDInt8}, []int16{0, 0}, nil, nil); e != nil || !handled {
					errs <- fmt.Errorf("group: handled=%v err=%v", handled, e)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
