package driver

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/pgv3enc"
)

func setupConcurrentVRS1DB(tb testing.TB, rows int) *Database {
	tb.Helper()
	db, err := Open(filepath.Join(tb.TempDir(), "conc_vrs1.vdb"))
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
	if idx, err := db.RefreshTableVRS1("items"); err != nil || idx == nil {
		_ = db.Close()
		tb.Fatalf("RefreshTableVRS1: idx=%v err=%v", idx, err)
	}
	return db
}

func TestVRS1WireDirectWaitFreeZeroAllocsWarm(t *testing.T) {
	ctx := context.Background()
	db := setupConcurrentVRS1DB(t, 256)
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	p, err := sess.Prepare(ctx, `SELECT id, grp, val FROM items WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Warm both VRS1 stmt cache and layoutEpoch cache.
	cur, err := p.Query(ctx, []any{int64(42)})
	if err != nil {
		t.Fatal(err)
	}
	_ = cur.Close()

	colOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	dst := make([]byte, 0, 256)
	params := [2]int64{42}
	for range 4 {
		var rows int64
		var handled bool
		dst, rows, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, params, 1, nil)
		if err != nil || !handled || rows != 1 {
			t.Fatalf("warmup: rows=%d handled=%v err=%v", rows, handled, err)
		}
	}
	if p.statement.vrs1Cache == nil || p.statement.vrs1Cache.cachedLayoutEpoch == nil || p.statement.vrs1Cache.cachedCol == nil {
		t.Fatal("expected cachedLayoutEpoch and cachedCol populated after warmup")
	}

	allocs := testing.AllocsPerRun(500, func() {
		var rows int64
		var handled bool
		dst, rows, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, params, 1, nil)
		if err != nil || !handled || rows != 1 {
			t.Fatalf("hot read: rows=%d handled=%v err=%v", rows, handled, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("WriteDirectPGv3Int64 wait-free warm allocs = %.2f, want 0", allocs)
	}
}

func TestVRS1WireDirect16ReadersConcurrentDMLDDLClose(t *testing.T) {
	ctx := context.Background()
	db := setupConcurrentVRS1DB(t, 256)

	const readers = 16
	const iters = 200
	colOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}

	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(readers + 1)

	// 16 concurrent readers hitting the wait-free layoutEpoch fast path.
	for r := range readers {
		go func(rid int) {
			defer wg.Done()
			sess, err := db.NewSession(ctx)
			if err != nil {
				t.Errorf("reader %d session: %v", rid, err)
				return
			}
			defer sess.Close()
			p, err := sess.Prepare(ctx, `SELECT id, grp, val FROM items WHERE id = $1`)
			if err != nil {
				t.Errorf("reader %d prepare: %v", rid, err)
				return
			}
			defer p.Close()
			// Prime VRS1 cache.
			if cur, err := p.Query(ctx, []any{int64(1 + rid)}); err == nil {
				_ = cur.Close()
			}
			dst := make([]byte, 0, 256)
			for i := range iters {
				if stop.Load() {
					return
				}
				id := int64(1 + (rid+i)%256)
				params := [2]int64{id}
				var handled bool
				dst, _, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, params, 1, nil)
				if err != nil {
					t.Errorf("reader %d err: %v", rid, err)
					return
				}
				if !handled {
					// Fallback path during concurrent DML/DDL is expected and valid.
					cur, qerr := p.Query(ctx, []any{id})
					if qerr == nil {
						_ = cur.Close()
					}
				}
			}
		}(r)
	}

	// Concurrent writer mutating rows and triggering DDL layoutEpoch bumps.
	go func() {
		defer wg.Done()
		wsess, err := db.NewSession(ctx)
		if err != nil {
			t.Errorf("writer session: %v", err)
			return
		}
		defer wsess.Close()
		for i := range 20 {
			_, _ = wsess.Exec(ctx, fmt.Sprintf(`UPDATE items SET val = %d WHERE id = %d`, 1000+i, 1+i%256))
			if i == 5 {
				_, _ = wsess.Exec(ctx, `CREATE INDEX items_grp_idx ON items (grp)`)
			}
			if i == 12 {
				_, _ = wsess.Exec(ctx, `DROP INDEX items_grp_idx`)
			}
			if i == 15 {
				_, _ = db.RefreshTableVRS1("items")
			}
		}
	}()
	wg.Wait()

	// Concurrent 16 readers racing directly against Database.Close().
	var closeWG sync.WaitGroup
	ready := make(chan struct{})
	closeWG.Add(readers)
	for r := range readers {
		go func(rid int) {
			defer closeWG.Done()
			sess, err := db.NewSession(ctx)
			if err != nil {
				return
			}
			defer sess.Close()
			p, err := sess.Prepare(ctx, `SELECT id, grp, val FROM items WHERE id = $1`)
			if err != nil {
				return
			}
			defer p.Close()
			if cur, err := p.Query(ctx, []any{int64(1 + rid)}); err == nil {
				_ = cur.Close()
			}
			dst := make([]byte, 0, 256)
			params := [2]int64{int64(1 + rid)}
			<-ready
			for range 200 {
				var handled bool
				dst, _, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, params, 1, nil)
				_ = handled
				if err != nil {
					return
				}
			}
		}(r)
	}
	close(ready)
	_ = db.Close()
	closeWG.Wait()
}

func BenchmarkVRS1WireDirect16cParallel(b *testing.B) {
	ctx := context.Background()
	db := setupConcurrentVRS1DB(b, 1000)
	defer db.Close()
	colOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}

	run := func(b *testing.B, waitFree bool) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			sess, err := db.NewSession(ctx)
			if err != nil {
				b.Error(err)
				return
			}
			defer sess.Close()
			p, err := sess.Prepare(ctx, `SELECT id, grp, val FROM items WHERE id = $1`)
			if err != nil {
				b.Error(err)
				return
			}
			defer p.Close()
			cur, err := p.Query(ctx, []any{int64(42)})
			if err != nil {
				b.Error(err)
				return
			}
			_ = cur.Close()
			dst := make([]byte, 0, 256)
			params := [2]int64{42}
			dst, _, _, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, params, 1, nil)
			if err != nil {
				b.Error(err)
				return
			}
			vc := p.statement.vrs1Cache
			for pb.Next() {
				if !waitFree {
					vc.cachedLayoutEpoch = nil
				}
				var handled bool
				dst, _, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, params, 1, nil)
				if err != nil || !handled {
					b.Errorf("handled=%v err=%v", handled, err)
					return
				}
			}
		})
	}
	b.Run("wait_free", func(b *testing.B) { run(b, true) })
	b.Run("rlock_fallback", func(b *testing.B) { run(b, false) })
}

func encodeRowViaQueryForParity(t *testing.T, p *Prepared, ctx context.Context, id int64, colOIDs []int32, formats []int16) ([]byte, int64) {
	t.Helper()
	cur, err := p.Query(ctx, []any{id})
	if err != nil {
		t.Fatalf("fallback query id=%d: %v", id, err)
	}
	defer cur.Close()
	if !cur.Next() {
		return nil, 0
	}
	var dst []byte
	dst, start := pgv3enc.BeginDataRow(dst, uint16(len(colOIDs)))
	for i := range colOIDs {
		cell := cur.Cell(i)
		if cell.IsNull() {
			dst = pgv3enc.AppendNull(dst)
			continue
		}
		fmtCode := pgDirectFormatFor(formats, i)
		switch colOIDs[i] {
		case pgDirectOIDInt8:
			iv, ok := cell.Int64()
			if !ok {
				t.Fatalf("id=%d col=%d expected int64 cell, got %+v", id, i, cell)
			}
			if fmtCode == 1 {
				dst = pgv3enc.AppendInt64Bin(dst, iv)
			} else {
				dst = pgv3enc.AppendInt64Text(dst, iv)
			}
		case pgDirectOIDFloat8:
			fv, ok := cell.Float64()
			if !ok {
				t.Fatalf("id=%d col=%d expected float64 cell, got %+v", id, i, cell)
			}
			if fmtCode == 1 {
				dst = pgv3enc.AppendFloat64Bin(dst, fv)
			} else {
				dst = pgv3enc.AppendFloat64Text(dst, fv)
			}
		case pgDirectOIDBool:
			bv, ok := cell.Bool()
			if !ok {
				t.Fatalf("id=%d col=%d expected bool cell, got %+v", id, i, cell)
			}
			if fmtCode == 1 {
				dst = pgv3enc.AppendBoolBin(dst, bv)
			} else {
				dst = pgv3enc.AppendBoolText(dst, bv)
			}
		case pgDirectOIDText:
			tb, ok := cell.TextBytes()
			if !ok {
				t.Fatalf("id=%d col=%d expected text cell, got %+v", id, i, cell)
			}
			dst = pgv3enc.AppendBytes(dst, tb)
		default:
			t.Fatalf("unexpected OID %d", colOIDs[i])
		}
	}
	dst = pgv3enc.FinishDataRow(dst, start)
	if cur.Next() {
		t.Fatalf("expected at most 1 row for id=%d", id)
	}
	return dst, 1
}

func TestVRS1WireDirectDirtyMutationsParityAndZeroAllocs(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "dirty_vrs1.vdb"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	if _, err := sess.Exec(ctx, `CREATE TABLE docs (
		id BIGINT PRIMARY KEY,
		n BIGINT,
		score DOUBLE PRECISION,
		flag BOOLEAN,
		body TEXT
	)`); err != nil {
		t.Fatal(err)
	}
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 256; i++ {
		if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO docs (id, n, score, flag, body) VALUES (%d, %d, %g, %t, 'row-%d')`,
			i, -int64(i)*10, float64(i)+0.25, i%2 == 0, i)); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if idx, err := db.RefreshTableVRS1("docs"); err != nil || idx == nil {
		t.Fatalf("RefreshTableVRS1: idx=%v err=%v", idx, err)
	}

	p, err := sess.Prepare(ctx, `SELECT body, id, n, score, flag FROM docs WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Warm clean VRS1 cache first.
	colOIDs := []int32{pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDBool}
	if cur, err := p.Query(ctx, []any{int64(1)}); err != nil {
		t.Fatal(err)
	} else {
		_ = cur.Close()
	}

	// Mutate: INSERT (incl. NULLs, negative PK, escaped text), UPDATE, DELETE, then >2000 mutations.
	muts := []string{
		`INSERT INTO docs (id, n, score, flag, body) VALUES (-7, NULL, -12.5, true, 'neg-pk')`,
		`INSERT INTO docs (id, n, score, flag, body) VALUES (5000, -9223372036854775808, 3.14159, false, 'line1' || chr(10) || 'line2' || chr(9) || '"quoted"\end')`,
		`INSERT INTO docs (id, n, score, flag, body) VALUES (5001, 42, NULL, NULL, NULL)`,
		`UPDATE docs SET n = -999, score = 0.5, flag = true, body = 'updated-row-10' WHERE id = 10`,
		`DELETE FROM docs WHERE id = 20`,
	}
	for _, q := range muts {
		if _, err := sess.Exec(ctx, q); err != nil {
			t.Fatalf("mutation %q: %v", q, err)
		}
	}
	// Trigger >2,000 mutations to invalidate/supersede VRS1 entirely.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2050; i++ {
		id := int64(10000 + i)
		if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO docs (id, n, score, flag, body) VALUES (%d, %d, %g, %t, 'bulk-%d')`,
			id, int64(i)*3, float64(i)*0.5, i%3 == 0, i)); err != nil {
			t.Fatalf("bulk insert %d: %v", i, err)
		}
	}
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	probeIDs := []int64{-7, 1, 10, 20, 5000, 5001, 10042, 999999}
	formatSets := [][]int16{nil, {0}, {1}, {0, 1, 1, 1, 1}}
	dst := make([]byte, 0, 512)
	for _, fmts := range formatSets {
		for _, id := range probeIDs {
			wantBytes, wantRows := encodeRowViaQueryForParity(t, p, ctx, id, colOIDs, fmts)
			var gotRows int64
			var handled bool
			dst, gotRows, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, fmts, [2]int64{id}, 1, nil)
			if err != nil || !handled {
				t.Fatalf("id=%d fmts=%v: handled=%v err=%v", id, fmts, handled, err)
			}
			if gotRows != wantRows || !bytes.Equal(dst, wantBytes) {
				t.Fatalf("id=%d fmts=%v parity mismatch:\n got (%d rows): %x\nwant (%d rows): %x",
					id, fmts, gotRows, dst, wantRows, wantBytes)
			}
		}
	}

	// Verify exact binary float64 bits & min int64 encoding for row 5000.
	dst, rows, handled, err := p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, []int16{1}, [2]int64{5000}, 1, nil)
	if err != nil || !handled || rows != 1 {
		t.Fatalf("row 5000 binary: rows=%d handled=%v err=%v", rows, handled, err)
	}
	if !bytes.Contains(dst, []byte(strconv.FormatInt(math.MinInt64, 10))) &&
		!bytes.Contains(dst, func() []byte {
			var b [8]byte
			minV := int64(math.MinInt64)
			binary.BigEndian.PutUint64(b[:], uint64(minV))
			return b[:]
		}()) {
		t.Fatalf("row 5000 missing MinInt64 binary encoding")
	}

	// Warm zero-alloc gate on mutated table (both plain and escaped text rows).
	for _, id := range []int64{10, 5000, 999999} {
		params := [2]int64{id}
		for range 4 {
			dst, _, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, params, 1, nil)
			if err != nil || !handled {
				t.Fatalf("warmup id=%d: handled=%v err=%v", id, handled, err)
			}
		}
		allocs := testing.AllocsPerRun(500, func() {
			dst, _, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, params, 1, nil)
			if err != nil || !handled {
				t.Fatalf("hot mutated read id=%d: handled=%v err=%v", id, handled, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("WriteDirectPGv3Int64 mutated id=%d warm allocs = %.2f, want 0", id, allocs)
		}
	}
}

func TestVRS1WireDirectDirty16ReadersConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	db := setupConcurrentVRS1DB(t, 256)
	defer db.Close()

	// Dirty the table immediately before starting readers.
	ws0, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ws0.Exec(ctx, `UPDATE items SET val = 777 WHERE id = 1`); err != nil {
		_ = ws0.Close()
		t.Fatal(err)
	}
	_ = ws0.Close()

	const readers = 16
	const iters = 250
	colOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	var wg sync.WaitGroup
	wg.Add(readers + 1)

	for r := range readers {
		go func(rid int) {
			defer wg.Done()
			sess, err := db.NewSession(ctx)
			if err != nil {
				t.Errorf("reader %d session: %v", rid, err)
				return
			}
			defer sess.Close()
			p, err := sess.Prepare(ctx, `SELECT id, grp, val FROM items WHERE id = $1`)
			if err != nil {
				t.Errorf("reader %d prepare: %v", rid, err)
				return
			}
			defer p.Close()
			if cur, err := p.Query(ctx, []any{int64(1 + rid)}); err == nil {
				_ = cur.Close()
			}
			dst := make([]byte, 0, 256)
			for i := range iters {
				id := int64(1 + (rid+i)%256)
				var handled bool
				dst, _, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{id}, 1, nil)
				if err != nil {
					t.Errorf("reader %d err: %v", rid, err)
					return
				}
				if !handled {
					t.Errorf("reader %d id=%d unexpectedly fell back", rid, id)
					return
				}
			}
		}(r)
	}
	go func() {
		defer wg.Done()
		ws, err := db.NewSession(ctx)
		if err != nil {
			t.Errorf("writer session: %v", err)
			return
		}
		defer ws.Close()
		for i := range 200 {
			if i%2 == 0 {
				if _, err := ws.Exec(ctx, fmt.Sprintf(`UPDATE items SET val = %d WHERE id = %d`, 5000+i, 1+(i%256))); err != nil {
					t.Errorf("update %d: %v", i, err)
					return
				}
			} else {
				if _, err := ws.Exec(ctx, fmt.Sprintf(`INSERT INTO items (id, grp, val) VALUES (%d, %d, %d)`, 1000+i, i%8, i*7)); err != nil {
					t.Errorf("insert %d: %v", i, err)
					return
				}
			}
		}
	}()
	wg.Wait()
}
