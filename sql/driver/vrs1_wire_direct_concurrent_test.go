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
	"github.com/thesyncim/vibedb/store/durable"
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

func TestVRS1WireDirectWireFrameLivePatchAndVRT1Parity(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "wf_lp_vrt1.vdb"))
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
		grp BIGINT,
		val BIGINT,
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
		if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO docs (id, grp, val, score, flag, body) VALUES (%d, %d, %d, %g, %t, 'wire-doc-%d')`,
			i, i%8, i*10, float64(i)+0.5, i%2 == 0, i)); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	idx, err := db.RefreshTableVRS1("docs")
	if err != nil || idx == nil {
		t.Fatalf("RefreshTableVRS1: idx=%v err=%v", idx, err)
	}
	defer idx.InvalidateLivePatch()

	p, err := sess.Prepare(ctx, `SELECT id, grp, val, score, flag, body FROM docs WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	colOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDBool, pgDirectOIDText}
	dst := make([]byte, 0, 512)
	if cur, err := p.Query(ctx, []any{int64(5)}); err != nil {
		t.Fatal(err)
	} else {
		_ = cur.Close()
	}

	// 1. Clean WireFrameCache parity & zero-alloc (text + binary).
	for _, fmts := range [][]int16{nil, {1}} {
		want, wantRows := encodeRowViaQueryForParity(t, p, ctx, 5, colOIDs, fmts)
		var rows int64
		var handled bool
		dst, rows, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, fmts, [2]int64{5}, 1, nil)
		if err != nil || !handled || rows != wantRows || !bytes.Equal(dst, want) {
			t.Fatalf("clean wf fmts=%v mismatch: rows=%d/%d handled=%v err=%v", fmts, rows, wantRows, handled, err)
		}
	}
	allocsClean := testing.AllocsPerRun(500, func() {
		var handled bool
		dst, _, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{5}, 1, nil)
		if err != nil || !handled {
			t.Fatalf("clean wf hot err=%v handled=%v", err, handled)
		}
	})
	if allocsClean != 0 {
		t.Fatalf("clean WireFrameCache warm allocs = %.2f, want 0", allocsClean)
	}

	// 2. Live-patched int64 parity & zero-alloc via WireFrameCache partial patch.
	if !idx.ApplyLiveInt64Patch("val", 5, 987654321) {
		t.Fatal("ApplyLiveInt64Patch failed")
	}
	vc := p.statement.vrs1Cache
	vc.livePatchOwner = nil // force refresh to pick up newly registered patch
	for _, fmts := range [][]int16{nil, {1}} {
		var rows int64
		var handled bool
		dst, rows, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, fmts, [2]int64{5}, 1, nil)
		if err != nil || !handled || rows != 1 {
			t.Fatalf("live-patched fmts=%v: rows=%d handled=%v err=%v", fmts, rows, handled, err)
		}
		if fmts == nil && !bytes.Contains(dst, []byte("987654321")) {
			t.Fatalf("live-patched text frame missing 987654321: %q", dst)
		}
		if fmts != nil {
			var binVal [8]byte
			binary.BigEndian.PutUint64(binVal[:], 987654321)
			if !bytes.Contains(dst, binVal[:]) {
				t.Fatalf("live-patched binary frame missing 987654321")
			}
		}
	}
	allocsLP := testing.AllocsPerRun(500, func() {
		var handled bool
		dst, _, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{5}, 1, nil)
		if err != nil || !handled {
			t.Fatalf("live-patch wf hot err=%v handled=%v", err, handled)
		}
	})
	if allocsLP != 0 {
		t.Fatalf("live-patched WireFrameCache warm allocs = %.2f, want 0", allocsLP)
	}

	// 3. Direct VRT1 binary tuple decode parity & zero-alloc.
	vrtVals := []durable.TypedValue{
		{Kind: durable.TypedColInt64, Int64: 5},
		{Kind: durable.TypedColInt64, Int64: 3},
		{Kind: durable.TypedColInt64, Int64: -42},
		{Kind: durable.TypedColFloat64, Float: 12.25},
		{Kind: durable.TypedColBool, Bool: true},
		{Kind: durable.TypedColText, Text: []byte("native-vrt1-row")},
	}
	rawVRT, err := durable.EncodeTypedTupleInto(nil, vc.schema, vrtVals)
	if err != nil {
		t.Fatalf("EncodeTypedTupleInto: %v", err)
	}
	var wantVRT []byte
	wantVRT, start := pgv3enc.BeginDataRow(wantVRT, uint16(len(colOIDs)))
	wantVRT = pgv3enc.AppendInt64Text(wantVRT, 5)
	wantVRT = pgv3enc.AppendInt64Text(wantVRT, 3)
	wantVRT = pgv3enc.AppendInt64Text(wantVRT, -42)
	wantVRT = pgv3enc.AppendFloat64Text(wantVRT, 12.25)
	wantVRT = pgv3enc.AppendBoolText(wantVRT, true)
	wantVRT = pgv3enc.AppendBytes(wantVRT, []byte("native-vrt1-row"))
	wantVRT = pgv3enc.FinishDataRow(wantVRT, start)

	gotVRT, vrRows, vrOK, vrErr := vc.encodeVRT1RowDirectPGv3(dst[:0], rawVRT, colOIDs, nil)
	if vrErr != nil || !vrOK || vrRows != 1 || !bytes.Equal(gotVRT, wantVRT) {
		t.Fatalf("VRT1 decode mismatch: rows=%d ok=%v err=%v\n got=%x\nwant=%x", vrRows, vrOK, vrErr, gotVRT, wantVRT)
	}
	allocsVRT := testing.AllocsPerRun(500, func() {
		var ok bool
		dst, _, ok, err = vc.encodeVRT1RowDirectPGv3(dst[:0], rawVRT, colOIDs, nil)
		if err != nil || !ok {
			t.Fatalf("VRT1 decode hot ok=%v err=%v", ok, err)
		}
	})
	if allocsVRT != 0 {
		t.Fatalf("VRT1 binary decode warm allocs = %.2f, want 0", allocsVRT)
	}

	// 4. MarkRowMutated forces fallback to live MVCC-exact AppendRaw.
	if _, err := sess.Exec(ctx, `UPDATE docs SET val = 777777 WHERE id = 5`); err != nil {
		t.Fatal(err)
	}
	idx.MarkRowMutated(5)
	wantAfterMut, wantAfterRows := encodeRowViaQueryForParity(t, p, ctx, 5, colOIDs, nil)
	var afterRows int64
	var afterHandled bool
	dst, afterRows, afterHandled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{5}, 1, nil)
	if err != nil || !afterHandled || afterRows != wantAfterRows || !bytes.Equal(dst, wantAfterMut) {
		t.Fatalf("mutated fallback mismatch: rows=%d/%d handled=%v err=%v", afterRows, wantAfterRows, afterHandled, err)
	}
}

func BenchmarkWireFrameCache(b *testing.B) {
	ctx := context.Background()
	db := setupConcurrentVRS1DB(b, 10000)
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()
	p, err := sess.Prepare(ctx, `SELECT id, grp, val FROM items WHERE id = $1`)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	if cur, err := p.Query(ctx, []any{int64(42)}); err != nil {
		b.Fatal(err)
	} else {
		_ = cur.Close()
	}
	colOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	dst := make([]byte, 0, 256)
	dst, _, _, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{42}, 1, nil)
	if err != nil {
		b.Fatal(err)
	}
	vc := p.statement.vrs1Cache
	idx := vc.wfOwner
	wf := vc.wfEntry

	b.Run("wire_frame_clean", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var ok bool
			dst, ok = wf.encodeRow(dst[:0], 41, nil)
			if !ok {
				b.Fatal("encodeRow failed")
			}
		}
	})
	b.Run("cached_row_encode", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var ok bool
			dst, ok = encodeVRS1CachedRowDirectPGv3(dst[:0], vc.projCols, 41, colOIDs, nil)
			if !ok {
				b.Fatal("encodeVRS1CachedRowDirectPGv3 failed")
			}
		}
	})
	if !idx.ApplyLiveInt64Patch("val", 42, 999999) {
		b.Fatal("ApplyLiveInt64Patch failed")
	}
	defer idx.InvalidateLivePatch()
	lp := idx.LivePatch()
	b.Run("wire_frame_live_patch", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var ok bool
			dst, ok = wf.encodeRow(dst[:0], 41, lp)
			if !ok {
				b.Fatal("encodeRow live patch failed")
			}
		}
	})
	rawVRT, err := durable.EncodeTypedTupleInto(nil, vc.schema, []durable.TypedValue{
		{Kind: durable.TypedColInt64, Int64: 42},
		{Kind: durable.TypedColInt64, Int64: 2},
		{Kind: durable.TypedColInt64, Int64: 999999},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Run("vrt1_raw_decode", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var ok bool
			dst, _, ok, err = vc.encodeVRT1RowDirectPGv3(dst[:0], rawVRT, colOIDs, nil)
			if err != nil || !ok {
				b.Fatalf("encodeVRT1RowDirectPGv3 failed: ok=%v err=%v", ok, err)
			}
		}
	})
}

func TestVRS1WireDirectContiguousRangeAndMutatedCountAll(t *testing.T) {
	ctx := context.Background()
	db := setupConcurrentVRS1DB(t, 2500)
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	// 1. Clean ascending Range BETWEEN (single-copy, empty, clamped, multi-flush).
	pAsc, err := sess.Prepare(ctx, `SELECT id, grp, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer pAsc.Close()
	if cur, err := pAsc.Query(ctx, []any{int64(1), int64(5)}); err != nil {
		t.Fatal(err)
	} else {
		_ = cur.Close()
	}
	colOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	dst := make([]byte, 0, 4096)

	// Build reference helper using the legacy per-row encoder.
	encodeRef := func(lo, hi int64, desc bool) ([]byte, int64) {
		vc := pAsc.statement.vrs1Cache
		idx := vc.wfOwner
		if idx == nil {
			t.Fatal("wfOwner nil after range warmup")
		}
		l, h, lerr := idx.LookupInt64Range(lo, hi)
		if lerr != nil {
			t.Fatal(lerr)
		}
		if l >= h {
			return nil, 0
		}
		var out []byte
		for i := range h - l {
			row := l + i
			if desc {
				row = h - 1 - i
			}
			var ok bool
			out, ok = encodeVRS1CachedRowDirectPGv3(out, vc.projCols, row, colOIDs, nil)
			if !ok {
				t.Fatalf("ref encode failed at row %d", row)
			}
		}
		return out, int64(h - l)
	}

	// Warm wire frame cache once.
	dst, _, _, err = pAsc.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{10, 73}, 2, nil)
	if err != nil {
		t.Fatal(err)
	}

	rangeCases := []struct {
		name   string
		lo, hi int64
	}{
		{"empty_inverted", 100, 50},
		{"empty_above", 9000, 9100},
		{"empty_below", -100, -10},
		{"clamped_low", -5, 10},
		{"clamped_high", 2490, 3000},
		{"range_64", 100, 163},
		{"single_row", 42, 42},
	}
	for _, tc := range rangeCases {
		wantBytes, wantRows := encodeRef(tc.lo, tc.hi, false)
		var gotRows int64
		var handled bool
		dst, gotRows, handled, err = pAsc.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{tc.lo, tc.hi}, 2, nil)
		if err != nil || !handled || gotRows != wantRows || !bytes.Equal(dst, wantBytes) {
			t.Fatalf("%s: got (rows=%d handled=%v err=%v len=%d) want (rows=%d len=%d)",
				tc.name, gotRows, handled, err, len(dst), wantRows, len(wantBytes))
		}
	}

	// Multi-flush range across all 2,500 rows (> pgDirectFlushAt = 32 KiB).
	wantAll, wantAllRows := encodeRef(1, 2500, false)
	var streamed []byte
	flushCnt := 0
	streamBuf := make([]byte, 0, 256)
	streamBuf, gotAllRows, handledAll, errAll := pAsc.WriteDirectPGv3Int64(
		ctx, streamBuf[:0], colOIDs, nil, [2]int64{1, 2500}, 2,
		func(chunk []byte) error {
			flushCnt++
			streamed = append(streamed, chunk...)
			return nil
		},
	)
	if errAll != nil || !handledAll || gotAllRows != wantAllRows {
		t.Fatalf("multi-flush: rows=%d/%d handled=%v err=%v", gotAllRows, wantAllRows, handledAll, errAll)
	}
	streamed = append(streamed, streamBuf...)
	if flushCnt == 0 || !bytes.Equal(streamed, wantAll) {
		t.Fatalf("multi-flush mismatch: flushes=%d gotLen=%d wantLen=%d", flushCnt, len(streamed), len(wantAll))
	}
	if cap(streamBuf) > pgDirectFlushThreshold {
		t.Fatalf("multi-flush grew buffer cap to %d > %d", cap(streamBuf), pgDirectFlushThreshold)
	}

	// Inline flush rejection leaves dst restored and returns handled=false.
	prefix := []byte("HDR12")
	inlineBuf := make([]byte, len(prefix), pgDirectFlushThreshold)
	copy(inlineBuf, prefix)
	sentinelErr := fmt.Errorf("inline reject")
	outInline, _, handledInline, errInline := pAsc.WriteDirectPGv3Int64(
		ctx, inlineBuf, colOIDs, nil, [2]int64{1, 2500}, 2,
		func([]byte) error { return sentinelErr },
	)
	if handledInline || errInline != sentinelErr || !bytes.Equal(outInline, prefix) {
		t.Fatalf("inline reject: handled=%v err=%v out=%q", handledInline, errInline, outInline)
	}

	// Descending ORDER BY id DESC parity.
	pDesc, err := sess.Prepare(ctx, `SELECT id, grp, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id DESC`)
	if err != nil {
		t.Fatal(err)
	}
	defer pDesc.Close()
	if cur, err := pDesc.Query(ctx, []any{int64(1), int64(5)}); err != nil {
		t.Fatal(err)
	} else {
		_ = cur.Close()
	}
	wantDesc, wantDescRows := encodeRef(100, 163, true)
	dst, gotDescRows, handledDesc, errDesc := pDesc.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{100, 163}, 2, nil)
	if errDesc != nil || !handledDesc || gotDescRows != wantDescRows || !bytes.Equal(dst, wantDesc) {
		t.Fatalf("desc range mismatch: rows=%d/%d handled=%v err=%v", gotDescRows, wantDescRows, handledDesc, errDesc)
	}

	// Zero-alloc gate on clean Range-64.
	if a := testing.AllocsPerRun(500, func() {
		var h bool
		dst, _, h, err = pAsc.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{100, 163}, 2, nil)
		if err != nil || !h {
			t.Fatalf("range64 hot: handled=%v err=%v", h, err)
		}
	}); a != 0 {
		t.Fatalf("WriteDirectPGv3Int64 Range-64 warm allocs = %.2f, want 0", a)
	}

	// 2. O(1) mutated-table SELECT COUNT(*) parity after INSERT + DELETE + >2000 inserts.
	pCnt, err := sess.Prepare(ctx, `SELECT COUNT(*) FROM items`)
	if err != nil {
		t.Fatal(err)
	}
	defer pCnt.Close()
	if cur, err := pCnt.Query(ctx, nil); err != nil {
		t.Fatal(err)
	} else {
		_ = cur.Close()
	}
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2100; i++ {
		if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO items (id, grp, val) VALUES (%d, %d, %d)`, 10000+i, i%8, i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 50; i++ {
		if _, err := sess.Exec(ctx, fmt.Sprintf(`DELETE FROM items WHERE id = %d`, i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	const wantCount int64 = 2500 + 2100 - 50
	cntOIDs := []int32{pgDirectOIDInt8}
	var cntDst []byte
	cntDst, start := pgv3enc.BeginDataRow(cntDst, 1)
	cntDst = pgv3enc.AppendInt64Text(cntDst, wantCount)
	cntDst = pgv3enc.FinishDataRow(cntDst, start)

	dst, gotCntRows, handledCnt, errCnt := pCnt.WriteDirectPGv3Int64(ctx, dst[:0], cntOIDs, nil, [2]int64{}, 0, nil)
	if errCnt != nil || !handledCnt || gotCntRows != 1 || !bytes.Equal(dst, cntDst) {
		t.Fatalf("mutated COUNT(*) direct: rows=%d handled=%v err=%v got=%q want=%q",
			gotCntRows, handledCnt, errCnt, dst, cntDst)
	}
	cur, err := pCnt.Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cur.Next() {
		_ = cur.Close()
		t.Fatal("mutated COUNT(*) query returned no row")
	}
	gotQ, okQ := cur.Cell(0).Int64()
	_ = cur.Close()
	if !okQ || gotQ != wantCount {
		t.Fatalf("mutated COUNT(*) query=%d (ok=%v), want %d", gotQ, okQ, wantCount)
	}
	if a := testing.AllocsPerRun(500, func() {
		var h bool
		dst, _, h, err = pCnt.WriteDirectPGv3Int64(ctx, dst[:0], cntOIDs, nil, [2]int64{}, 0, nil)
		if err != nil || !h {
			t.Fatalf("mutated COUNT(*) hot: handled=%v err=%v", h, err)
		}
	}); a != 0 {
		t.Fatalf("mutated COUNT(*) warm allocs = %.2f, want 0", a)
	}
}

func BenchmarkWireFrameRange64(b *testing.B) {
	ctx := context.Background()
	db := setupConcurrentVRS1DB(b, 10000)
	defer db.Close()

	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()
	p, err := sess.Prepare(ctx, `SELECT id, grp, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id`)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	if cur, err := p.Query(ctx, []any{int64(1), int64(5)}); err != nil {
		b.Fatal(err)
	} else {
		_ = cur.Close()
	}
	colOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	dst := make([]byte, 0, 8192)
	dst, _, _, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{100, 163}, 2, nil)
	if err != nil {
		b.Fatal(err)
	}
	vc := p.statement.vrs1Cache
	wf := vc.wfEntry
	projCols := vc.projCols

	b.Run("before_per_row_loop", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			out := dst[:0]
			for row := 99; row < 163; row++ {
				var ok bool
				out, ok = encodeVRS1CachedRowDirectPGv3(out, projCols, row, colOIDs, nil)
				if !ok {
					b.Fatal("encodeVRS1CachedRowDirectPGv3 failed")
				}
			}
			dst = out
		}
	})
	b.Run("after_single_copy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var ok bool
			var rerr error
			dst, _, ok, rerr = wf.encodeRange(dst[:0], 99, 163, nil)
			if rerr != nil || !ok {
				b.Fatalf("encodeRange failed: ok=%v err=%v", ok, rerr)
			}
		}
	})
	b.Run("after_write_direct_range64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var h bool
			var rerr error
			dst, _, h, rerr = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{100, 163}, 2, nil)
			if rerr != nil || !h {
				b.Fatalf("WriteDirectPGv3Int64 failed: handled=%v err=%v", h, rerr)
			}
		}
	})
}

func TestVRS1FactColCacheGetColTryNonBlocking(t *testing.T) {
	var fc vrs1FactColCache
	fc.buildMu.Lock()
	cb, ok, err := fc.getColTry(0, durable.TypedColInt64)
	fc.buildMu.Unlock()
	if err != nil || ok || cb != nil {
		t.Fatalf("getColTry under contended buildMu = (%v, %v, %v), want (nil, false, nil)", cb, ok, err)
	}
}
