package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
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
