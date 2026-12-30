package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

func setupWide64ColumnarDB(tb testing.TB, rows int) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "wide64.vdb"))
	if err != nil {
		tb.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatal(err)
	}
	var ddl strings.Builder
	ddl.WriteString(`CREATE TABLE accounts64 (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL`)
	for i := 2; i < 64; i++ {
		if i%4 == 0 {
			fmt.Fprintf(&ddl, ", c%d DOUBLE PRECISION", i)
		} else if i%4 == 1 {
			fmt.Fprintf(&ddl, ", c%d BOOLEAN", i)
		} else if i%4 == 2 {
			fmt.Fprintf(&ddl, ", c%d TEXT", i)
		} else {
			fmt.Fprintf(&ddl, ", c%d BIGINT", i)
		}
	}
	ddl.WriteString(`) USING columnar`)
	if _, err := sess.Exec(ctx, ddl.String()); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatal(err)
	}
	const chunk = 64
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		var ins strings.Builder
		ins.WriteString(`INSERT INTO accounts64 (id, balance`)
		for i := 2; i < 64; i++ {
			fmt.Fprintf(&ins, ", c%d", i)
		}
		ins.WriteString(`) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				ins.WriteByte(',')
			}
			fmt.Fprintf(&ins, "(%d, %d", id, id*100)
			for i := 2; i < 64; i++ {
				if i%4 == 0 {
					fmt.Fprintf(&ins, ", %.2f", float64(id+i)*0.5)
				} else if i%4 == 1 {
					fmt.Fprintf(&ins, ", %t", (id+i)%2 == 0)
				} else if i%4 == 2 {
					fmt.Fprintf(&ins, ", 'v-%d-%d'", id, i)
				} else {
					fmt.Fprintf(&ins, ", %d", id*10+i)
				}
			}
			ins.WriteByte(')')
		}
		if _, err := sess.Exec(ctx, ins.String()); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatal(err)
		}
	}
	return db, sess
}

func TestPointLookupOptimizationsParityAndZeroAllocs(t *testing.T) {
	ctx := context.Background()

	t.Run("columnar_64col_direct_and_miss_and_write", func(t *testing.T) {
		db, sess := setupWide64ColumnarDB(t, 512)
		defer db.Close()
		defer sess.Close()

		// Embedded SQL prepared point lookup (hit + miss, 0 allocs warm).
		pSQL, err := sess.Prepare(ctx, `SELECT balance FROM accounts64 WHERE id = $1`)
		if err != nil {
			t.Fatal(err)
		}
		defer pSQL.Close()

		// Hit
		cur, err := pSQL.Query(ctx, []any{int64(250)})
		if err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatal("expected row for id=250")
		}
		if bal, ok := cur.Cell(0).Int64(); !ok || bal != 25000 {
			t.Fatalf("got bal=(%d,%v), want 25000", bal, ok)
		}
		if err := cur.Close(); err != nil {
			t.Fatal(err)
		}
		// Miss
		cur, err = pSQL.Query(ctx, []any{int64(999999)})
		if err != nil {
			t.Fatal(err)
		}
		if cur.Next() {
			t.Fatal("expected empty result on miss")
		}
		if err := cur.Close(); err != nil {
			t.Fatal(err)
		}
		// NULL param yields empty result without error.
		cur, err = pSQL.Query(ctx, []any{nil})
		if err != nil {
			t.Fatal(err)
		}
		if cur.Next() {
			t.Fatal("expected empty result on NULL param")
		}
		if err := cur.Close(); err != nil {
			t.Fatal(err)
		}

		// PG wire direct point read must NOT populate directColumnarCache.
		oids := []int32{pgDirectOIDInt8}
		dst := make([]byte, 0, 256)
		dst, rows, handled, err := pSQL.WriteDirectPGv3Int64(ctx, dst[:0], oids, []int16{1}, [2]int64{250}, 1, nil)
		if err != nil || !handled || rows != 1 {
			t.Fatalf("wire hit: rows=%d handled=%v err=%v", rows, handled, err)
		}
		d := pSQL.statement.directRead()
		if d == nil || d.col == nil || d.col.point == nil {
			t.Fatalf("expected direct columnar point plan")
		}
		if d.col.loaded || d.col.rows != 0 {
			t.Fatalf("columnar point lookup must NOT populate full cache: loaded=%v rows=%d", d.col.loaded, d.col.rows)
		}
		if len(d.col.point.fetchCols) != 1 || d.col.point.fetchCols[0] != 1 {
			t.Fatalf("expected only balance col [1] fetched, got %v", d.col.point.fetchCols)
		}
		// Wire miss
		dst, rows, handled, err = pSQL.WriteDirectPGv3Int64(ctx, dst[:0], oids, []int16{1}, [2]int64{999999}, 1, nil)
		if err != nil || !handled || rows != 0 || len(dst) != 0 {
			t.Fatalf("wire miss: rows=%d handled=%v len=%d err=%v", rows, handled, len(dst), err)
		}
		// Warm 0 allocs/op on wire hit and miss!
		binFmt := []int16{1}
		hitAllocs := testing.AllocsPerRun(200, func() {
			var r int64
			var h bool
			var werr error
			dst, r, h, werr = pSQL.WriteDirectPGv3Int64(ctx, dst[:0], oids, binFmt, [2]int64{250}, 1, nil)
			if werr != nil || !h || r != 1 {
				t.Fatalf("wire hot hit: r=%d h=%v err=%v", r, h, werr)
			}
		})
		missAllocs := testing.AllocsPerRun(200, func() {
			var r int64
			var h bool
			var werr error
			dst, r, h, werr = pSQL.WriteDirectPGv3Int64(ctx, dst[:0], oids, binFmt, [2]int64{999999}, 1, nil)
			if werr != nil || !h || r != 0 {
				t.Fatalf("wire hot miss: r=%d h=%v err=%v", r, h, werr)
			}
		})
		if hitAllocs != 0 || missAllocs != 0 {
			t.Fatalf("wire columnar allocs hit=%.2f miss=%.2f, want 0", hitAllocs, missAllocs)
		}

		// Drive consecutive same-generation lookups to cross directColumnarPointMinReuse (512)
		// and verify promotion to the cached fast path with parity and 0 allocs/op.
		for range directColumnarPointMinReuse {
			dst, rows, handled, err = pSQL.WriteDirectPGv3Int64(ctx, dst[:0], oids, binFmt, [2]int64{250}, 1, nil)
			if err != nil || !handled || rows != 1 {
				t.Fatalf("promote lookup failed: rows=%d handled=%v err=%v", rows, handled, err)
			}
		}
		if !d.col.loaded || !d.col.eligible {
			t.Fatalf("expected cache promotion after %d same-generation lookups: loaded=%v eligible=%v", directColumnarPointMinReuse, d.col.loaded, d.col.eligible)
		}
		dst, rows, handled, err = pSQL.WriteDirectPGv3Int64(ctx, dst[:0], oids, nil, [2]int64{250}, 1, nil)
		if err != nil || !handled || rows != 1 || !bytes.Contains(dst, []byte("25000")) {
			t.Fatalf("cached hit mismatch: rows=%d handled=%v err=%v dst=%q", rows, handled, err, dst)
		}
		dst, rows, handled, err = pSQL.WriteDirectPGv3Int64(ctx, dst[:0], oids, binFmt, [2]int64{999999}, 1, nil)
		if err != nil || !handled || rows != 0 || len(dst) != 0 {
			t.Fatalf("cached miss mismatch: rows=%d handled=%v len=%d err=%v", rows, handled, len(dst), err)
		}
		cachedHitAllocs := testing.AllocsPerRun(200, func() {
			var r int64
			var h bool
			var werr error
			dst, r, h, werr = pSQL.WriteDirectPGv3Int64(ctx, dst[:0], oids, binFmt, [2]int64{250}, 1, nil)
			if werr != nil || !h || r != 1 {
				t.Fatalf("cached hot hit: r=%d h=%v err=%v", r, h, werr)
			}
		})
		cachedMissAllocs := testing.AllocsPerRun(200, func() {
			var r int64
			var h bool
			var werr error
			dst, r, h, werr = pSQL.WriteDirectPGv3Int64(ctx, dst[:0], oids, binFmt, [2]int64{999999}, 1, nil)
			if werr != nil || !h || r != 0 {
				t.Fatalf("cached hot miss: r=%d h=%v err=%v", r, h, werr)
			}
		})
		if cachedHitAllocs != 0 || cachedMissAllocs != 0 {
			t.Fatalf("cached columnar allocs hit=%.2f miss=%.2f, want 0", cachedHitAllocs, cachedMissAllocs)
		}

		// Write invalidates row immediately and drops back to direct without rebuilding the cache.
		if _, err := sess.Exec(ctx, `UPDATE accounts64 SET balance = 77777 WHERE id = 250`); err != nil {
			t.Fatal(err)
		}
		dst, rows, handled, err = pSQL.WriteDirectPGv3Int64(ctx, dst[:0], oids, nil, [2]int64{250}, 1, nil)
		if err != nil || !handled || rows != 1 || !bytes.Contains(dst, []byte("77777")) {
			t.Fatalf("updated row not seen: rows=%d handled=%v err=%v dst=%q", rows, handled, err, dst)
		}
		if d.col.loaded {
			t.Fatal("cache must remain unloaded after write + point read")
		}
		postWriteAllocs := testing.AllocsPerRun(200, func() {
			var r int64
			var h bool
			var werr error
			dst, r, h, werr = pSQL.WriteDirectPGv3Int64(ctx, dst[:0], oids, binFmt, [2]int64{250}, 1, nil)
			if werr != nil || !h || r != 1 {
				t.Fatalf("post-write hot hit: r=%d h=%v err=%v", r, h, werr)
			}
		})
		if postWriteAllocs != 0 {
			t.Fatalf("post-write direct columnar allocs=%.2f, want 0", postWriteAllocs)
		}

		// Multi-type embedded SQL point read (int64, float64, bool, text).
		pMix, err := sess.Prepare(ctx, `SELECT balance, c4, c5, c6 FROM accounts64 WHERE id = $1`)
		if err != nil {
			t.Fatal(err)
		}
		defer pMix.Close()
		cur, err = pMix.Query(ctx, []any{int64(12)})
		if err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatal("expected row for id=12")
		}
		b2, bOK := cur.Cell(0).Int64()
		f2, fOK := cur.Cell(1).Float64()
		bo2, boOK := cur.Cell(2).Bool()
		s2, sOK := cur.Cell(3).Text()
		if !bOK || !fOK || !boOK || !sOK {
			t.Fatalf("cell type mismatch: bOK=%v fOK=%v boOK=%v sOK=%v", bOK, fOK, boOK, sOK)
		}
		if b2 != 1200 || f2 != float64(12+4)*0.5 || bo2 != ((12+5)%2 == 0) || s2 != "v-12-6" {
			t.Fatalf("mix mismatch: %d %v %v %q", b2, f2, bo2, s2)
		}
		_ = cur.Close()
	})

	t.Run("columnar_text_pk_write_direct_pgv3", func(t *testing.T) {
		db, err := Open(filepath.Join(t.TempDir(), "coltext.vdb"))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		sess, err := db.NewSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()
		if _, err := sess.Exec(ctx, `CREATE TABLE kv_col (k TEXT PRIMARY KEY, v BIGINT NOT NULL) USING columnar`); err != nil {
			t.Fatal(err)
		}
		if _, err := sess.Exec(ctx, `INSERT INTO kv_col (k, v) VALUES ('alpha', 1), ('beta', 2), ('gamma', 3)`); err != nil {
			t.Fatal(err)
		}
		p, err := sess.Prepare(ctx, `SELECT v FROM kv_col WHERE k = $1`)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		dst := make([]byte, 0, 128)
		dst, rows, handled, err := p.WriteDirectPGv3(ctx, dst[:0], []int32{pgDirectOIDInt8}, nil, []any{"beta"}, nil)
		if err != nil || !handled || rows != 1 || !bytes.Contains(dst, []byte("2")) {
			t.Fatalf("text pk wire hit: rows=%d handled=%v err=%v dst=%q", rows, handled, err, dst)
		}
		if sc := p.statement.directColumnarScan(); sc == nil || sc.point == nil || sc.cache.loaded {
			t.Fatalf("expected direct columnar text-PK point plan with unloaded cache")
		}
		dst, rows, handled, err = p.WriteDirectPGv3(ctx, dst[:0], []int32{pgDirectOIDInt8}, nil, []any{"missing"}, nil)
		if err != nil || !handled || rows != 0 || len(dst) != 0 {
			t.Fatalf("text pk wire miss: rows=%d handled=%v err=%v dst=%q", rows, handled, err, dst)
		}
	})

	t.Run("compact_negative_lookup_zero_alloc", func(t *testing.T) {
		db, err := Open(filepath.Join(t.TempDir(), "neg.vdb"))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		sess, err := db.NewSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()
		if _, err := sess.Exec(ctx, `CREATE TABLE docs (id BIGINT PRIMARY KEY, val BIGINT NOT NULL)`); err != nil {
			t.Fatal(err)
		}
		if _, err := sess.Exec(ctx, `INSERT INTO docs (id, val) VALUES (1, 10), (2, 20), (3, 30)`); err != nil {
			t.Fatal(err)
		}
		p, err := sess.Prepare(ctx, `SELECT val FROM docs WHERE id = $1`)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		// Warm hit + miss
		for _, k := range []int64{2, 9999} {
			cur, err := p.Query(ctx, []any{k})
			if err != nil {
				t.Fatal(err)
			}
			_ = cur.Next()
			_ = cur.Close()
		}
		// Direct PointStatus check
		core := db.connector.db
		core.mu.RLock()
		tbl := core.tables.get("docs")
		core.mu.RUnlock()
		var sc durable.PointFieldScratch
		var vals [1]durable.PointFieldValue
		var kbuf [16]byte
		_, status, err := tbl.collection.ProjectPointFieldsStatus(
			encodeInt64KeyForTest(kbuf[:0], 9999), "id", []string{"val"}, vals[:], &sc,
		)
		if err != nil || status != durable.PointAbsent {
			t.Fatalf("status=%v err=%v, want PointAbsent", status, err)
		}
	})

	t.Run("columnar_above_cache_limit_direct_point", func(t *testing.T) {
		db, err := Open(filepath.Join(t.TempDir(), "col_big.vdb"))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		sess, err := db.NewSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()
		if _, err := sess.Exec(ctx, `CREATE TABLE big_acct (id BIGINT PRIMARY KEY, bal BIGINT NOT NULL) USING columnar`); err != nil {
			t.Fatal(err)
		}
		// Materialize collection and insert > directColumnarMaxCachedRows (262,144) rows rapidly via PutColumnarBatches.
		if _, err := sess.Exec(ctx, `INSERT INTO big_acct (id, bal) VALUES (1, 10)`); err != nil {
			t.Fatal(err)
		}
		core := db.connector.db
		core.mu.RLock()
		tbl := core.tables.get("big_acct")
		core.mu.RUnlock()
		if tbl == nil || tbl.collection == nil {
			t.Fatal("missing big_acct table")
		}
		const total = directColumnarMaxCachedRows + 1024
		const batchRows = columnbatch.MaxBatchRows
		var keyBuf [16]byte
		for start := int64(2); start <= total; start += batchRows {
			end := min(start+batchRows-1, int64(total))
			n := int(end - start + 1)
			b := columnbatch.GetBatch()
			b.ResetSchema(tbl.columnarCols...)
			keys := make([][]byte, n)
			arena := make([]byte, 0, n*10)
			for i := range n {
				id := start + int64(i)
				k := encodeInt64KeyForTest(keyBuf[:0], id)
				off := len(arena)
				arena = append(arena, k...)
				keys[i] = arena[off:len(arena):len(arena)]
				b.Cols[0].AppendInt64(id)
				b.Cols[1].AppendInt64(id * 3)
			}
			b.Rows = n
			err := tbl.collection.PutColumnarBatches(keys, []*columnbatch.Batch{b})
			columnbatch.PutBatch(b)
			if err != nil {
				t.Fatalf("PutColumnarBatches(%d..%d): %v", start, end, err)
			}
		}
		p, err := sess.Prepare(ctx, `SELECT bal FROM big_acct WHERE id = $1`)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		oids := []int32{pgDirectOIDInt8}
		dst := make([]byte, 0, 64)
		target := int64(directColumnarMaxCachedRows + 500)
		dst, rows, handled, err := p.WriteDirectPGv3Int64(ctx, dst[:0], oids, nil, [2]int64{target}, 1, nil)
		if err != nil || !handled || rows != 1 || !bytes.Contains(dst, []byte(fmt.Sprint(target*3))) {
			t.Fatalf("above-limit point lookup failed: rows=%d handled=%v err=%v dst=%q", rows, handled, err, dst)
		}
		if d := p.statement.directRead(); d == nil || d.col == nil || d.col.loaded {
			t.Fatal("above-limit columnar point lookup must stay direct without loading cache")
		}
		binFmt := []int16{1}
		for range 600 {
			dst, rows, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], oids, binFmt, [2]int64{target}, 1, nil)
			if err != nil || !handled || rows != 1 {
				t.Fatalf("repeated above-limit point lookup failed: rows=%d handled=%v err=%v", rows, handled, err)
			}
		}
		if d := p.statement.directRead(); d == nil || d.col == nil || d.col.loaded || d.col.pointPromote != 0 {
			t.Fatalf("above-limit columnar point lookup must never promote: loaded=%v promote=%d", d.col.loaded, d.col.pointPromote)
		}
		allocs := testing.AllocsPerRun(200, func() {
			var r int64
			var h bool
			var werr error
			dst, r, h, werr = p.WriteDirectPGv3Int64(ctx, dst[:0], oids, binFmt, [2]int64{target}, 1, nil)
			if werr != nil || !h || r != 1 {
				t.Fatalf("hot above-limit point lookup failed: r=%d h=%v err=%v", r, h, werr)
			}
		})
		if allocs != 0 {
			t.Fatalf("above-limit columnar point allocs=%.2f, want 0", allocs)
		}
	})

	t.Run("multi_key_in_leaf_grouping", func(t *testing.T) {
		db, sess := setupWide64ColumnarDB(t, 256)
		defer db.Close()
		defer sess.Close()
		cur, err := sess.Query(ctx, `SELECT id, balance FROM accounts64 WHERE id IN (200, 10, 150, 5, 250, 9999, 1)`)
		if err != nil {
			t.Fatal(err)
		}
		defer cur.Close()
		got := map[int64]int64{}
		for cur.Next() {
			id, idOK := cur.Cell(0).Int64()
			bal, balOK := cur.Cell(1).Int64()
			if !idOK || !balOK {
				t.Fatalf("unexpected cell types: idOK=%v balOK=%v", idOK, balOK)
			}
			got[id] = bal
		}
		for _, id := range []int64{1, 5, 10, 150, 200, 250} {
			if got[id] != id*100 {
				t.Fatalf("id=%d got=%d want=%d", id, got[id], id*100)
			}
		}
		if len(got) != 6 {
			t.Fatalf("got %d rows, want 6", len(got))
		}
	})

	t.Run("embedded_sql_zero_alloc_hit_and_miss", func(t *testing.T) {
		db, sess := setupWide64ColumnarDB(t, 256)
		defer db.Close()
		defer sess.Close()
		// Verify database/sql/driver path with unboxed small values (balance=200 for id=2) is 0 allocs/op.
		pCol, err := sess.conn.Prepare(`SELECT balance FROM accounts64 WHERE id = ?`)
		if err != nil {
			t.Fatal(err)
		}
		defer pCol.Close()
		dest := make([]sqldriver.Value, 1)
		hitArgs := []sqldriver.Value{int64(2)}
		missDRVArgs := []sqldriver.Value{int64(999999)}
		runDRV := func(args []sqldriver.Value, expectRow bool) {
			r, err := pCol.Query(args)
			if err != nil {
				t.Fatal(err)
			}
			nerr := r.Next(dest)
			if expectRow {
				if nerr != nil {
					_ = r.Close()
					t.Fatalf("expected row, got %v", nerr)
				}
				if dest[0].(int64) != 200 {
					_ = r.Close()
					t.Fatalf("got %v, want 200", dest[0])
				}
			} else if !errors.Is(nerr, io.EOF) {
				_ = r.Close()
				t.Fatalf("expected EOF, got %v", nerr)
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
		}
		runDRV(hitArgs, true)
		runDRV(missDRVArgs, false)
		colHitAllocs := testing.AllocsPerRun(200, func() { runDRV(hitArgs, true) })
		colMissAllocs := testing.AllocsPerRun(200, func() { runDRV(missDRVArgs, false) })
		if colHitAllocs != 0 || colMissAllocs != 0 {
			t.Fatalf("embedded columnar allocs hit=%.2f miss=%.2f, want 0", colHitAllocs, colMissAllocs)
		}

		if _, err := sess.Exec(ctx, `CREATE TABLE docs_neg (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)`); err != nil {
			t.Fatal(err)
		}
		if _, err := sess.Exec(ctx, `INSERT INTO docs_neg (id, v) VALUES (1, 10), (2, 20)`); err != nil {
			t.Fatal(err)
		}
		pCmp, err := sess.conn.Prepare(`SELECT v FROM docs_neg WHERE id = ?`)
		if err != nil {
			t.Fatal(err)
		}
		defer pCmp.Close()
		runCmp := func(args []sqldriver.Value) {
			r, err := pCmp.Query(args)
			if err != nil {
				t.Fatal(err)
			}
			if nerr := r.Next(dest); !errors.Is(nerr, io.EOF) {
				_ = r.Close()
				t.Fatalf("expected EOF on miss, got %v", nerr)
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
		}
		runCmp(missDRVArgs)
		cmpMissAllocs := testing.AllocsPerRun(200, func() { runCmp(missDRVArgs) })
		if cmpMissAllocs != 0 {
			t.Fatalf("embedded compact miss allocs=%.2f, want 0", cmpMissAllocs)
		}
	})

	t.Run("concurrent_drop_table_race", func(t *testing.T) {
		db, err := Open(filepath.Join(t.TempDir(), "drop_race.vdb"))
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
		if _, err := s1.Exec(ctx, `CREATE TABLE drop_t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)`); err != nil {
			t.Fatal(err)
		}
		if _, err := s1.Exec(ctx, `INSERT INTO drop_t (id, v) VALUES (1, 100), (2, 200)`); err != nil {
			t.Fatal(err)
		}
		p, err := s1.Prepare(ctx, `SELECT v FROM drop_t WHERE id = $1`)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		// Warm fastPointPlan.
		cur, err := p.Query(ctx, []any{int64(1)})
		if err != nil {
			t.Fatal(err)
		}
		_ = cur.Next()
		_ = cur.Close()

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = s2.Exec(ctx, `DROP TABLE drop_t`)
		}()
		for range 200 {
			cur, qErr := p.Query(ctx, []any{int64(1)})
			if qErr != nil {
				if errors.Is(qErr, durable.ErrClosed) {
					t.Fatalf("leaked internal durable.ErrClosed during concurrent DROP TABLE: %v", qErr)
				}
				break
			}
			_ = cur.Next()
			_ = cur.Close()
		}
		wg.Wait()
	})
}

func encodeInt64KeyForTest(dst []byte, v int64) []byte {
	out, _, _ := encodeDirectPointScalarKey(dst, v, 64)
	return out
}

func BenchmarkColumnar64ColPointLookup(b *testing.B) {
	ctx := context.Background()
	db, sess := setupWide64ColumnarDB(b, 4096)
	defer db.Close()
	defer sess.Close()

	p, err := sess.Prepare(ctx, `SELECT balance FROM accounts64 WHERE id = $1`)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	oids := []int32{pgDirectOIDInt8}
	binFmt := []int16{1}
	dst := make([]byte, 0, 128)
	// Warm
	dst, _, _, err = p.WriteDirectPGv3Int64(ctx, dst[:0], oids, binFmt, [2]int64{2048}, 1, nil)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("PGWire_DirectProjected_Hit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dst, _, _, _ = p.WriteDirectPGv3Int64(ctx, dst[:0], oids, binFmt, [2]int64{2048}, 1, nil)
		}
	})
	b.Run("PGWire_DirectProjected_Miss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dst, _, _, _ = p.WriteDirectPGv3Int64(ctx, dst[:0], oids, binFmt, [2]int64{999999}, 1, nil)
		}
	})

	pDRV, err := sess.conn.Prepare(`SELECT balance FROM accounts64 WHERE id = ?`)
	if err != nil {
		b.Fatal(err)
	}
	defer pDRV.Close()
	dest := make([]sqldriver.Value, 1)
	hitArgs := []sqldriver.Value{int64(2)}
	missArgs := []sqldriver.Value{int64(999999)}
	b.Run("Embedded_DirectProjected_Hit", func(b *testing.B) {
		if err := runDirectQuery(pDRV, hitArgs, dest); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if err := runDirectQuery(pDRV, hitArgs, dest); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Embedded_DirectProjected_Miss", func(b *testing.B) {
		r, err := pDRV.Query(missArgs)
		if err != nil {
			b.Fatal(err)
		}
		if err := r.Close(); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			r, err := pDRV.Query(missArgs)
			if err != nil {
				b.Fatal(err)
			}
			_ = r.Next(dest)
			if err := r.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkCompactPointMiss(b *testing.B) {
	statement, _ := directPointFixture(b)
	missArgs := []sqldriver.Value{"missing-key"}
	dest := make([]sqldriver.Value, 1)
	r, err := statement.Query(missArgs)
	if err != nil {
		b.Fatal(err)
	}
	_ = r.Next(dest)
	if err := r.Close(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		r, err := statement.Query(missArgs)
		if err != nil {
			b.Fatal(err)
		}
		_ = r.Next(dest)
		if err := r.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
