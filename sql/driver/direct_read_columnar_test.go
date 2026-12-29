package driver

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/pgv3enc"
	"github.com/thesyncim/vibedb/store/durable"
)

func setupColumnarBenchDB(tb testing.TB, rows int, sealWide bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "vcsb_bench.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("new session: %v", err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE orders (
		id BIGINT PRIMARY KEY,
		status BIGINT NOT NULL,
		amount BIGINT NOT NULL,
		price DOUBLE PRECISION,
		active BOOLEAN,
		region TEXT
	) USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create table: %v", err)
	}
	const chunk = 64
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		var buf bytes.Buffer
		buf.WriteString(`INSERT INTO orders (id, status, amount, price, active, region) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				buf.WriteByte(',')
			}
			fmt.Fprintf(&buf, "(%d, %d, %d, %.2f, %t, 'region-%d')",
				id, id%5, (id*37)%100000, float64(id)*1.5, id%2 == 0, id%4)
		}
		if _, err := sess.Exec(ctx, buf.String()); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert %d..%d: %v", start, end, err)
		}
	}
	if sealWide {
		core := db.connector.db
		core.mu.RLock()
		tbl := core.tables.get("orders")
		core.mu.RUnlock()
		if tbl == nil || tbl.collection == nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatal("missing orders table")
		}
		if _, err := tbl.collection.SealWideColumnar(nil, []int{5}); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("SealWideColumnar: %v", err)
		}
	}
	return db, sess
}

func TestDirectReadColumnarPKPointAndRange(t *testing.T) {
	ctx := context.Background()
	for _, sealWide := range []bool{false, true} {
		name := "legacy_vcsb"
		if sealWide {
			name = "wide_vcsb"
		}
		t.Run(name, func(t *testing.T) {
			db, sess := setupColumnarBenchDB(t, 600, sealWide)
			defer db.Close()
			defer sess.Close()

			// Add a negative PK row, a row with NULLs, and verify updates/deletes.
			if _, err := sess.Exec(ctx, `INSERT INTO orders (id, status, amount, price, active, region) VALUES (-10, 9, 999, NULL, NULL, NULL)`); err != nil {
				t.Fatal(err)
			}

			prepare := func(q string) *Prepared {
				p, err := sess.Prepare(ctx, q)
				if err != nil {
					t.Fatalf("Prepare(%q): %v", q, err)
				}
				t.Cleanup(func() { _ = p.Close() })
				return p
			}

			pPt := prepare(`SELECT id, status, amount, price, active, region FROM orders WHERE id = $1`)
			pRngAsc := prepare(`SELECT id, status, amount FROM orders WHERE id BETWEEN $1 AND $2 ORDER BY id`)
			pRngDesc := prepare(`SELECT id, status, amount FROM orders WHERE id BETWEEN $1 AND $2 ORDER BY id DESC LIMIT 10`)
			pRngAll := prepare(`SELECT id, status, amount, price, active, region FROM orders WHERE id BETWEEN $1 AND $2 ORDER BY id`)

			intOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
			allOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDBool, pgDirectOIDText}

			assertParity := func(p *Prepared, oids []int32, fmts []int16, params [2]int64, nParams int, wantRows int64) {
				t.Helper()
				args := make([]any, nParams)
				for i := range nParams {
					args[i] = params[i]
				}
				cur, err := p.Query(ctx, args)
				if err != nil {
					t.Fatalf("cursor query: %v", err)
				}
				defer cur.Close()
				var wantCount int64
				for cur.Next() {
					wantCount++
				}
				if err := cur.Close(); err != nil {
					t.Fatalf("cursor close err: %v", err)
				}
				var dst []byte
				dst, gotRows, handled, err := p.WriteDirectPGv3Int64(ctx, dst, oids, fmts, params, nParams, nil)
				if err != nil || !handled {
					t.Fatalf("WriteDirectPGv3Int64: handled=%v err=%v", handled, err)
				}
				if gotRows != wantRows || gotRows != wantCount {
					t.Fatalf("rows=%d, cursor=%d, want=%d", gotRows, wantCount, wantRows)
				}
				if gotRows > 0 && len(dst) == 0 {
					t.Fatal("expected non-empty PGv3 bytes")
				}
			}

			// Point hit, negative PK with NULLs, miss, text & binary formats.
			assertParity(pPt, allOIDs, nil, [2]int64{42}, 1, 1)
			assertParity(pPt, allOIDs, []int16{1}, [2]int64{42}, 1, 1)
			assertParity(pPt, allOIDs, nil, [2]int64{-10}, 1, 1)
			assertParity(pPt, allOIDs, nil, [2]int64{99999}, 1, 0)

			// Range ASC, DESC + LIMIT, mixed columns with NULLs, empty range.
			assertParity(pRngAsc, intOIDs, nil, [2]int64{10, 73}, 2, 64)
			assertParity(pRngAsc, intOIDs, []int16{1}, [2]int64{10, 73}, 2, 64)
			assertParity(pRngDesc, intOIDs, nil, [2]int64{10, 73}, 2, 10)
			assertParity(pRngAll, allOIDs, nil, [2]int64{-10, 5}, 2, 6)
			assertParity(pRngAsc, intOIDs, nil, [2]int64{500, 100}, 2, 0)

			// Warm 0 allocs/op on both point and range!
			dst := make([]byte, 0, 8192)
			ptAllocs := testing.AllocsPerRun(200, func() {
				var rows int64
				var handled bool
				var err error
				dst, rows, handled, err = pPt.WriteDirectPGv3Int64(ctx, dst[:0], allOIDs, nil, [2]int64{42}, 1, nil)
				if err != nil || !handled || rows != 1 {
					t.Fatalf("point hot: rows=%d handled=%v err=%v", rows, handled, err)
				}
			})
			if ptAllocs != 0 {
				t.Fatalf("columnar point warm allocs = %.2f, want 0", ptAllocs)
			}
			rngAllocs := testing.AllocsPerRun(200, func() {
				var rows int64
				var handled bool
				var err error
				dst, rows, handled, err = pRngAsc.WriteDirectPGv3Int64(ctx, dst[:0], intOIDs, nil, [2]int64{10, 73}, 2, nil)
				if err != nil || !handled || rows != 64 {
					t.Fatalf("range hot: rows=%d handled=%v err=%v", rows, handled, err)
				}
			})
			if rngAllocs != 0 {
				t.Fatalf("columnar range warm allocs = %.2f, want 0", rngAllocs)
			}

			// Verify live DML invalidation (INSERT / UPDATE / DELETE).
			if _, err := sess.Exec(ctx, `DELETE FROM orders WHERE id = 20`); err != nil {
				t.Fatal(err)
			}
			assertParity(pRngAsc, intOIDs, nil, [2]int64{10, 73}, 2, 63)

			if _, err := sess.Exec(ctx, `INSERT INTO orders (id, status, amount, price, active, region) VALUES (20, 1, 777, 1.5, true, 'new')`); err != nil {
				t.Fatal(err)
			}
			assertParity(pRngAsc, intOIDs, nil, [2]int64{10, 73}, 2, 64)

			if _, err := sess.Exec(ctx, `UPDATE orders SET amount = 123456 WHERE id = 42`); err != nil {
				t.Fatal(err)
			}
			dst, rows, handled, err := pPt.WriteDirectPGv3Int64(ctx, dst[:0], allOIDs, nil, [2]int64{42}, 1, nil)
			if err != nil || !handled || rows != 1 || !bytes.Contains(dst, []byte("123456")) {
				t.Fatalf("updated row not visible: rows=%d handled=%v err=%v dst=%q", rows, handled, err, dst)
			}
		})
	}

	// Verify writeDirectInt64TextAt exact byte parity with pgv3enc.AppendInt64Text.
	var buf [32]byte
	for _, v := range []int64{0, 1, 9, 10, 99, 100, 999, 1000, 9999, 10000, 99999, 100000, 999999, 1000000, -1, -99999, math.MinInt64, math.MaxInt64} {
		end := writeDirectInt64TextAt(buf[:], 0, v)
		want := pgv3enc.AppendInt64Text(nil, v)
		if !bytes.Equal(buf[:end], want) {
			t.Fatalf("writeDirectInt64TextAt(%d) = %x, want %x", v, buf[:end], want)
		}
	}
}

func BenchmarkVCSBVsVRS1Gap1And3(b *testing.B) {
	const benchRows = 20000
	ctx := context.Background()

	// 1. Wide VCSB table (no VRS1 index attached).
	colDB, colSess := setupColumnarBenchDB(b, benchRows, true)
	defer colDB.Close()
	defer colSess.Close()

	// 2. Legacy VCSB table (no SealWideColumnar, no VRS1).
	legDB, legSess := setupColumnarBenchDB(b, benchRows, false)
	defer legDB.Close()
	defer legSess.Close()

	// 3. VRS1-accelerated table (row table with RefreshTableVRS1 for range_pk_64,
	//    and columnar table with RefreshTableVRS1 for orderby_limit20).
	vrsDB, vrsSess := setupColumnarBenchDB(b, benchRows, true)
	defer vrsDB.Close()
	defer vrsSess.Close()
	vrsIdx, err := vrsDB.RefreshTableVRS1("orders")
	if err != nil || vrsIdx == nil {
		b.Fatalf("RefreshTableVRS1: idx=%v err=%v", vrsIdx, err)
	}

	rowDB := setupConcurrentVRS1DB(b, benchRows)
	defer rowDB.Close()
	rowSess, err := rowDB.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer rowSess.Close()

	// --- Gap #1: range_pk_64 ---
	intOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	const qRange = `SELECT id, status, amount FROM orders WHERE id BETWEEN $1 AND $2 ORDER BY id`
	const qRowRange = `SELECT id, grp, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id`

	b.Run("range_pk_64/VCSB_Wide_DirectRead", func(b *testing.B) {
		p, err := colSess.Prepare(ctx, qRange)
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		dst := make([]byte, 0, 8192)
		params := [2]int64{1000, 1063}
		dst, rows, ok, err := p.WriteDirectPGv3Int64(ctx, dst[:0], intOIDs, nil, params, 2, nil)
		if err != nil || !ok || rows != 64 {
			b.Fatalf("warmup: rows=%d ok=%v err=%v", rows, ok, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst, rows, ok, err = p.WriteDirectPGv3Int64(ctx, dst[:0], intOIDs, nil, params, 2, nil)
			if err != nil || !ok || rows != 64 {
				b.Fatalf("hot: rows=%d ok=%v err=%v", rows, ok, err)
			}
		}
	})

	b.Run("range_pk_64/VCSB_Legacy_DirectRead", func(b *testing.B) {
		p, err := legSess.Prepare(ctx, qRange)
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		dst := make([]byte, 0, 8192)
		params := [2]int64{1000, 1063}
		dst, rows, ok, err := p.WriteDirectPGv3Int64(ctx, dst[:0], intOIDs, nil, params, 2, nil)
		if err != nil || !ok || rows != 64 {
			b.Fatalf("warmup: rows=%d ok=%v err=%v", rows, ok, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst, rows, ok, err = p.WriteDirectPGv3Int64(ctx, dst[:0], intOIDs, nil, params, 2, nil)
			if err != nil || !ok || rows != 64 {
				b.Fatalf("hot: rows=%d ok=%v err=%v", rows, ok, err)
			}
		}
	})

	b.Run("range_pk_64/VCSB_Wide_Cursor", func(b *testing.B) {
		p, err := colSess.Prepare(ctx, qRange)
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		args := []any{int64(1000), int64(1063)}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cur, err := p.Query(ctx, args)
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for cur.Next() {
				n++
			}
			_ = cur.Close()
			if n != 64 {
				b.Fatalf("rows=%d want 64", n)
			}
		}
	})

	b.Run("range_pk_64/VRS1_DirectRead", func(b *testing.B) {
		p, err := rowSess.Prepare(ctx, qRowRange)
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		dst := make([]byte, 0, 8192)
		params := [2]int64{1000, 1063}
		dst, rows, ok, err := p.WriteDirectPGv3Int64(ctx, dst[:0], intOIDs, nil, params, 2, nil)
		if err != nil || !ok || rows != 64 {
			b.Fatalf("warmup: rows=%d ok=%v err=%v", rows, ok, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst, rows, ok, err = p.WriteDirectPGv3Int64(ctx, dst[:0], intOIDs, nil, params, 2, nil)
			if err != nil || !ok || rows != 64 {
				b.Fatalf("hot: rows=%d ok=%v err=%v", rows, ok, err)
			}
		}
	})

	// --- Gap #3: orderby_limit20 ---
	const qTopK = `SELECT id, amount FROM orders ORDER BY amount DESC LIMIT 20`

	b.Run("orderby_limit20/VCSB_Wide_DynamicTopK", func(b *testing.B) {
		p, err := colSess.Prepare(ctx, qTopK)
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		cur, err := p.Query(ctx, nil)
		if err != nil {
			b.Fatal(err)
		}
		_ = cur.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cur, err := p.Query(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for cur.Next() {
				n++
			}
			_ = cur.Close()
			if n != 20 {
				b.Fatalf("rows=%d want 20", n)
			}
		}
	})

	b.Run("orderby_limit20/VCSB_Legacy_TopN", func(b *testing.B) {
		p, err := legSess.Prepare(ctx, qTopK)
		if err != nil {
			b.Fatal(err)
		}
		defer p.Close()
		cur, err := p.Query(ctx, nil)
		if err != nil {
			b.Fatal(err)
		}
		_ = cur.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cur, err := p.Query(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for cur.Next() {
				n++
			}
			_ = cur.Close()
			if n != 20 {
				b.Fatalf("rows=%d want 20", n)
			}
		}
	})

	b.Run("orderby_limit20/VRS1_DynamicTopK", func(b *testing.B) {
		var vc stmtVRS1Cache
		var r vrs1Rows
		kind, err := vrsIdx.Schema().ColumnKind(2) // amount
		if err != nil {
			b.Fatal(err)
		}
		idKind, err := vrsIdx.Schema().ColumnKind(0) // id
		if err != nil {
			b.Fatal(err)
		}
		plan := vrs1QueryPlan{
			shape:           vrs1ShapeOrderLimit,
			projCols:        []int{0, 2},
			colKinds:        []durable.TypedColumnKind{idKind, kind},
			hasOrder:        true,
			orderCol:        2,
			orderKind:       kind,
			orderDesc:       true,
			orderNullsFirst: false,
			hasLimit:        true,
		}
		if handled, err := r.tryExecVRS1DynamicTopK(&vc, vrsIdx, plan, 0, vrsIdx.RowCount, 20); err != nil || !handled {
			b.Fatalf("warmup: handled=%v err=%v", handled, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if handled, err := r.tryExecVRS1DynamicTopK(&vc, vrsIdx, plan, 0, vrsIdx.RowCount, 20); err != nil || !handled {
				b.Fatalf("hot: handled=%v err=%v", handled, err)
			}
		}
	})
}
