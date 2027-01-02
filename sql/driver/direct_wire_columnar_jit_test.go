package driver

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibekit/pgv3enc"
)

func durableProgIsNative(d *durableExprProg) bool {
	if !d.active() {
		return false
	}
	cp, err := query.SharedExprJIT().Cache().Compile(&d.prog)
	if err != nil {
		return false
	}
	native := cp.IsNative()
	cp.Release()
	return native
}

func setupWireBinOrdersDB(tb testing.TB, rows int, nullable bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "wirebin.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("session: %v", err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE orders (
		id BIGINT PRIMARY KEY,
		status BIGINT,
		amount BIGINT,
		price DOUBLE PRECISION
	) USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create: %v", err)
	}
	const chunk = 64
	var buf bytes.Buffer
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		buf.Reset()
		buf.WriteString(`INSERT INTO orders (id, status, amount, price) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				buf.WriteByte(',')
			}
			st := fmt.Sprintf("%d", id%5)
			amt := fmt.Sprintf("%d", (id*37)%100000)
			pr := fmt.Sprintf("%.2f", float64(id)*1.25)
			if nullable && id%7 == 0 {
				st = "NULL"
			}
			if nullable && id%11 == 0 {
				amt = "NULL"
			}
			if nullable && id%5 == 0 {
				pr = "NULL"
			}
			fmt.Fprintf(&buf, "(%d, %s, %s, %s)", id, st, amt, pr)
		}
		if _, err := sess.Exec(ctx, buf.String()); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert %d..%d: %v", start, end, err)
		}
	}
	return db, sess
}

func encodeQueryBinaryRef(tb testing.TB, sess *Session, q string, oids []int32, lo, hi int64) ([]byte, int64) {
	tb.Helper()
	ctx := context.Background()
	rows, err := sess.Query(ctx, q, lo, hi)
	if err != nil {
		tb.Fatalf("Query: %v", err)
	}
	defer rows.Close()
	return appendQueryBinaryRef(nil, rows, oids)
}

// The cursor and arguments belong to the caller. Encoding copies the row
// into out while the cursor is live, so the bytes survive Close and reuse.
func encodeQueryBinaryInto(tb testing.TB, sess *Session, q string, oids []int32, args []any, cur *Cursor, out []byte) ([]byte, int64) {
	if err := sess.QueryInto(context.Background(), q, args, cur); err != nil {
		tb.Fatalf("QueryInto: %v", err)
	}
	out, n := appendQueryBinaryRef(out, cur, oids)
	if err := cur.Close(); err != nil {
		tb.Fatalf("Close: %v", err)
	}
	return out, n
}

func appendQueryBinaryRef(out []byte, rows *Cursor, oids []int32) ([]byte, int64) {
	var cnt int64
	for rows.Next() {
		var rowStart int
		out, rowStart = pgv3enc.BeginDataRow(out, uint16(len(oids)))
		for i := range oids {
			cell := rows.Cell(i)
			if cell.IsNull() {
				out = pgv3enc.AppendNull(out)
				continue
			}
			switch oids[i] {
			case pgDirectOIDInt8:
				v, _ := cell.Int64()
				out = pgv3enc.AppendInt64Bin(out, v)
			case pgDirectOIDFloat8:
				v, _ := cell.Float64()
				out = pgv3enc.AppendFloat64Bin(out, v)
			}
		}
		out = pgv3enc.FinishDataRow(out, rowStart)
		cnt++
	}
	return out, cnt
}

func TestDurablePKRangeQueryScanIntoZeroAlloc(t *testing.T) {
	db, sess := setupWireBinOrdersDB(t, 512, true)
	defer db.Close()
	defer sess.Close()
	const q = "SELECT id, status, amount, price FROM orders WHERE id >= $1 AND id <= $2"
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}
	var cur Cursor
	var lo, hi int64
	args := []any{&lo, &hi}
	buf := make([]byte, 0, 512*64)
	for _, span := range []int64{500, 100} {
		lo, hi = 1, span
		want, wantRows := encodeQueryBinaryRef(t, sess, q, oids, lo, hi)
		run := func() {
			got, rows := encodeQueryBinaryInto(t, sess, q, oids, args, &cur, buf[:0])
			if rows != wantRows || !bytes.Equal(got, want) {
				t.Fatalf("range %d..%d: got %d rows, want %d", lo, hi, rows, wantRows)
			}
			if cur.rows != nil || cur.prepared != nil || cur.session != nil || sess.current != nil {
				t.Fatal("cursor retained a borrow after Close")
			}
		}
		run()
		assertZeroAllocs(t, "Session.QueryInto and PG binary output", 50, run)
	}
}

func TestDurablePKRangeWireBinaryParityAndZeroAlloc(t *testing.T) {
	if wb := getCompiledWireBinary(4, 1<<3); wb == nil || (exprjit.NativeJITSupported() && (runtime.GOARCH == "arm64" || runtime.GOARCH == "amd64") && !wb.IsNative()) {
		t.Fatalf("unexpected CompileWireBinary result on %s (native=%v): %v", runtime.GOARCH, exprjit.NativeJITSupported(), wb)
	}
	ctx := context.Background()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}
	fmts := []int16{1}
	q := `SELECT id, status, amount, price FROM orders WHERE id >= $1 AND id <= $2`

	for _, nullable := range []bool{false, true} {
		name := "nonnull"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			db, sess := setupWireBinOrdersDB(t, 300, nullable)
			defer db.Close()
			defer sess.Close()
			p, err := sess.Prepare(ctx, q)
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			defer p.Close()

			// Exercise both 64-aligned lo (rowIdx 0, 64, 128) and unaligned lo (rowIdx 1, 3, 63, 65).
			var buf []byte
			for _, rng := range [][2]int64{
				{1, 100},
				{65, 192},
				{129, 250},
				{2, 80},
				{4, 70},
				{64, 130},
				{66, 140},
				{10, 12},
			} {
				want, wantRows := encodeQueryBinaryRef(t, sess, q, oids, rng[0], rng[1])
				var gotRows int64
				var handled bool
				buf, gotRows, handled, err = p.WriteDirectPGv3Int64(ctx, buf[:0], oids, fmts, rng, 2, nil)
				if err != nil || !handled || gotRows != wantRows {
					t.Fatalf("range %v: handled=%v rows=%d want=%d err=%v", rng, handled, gotRows, wantRows, err)
				}
				if !bytes.Equal(buf, want) {
					t.Fatalf("range %v byte mismatch: gotLen=%d wantLen=%d", rng, len(buf), len(want))
				}
			}

			// Warm 0 allocs/op on 64-aligned native CompileWireBinary range.
			buf = make([]byte, 0, 8192)
			if _, _, handled, err := p.WriteDirectPGv3Int64(ctx, buf[:0], oids, fmts, [2]int64{1, 128}, 2, nil); err != nil || !handled {
				t.Fatalf("warm call failed: handled=%v err=%v", handled, err)
			}
			if !raceDetectorEnabled() {
				if allocs := testing.AllocsPerRun(100, func() {
					var h bool
					var werr error
					buf, _, h, werr = p.WriteDirectPGv3Int64(ctx, buf[:0], oids, fmts, [2]int64{1, 128}, 2, nil)
					if werr != nil || !h {
						t.Fatalf("alloc test call failed: handled=%v err=%v", h, werr)
					}
				}); allocs != 0 {
					t.Fatalf("warm binary WriteDirectPGv3Int64 allocs = %.2f, want 0", allocs)
				}
			}

			// Generation invalidation after UPDATE / INSERT / DELETE.
			if _, err := sess.Exec(ctx, `UPDATE orders SET price = 999.5 WHERE id = 10`); err != nil {
				t.Fatal(err)
			}
			if _, err := sess.Exec(ctx, `DELETE FROM orders WHERE id = 11`); err != nil {
				t.Fatal(err)
			}
			if _, err := sess.Exec(ctx, `INSERT INTO orders (id, status, amount, price) VALUES (301, 2, 777, 42.25)`); err != nil {
				t.Fatal(err)
			}
			want, wantRows := encodeQueryBinaryRef(t, sess, q, oids, 1, 301)
			buf, gotRows, handled, err := p.WriteDirectPGv3Int64(ctx, buf[:0], oids, fmts, [2]int64{1, 301}, 2, nil)
			if err != nil || !handled || gotRows != wantRows || !bytes.Equal(buf, want) {
				t.Fatalf("post-mutation mismatch: handled=%v rows=%d want=%d err=%v eq=%v", handled, gotRows, wantRows, err, bytes.Equal(buf, want))
			}
		})
	}
}

func BenchmarkDurablePKRangeWireBinaryInt8Float8(b *testing.B) {
	ctx := context.Background()
	db, sess := setupWireBinOrdersDB(b, 50_000, false)
	defer db.Close()
	defer sess.Close()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}
	fmts := []int16{1}
	q := `SELECT id, status, amount, price FROM orders WHERE id >= $1 AND id <= $2`
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()

	for _, span := range []int64{100, 500} {
		rng := [2]int64{1, span}
		buf := make([]byte, 0, int(span)*64)
		b.Run(fmt.Sprintf("span=%d/CompileWireBinary", span), func(b *testing.B) {
			if _, _, h, err := p.WriteDirectPGv3Int64(ctx, buf[:0], oids, fmts, rng, 2, nil); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				buf, _, h, werr = p.WriteDirectPGv3Int64(ctx, buf[:0], oids, fmts, rng, 2, nil)
				if werr != nil || !h {
					b.Fatalf("exec: h=%v err=%v", h, werr)
				}
			}
		})
		b.Run(fmt.Sprintf("span=%d/GoAppendRow", span), func(b *testing.B) {
			cc := p.statement.directRead().col
			if !cc.ensure(p.statement.directRead().table) {
				b.Fatal("cache ensure failed")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				out := buf[:0]
				for row := range int(span) {
					var ok bool
					out, ok = cc.appendRow(out, row, oids, fmts)
					if !ok {
						b.Fatal("appendRow failed")
					}
				}
				buf = out
			}
		})
		b.Run(fmt.Sprintf("span=%d/QueryScan", span), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, _ = encodeQueryBinaryRef(b, sess, q, oids, rng[0], rng[1])
			}
		})
		b.Run(fmt.Sprintf("span=%d/QueryScanInto", span), func(b *testing.B) {
			var cur Cursor
			args := []any{&rng[0], &rng[1]}
			buf, _ = encodeQueryBinaryInto(b, sess, q, oids, args, &cur, buf[:0])
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				buf, _ = encodeQueryBinaryInto(b, sess, q, oids, args, &cur, buf[:0])
			}
		})
	}
}

func setupWireDirectTextOrdersDB(tb testing.TB, rows int, nullable bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "wiredirect.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("session: %v", err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE orders_wd (
		id BIGINT PRIMARY KEY,
		status BIGINT,
		amount BIGINT,
		price DOUBLE PRECISION,
		note TEXT
	) USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create: %v", err)
	}
	const chunk = 64
	var buf bytes.Buffer
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		buf.Reset()
		buf.WriteString(`INSERT INTO orders_wd (id, status, amount, price, note) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				buf.WriteByte(',')
			}
			st := fmt.Sprintf("%d", id%5)
			amt := fmt.Sprintf("%d", (id*37)%100000)
			pr := fmt.Sprintf("%.2f", float64(id)*1.25)
			nt := fmt.Sprintf("'row-%d'", id)
			if nullable && id%7 == 0 {
				st = "NULL"
			}
			if nullable && id%11 == 0 {
				amt = "NULL"
			}
			if nullable && id%5 == 0 {
				pr = "NULL"
			}
			if nullable && id%13 == 0 {
				nt = "NULL"
			}
			fmt.Fprintf(&buf, "(%d, %s, %s, %s, %s)", id, st, amt, pr, nt)
		}
		if _, err := sess.Exec(ctx, buf.String()); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert %d..%d: %v", start, end, err)
		}
	}
	return db, sess
}

func encodeQueryAnyRef(tb testing.TB, sess *Session, q string, oids []int32, fmts []int16, args ...any) ([]byte, int64) {
	tb.Helper()
	rows, err := sess.Query(context.Background(), q, args...)
	if err != nil {
		tb.Fatalf("Query(%s): %v", q, err)
	}
	defer rows.Close()
	var out []byte
	var cnt int64
	for rows.Next() {
		var rs int
		out, rs = pgv3enc.BeginDataRow(out, uint16(len(oids)))
		for i, oid := range oids {
			cell := rows.Cell(i)
			if cell.IsNull() {
				out = pgv3enc.AppendNull(out)
				continue
			}
			fc := pgDirectFormatFor(fmts, i)
			switch oid {
			case pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2:
				v, _ := cell.Int64()
				out, _ = appendPGDirectInt64(out, v, oid, fc)
			case pgDirectOIDFloat8:
				v, _ := cell.Float64()
				out, _ = appendPGDirectFloat64(out, v, oid, fc)
			case pgDirectOIDText:
				s, _ := cell.Text()
				out, _ = appendPGDirectText(out, []byte(s), oid, fc)
			case pgDirectOIDBool:
				b, _ := cell.Bool()
				out, _ = appendPGDirectBool(out, b, oid, fc)
			case pgDirectOIDNumeric:
				s := cell.JSON()
				out, _ = pgv3enc.AppendBytes(out, s), true
			}
		}
		out = pgv3enc.FinishDataRow(out, rs)
		cnt++
	}
	return out, cnt
}

func TestDurableColumnarWriteDirectPGv3ParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	binOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}
	intOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	txtOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDText}
	binFmt := []int16{1}
	txtFmt := []int16{0}

	for _, nullable := range []bool{false, true} {
		name := "nonnull"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			db, sess := setupWireDirectTextOrdersDB(t, 2400, nullable)
			defer db.Close()
			defer sess.Close()

			cases := []struct {
				name       string
				sql        string
				oids       []int32
				fmts       []int16
				args       []any
				stream     bool
				wantNative bool
			}{
				{"UnfilteredBinStream", `SELECT id, status, amount, price FROM orders_wd`, binOIDs, binFmt, nil, true, false},
				{"UnfilteredAllInt8TxtStream", `SELECT id, status, amount FROM orders_wd`, intOIDs, txtFmt, nil, true, false},
				{"UnfilteredTxtStream", `SELECT id, status, amount, price, note FROM orders_wd`, txtOIDs, txtFmt, nil, true, false},
				{"UnfilteredLimit50", `SELECT id, status, amount, price FROM orders_wd LIMIT 50`, binOIDs, binFmt, nil, false, false},
				{"FilteredParamBin", `SELECT id, status, amount, price FROM orders_wd WHERE status = $1 AND amount >= $2`, binOIDs, binFmt, []any{int64(1), int64(25000)}, true, true},
				{"ReorderedParamBin", `SELECT id, status, amount, price FROM orders_wd WHERE amount >= $2 AND status = $1`, binOIDs, binFmt, []any{int64(2), int64(40000)}, false, true},
				{"FloatPredGt", `SELECT id, status, amount, price FROM orders_wd WHERE price > $1`, binOIDs, binFmt, []any{float64(500.5)}, false, true},
				{"FloatBetween", `SELECT id, status, amount, price FROM orders_wd WHERE price BETWEEN $1 AND $2`, binOIDs, binFmt, []any{float64(100.0), float64(500.0)}, false, true},
				{"FloatIsNull", `SELECT id, status, amount, price FROM orders_wd WHERE price IS NULL`, binOIDs, binFmt, nil, false, true},
				{"FloatIsNotNullLimit", `SELECT id, status, amount, price FROM orders_wd WHERE price IS NOT NULL LIMIT 50`, binOIDs, binFmt, nil, false, true},
				{"NotOrPred", `SELECT id, status, amount, price FROM orders_wd WHERE NOT (status = 0 OR amount < 10000)`, binOIDs, binFmt, nil, false, true},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					p, err := sess.Prepare(ctx, tc.sql)
					if err != nil {
						t.Fatalf("Prepare: %v", err)
					}
					defer p.Close()

					want, wantRows := encodeQueryAnyRef(t, sess, tc.sql, tc.oids, tc.fmts, tc.args...)
					var got, work []byte
					var flushes int
					var flush func([]byte) error
					if tc.stream {
						flush = func(b []byte) error {
							flushes++
							got = append(got, b...)
							return nil
						}
					}
					work, gotRows, handled, err := p.WriteDirectPGv3(ctx, work[:0], tc.oids, tc.fmts, tc.args, flush)
					if err != nil || !handled || gotRows != wantRows {
						t.Fatalf("WriteDirectPGv3: handled=%v rows=%d want=%d err=%v", handled, gotRows, wantRows, err)
					}
					got = append(got, work...)
					if !bytes.Equal(got, want) {
						t.Fatalf("byte mismatch: gotLen=%d wantLen=%d", len(got), len(want))
					}
					if tc.stream && tc.name == "UnfilteredBinStream" && flushes < 2 {
						t.Fatalf("expected >= 2 flushes for 2400-row streaming binary scan, got %d", flushes)
					}
					if tc.wantNative && exprjit.NativeJITSupported() && (runtime.GOARCH == "arm64" || runtime.GOARCH == "amd64") {
						sc := p.statement.directColumnarScan()
						if sc == nil || !durableProgIsNative(&sc.whereProg) {
							t.Fatalf("expected native whereProg for %s", tc.name)
						}
					}
				})
			}

			// Warm 0 allocs/op on unfiltered binary streaming scan and filtered parameterized binary scan.
			pUnfilt, err := sess.Prepare(ctx, `SELECT id, status, amount, price FROM orders_wd`)
			if err != nil {
				t.Fatal(err)
			}
			defer pUnfilt.Close()
			work := make([]byte, 0, 65536)
			sink := make([]byte, 0, 128*1024)
			flushReuse := func(b []byte) error {
				sink = append(sink[:0], b...)
				return nil
			}
			if _, _, h, err := pUnfilt.WriteDirectPGv3(ctx, work[:0], binOIDs, binFmt, nil, flushReuse); err != nil || !h {
				t.Fatalf("warmup unfiltered: h=%v err=%v", h, err)
			}
			assertZeroAllocs(t, "unfiltered streaming WriteDirectPGv3", 50, func() {
				var h bool
				var werr error
				work, _, h, werr = pUnfilt.WriteDirectPGv3(ctx, work[:0], binOIDs, binFmt, nil, flushReuse)
				if werr != nil || !h {
					t.Fatalf("unfiltered alloc run: h=%v err=%v", h, werr)
				}
			})

			pFilt, err := sess.Prepare(ctx, `SELECT id, status, amount, price FROM orders_wd WHERE status = $1 AND amount >= $2`)
			if err != nil {
				t.Fatal(err)
			}
			defer pFilt.Close()
			fArgs := []any{int64(1), int64(25000)}
			if _, _, h, err := pFilt.WriteDirectPGv3(ctx, work[:0], binOIDs, binFmt, fArgs, flushReuse); err != nil || !h {
				t.Fatalf("warmup filtered: h=%v err=%v", h, err)
			}
			assertZeroAllocs(t, "filtered WriteDirectPGv3", 50, func() {
				var h bool
				var werr error
				work, _, h, werr = pFilt.WriteDirectPGv3(ctx, work[:0], binOIDs, binFmt, fArgs, flushReuse)
				if werr != nil || !h {
					t.Fatalf("filtered alloc run: h=%v err=%v", h, werr)
				}
			})

			// Generation invalidation after UPDATE / INSERT / DELETE.
			if _, err := sess.Exec(ctx, `UPDATE orders_wd SET price = 777.25 WHERE id = 20`); err != nil {
				t.Fatal(err)
			}
			if _, err := sess.Exec(ctx, `DELETE FROM orders_wd WHERE id = 21`); err != nil {
				t.Fatal(err)
			}
			if _, err := sess.Exec(ctx, `INSERT INTO orders_wd (id, status, amount, price, note) VALUES (2401, 1, 90000, 12.5, 'new')`); err != nil {
				t.Fatal(err)
			}
			want, wantRows := encodeQueryAnyRef(t, sess, `SELECT id, status, amount, price FROM orders_wd WHERE status = $1 AND amount >= $2`, binOIDs, binFmt, fArgs...)
			var got []byte
			work, gotRows, h, err := pFilt.WriteDirectPGv3(ctx, work[:0], binOIDs, binFmt, fArgs, func(b []byte) error {
				got = append(got, b...)
				return nil
			})
			got = append(got, work...)
			if err != nil || !h || gotRows != wantRows || !bytes.Equal(got, want) {
				t.Fatalf("post-mutation mismatch: h=%v rows=%d want=%d err=%v", h, gotRows, wantRows, err)
			}

			// NaN fail-closed parity: float WHERE returns handled=false when NaN param or column is present.
			pNaN, err := sess.Prepare(ctx, `SELECT id, status, amount, price FROM orders_wd WHERE price > $1`)
			if err != nil {
				t.Fatal(err)
			}
			defer pNaN.Close()
			if _, _, h, err := pNaN.WriteDirectPGv3(ctx, work[:0], binOIDs, binFmt, []any{math.NaN()}, nil); err != nil || h {
				t.Fatalf("expected fail-closed handled=false on NaN param, got h=%v err=%v", h, err)
			}
			if _, err := sess.Exec(ctx, `INSERT INTO orders_wd (id, status, amount, price, note) VALUES (2402, 1, 50000, $1, 'nan')`, math.NaN()); err == nil {
				if _, _, h, err := pNaN.WriteDirectPGv3(ctx, work[:0], binOIDs, binFmt, []any{float64(10.0)}, nil); err != nil || h {
					t.Fatalf("expected fail-closed handled=false on NaN column, got h=%v err=%v", h, err)
				}
			}
		})
	}
}

func BenchmarkDurableWriteDirectPGv3Binary(b *testing.B) {
	ctx := context.Background()
	db, sess := setupWireDirectTextOrdersDB(b, 50_000, false)
	defer db.Close()
	defer sess.Close()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}
	fmts := []int16{1}

	qFull := `SELECT id, status, amount, price FROM orders_wd LIMIT 10000`
	pFull, err := sess.Prepare(ctx, qFull)
	if err != nil {
		b.Fatal(err)
	}
	defer pFull.Close()

	qFilt := `SELECT id, status, amount, price FROM orders_wd WHERE status = $1 AND amount >= $2`
	pFilt, err := sess.Prepare(ctx, qFilt)
	if err != nil {
		b.Fatal(err)
	}
	defer pFilt.Close()
	fArgs := []any{int64(1), int64(25000)}

	work := make([]byte, 0, 65536)
	sink := make([]byte, 0, 65536)
	flush := func(chunk []byte) error {
		sink = append(sink[:0], chunk...)
		return nil
	}

	b.Run("Full10kLimit/CompileWireBinary", func(b *testing.B) {
		if _, _, h, err := pFull.WriteDirectPGv3(ctx, work[:0], oids, fmts, nil, flush); err != nil || !h {
			b.Fatalf("warmup: h=%v err=%v", h, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var h bool
			var werr error
			work, _, h, werr = pFull.WriteDirectPGv3(ctx, work[:0], oids, fmts, nil, flush)
			if werr != nil || !h {
				b.Fatalf("exec: h=%v err=%v", h, werr)
			}
		}
	})
	b.Run("Full10kLimit/QueryScan", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = encodeQueryAnyRef(b, sess, qFull, oids, fmts)
		}
	})
	b.Run("Filtered50k/SinkFilterAndWireBinary", func(b *testing.B) {
		if _, _, h, err := pFilt.WriteDirectPGv3(ctx, work[:0], oids, fmts, fArgs, flush); err != nil || !h {
			b.Fatalf("warmup: h=%v err=%v", h, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var h bool
			var werr error
			work, _, h, werr = pFilt.WriteDirectPGv3(ctx, work[:0], oids, fmts, fArgs, flush)
			if werr != nil || !h {
				b.Fatalf("exec: h=%v err=%v", h, werr)
			}
		}
	})
	b.Run("Filtered50k/QueryScan", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = encodeQueryAnyRef(b, sess, qFilt, oids, fmts, fArgs...)
		}
	})
}

func BenchmarkDurableWriteDirectPGv3TextInt8(b *testing.B) {
	ctx := context.Background()
	db, sess := setupWireDirectTextOrdersDB(b, 50_000, false)
	defer db.Close()
	defer sess.Close()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	fmts := []int16{0}

	q := `SELECT id, status, amount FROM orders_wd LIMIT 10000`
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()

	work := make([]byte, 0, 65536)
	sink := make([]byte, 0, 65536)
	flush := func(chunk []byte) error {
		sink = append(sink[:0], chunk...)
		return nil
	}

	b.Run("Full10kLimit/AllInt8TextFastPath", func(b *testing.B) {
		if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], oids, fmts, nil, flush); err != nil || !h {
			b.Fatalf("warmup: h=%v err=%v", h, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var h bool
			var werr error
			work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], oids, fmts, nil, flush)
			if werr != nil || !h {
				b.Fatalf("exec: h=%v err=%v", h, werr)
			}
		}
	})
	b.Run("Full10kLimit/QueryScan", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = encodeQueryAnyRef(b, sess, q, oids, fmts)
		}
	})
}

func setupColumnarJITItemsDB(tb testing.TB, rows int, nullable bool) (*Database, *Session) {
	tb.Helper()
	return setupColumnarJITItemsDBOpt(tb, rows, nullable, false)
}

func setupColumnarJITItemsDBOpt(tb testing.TB, rows int, nullable, withRowRef bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "jit_items.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("session: %v", err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		qty BIGINT,
		bonus BIGINT,
		price DOUBLE PRECISION,
		cost DOUBLE PRECISION
	) USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create: %v", err)
	}
	if withRowRef {
		if _, err := sess.Exec(ctx, `CREATE TABLE items_ref (
			id BIGINT PRIMARY KEY,
			qty BIGINT,
			bonus BIGINT,
			price DOUBLE PRECISION,
			cost DOUBLE PRECISION
		)`); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("create ref: %v", err)
		}
	}
	const chunk = 64
	var buf bytes.Buffer
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		buf.Reset()
		buf.WriteString(`INSERT INTO items (id, qty, bonus, price, cost) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				buf.WriteByte(',')
			}
			qty := fmt.Sprintf("%d", (id%25)+1)
			bonus := fmt.Sprintf("%d", (id%11)-5)
			price := fmt.Sprintf("%.2f", float64((id%50)+10)*1.5)
			cost := fmt.Sprintf("%.2f", float64((id%30)+5)*0.75)
			if nullable && id%7 == 0 {
				qty = "NULL"
			}
			if nullable && id%9 == 0 {
				bonus = "NULL"
			}
			if nullable && id%5 == 0 {
				price = "NULL"
			}
			if nullable && id%13 == 0 {
				cost = "NULL"
			}
			fmt.Fprintf(&buf, "(%d, %s, %s, %s, %s)", id, qty, bonus, price, cost)
		}
		ins := buf.String()
		if _, err := sess.Exec(ctx, ins); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert %d..%d: %v", start, end, err)
		}
		if withRowRef {
			refIns := strings.Replace(ins, "INTO items ", "INTO items_ref ", 1)
			if _, err := sess.Exec(ctx, refIns); err != nil {
				_ = sess.Close()
				_ = db.Close()
				tb.Fatalf("insert ref %d..%d: %v", start, end, err)
			}
		}
	}
	return db, sess
}

func runDirectParityCase(t *testing.T, sess *Session, sql string, oids []int32, fmts []int16, args []any, stream bool) *Prepared {
	t.Helper()
	ctx := context.Background()
	p, err := sess.Prepare(ctx, sql)
	if err != nil {
		t.Fatalf("Prepare(%s): %v", sql, err)
	}
	// Reference query runs against the identical row-store items_ref table when
	// present so dual-DOUBLE PRECISION scalar expressions are not affected by
	// vibedb's pre-existing columnar statementScalar cell-aliasing bug.
	refSQL := strings.ReplaceAll(sql, "FROM items", "FROM items_ref")
	want, wantRows := encodeQueryAnyRef(t, sess, refSQL, oids, fmts, args...)
	var got, work []byte
	var flush func([]byte) error
	if stream {
		flush = func(b []byte) error {
			got = append(got, b...)
			return nil
		}
	}
	work, gotRows, handled, err := p.WriteDirectPGv3(ctx, work[:0], oids, fmts, args, flush)
	if err != nil || !handled || gotRows != wantRows {
		p.Close()
		t.Fatalf("WriteDirectPGv3(%s): handled=%v rows=%d want=%d err=%v", sql, handled, gotRows, wantRows, err)
	}
	got = append(got, work...)
	if !bytes.Equal(got, want) {
		p.Close()
		t.Fatalf("byte mismatch for %s:\n got=%x\nwant=%x", sql, got[:min(len(got), 128)], want[:min(len(want), 128)])
	}
	return p
}

func TestDurableColumnarArithmeticWhereParityAndSafety(t *testing.T) {
	ctx := context.Background()
	baseOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8}
	binFmt := []int16{1}
	txtFmt := []int16{0}
	wantNative := exprjit.NativeJITSupported() && (runtime.GOARCH == "arm64" || runtime.GOARCH == "amd64")

	for _, nullable := range []bool{false, true} {
		name := "nonnull"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			db, sess := setupColumnarJITItemsDBOpt(t, 600, nullable, true)
			defer db.Close()
			defer sess.Close()

			cases := []struct {
				name string
				sql  string
				fmts []int16
				args []any
			}{
				{"PriceMulQtyGtLit", `SELECT id, qty, bonus, price, cost FROM items WHERE price * qty > 1000`, binFmt, nil},
				{"QtyAddBonusGeParam", `SELECT id, qty, bonus, price, cost FROM items WHERE qty + bonus >= $1`, binFmt, []any{int64(15)}},
				{"MarginMulQtyGtFloat", `SELECT id, qty, bonus, price, cost FROM items WHERE (price - cost) * qty > 500.0`, binFmt, nil},
				{"MarginMulQtyNot", `SELECT id, qty, bonus, price, cost FROM items WHERE NOT ((price - cost) * qty > 500.0)`, binFmt, nil},
				{"IntSubMulParam", `SELECT id, qty, bonus, price, cost FROM items WHERE (qty - bonus) * 3 >= $1`, binFmt, []any{int64(40)}},
				{"IntNegLtParam", `SELECT id, qty, bonus, price, cost FROM items WHERE -qty < $1`, binFmt, []any{int64(-10)}},
				{"IntDivConst", `SELECT id, qty, bonus, price, cost FROM items WHERE qty / 4 > 3`, binFmt, nil},
				{"FloatDivConst", `SELECT id, qty, bonus, price, cost FROM items WHERE price / 2.0 > 35.0`, binFmt, nil},
				{"MixedIntColFloatLit", `SELECT id, qty, bonus, price, cost FROM items WHERE qty > 10.5`, binFmt, nil},
				{"CombinedArithParamsTxt", `SELECT id, qty, bonus, price, cost FROM items WHERE price * qty > $1 AND qty + bonus >= $2`, txtFmt, []any{float64(400.0), int64(10)}},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					p := runDirectParityCase(t, sess, tc.sql, baseOIDs, tc.fmts, tc.args, false)
					defer p.Close()
					if wantNative {
						sc := p.statement.directColumnarScan()
						if sc == nil || !durableProgIsNative(&sc.whereProg) {
							t.Fatalf("expected native whereProg for %s", tc.name)
						}
					}
				})
			}

			// Warm 0 allocs/op on arithmetic WHERE.
			pWarm, err := sess.Prepare(ctx, `SELECT id, qty, bonus, price, cost FROM items WHERE (price - cost) * qty > $1 AND qty + bonus >= $2`)
			if err != nil {
				t.Fatal(err)
			}
			defer pWarm.Close()
			wArgs := []any{float64(300.0), int64(10)}
			work := make([]byte, 0, 65536)
			if _, _, h, err := pWarm.WriteDirectPGv3(ctx, work[:0], baseOIDs, binFmt, wArgs, nil); err != nil || !h {
				t.Fatalf("warmup arith WHERE: h=%v err=%v", h, err)
			}
			assertZeroAllocs(t, "arith WHERE WriteDirectPGv3", 50, func() {
				var h bool
				var werr error
				work, _, h, werr = pWarm.WriteDirectPGv3(ctx, work[:0], baseOIDs, binFmt, wArgs, nil)
				if werr != nil || !h {
					t.Fatalf("arith WHERE alloc run: h=%v err=%v", h, werr)
				}
			})

			// Division by zero must fail closed and preserve SQL error 22012.
			for _, qDiv := range []struct {
				sql  string
				args []any
			}{
				{`SELECT id, qty, bonus, price, cost FROM items WHERE qty / 0 > 1`, nil},
				{`SELECT id, qty, bonus, price, cost FROM items WHERE price / 0.0 > 1`, nil},
				{`SELECT id, qty, bonus, price, cost FROM items WHERE qty / $1 > 1`, []any{int64(0)}},
			} {
				pDiv, err := sess.Prepare(ctx, qDiv.sql)
				if err != nil {
					t.Fatalf("Prepare(%s): %v", qDiv.sql, err)
				}
				if _, _, h, err := pDiv.WriteDirectPGv3(ctx, work[:0], baseOIDs, binFmt, qDiv.args, nil); err != nil || h {
					pDiv.Close()
					t.Fatalf("expected handled=false for %s, got h=%v err=%v", qDiv.sql, h, err)
				}
				pDiv.Close()
				if _, qErr := sess.Query(ctx, qDiv.sql, qDiv.args...); qErr == nil || !strings.Contains(qErr.Error(), "division by zero") {
					t.Fatalf("Query(%s) err = %v, want division by zero", qDiv.sql, qErr)
				}
			}

			// NaN / Inf params fail closed.
			pF, err := sess.Prepare(ctx, `SELECT id, qty, bonus, price, cost FROM items WHERE price * qty > $1`)
			if err != nil {
				t.Fatal(err)
			}
			defer pF.Close()
			for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
				if _, _, h, err := pF.WriteDirectPGv3(ctx, work[:0], baseOIDs, binFmt, []any{bad}, nil); err != nil || h {
					t.Fatalf("expected handled=false for bad float param %v, got h=%v err=%v", bad, h, err)
				}
			}

			// Overflow fallback for int64 arithmetic WHERE.
			if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO items (id, qty, bonus, price, cost) VALUES (9999, %d, %d, 10.0, 5.0)`, int64(math.MaxInt64/2+10), int64(math.MaxInt64/2+10))); err != nil {
				t.Fatal(err)
			}
			pOv, err := sess.Prepare(ctx, `SELECT id, qty, bonus, price, cost FROM items WHERE qty + bonus >= $1`)
			if err != nil {
				t.Fatal(err)
			}
			defer pOv.Close()
			if _, _, h, err := pOv.WriteDirectPGv3(ctx, work[:0], baseOIDs, binFmt, []any{int64(1)}, nil); err != nil || h {
				t.Fatalf("expected handled=false on int64 overflow in WHERE, got h=%v err=%v", h, err)
			}
		})
	}
}

func TestDurableColumnarProjectJITParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	binFmt := []int16{1}
	txtFmt := []int16{0}
	wantNative := exprjit.NativeJITSupported() && (runtime.GOARCH == "arm64" || runtime.GOARCH == "amd64")

	for _, nullable := range []bool{false, true} {
		name := "nonnull"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			db, sess := setupColumnarJITItemsDBOpt(t, 500, nullable, true)
			defer db.Close()
			defer sess.Close()

			cases := []struct {
				name   string
				sql    string
				oids   []int32
				fmts   []int16
				args   []any
				stream bool
			}{
				{"I64Bin", `SELECT id, qty + bonus, (qty - bonus) * 3 FROM items`, []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, binFmt, nil, true},
				{"I64Txt", `SELECT id, qty + bonus, (qty - bonus) * 3 FROM items`, []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, txtFmt, nil, false},
				{"F64Bin", `SELECT id, price * qty, (price - cost) * qty FROM items`, []int32{pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8}, binFmt, nil, true},
				{"F64Txt", `SELECT id, price * qty, (price - cost) * qty FROM items`, []int32{pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8}, txtFmt, nil, false},
				{"MixedWithArithWhere", `SELECT id, price * qty, qty + bonus FROM items WHERE (price - cost) * qty > $1`, []int32{pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDInt8}, binFmt, []any{float64(250.0)}, true},
				{"DivConstAndNeg", `SELECT id, qty / 3, -bonus FROM items`, []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, binFmt, nil, false},
				{"FloatDivLimit", `SELECT id, price / 2.0 FROM items LIMIT 50`, []int32{pgDirectOIDInt8, pgDirectOIDFloat8}, binFmt, nil, false},
				{"OnlyComputed", `SELECT price * qty FROM items`, []int32{pgDirectOIDFloat8}, binFmt, nil, false},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					p := runDirectParityCase(t, sess, tc.sql, tc.oids, tc.fmts, tc.args, tc.stream)
					defer p.Close()
					if wantNative {
						sc := p.statement.directColumnarScan()
						if sc == nil || len(sc.projs) == 0 {
							t.Fatalf("expected SinkProject plan for %s", tc.name)
						}
						for j := range sc.projs {
							if !durableProgIsNative(&sc.projs[j].prog) {
								t.Fatalf("expected native proj[%d] for %s", j, tc.name)
							}
						}
					}
				})
			}

			// Warm 0 allocs/op on SinkProjectI64 and SinkProjectF64 streaming binary output.
			work := make([]byte, 0, 65536)
			sink := make([]byte, 0, 128*1024)
			flushReuse := func(b []byte) error {
				sink = append(sink[:0], b...)
				return nil
			}
			for _, zc := range []struct {
				name string
				sql  string
				oids []int32
			}{
				{"SinkProjectI64", `SELECT id, qty + bonus, (qty - bonus) * 3 FROM items`, []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
				{"SinkProjectF64", `SELECT id, price * qty, (price - cost) * qty FROM items`, []int32{pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8}},
			} {
				p, err := sess.Prepare(ctx, zc.sql)
				if err != nil {
					t.Fatal(err)
				}
				if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], zc.oids, binFmt, nil, flushReuse); err != nil || !h {
					p.Close()
					t.Fatalf("warmup %s: h=%v err=%v", zc.name, h, err)
				}
				assertZeroAllocs(t, zc.name+" WriteDirectPGv3", 50, func() {
					var h bool
					var werr error
					work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], zc.oids, binFmt, nil, flushReuse)
					if werr != nil || !h {
						t.Fatalf("%s alloc run: h=%v err=%v", zc.name, h, werr)
					}
				})
				p.Close()
			}

			// Overflow and division-by-zero fallback.
			if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO items (id, qty, bonus, price, cost) VALUES (9998, %d, %d, 10.0, 5.0)`, int64(math.MaxInt64/2+10), int64(math.MaxInt64/2+10))); err != nil {
				t.Fatal(err)
			}
			for _, qBad := range []struct {
				sql  string
				oids []int32
			}{
				{`SELECT id, qty + bonus FROM items`, []int32{pgDirectOIDInt8, pgDirectOIDInt8}},
				{`SELECT id, qty / 0 FROM items`, []int32{pgDirectOIDInt8, pgDirectOIDInt8}},
				{`SELECT id, price / 0.0 FROM items`, []int32{pgDirectOIDInt8, pgDirectOIDFloat8}},
			} {
				pBad, err := sess.Prepare(ctx, qBad.sql)
				if err != nil {
					t.Fatal(err)
				}
				if _, _, h, err := pBad.WriteDirectPGv3(ctx, work[:0], qBad.oids, binFmt, nil, nil); err != nil || h {
					pBad.Close()
					t.Fatalf("expected handled=false for %s, got h=%v err=%v", qBad.sql, h, err)
				}
				pBad.Close()
			}
		})
	}
}

func TestDurableColumnarDirectMultiAggParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	binFmt := []int16{1}
	txtFmt := []int16{0}
	wantNative := exprjit.NativeJITSupported() && (runtime.GOARCH == "arm64" || runtime.GOARCH == "amd64")

	for _, nullable := range []bool{false, true} {
		name := "nonnull"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			db, sess := setupColumnarJITItemsDBOpt(t, 500, nullable, true)
			defer db.Close()
			defer sess.Close()

			aggSQL := `SELECT COUNT(*), SUM(qty), SUM(price * qty), AVG(bonus), MIN(qty), MAX(qty) FROM items`
			aggOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8, pgDirectOIDInt8, pgDirectOIDInt8}
			aggFiltSQL := `SELECT COUNT(*), COUNT(qty), COUNT(price), SUM(price), AVG(price), MIN(price), MAX(price) FROM items WHERE (price - cost) * qty > $1`
			aggFiltOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8, pgDirectOIDFloat8, pgDirectOIDFloat8}
			aggCompSQL := `SELECT SUM(qty + bonus), SUM((price - cost) * qty), AVG(price - cost) FROM items WHERE qty > $1`
			aggCompOIDs := []int32{pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8}

			cases := []struct {
				name string
				sql  string
				oids []int32
				fmts []int16
				args []any
			}{
				{"AllAggsBin", aggSQL, aggOIDs, binFmt, nil},
				{"AllAggsTxt", aggSQL, aggOIDs, txtFmt, nil},
				{"FilteredFloatAggsBin", aggFiltSQL, aggFiltOIDs, binFmt, []any{float64(300.0)}},
				{"FilteredFloatAggsTxt", aggFiltSQL, aggFiltOIDs, txtFmt, []any{float64(300.0)}},
				{"ZeroMatchFilterBin", aggFiltSQL, aggFiltOIDs, binFmt, []any{float64(1e9)}},
				{"ComputedAggsBin", aggCompSQL, aggCompOIDs, binFmt, []any{int64(5)}},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					p := runDirectParityCase(t, sess, tc.sql, tc.oids, tc.fmts, tc.args, false)
					defer p.Close()
					if wantNative {
						sc := p.statement.directColumnarScan()
						if sc == nil || sc.multiAgg == nil || !durableProgIsNative(&sc.multiAgg.prog) {
							t.Fatalf("expected native SinkMultiAgg for %s", tc.name)
						}
					}
				})
			}

			// Warm 0 allocs/op on SinkMultiAgg.
			pAgg, err := sess.Prepare(ctx, aggSQL)
			if err != nil {
				t.Fatal(err)
			}
			defer pAgg.Close()
			work := make([]byte, 0, 256)
			if _, _, h, err := pAgg.WriteDirectPGv3(ctx, work[:0], aggOIDs, binFmt, nil, nil); err != nil || !h {
				t.Fatalf("warmup multiAgg: h=%v err=%v", h, err)
			}
			assertZeroAllocs(t, "SinkMultiAgg WriteDirectPGv3", 100, func() {
				var h bool
				var werr error
				work, _, h, werr = pAgg.WriteDirectPGv3(ctx, work[:0], aggOIDs, binFmt, nil, nil)
				if werr != nil || !h {
					t.Fatalf("multiAgg alloc run: h=%v err=%v", h, werr)
				}
			})

			// LIMIT 0 returns 0 rows.
			pLim0, err := sess.Prepare(ctx, `SELECT COUNT(*), SUM(qty) FROM items LIMIT 0`)
			if err != nil {
				t.Fatal(err)
			}
			if _, rows, h, err := pLim0.WriteDirectPGv3(ctx, work[:0], []int32{pgDirectOIDInt8, pgDirectOIDInt8}, binFmt, nil, nil); err != nil || !h || rows != 0 {
				pLim0.Close()
				t.Fatalf("LIMIT 0 agg: rows=%d h=%v err=%v", rows, h, err)
			}
			pLim0.Close()

			// Overflow fallback for int64 SUM and float64 SUM.
			if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO items (id, qty, bonus, price, cost) VALUES (9991, %d, 1, 1e308, 0.0), (9992, %d, 1, 1e308, 0.0)`, int64(math.MaxInt64/2+10), int64(math.MaxInt64/2+10))); err != nil {
				t.Fatal(err)
			}
			pSumOvI, err := sess.Prepare(ctx, `SELECT SUM(qty) FROM items`)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, h, err := pSumOvI.WriteDirectPGv3(ctx, work[:0], []int32{pgDirectOIDInt8}, binFmt, nil, nil); err != nil || h {
				pSumOvI.Close()
				t.Fatalf("expected handled=false on int64 SUM overflow, got h=%v err=%v", h, err)
			}
			pSumOvI.Close()

			pSumOvF, err := sess.Prepare(ctx, `SELECT SUM(price) FROM items`)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, h, err := pSumOvF.WriteDirectPGv3(ctx, work[:0], []int32{pgDirectOIDFloat8}, binFmt, nil, nil); err != nil || h {
				pSumOvF.Close()
				t.Fatalf("expected handled=false on float64 SUM Inf overflow, got h=%v err=%v", h, err)
			}
			pSumOvF.Close()
		})
	}

	// Empty table parity: COUNT(*) = 0, SUM/AVG/MIN/MAX = NULL.
	t.Run("empty", func(t *testing.T) {
		db, sess := setupColumnarJITItemsDBOpt(t, 0, false, true)
		defer db.Close()
		defer sess.Close()
		aggSQL := `SELECT COUNT(*), COUNT(qty), SUM(qty), SUM(price * qty), AVG(bonus), MIN(qty), MAX(price) FROM items`
		aggOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8, pgDirectOIDInt8, pgDirectOIDFloat8}
		p := runDirectParityCase(t, sess, aggSQL, aggOIDs, binFmt, nil, false)
		p.Close()
		p = runDirectParityCase(t, sess, aggSQL, aggOIDs, txtFmt, nil, false)
		p.Close()
	})
}

func BenchmarkDurableColumnarArithmeticWhere(b *testing.B) {
	ctx := context.Background()
	db, sess := setupColumnarJITItemsDB(b, 50_000, false)
	defer db.Close()
	defer sess.Close()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8}
	fmts := []int16{1}
	q := `SELECT id, qty, bonus, price, cost FROM items WHERE (price - cost) * qty > $1 AND qty + bonus >= $2`
	args := []any{float64(300.0), int64(10)}
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	work := make([]byte, 0, 65536)
	sink := make([]byte, 0, 65536)
	flush := func(chunk []byte) error {
		sink = append(sink[:0], chunk...)
		return nil
	}
	b.Run("WriteDirectPGv3JIT", func(b *testing.B) {
		if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], oids, fmts, args, flush); err != nil || !h {
			b.Fatalf("warmup: h=%v err=%v", h, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var h bool
			var werr error
			work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], oids, fmts, args, flush)
			if werr != nil || !h {
				b.Fatalf("exec: h=%v err=%v", h, werr)
			}
		}
	})
	b.Run("QueryScan", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = encodeQueryAnyRef(b, sess, q, oids, fmts, args...)
		}
	})
}

func BenchmarkDurableColumnarProjectJIT(b *testing.B) {
	ctx := context.Background()
	db, sess := setupColumnarJITItemsDB(b, 50_000, false)
	defer db.Close()
	defer sess.Close()
	fmts := []int16{1}
	work := make([]byte, 0, 65536)
	sink := make([]byte, 0, 65536)
	flush := func(chunk []byte) error {
		sink = append(sink[:0], chunk...)
		return nil
	}
	cases := []struct {
		name string
		sql  string
		oids []int32
	}{
		{"I64_10kLimit", `SELECT id, qty + bonus, (qty - bonus) * 3 FROM items LIMIT 10000`, []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}},
		{"F64_10kLimit", `SELECT id, price * qty, (price - cost) * qty FROM items LIMIT 10000`, []int32{pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8}},
	}
	for _, tc := range cases {
		p, err := sess.Prepare(ctx, tc.sql)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/WriteDirectPGv3JIT", func(b *testing.B) {
			if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], tc.oids, fmts, nil, flush); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], tc.oids, fmts, nil, flush)
				if werr != nil || !h {
					b.Fatalf("exec: h=%v err=%v", h, werr)
				}
			}
		})
		b.Run(tc.name+"/QueryScan", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, _ = encodeQueryAnyRef(b, sess, tc.sql, tc.oids, fmts)
			}
		})
		p.Close()
	}
}

func BenchmarkDurableColumnarDirectMultiAgg(b *testing.B) {
	ctx := context.Background()
	db, sess := setupColumnarJITItemsDB(b, 50_000, false)
	defer db.Close()
	defer sess.Close()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8, pgDirectOIDInt8, pgDirectOIDInt8}
	fmts := []int16{1}
	q := `SELECT COUNT(*), SUM(qty), SUM(price * qty), AVG(bonus), MIN(qty), MAX(qty) FROM items WHERE (price - cost) * qty > $1`
	args := []any{float64(300.0)}
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	work := make([]byte, 0, 256)
	b.Run("WriteDirectPGv3JIT", func(b *testing.B) {
		if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], oids, fmts, args, nil); err != nil || !h {
			b.Fatalf("warmup: h=%v err=%v", h, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var h bool
			var werr error
			work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], oids, fmts, args, nil)
			if werr != nil || !h {
				b.Fatalf("exec: h=%v err=%v", h, werr)
			}
		}
	})
	b.Run("QueryScan", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = encodeQueryAnyRef(b, sess, q, oids, fmts, args...)
		}
	})
}

func setupColumnarWave9BOrdersDB(tb testing.TB, rows int, nullable, withRowRef bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "w9b_orders.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("session: %v", err)
	}
	ddl := `CREATE TABLE orders9b (
		id BIGINT PRIMARY KEY,
		region BIGINT,
		bucket BIGINT,
		qty BIGINT,
		price DOUBLE PRECISION,
		status TEXT,
		note TEXT
	)`
	if _, err := sess.Exec(ctx, ddl+` USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create: %v", err)
	}
	if withRowRef {
		if _, err := sess.Exec(ctx, strings.Replace(ddl, "orders9b", "orders9b_ref", 1)); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("create ref: %v", err)
		}
	}
	statuses := []string{"paid", "pending", "cancelled", "shipped_express_intl", "refunded"}
	notes := []string{"ok", "priority_fast_track", "alpha_inline", "beta_long_description_value", "gamma"}
	const chunk = 64
	var buf bytes.Buffer
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		buf.Reset()
		buf.WriteString(`INSERT INTO orders9b (id, region, bucket, qty, price, status, note) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				buf.WriteByte(',')
			}
			reg := fmt.Sprintf("%d", id%8)
			bkt := fmt.Sprintf("%d", (id%12)-4)
			qty := fmt.Sprintf("%d", (id%20)+1)
			price := fmt.Sprintf("%.2f", float64((id*37)%500+10)*0.5)
			st := fmt.Sprintf("'%s'", statuses[id%len(statuses)])
			nt := fmt.Sprintf("'%s'", notes[id%len(notes)])
			if nullable && id%7 == 0 {
				qty = "NULL"
			}
			if nullable && id%11 == 0 {
				price = "NULL"
			}
			if nullable && id%9 == 0 {
				st = "NULL"
			}
			if nullable && id%13 == 0 {
				nt = "NULL"
			}
			fmt.Fprintf(&buf, "(%d, %s, %s, %s, %s, %s, %s)", id, reg, bkt, qty, price, st, nt)
		}
		ins := buf.String()
		if _, err := sess.Exec(ctx, ins); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert %d..%d: %v", start, end, err)
		}
		if withRowRef {
			refIns := strings.Replace(ins, "INTO orders9b ", "INTO orders9b_ref ", 1)
			if _, err := sess.Exec(ctx, refIns); err != nil {
				_ = sess.Close()
				_ = db.Close()
				tb.Fatalf("insert ref %d..%d: %v", start, end, err)
			}
		}
	}
	return db, sess
}

func runWave9BParityCase(t *testing.T, sess *Session, sql string, oids []int32, fmts []int16, args []any, orderSensitive bool) *Prepared {
	t.Helper()
	ctx := context.Background()
	p, err := sess.Prepare(ctx, sql)
	if err != nil {
		t.Fatalf("Prepare(%s): %v", sql, err)
	}
	refSQL := strings.ReplaceAll(sql, "FROM orders9b", "FROM orders9b_ref")
	want, wantRows := encodeQueryAnyRef(t, sess, refSQL, oids, fmts, args...)
	var work []byte
	work, gotRows, handled, err := p.WriteDirectPGv3(ctx, work[:0], oids, fmts, args, nil)
	if err != nil || !handled || gotRows != wantRows {
		p.Close()
		t.Fatalf("WriteDirectPGv3(%s): handled=%v rows=%d want=%d err=%v", sql, handled, gotRows, wantRows, err)
	}
	if orderSensitive {
		if !bytes.Equal(work, want) {
			p.Close()
			t.Fatalf("byte mismatch for %s:\n got=%x\nwant=%x", sql, work[:min(len(work), 128)], want[:min(len(want), 128)])
		}
		return p
	}
	gotSet := parsePGv3DataRowSet(t, work)
	wantSet := parsePGv3DataRowSet(t, want)
	gm := make(map[string]int, len(gotSet))
	for _, r := range gotSet {
		gm[r]++
	}
	wm := make(map[string]int, len(wantSet))
	for _, r := range wantSet {
		wm[r]++
	}
	if len(gm) != len(wm) {
		p.Close()
		t.Fatalf("row set len mismatch for %s: got=%d want=%d", sql, len(gm), len(wm))
	}
	for k, wv := range wm {
		if gm[k] != wv {
			p.Close()
			t.Fatalf("row mismatch for %s: %q got=%d want=%d", sql, k, gm[k], wv)
		}
	}
	return p
}

func TestDurableColumnarStrViewArithWhereParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	binFmt := []int16{1}
	txtFmt := []int16{0}
	projOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDText}
	aggOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}
	paidStr := "paid"

	for _, nullable := range []bool{false, true} {
		name := "nonnull"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			db, sess := setupColumnarWave9BOrdersDB(t, 400, nullable, true)
			defer db.Close()
			defer sess.Close()

			cases := []struct {
				sql  string
				oids []int32
				fmts []int16
				args []any
			}{
				{`SELECT id, qty, price, status FROM orders9b WHERE status = 'paid' AND price * qty > 500`, projOIDs, txtFmt, nil},
				{`SELECT id, qty, price, status FROM orders9b WHERE status = 'shipped_express_intl' AND qty >= 5`, projOIDs, txtFmt, nil},
				{`SELECT id, qty, price, status FROM orders9b WHERE status != 'paid' AND note LIKE 'priority%'`, projOIDs, txtFmt, nil},
				{`SELECT id, qty, price, status FROM orders9b WHERE status >= 'pending' AND status < 'shipped_express_intl'`, projOIDs, txtFmt, nil},
				{`SELECT id, qty, price, status FROM orders9b WHERE status <= 'paid' OR status > 'refunded'`, projOIDs, txtFmt, nil},
				{`SELECT id, qty, price, status FROM orders9b WHERE status LIKE 'sh%' AND note NOT LIKE 'beta%'`, projOIDs, txtFmt, nil},
				{`SELECT id, qty, price, status FROM orders9b WHERE status LIKE '%'`, projOIDs, txtFmt, nil},
				{`SELECT id, qty, price, status FROM orders9b WHERE status LIKE 'paid'`, projOIDs, txtFmt, nil},
				{`SELECT id, qty, price, status FROM orders9b WHERE status = $1 AND price * qty > $2`, projOIDs, txtFmt, []any{"paid", float64(400)}},
				{`SELECT id, qty, price, status FROM orders9b WHERE status = $1 AND note LIKE $2`, projOIDs, txtFmt, []any{[]byte("shipped_express_intl"), "beta%"}},
				{`SELECT id, qty, price, status FROM orders9b WHERE status = $1`, projOIDs, txtFmt, []any{&paidStr}},
				{`SELECT COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status = 'paid' AND price * qty > 300`, aggOIDs, binFmt, nil},
				{`SELECT id, qty + 1, price * qty, status FROM orders9b WHERE status = 'paid' AND qty > 3`, projOIDs, txtFmt, nil},
			}
			for _, tc := range cases {
				p := runWave9BParityCase(t, sess, tc.sql, tc.oids, tc.fmts, tc.args, true)
				p.Close()
			}

			buf := make([]byte, 0, 16384)
			pLit := runWave9BParityCase(t, sess, `SELECT COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status = 'paid' AND price * qty > 300`, aggOIDs, binFmt, nil, true)
			defer pLit.Close()
			if !raceDetectorEnabled() {
				if allocs := testing.AllocsPerRun(50, func() {
					var h bool
					var err error
					buf, _, h, err = pLit.WriteDirectPGv3(ctx, buf[:0], aggOIDs, binFmt, nil, nil)
					if err != nil || !h {
						t.Fatalf("lit alloc: h=%v err=%v", h, err)
					}
				}); allocs != 0 {
					t.Fatalf("StrView16+Arith agg allocs = %.2f, want 0", allocs)
				}
			}

			pParam := runWave9BParityCase(t, sess, `SELECT COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status = $1 AND note LIKE $2`, aggOIDs, binFmt, []any{"paid", "alpha%"}, true)
			defer pParam.Close()
			paramArgs := []any{"paid", "alpha%"}
			if !raceDetectorEnabled() {
				if allocs := testing.AllocsPerRun(50, func() {
					var h bool
					var err error
					buf, _, h, err = pParam.WriteDirectPGv3(ctx, buf[:0], aggOIDs, binFmt, paramArgs, nil)
					if err != nil || !h {
						t.Fatalf("param alloc: h=%v err=%v", h, err)
					}
				}); allocs != 0 {
					t.Fatalf("StrView16 param allocs = %.2f, want 0", allocs)
				}
			}

			fallbacks := []struct {
				sql  string
				args []any
			}{
				{`SELECT id, qty, price, status FROM orders9b WHERE status LIKE '%paid'`, nil},
				{`SELECT id, qty, price, status FROM orders9b WHERE status LIKE 'p%d'`, nil},
				{`SELECT id, qty, price, status FROM orders9b WHERE status LIKE 'p_id'`, nil},
				{`SELECT id, qty, price, status FROM orders9b WHERE status LIKE 'pa\%'`, nil},
				{`SELECT id, qty, price, status FROM orders9b WHERE status = $1`, []any{int64(42)}},
				{`SELECT id, qty, price, status FROM orders9b WHERE status LIKE $1`, []any{"%paid"}},
				{`SELECT id, qty, price, status FROM orders9b WHERE status LIKE $1`, []any{"paid"}},
				{`SELECT id, qty, price, status FROM orders9b WHERE status LIKE 'a%' OR status LIKE 'b%' OR status LIKE 'c%' OR status LIKE 'd%' OR status LIKE 'e%' OR status LIKE 'f%' OR status LIKE 'g%' OR status LIKE 'h%' OR status LIKE 'i%'`, nil},
			}
			for _, fb := range fallbacks {
				p, err := sess.Prepare(ctx, fb.sql)
				if err != nil {
					t.Fatalf("Prepare(%s): %v", fb.sql, err)
				}
				_, _, handled, err := p.WriteDirectPGv3(ctx, buf[:0], projOIDs, txtFmt, fb.args, nil)
				p.Close()
				if err != nil || handled {
					t.Fatalf("fallback %s: want handled=false err=nil, got handled=%v err=%v", fb.sql, handled, err)
				}
			}

			if _, err := sess.Exec(ctx, `UPDATE orders9b SET status = 'shipped_express_intl' WHERE id = 1`); err != nil {
				t.Fatal(err)
			}
			if _, err := sess.Exec(ctx, `UPDATE orders9b_ref SET status = 'shipped_express_intl' WHERE id = 1`); err != nil {
				t.Fatal(err)
			}
			pAfter := runWave9BParityCase(t, sess, `SELECT COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status = 'shipped_express_intl'`, aggOIDs, binFmt, nil, true)
			pAfter.Close()
		})
	}
}

func TestDurableColumnarDirectTopKParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	binFmt := []int16{1}
	txtFmt := []int16{0}
	i8x3 := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	i8f8 := []int32{pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDInt8}
	mixed := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDText}

	db, sess := setupColumnarWave9BOrdersDB(t, 2000, false, true)
	defer db.Close()
	defer sess.Close()

	cases := []struct {
		sql  string
		oids []int32
		fmts []int16
		args []any
	}{
		{`SELECT id, region, qty FROM orders9b ORDER BY id DESC LIMIT 15`, i8x3, binFmt, nil},
		{`SELECT id, region, qty FROM orders9b ORDER BY id ASC LIMIT 15 OFFSET 10`, i8x3, binFmt, nil},
		{`SELECT id, region, qty FROM orders9b ORDER BY id DESC LIMIT 15 OFFSET 5`, i8x3, txtFmt, nil},
		{`SELECT id, region, price, status FROM orders9b WHERE status = 'paid' AND qty > 5 ORDER BY id DESC LIMIT 20 OFFSET 3`, mixed, txtFmt, nil},
		{`SELECT id, price, qty FROM orders9b WHERE id <= 50 ORDER BY price DESC LIMIT 10`, i8f8, binFmt, nil},
		{`SELECT id, price, qty FROM orders9b WHERE id <= 50 ORDER BY price ASC LIMIT 10 OFFSET 2`, i8f8, txtFmt, nil},
		{`SELECT id, region, qty FROM orders9b ORDER BY id DESC LIMIT 0`, i8x3, binFmt, nil},
		{`SELECT id, region, qty FROM orders9b WHERE id < 10 ORDER BY id DESC LIMIT 5 OFFSET 100`, i8x3, binFmt, nil},
		{`SELECT id, qty + 1, price FROM orders9b ORDER BY id DESC LIMIT 12`, []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}, binFmt, nil},
	}
	for _, tc := range cases {
		p := runWave9BParityCase(t, sess, tc.sql, tc.oids, tc.fmts, tc.args, true)
		p.Close()
	}

	pWarm := runWave9BParityCase(t, sess, `SELECT id, region, qty FROM orders9b WHERE status = 'paid' AND qty > 5 ORDER BY id DESC LIMIT 20 OFFSET 3`, i8x3, binFmt, nil, true)
	defer pWarm.Close()
	buf := make([]byte, 0, 8192)
	if !raceDetectorEnabled() {
		if allocs := testing.AllocsPerRun(50, func() {
			var h bool
			var err error
			buf, _, h, err = pWarm.WriteDirectPGv3(ctx, buf[:0], i8x3, binFmt, nil, nil)
			if err != nil || !h {
				t.Fatalf("topk alloc: h=%v err=%v", h, err)
			}
		}); allocs != 0 {
			t.Fatalf("durable TopK warm allocs = %.2f, want 0", allocs)
		}
	}

	dbN, sessN := setupColumnarWave9BOrdersDB(t, 300, true, true)
	defer dbN.Close()
	defer sessN.Close()
	pNullProj := runWave9BParityCase(t, sessN, `SELECT id, region, price, status FROM orders9b ORDER BY id DESC LIMIT 25`, mixed, txtFmt, nil, true)
	pNullProj.Close()

	// Nullable primary ORDER BY is handled natively via DynamicTopKExecutor NullsFirst/NullsLast.
	pNullOrd := runWave9BParityCase(t, sessN, `SELECT id, region, qty FROM orders9b ORDER BY qty DESC, id ASC LIMIT 10`, i8x3, binFmt, nil, true)
	pNullOrd.Close()

	// Multi-morsel (> 16384 rows) StrView16 + TopK parity to verify no morsel offset bug.
	dbBig, sessBig := setupColumnarWave9BOrdersDB(t, 20_000, false, true)
	defer dbBig.Close()
	defer sessBig.Close()
	pBig := runWave9BParityCase(t, sessBig, `SELECT id, region, qty FROM orders9b WHERE status = 'shipped_express_intl' AND id > 17000 ORDER BY id ASC LIMIT 15`, i8x3, binFmt, nil, true)
	pBig.Close()
}

func TestDurableColumnarDirectGroupByParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	binFmt := []int16{1}
	txtFmt := []int16{0}
	db, sess := setupColumnarWave9BOrdersDB(t, 1200, true, true)
	defer db.Close()
	defer sess.Close()

	cases := []struct {
		name           string
		sql            string
		oids           []int32
		fmts           []int16
		args           []any
		orderSensitive bool
	}{
		{
			name:           "1Col_Dense_MixedAgg",
			sql:            `SELECT region, COUNT(*), COUNT(qty), SUM(qty), AVG(qty), MIN(qty), MAX(qty) FROM orders9b GROUP BY region ORDER BY region ASC`,
			oids:           []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDInt8, pgDirectOIDInt8},
			fmts:           binFmt,
			orderSensitive: true,
		},
		{
			name:           "1Col_Dense_Text_ComputedAgg",
			sql:            `SELECT region, COUNT(*), SUM(price * qty) FROM orders9b WHERE status = 'paid' GROUP BY region ORDER BY region DESC`,
			oids:           []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8},
			fmts:           txtFmt,
			orderSensitive: true,
		},
		{
			name:           "1Col_Hash_NegKeys_LimitOffset",
			sql:            `SELECT bucket, COUNT(*), SUM(qty) FROM orders9b GROUP BY bucket ORDER BY bucket ASC LIMIT 6 OFFSET 2`,
			oids:           []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8},
			fmts:           binFmt,
			orderSensitive: true,
		},
		{
			name:           "2Col_Hash_StrViewWhere",
			sql:            `SELECT region, bucket, COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status = $1 AND qty > 2 GROUP BY region, bucket ORDER BY region ASC, bucket ASC`,
			oids:           []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8},
			fmts:           binFmt,
			args:           []any{"paid"},
			orderSensitive: true,
		},
		{
			name:           "2Col_Hash_Unordered_Text",
			sql:            `SELECT region, bucket, COUNT(*), MIN(price), MAX(price) FROM orders9b WHERE note LIKE 'priority%' GROUP BY region, bucket`,
			oids:           []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDFloat8},
			fmts:           txtFmt,
			orderSensitive: false,
		},
		{
			name:           "LimitZero",
			sql:            `SELECT region, COUNT(*) FROM orders9b GROUP BY region LIMIT 0`,
			oids:           []int32{pgDirectOIDInt8, pgDirectOIDInt8},
			fmts:           binFmt,
			orderSensitive: true,
		},
		{
			name:           "OffsetPastEnd",
			sql:            `SELECT region, COUNT(*) FROM orders9b GROUP BY region ORDER BY region ASC LIMIT 5 OFFSET 50`,
			oids:           []int32{pgDirectOIDInt8, pgDirectOIDInt8},
			fmts:           binFmt,
			orderSensitive: true,
		},
		{
			name:           "NoAgg_2Col_DistinctKeys",
			sql:            `SELECT region, bucket FROM orders9b GROUP BY region, bucket ORDER BY region ASC, bucket ASC`,
			oids:           []int32{pgDirectOIDInt8, pgDirectOIDInt8},
			fmts:           binFmt,
			orderSensitive: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runWave9BParityCase(t, sess, tc.sql, tc.oids, tc.fmts, tc.args, tc.orderSensitive)
			p.Close()
		})
	}

	buf := make([]byte, 0, 16384)
	allocCases := []struct {
		name string
		sql  string
		oids []int32
		args []any
	}{
		{"Dense1Col", `SELECT region, COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status = 'paid' GROUP BY region ORDER BY region ASC`, []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}, nil},
		{"Hash2Col", `SELECT region, bucket, COUNT(*), SUM(qty) FROM orders9b WHERE status = $1 GROUP BY region, bucket ORDER BY region ASC, bucket ASC`, []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}, []any{"paid"}},
	}
	for _, tc := range allocCases {
		p := runWave9BParityCase(t, sess, tc.sql, tc.oids, binFmt, tc.args, true)
		if !raceDetectorEnabled() {
			if allocs := testing.AllocsPerRun(50, func() {
				var h bool
				var err error
				buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], tc.oids, binFmt, tc.args, nil)
				if err != nil || !h {
					t.Fatalf("%s alloc: h=%v err=%v", tc.name, h, err)
				}
			}); allocs != 0 {
				p.Close()
				t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
			}
		}
		p.Close()
	}

	dbO, err := Open(filepath.Join(t.TempDir(), "gb_fallback.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer dbO.Close()
	sessO, err := dbO.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sessO.Close()
	if _, err := sessO.Exec(ctx, `CREATE TABLE gbf (id BIGINT PRIMARY KEY, g BIGINT, v BIGINT) USING columnar`); err != nil {
		t.Fatal(err)
	}
	if _, err := sessO.Exec(ctx, `INSERT INTO gbf (id, g, v) VALUES (1, NULL, 10), (2, 1, 9000000000000000000), (3, 1, 9000000000000000000)`); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		`SELECT g, COUNT(*) FROM gbf GROUP BY g`,
		`SELECT g, SUM(v) FROM gbf GROUP BY g`,
	} {
		p, err := sessO.Prepare(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		_, _, handled, err := p.WriteDirectPGv3(ctx, buf[:0], []int32{pgDirectOIDInt8, pgDirectOIDInt8}, binFmt, nil, nil)
		p.Close()
		if err != nil || handled {
			t.Fatalf("fallback %s: want handled=false err=nil, got handled=%v err=%v", sql, handled, err)
		}
	}
}

func BenchmarkDurableColumnarStrViewArithWhere(b *testing.B) {
	ctx := b.Context()
	db, sess := setupColumnarWave9BOrdersDB(b, 50_000, false, false)
	defer db.Close()
	defer sess.Close()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDText}
	fmts := []int16{0}
	q := `SELECT id, qty, price, status FROM orders9b WHERE status = 'paid' AND price * qty > $1`
	args := []any{float64(200)}
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	work := make([]byte, 0, 65536)
	sink := make([]byte, 0, 65536)
	flush := func(chunk []byte) error {
		sink = append(sink[:0], chunk...)
		return nil
	}
	b.Run("WriteDirectPGv3", func(b *testing.B) {
		if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], oids, fmts, args, flush); err != nil || !h {
			b.Fatalf("warmup: h=%v err=%v", h, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var h bool
			var werr error
			work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], oids, fmts, args, flush)
			if werr != nil || !h {
				b.Fatalf("exec: h=%v err=%v", h, werr)
			}
		}
	})
	b.Run("QueryScan", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = encodeQueryAnyRef(b, sess, q, oids, fmts, args...)
		}
	})
}

func BenchmarkDurableColumnarDirectTopK(b *testing.B) {
	ctx := b.Context()
	db, sess := setupColumnarWave9BOrdersDB(b, 50_000, false, false)
	defer db.Close()
	defer sess.Close()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}
	fmts := []int16{1}
	q := `SELECT id, qty, price FROM orders9b WHERE status = 'paid' ORDER BY price DESC LIMIT 20`
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	work := make([]byte, 0, 4096)
	b.Run("WriteDirectPGv3", func(b *testing.B) {
		if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], oids, fmts, nil, nil); err != nil || !h {
			b.Fatalf("warmup: h=%v err=%v", h, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var h bool
			var werr error
			work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], oids, fmts, nil, nil)
			if werr != nil || !h {
				b.Fatalf("exec: h=%v err=%v", h, werr)
			}
		}
	})
	b.Run("QueryScan", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = encodeQueryAnyRef(b, sess, q, oids, fmts)
		}
	})
}

func BenchmarkDurableColumnarDirectGroupBy(b *testing.B) {
	ctx := b.Context()
	db, sess := setupColumnarWave9BOrdersDB(b, 50_000, false, false)
	defer db.Close()
	defer sess.Close()
	fmts := []int16{1}
	cases := []struct {
		name string
		sql  string
		oids []int32
	}{
		{"1ColDense_StrViewWhere", `SELECT region, COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status = 'paid' GROUP BY region ORDER BY region ASC`, []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}},
		{"2ColHash_StrViewWhere", `SELECT region, bucket, COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status = 'paid' GROUP BY region, bucket ORDER BY region ASC, bucket ASC`, []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}},
	}
	work := make([]byte, 0, 16384)
	for _, tc := range cases {
		p, err := sess.Prepare(ctx, tc.sql)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/WriteDirectPGv3", func(b *testing.B) {
			if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], tc.oids, fmts, nil, nil); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], tc.oids, fmts, nil, nil)
				if werr != nil || !h {
					b.Fatalf("exec: h=%v err=%v", h, werr)
				}
			}
		})
		b.Run(tc.name+"/QueryScan", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, _ = encodeQueryAnyRef(b, sess, tc.sql, tc.oids, fmts)
			}
		})
		p.Close()
	}
}

func TestDurableColumnarDictGroupByParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	binFmt := []int16{1}
	txtFmt := []int16{0}
	db, sess := setupColumnarWave9BOrdersDB(t, 1200, false, true)
	defer db.Close()
	defer sess.Close()

	// AllocsPerRun counts the entire process. Finish the reference table's
	// index build before a parity query can schedule it in the background.
	db.connector.db.mu.RLock()
	ref := db.connector.db.tables.get("orders9b_ref").collection
	db.connector.db.mu.RUnlock()
	ref.PromoteOLAP()
	if _, err := ref.RefreshAutoSidecar(); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name           string
		sql            string
		oids           []int32
		fmts           []int16
		args           []any
		orderSensitive bool
	}{
		{
			name:           "1Col_Str_Dense_OrderByKey",
			sql:            `SELECT status, COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b GROUP BY status ORDER BY status ASC`,
			oids:           []int32{pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8},
			fmts:           binFmt,
			orderSensitive: true,
		},
		{
			name:           "1Col_Str_Dense_OrderBySumDescLimit",
			sql:            `SELECT status, COUNT(*), SUM(price * qty) FROM orders9b WHERE qty > 3 GROUP BY status ORDER BY 3 DESC LIMIT 3`,
			oids:           []int32{pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDFloat8},
			fmts:           txtFmt,
			orderSensitive: true,
		},
		{
			name:           "2Col_StrStr_Hash",
			sql:            `SELECT status, note, COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE note LIKE 'p%' OR status = 'paid' GROUP BY status, note ORDER BY status ASC, note ASC`,
			oids:           []int32{pgDirectOIDText, pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8},
			fmts:           binFmt,
			orderSensitive: true,
		},
		{
			name:           "2Col_StrInt_Mixed_Text",
			sql:            `SELECT status, region, COUNT(*), SUM(qty) FROM orders9b WHERE qty >= 5 GROUP BY status, region ORDER BY status ASC, region ASC LIMIT 12`,
			oids:           []int32{pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8},
			fmts:           txtFmt,
			orderSensitive: true,
		},
		{
			name:           "2Col_IntStr_Mixed_Bin",
			sql:            `SELECT region, status, COUNT(*), SUM(price * qty) FROM orders9b WHERE status = $1 AND price * qty > 50 GROUP BY region, status ORDER BY 4 DESC LIMIT 10`,
			oids:           []int32{pgDirectOIDInt8, pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDFloat8},
			fmts:           binFmt,
			args:           []any{"paid"},
			orderSensitive: true,
		},
		{
			name:           "1Col_Str_Unordered_NoAgg",
			sql:            `SELECT status FROM orders9b GROUP BY status`,
			oids:           []int32{pgDirectOIDText},
			fmts:           txtFmt,
			orderSensitive: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := runWave9BParityCase(t, sess, tc.sql, tc.oids, tc.fmts, tc.args, tc.orderSensitive)
			p.Close()
		})
	}

	// Verify 1-col dict GROUP BY takes the dense SinkGroupMultiAgg path.
	pDense, err := sess.Prepare(ctx, `SELECT status, COUNT(*), SUM(qty) FROM orders9b GROUP BY status ORDER BY status ASC`)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 0, 16384)
	if _, _, h, err := pDense.WriteDirectPGv3(ctx, buf[:0], []int32{pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8}, binFmt, nil, nil); err != nil || !h {
		pDense.Close()
		t.Fatalf("dense warmup: h=%v err=%v", h, err)
	}
	if sc := pDense.statement.directColumnarScan(); sc == nil || sc.groupBy == nil || !sc.groupBy.denseProg.active() {
		pDense.Close()
		t.Fatal("expected denseProg to be compiled for 1-col dict GROUP BY")
	}
	pDense.Close()

	allocCases := []struct {
		name string
		sql  string
		oids []int32
		fmts []int16
	}{
		{"1ColStr_Dense_Bin", `SELECT status, COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE qty > 3 GROUP BY status ORDER BY 4 DESC LIMIT 10`, []int32{pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}, binFmt},
		{"2ColStrStr_Hash_Txt", `SELECT status, note, COUNT(*), SUM(qty) FROM orders9b WHERE status != 'refunded' GROUP BY status, note ORDER BY status ASC, note ASC`, []int32{pgDirectOIDText, pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8}, txtFmt},
		{"2ColStrInt_Mixed_Bin", `SELECT status, region, COUNT(*), SUM(price * qty) FROM orders9b WHERE price * qty > 50 GROUP BY status, region ORDER BY 4 DESC LIMIT 10`, []int32{pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}, binFmt},
	}
	for _, tc := range allocCases {
		p := runWave9BParityCase(t, sess, tc.sql, tc.oids, tc.fmts, nil, true)
		if !raceDetectorEnabled() {
			if allocs := testing.AllocsPerRun(50, func() {
				var h bool
				var err error
				buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, nil, nil)
				if err != nil || !h {
					t.Fatalf("%s alloc: h=%v err=%v", tc.name, h, err)
				}
			}); allocs != 0 {
				p.Close()
				t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
			}
		}
		p.Close()
	}

	// Fallback: NULL string group key must return handled=false cleanly.
	dbN, sessN := setupColumnarWave9BOrdersDB(t, 300, true, false)
	defer dbN.Close()
	defer sessN.Close()
	pNull, err := sessN.Prepare(ctx, `SELECT status, COUNT(*) FROM orders9b GROUP BY status`)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, h, err := pNull.WriteDirectPGv3(ctx, buf[:0], []int32{pgDirectOIDText, pgDirectOIDInt8}, txtFmt, nil, nil); err != nil || h {
		pNull.Close()
		t.Fatalf("NULL dict key fallback: want h=false err=nil, got h=%v err=%v", h, err)
	}
	pNull.Close()

	// Fallback: > 65536 distinct string keys must return handled=false cleanly.
	dbH, err := Open(filepath.Join(t.TempDir(), "dict_hi.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer dbH.Close()
	sessH, err := dbH.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sessH.Close()
	if _, err := sessH.Exec(ctx, `CREATE TABLE dhi (id BIGINT PRIMARY KEY, s TEXT) USING columnar`); err != nil {
		t.Fatal(err)
	}
	if _, err := sessH.Exec(ctx, `INSERT INTO dhi (id, s) VALUES (0, 'init')`); err != nil {
		t.Fatal(err)
	}
	if _, err := sessH.Exec(ctx, `DELETE FROM dhi WHERE id = 0`); err != nil {
		t.Fatal(err)
	}
	dbHCore := sessH.conn.db
	dbHCore.mu.RLock()
	tblH := dbHCore.tables.get("dhi")
	dbHCore.mu.RUnlock()
	const nHi = directGroupDictMaxDistinct + 1
	const batchChunk = 4096
	bHi := columnbatch.GetBatch()
	for start := 0; start < nHi; start += batchChunk {
		end := min(start+batchChunk, nHi)
		count := end - start
		keys := make([][]byte, count)
		bHi.ResetSchema(
			columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "s", Type: columnbatch.TypeBytes},
		)
		for j := range count {
			i := start + j
			var kb [8]byte
			binary.BigEndian.PutUint64(kb[:], uint64(i+1))
			keys[j] = append([]byte(nil), kb[:]...)
			bHi.Cols[0].AppendInt64(int64(i + 1))
			bHi.Cols[1].AppendString(fmt.Sprintf("v%06d", i))
		}
		bHi.Rows = count
		if err := tblH.collection.PutColumnarBatch(keys, bHi); err != nil {
			columnbatch.PutBatch(bHi)
			t.Fatal(err)
		}
	}
	columnbatch.PutBatch(bHi)
	pHi, err := sessH.Prepare(ctx, `SELECT s, COUNT(*) FROM dhi GROUP BY s`)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, h, err := pHi.WriteDirectPGv3(ctx, buf[:0], []int32{pgDirectOIDText, pgDirectOIDInt8}, txtFmt, nil, nil); err != nil || h {
		pHi.Close()
		t.Fatalf(">65536 dict fallback: want h=false err=nil, got h=%v err=%v", h, err)
	}
	pHi.Close()
}

func setupBoolDecimalDB(tb testing.TB, rows int, nullable bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "bool_dec.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("session: %v", err)
	}
	ddl := `CREATE TABLE bd (
		id BIGINT PRIMARY KEY,
		grp BIGINT,
		is_active BOOLEAN,
		amount NUMERIC(12, 2)
	)`
	if _, err := sess.Exec(ctx, ddl+` USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create columnar: %v", err)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO bd (id, grp, is_active, amount) VALUES (0, 0, true, 0.00)`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("materialize columnar: %v", err)
	}
	if _, err := sess.Exec(ctx, `DELETE FROM bd WHERE id = 0`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("clear columnar: %v", err)
	}
	if _, err := sess.Exec(ctx, strings.Replace(ddl, "bd", "bd_ref", 1)); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create ref: %v", err)
	}

	// Reconfigure bd's physical VCLF schema to TypeDecimal(scale=2) so we exercise
	// real durable VCLF TypeDecimal + TypeBool blocks directly.
	core := sess.conn.db
	core.mu.Lock()
	tbl := core.tables.get("bd")
	tbl.columnarCols[3].Type = columnbatch.TypeDecimal
	tbl.columnarCols[3].Scale = 2
	tbl.columnarSchema.Types[3] = columnbatch.TypeDecimal
	core.mu.Unlock()

	const chunk = 64
	const batchMax = 4096
	batch := columnbatch.GetBatch()
	var keys [][]byte
	var refBuf bytes.Buffer
	flushBatch := func() error {
		if batch.Rows == 0 {
			return nil
		}
		if err := tbl.collection.PutColumnarBatch(keys, batch); err != nil {
			return err
		}
		keys = keys[:0]
		batch.ResetSchema(
			columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "grp", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "is_active", Type: columnbatch.TypeBool},
			columnbatch.ColSpec{Name: "amount", Type: columnbatch.TypeDecimal, Scale: 2},
		)
		return nil
	}
	batch.ResetSchema(
		columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "grp", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "is_active", Type: columnbatch.TypeBool},
		columnbatch.ColSpec{Name: "amount", Type: columnbatch.TypeDecimal, Scale: 2},
	)
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		refBuf.Reset()
		refBuf.WriteString(`INSERT INTO bd_ref (id, grp, is_active, amount) VALUES `)
		for i := start; i < end; i++ {
			if batch.Rows >= batchMax {
				if err := flushBatch(); err != nil {
					columnbatch.PutBatch(batch)
					_ = sess.Close()
					_ = db.Close()
					tb.Fatalf("PutColumnarBatch: %v", err)
				}
			}
			id := int64(i + 1)
			grp := id % 6
			active := id%3 != 0
			activeNull := nullable && id%7 == 0
			amtNull := nullable && id%11 == 0
			amt := int64(((id*37)%10000 - 2500)) // cents: -25.00 .. +74.99
			switch id {
			case 1:
				amt = 0 // 0.00
			case 2:
				amt = -5 // -0.05
			case 3:
				amt = 5 // 0.05
			case 4:
				amt = 1000 // 10.00
			}
			if i > start {
				refBuf.WriteByte(',')
			}
			var kb [8]byte
			binary.BigEndian.PutUint64(kb[:], uint64(id))
			keys = append(keys, append([]byte(nil), kb[:]...))
			batch.Cols[0].AppendInt64(id)
			batch.Cols[1].AppendInt64(grp)
			if activeNull {
				batch.Cols[2].AppendNull()
			} else {
				batch.Cols[2].AppendBool(active)
			}
			if amtNull {
				batch.Cols[3].AppendNull()
			} else {
				batch.Cols[3].AppendDecimal(amt)
			}
			batch.Rows++
			actSQL := "false"
			if activeNull {
				actSQL = "NULL"
			} else if active {
				actSQL = "true"
			}
			amtSQL := "NULL"
			if !amtNull {
				amtSQL = string(appendScaledInt64Exact(nil, amt, 2))
			}
			fmt.Fprintf(&refBuf, "(%d, %d, %s, %s)", id, grp, actSQL, amtSQL)
		}
		if _, err := sess.Exec(ctx, refBuf.String()); err != nil {
			columnbatch.PutBatch(batch)
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert ref: %v", err)
		}
	}
	if err := flushBatch(); err != nil {
		columnbatch.PutBatch(batch)
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("PutColumnarBatch final: %v", err)
	}
	columnbatch.PutBatch(batch)
	return db, sess
}

func TestDurableColumnarBoolAndDecimalParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	binFmt := []int16{1}
	txtFmt := []int16{0}

	for _, nullable := range []bool{false, true} {
		name := "nonnull"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			db, sess := setupBoolDecimalDB(t, 600, nullable)
			defer db.Close()
			defer sess.Close()

			cases := []struct {
				name           string
				sql            string
				oids           []int32
				fmts           []int16
				args           []any
				orderSensitive bool
			}{
				{
					name:           "BoolEqTrue_Txt",
					sql:            `SELECT id, is_active FROM bd WHERE is_active = true`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDBool},
					fmts:           txtFmt,
					orderSensitive: true,
				},
				{
					name:           "BoolEqFalse_Bin",
					sql:            `SELECT id, is_active FROM bd WHERE is_active = false`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDBool},
					fmts:           binFmt,
					orderSensitive: true,
				},
				{
					name:           "BoolNeTrue",
					sql:            `SELECT id, is_active FROM bd WHERE is_active != true`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDBool},
					fmts:           txtFmt,
					orderSensitive: true,
				},
				{
					name:           "BoolIsNull",
					sql:            `SELECT id, grp FROM bd WHERE is_active IS NULL`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDInt8},
					fmts:           binFmt,
					orderSensitive: true,
				},
				{
					name:           "BoolIsNotNull",
					sql:            `SELECT id, is_active FROM bd WHERE is_active IS NOT NULL LIMIT 30`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDBool},
					fmts:           binFmt,
					orderSensitive: true,
				},
				{
					name:           "DecSelectText",
					sql:            `SELECT id, amount FROM bd LIMIT 40`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDNumeric},
					fmts:           txtFmt,
					orderSensitive: true,
				},
				{
					name:           "DecWhereGt",
					sql:            `SELECT id, amount FROM bd WHERE amount > 10.25`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDNumeric},
					fmts:           txtFmt,
					orderSensitive: true,
				},
				{
					name:           "DecWhereNegFrac",
					sql:            `SELECT id, amount FROM bd WHERE amount = -0.05`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDNumeric},
					fmts:           txtFmt,
					orderSensitive: true,
				},
				{
					name:           "DecWhereTrailingZero",
					sql:            `SELECT id, amount FROM bd WHERE amount = 10.000`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDNumeric},
					fmts:           txtFmt,
					orderSensitive: true,
				},
				{
					name:           "DecWhereBetween",
					sql:            `SELECT id, amount FROM bd WHERE amount BETWEEN -0.05 AND 10.00`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDNumeric},
					fmts:           txtFmt,
					orderSensitive: true,
				},
				{
					name:           "DecWhereParamStr",
					sql:            `SELECT id, amount FROM bd WHERE amount >= $1 AND is_active = true`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDNumeric},
					fmts:           txtFmt,
					args:           []any{"25.50"},
					orderSensitive: true,
				},
				{
					name:           "DecIsNull",
					sql:            `SELECT id, grp FROM bd WHERE amount IS NULL`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDInt8},
					fmts:           binFmt,
					orderSensitive: true,
				},
				{
					name:           "DecMultiAgg",
					sql:            `SELECT COUNT(*), COUNT(amount), SUM(amount), MIN(amount), MAX(amount) FROM bd WHERE is_active = true`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDNumeric, pgDirectOIDNumeric, pgDirectOIDNumeric},
					fmts:           txtFmt,
					orderSensitive: true,
				},
				{
					name:           "DecGroupByGrp",
					sql:            `SELECT grp, COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM bd GROUP BY grp ORDER BY grp ASC`,
					oids:           []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDNumeric, pgDirectOIDNumeric, pgDirectOIDNumeric},
					fmts:           txtFmt,
					orderSensitive: true,
				},
			}
			if !nullable {
				cases = append(cases,
					struct {
						name           string
						sql            string
						oids           []int32
						fmts           []int16
						args           []any
						orderSensitive bool
					}{
						name:           "BoolGroupByDense",
						sql:            `SELECT is_active, COUNT(*), SUM(grp) FROM bd GROUP BY is_active ORDER BY is_active ASC`,
						oids:           []int32{pgDirectOIDBool, pgDirectOIDInt8, pgDirectOIDInt8},
						fmts:           binFmt,
						orderSensitive: true,
					},
					struct {
						name           string
						sql            string
						oids           []int32
						fmts           []int16
						args           []any
						orderSensitive bool
					}{
						name:           "DecTopK",
						sql:            `SELECT id, amount FROM bd WHERE is_active = true ORDER BY amount DESC LIMIT 10`,
						oids:           []int32{pgDirectOIDInt8, pgDirectOIDNumeric},
						fmts:           txtFmt,
						orderSensitive: true,
					},
					struct {
						name           string
						sql            string
						oids           []int32
						fmts           []int16
						args           []any
						orderSensitive bool
					}{
						name:           "DecGroupByKey",
						sql:            `SELECT amount, COUNT(*) FROM bd GROUP BY amount ORDER BY amount ASC LIMIT 12`,
						oids:           []int32{pgDirectOIDNumeric, pgDirectOIDInt8},
						fmts:           txtFmt,
						orderSensitive: true,
					},
				)
			}

			buf := make([]byte, 0, 16384)
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					p, err := sess.Prepare(ctx, tc.sql)
					if err != nil {
						t.Fatalf("Prepare(%s): %v", tc.sql, err)
					}
					defer p.Close()
					refSQL := strings.ReplaceAll(tc.sql, "FROM bd", "FROM bd_ref")
					want, wantRows := encodeQueryAnyRef(t, sess, refSQL, tc.oids, tc.fmts, tc.args...)
					var gotRows int64
					var h bool
					buf, gotRows, h, err = p.WriteDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, tc.args, nil)
					if err != nil || !h || gotRows != wantRows {
						t.Fatalf("WriteDirectPGv3(%s): h=%v rows=%d want=%d err=%v", tc.sql, h, gotRows, wantRows, err)
					}
					if tc.orderSensitive {
						if !bytes.Equal(buf, want) {
							t.Fatalf("byte mismatch for %s:\n got=%q\nwant=%q", tc.sql, string(buf), string(want))
						}
					}
				})
			}

			// Fallback checks: binary OID 1700, excess fractional digit 10.004, AVG(decimal).
			for _, fb := range []struct {
				name string
				sql  string
				oids []int32
				fmts []int16
			}{
				{"BinOID1700", `SELECT id, amount FROM bd LIMIT 5`, []int32{pgDirectOIDInt8, pgDirectOIDNumeric}, binFmt},
				{"ExcessFracDigit", `SELECT id, amount FROM bd WHERE amount > 10.004`, []int32{pgDirectOIDInt8, pgDirectOIDNumeric}, txtFmt},
				{"AvgDecimal", `SELECT AVG(amount) FROM bd`, []int32{pgDirectOIDNumeric}, txtFmt},
			} {
				p, err := sess.Prepare(ctx, fb.sql)
				if err != nil {
					t.Fatalf("Prepare fallback %s: %v", fb.name, err)
				}
				if _, _, h, err := p.WriteDirectPGv3(ctx, buf[:0], fb.oids, fb.fmts, nil, nil); err != nil || h {
					p.Close()
					t.Fatalf("fallback %s: want h=false err=nil, got h=%v err=%v", fb.name, h, err)
				}
				p.Close()
			}

			// Warm 0 allocs/op on bool + decimal queries.
			if !nullable {
				pWarm, err := sess.Prepare(ctx, `SELECT grp, COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM bd WHERE is_active = true AND amount > 10.25 GROUP BY grp ORDER BY grp ASC`)
				if err != nil {
					t.Fatal(err)
				}
				defer pWarm.Close()
				oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDNumeric, pgDirectOIDNumeric, pgDirectOIDNumeric}
				if _, _, h, err := pWarm.WriteDirectPGv3(ctx, buf[:0], oids, txtFmt, nil, nil); err != nil || !h {
					t.Fatalf("bool+dec warm: h=%v err=%v", h, err)
				}
				if !raceDetectorEnabled() {
					if allocs := testing.AllocsPerRun(50, func() {
						var h bool
						var werr error
						buf, _, h, werr = pWarm.WriteDirectPGv3(ctx, buf[:0], oids, txtFmt, nil, nil)
						if werr != nil || !h {
							t.Fatalf("bool+dec alloc: h=%v err=%v", h, werr)
						}
					}); allocs != 0 {
						t.Fatalf("bool+dec warm allocs = %.2f, want 0", allocs)
					}
				}
			}
		})
	}
}

func BenchmarkDurableColumnarDirectDictGroupBy(b *testing.B) {
	ctx := b.Context()
	db, sess := setupColumnarWave9BOrdersDB(b, 50_000, false, false)
	defer db.Close()
	defer sess.Close()
	fmts := []int16{1}
	cases := []struct {
		name string
		sql  string
		oids []int32
	}{
		{"1ColStr_Dense", `SELECT status, COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE qty > 3 GROUP BY status ORDER BY 4 DESC`, []int32{pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}},
		{"2ColStrStr_Hash", `SELECT status, note, COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b GROUP BY status, note ORDER BY 5 DESC LIMIT 10`, []int32{pgDirectOIDText, pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}},
		{"2ColStrInt_Mixed", `SELECT status, region, COUNT(*), SUM(price * qty) FROM orders9b WHERE qty > 2 GROUP BY status, region ORDER BY 4 DESC LIMIT 10`, []int32{pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}},
	}
	work := make([]byte, 0, 16384)
	for _, tc := range cases {
		p, err := sess.Prepare(ctx, tc.sql)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/WriteDirectPGv3", func(b *testing.B) {
			if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], tc.oids, fmts, nil, nil); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], tc.oids, fmts, nil, nil)
				if werr != nil || !h {
					b.Fatalf("exec: h=%v err=%v", h, werr)
				}
			}
		})
		b.Run(tc.name+"/QueryScan", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, _ = encodeQueryAnyRef(b, sess, tc.sql, tc.oids, fmts)
			}
		})
		p.Close()
	}
}

func BenchmarkDurableColumnarBoolDecimalJIT(b *testing.B) {
	ctx := b.Context()
	db, sess := setupBoolDecimalDB(b, 50_000, false)
	defer db.Close()
	defer sess.Close()
	txtFmt := []int16{0}
	cases := []struct {
		name string
		sql  string
		oids []int32
	}{
		{"BoolDec_GroupBy", `SELECT grp, COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM bd WHERE is_active = true AND amount > 10.25 GROUP BY grp ORDER BY grp ASC`, []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDNumeric, pgDirectOIDNumeric, pgDirectOIDNumeric}},
		{"Bool_GroupByDense", `SELECT is_active, COUNT(*), SUM(grp) FROM bd GROUP BY is_active ORDER BY is_active ASC`, []int32{pgDirectOIDBool, pgDirectOIDInt8, pgDirectOIDInt8}},
		{"Dec_TopK10", `SELECT id, amount FROM bd WHERE is_active = true ORDER BY amount DESC LIMIT 10`, []int32{pgDirectOIDInt8, pgDirectOIDNumeric}},
	}
	work := make([]byte, 0, 16384)
	for _, tc := range cases {
		p, err := sess.Prepare(ctx, tc.sql)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/WriteDirectPGv3", func(b *testing.B) {
			if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], tc.oids, txtFmt, nil, nil); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], tc.oids, txtFmt, nil, nil)
				if werr != nil || !h {
					b.Fatalf("exec: h=%v err=%v", h, werr)
				}
			}
		})
		b.Run(tc.name+"/QueryScan", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, _ = encodeQueryAnyRef(b, sess, tc.sql, tc.oids, txtFmt)
			}
		})
		p.Close()
	}
}

func TestDurableColumnarStrIsNullAnd3VLParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	binFmt := []int16{1}
	txtFmt := []int16{0}
	projOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDText}
	aggOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}
	gbOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	tkOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}
	calcOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}

	for _, nullable := range []bool{false, true} {
		name := "nonnull"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			db, sess := setupColumnarWave9BOrdersDB(t, 600, nullable, true)
			defer db.Close()
			defer sess.Close()

			cases := []struct {
				name string
				sql  string
				oids []int32
				fmts []int16
			}{
				{"Where_IsNull", `SELECT id, qty, price, status FROM orders9b WHERE status IS NULL`, projOIDs, txtFmt},
				{"Where_IsNotNull", `SELECT id, qty, price, status FROM orders9b WHERE status IS NOT NULL`, projOIDs, txtFmt},
				{"Where_NotEq_3VL", `SELECT id, qty, price, status FROM orders9b WHERE NOT (status = 'paid')`, projOIDs, txtFmt},
				{"Where_IsNull_Or_Eq", `SELECT id, qty, price, status FROM orders9b WHERE status IS NULL OR status = 'paid'`, projOIDs, txtFmt},
				{"Where_IsNotNull_And_NoteNull", `SELECT id, qty, price, status FROM orders9b WHERE status IS NOT NULL AND note IS NULL`, projOIDs, txtFmt},
				{"MultiAgg_IsNull", `SELECT COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status IS NULL`, aggOIDs, binFmt},
				{"MultiAgg_IsNotNull", `SELECT COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status IS NOT NULL`, aggOIDs, binFmt},
				{"MultiAgg_NotEq_3VL", `SELECT COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE NOT (status = 'shipped_express_intl')`, aggOIDs, binFmt},
				{"GroupBy_IsNull", `SELECT region, COUNT(*), SUM(qty) FROM orders9b WHERE status IS NULL GROUP BY region ORDER BY region ASC`, gbOIDs, binFmt},
				{"GroupBy_IsNotNull", `SELECT region, COUNT(*), SUM(qty) FROM orders9b WHERE status IS NOT NULL GROUP BY region ORDER BY region ASC`, gbOIDs, binFmt},
				{"GroupBy_NotEq_3VL", `SELECT region, COUNT(*), SUM(qty) FROM orders9b WHERE NOT (status = 'paid') GROUP BY region ORDER BY region ASC`, gbOIDs, binFmt},
				{"TopK_IsNull_I64", `SELECT id, region, price FROM orders9b WHERE status IS NULL ORDER BY id DESC LIMIT 12`, tkOIDs, txtFmt},
				{"TopK_IsNotNull_I64", `SELECT id, region, price FROM orders9b WHERE status IS NOT NULL ORDER BY id DESC LIMIT 12`, tkOIDs, txtFmt},
				{"TopK_NotEq_3VL", `SELECT id, region, price FROM orders9b WHERE status IS NOT NULL AND NOT (status = 'paid') ORDER BY id ASC LIMIT 12`, tkOIDs, txtFmt},
				{"Proj_IsNull", `SELECT id, qty * 2 + 1, price * qty FROM orders9b WHERE status IS NULL`, calcOIDs, txtFmt},
				{"Proj_IsNotNull", `SELECT id, qty * 2 + 1, price * qty FROM orders9b WHERE status IS NOT NULL AND note IS NOT NULL`, calcOIDs, txtFmt},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					p := runWave9BParityCase(t, sess, tc.sql, tc.oids, tc.fmts, nil, true)
					p.Close()
				})
			}

			buf := make([]byte, 0, 65536)
			allocCases := []struct {
				name string
				sql  string
				oids []int32
				fmts []int16
			}{
				{"Where_IsNull", `SELECT id, qty, price, status FROM orders9b WHERE status IS NULL`, projOIDs, txtFmt},
				{"MultiAgg_IsNotNull", `SELECT COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status IS NOT NULL`, aggOIDs, binFmt},
				{"GroupBy_NotEq_3VL", `SELECT region, COUNT(*), SUM(qty) FROM orders9b WHERE NOT (status = 'paid') GROUP BY region ORDER BY region ASC`, gbOIDs, binFmt},
				{"TopK_IsNull", `SELECT id, region, price FROM orders9b WHERE status IS NULL ORDER BY id DESC LIMIT 12`, tkOIDs, txtFmt},
				{"Proj_IsNotNull", `SELECT id, qty * 2 + 1, price * qty FROM orders9b WHERE status IS NOT NULL AND note IS NOT NULL`, calcOIDs, txtFmt},
			}
			for _, ac := range allocCases {
				p := runWave9BParityCase(t, sess, ac.sql, ac.oids, ac.fmts, nil, true)
				if !raceDetectorEnabled() {
					if allocs := testing.AllocsPerRun(50, func() {
						var h bool
						var err error
						buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], ac.oids, ac.fmts, nil, nil)
						if err != nil || !h {
							t.Fatalf("%s alloc: h=%v err=%v", ac.name, h, err)
						}
					}); allocs != 0 {
						p.Close()
						t.Fatalf("%s warm allocs = %.2f, want 0", ac.name, allocs)
					}
				}
				p.Close()
			}
		})
	}

	// Multi-morsel (>2 x 16384 = 40,000 rows) fused StrView16 + StrOpIsNull/NotNull TopK parity & 0 allocs/op.
	t.Run("MultiMorsel_40k_FusedStrViewTopK", func(t *testing.T) {
		dbBig, sessBig := setupColumnarWave9BOrdersDB(t, 40_000, true, true)
		defer dbBig.Close()
		defer sessBig.Close()

		mmCases := []struct {
			name string
			sql  string
			oids []int32
		}{
			{"Eq_I64_Asc", `SELECT id, region, price FROM orders9b WHERE status = 'shipped_express_intl' AND id > 17000 ORDER BY id ASC LIMIT 16`, tkOIDs},
			{"IsNull_I64_Desc", `SELECT id, region, price FROM orders9b WHERE status IS NULL ORDER BY id DESC LIMIT 16`, tkOIDs},
			{"IsNotNull_I64_Desc", `SELECT id, region, price FROM orders9b WHERE status IS NOT NULL ORDER BY id DESC LIMIT 16`, tkOIDs},
			{"NotEq_3VL_I64_Desc", `SELECT id, region, price FROM orders9b WHERE NOT (status = 'paid') ORDER BY id DESC LIMIT 16`, tkOIDs},
		}
		buf := make([]byte, 0, 8192)
		runZeroAllocs := func(t *testing.T, p *Prepared, name string) {
			t.Helper()
			eval := func() {
				var h bool
				var err error
				buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], tkOIDs, txtFmt, nil, nil)
				if err != nil || !h {
					t.Fatalf("mm %s alloc: h=%v err=%v", name, h, err)
				}
			}
			// Sweep prior garbage and drain async finalizers before measuring
			// warm allocs so background cleanup does not cause spurious flakes.
			if raceDetectorEnabled() {
				return
			}
			var allocs float64
			for range 3 {
				runtime.GC()
				runtime.Gosched()
				allocs = testing.AllocsPerRun(20, eval)
				if allocs == 0 {
					break
				}
			}
			if allocs != 0 {
				t.Fatalf("multi-morsel %s warm allocs = %.2f, want 0", name, allocs)
			}
		}
		for _, tc := range mmCases {
			t.Run(tc.name, func(t *testing.T) {
				p := runWave9BParityCase(t, sessBig, tc.sql, tc.oids, txtFmt, nil, true)
				defer p.Close()
				runZeroAllocs(t, p, tc.name)
			})
		}

		// Also verify multi-morsel float64 ORDER BY price DESC on non-null price column.
		dbNN, sessNN := setupColumnarWave9BOrdersDB(t, 40_000, false, true)
		defer dbNN.Close()
		defer sessNN.Close()
		for _, tc := range []struct {
			name string
			sql  string
		}{
			{"Eq_F64_Desc", `SELECT id, region, price FROM orders9b WHERE status = 'paid' ORDER BY price DESC LIMIT 16`},
			{"IsNotNull_F64_Desc", `SELECT id, region, price FROM orders9b WHERE status IS NOT NULL ORDER BY price DESC LIMIT 16`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p := runWave9BParityCase(t, sessNN, tc.sql, tkOIDs, txtFmt, nil, true)
				defer p.Close()
				runZeroAllocs(t, p, tc.name)
			})
		}
	})
}

func BenchmarkDurableColumnarStrIsNull(b *testing.B) {
	ctx := b.Context()
	db, sess := setupColumnarWave9BOrdersDB(b, 40_000, true, false)
	defer db.Close()
	defer sess.Close()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}
	fmts := []int16{1}
	cases := []struct {
		name string
		sql  string
	}{
		{"MultiAgg_IsNull", `SELECT COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status IS NULL`},
		{"MultiAgg_IsNotNull", `SELECT COUNT(*), SUM(qty), SUM(price * qty) FROM orders9b WHERE status IS NOT NULL`},
	}
	work := make([]byte, 0, 4096)
	for _, tc := range cases {
		p, err := sess.Prepare(ctx, tc.sql)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/WriteDirectPGv3", func(b *testing.B) {
			if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], oids, fmts, nil, nil); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], oids, fmts, nil, nil)
				if werr != nil || !h {
					b.Fatalf("exec: h=%v err=%v", h, werr)
				}
			}
		})
		b.Run(tc.name+"/QueryScan", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, _ = encodeQueryAnyRef(b, sess, tc.sql, oids, fmts)
			}
		})
		p.Close()
	}
}

func BenchmarkDurableColumnarMultiMorselStrViewTopK(b *testing.B) {
	ctx := b.Context()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8}
	fmts := []int16{1}
	work := make([]byte, 0, 4096)
	runSet := func(nullable bool, cases []struct {
		name string
		sql  string
	}) {
		db, sess := setupColumnarWave9BOrdersDB(b, 40_000, nullable, false)
		defer db.Close()
		defer sess.Close()
		for _, tc := range cases {
			p, err := sess.Prepare(ctx, tc.sql)
			if err != nil {
				b.Fatal(err)
			}
			b.Run(tc.name+"/WriteDirectPGv3", func(b *testing.B) {
				if _, _, h, err := p.WriteDirectPGv3(ctx, work[:0], oids, fmts, nil, nil); err != nil || !h {
					b.Fatalf("warmup: h=%v err=%v", h, err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					var h bool
					var werr error
					work, _, h, werr = p.WriteDirectPGv3(ctx, work[:0], oids, fmts, nil, nil)
					if werr != nil || !h {
						b.Fatalf("exec: h=%v err=%v", h, werr)
					}
				}
			})
			b.Run(tc.name+"/QueryScan", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					_, _ = encodeQueryAnyRef(b, sess, tc.sql, oids, fmts)
				}
			})
			p.Close()
		}
	}
	runSet(false, []struct {
		name string
		sql  string
	}{
		{"EqPaid_PriceDesc", `SELECT id, qty, price FROM orders9b WHERE status = 'paid' ORDER BY price DESC LIMIT 20`},
		{"IsNotNull_PriceDesc", `SELECT id, qty, price FROM orders9b WHERE status IS NOT NULL ORDER BY price DESC LIMIT 20`},
	})
	runSet(true, []struct {
		name string
		sql  string
	}{
		{"NotEq3VL_IdDesc", `SELECT id, qty, price FROM orders9b WHERE NOT (status = 'paid') ORDER BY id DESC LIMIT 20`},
		{"IsNull_IdDesc", `SELECT id, qty, price FROM orders9b WHERE status IS NULL ORDER BY id DESC LIMIT 20`},
	})
}

func TestDurableColumnarUnifiedTopKRoutingAnd3VLZeroAlloc(t *testing.T) {
	ctx := context.Background()
	runZeroAllocs := func(t *testing.T, p *Prepared, oids []int32, fmts []int16, args []any, name string) {
		t.Helper()
		buf := make([]byte, 0, 8192)
		eval := func() {
			var h bool
			var err error
			buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, args, nil)
			if err != nil || !h {
				t.Fatalf("%s alloc: h=%v err=%v", name, h, err)
			}
		}
		if raceDetectorEnabled() {
			return
		}
		var allocs float64
		for range 3 {
			runtime.GC()
			runtime.Gosched()
			allocs = testing.AllocsPerRun(20, eval)
			if allocs == 0 {
				break
			}
		}
		if allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0", name, allocs)
		}
	}

	// Non-StrView16 filtered Top-K routes to 1-pass DynamicTopKExecutor
	// (sc.whereProg == nil && sc.topK.hasFilter), including nullable 3VL WHERE.
	dbN, sessN := setupColumnarWave9BOrdersDB(t, 40_000, true, true)
	defer dbN.Close()
	defer sessN.Close()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDInt8}
	binFmt := []int16{1}
	dynCases := []struct {
		name string
		sql  string
		args []any
	}{
		{"NullableNumeric_Desc", `SELECT id, region, qty FROM orders9b WHERE qty >= 5 AND NOT (region = 2) ORDER BY id DESC LIMIT 20`, nil},
		{"NullableNumeric_IsNull_Asc", `SELECT id, region, bucket FROM orders9b WHERE qty IS NULL AND bucket > -2 ORDER BY id ASC LIMIT 16`, nil},
		{"NullableNumeric_Param_Offset", `SELECT id, region, qty FROM orders9b WHERE qty >= $1 AND region <= $2 ORDER BY id DESC LIMIT 12 OFFSET 4`, []any{int64(8), int64(5)}},
	}
	for _, tc := range dynCases {
		t.Run("Dynamic/"+tc.name, func(t *testing.T) {
			p := runWave9BParityCase(t, sessN, tc.sql, oids, binFmt, tc.args, true)
			defer p.Close()
			sc := p.statement.directColumnarScan()
			if sc == nil || sc.topK == nil || !sc.topK.hasFilter || sc.whereProg.active() {
				t.Fatalf("%s: expected 1-pass DynamicTopKExecutor route (hasFilter=true, whereProg=nil), got %+v", tc.name, sc)
			}
			runZeroAllocs(t, p, oids, binFmt, tc.args, tc.name)
		})
	}

	// Decimal filtered Top-K also routes to 1-pass DynamicTopKExecutor.
	dbD, sessD := setupBoolDecimalDB(t, 40_000, true)
	defer dbD.Close()
	defer sessD.Close()
	decOIDs := []int32{pgDirectOIDInt8, pgDirectOIDNumeric}
	txtFmt := []int16{0}
	t.Run("Dynamic/Decimal_BoolWhere_3VL", func(t *testing.T) {
		q := `SELECT id, amount FROM bd WHERE is_active = true AND grp >= 2 ORDER BY id DESC LIMIT 10`
		p, err := sessD.Prepare(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		want, _ := encodeQueryAnyRef(t, sessD, q, decOIDs, txtFmt)
		got, _, h, err := p.WriteDirectPGv3(ctx, nil, decOIDs, txtFmt, nil, nil)
		if err != nil || !h {
			t.Fatalf("WriteDirectPGv3: h=%v err=%v", h, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("decimal Top-K wire mismatch: got %d bytes, want %d bytes", len(got), len(want))
		}
		sc := p.statement.directColumnarScan()
		if sc == nil || sc.topK == nil || !sc.topK.hasFilter || sc.whereProg.active() {
			t.Fatalf("expected 1-pass DynamicTopKExecutor route for decimal Top-K")
		}
		runZeroAllocs(t, p, decOIDs, txtFmt, nil, "Decimal_BoolWhere_3VL")
	})

	// StrView16 filtered Top-K keeps SinkFilterIndices + topKSelect*Sel route.
	t.Run("StrView_KeepFilterSelect", func(t *testing.T) {
		q := `SELECT id, region, qty FROM orders9b WHERE status = 'paid' ORDER BY id DESC LIMIT 16`
		p := runWave9BParityCase(t, sessN, q, oids, binFmt, nil, true)
		defer p.Close()
		sc := p.statement.directColumnarScan()
		if sc == nil || sc.topK == nil || sc.topK.hasFilter || !sc.whereProg.active() {
			t.Fatalf("expected SinkFilterIndices + topKSelect route for StrView16 filtered Top-K")
		}
		runZeroAllocs(t, p, oids, binFmt, nil, "StrView_KeepFilterSelect")
	})
}

func setupWave13ItemsDB(tb testing.TB, rows int, nullable, nonASCII bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "items_w13.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("session: %v", err)
	}
	stmts := []string{
		`CREATE TABLE items (
			id BIGINT PRIMARY KEY,
			tenant_id BIGINT,
			status TEXT,
			label TEXT,
			amount DECIMAL(12,2),
			qty BIGINT,
			score DOUBLE PRECISION
		) USING columnar`,
		`CREATE TABLE items_ref (
			id BIGINT PRIMARY KEY,
			tenant_id BIGINT,
			status TEXT,
			label TEXT,
			amount DECIMAL(12,2),
			qty BIGINT,
			score DOUBLE PRECISION
		)`,
	}
	for _, ddl := range stmts {
		if _, err := sess.Exec(ctx, ddl); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("ddl: %v", err)
		}
	}
	if rows == 0 {
		return db, sess
	}
	statuses := []string{"active", "pending", "closed", "hold", "draft", "queued", "paused", "archived"}
	labels := []string{
		"Alpha_Pre_Item_One",
		"beta_mid_SUB_value",
		"Gamma-Exact",
		"delta_long_prefix_record_012345",
		"Epsilon_Contains_Token_99",
		"zeta_plain_entry",
		"ETA_UPPER_TAG_ALPHA",
		"theta_item_08",
		"iota_item_09",
		"kappa_item_10",
		"lambda_item_11",
		"mu_item_12",
		"nu_item_13",
		"xi_item_14",
		"omicron_item_15",
		"pi_item_16",
		"rho_item_17",
		"sigma_item_18",
		"tau_item_19",
		"upsilon_item_20",
		"phi_item_21",
		"chi_item_22",
	}
	if nonASCII {
		labels[1] = "café_mid_sub_value"
		labels[3] = "CAFÉ_UPPER_TAG"
		labels[5] = "über_entry_item"
	}
	var b1, b2 strings.Builder
	const chunk = 200
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		b1.Reset()
		b2.Reset()
		b1.WriteString(`INSERT INTO items (id, tenant_id, status, label, amount, qty, score) VALUES `)
		b2.WriteString(`INSERT INTO items_ref (id, tenant_id, status, label, amount, qty, score) VALUES `)
		for i := start; i < end; i++ {
			if i > start {
				b1.WriteByte(',')
				b2.WriteByte(',')
			}
			id := i + 1
			tenantLit := fmt.Sprintf("%d", (id*7)%500)
			if nullable && id%13 == 0 {
				tenantLit = "NULL"
			}
			statusLit := fmt.Sprintf("'%s'", statuses[id%len(statuses)])
			if nullable && id%11 == 0 {
				statusLit = "NULL"
			}
			labelLit := fmt.Sprintf("'%s'", labels[id%len(labels)])
			if nullable && id%17 == 0 {
				labelLit = "NULL"
			}
			cents := (id*37)%10000 - 200
			amtLit := fmt.Sprintf("%d.%02d", cents/100, func() int {
				c := cents % 100
				if c < 0 {
					return -c
				}
				return c
			}())
			if nullable && id%19 == 0 {
				amtLit = "NULL"
			}
			qtyLit := fmt.Sprintf("%d", (id%25)-5)
			if nullable && id%7 == 0 {
				qtyLit = "NULL"
			}
			scoreLit := fmt.Sprintf("%.2f", float64((id%40)-10)*0.5)
			if nullable && id%9 == 0 {
				scoreLit = "NULL"
			}
			row := fmt.Sprintf("(%d,%s,%s,%s,%s,%s,%s)", id, tenantLit, statusLit, labelLit, amtLit, qtyLit, scoreLit)
			b1.WriteString(row)
			b2.WriteString(row)
		}
		if _, err := sess.Exec(ctx, b1.String()); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert items: %v", err)
		}
		if _, err := sess.Exec(ctx, b2.String()); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert items_ref: %v", err)
		}
	}
	return db, sess
}

func assertWave13ZeroAllocs(t *testing.T, p *Prepared, oids []int32, fmts []int16, args []any, name string) {
	t.Helper()
	ctx := context.Background()
	buf := make([]byte, 0, 16384)
	eval := func() {
		var h bool
		var err error
		buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, args, nil)
		if err != nil || !h {
			t.Fatalf("%s alloc: h=%v err=%v", name, h, err)
		}
	}
	if raceDetectorEnabled() {
		return
	}
	var allocs float64
	for range 3 {
		runtime.GC()
		runtime.Gosched()
		allocs = testing.AllocsPerRun(20, eval)
		if allocs == 0 {
			break
		}
	}
	if allocs != 0 {
		t.Fatalf("%s warm allocs = %.2f, want 0", name, allocs)
	}
}

func runWave13Parity(t *testing.T, sess *Session, sql string, oids []int32, fmts []int16, args []any, checkZeroAlloc bool) {
	t.Helper()
	ctx := context.Background()
	p, err := sess.Prepare(ctx, sql)
	if err != nil {
		t.Fatalf("Prepare(%s): %v", sql, err)
	}
	defer p.Close()
	refSQL := strings.ReplaceAll(sql, "FROM items", "FROM items_ref")
	want, wantRows := encodeQueryAnyRef(t, sess, refSQL, oids, fmts, args...)
	var got []byte
	got, gotRows, handled, err := p.WriteDirectPGv3(ctx, got[:0], oids, fmts, args, nil)
	if err != nil || !handled || gotRows != wantRows {
		t.Fatalf("WriteDirectPGv3(%s): handled=%v rows=%d want=%d err=%v", sql, handled, gotRows, wantRows, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("byte mismatch for %s:\n got=%q\nwant=%q", sql, got[:min(len(got), 160)], want[:min(len(want), 160)])
	}
	if checkZeroAlloc {
		assertWave13ZeroAllocs(t, p, oids, fmts, args, sql)
	}
}

func assertWave13Fallback(t *testing.T, sess *Session, sql string, oids []int32, fmts []int16, args []any) {
	t.Helper()
	ctx := context.Background()
	p, err := sess.Prepare(ctx, sql)
	if err != nil {
		t.Fatalf("Prepare(%s): %v", sql, err)
	}
	defer p.Close()
	_, _, handled, err := p.WriteDirectPGv3(ctx, nil, oids, fmts, args, nil)
	if err != nil {
		t.Fatalf("WriteDirectPGv3(%s) err: %v", sql, err)
	}
	if handled {
		t.Fatalf("expected fallback (handled=false) for %s", sql)
	}
}

func TestDurableColumnarWave13ConditionalFilterInStrKeyset(t *testing.T) {
	i8 := pgDirectOIDInt8
	f8 := pgDirectOIDFloat8
	txt := pgDirectOIDText
	num := pgDirectOIDNumeric
	binFmt := []int16{1}
	txtFmt := []int16{0}

	t.Run("ConditionalAndNullSafe", func(t *testing.T) {
		for _, nullable := range []bool{false, true} {
			name := "nonull"
			if nullable {
				name = "nullable"
			}
			t.Run(name, func(t *testing.T) {
				db, sess := setupWave13ItemsDB(t, 512, nullable, false)
				defer db.Close()
				defer sess.Close()
				cases := []struct {
					sql  string
					oids []int32
					fmts []int16
				}{
					{`SELECT id, CASE WHEN qty > 5 THEN qty * 2 WHEN qty > 0 THEN qty + 1 ELSE 0 END FROM items`, []int32{i8, i8}, binFmt},
					{`SELECT id, CASE WHEN qty > 5 THEN qty END FROM items`, []int32{i8, i8}, binFmt},
					{`SELECT id, CASE WHEN qty > 5 THEN score ELSE 1.5 END FROM items`, []int32{i8, f8}, binFmt},
					{`SELECT id, CASE tenant_id WHEN 0 THEN 100 WHEN 7 THEN 200 ELSE qty END FROM items`, []int32{i8, i8}, binFmt},
					{`SELECT id, COALESCE(qty, 0), COALESCE(qty, tenant_id, -1), COALESCE(score, 0.5) FROM items`, []int32{i8, i8, i8, f8}, binFmt},
					{`SELECT id, COALESCE(NULL, qty), NULLIF(qty, 0), NULLIF(qty, NULL), NULLIF(NULL, 5) FROM items`, []int32{i8, i8, i8, i8, i8}, binFmt},
					{`SELECT id, LEAST(qty, 5), GREATEST(qty, 0), LEAST(qty, tenant_id), GREATEST(score, 2.5) FROM items`, []int32{i8, i8, i8, i8, f8}, binFmt},
					{`SELECT id, LEAST(NULL, qty), GREATEST(qty, NULL) FROM items`, []int32{i8, i8, i8}, binFmt},
					{`SELECT id, qty FROM items WHERE qty IS DISTINCT FROM 5`, []int32{i8, i8}, binFmt},
					{`SELECT id, qty FROM items WHERE qty IS NOT DISTINCT FROM 5`, []int32{i8, i8}, binFmt},
					{`SELECT id, qty FROM items WHERE qty IS DISTINCT FROM NULL`, []int32{i8, i8}, binFmt},
					{`SELECT id, score FROM items WHERE score IS DISTINCT FROM 0.0`, []int32{i8, f8}, binFmt},
					{`SELECT id, score FROM items WHERE score IS NOT DISTINCT FROM NULL`, []int32{i8, f8}, binFmt},
					{`SELECT id, qty FROM items WHERE COALESCE(qty, 3) >= 4 AND (qty + 1) IS NOT NULL`, []int32{i8, i8}, binFmt},
				}
				for _, tc := range cases {
					runWave13Parity(t, sess, tc.sql, tc.oids, tc.fmts, nil, true)
				}
			})
		}
	})

	t.Run("FilteredAggregates", func(t *testing.T) {
		db, sess := setupWave13ItemsDB(t, 512, true, false)
		defer db.Close()
		defer sess.Close()
		cases := []struct {
			sql  string
			oids []int32
			fmts []int16
		}{
			{`SELECT COUNT(*) FILTER (WHERE status = 'active'), COUNT(qty) FILTER (WHERE status = 'active'), SUM(qty) FILTER (WHERE status = 'active'), MIN(qty) FILTER (WHERE status = 'active'), MAX(qty) FILTER (WHERE status = 'active') FROM items`, []int32{i8, i8, i8, i8, i8}, binFmt},
			{`SELECT AVG(qty) FILTER (WHERE status = 'active'), SUM(score) FILTER (WHERE qty > 2), MIN(score) FILTER (WHERE qty > 2), MAX(score) FILTER (WHERE qty > 2), AVG(score) FILTER (WHERE qty > 2) FROM items`, []int32{f8, f8, f8, f8, f8}, binFmt},
			{`SELECT COUNT(*) FILTER (WHERE qty > 999999), COUNT(qty) FILTER (WHERE qty > 999999), SUM(qty) FILTER (WHERE qty > 999999), MIN(qty) FILTER (WHERE qty > 999999), MAX(qty) FILTER (WHERE qty > 999999) FROM items`, []int32{i8, i8, i8, i8, i8}, binFmt},
			{`SELECT SUM(CASE WHEN status = 'active' THEN qty ELSE 0 END), SUM(CASE status WHEN 'active' THEN qty WHEN 'pending' THEN qty * 2 ELSE 0 END) FROM items`, []int32{i8, i8}, binFmt},
			{`SELECT SUM(qty + 1) FILTER (WHERE status = 'active') FROM items`, []int32{i8}, binFmt},
		}
		for _, tc := range cases {
			runWave13Parity(t, sess, tc.sql, tc.oids, tc.fmts, nil, true)
		}

		// Real VCLF TypeDecimal filtered aggregates (SUM/MIN/MAX).
		dbD, sessD := setupBoolDecimalDB(t, 512, true)
		defer dbD.Close()
		defer sessD.Close()
		ctx := context.Background()
		decAggSQL := `SELECT SUM(amount) FILTER (WHERE is_active = true), MIN(amount) FILTER (WHERE is_active = true), MAX(amount) FILTER (WHERE is_active = true) FROM bd`
		pD, err := sessD.Prepare(ctx, decAggSQL)
		if err != nil {
			t.Fatal(err)
		}
		defer pD.Close()
		decOIDs := []int32{num, num, num}
		wantD, wantDRows := encodeQueryAnyRef(t, sessD, strings.ReplaceAll(decAggSQL, "FROM bd", "FROM bd_ref"), decOIDs, txtFmt)
		gotD, gotDRows, hD, errD := pD.WriteDirectPGv3(ctx, nil, decOIDs, txtFmt, nil, nil)
		if errD != nil || !hD || gotDRows != wantDRows || !bytes.Equal(gotD, wantD) {
			t.Fatalf("dec filtered agg: h=%v rows=%d/%d err=%v got=%q want=%q", hD, gotDRows, wantDRows, errD, gotD, wantD)
		}
		assertWave13ZeroAllocs(t, pD, decOIDs, txtFmt, nil, decAggSQL)

		// Empty table: COUNT(*) FILTER -> 0, SUM/MIN/MAX -> NULL.
		// (sc.table is nil until first insert, so skip warm zero-alloc check.)
		dbE, sessE := setupWave13ItemsDB(t, 0, true, false)
		defer dbE.Close()
		defer sessE.Close()
		runWave13Parity(t, sessE,
			`SELECT COUNT(*) FILTER (WHERE qty > 0), SUM(qty) FILTER (WHERE qty > 0), MIN(qty) FILTER (WHERE qty > 0), MAX(qty) FILTER (WHERE qty > 0) FROM items`,
			[]int32{i8, i8, i8, i8}, binFmt, nil, false)
	})

	t.Run("InAndAnyAll", func(t *testing.T) {
		db, sess := setupWave13ItemsDB(t, 512, true, false)
		defer db.Close()
		defer sess.Close()
		dbNN, sessNN := setupWave13ItemsDB(t, 512, false, false)
		defer dbNN.Close()
		defer sessNN.Close()

		var largeIDs []string
		for i := 0; i < 120; i++ {
			v := int64(i * 4)
			largeIDs = append(largeIDs, fmt.Sprintf("%d", v))
		}
		largeIn := strings.Join(largeIDs, ",")
		// Use 32 spread values for JSON array param oracle (within vibejson buffer limits).
		var paramIDs []string
		paramSlice := make([]int64, 32)
		for i := range paramSlice {
			v := int64(i * 11)
			paramSlice[i] = v
			paramIDs = append(paramIDs, fmt.Sprintf("%d", v))
		}
		paramJSON := "[" + strings.Join(paramIDs, ",") + "]"

		cases := []struct {
			sess *Session
			sql  string
			oids []int32
			fmts []int16
			args []any
		}{
			{sess, `SELECT id, qty FROM items WHERE qty IN (-5, 0, 3, 7, 12)`, []int32{i8, i8}, binFmt, nil},
			{sess, `SELECT id, qty FROM items WHERE qty NOT IN (-5, 0, 3, 7, 12)`, []int32{i8, i8}, binFmt, nil},
			{sess, fmt.Sprintf(`SELECT id, tenant_id FROM items WHERE tenant_id IN (%s)`, largeIn), []int32{i8, i8}, binFmt, nil},
			{sess, fmt.Sprintf(`SELECT id, tenant_id FROM items WHERE tenant_id NOT IN (%s)`, largeIn), []int32{i8, i8}, binFmt, nil},
			{sess, fmt.Sprintf(`SELECT id, tenant_id FROM items WHERE tenant_id = ANY(ARRAY[%s])`, largeIn), []int32{i8, i8}, binFmt, nil},
			{sess, fmt.Sprintf(`SELECT id, tenant_id FROM items WHERE tenant_id != ALL(ARRAY[%s])`, largeIn), []int32{i8, i8}, binFmt, nil},
			{sess, `SELECT id, tenant_id FROM items WHERE tenant_id = ANY($1)`, []int32{i8, i8}, binFmt, []any{paramJSON}},
			{sess, `SELECT id, tenant_id FROM items WHERE tenant_id != ALL($1)`, []int32{i8, i8}, binFmt, []any{paramJSON}},
			{sess, `SELECT id, status FROM items WHERE status IN ('active','pending','closed','hold','draft','queued','paused','archived')`, []int32{i8, txt}, txtFmt, nil},
			{sessNN, `SELECT id, label FROM items WHERE label IN ('Alpha_Pre_Item_One','Gamma-Exact','zeta_plain_entry','theta_item_08','iota_item_09','kappa_item_10','lambda_item_11','mu_item_12','nu_item_13','xi_item_14','omicron_item_15','pi_item_16')`, []int32{i8, txt}, txtFmt, nil},
			{sessNN, `SELECT id, label FROM items WHERE label NOT IN ('Alpha_Pre_Item_One','Gamma-Exact','zeta_plain_entry','theta_item_08','iota_item_09','kappa_item_10','lambda_item_11','mu_item_12','nu_item_13','xi_item_14','omicron_item_15','pi_item_16')`, []int32{i8, txt}, txtFmt, nil},
			{sess, fmt.Sprintf(`SELECT COUNT(*) FILTER (WHERE tenant_id IN (%s)) FROM items`, largeIn), []int32{i8}, binFmt, nil},
		}
		for _, tc := range cases {
			runWave13Parity(t, tc.sess, tc.sql, tc.oids, tc.fmts, tc.args, true)
		}

		// Real VCLF TypeDecimal IN / NOT IN.
		dbD, sessD := setupBoolDecimalDB(t, 512, true)
		defer dbD.Close()
		defer sessD.Close()
		ctx := context.Background()
		for _, decQ := range []string{
			`SELECT id, amount FROM bd WHERE amount IN (1.00, 2.50, 5.25, 10.00, 15.75)`,
			`SELECT id, amount FROM bd WHERE amount NOT IN (1.00, 2.50, 5.25, 10.00, 15.75)`,
		} {
			pD, err := sessD.Prepare(ctx, decQ)
			if err != nil {
				t.Fatal(err)
			}
			wantD, wantDRows := encodeQueryAnyRef(t, sessD, strings.ReplaceAll(decQ, "FROM bd", "FROM bd_ref"), []int32{i8, num}, txtFmt)
			gotD, gotDRows, hD, errD := pD.WriteDirectPGv3(ctx, nil, []int32{i8, num}, txtFmt, nil, nil)
			if errD != nil || !hD || gotDRows != wantDRows || !bytes.Equal(gotD, wantD) {
				pD.Close()
				t.Fatalf("dec IN (%s): h=%v rows=%d/%d err=%v", decQ, hD, gotDRows, wantDRows, errD)
			}
			assertWave13ZeroAllocs(t, pD, []int32{i8, num}, txtFmt, nil, decQ)
			pD.Close()
		}

		// Verify raw []int64 slice param directly matches JSON array oracle and runs 0 allocs.
		anySQL := `SELECT id, tenant_id FROM items WHERE tenant_id = ANY($1)`
		wantAny, wantAnyRows := encodeQueryAnyRef(t, sess, `SELECT id, tenant_id FROM items_ref WHERE tenant_id = ANY($1)`, []int32{i8, i8}, binFmt, paramJSON)
		pAny, err := sess.Prepare(ctx, anySQL)
		if err != nil {
			t.Fatal(err)
		}
		defer pAny.Close()
		gotAny, gotAnyRows, hAny, errAny := pAny.WriteDirectPGv3(ctx, nil, []int32{i8, i8}, binFmt, []any{paramSlice}, nil)
		if errAny != nil || !hAny || gotAnyRows != wantAnyRows || !bytes.Equal(gotAny, wantAny) {
			t.Fatalf("raw []int64 ANY: h=%v rows=%d/%d err=%v", hAny, gotAnyRows, wantAnyRows, errAny)
		}
		assertWave13ZeroAllocs(t, pAny, []int32{i8, i8}, binFmt, []any{paramSlice}, "raw_slice_ANY")

		// Fallbacks for NULL in IN/NOT IN list and empty slice param.
		assertWave13Fallback(t, sess, `SELECT id, qty FROM items WHERE qty IN (1, 2, NULL)`, []int32{i8, i8}, binFmt, nil)
		assertWave13Fallback(t, sess, `SELECT id, qty FROM items WHERE qty NOT IN (1, 2, NULL)`, []int32{i8, i8}, binFmt, nil)
		assertWave13Fallback(t, sess, `SELECT id, tenant_id FROM items WHERE tenant_id = ANY($1)`, []int32{i8, i8}, binFmt, []any{[]int64{}})
		// Wave E: >8-string IN on nullable columns runs natively via OpStrViewHashProbe with 0 allocs warm.
		runWave13Parity(t, sess, `SELECT id, label FROM items WHERE label IN ('a','b','c','d','e','f','g','h','i','j')`, []int32{i8, txt}, txtFmt, nil, true)
	})

	t.Run("StringMatchingAndASCIIGuard", func(t *testing.T) {
		dbA, sessA := setupWave13ItemsDB(t, 512, true, false)
		defer dbA.Close()
		defer sessA.Close()
		oids := []int32{i8, txt}
		cases := []struct {
			sql  string
			args []any
		}{
			{`SELECT id, label FROM items WHERE label LIKE 'Alpha%'`, nil},
			{`SELECT id, label FROM items WHERE label LIKE '%SUB%'`, nil},
			{`SELECT id, label FROM items WHERE label LIKE '%'`, nil},
			{`SELECT id, label FROM items WHERE label ILIKE 'gamma-exact'`, nil},
			{`SELECT id, label FROM items WHERE label ILIKE 'alpha%'`, nil},
			{`SELECT id, label FROM items WHERE label ILIKE '%sub%'`, nil},
			{`SELECT id, label FROM items WHERE label NOT ILIKE '%sub%'`, nil},
			{`SELECT id, label FROM items WHERE label ILIKE $1`, []any{"ALPHA%"}},
			{`SELECT id, label FROM items WHERE LOWER(label) LIKE 'alpha%'`, nil},
			{`SELECT id, label FROM items WHERE LOWER(label) LIKE '%sub%'`, nil},
			{`SELECT id, label FROM items WHERE LOWER(label) = 'gamma-exact'`, nil},
		}
		for _, tc := range cases {
			runWave13Parity(t, sessA, tc.sql, oids, txtFmt, tc.args, true)
		}
		assertWave13Fallback(t, sessA, `SELECT id, label FROM items WHERE label ILIKE 'gamma_exact'`, oids, txtFmt, nil)
		assertWave13Fallback(t, sessA, `SELECT id, label FROM items WHERE LOWER(label) LIKE 'ALPHA%'`, oids, txtFmt, nil)
		assertWave13Fallback(t, sessA, `SELECT id, label FROM items WHERE label ILIKE '%é%'`, oids, txtFmt, nil)
		assertWave13Fallback(t, sessA, `SELECT id, label FROM items WHERE label LIKE '%Exact'`, oids, txtFmt, nil)
		assertWave13Fallback(t, sessA, `SELECT id, label FROM items WHERE label ILIKE $1`, oids, txtFmt, []any{"café%"})
		assertWave13Fallback(t, sessA, `SELECT id, label FROM items WHERE label ILIKE $1`, oids, txtFmt, []any{"gamma-exact"})

		// Non-ASCII column MUST fall back for case-insensitive ops, while LIKE '%sub%' stays JIT.
		dbU, sessU := setupWave13ItemsDB(t, 512, true, true)
		defer dbU.Close()
		defer sessU.Close()
		runWave13Parity(t, sessU, `SELECT id, label FROM items WHERE label LIKE '%fé%'`, oids, txtFmt, nil, true)
		assertWave13Fallback(t, sessU, `SELECT id, label FROM items WHERE label ILIKE 'caf%'`, oids, txtFmt, nil)
		assertWave13Fallback(t, sessU, `SELECT id, label FROM items WHERE label ILIKE 'alpha%'`, oids, txtFmt, nil)
		assertWave13Fallback(t, sessU, `SELECT id, label FROM items WHERE LOWER(label) LIKE 'caf%'`, oids, txtFmt, nil)
	})

	t.Run("KeysetRowValueTuple", func(t *testing.T) {
		db, sess := setupWave13ItemsDB(t, 512, true, false)
		defer db.Close()
		defer sess.Close()
		oids := []int32{i8, i8, i8}
		args := []any{int64(250), int64(200)}
		for _, op := range []string{">", ">=", "<", "<="} {
			q := fmt.Sprintf(`SELECT id, tenant_id, qty FROM items WHERE (tenant_id, id) %s ($1, $2)`, op)
			runWave13Parity(t, sess, q, oids, binFmt, args, true)
		}
	})
}

func BenchmarkDurableColumnarWave13(b *testing.B) {
	ctx := context.Background()
	db, sess := setupWave13ItemsDB(b, 20_000, true, false)
	defer db.Close()
	defer sess.Close()

	var largeIDs []string
	for i := 0; i < 200; i++ {
		largeIDs = append(largeIDs, fmt.Sprintf("%d", i*2))
	}
	largeIn := strings.Join(largeIDs, ",")

	i8 := pgDirectOIDInt8
	f8 := pgDirectOIDFloat8
	txt := pgDirectOIDText
	binFmt := []int16{1}
	txtFmt := []int16{0}

	benches := []struct {
		name string
		sql  string
		oids []int32
		fmts []int16
		args []any
	}{
		{
			name: "CaseCoalesceFilterAgg",
			sql:  `SELECT COUNT(*) FILTER (WHERE status = 'active'), SUM(CASE WHEN qty > 0 THEN COALESCE(qty, 0) ELSE 0 END), SUM(score) FILTER (WHERE qty >= 2) FROM items`,
			oids: []int32{i8, i8, f8},
			fmts: binFmt,
		},
		{
			name: "LargeIntIn200",
			sql:  fmt.Sprintf(`SELECT COUNT(*) FROM items WHERE tenant_id IN (%s)`, largeIn),
			oids: []int32{i8},
			fmts: binFmt,
		},
		{
			name: "ILikeContains",
			sql:  `SELECT id, label FROM items WHERE label ILIKE '%sub%'`,
			oids: []int32{i8, txt},
			fmts: txtFmt,
		},
		{
			name: "KeysetTuple",
			sql:  `SELECT id, tenant_id, qty FROM items WHERE (tenant_id, id) > ($1, $2)`,
			oids: []int32{i8, i8, i8},
			fmts: binFmt,
			args: []any{int64(250), int64(5000)},
		},
	}

	for _, bc := range benches {
		b.Run(bc.name+"/WriteDirectPGv3JIT", func(b *testing.B) {
			p, err := sess.Prepare(ctx, bc.sql)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			buf := make([]byte, 0, 1<<20)
			var h bool
			buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], bc.oids, bc.fmts, bc.args, nil)
			if err != nil || !h {
				b.Fatalf("warmup failed: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], bc.oids, bc.fmts, bc.args, nil)
				if err != nil || !h {
					b.Fatalf("eval failed: h=%v err=%v", h, err)
				}
			}
		})
		b.Run(bc.name+"/QueryScan", func(b *testing.B) {
			refSQL := strings.ReplaceAll(bc.sql, "FROM items", "FROM items_ref")
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _ = encodeQueryAnyRef(b, sess, refSQL, bc.oids, bc.fmts, bc.args...)
			}
		})
	}
}

func setupWireBinBoolOrdersDB(tb testing.TB, rows int, nullable bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "wirebinbool.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("session: %v", err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE orders_bool (
		id BIGINT PRIMARY KEY,
		amount BIGINT,
		price DOUBLE PRECISION,
		paid BOOLEAN
	) USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create: %v", err)
	}
	const chunk = 64
	var buf bytes.Buffer
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		buf.Reset()
		buf.WriteString(`INSERT INTO orders_bool (id, amount, price, paid) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				buf.WriteByte(',')
			}
			amt := fmt.Sprintf("%d", (id*37)%100000)
			pr := fmt.Sprintf("%.2f", float64(id)*1.25)
			pd := "false"
			if id%2 == 0 {
				pd = "true"
			}
			if nullable && id%11 == 0 {
				amt = "NULL"
			}
			if nullable && id%5 == 0 {
				pr = "NULL"
			}
			if nullable && id%7 == 0 {
				pd = "NULL"
			}
			fmt.Fprintf(&buf, "(%d, %s, %s, %s)", id, amt, pr, pd)
		}
		if _, err := sess.Exec(ctx, buf.String()); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert %d..%d: %v", start, end, err)
		}
	}
	return db, sess
}

func TestDurableWireBinaryBoolParityAndZeroAlloc(t *testing.T) {
	specs := []exprjit.WireColSpec{
		{Kind: exprjit.WireColInt64, ColIdx: 0},
		{Kind: exprjit.WireColInt64, ColIdx: 1},
		{Kind: exprjit.WireColFloat64, ColIdx: 2},
		{Kind: exprjit.WireColBool, ColIdx: 3},
	}
	wb, err := query.SharedExprJIT().CompileWire(specs)
	if err != nil || wb == nil {
		t.Fatalf("CompileWire(bool): %v", err)
	}
	if exprjit.NativeJITSupported() && (runtime.GOARCH == "arm64" || runtime.GOARCH == "amd64") && !wb.IsNative() {
		t.Fatalf("expected native CompileWire encoder for WireColBool on %s", runtime.GOARCH)
	}
	ctx := context.Background()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDBool}
	fmts := []int16{1}
	qRange := `SELECT id, amount, price, paid FROM orders_bool WHERE id >= $1 AND id <= $2`
	qSel := `SELECT id, amount, price, paid FROM orders_bool WHERE amount > $1`

	for _, nullable := range []bool{false, true} {
		name := "nonnull"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			db, sess := setupWireBinBoolOrdersDB(t, 300, nullable)
			defer db.Close()
			defer sess.Close()

			pRange, err := sess.Prepare(ctx, qRange)
			if err != nil {
				t.Fatal(err)
			}
			defer pRange.Close()
			var buf []byte
			for _, rng := range [][2]int64{{1, 128}, {65, 192}, {4, 70}, {66, 140}} {
				want, wantRows := encodeQueryAnyRef(t, sess, qRange, oids, fmts, rng[0], rng[1])
				var gotRows int64
				var handled bool
				buf, gotRows, handled, err = pRange.WriteDirectPGv3Int64(ctx, buf[:0], oids, fmts, rng, 2, nil)
				if err != nil || !handled || gotRows != wantRows || !bytes.Equal(buf, want) {
					t.Fatalf("range %v: handled=%v rows=%d want=%d err=%v eq=%v", rng, handled, gotRows, wantRows, err, bytes.Equal(buf, want))
				}
			}

			// Warm 0 allocs/op on 64-aligned native WireColBool range.
			buf = make([]byte, 0, 8192)
			if _, _, h, err := pRange.WriteDirectPGv3Int64(ctx, buf[:0], oids, fmts, [2]int64{1, 128}, 2, nil); err != nil || !h {
				t.Fatalf("warmup range: h=%v err=%v", h, err)
			}
			assertZeroAllocs(t, "WireColBool range", 100, func() {
				var h bool
				var werr error
				buf, _, h, werr = pRange.WriteDirectPGv3Int64(ctx, buf[:0], oids, fmts, [2]int64{1, 128}, 2, nil)
				if werr != nil || !h {
					t.Fatalf("alloc range: h=%v err=%v", h, werr)
				}
			})

			// Selective scan with WireColBool.
			pSel, err := sess.Prepare(ctx, qSel)
			if err != nil {
				t.Fatal(err)
			}
			defer pSel.Close()
			want, wantRows := encodeQueryAnyRef(t, sess, qSel, oids, fmts, int64(50000))
			var got []byte
			buf, gotRows, handled, err := pSel.WriteDirectPGv3(ctx, buf[:0], oids, fmts, []any{int64(50000)}, func(b []byte) error {
				got = append(got, b...)
				return nil
			})
			got = append(got, buf...)
			if err != nil || !handled || gotRows != wantRows || !bytes.Equal(got, want) {
				t.Fatalf("selective mismatch: handled=%v rows=%d want=%d err=%v eq=%v", handled, gotRows, wantRows, err, bytes.Equal(got, want))
			}
		})
	}
}

func BenchmarkDurablePKRangeWireBinaryInt8Float8Bool(b *testing.B) {
	ctx := context.Background()
	db, sess := setupWireBinBoolOrdersDB(b, 50_000, false)
	defer db.Close()
	defer sess.Close()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt8, pgDirectOIDFloat8, pgDirectOIDBool}
	fmts := []int16{1}
	q := `SELECT id, amount, price, paid FROM orders_bool WHERE id >= $1 AND id <= $2`
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()

	for _, span := range []int64{100, 500} {
		rng := [2]int64{1, span}
		buf := make([]byte, 0, int(span)*64)
		b.Run(fmt.Sprintf("span=%d/CompileWireBinary", span), func(b *testing.B) {
			if _, _, h, err := p.WriteDirectPGv3Int64(ctx, buf[:0], oids, fmts, rng, 2, nil); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var h bool
				var werr error
				buf, _, h, werr = p.WriteDirectPGv3Int64(ctx, buf[:0], oids, fmts, rng, 2, nil)
				if werr != nil || !h {
					b.Fatalf("exec: h=%v err=%v", h, werr)
				}
			}
		})
		b.Run(fmt.Sprintf("span=%d/GoAppendRow", span), func(b *testing.B) {
			cc := p.statement.directRead().col
			if !cc.ensure(p.statement.directRead().table) {
				b.Fatal("cache ensure failed")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				out := buf[:0]
				for row := range int(span) {
					var ok bool
					out, ok = cc.appendRow(out, row, oids, fmts)
					if !ok {
						b.Fatal("appendRow failed")
					}
				}
				buf = out
			}
		})
	}
}

func encodeQueryWave14Ref(tb testing.TB, sess *Session, q string, oids []int32, fmts []int16, args ...any) ([]byte, int64) {
	tb.Helper()
	rows, err := sess.Query(context.Background(), q, args...)
	if err != nil {
		tb.Fatalf("Query(%s): %v", q, err)
	}
	defer rows.Close()
	var out []byte
	var cnt int64
	for rows.Next() {
		var rs int
		out, rs = pgv3enc.BeginDataRow(out, uint16(len(oids)))
		for i, oid := range oids {
			cell := rows.Cell(i)
			if cell.IsNull() {
				out = pgv3enc.AppendNull(out)
				continue
			}
			fc := pgDirectFormatFor(fmts, i)
			switch oid {
			case pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2:
				v, _ := cell.Int64()
				out, _ = appendPGDirectInt64(out, v, oid, fc)
			case pgDirectOIDFloat8:
				v, _ := cell.Float64()
				out, _ = appendPGDirectFloat64(out, v, oid, fc)
			case pgDirectOIDText, pgDirectOIDDate:
				s, _ := cell.Text()
				out = pgv3enc.AppendBytes(out, []byte(s))
			case pgDirectOIDTimestamp, pgDirectOIDTimestamptz:
				s, _ := cell.Text()
				out = appendPGDirectTimestampText(out, []byte(s), oid == pgDirectOIDTimestamptz)
			case pgDirectOIDUUID:
				s, _ := cell.Text()
				out, _ = appendPGDirectUUID(out, []byte(s), fc)
			case pgDirectOIDBool:
				b, _ := cell.Bool()
				out, _ = appendPGDirectBool(out, b, oid, fc)
			}
		}
		out = pgv3enc.FinishDataRow(out, rs)
		cnt++
	}
	return out, cnt
}

func setupWave14EventsDB(tb testing.TB, rows int, nullable bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "events_w14.vdb"))
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("session: %v", err)
	}
	ddls := []string{
		`CREATE TABLE events (
			id BIGINT PRIMARY KEY,
			tenant_id BIGINT,
			entity_id UUID,
			created_at TIMESTAMPTZ,
			updated_at TIMESTAMP,
			event_date DATE,
			score DOUBLE PRECISION
		) USING columnar`,
		`CREATE TABLE events_ref (
			id BIGINT PRIMARY KEY,
			tenant_id BIGINT,
			entity_id UUID,
			created_at TIMESTAMPTZ,
			updated_at TIMESTAMP,
			event_date DATE,
			score DOUBLE PRECISION
		)`,
	}
	for _, ddl := range ddls {
		if _, err := sess.Exec(ctx, ddl); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("ddl: %v", err)
		}
	}
	if rows == 0 {
		return db, sess
	}
	edgeTS := []string{
		"1969-12-30T23:59:59.999999Z",
		"1969-12-31T23:59:59.000000Z",
		"1969-12-31T23:59:59.999999Z",
		"1970-01-01T00:00:00.000000Z",
		"1970-01-01T00:00:00.000001Z",
		"2024-06-15T12:00:00.000000+02:00",
		"2024-06-15T05:00:00.500000-05:00",
		"2024-06-15T10:30:45.123456Z",
	}
	edgeDates := []string{
		"1969-12-30",
		"1969-12-31",
		"1970-01-01",
		"2024-06-14",
		"2024-06-15",
		"2024-06-16",
	}
	edgeUUIDs := []string{
		"00000000-0000-0000-0000-000000000000",
		"00000000-0000-0000-0000-000000000001",
		"7fffffff-ffff-ffff-ffff-ffffffffffff",
		"80000000-0000-0000-0000-000000000000",
		"80000000-0000-0000-0000-000000000001",
		"80000000-0000-0000-0000-00000000ffff",
		"ffffffff-ffff-ffff-ffff-ffffffffffff",
	}
	var b1, b2 strings.Builder
	const chunk = 200
	baseSec := int64(1718409600) // 2024-06-15T00:00:00Z
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		b1.Reset()
		b2.Reset()
		b1.WriteString(`INSERT INTO events (id, tenant_id, entity_id, created_at, updated_at, event_date, score) VALUES `)
		b2.WriteString(`INSERT INTO events_ref (id, tenant_id, entity_id, created_at, updated_at, event_date, score) VALUES `)
		for i := start; i < end; i++ {
			if i > start {
				b1.WriteByte(',')
				b2.WriteByte(',')
			}
			id := i + 1
			tenantLit := fmt.Sprintf("%d", (id*7)%100)
			var uLit, tsLit, localLit, dateLit string
			if i < len(edgeUUIDs) {
				uLit = "'" + edgeUUIDs[i] + "'"
			} else {
				uHi := uint64(id) * 0x9e3779b97f4a7c15
				uLo := uint64(id)*0xbf58476d1ce4e5b9 ^ 0x123456789abcdef0
				uLit = fmt.Sprintf("'%08x-%04x-%04x-%04x-%012x'",
					uint32(uHi>>32), uint16(uHi>>16), uint16(uHi), uint16(uLo>>48), uLo&0xffffffffffff)
			}
			if i < len(edgeTS) {
				tsLit = "'" + edgeTS[i] + "'"
				localLit = "'" + edgeTS[i] + "'"
			} else {
				off := int64(i%172800) - 3600
				usec := int64((i * 137) % 1_000_000)
				sec := baseSec + off
				d := sec / 86400
				rem := sec % 86400
				if rem < 0 {
					rem += 86400
					d--
				}
				hh := rem / 3600
				mm := (rem % 3600) / 60
				ss := rem % 60
				dayOff := int(d - 19889) // 2024-06-15 is day 19889
				mo, dd := 6, 15+dayOff
				if dd < 1 {
					mo, dd = 5, 31+dd
				} else if dd > 30 {
					mo, dd = 7, dd-30
				}
				tsLit = fmt.Sprintf("'2024-%02d-%02dT%02d:%02d:%02d.%06dZ'", mo, dd, hh, mm, ss, usec)
				if i%5 == 0 {
					localLit = fmt.Sprintf("'2024-%02d-%02d %02d:%02d:%02d.%06d+02:00'", mo, dd, hh, mm, ss, usec)
				} else {
					localLit = tsLit
				}
			}
			if i < len(edgeDates) {
				dateLit = "'" + edgeDates[i] + "'"
			} else {
				day := 1 + (i % 28)
				dateLit = fmt.Sprintf("'2024-06-%02d'", day)
			}
			scoreLit := fmt.Sprintf("%.2f", float64((id%50)-10)*0.5)
			if nullable && id%11 == 0 {
				uLit = "NULL"
			}
			if nullable && id%13 == 0 {
				tsLit = "NULL"
			}
			if nullable && id%17 == 0 {
				localLit = "NULL"
			}
			if nullable && id%19 == 0 {
				dateLit = "NULL"
			}
			row := fmt.Sprintf("(%d,%s,%s,%s,%s,%s,%s)", id, tenantLit, uLit, tsLit, localLit, dateLit, scoreLit)
			b1.WriteString(row)
			b2.WriteString(row)
		}
		if _, err := sess.Exec(ctx, b1.String()); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert events: %v", err)
		}
		if _, err := sess.Exec(ctx, b2.String()); err != nil {
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert events_ref: %v", err)
		}
	}
	return db, sess
}

func runWave14Parity(t *testing.T, sess *Session, sql string, oids []int32, fmts []int16, args []any, checkZeroAlloc bool) *Prepared {
	t.Helper()
	ctx := context.Background()
	p, err := sess.Prepare(ctx, sql)
	if err != nil {
		t.Fatalf("Prepare(%s): %v", sql, err)
	}
	refSQL := strings.ReplaceAll(sql, "FROM events", "FROM events_ref")
	want, wantRows := encodeQueryWave14Ref(t, sess, refSQL, oids, fmts, args...)
	var got []byte
	got, gotRows, handled, err := p.WriteDirectPGv3(ctx, got[:0], oids, fmts, args, nil)
	if err != nil || !handled || gotRows != wantRows {
		p.Close()
		t.Fatalf("WriteDirectPGv3(%s): handled=%v rows=%d want=%d err=%v", sql, handled, gotRows, wantRows, err)
	}
	if !bytes.Equal(got, want) {
		p.Close()
		t.Fatalf("byte mismatch for %s:\n got=%q\nwant=%q", sql, got[:min(len(got), 160)], want[:min(len(want), 160)])
	}
	if checkZeroAlloc {
		assertWave13ZeroAllocs(t, p, oids, fmts, args, sql)
	}
	return p
}

func TestDurableColumnarWave14TemporalUUID(t *testing.T) {
	ctx := context.Background()
	i8 := pgDirectOIDInt8
	f8 := pgDirectOIDFloat8
	dt := pgDirectOIDDate
	ts := pgDirectOIDTimestamp
	tstz := pgDirectOIDTimestamptz
	uuidOID := pgDirectOIDUUID
	txtFmt := []int16{0}
	binFmt := []int16{1}

	db, sess := setupWave14EventsDB(t, 512, true)
	defer db.Close()
	defer sess.Close()
	// Pin session clock deterministically for NOW() / CURRENT_TIMESTAMP parity.
	pinnedMicros := int64(1718452800_500000) // 2024-06-15T12:00:00.500000Z
	sess.SetClock(query.Clock{Transaction: pinnedMicros, Statement: pinnedMicros})

	t.Run("TemporalParityAndZeroAlloc", func(t *testing.T) {
		cases := []struct {
			sql  string
			oids []int32
			args []any
		}{
			{`SELECT id, created_at FROM events WHERE created_at = '2024-06-15T10:00:00.000000Z'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at != '2024-06-15T10:00:00.000000Z'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at < '1970-01-01T00:00:00.000001Z'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at <= '1969-12-31T23:59:59.999999Z'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at > '2024-06-15T12:00:00+02:00'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at >= '2024-06-15T05:00:00.500000-05:00'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at BETWEEN '1969-12-31T00:00:00Z' AND '1970-01-01T00:00:00Z'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at BETWEEN $1 AND $2`, []int32{i8, tstz}, []any{"2024-06-15T00:00:00Z", "2024-06-15T00:05:00Z"}},
			{`SELECT id, created_at FROM events WHERE created_at IN ('1969-12-31T23:59:59.999999Z', '1970-01-01T00:00:00Z', '2024-06-15T10:00:00Z')`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at NOT IN ('1969-12-31T23:59:59.999999Z', '1970-01-01T00:00:00Z')`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at IS NULL`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at IS NOT NULL`, []int32{i8, tstz}, nil},
			{`SELECT id, updated_at FROM events WHERE updated_at >= '2024-06-15 10:00:00+02:00'`, []int32{i8, ts}, nil},
			{`SELECT id, event_date FROM events WHERE event_date < '1970-01-01'`, []int32{i8, dt}, nil},
			{`SELECT id, event_date FROM events WHERE event_date BETWEEN '2024-06-10' AND '2024-06-16'`, []int32{i8, dt}, nil},
			{`SELECT id, event_date FROM events WHERE event_date IN ('1969-12-31', '1970-01-01', '2024-06-15')`, []int32{i8, dt}, nil},
			{`SELECT id, event_date FROM events WHERE event_date IS NULL`, []int32{i8, dt}, nil},
			{`SELECT id, created_at FROM events WHERE created_at >= NOW() - INTERVAL '12 hours'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at <= CURRENT_TIMESTAMP + INTERVAL '1 day'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at >= '2024-06-15T12:00:00Z'::timestamptz - INTERVAL '2 hours'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at >= DATE_TRUNC('day', NOW())`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE DATE_TRUNC('second', created_at) = '1969-12-31T23:59:59Z'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE DATE_TRUNC('minute', created_at) = '1969-12-31T23:59:00Z'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE DATE_TRUNC('hour', created_at) = '1969-12-31T23:00:00Z'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE DATE_TRUNC('day', created_at) = '1969-12-31T00:00:00Z'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE DATE_TRUNC('day', created_at) = '1969-12-30T00:00:00Z'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE DATE_TRUNC('day', created_at) >= '2024-06-15T00:00:00Z'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE DATE_TRUNC('hour', created_at) = '2024-06-15T00:00:00Z'`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE DATE_TRUNC('hour', created_at) IS NULL`, []int32{i8, tstz}, nil},
			{`SELECT id, created_at FROM events WHERE created_at >= $1`, []int32{i8, tstz}, []any{"2024-06-15T00:00:00Z"}},
			{`SELECT id, created_at FROM events WHERE created_at = ANY($1)`, []int32{i8, tstz}, []any{`["1969-12-31T23:59:59.999999Z","1970-01-01T00:00:00.000000Z","2024-06-15T10:00:00.000000Z"]`}},
			{`SELECT id, created_at FROM events WHERE created_at != ALL($1)`, []int32{i8, tstz}, []any{`["1969-12-31T23:59:59.999999Z","1970-01-01T00:00:00.000000Z"]`}},
			{`SELECT COUNT(*) FROM events WHERE created_at >= NOW() - INTERVAL '12 hours'`, []int32{i8}, nil},
			{`SELECT COUNT(*) FROM events WHERE DATE_TRUNC('day', created_at) >= DATE_TRUNC('day', NOW())`, []int32{i8}, nil},
		}
		for _, tc := range cases {
			p := runWave14Parity(t, sess, tc.sql, tc.oids, txtFmt, tc.args, true)
			p.Close()
		}
	})

	t.Run("UUIDParityAndZeroAlloc", func(t *testing.T) {
		cases := []struct {
			sql  string
			oids []int32
			fmts []int16
			args []any
		}{
			{`SELECT id, entity_id FROM events WHERE entity_id = '80000000-0000-0000-0000-000000000000'`, []int32{i8, uuidOID}, txtFmt, nil},
			{`SELECT id, entity_id FROM events WHERE entity_id = $1`, []int32{i8, uuidOID}, []int16{0, 1}, []any{"80000000-0000-0000-0000-000000000001"}},
			{`SELECT id, entity_id FROM events WHERE entity_id != '80000000-0000-0000-0000-000000000000'`, []int32{i8, uuidOID}, txtFmt, nil},
			{`SELECT id, entity_id FROM events WHERE entity_id < '80000000-0000-0000-0000-000000000000'`, []int32{i8, uuidOID}, txtFmt, nil},
			{`SELECT id, entity_id FROM events WHERE entity_id <= '7fffffff-ffff-ffff-ffff-ffffffffffff'`, []int32{i8, uuidOID}, txtFmt, nil},
			{`SELECT id, entity_id FROM events WHERE entity_id > '80000000-0000-0000-0000-000000000000'`, []int32{i8, uuidOID}, txtFmt, nil},
			{`SELECT id, entity_id FROM events WHERE entity_id >= '80000000-0000-0000-0000-000000000001'`, []int32{i8, uuidOID}, txtFmt, nil},
			{`SELECT id, entity_id FROM events WHERE entity_id BETWEEN '7fffffff-ffff-ffff-ffff-ffffffffffff' AND '80000000-0000-0000-0000-000000000001'`, []int32{i8, uuidOID}, txtFmt, nil},
			{`SELECT id, entity_id FROM events WHERE entity_id IN ('00000000-0000-0000-0000-000000000000', '7fffffff-ffff-ffff-ffff-ffffffffffff', '80000000-0000-0000-0000-000000000000', 'ffffffff-ffff-ffff-ffff-ffffffffffff')`, []int32{i8, uuidOID}, txtFmt, nil},
			{`SELECT id, entity_id FROM events WHERE entity_id NOT IN ('00000000-0000-0000-0000-000000000000', 'ffffffff-ffff-ffff-ffff-ffffffffffff')`, []int32{i8, uuidOID}, txtFmt, nil},
			{`SELECT id, entity_id FROM events WHERE entity_id IS NULL`, []int32{i8, uuidOID}, txtFmt, nil},
			{`SELECT id, entity_id FROM events WHERE entity_id IS NOT NULL`, []int32{i8, uuidOID}, txtFmt, nil},
			{`SELECT COUNT(*) FROM events WHERE entity_id >= '80000000-0000-0000-0000-000000000000'`, []int32{i8}, binFmt, nil},
		}
		for _, tc := range cases {
			p := runWave14Parity(t, sess, tc.sql, tc.oids, tc.fmts, tc.args, true)
			p.Close()
		}
	})

	t.Run("LazySidecars", func(t *testing.T) {
		p := runWave14Parity(t, sess, `SELECT id, score FROM events WHERE score > 0`, []int32{i8, f8}, binFmt, nil, true)
		defer p.Close()
		sc := p.statement.directColumnarScan()
		for i := range sc.cache.cols {
			if sc.cache.cols[i].tsBuilt.Load() || sc.cache.cols[i].uuidBuilt {
				t.Fatalf("expected lazy sidecars unbuilt for non-temporal/UUID query, got col %d built", i)
			}
		}
	})

	t.Run("Fallbacks", func(t *testing.T) {
		// >8 UUID IN falls back cleanly (no hash-collision false positive risk).
		assertWave13Fallback(t, sess, `SELECT id, entity_id FROM events WHERE entity_id IN (
			'00000000-0000-0000-0000-000000000000','00000000-0000-0000-0000-000000000001',
			'00000000-0000-0000-0000-000000000002','00000000-0000-0000-0000-000000000003',
			'00000000-0000-0000-0000-000000000004','00000000-0000-0000-0000-000000000005',
			'00000000-0000-0000-0000-000000000006','00000000-0000-0000-0000-000000000007',
			'00000000-0000-0000-0000-000000000008')`, []int32{i8, uuidOID}, txtFmt, nil)
		// Unsupported DATE_TRUNC unit and DATE column.
		assertWave13Fallback(t, sess, `SELECT id, created_at FROM events WHERE DATE_TRUNC('month', created_at) = '2024-06-01T00:00:00Z'`, []int32{i8, tstz}, txtFmt, nil)
		assertWave13Fallback(t, sess, `SELECT id, event_date FROM events WHERE DATE_TRUNC('day', event_date) = '2024-06-15T00:00:00Z'`, []int32{i8, dt}, txtFmt, nil)
		// NULL in IN list.
		assertWave13Fallback(t, sess, `SELECT id, created_at FROM events WHERE created_at IN ('2024-06-15T00:00:00Z', NULL)`, []int32{i8, tstz}, txtFmt, nil)
		// Invalid/infinity params.
		assertWave13Fallback(t, sess, `SELECT id, created_at FROM events WHERE created_at > $1`, []int32{i8, tstz}, txtFmt, []any{"infinity"})
		assertWave13Fallback(t, sess, `SELECT id, entity_id FROM events WHERE entity_id = $1`, []int32{i8, uuidOID}, txtFmt, []any{"not-a-uuid"})

		// Table containing 'infinity' row falls back cleanly on temporal query.
		dbInf, sessInf := setupWave14EventsDB(t, 16, false)
		defer dbInf.Close()
		defer sessInf.Close()
		if _, err := sessInf.Exec(ctx, `INSERT INTO events (id, tenant_id, entity_id, created_at, updated_at, event_date, score) VALUES (999, 1, '00000000-0000-0000-0000-000000000099', 'infinity', '2024-06-15T00:00:00Z', '2024-06-15', 1.0)`); err != nil {
			t.Fatal(err)
		}
		assertWave13Fallback(t, sessInf, `SELECT id, created_at FROM events WHERE created_at > '2024-06-01T00:00:00Z'`, []int32{i8, tstz}, txtFmt, nil)
	})

	t.Run("TimeParamAndGenerationInvalidation", func(t *testing.T) {
		dbG, sessG := setupWave14EventsDB(t, 64, true)
		defer dbG.Close()
		defer sessG.Close()

		tsQ := `SELECT id, created_at FROM events WHERE created_at >= $1`
		uQ := `SELECT id, entity_id FROM events WHERE entity_id = $1`
		pTS, err := sessG.Prepare(ctx, tsQ)
		if err != nil {
			t.Fatal(err)
		}
		defer pTS.Close()
		pU, err := sessG.Prepare(ctx, uQ)
		if err != nil {
			t.Fatal(err)
		}
		defer pU.Close()

		// Verify time.Time parameter matches string oracle and runs 0 allocs/op.
		argStr := "2024-06-15T00:00:00Z"
		wantTS, wantTSRows := encodeQueryWave14Ref(t, sessG, strings.ReplaceAll(tsQ, "FROM events", "FROM events_ref"), []int32{i8, tstz}, txtFmt, argStr)
		gotTS, gotTSRows, hTS, errTS := pTS.WriteDirectPGv3(ctx, nil, []int32{i8, tstz}, txtFmt, []any{argStr}, nil)
		if errTS != nil || !hTS || gotTSRows != wantTSRows || !bytes.Equal(gotTS, wantTS) {
			t.Fatalf("time string param: h=%v rows=%d/%d err=%v", hTS, gotTSRows, wantTSRows, errTS)
		}
		assertWave13ZeroAllocs(t, pTS, []int32{i8, tstz}, txtFmt, []any{argStr}, "time_str_param")

		// Mutate table: INSERT + UPDATE + DELETE, confirm sidecars rebuild cleanly.
		for _, mut := range []string{
			`INSERT INTO events (id, tenant_id, entity_id, created_at, updated_at, event_date, score) VALUES (999, 1, '80000000-0000-0000-0000-000000000000', '2024-06-15T12:30:00Z', '2024-06-15T12:30:00Z', '2024-06-15', 1.0)`,
			`INSERT INTO events_ref (id, tenant_id, entity_id, created_at, updated_at, event_date, score) VALUES (999, 1, '80000000-0000-0000-0000-000000000000', '2024-06-15T12:30:00Z', '2024-06-15T12:30:00Z', '2024-06-15', 1.0)`,
			`UPDATE events SET created_at = '2024-06-15T13:00:00Z' WHERE id = 1`,
			`UPDATE events_ref SET created_at = '2024-06-15T13:00:00Z' WHERE id = 1`,
			`DELETE FROM events WHERE id = 4`,
			`DELETE FROM events_ref WHERE id = 4`,
		} {
			if _, err := sessG.Exec(ctx, mut); err != nil {
				t.Fatalf("mut %s: %v", mut, err)
			}
		}
		wantTS2, wantTSRows2 := encodeQueryWave14Ref(t, sessG, strings.ReplaceAll(tsQ, "FROM events", "FROM events_ref"), []int32{i8, tstz}, txtFmt, argStr)
		gotTS2, gotTSRows2, hTS2, errTS2 := pTS.WriteDirectPGv3(ctx, nil, []int32{i8, tstz}, txtFmt, []any{argStr}, nil)
		if errTS2 != nil || !hTS2 || gotTSRows2 != wantTSRows2 || !bytes.Equal(gotTS2, wantTS2) {
			t.Fatalf("post-mut temporal: h=%v rows=%d/%d err=%v", hTS2, gotTSRows2, wantTSRows2, errTS2)
		}
		uArg := "80000000-0000-0000-0000-000000000000"
		wantU, wantURows := encodeQueryWave14Ref(t, sessG, strings.ReplaceAll(uQ, "FROM events", "FROM events_ref"), []int32{i8, uuidOID}, txtFmt, uArg)
		gotU, gotURows, hU, errU := pU.WriteDirectPGv3(ctx, nil, []int32{i8, uuidOID}, txtFmt, []any{uArg}, nil)
		if errU != nil || !hU || gotURows != wantURows || !bytes.Equal(gotU, wantU) {
			t.Fatalf("post-mut uuid: h=%v rows=%d/%d err=%v", hU, gotURows, wantURows, errU)
		}
	})
}

func BenchmarkDurableColumnarWave14(b *testing.B) {
	ctx := context.Background()
	db, sess := setupWave14EventsDB(b, 20_000, true)
	defer db.Close()
	defer sess.Close()
	pinnedMicros := int64(1718452800_500000)
	sess.SetClock(query.Clock{Transaction: pinnedMicros, Statement: pinnedMicros})

	i8 := pgDirectOIDInt8
	tstz := pgDirectOIDTimestamptz
	uuidOID := pgDirectOIDUUID
	txtFmt := []int16{0}
	binFmt := []int16{1}

	benches := []struct {
		name string
		sql  string
		oids []int32
		fmts []int16
		args []any
	}{
		{
			name: "TemporalRangeScan",
			sql:  `SELECT id, created_at FROM events WHERE created_at BETWEEN '2024-06-15T00:00:00Z' AND '2024-06-15T01:00:00Z'`,
			oids: []int32{i8, tstz},
			fmts: txtFmt,
		},
		{
			name: "TemporalNowIntervalCount",
			sql:  `SELECT COUNT(*) FROM events WHERE created_at >= NOW() - INTERVAL '12 hours'`,
			oids: []int32{i8},
			fmts: binFmt,
		},
		{
			name: "DateTruncHourFilter",
			sql:  `SELECT id, created_at FROM events WHERE DATE_TRUNC('hour', created_at) = '2024-06-15T02:00:00Z'`,
			oids: []int32{i8, tstz},
			fmts: txtFmt,
		},
		{
			name: "DateTruncDayCount",
			sql:  `SELECT COUNT(*) FROM events WHERE DATE_TRUNC('day', created_at) >= '2024-06-15T00:00:00Z'`,
			oids: []int32{i8},
			fmts: binFmt,
		},
		{
			name: "UUIDEqScan",
			sql:  `SELECT id, entity_id FROM events WHERE entity_id = $1`,
			oids: []int32{i8, uuidOID},
			fmts: txtFmt,
			args: []any{"80000000-0000-0000-0000-000000000000"},
		},
		{
			name: "UUIDRangeScan",
			sql:  `SELECT COUNT(*) FROM events WHERE entity_id >= $1 AND entity_id <= $2`,
			oids: []int32{i8},
			fmts: binFmt,
			args: []any{"70000000-0000-0000-0000-000000000000", "90000000-0000-0000-0000-000000000000"},
		},
	}

	for _, bc := range benches {
		b.Run(bc.name+"/WriteDirectPGv3JIT", func(b *testing.B) {
			p, err := sess.Prepare(ctx, bc.sql)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			buf := make([]byte, 0, 1<<20)
			var h bool
			buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], bc.oids, bc.fmts, bc.args, nil)
			if err != nil || !h {
				b.Fatalf("warmup failed: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				buf, _, h, err = p.WriteDirectPGv3(ctx, buf[:0], bc.oids, bc.fmts, bc.args, nil)
				if err != nil || !h {
					b.Fatalf("eval failed: h=%v err=%v", h, err)
				}
			}
		})
		b.Run(bc.name+"/QueryScan", func(b *testing.B) {
			refSQL := strings.ReplaceAll(bc.sql, "FROM events", "FROM events_ref")
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _ = encodeQueryWave14Ref(b, sess, refSQL, bc.oids, bc.fmts, bc.args...)
			}
		})
	}
}

func TestDirectReadBugHuntRegressions(t *testing.T) {
	// 1. rollbackPGDirect must never report handled=false, err=nil after partial flush.
	buf := make([]byte, 16)
	out, rows, handled, err := rollbackPGDirect(buf, 0, 8, 5, true)
	if !handled || err != errColumnarWireFailed || rows != 5 || len(out) != 0 {
		t.Fatalf("rollbackPGDirect(flushed=true) = (%d, %d, %v, %v), want (0, 5, true, errColumnarWireFailed)", len(out), rows, handled, err)
	}
	out, rows, handled, err = rollbackPGDirect(buf, 4, 8, 5, false)
	if handled || err != nil || rows != 0 || len(out) != 4 {
		t.Fatalf("rollbackPGDirect(flushed=false) = (%d, %d, %v, %v), want (4, 0, false, nil)", len(out), rows, handled, err)
	}

	// 2. Wire shape validators reject BPChar and flag fallible OIDs/formats.
	if _, ok := validatePGDirectWireShape([]int32{pgDirectOIDBPChar}, []int16{0}); ok {
		t.Fatal("validatePGDirectWireShape accepted BPChar")
	}
	if _, _, ok := validateDurableColumnarWireShape([]int32{pgDirectOIDBPChar}, []int16{0}); ok {
		t.Fatal("validateDurableColumnarWireShape accepted BPChar")
	}
	if fallible, ok := validatePGDirectWireShape([]int32{pgDirectOIDUUID}, []int16{1}); !ok || !fallible {
		t.Fatalf("binary UUID shape = (fallible=%v, ok=%v), want (true, true)", fallible, ok)
	}
	if fallible, hasNum, ok := validateDurableColumnarWireShape([]int32{pgDirectOIDNumeric}, []int16{0}); !ok || !fallible || !hasNum {
		t.Fatalf("numeric shape = (fallible=%v, hasNum=%v, ok=%v), want (true, true, true)", fallible, hasNum, ok)
	}
	if fallible, _, ok := validateDurableColumnarWireShape([]int32{pgDirectOIDTimestamptz}, []int16{1}); !ok || !fallible {
		t.Fatalf("binary timestamptz shape = (fallible=%v, ok=%v), want (true, true)", fallible, ok)
	}
	if _, ok := appendPGDirectText(nil, []byte("a"), pgDirectOIDBPChar, 0); ok {
		t.Fatal("appendPGDirectText accepted BPChar")
	}

	// 3. appendPGDirectJSONRaw emits raw JSON verbatim and rejects non-JSON OIDs.
	rawJSON := []byte(`{"a":1,"b":"x"}`)
	gotJSON, ok := appendPGDirectJSONRaw(nil, rawJSON, pgDirectOIDJSON, 0)
	if !ok || !bytes.Equal(gotJSON[4:], rawJSON) {
		t.Fatalf("appendPGDirectJSONRaw = (%q, %v), want raw JSON", gotJSON, ok)
	}
	if _, ok := appendPGDirectJSONRaw(nil, rawJSON, pgDirectOIDNumeric, 0); ok {
		t.Fatal("appendPGDirectJSONRaw accepted Numeric OID")
	}

	// 4. appendPGDirectInt64 formats float8 text via float64(v).
	gotF8, ok := appendPGDirectInt64(nil, 9007199254740993, pgDirectOIDFloat8, 0)
	if !ok || string(gotF8[4:]) != "9.007199254740992e+15" {
		t.Fatalf("appendPGDirectInt64(float8 text) = (%q, %v), want 9.007199254740992e+15", gotF8, ok)
	}

	// 5. appendPGDirectTemporalMicros uses PG text for timestamp(tz) and ISO-8601 for text OID.
	us := time.Date(2025, 6, 5, 1, 2, 3, 0, time.UTC).UnixMicro()
	gotTS, ok := appendPGDirectTemporalMicros(nil, us, pgDirectOIDTimestamptz, 0)
	if !ok || string(gotTS[4:]) != "2025-06-05 01:02:03+00" {
		t.Fatalf("appendPGDirectTemporalMicros(tstz) = (%q, %v)", gotTS, ok)
	}
	gotTxt, ok := appendPGDirectTemporalMicros(nil, us, pgDirectOIDText, 0)
	if !ok || string(gotTxt[4:]) != "2025-06-05T01:02:03.000000Z" {
		t.Fatalf("appendPGDirectTemporalMicros(text) = (%q, %v)", gotTxt, ok)
	}

	// 6. isPlainBytewiseTextKind rejects non-plain bytewise kinds.
	for _, k := range []typedColumnKind{typedInterval, typedTimeTZ, typedTime, typedBytea, typedBPChar, typedUUID, typedDate} {
		if isPlainBytewiseTextKind(k) {
			t.Fatalf("isPlainBytewiseTextKind(%v) = true, want false", k)
		}
	}
	for _, k := range []typedColumnKind{typedNone, typedText, typedVarchar, typedName} {
		if !isPlainBytewiseTextKind(k) {
			t.Fatalf("isPlainBytewiseTextKind(%v) = false, want true", k)
		}
	}

	// 7. parseDecimalLitFloorCeil exactness.
	decCases := []struct {
		in      string
		want    int64
		isExact bool
		ok      bool
	}{
		{"10.000", 10, true, true},
		{"10.000000000000000001", 10, false, true},
		{"-10.3", -11, false, true},
		{"-.5", -1, false, true},
		{"-0.00", 0, true, true},
		{"1e5", 0, false, false},
		{"9223372036854775808.0", 0, false, false},
	}
	for _, tc := range decCases {
		got, ex, ok := parseDecimalLitFloorCeil(tc.in)
		if ok != tc.ok || ex != tc.isExact || got != tc.want {
			t.Fatalf("parseDecimalLitFloorCeil(%q) = (%d, %v, %v), want (%d, %v, %v)", tc.in, got, ex, ok, tc.want, tc.isExact, tc.ok)
		}
	}

	// 8. parsePGOrJSONArrayItems leading whitespace & trailing comma rejection.
	var items []string
	var hasNull bool
	if !parsePGOrJSONArrayItems(`{ "a" , "b" }`, &items, &hasNull) || len(items) != 2 || items[0] != "a" || items[1] != "b" {
		t.Fatalf("parsePGOrJSONArrayItems spaced = (%v, %v)", items, hasNull)
	}
	if parsePGOrJSONArrayItems(`{a,}`, &items, &hasNull) || parsePGOrJSONArrayItems(`{a, }`, &items, &hasNull) {
		t.Fatal("parsePGOrJSONArrayItems accepted trailing comma")
	}

	// 9. parsePGExactFloat64 & isASCIIIntString.
	for _, bad := range []string{"1_000", "0x1p4", "1.2345678901234567", "9007199254740993"} {
		if _, _, _, ok := parsePGExactFloat64(bad); ok {
			t.Fatalf("parsePGExactFloat64(%q) succeeded, want false", bad)
		}
	}
	if _, _, _, ok := parsePGExactFloat64("123.45"); !ok {
		t.Fatal("parsePGExactFloat64(123.45) failed")
	}
	if !isASCIIIntString("0") || !isASCIIIntString("-12") || isASCIIIntString("foo") || isASCIIIntString("") {
		t.Fatal("isASCIIIntString mismatch")
	}

	// 10. Partitioned parent, non-plain PK, and int64*0.1 bail safely with parity.
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "bughunt.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	if _, err := sess.Exec(ctx, `CREATE TABLE dec_mix (id BIGINT PRIMARY KEY, qty BIGINT NOT NULL) USING columnar`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO dec_mix VALUES (1, 3), (2, 4)`); err != nil {
		t.Fatal(err)
	}
	pDec, err := sess.Prepare(ctx, `SELECT COUNT(*) FROM dec_mix WHERE qty * 0.1 = 0.3`)
	if err != nil {
		t.Fatal(err)
	}
	defer pDec.Close()
	if _, _, handled, err := pDec.WriteDirectPGv3(ctx, nil, []int32{pgDirectOIDInt8}, []int16{0}, nil, nil); err != nil || handled {
		t.Fatalf("qty * 0.1 = 0.3: handled=%v err=%v, want false/nil", handled, err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE char_pk (id CHAR(4) PRIMARY KEY, v BIGINT NOT NULL) USING columnar`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO char_pk VALUES ('ab', 7)`); err != nil {
		t.Fatal(err)
	}
	pChar, err := sess.Prepare(ctx, `SELECT v FROM char_pk WHERE id = $1 LIMIT 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer pChar.Close()
	if sc := pChar.statement.directColumnarScan(); sc != nil && sc.point != nil {
		t.Fatal("directColumnarScan.plan accepted CHAR(4) PK in sc.point")
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE proj_case (id BIGINT PRIMARY KEY, attrs JSONB NOT NULL) USING columnar`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO proj_case VALUES (1, '{"a":1}'::jsonb)`); err != nil {
		t.Fatal(err)
	}
	pCase, err := sess.Prepare(ctx, `SELECT CASE WHEN attrs ? 'a' THEN 1 ELSE 0 END FROM proj_case`)
	if err != nil {
		t.Fatal(err)
	}
	defer pCase.Close()
	if _, _, handled, err := pCase.WriteDirectPGv3(ctx, nil, []int32{pgDirectOIDInt8}, []int16{0}, nil, nil); err != nil || handled {
		t.Fatalf("CASE WHEN attrs ? 'a': handled=%v err=%v, want false/nil", handled, err)
	}
}

func setupMixedStrUUIDDB(tb testing.TB, nRows int, withNulls bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "mixed_str_uuid.vdb"))
	if err != nil {
		tb.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE users_mix (
		id BIGINT PRIMARY KEY,
		tag INT,
		uid UUID,
		name TEXT,
		email TEXT,
		active BOOLEAN
	) USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatal(err)
	}
	var sb strings.Builder
	sb.WriteString(`INSERT INTO users_mix (id, tag, uid, name, email, active) VALUES `)
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		tag := fmt.Sprintf("%d", i-500)
		uid := fmt.Sprintf("'00000000-0000-4000-8000-%012d'", i)
		name := fmt.Sprintf("'u-%04d'", i) // inline <= 12B
		if i%10 == 0 {
			name = "''" // empty string edge case
		}
		email := fmt.Sprintf("'user-%04d@example.vibedb.io'", i) // out-of-line > 12B
		active := "false"
		if i%2 == 0 {
			active = "true"
		}
		if withNulls {
			if i%7 == 0 {
				tag = "NULL"
			}
			if i%11 == 0 {
				uid = "NULL"
			}
			if i%5 == 0 {
				name = "NULL"
			}
			if i%13 == 0 {
				email = "NULL"
			}
			if i%9 == 0 {
				active = "NULL"
			}
		}
		fmt.Fprintf(&sb, "(%d, %s, %s, %s, %s, %s)", i, tag, uid, name, email, active)
	}
	if _, err := sess.Exec(ctx, sb.String()); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatal(err)
	}
	return db, sess
}

func TestDurableWireBinaryMixedStrUUIDParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDUUID, pgDirectOIDText, pgDirectOIDText, pgDirectOIDBool}
	fmtCases := []struct {
		name string
		fmts []int16
	}{
		{"all_binary", []int16{1}},
		{"mixed_uuid_bin_str_text", []int16{1, 1, 1, 0, 0, 1}},
		{"mixed_uuid_text_str_text", []int16{1, 1, 0, 0, 0, 1}},
	}
	for _, withNulls := range []bool{false, true} {
		nullTag := "nonnull"
		if withNulls {
			nullTag = "nullable"
		}
		t.Run(nullTag, func(t *testing.T) {
			db, sess := setupMixedStrUUIDDB(t, 600, withNulls)
			defer sess.Close()
			defer db.Close()

			queries := []struct {
				label string
				sql   string
				qOIDs []int32
				qFmts []struct {
					name string
					fmts []int16
				}
				isPrefix   bool
				infallible bool
			}{
				{"filtered_scan", `SELECT id, tag, uid, name, email, active FROM users_mix WHERE active = true`, oids, fmtCases, false, false},
				{"unfiltered_scan", `SELECT id, tag, uid, name, email, active FROM users_mix`, oids, fmtCases, false, false},
				{"pk_range", `SELECT id, tag, uid, name, email, active FROM users_mix WHERE id >= 10 AND id <= 450`, oids, fmtCases, true, false},
				{
					"pk_range_infallible_stream",
					`SELECT id, uid, name, email, active FROM users_mix WHERE id >= 10 AND id <= 450`,
					[]int32{pgDirectOIDInt8, pgDirectOIDUUID, pgDirectOIDText, pgDirectOIDText, pgDirectOIDBool},
					[]struct {
						name string
						fmts []int16
					}{{"mixed_uuid_text_str_text", []int16{1, 0, 0, 0, 1}}},
					true,
					true,
				},
			}
			for _, qc := range queries {
				p, err := sess.Prepare(ctx, qc.sql)
				if err != nil {
					t.Fatalf("prepare %s: %v", qc.label, err)
				}
				for _, fc := range qc.qFmts {
					t.Run(qc.label+"/"+fc.name, func(t *testing.T) {
						buf := make([]byte, 0, 64<<10)
						got, gotN, handled, err := p.WriteDirectPGv3(ctx, buf[:0], qc.qOIDs, fc.fmts, nil, nil)
						if err != nil || !handled || gotN == 0 {
							t.Fatalf("WriteDirectPGv3: gotN=%d handled=%v err=%v", gotN, handled, err)
						}
						if qc.isPrefix {
							if sc := p.statement.directColScan; sc == nil || sc.prefixRange == nil {
								t.Fatalf("expected execPrefixRange plan for %s/%s", qc.label, fc.name)
							}
						} else {
							sc := p.statement.directColScan
							if sc == nil || !sc.cache.loaded {
								t.Fatalf("expected loaded directColScan cache for %s/%s", qc.label, fc.name)
							}
							wb, _, _, okMeta := sc.cache.wireBinaryMeta(qc.qOIDs, fc.fmts)
							if !okMeta || wb == nil {
								t.Fatalf("expected wireBinaryMeta ok for %s/%s", qc.label, fc.name)
							}
							if exprjit.NativeJITSupported() && !wb.IsNative() {
								t.Fatalf("expected native JIT wire encoder for %s/%s on %s", qc.label, fc.name, runtime.GOARCH)
							}
						}
						want, wantN := encodeQueryWave14Ref(t, sess, qc.sql, qc.qOIDs, fc.fmts)
						if gotN != wantN || !bytes.Equal(got, want) {
							t.Fatalf("byte mismatch: gotN=%d wantN=%d gotLen=%d wantLen=%d", gotN, wantN, len(got), len(want))
						}
						var flushed bytes.Buffer
						tail, fN, fH, fErr := p.WriteDirectPGv3(ctx, buf[:0], qc.qOIDs, fc.fmts, nil, func(chunk []byte) error {
							flushed.Write(chunk)
							return nil
						})
						if qc.isPrefix && !qc.infallible && len(want) >= pgDirectFlushThreshold {
							// Multi-leaf prefix scan with fallible column OIDs (INT4/binary UUID)
							// must decline cleanly without flushing partial rows once past pgDirectFlushThreshold.
							if fErr != nil || fH || flushed.Len() != 0 {
								t.Fatalf("expected clean rollback decline: fN=%d fH=%v flushed=%d fErr=%v", fN, fH, flushed.Len(), fErr)
							}
						} else {
							if fErr != nil || !fH || fN != wantN {
								t.Fatalf("stream flush: fN=%d fH=%v fErr=%v", fN, fH, fErr)
							}
							flushed.Write(tail)
							if !bytes.Equal(flushed.Bytes(), want) {
								t.Fatalf("streamed byte mismatch: gotLen=%d wantLen=%d", flushed.Len(), len(want))
							}
						}
						assertWarmZeroAllocs(t, qc.label+"/"+fc.name, func() {
							var n int64
							var h bool
							var werr error
							buf, n, h, werr = p.WriteDirectPGv3(ctx, buf[:0], qc.qOIDs, fc.fmts, nil, nil)
							if werr != nil || !h || n != wantN {
								t.Fatalf("warm alloc: n=%d h=%v err=%v", n, h, werr)
							}
						})
					})
				}
				_ = p.Close()
			}
		})
	}
}

func BenchmarkDurableWireBinaryMixedStrUUID(b *testing.B) {
	ctx := context.Background()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDUUID, pgDirectOIDText, pgDirectOIDText, pgDirectOIDBool}
	fmts := []int16{1}
	for _, span := range []int64{500, 2000} {
		db, sess := setupMixedStrUUIDDB(b, int(span), false)
		qScan := `SELECT id, tag, uid, name, email, active FROM users_mix`
		qPrefix := fmt.Sprintf(`SELECT id, tag, uid, name, email, active FROM users_mix WHERE id >= 1 AND id <= %d`, span)
		pScan, err := sess.Prepare(ctx, qScan)
		if err != nil {
			_ = sess.Close()
			_ = db.Close()
			b.Fatal(err)
		}
		pPrefix, err := sess.Prepare(ctx, qPrefix)
		if err != nil {
			_ = pScan.Close()
			_ = sess.Close()
			_ = db.Close()
			b.Fatal(err)
		}
		buf := make([]byte, 0, int(span)*128)
		if _, _, h, err := pScan.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil); err != nil || !h {
			b.Fatalf("warmup scan: h=%v err=%v", h, err)
		}
		if _, _, h, err := pPrefix.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil); err != nil || !h {
			b.Fatalf("warmup prefix: h=%v err=%v", h, err)
		}
		b.Run(fmt.Sprintf("span=%d/UnfilteredScan_NativeJIT", span), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				var n int64
				var h bool
				var werr error
				buf, n, h, werr = pScan.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
				if werr != nil || !h || n != span {
					b.Fatalf("exec scan: n=%d h=%v err=%v", n, h, werr)
				}
			}
		})
		b.Run(fmt.Sprintf("span=%d/PKRangePrefix_NativeJIT", span), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				var n int64
				var h bool
				var werr error
				buf, n, h, werr = pPrefix.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
				if werr != nil || !h || n != span {
					b.Fatalf("exec prefix: n=%d h=%v err=%v", n, h, werr)
				}
			}
		})
		b.Run(fmt.Sprintf("span=%d/GoAppendRow", span), func(b *testing.B) {
			cc := &pScan.statement.directColScan.cache
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				out := buf[:0]
				for row := range int(span) {
					var ok bool
					out, ok = cc.appendRow(out, row, oids, fmts)
					if !ok {
						b.Fatal("appendRow failed")
					}
				}
				buf = out
			}
		})
		b.Run(fmt.Sprintf("span=%d/ReferenceQuery", span), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				out, n := encodeQueryWave14Ref(b, sess, qPrefix, oids, fmts)
				if n != span || len(out) == 0 {
					b.Fatalf("ref: n=%d len=%d", n, len(out))
				}
			}
		})
		_ = pPrefix.Close()
		_ = pScan.Close()
		_ = sess.Close()
		_ = db.Close()
	}
}

func setupWaveKTextTSDB(tb testing.TB, nRows int, withNulls bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "wavek_text_ts.vdb"))
	if err != nil {
		tb.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE events_wk (
		id BIGINT PRIMARY KEY,
		tag INT,
		sm SMALLINT,
		active BOOLEAN,
		ts TIMESTAMPTZ,
		ts_notz TIMESTAMP,
		name TEXT,
		email TEXT,
		uid UUID
	) USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatal(err)
	}
	edgeTS := []string{
		"1969-12-31T23:59:59.999999Z",
		"1970-01-01T00:00:00.000000Z",
		"1999-12-31T23:59:59.999999Z",
		"2000-01-01T00:00:00.000000Z",
		"2026-06-15T14:30:00.123456Z",
	}
	var sb strings.Builder
	sb.WriteString(`INSERT INTO events_wk (id, tag, sm, active, ts, ts_notz, name, email, uid) VALUES `)
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		tag := fmt.Sprintf("%d", i-300)
		if i == 1 {
			tag = fmt.Sprintf("%d", math.MinInt32)
		} else if i == 2 {
			tag = fmt.Sprintf("%d", math.MaxInt32)
		} else if i == 3 {
			tag = "0"
		}
		sm := fmt.Sprintf("%d", (i%200)-100)
		if i == 1 {
			sm = fmt.Sprintf("%d", math.MinInt16)
		} else if i == 2 {
			sm = fmt.Sprintf("%d", math.MaxInt16)
		}
		active := "false"
		if i%2 == 0 {
			active = "true"
		}
		ts := fmt.Sprintf("'%s'", edgeTS[i%len(edgeTS)])
		tsNoTZ := fmt.Sprintf("'%s'", strings.TrimSuffix(edgeTS[(i+2)%len(edgeTS)], "Z"))
		name := fmt.Sprintf("'n-%04d'", i)
		if i%10 == 0 {
			name = "''"
		}
		email := fmt.Sprintf("'ev-%04d@example.vibedb.io'", i)
		uid := fmt.Sprintf("'00000000-0000-4000-8000-%012d'", i)
		if withNulls {
			if i%7 == 0 {
				tag = "NULL"
			}
			if i%11 == 0 {
				sm = "NULL"
			}
			if i%9 == 0 {
				active = "NULL"
			}
			if i%13 == 0 {
				ts = "NULL"
			}
			if i%17 == 0 {
				tsNoTZ = "NULL"
			}
			if i%5 == 0 {
				name = "NULL"
			}
			if i%19 == 0 {
				email = "NULL"
			}
			if i%23 == 0 {
				uid = "NULL"
			}
		}
		fmt.Fprintf(&sb, "(%d, %s, %s, %s, %s, %s, %s, %s, %s)", i, tag, sm, active, ts, tsNoTZ, name, email, uid)
	}
	if _, err := sess.Exec(ctx, sb.String()); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatal(err)
	}
	return db, sess
}

func encodeQueryWaveKRef(tb testing.TB, sess *Session, q string, oids []int32, fmts []int16) ([]byte, int64) {
	tb.Helper()
	rows, err := sess.Query(context.Background(), q)
	if err != nil {
		tb.Fatalf("Query(%s): %v", q, err)
	}
	defer rows.Close()
	var out []byte
	var cnt int64
	for rows.Next() {
		var rs int
		out, rs = pgv3enc.BeginDataRow(out, uint16(len(oids)))
		for i, oid := range oids {
			cell := rows.Cell(i)
			if cell.IsNull() {
				out = pgv3enc.AppendNull(out)
				continue
			}
			fc := pgDirectFormatFor(fmts, i)
			switch oid {
			case pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2:
				v, _ := cell.Int64()
				out, _ = appendPGDirectInt64(out, v, oid, fc)
			case pgDirectOIDFloat8:
				v, _ := cell.Float64()
				out, _ = appendPGDirectFloat64(out, v, oid, fc)
			case pgDirectOIDBool:
				b, _ := cell.Bool()
				out, _ = appendPGDirectBool(out, b, oid, fc)
			case pgDirectOIDText, pgDirectOIDDate:
				s, _ := cell.Text()
				out = pgv3enc.AppendBytes(out, []byte(s))
			case pgDirectOIDUUID:
				s, _ := cell.Text()
				out, _ = appendPGDirectUUID(out, []byte(s), fc)
			case pgDirectOIDTimestamp, pgDirectOIDTimestamptz:
				s, _ := cell.Text()
				if fc == 1 {
					tKind := typedTimestamp
					if oid == pgDirectOIDTimestamptz {
						tKind = typedTimestampTZ
					}
					us, ok := parseTemporalValue(tKind, s)
					if !ok {
						tb.Fatalf("parseTemporalValue(%s) failed", s)
					}
					out, ok = appendPGDirectTemporalMicros(out, us, oid, fc)
					if !ok {
						tb.Fatalf("appendPGDirectTemporalMicros failed")
					}
				} else {
					out = appendPGDirectTimestampText(out, []byte(s), oid == pgDirectOIDTimestamptz)
				}
			}
		}
		out = pgv3enc.FinishDataRow(out, rs)
		cnt++
	}
	return out, cnt
}

func TestDurableWireTextAndTimestampParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	fullOIDs := []int32{
		pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2, pgDirectOIDBool,
		pgDirectOIDTimestamptz, pgDirectOIDTimestamp, pgDirectOIDText, pgDirectOIDText, pgDirectOIDUUID,
	}
	textOnlyOIDs := []int32{
		pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2, pgDirectOIDBool,
		pgDirectOIDText, pgDirectOIDText, pgDirectOIDUUID,
	}
	fixedOIDs := []int32{
		pgDirectOIDInt8, pgDirectOIDBool, pgDirectOIDTimestamptz, pgDirectOIDTimestamp, pgDirectOIDUUID,
	}
	infallibleTextOIDs := []int32{
		pgDirectOIDInt8, pgDirectOIDBool, pgDirectOIDText, pgDirectOIDText, pgDirectOIDUUID,
	}
	for _, withNulls := range []bool{false, true} {
		nullTag := "nonnull"
		if withNulls {
			nullTag = "nullable"
		}
		t.Run(nullTag, func(t *testing.T) {
			db, sess := setupWaveKTextTSDB(t, 600, withNulls)
			defer sess.Close()
			defer db.Close()

			cases := []struct {
				label      string
				sql        string
				oids       []int32
				fmts       []int16
				isPrefix   bool
				infallible bool
			}{
				{
					"filtered_all_text",
					`SELECT id, tag, sm, active, name, email, uid FROM events_wk WHERE active = true`,
					textOnlyOIDs, []int16{0}, false, false,
				},
				{
					"unfiltered_all_text",
					`SELECT id, tag, sm, active, name, email, uid FROM events_wk`,
					textOnlyOIDs, []int16{0}, false, false,
				},
				{
					"unfiltered_binary_ts_bool_text",
					`SELECT id, tag, sm, active, ts, ts_notz, name, email, uid FROM events_wk`,
					fullOIDs, []int16{1, 1, 1, 0, 1, 1, 0, 0, 1}, false, false,
				},
				{
					"filtered_fixed_ts_bool_text",
					`SELECT id, active, ts, ts_notz, uid FROM events_wk WHERE id >= 10`,
					fixedOIDs, []int16{1, 0, 1, 1, 1}, true, false,
				},
				{
					"unfiltered_fixed_ts_bool_text",
					`SELECT id, active, ts, ts_notz, uid FROM events_wk`,
					fixedOIDs, []int16{1, 0, 1, 1, 1}, false, false,
				},
				{
					"pk_range_all_text_fallible",
					`SELECT id, tag, sm, active, name, email, uid FROM events_wk WHERE id >= 10 AND id <= 500`,
					textOnlyOIDs, []int16{0}, true, false,
				},
				{
					"pk_range_infallible_all_text_stream",
					`SELECT id, active, name, email, uid FROM events_wk WHERE id >= 10 AND id <= 500`,
					infallibleTextOIDs, []int16{0}, true, true,
				},
			}
			for _, tc := range cases {
				t.Run(tc.label, func(t *testing.T) {
					p, err := sess.Prepare(ctx, tc.sql)
					if err != nil {
						t.Fatalf("prepare: %v", err)
					}
					defer p.Close()

					buf := make([]byte, 0, 128<<10)
					got, gotN, handled, err := p.WriteDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, nil, nil)
					if err != nil || !handled || gotN == 0 {
						t.Fatalf("WriteDirectPGv3: gotN=%d handled=%v err=%v", gotN, handled, err)
					}
					if tc.isPrefix {
						if sc := p.statement.directColScan; sc == nil || sc.prefixRange == nil {
							t.Fatalf("expected execPrefixRange plan for %s", tc.label)
						}
					} else {
						sc := p.statement.directColScan
						if sc == nil || !sc.cache.loaded {
							t.Fatalf("expected loaded directColScan cache for %s", tc.label)
						}
						wb, _, _, okMeta := sc.cache.wireBinaryMeta(tc.oids, tc.fmts)
						if !okMeta || wb == nil {
							t.Fatalf("expected wireBinaryMeta ok for %s", tc.label)
						}
						if exprjit.NativeJITSupported() && !wb.IsNative() {
							t.Fatalf("expected native JIT wire encoder for %s on %s", tc.label, runtime.GOARCH)
						}
					}
					want, wantN := encodeQueryWaveKRef(t, sess, tc.sql, tc.oids, tc.fmts)
					if gotN != wantN || !bytes.Equal(got, want) {
						t.Fatalf("byte mismatch: gotN=%d wantN=%d gotLen=%d wantLen=%d", gotN, wantN, len(got), len(want))
					}
					var flushed bytes.Buffer
					tail, fN, fH, fErr := p.WriteDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, nil, func(chunk []byte) error {
						flushed.Write(chunk)
						return nil
					})
					if tc.isPrefix && !tc.infallible && !fH {
						if fErr != nil || flushed.Len() != 0 {
							t.Fatalf("expected clean rollback decline: fN=%d fH=%v flushed=%d fErr=%v", fN, fH, flushed.Len(), fErr)
						}
					} else {
						if fErr != nil || !fH || fN != wantN {
							t.Fatalf("stream flush: fN=%d fH=%v fErr=%v", fN, fH, fErr)
						}
						flushed.Write(tail)
						if !bytes.Equal(flushed.Bytes(), want) {
							t.Fatalf("streamed byte mismatch: gotLen=%d wantLen=%d", flushed.Len(), len(want))
						}
					}
					assertWarmZeroAllocs(t, tc.label, func() {
						var n int64
						var h bool
						var werr error
						buf, n, h, werr = p.WriteDirectPGv3(ctx, buf[:0], tc.oids, tc.fmts, nil, nil)
						if werr != nil || !h || n != wantN {
							t.Fatalf("warm alloc: n=%d h=%v err=%v", n, h, werr)
						}
					})
				})
			}
		})
	}
}

func TestMemoryWireInt64TextParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	s := NewMemorySession()
	defer func() { _ = s.Close() }()
	columnExec(t, s, `CREATE TABLE wk_mem (
		id BIGINT PRIMARY KEY,
		i4 INTEGER NOT NULL,
		i2 SMALLINT NOT NULL
	)`)
	const nRows = 128
	ids := make([]int64, nRows)
	i4s := make([]int64, nRows)
	i2s := make([]int64, nRows)
	for i := range nRows {
		ids[i] = int64(i - 64)
		v4 := int64((i - 64) * 100000)
		if i == 1 {
			v4 = math.MinInt32
		} else if i == 2 {
			v4 = math.MaxInt32
		}
		i4s[i] = v4
		v2 := int64((i - 64) * 300)
		if i == 1 {
			v2 = math.MinInt16
		} else if i == 2 {
			v2 = math.MaxInt16
		}
		i2s[i] = v2
	}
	bw, ok, err := s.BeginMemoryCopyBulk(ctx, "wk_mem", []string{"id", "i4", "i2"})
	if err != nil || !ok {
		t.Fatalf("BeginMemoryCopyBulk: ok=%v err=%v", ok, err)
	}
	if err := bw.WriteBatch([]CopyColumnBatch{
		makeCopyIntBatch(ids), makeCopyIntBatch(i4s), makeCopyIntBatch(i2s),
	}, nRows); err != nil {
		bw.Close()
		t.Fatalf("WriteBatch: %v", err)
	}
	bw.Close()

	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2}
	textFmt := []int16{0}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"mem_text_unfiltered", `SELECT id, i4, i2 FROM wk_mem`},
		{"mem_text_filtered", `SELECT id, i4, i2 FROM wk_mem WHERE id >= -40 AND id <= 40`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := s.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			defer func() { _ = p.Close() }()
			buf := make([]byte, 0, 16<<10)
			got, gotN, handled, err := p.WriteDirectPGv3(ctx, buf[:0], oids, textFmt, nil, nil)
			if err != nil || !handled || gotN == 0 {
				t.Fatalf("WriteDirectPGv3: gotN=%d handled=%v err=%v", gotN, handled, err)
			}
			want, wantN := encodeQueryWaveKRef(t, s, tc.sql, oids, textFmt)
			if gotN != wantN || !bytes.Equal(got, want) {
				t.Fatalf("byte mismatch: gotN=%d wantN=%d gotLen=%d wantLen=%d", gotN, wantN, len(got), len(want))
			}
			assertWarmZeroAllocs(t, tc.name, func() {
				var n int64
				var h bool
				var werr error
				buf, n, h, werr = p.WriteDirectPGv3(ctx, buf[:0], oids, textFmt, nil, nil)
				if werr != nil || !h || n != wantN {
					t.Fatalf("warm alloc: n=%d h=%v err=%v", n, h, werr)
				}
			})
		})
	}
}

func BenchmarkDurableWireAllTextMixed(b *testing.B) {
	ctx := context.Background()
	oids := []int32{
		pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2, pgDirectOIDBool,
		pgDirectOIDText, pgDirectOIDText, pgDirectOIDUUID,
	}
	fmts := []int16{0}
	for _, span := range []int64{500, 2000} {
		db, sess := setupWaveKTextTSDB(b, int(span), false)
		qScan := `SELECT id, tag, sm, active, name, email, uid FROM events_wk`
		qPrefix := fmt.Sprintf(`SELECT id, tag, sm, active, name, email, uid FROM events_wk WHERE id >= 1 AND id <= %d`, span)
		pScan, err := sess.Prepare(ctx, qScan)
		if err != nil {
			_ = sess.Close()
			_ = db.Close()
			b.Fatal(err)
		}
		pPrefix, err := sess.Prepare(ctx, qPrefix)
		if err != nil {
			_ = pScan.Close()
			_ = sess.Close()
			_ = db.Close()
			b.Fatal(err)
		}
		buf := make([]byte, 0, int(span)*192)
		if _, _, h, err := pScan.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil); err != nil || !h {
			b.Fatalf("warmup scan: h=%v err=%v", h, err)
		}
		if _, _, h, err := pPrefix.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil); err != nil || !h {
			b.Fatalf("warmup prefix: h=%v err=%v", h, err)
		}
		b.Run(fmt.Sprintf("span=%d/UnfilteredScan_NativeJIT_Text", span), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				var n int64
				var h bool
				var werr error
				buf, n, h, werr = pScan.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
				if werr != nil || !h || n != span {
					b.Fatalf("exec scan: n=%d h=%v err=%v", n, h, werr)
				}
			}
		})
		b.Run(fmt.Sprintf("span=%d/PKRangePrefix_NativeJIT_Text", span), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				var n int64
				var h bool
				var werr error
				buf, n, h, werr = pPrefix.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
				if werr != nil || !h || n != span {
					b.Fatalf("exec prefix: n=%d h=%v err=%v", n, h, werr)
				}
			}
		})
		b.Run(fmt.Sprintf("span=%d/GoAppendRow_Text", span), func(b *testing.B) {
			cc := &pScan.statement.directColScan.cache
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				out := buf[:0]
				for row := range int(span) {
					var ok bool
					out, ok = cc.appendRow(out, row, oids, fmts)
					if !ok {
						b.Fatal("appendRow failed")
					}
				}
				buf = out
			}
		})
		b.Run(fmt.Sprintf("span=%d/ReferenceQuery_Text", span), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				out, n := encodeQueryWaveKRef(b, sess, qScan, oids, fmts)
				if n != span || len(out) == 0 {
					b.Fatalf("ref: n=%d len=%d", n, len(out))
				}
			}
		})
		_ = pPrefix.Close()
		_ = pScan.Close()
		_ = sess.Close()
		_ = db.Close()
	}
}

func BenchmarkDurableWireTimestampBinary(b *testing.B) {
	ctx := context.Background()
	const span = int64(2000)
	oids := []int32{
		pgDirectOIDInt8, pgDirectOIDBool, pgDirectOIDTimestamptz, pgDirectOIDTimestamp, pgDirectOIDUUID,
	}
	fmts := []int16{1, 0, 1, 1, 1}
	db, sess := setupWaveKTextTSDB(b, int(span), false)
	defer sess.Close()
	defer db.Close()
	q := `SELECT id, active, ts, ts_notz, uid FROM events_wk`
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	buf := make([]byte, 0, int(span)*96)
	if _, _, h, err := p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil); err != nil || !h {
		b.Fatalf("warmup: h=%v err=%v", h, err)
	}
	b.Run("span=2000/NativeJIT_NoNull", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var n int64
			var h bool
			var werr error
			buf, n, h, werr = p.WriteDirectPGv3(ctx, buf[:0], oids, fmts, nil, nil)
			if werr != nil || !h || n != span {
				b.Fatalf("exec: n=%d h=%v err=%v", n, h, werr)
			}
		}
	})
	b.Run("span=2000/GoAppendRow", func(b *testing.B) {
		cc := &p.statement.directColScan.cache
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			out := buf[:0]
			for row := range int(span) {
				var ok bool
				out, ok = cc.appendRow(out, row, oids, fmts)
				if !ok {
					b.Fatal("appendRow failed")
				}
			}
			buf = out
		}
	})
	b.Run("span=2000/ReferenceQuery", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			out, n := encodeQueryWaveKRef(b, sess, q, oids, fmts)
			if n != span || len(out) == 0 {
				b.Fatalf("ref: n=%d len=%d", n, len(out))
			}
		}
	})
}
