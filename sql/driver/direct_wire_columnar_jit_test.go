package driver

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibekit/pgv3enc"
)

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
	var out []byte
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
			case pgDirectOIDInt8:
				v, _ := cell.Int64()
				out, _ = appendPGDirectInt64(out, v, oid, fc)
			case pgDirectOIDFloat8:
				v, _ := cell.Float64()
				out, _ = appendPGDirectFloat64(out, v, oid, fc)
			case pgDirectOIDText:
				s, _ := cell.Text()
				out, _ = appendPGDirectText(out, []byte(s), oid, fc)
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
						if sc == nil || sc.whereProg == nil || !sc.whereProg.IsNative() {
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
						if sc == nil || sc.whereProg == nil || !sc.whereProg.IsNative() {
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
							if !sc.projs[j].prog.IsNative() {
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
						if sc == nil || sc.multiAgg == nil || !sc.multiAgg.prog.IsNative() {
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
