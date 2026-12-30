package driver

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"path/filepath"
	"runtime"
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
