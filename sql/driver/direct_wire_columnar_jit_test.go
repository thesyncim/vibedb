package driver

import (
	"bytes"
	"context"
	"fmt"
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
