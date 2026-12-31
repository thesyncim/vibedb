package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/orderedkey"
)

type compTestRow struct {
	tid     int64
	u1      string
	u2      string
	u1Bin   [16]byte
	u2Bin   [16]byte
	payload string
	amount  int64
}

func makeCompTestRow(i int) compTestRow {
	tid := int64(i/100 + 1)
	u1 := fmt.Sprintf("%08x-%04x-4%03x-8%03x-%012x", i, (i*31)&0xffff, (i*17)&0xfff, (i*13)&0xfff, uint64(i)*0x9e3779b97f4a&0xffffffffffff)
	u2 := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x", i^0x3c3c3c, (i*53)&0xffff, (i*23)&0xfff, (i*7)&0xfff, uint64(i)*0xbf58476d1ce4&0xffffffffffff)
	var b1, b2 [16]byte
	hexClean1 := strings.ReplaceAll(u1, "-", "")
	hexClean2 := strings.ReplaceAll(u2, "-", "")
	_, _ = hex.Decode(b1[:], []byte(hexClean1))
	_, _ = hex.Decode(b2[:], []byte(hexClean2))
	return compTestRow{
		tid:     tid,
		u1:      u1,
		u2:      u2,
		u1Bin:   b1,
		u2Bin:   b2,
		payload: fmt.Sprintf("p-%06d", i),
		amount:  int64(i*7 + 1),
	}
}

func setupCompositeIntUUIDUUIDDB(tb testing.TB, rows int, columnar bool, extraCols int) (*Database, *Session, []compTestRow) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), fmt.Sprintf("comp_%v.vdb", columnar)))
	if err != nil {
		tb.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatal(err)
	}
	var ddl strings.Builder
	ddl.WriteString(`CREATE TABLE edges (tenant_id BIGINT NOT NULL, u1 UUID NOT NULL, u2 UUID NOT NULL, payload TEXT NOT NULL, amount BIGINT NOT NULL`)
	for c := range extraCols {
		if c%2 == 0 {
			fmt.Fprintf(&ddl, ", e%d BIGINT", c)
		} else {
			fmt.Fprintf(&ddl, ", e%d TEXT", c)
		}
	}
	ddl.WriteString(`, PRIMARY KEY (tenant_id, u1, u2))`)
	if columnar {
		ddl.WriteString(` USING columnar`)
	}
	if _, err := sess.Exec(ctx, ddl.String()); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatal(err)
	}

	sample := make([]compTestRow, 0, min(rows, 512))
	if columnar && rows > 2000 {
		// Fast bulk load for large columnar tables.
		if _, err := sess.Exec(ctx, `INSERT INTO edges (tenant_id, u1, u2, payload, amount) VALUES (0, '00000000-0000-4000-8000-000000000000', '00000000-0000-4000-a000-000000000000', 'seed', 0)`); err != nil {
			tb.Fatal(err)
		}
		core := db.connector.db
		core.mu.RLock()
		tbl := core.tables.get("edges")
		core.mu.RUnlock()
		if tbl == nil || tbl.collection == nil {
			tb.Fatal("missing edges table")
		}
		const batchRows = columnbatch.MaxBatchRows
		var kbuf [256]byte
		for start := 1; start <= rows; start += batchRows {
			end := min(start+batchRows-1, rows)
			n := end - start + 1
			b := columnbatch.GetBatch()
			b.ResetSchema(tbl.columnarCols...)
			keys := make([][]byte, n)
			arena := make([]byte, 0, n*96)
			for i := range n {
				r := makeCompTestRow(start + i)
				if start+i <= 256 || start+i == rows/2 || start+i == rows-1 {
					sample = append(sample, r)
				}
				k := orderedkey.AppendInt64Ascending(kbuf[:0], r.tid)
				k, _ = orderedkey.AppendString(k, []byte(r.u1), orderedkey.Ascending)
				k, _ = orderedkey.AppendString(k, []byte(r.u2), orderedkey.Ascending)
				off := len(arena)
				arena = append(arena, k...)
				keys[i] = arena[off:len(arena):len(arena)]
				b.Cols[0].AppendInt64(r.tid)
				b.Cols[1].AppendString(r.u1)
				b.Cols[2].AppendString(r.u2)
				b.Cols[3].AppendString(r.payload)
				b.Cols[4].AppendInt64(r.amount)
				for c := range extraCols {
					if c%2 == 0 {
						b.Cols[5+c].AppendInt64(int64(i + c))
					} else {
						b.Cols[5+c].AppendString(fmt.Sprintf("x%d", (i+c)%16))
					}
				}
			}
			b.Rows = n
			err := tbl.collection.PutColumnarBatches(keys, []*columnbatch.Batch{b})
			columnbatch.PutBatch(b)
			if err != nil {
				tb.Fatalf("PutColumnarBatches: %v", err)
			}
		}
		return db, sess, sample
	}

	const chunk = 64
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		var ins strings.Builder
		ins.WriteString(`INSERT INTO edges (tenant_id, u1, u2, payload, amount`)
		for c := range extraCols {
			fmt.Fprintf(&ins, ", e%d", c)
		}
		ins.WriteString(`) VALUES `)
		for i := start; i <= end; i++ {
			if i > start {
				ins.WriteByte(',')
			}
			r := makeCompTestRow(i)
			if i <= 256 || i == rows/2 || i == rows-1 {
				sample = append(sample, r)
			}
			fmt.Fprintf(&ins, "(%d, '%s', '%s', '%s', %d", r.tid, r.u1, r.u2, r.payload, r.amount)
			for c := range extraCols {
				if c%2 == 0 {
					fmt.Fprintf(&ins, ", %d", i+c)
				} else {
					fmt.Fprintf(&ins, ", 'x%d'", (i+c)%16)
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
	return db, sess, sample
}

func TestCompositePointIntUUIDUUIDParityAndZeroAllocs(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		columnar  bool
		extraCols int
	}{
		{"row_store", false, 0},
		{"columnar_32col", true, 27},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, sess, sample := setupCompositeIntUUIDUUIDDB(t, 512, tc.columnar, tc.extraCols)
			defer db.Close()
			defer sess.Close()

			hit := sample[len(sample)/2]
			miss := makeCompTestRow(999999)

			// 1. Embedded SQL Session.Prepare (hit, miss, NULL, uppercase UUID, malformed UUID)
			pSQL, err := sess.Prepare(ctx, `SELECT payload, amount, u2 FROM edges WHERE tenant_id = $1 AND u1 = $2 AND u2 = $3`)
			if err != nil {
				t.Fatal(err)
			}
			defer pSQL.Close()

			cur, err := pSQL.Query(ctx, []any{hit.tid, hit.u1, hit.u2})
			if err != nil || !cur.Next() {
				t.Fatalf("embedded hit failed: err=%v", err)
			}
			if p, ok := cur.Cell(0).Text(); !ok || p != hit.payload {
				t.Fatalf("payload mismatch: (%q,%v) want %q", p, ok, hit.payload)
			}
			if a, ok := cur.Cell(1).Int64(); !ok || a != hit.amount {
				t.Fatalf("amount mismatch: (%d,%v) want %d", a, ok, hit.amount)
			}
			if u, ok := cur.Cell(2).Text(); !ok || u != hit.u2 {
				t.Fatalf("u2 mismatch: (%q,%v) want %q", u, ok, hit.u2)
			}
			_ = cur.Close()

			// Uppercase / braced UUID canonicalization must hit exact same row!
			cur, err = pSQL.Query(ctx, []any{hit.tid, strings.ToUpper(hit.u1), "{" + strings.ToUpper(hit.u2) + "}"})
			if err != nil || !cur.Next() {
				t.Fatalf("canonicalized UUID hit failed: err=%v", err)
			}
			_ = cur.Close()

			// Miss -> 0 rows
			cur, err = pSQL.Query(ctx, []any{miss.tid, miss.u1, miss.u2})
			if err != nil || cur.Next() {
				t.Fatalf("miss expected 0 rows: err=%v", err)
			}
			_ = cur.Close()

			// NULL -> 0 rows
			cur, err = pSQL.Query(ctx, []any{hit.tid, nil, hit.u2})
			if err != nil || cur.Next() {
				t.Fatalf("NULL param expected 0 rows: err=%v", err)
			}
			_ = cur.Close()

			// Malformed UUID -> must fail with error (never silently miss!)
			if _, err := pSQL.Query(ctx, []any{hit.tid, "not-a-uuid", hit.u2}); err == nil {
				t.Fatal("expected error for malformed UUID")
			}

			// Warm 0 allocs/op on Embedded SQL hit + miss (reordered WHERE too!)
			pReord, err := sess.Prepare(ctx, `SELECT payload, amount FROM edges WHERE u2 = $3 AND tenant_id = $1 AND u1 = $2`)
			if err != nil {
				t.Fatal(err)
			}
			defer pReord.Close()
			hitArgs := []any{hit.tid, hit.u1, hit.u2}
			missArgs := []any{miss.tid, miss.u1, miss.u2}
			var curReuse Cursor
			runEmb := func(args []any, wantRow bool) {
				if err := pReord.QueryInto(ctx, args, &curReuse); err != nil {
					t.Fatal(err)
				}
				if got := curReuse.Next(); got != wantRow {
					_ = curReuse.Close()
					t.Fatalf("Next=%v want %v", got, wantRow)
				}
				_ = curReuse.Close()
			}
			runEmb(hitArgs, true)
			runEmb(missArgs, false)
			if a := testing.AllocsPerRun(200, func() { runEmb(hitArgs, true) }); a != 0 {
				t.Fatalf("embedded composite hit allocs=%.2f, want 0", a)
			}
			if a := testing.AllocsPerRun(200, func() { runEmb(missArgs, false) }); a != 0 {
				t.Fatalf("embedded composite miss allocs=%.2f, want 0", a)
			}

			// 2. PGWire WriteDirectPGv3Params (text + 16-byte binary UUID params AND results!)
			colOIDs := []int32{pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDUUID}
			binFmt := []int16{0, 1, 1}
			var params [DirectWireMaxParams]DirectWireParam
			var tidBin [8]byte
			tidBin[0] = byte(hit.tid >> 56)
			tidBin[1] = byte(hit.tid >> 48)
			tidBin[2] = byte(hit.tid >> 40)
			tidBin[3] = byte(hit.tid >> 32)
			tidBin[4] = byte(hit.tid >> 24)
			tidBin[5] = byte(hit.tid >> 16)
			tidBin[6] = byte(hit.tid >> 8)
			tidBin[7] = byte(hit.tid)
			params[0] = DirectWireParam{OID: pgDirectOIDInt8, Format: 1, Raw: tidBin[:]}
			params[1] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: hit.u1Bin[:]}
			params[2] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: hit.u2Bin[:]}

			dst := make([]byte, 0, 256)
			dst, rows, handled, err := pSQL.WriteDirectPGv3Params(ctx, dst[:0], colOIDs, binFmt, &params, 3, nil)
			if err != nil || !handled || rows != 1 {
				t.Fatalf("WriteDirectPGv3Params bin hit: rows=%d handled=%v err=%v", rows, handled, err)
			}
			if !bytes.Contains(dst, []byte(hit.payload)) || !bytes.Contains(dst, hit.u2Bin[:]) {
				t.Fatalf("WriteDirectPGv3Params binary payload/uuid mismatch")
			}

			// Warm 0 allocs/op on PGWire WriteDirectPGv3Params (hit & miss)!
			if a := testing.AllocsPerRun(200, func() {
				var r int64
				var h bool
				var werr error
				dst, r, h, werr = pSQL.WriteDirectPGv3Params(ctx, dst[:0], colOIDs, binFmt, &params, 3, nil)
				if werr != nil || !h || r != 1 {
					t.Fatalf("hot bin hit: r=%d h=%v err=%v", r, h, werr)
				}
			}); a != 0 {
				t.Fatalf("WriteDirectPGv3Params hit allocs=%.2f, want 0", a)
			}
			var missParams [DirectWireMaxParams]DirectWireParam
			missParams[0] = params[0]
			missParams[1] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: miss.u1Bin[:]}
			missParams[2] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: miss.u2Bin[:]}
			if a := testing.AllocsPerRun(200, func() {
				var r int64
				var h bool
				var werr error
				dst, r, h, werr = pSQL.WriteDirectPGv3Params(ctx, dst[:0], colOIDs, binFmt, &missParams, 3, nil)
				if werr != nil || !h || r != 0 {
					t.Fatalf("hot bin miss: r=%d h=%v err=%v", r, h, werr)
				}
			}); a != 0 {
				t.Fatalf("WriteDirectPGv3Params miss allocs=%.2f, want 0", a)
			}

			// Malformed binary UUID length (15 bytes) must decline cleanly!
			badParams := params
			badParams[1] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: hit.u1Bin[:15]}
			if _, _, h, _ := pSQL.WriteDirectPGv3Params(ctx, dst[:0], colOIDs, binFmt, &badParams, 3, nil); h {
				t.Fatal("expected decline on malformed 15-byte binary UUID")
			}

			// Non-fused WriteDirectPGv3 also works!
			dst, rows, handled, err = pSQL.WriteDirectPGv3(ctx, dst[:0], colOIDs, nil, hitArgs, nil)
			if err != nil || !handled || rows != 1 || !bytes.Contains(dst, []byte(hit.u2)) {
				t.Fatalf("WriteDirectPGv3 text hit: rows=%d handled=%v err=%v", rows, handled, err)
			}

			// Live DML invalidation (UPDATE + DELETE)
			if _, err := sess.Exec(ctx, fmt.Sprintf(`UPDATE edges SET payload = 'updated-val' WHERE tenant_id = %d AND u1 = '%s' AND u2 = '%s'`, hit.tid, hit.u1, hit.u2)); err != nil {
				t.Fatal(err)
			}
			dst, rows, handled, err = pSQL.WriteDirectPGv3Params(ctx, dst[:0], colOIDs, binFmt, &params, 3, nil)
			if err != nil || !handled || rows != 1 || !bytes.Contains(dst, []byte("updated-val")) {
				t.Fatalf("UPDATE not visible: rows=%d handled=%v err=%v dst=%q", rows, handled, err, dst)
			}
			if _, err := sess.Exec(ctx, fmt.Sprintf(`DELETE FROM edges WHERE tenant_id = %d AND u1 = '%s' AND u2 = '%s'`, hit.tid, hit.u1, hit.u2)); err != nil {
				t.Fatal(err)
			}
			dst, rows, handled, err = pSQL.WriteDirectPGv3Params(ctx, dst[:0], colOIDs, binFmt, &params, 3, nil)
			if err != nil || !handled || rows != 0 {
				t.Fatalf("DELETE not visible: rows=%d handled=%v err=%v", rows, handled, err)
			}

			// database/sql/driver path parity
			pDRV, err := sess.conn.Prepare(`SELECT payload FROM edges WHERE tenant_id = ? AND u1 = ? AND u2 = ?`)
			if err != nil {
				t.Fatal(err)
			}
			defer pDRV.Close()
			dest := make([]sqldriver.Value, 1)
			r, err := pDRV.Query([]sqldriver.Value{sample[0].tid, sample[0].u1, sample[0].u2})
			if err != nil {
				t.Fatal(err)
			}
			if err := r.Next(dest); err != nil {
				_ = r.Close()
				t.Fatalf("database/sql hit err=%v", err)
			}
			var gotPayload string
			switch v := dest[0].(type) {
			case string:
				gotPayload = v
			case []byte:
				gotPayload = string(v)
			default:
				_ = r.Close()
				t.Fatalf("database/sql unexpected type %T: %v", dest[0], dest[0])
			}
			if gotPayload != sample[0].payload {
				_ = r.Close()
				t.Fatalf("database/sql hit mismatch: got=%q want=%q", gotPayload, sample[0].payload)
			}
			if err := r.Next(dest); !errors.Is(err, io.EOF) {
				_ = r.Close()
				t.Fatalf("expected EOF, got %v", err)
			}
			_ = r.Close()
		})
	}

	t.Run("columnar_above_262k_direct", func(t *testing.T) {
		const total = directColumnarMaxCachedRows + 1024
		db, sess, sample := setupCompositeIntUUIDUUIDDB(t, total, true, 0)
		defer db.Close()
		defer sess.Close()
		target := sample[len(sample)-1]
		p, err := sess.Prepare(ctx, `SELECT payload, amount FROM edges WHERE tenant_id = $1 AND u1 = $2 AND u2 = $3`)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		oids := []int32{pgDirectOIDText, pgDirectOIDInt8}
		var params [DirectWireMaxParams]DirectWireParam
		params[0] = DirectWireParam{OID: pgDirectOIDInt8, Format: 0, Raw: []byte(fmt.Sprint(target.tid))}
		params[1] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: target.u1Bin[:]}
		params[2] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: target.u2Bin[:]}
		dst := make([]byte, 0, 128)
		dst, rows, handled, err := p.WriteDirectPGv3Params(ctx, dst[:0], oids, nil, &params, 3, nil)
		if err != nil || !handled || rows != 1 || !bytes.Contains(dst, []byte(target.payload)) {
			t.Fatalf(">262K composite columnar failed: rows=%d handled=%v err=%v dst=%q", rows, handled, err, dst)
		}
		if a := testing.AllocsPerRun(200, func() {
			var r int64
			var h bool
			var werr error
			dst, r, h, werr = p.WriteDirectPGv3Params(ctx, dst[:0], oids, nil, &params, 3, nil)
			if werr != nil || !h || r != 1 {
				t.Fatalf(">262K hot hit failed: r=%d h=%v err=%v", r, h, werr)
			}
		}); a != 0 {
			t.Fatalf(">262K composite columnar allocs=%.2f, want 0", a)
		}
	})

	t.Run("concurrent_drop_table_race", func(t *testing.T) {
		db, s1, sample := setupCompositeIntUUIDUUIDDB(t, 64, false, 0)
		defer db.Close()
		defer s1.Close()
		s2, err := db.NewSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		p, err := s1.Prepare(ctx, `SELECT payload FROM edges WHERE tenant_id = $1 AND u1 = $2 AND u2 = $3`)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		hit := sample[0]
		cur, err := p.Query(ctx, []any{hit.tid, hit.u1, hit.u2})
		if err != nil {
			t.Fatal(err)
		}
		_ = cur.Next()
		_ = cur.Close()

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = s2.Exec(ctx, `DROP TABLE edges`)
		}()
		for range 200 {
			c2, qErr := p.Query(ctx, []any{hit.tid, hit.u1, hit.u2})
			if qErr != nil {
				if errors.Is(qErr, durable.ErrClosed) {
					t.Fatalf("leaked durable.ErrClosed during concurrent DROP TABLE: %v", qErr)
				}
				break
			}
			_ = c2.Next()
			_ = c2.Close()
		}
		wg.Wait()
	})
}

func BenchmarkCompositeIntUUIDUUID(b *testing.B) {
	ctx := context.Background()
	const rows = 50000
	for _, tc := range []struct {
		name      string
		columnar  bool
		extraCols int
	}{
		{"RowStore", false, 0},
		{"Columnar32Col", true, 27},
	} {
		b.Run(tc.name, func(b *testing.B) {
			db, sess, sample := setupCompositeIntUUIDUUIDDB(b, rows, tc.columnar, tc.extraCols)
			defer db.Close()
			defer sess.Close()
			p, err := sess.Prepare(ctx, `SELECT payload, amount, u2 FROM edges WHERE tenant_id = $1 AND u1 = $2 AND u2 = $3`)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			hit := sample[len(sample)/2]
			miss := makeCompTestRow(9999999)
			oids := []int32{pgDirectOIDText, pgDirectOIDInt8, pgDirectOIDUUID}
			binFmt := []int16{0, 1, 1}
			var hitParams, missParams [DirectWireMaxParams]DirectWireParam
			var tidBin [8]byte
			tidBin[0] = byte(hit.tid >> 56)
			tidBin[1] = byte(hit.tid >> 48)
			tidBin[2] = byte(hit.tid >> 40)
			tidBin[3] = byte(hit.tid >> 32)
			tidBin[4] = byte(hit.tid >> 24)
			tidBin[5] = byte(hit.tid >> 16)
			tidBin[6] = byte(hit.tid >> 8)
			tidBin[7] = byte(hit.tid)
			hitParams[0] = DirectWireParam{OID: pgDirectOIDInt8, Format: 1, Raw: tidBin[:]}
			hitParams[1] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: hit.u1Bin[:]}
			hitParams[2] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: hit.u2Bin[:]}
			missParams[0] = hitParams[0]
			missParams[1] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: miss.u1Bin[:]}
			missParams[2] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: miss.u2Bin[:]}
			dst := make([]byte, 0, 256)
			hitArgs := []any{hit.tid, hit.u1, hit.u2}
			missArgs := []any{miss.tid, miss.u1, miss.u2}

			b.Run("PGWireBin_Hit", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					dst, _, _, _ = p.WriteDirectPGv3Params(ctx, dst[:0], oids, binFmt, &hitParams, 3, nil)
				}
			})
			b.Run("PGWireBin_Miss", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					dst, _, _, _ = p.WriteDirectPGv3Params(ctx, dst[:0], oids, binFmt, &missParams, 3, nil)
				}
			})
			b.Run("Embedded_Hit", func(b *testing.B) {
				var cur Cursor
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					_ = p.QueryInto(ctx, hitArgs, &cur)
					_ = cur.Next()
					_ = cur.Close()
				}
			})
			b.Run("Embedded_Miss", func(b *testing.B) {
				var cur Cursor
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					_ = p.QueryInto(ctx, missArgs, &cur)
					_ = cur.Next()
					_ = cur.Close()
				}
			})
		})
	}
}

func TestCompositePointBPCharAndNameDeclineAndTypedUpdate(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "comp_typed.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	mustExecSQL(t, sess, `CREATE TABLE bp_tbl (code CHAR(5) PRIMARY KEY, v BIGINT)`)
	mustExecSQL(t, sess, `INSERT INTO bp_tbl (code, v) VALUES ('ab', 42)`)
	if got := mustQueryInt64(t, sess, `SELECT v FROM bp_tbl WHERE code = 'ab   '`); got != 42 {
		t.Fatalf("CHAR(5) padded lookup = %d, want 42", got)
	}
	if tbl := sess.conn.db.tables.get("bp_tbl"); resolvePKColKind(tbl, "/code", "code") != pkKindUnknown {
		t.Fatal("expected pkKindUnknown for CHAR(5) PK")
	}

	mustExecSQL(t, sess, `CREATE TABLE nm_tbl (nm NAME PRIMARY KEY, v BIGINT)`)
	longKey := strings.Repeat("n", 70)
	mustExecSQL(t, sess, fmt.Sprintf(`INSERT INTO nm_tbl (nm, v) VALUES ('%s', 7)`, longKey))
	if tbl := sess.conn.db.tables.get("nm_tbl"); resolvePKColKind(tbl, "/nm", "nm") != pkKindUnknown {
		t.Fatal("expected pkKindUnknown for NAME PK")
	}
	if got := mustQueryInt64(t, sess, fmt.Sprintf(`SELECT v FROM nm_tbl WHERE nm = '%s'`, longKey)); got != 7 {
		t.Fatalf("NAME overlong lookup = %d, want 7", got)
	}

	// Composite PK UPDATE with uppercase UUID in WHERE hits row, malformed UUID errors.
	mustExecSQL(t, sess, `CREATE TABLE u_comp (a BIGINT NOT NULL, b UUID NOT NULL, v BIGINT, PRIMARY KEY (a, b))`)
	mustExecSQL(t, sess, `INSERT INTO u_comp (a, b, v) VALUES (1, '550e8400-e29b-41d4-a716-446655440000', 10)`)
	if _, err := sess.Exec(ctx, `UPDATE u_comp SET v = 20 WHERE a = 1 AND b = '550E8400-E29B-41D4-A716-446655440000'`); err != nil {
		t.Fatalf("UPDATE uppercase UUID: %v", err)
	}
	if got := mustQueryInt64(t, sess, `SELECT v FROM u_comp WHERE a = 1 AND b = '550e8400-e29b-41d4-a716-446655440000'`); got != 20 {
		t.Fatalf("updated v = %d, want 20", got)
	}
	if _, err := sess.Exec(ctx, `UPDATE u_comp SET v = 30 WHERE a = 1 AND b = 'not-a-uuid'`); err == nil {
		t.Fatal("expected error for malformed UUID in composite PK UPDATE")
	}
	if _, err := sess.Exec(ctx, `DELETE FROM u_comp WHERE a = 1 AND b = 'not-a-uuid'`); err == nil {
		t.Fatal("expected error for malformed UUID in composite PK DELETE")
	}
}
