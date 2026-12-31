package driver

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/orderedkey"
)

type membershipRow struct {
	tenantID int64
	entityID string
	memberID string
	entBin   [16]byte
	memBin   [16]byte
	score    int64
	label    string
}

func makeUUIDAt(tag byte, idx int) (string, [16]byte) {
	s := fmt.Sprintf("00000000-0000-4000-%02x00-%012x", tag, idx)
	var b [16]byte
	_, _ = hex.Decode(b[:], []byte(strings.ReplaceAll(s, "-", "")))
	return s, b
}

func decodePGv3DataRows(t testing.TB, raw []byte) [][][]byte {
	t.Helper()
	var rows [][][]byte
	pos := 0
	for pos < len(raw) {
		if raw[pos] != 'D' {
			t.Fatalf("unexpected msg byte %q at %d", raw[pos], pos)
		}
		if pos+7 > len(raw) {
			t.Fatalf("truncated DataRow header at %d", pos)
		}
		msgLen := int(binary.BigEndian.Uint32(raw[pos+1 : pos+5]))
		end := pos + 1 + msgLen
		if end > len(raw) {
			t.Fatalf("truncated DataRow body at %d", pos)
		}
		ncols := int(binary.BigEndian.Uint16(raw[pos+5 : pos+7]))
		cur := pos + 7
		row := make([][]byte, ncols)
		for c := range ncols {
			if cur+4 > end {
				t.Fatalf("truncated col len at %d", cur)
			}
			clen := int(int32(binary.BigEndian.Uint32(raw[cur : cur+4])))
			cur += 4
			if clen == -1 {
				row[c] = nil
				continue
			}
			if cur+clen > end {
				t.Fatalf("truncated col body at %d", cur)
			}
			row[c] = raw[cur : cur+clen]
			cur += clen
		}
		if cur != end {
			t.Fatalf("trailing bytes in DataRow: cur=%d end=%d", cur, end)
		}
		rows = append(rows, row)
		pos = end
	}
	return rows
}

func setupMembershipColumnarDB(tb testing.TB, tenants, entitiesPerTenant, membersPerEntity int, wide bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "memberships.vdb"))
	if err != nil {
		tb.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatal(err)
	}
	ddl := `CREATE TABLE memberships (
		tenant_id BIGINT NOT NULL,
		entity_id UUID NOT NULL,
		member_id UUID NOT NULL,
		score BIGINT NOT NULL,
		label TEXT NOT NULL,
		PRIMARY KEY (tenant_id, entity_id, member_id)
	) USING columnar`
	if _, err := sess.Exec(ctx, ddl); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatal(err)
	}
	// Seed one row so the table handle and schema are initialized.
	e0, _ := makeUUIDAt(0x80, 0)
	m0, _ := makeUUIDAt(0xa0, 0)
	if _, err := sess.Exec(ctx, fmt.Sprintf(
		`INSERT INTO memberships (tenant_id, entity_id, member_id, score, label) VALUES (0, '%s', '%s', 0, 'seed')`, e0, m0,
	)); err != nil {
		tb.Fatal(err)
	}
	core := db.connector.db
	core.mu.RLock()
	tbl := core.tables.get("memberships")
	core.mu.RUnlock()
	if tbl == nil || tbl.collection == nil {
		tb.Fatal("missing memberships table")
	}

	total := tenants * entitiesPerTenant * membersPerEntity
	specs := make([]columnbatch.ColSpec, len(tbl.columnarSchema.Columns))
	for i, name := range tbl.columnarSchema.Columns {
		specs[i] = columnbatch.ColSpec{Name: name, Type: tbl.columnarSchema.Types[i]}
	}
	tidIdx := tbl.columnarSchema.IndexOf("tenant_id")
	entIdx := tbl.columnarSchema.IndexOf("entity_id")
	memIdx := tbl.columnarSchema.IndexOf("member_id")
	scoreIdx := tbl.columnarSchema.IndexOf("score")
	labelIdx := tbl.columnarSchema.IndexOf("label")

	buildKey := func(dst []byte, tid int64, ent, mem string) []byte {
		dst = orderedkey.AppendInt64Ascending(dst[:0], tid)
		dst, _ = orderedkey.AppendString(dst, []byte(ent), orderedkey.Ascending)
		dst, _ = orderedkey.AppendString(dst, []byte(mem), orderedkey.Ascending)
		return dst
	}

	if wide {
		var wb columnbatch.WideBatch
		wb.ResetSchema(specs...)
		nw := columnbatch.NullWords(total)
		for i := range wb.Cols {
			wb.Cols[i].Rows = total
			wb.Cols[i].Nulls = make([]uint64, nw)
			if wb.Cols[i].Type == columnbatch.TypeInt64 {
				wb.Cols[i].I64 = make([]int64, total)
			} else if wb.Cols[i].Type == columnbatch.TypeBytes {
				wb.Cols[i].Refs = make([]uint64, total)
			}
		}
		keys := make([][]byte, total)
		var kbuf [256]byte
		r := 0
		for tid := int64(1); tid <= int64(tenants); tid++ {
			for e := range entitiesPerTenant {
				es, _ := makeUUIDAt(0x80, e)
				for m := range membersPerEntity {
					ms, _ := makeUUIDAt(0xa0, m)
					keys[r] = append([]byte(nil), buildKey(kbuf[:0], tid, es, ms)...)
					wb.Cols[tidIdx].I64[r] = tid
					off := len(wb.Cols[entIdx].Arena)
					wb.Cols[entIdx].Arena = append(wb.Cols[entIdx].Arena, es...)
					wb.Cols[entIdx].Refs[r] = columnbatch.PackRef(off, len(es))
					off = len(wb.Cols[memIdx].Arena)
					wb.Cols[memIdx].Arena = append(wb.Cols[memIdx].Arena, ms...)
					wb.Cols[memIdx].Refs[r] = columnbatch.PackRef(off, len(ms))
					wb.Cols[scoreIdx].I64[r] = tid*10000 + int64(e)*100 + int64(m)
					lbl := fmt.Sprintf("lbl-%d-%d-%d", tid, e, m)
					off = len(wb.Cols[labelIdx].Arena)
					wb.Cols[labelIdx].Arena = append(wb.Cols[labelIdx].Arena, lbl...)
					wb.Cols[labelIdx].Refs[r] = columnbatch.PackRef(off, len(lbl))
					r++
				}
			}
		}
		wb.Rows = total
		if err := tbl.collection.PutColumnarWideBatch(keys, &wb, nil, []int{entIdx, memIdx}); err != nil {
			tb.Fatal(err)
		}
		return db, sess
	}

	const chunk = 512
	var kbuf [256]byte
	keys := make([][]byte, 0, chunk)
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	flush := func() {
		if len(keys) == 0 {
			return
		}
		if err := tbl.collection.PutColumnarBatch(keys, batch); err != nil {
			tb.Fatal(err)
		}
		keys = keys[:0]
		batch.ResetSchema(specs...)
	}
	batch.ResetSchema(specs...)
	for tid := int64(1); tid <= int64(tenants); tid++ {
		for e := range entitiesPerTenant {
			es, _ := makeUUIDAt(0x80, e)
			for m := range membersPerEntity {
				ms, _ := makeUUIDAt(0xa0, m)
				keys = append(keys, append([]byte(nil), buildKey(kbuf[:0], tid, es, ms)...))
				for ci := range batch.Cols {
					batch.Cols[ci].Rows++
				}
				batch.Cols[tidIdx].I64 = append(batch.Cols[tidIdx].I64, tid)
				off := len(batch.Cols[entIdx].Arena)
				batch.Cols[entIdx].Arena = append(batch.Cols[entIdx].Arena, es...)
				batch.Cols[entIdx].Refs = append(batch.Cols[entIdx].Refs, columnbatch.PackRef(off, len(es)))
				off = len(batch.Cols[memIdx].Arena)
				batch.Cols[memIdx].Arena = append(batch.Cols[memIdx].Arena, ms...)
				batch.Cols[memIdx].Refs = append(batch.Cols[memIdx].Refs, columnbatch.PackRef(off, len(ms)))
				batch.Cols[scoreIdx].I64 = append(batch.Cols[scoreIdx].I64, tid*10000+int64(e)*100+int64(m))
				lbl := fmt.Sprintf("lbl-%d-%d-%d", tid, e, m)
				off = len(batch.Cols[labelIdx].Arena)
				batch.Cols[labelIdx].Arena = append(batch.Cols[labelIdx].Arena, lbl...)
				batch.Cols[labelIdx].Refs = append(batch.Cols[labelIdx].Refs, columnbatch.PackRef(off, len(lbl)))
				batch.Rows++
				if batch.Rows >= chunk {
					flush()
				}
			}
		}
	}
	flush()
	return db, sess
}

func TestColumnarPrefixCompositeIntUUIDUUID(t *testing.T) {
	for _, tc := range []struct {
		name     string
		tenants  int
		entities int
		members  int
		wide     bool
	}{
		{"v1_multileaf", 5, 30, 20, false},
		{"wide_12k", 4, 50, 60, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, sess := setupMembershipColumnarDB(t, tc.tenants, tc.entities, tc.members, tc.wide)
			defer sess.Close()
			defer db.Close()

			const sqlText = `SELECT member_id, score, label FROM memberships WHERE tenant_id = $1 AND entity_id = $2 ORDER BY member_id`
			p, err := sess.Prepare(ctx, sqlText)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()

			targetTID := int64(2)
			targetEnt, targetEntBin := makeUUIDAt(0x80, 15)
			colOIDs := []int32{pgDirectOIDUUID, pgDirectOIDInt8, pgDirectOIDText}

			// 1. WriteDirectPGv3 (text format) parity against Query.
			raw, nRows, handled, err := p.WriteDirectPGv3(ctx, nil, colOIDs, nil, []any{targetTID, targetEnt}, nil)
			if err != nil || !handled || nRows != int64(tc.members) {
				t.Fatalf("WriteDirectPGv3: rows=%d handled=%v err=%v want=%d", nRows, handled, err, tc.members)
			}
			gotRows := decodePGv3DataRows(t, raw)

			cur, err := p.Query(ctx, []any{targetTID, targetEnt})
			if err != nil {
				t.Fatal(err)
			}
			for i := range gotRows {
				if !cur.Next() {
					t.Fatalf("cursor ended early at %d: %v", i, cur.Close())
				}
				c0, _ := cur.Cell(0).Text()
				c1, _ := cur.Cell(1).Int64()
				c2, _ := cur.Cell(2).Text()
				if string(gotRows[i][0]) != c0 ||
					string(gotRows[i][1]) != strconv.FormatInt(c1, 10) ||
					string(gotRows[i][2]) != c2 {
					_ = cur.Close()
					t.Fatalf("row %d mismatch: direct=%q/%q/%q query=%q/%d/%q", i, gotRows[i][0], gotRows[i][1], gotRows[i][2], c0, c1, c2)
				}
			}
			if cur.Next() {
				_ = cur.Close()
				t.Fatalf("expected EOF, got extra row")
			}
			_ = cur.Close()

			// 2. WriteDirectPGv3Params (binary UUID params + binary UUID/Int8 results).
			binFmt := []int16{1, 1, 0}
			var tidBin [8]byte
			binary.BigEndian.PutUint64(tidBin[:], uint64(targetTID))
			var params [DirectWireMaxParams]DirectWireParam
			params[0] = DirectWireParam{OID: pgDirectOIDInt8, Format: 1, Raw: tidBin[:]}
			params[1] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: targetEntBin[:]}
			buf := make([]byte, 0, 16384)
			buf, nRows, handled, err = p.WriteDirectPGv3Params(ctx, buf[:0], colOIDs, binFmt, &params, 2, nil)
			if err != nil || !handled || nRows != int64(tc.members) {
				t.Fatalf("WriteDirectPGv3Params: rows=%d handled=%v err=%v", nRows, handled, err)
			}
			binRows := decodePGv3DataRows(t, buf)
			if len(binRows) != tc.members {
				t.Fatalf("bin rows = %d, want %d", len(binRows), tc.members)
			}
			_, m0Bin := makeUUIDAt(0xa0, 0)
			if !bytes.Equal(binRows[0][0], m0Bin[:]) {
				t.Fatalf("first binary member_id mismatch")
			}
			if int64(binary.BigEndian.Uint64(binRows[0][1])) != targetTID*10000+15*100 {
				t.Fatalf("first binary score mismatch")
			}

			// Warm 0 allocs/op on v1 WriteDirectPGv3Params (non-race builds)!
			if !tc.wide && !raceDetectorEnabled() {
				allocs := testing.AllocsPerRun(200, func() {
					var r int64
					var h bool
					var werr error
					buf, r, h, werr = p.WriteDirectPGv3Params(ctx, buf[:0], colOIDs, binFmt, &params, 2, nil)
					if werr != nil || !h || r != int64(tc.members) {
						t.Fatalf("hot: r=%d h=%v err=%v", r, h, werr)
					}
				})
				if allocs != 0 {
					t.Fatalf("v1 WriteDirectPGv3Params allocs = %.2f, want 0", allocs)
				}
			}

			// 3. LIMIT + OFFSET + out-of-order params.
			const limOffSQL = `SELECT member_id, score FROM memberships WHERE entity_id = $2 AND tenant_id = $1 ORDER BY member_id LIMIT $3 OFFSET $4`
			pLO, err := sess.Prepare(ctx, limOffSQL)
			if err != nil {
				t.Fatal(err)
			}
			defer pLO.Close()
			loOIDs := []int32{pgDirectOIDUUID, pgDirectOIDInt8}
			rawLO, nLO, hLO, err := pLO.WriteDirectPGv3(ctx, nil, loOIDs, nil, []any{targetTID, targetEnt, int64(5), int64(3)}, nil)
			if err != nil || !hLO || nLO != 5 {
				t.Fatalf("LIMIT/OFFSET: rows=%d handled=%v err=%v", nLO, hLO, err)
			}
			loRows := decodePGv3DataRows(t, rawLO)
			for i := range 5 {
				wantScore := strconv.FormatInt(targetTID*10000+15*100+int64(3+i), 10)
				if string(loRows[i][1]) != wantScore {
					t.Fatalf("LIMIT/OFFSET row %d: score=%q want=%q", i, loRows[i][1], wantScore)
				}
			}
			// LIMIT 0 returns 0 rows cleanly.
			_, n0, h0, err := pLO.WriteDirectPGv3(ctx, nil, loOIDs, nil, []any{targetTID, targetEnt, int64(0), int64(3)}, nil)
			if err != nil || !h0 || n0 != 0 {
				t.Fatalf("LIMIT 0: rows=%d handled=%v err=%v", n0, h0, err)
			}
			// NULL bound returns 0 rows cleanly.
			_, nNull, hNull, err := p.WriteDirectPGv3(ctx, nil, colOIDs, nil, []any{nil, targetEnt}, nil)
			if err != nil || !hNull || nNull != 0 {
				t.Fatalf("NULL bound: rows=%d handled=%v err=%v", nNull, hNull, err)
			}
		})
	}
}

func TestColumnarPrefixCompositeIntBigintAndSingleBetween(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "ranges.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	if _, err := sess.Exec(ctx, `CREATE TABLE events (tenant_id INT NOT NULL, seq BIGINT NOT NULL, val BIGINT NOT NULL, PRIMARY KEY (tenant_id, seq)) USING columnar`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE items (id BIGINT NOT NULL, val BIGINT NOT NULL, PRIMARY KEY (id)) USING columnar`); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	sb.WriteString(`INSERT INTO events (tenant_id, seq, val) VALUES `)
	first := true
	for tid := 1; tid <= 4; tid++ {
		for seq := 1; seq <= 30; seq++ {
			if !first {
				sb.WriteByte(',')
			}
			first = false
			fmt.Fprintf(&sb, "(%d,%d,%d)", tid, seq, tid*100+seq)
		}
	}
	if _, err := sess.Exec(ctx, sb.String()); err != nil {
		t.Fatal(err)
	}
	sb.Reset()
	sb.WriteString(`INSERT INTO items (id, val) VALUES `)
	for i := 1; i <= 100; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d,%d)", i, i*10)
	}
	if _, err := sess.Exec(ctx, sb.String()); err != nil {
		t.Fatal(err)
	}

	// Composite (INT, BIGINT) prefix + range.
	p1, err := sess.Prepare(ctx, `SELECT seq, val FROM events WHERE tenant_id = $1 AND seq BETWEEN $2 AND $3 ORDER BY seq`)
	if err != nil {
		t.Fatal(err)
	}
	defer p1.Close()
	raw1, n1, h1, err := p1.WriteDirectPGv3(ctx, nil, []int32{pgDirectOIDInt8, pgDirectOIDInt8}, nil, []any{int64(2), int64(10), int64(15)}, nil)
	if err != nil || !h1 || n1 != 6 {
		t.Fatalf("comp2 BETWEEN: rows=%d handled=%v err=%v", n1, h1, err)
	}
	r1 := decodePGv3DataRows(t, raw1)
	if string(r1[0][0]) != "10" || string(r1[5][0]) != "15" {
		t.Fatalf("comp2 BETWEEN bounds mismatch: %q..%q", r1[0][0], r1[5][0])
	}

	// Composite (INT, BIGINT) exclusive lower + inclusive upper.
	p2, err := sess.Prepare(ctx, `SELECT seq FROM events WHERE tenant_id = $1 AND seq > $2 AND seq <= $3`)
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	raw2, n2, h2, err := p2.WriteDirectPGv3(ctx, nil, []int32{pgDirectOIDInt8}, nil, []any{int64(3), int64(5), int64(8)}, nil)
	if err != nil || !h2 || n2 != 3 {
		t.Fatalf("comp2 > AND <=: rows=%d handled=%v err=%v", n2, h2, err)
	}
	r2 := decodePGv3DataRows(t, raw2)
	if string(r2[0][0]) != "6" || string(r2[2][0]) != "8" {
		t.Fatalf("comp2 > AND <= values mismatch")
	}

	// Single-PK BETWEEN.
	p3, err := sess.Prepare(ctx, `SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer p3.Close()
	raw3, n3, h3, err := p3.WriteDirectPGv3(ctx, nil, []int32{pgDirectOIDInt8, pgDirectOIDInt8}, nil, []any{int64(25), int64(34)}, nil)
	if err != nil || !h3 || n3 != 10 {
		t.Fatalf("single BETWEEN: rows=%d handled=%v err=%v", n3, h3, err)
	}
	r3 := decodePGv3DataRows(t, raw3)
	if string(r3[0][0]) != "25" || string(r3[9][0]) != "34" {
		t.Fatalf("single BETWEEN values mismatch")
	}
	// Warm 0 allocs/op on single-PK BETWEEN (non-race builds)!
	buf := make([]byte, 0, 1024)
	betweenArgs := []any{int64(25), int64(34)}
	betweenOIDs := []int32{pgDirectOIDInt8, pgDirectOIDInt8}
	if !raceDetectorEnabled() {
		if a := testing.AllocsPerRun(200, func() {
			var r int64
			var h bool
			var werr error
			buf, r, h, werr = p3.WriteDirectPGv3(ctx, buf[:0], betweenOIDs, nil, betweenArgs, nil)
			if werr != nil || !h || r != 10 {
				t.Fatalf("hot single BETWEEN: r=%d h=%v err=%v", r, h, werr)
			}
		}); a != 0 {
			t.Fatalf("single BETWEEN allocs = %.2f, want 0", a)
		}
	}
}

func TestColumnarPrefixRejectsUnsupportedShapes(t *testing.T) {
	ctx := context.Background()
	db, sess := setupMembershipColumnarDB(t, 2, 5, 5, false)
	defer sess.Close()
	defer db.Close()

	rejected := []string{
		`SELECT DISTINCT ON (member_id) member_id, score FROM memberships WHERE tenant_id = $1 AND entity_id = $2 ORDER BY member_id`,
		`SELECT member_id, score FROM memberships WHERE tenant_id = $1 AND entity_id = $2 ORDER BY member_id DESC`,
		`SELECT member_id, score FROM memberships WHERE tenant_id = $1 ORDER BY member_id`,
		`SELECT member_id, score FROM memberships WHERE tenant_id = $1 AND entity_id = $2 AND score > 0`,
		`SELECT member_id, score FROM memberships WHERE tenant_id = $1 OR entity_id = $2`,
	}
	e0, _ := makeUUIDAt(0x80, 0)
	for _, q := range rejected {
		p, err := sess.Prepare(ctx, q)
		if err != nil {
			t.Fatalf("prepare %q: %v", q, err)
		}
		sc := p.statement.directColumnarScan()
		if sc != nil && sc.prefixRange != nil {
			_ = p.Close()
			t.Fatalf("expected prefixRange == nil for %q", q)
		}
		_ = p.Close()
	}

	// Sanity check DISTINCT ON still executes correctly via fallback path.
	rows, err := sess.Query(ctx, `SELECT DISTINCT ON (member_id) member_id, score FROM memberships WHERE tenant_id = $1 AND entity_id = $2 ORDER BY member_id`, int64(1), e0)
	if err != nil {
		t.Fatalf("DISTINCT ON query failed: %v", err)
	}
	defer rows.Close()
	_ = durable.ErrClosed
}

func BenchmarkColumnarPrefixCompositeUUID(b *testing.B) {
	ctx := context.Background()
	db, sess := setupMembershipColumnarDB(b, 5, 40, 25, false)
	defer sess.Close()
	defer db.Close()

	p, err := sess.Prepare(ctx, `SELECT member_id, score, label FROM memberships WHERE tenant_id = $1 AND entity_id = $2 ORDER BY member_id`)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	_, targetEntBin := makeUUIDAt(0x80, 20)
	colOIDs := []int32{pgDirectOIDUUID, pgDirectOIDInt8, pgDirectOIDText}
	binFmt := []int16{1, 1, 0}
	var tidBin [8]byte
	binary.BigEndian.PutUint64(tidBin[:], 3)
	var params [DirectWireMaxParams]DirectWireParam
	params[0] = DirectWireParam{OID: pgDirectOIDInt8, Format: 1, Raw: tidBin[:]}
	params[1] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: targetEntBin[:]}
	buf := make([]byte, 0, 8192)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var r int64
		var h bool
		var werr error
		buf, r, h, werr = p.WriteDirectPGv3Params(ctx, buf[:0], colOIDs, binFmt, &params, 2, nil)
		if werr != nil || !h || r != 25 {
			b.Fatalf("r=%d h=%v err=%v", r, h, werr)
		}
	}
}

func BenchmarkColumnarPrefixCompositeUUIDWide(b *testing.B) {
	ctx := context.Background()
	db, sess := setupMembershipColumnarDB(b, 4, 50, 60, true)
	defer sess.Close()
	defer db.Close()

	p, err := sess.Prepare(ctx, `SELECT member_id, score, label FROM memberships WHERE tenant_id = $1 AND entity_id = $2 ORDER BY member_id`)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	_, targetEntBin := makeUUIDAt(0x80, 25)
	colOIDs := []int32{pgDirectOIDUUID, pgDirectOIDInt8, pgDirectOIDText}
	binFmt := []int16{1, 1, 0}
	var tidBin [8]byte
	binary.BigEndian.PutUint64(tidBin[:], 2)
	var params [DirectWireMaxParams]DirectWireParam
	params[0] = DirectWireParam{OID: pgDirectOIDInt8, Format: 1, Raw: tidBin[:]}
	params[1] = DirectWireParam{OID: pgDirectOIDUUID, Format: 1, Raw: targetEntBin[:]}
	buf := make([]byte, 0, 16384)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var r int64
		var h bool
		var werr error
		buf, r, h, werr = p.WriteDirectPGv3Params(ctx, buf[:0], colOIDs, binFmt, &params, 2, nil)
		if werr != nil || !h || r != 60 {
			b.Fatalf("r=%d h=%v err=%v", r, h, werr)
		}
	}
}

func setupPrefixWireBinDB(tb testing.TB, nRows int, withNulls bool) (*Database, *Session) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "prefix_wire_bin.vdb"))
	if err != nil {
		tb.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		tb.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE pw_single (
		id BIGINT PRIMARY KEY,
		i4 INT,
		i2 SMALLINT,
		price DOUBLE PRECISION,
		paid BOOLEAN
	) USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE pw_comp (
		tenant_id BIGINT NOT NULL,
		seq BIGINT NOT NULL,
		i4 INT,
		i2 SMALLINT,
		price DOUBLE PRECISION,
		paid BOOLEAN,
		PRIMARY KEY (tenant_id, seq)
	) USING columnar`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatal(err)
	}
	var bSingle, bComp strings.Builder
	bSingle.WriteString(`INSERT INTO pw_single (id, i4, i2, price, paid) VALUES `)
	bComp.WriteString(`INSERT INTO pw_comp (tenant_id, seq, i4, i2, price, paid) VALUES `)
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			bSingle.WriteByte(',')
			bComp.WriteByte(',')
		}
		i4s := fmt.Sprintf("%d", i*100-50000)
		i2s := fmt.Sprintf("%d", (i%2000)-1000)
		prs := fmt.Sprintf("%.2f", float64(i)*1.25)
		pds := "false"
		if i%3 == 0 {
			pds = "true"
		}
		if withNulls {
			if i%7 == 0 {
				i4s = "NULL"
			}
			if i%11 == 0 {
				i2s = "NULL"
			}
			if i%13 == 0 {
				prs = "NULL"
			}
			if i%5 == 0 {
				pds = "NULL"
			}
		}
		fmt.Fprintf(&bSingle, "(%d, %s, %s, %s, %s)", i, i4s, i2s, prs, pds)
		tid := int64(1 + (i-1)/250)
		seq := int64(((i - 1) % 250) + 1)
		fmt.Fprintf(&bComp, "(%d, %d, %s, %s, %s, %s)", tid, seq, i4s, i2s, prs, pds)
	}
	if _, err := sess.Exec(ctx, bSingle.String()); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatal(err)
	}
	if _, err := sess.Exec(ctx, bComp.String()); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatal(err)
	}
	return db, sess
}

func encodePrefixWireRef(tb testing.TB, sess *Session, q string, oids []int32, args ...any) ([]byte, int64) {
	tb.Helper()
	rows, err := sess.Query(context.Background(), q, args...)
	if err != nil {
		tb.Fatalf("ref query %q: %v", q, err)
	}
	defer rows.Close()
	var out []byte
	var cnt int64
	for rows.Next() {
		out = append(out, 'D', 0, 0, 0, 0)
		start := len(out) - 5
		out = binary.BigEndian.AppendUint16(out, uint16(len(oids)))
		for i, oid := range oids {
			cell := rows.Cell(i)
			if cell.IsNull() {
				out = binary.BigEndian.AppendUint32(out, 0xffffffff)
				continue
			}
			switch oid {
			case pgDirectOIDInt8:
				v, _ := cell.Int64()
				out = binary.BigEndian.AppendUint32(out, 8)
				out = binary.BigEndian.AppendUint64(out, uint64(v))
			case pgDirectOIDInt4:
				v, _ := cell.Int64()
				out = binary.BigEndian.AppendUint32(out, 4)
				out = binary.BigEndian.AppendUint32(out, uint32(int32(v)))
			case pgDirectOIDInt2:
				v, _ := cell.Int64()
				out = binary.BigEndian.AppendUint32(out, 2)
				out = binary.BigEndian.AppendUint16(out, uint16(int16(v)))
			case pgDirectOIDFloat8:
				v, _ := cell.Float64()
				out = binary.BigEndian.AppendUint32(out, 8)
				out = binary.BigEndian.AppendUint64(out, math.Float64bits(v))
			case pgDirectOIDBool:
				b, _ := cell.Bool()
				out = binary.BigEndian.AppendUint32(out, 1)
				if b {
					out = append(out, 1)
				} else {
					out = append(out, 0)
				}
			default:
				tb.Fatalf("unexpected oid %d", oid)
			}
		}
		binary.BigEndian.PutUint32(out[start+1:start+5], uint32(len(out)-start-1))
		cnt++
	}
	if err := rows.Close(); err != nil {
		tb.Fatalf("ref close: %v", err)
	}
	return out, cnt
}

func TestColumnarPrefixBinaryWireJITParityAndZeroAlloc(t *testing.T) {
	ctx := context.Background()
	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2, pgDirectOIDFloat8, pgDirectOIDBool}
	binFmt := []int16{1}

	for _, withNulls := range []bool{false, true} {
		name := "nonnull"
		if withNulls {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			db, sess := setupPrefixWireBinDB(t, 500, withNulls)
			defer sess.Close()
			defer db.Close()

			cases := []struct {
				label string
				sql   string
				args  []any
				wantN int64
			}{
				{
					label: "single_range_full",
					sql:   `SELECT id, i4, i2, price, paid FROM pw_single WHERE id >= $1 AND id <= $2`,
					args:  []any{int64(1), int64(250)},
					wantN: 250,
				},
				{
					label: "single_range_offset_limit",
					sql:   `SELECT id, i4, i2, price, paid FROM pw_single WHERE id >= $1 AND id <= $2 OFFSET 5 LIMIT 130`,
					args:  []any{int64(1), int64(300)},
					wantN: 130,
				},
				{
					label: "comp_prefix_full",
					sql:   `SELECT seq, i4, i2, price, paid FROM pw_comp WHERE tenant_id = $1 AND seq >= $2`,
					args:  []any{int64(1), int64(1)},
					wantN: 250,
				},
				{
					label: "comp_prefix_offset_limit",
					sql:   `SELECT seq, i4, i2, price, paid FROM pw_comp WHERE tenant_id = $1 AND seq >= $2 OFFSET 5 LIMIT 130`,
					args:  []any{int64(2), int64(1)},
					wantN: 130,
				},
			}
			for _, tc := range cases {
				t.Run(tc.label, func(t *testing.T) {
					p, err := sess.Prepare(ctx, tc.sql)
					if err != nil {
						t.Fatalf("prepare: %v", err)
					}
					defer p.Close()

					buf := make([]byte, 0, 16384)
					got, gotN, handled, err := p.WriteDirectPGv3(ctx, buf[:0], oids, binFmt, tc.args, nil)
					if err != nil || !handled || gotN != tc.wantN {
						t.Fatalf("WriteDirectPGv3: gotN=%d want=%d handled=%v err=%v", gotN, tc.wantN, handled, err)
					}
					want, wantN := encodePrefixWireRef(t, sess, tc.sql, oids, tc.args...)
					if gotN != wantN || !bytes.Equal(got, want) {
						t.Fatalf("binary byte mismatch: gotN=%d wantN=%d gotLen=%d wantLen=%d", gotN, wantN, len(got), len(want))
					}

					// Exercise streaming flush callback path (non-nil flush).
					var flushed bytes.Buffer
					tail, fN, fH, fErr := p.WriteDirectPGv3(ctx, buf[:0], oids, binFmt, tc.args, func(chunk []byte) error {
						flushed.Write(chunk)
						return nil
					})
					if fErr != nil || !fH || fN != tc.wantN {
						t.Fatalf("flush WriteDirectPGv3: fN=%d fH=%v fErr=%v", fN, fH, fErr)
					}
					flushed.Write(tail)
					if !bytes.Equal(flushed.Bytes(), want) {
						t.Fatalf("flushed binary byte mismatch: gotLen=%d wantLen=%d", flushed.Len(), len(want))
					}

					// Warm 0 allocs/op (non-race builds).
					if !raceDetectorEnabled() && !strings.Contains(tc.label, "offset_limit") {
						allocs := testing.AllocsPerRun(200, func() {
							var n int64
							var h bool
							var werr error
							buf, n, h, werr = p.WriteDirectPGv3(ctx, buf[:0], oids, binFmt, tc.args, nil)
							if werr != nil || !h || n != tc.wantN {
								t.Fatalf("hot exec: n=%d h=%v err=%v", n, h, werr)
							}
						})
						if allocs != 0 {
							t.Fatalf("%s warm allocs = %.2f, want 0", tc.label, allocs)
						}
					}
				})
			}
		})
	}

	// Verify graceful fallback on int2 overflow (> MaxInt16) without corrupting output.
	t.Run("int2_overflow_fallback", func(t *testing.T) {
		db, sess := setupPrefixWireBinDB(t, 64, false)
		defer sess.Close()
		defer db.Close()
		if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO pw_single (id, i4, i2, price, paid) VALUES (65, 100, %d, 1.0, true)`, math.MaxInt16+1)); err != nil {
			t.Fatal(err)
		}
		p, err := sess.Prepare(ctx, `SELECT id, i4, i2, price, paid FROM pw_single WHERE id >= $1 AND id <= $2`)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		_, _, handled, err := p.WriteDirectPGv3(ctx, nil, oids, binFmt, []any{int64(1), int64(65)}, nil)
		if err != nil || handled {
			t.Fatalf("expected clean fallback on int2 overflow, got handled=%v err=%v", handled, err)
		}
	})
}

func BenchmarkColumnarPrefixBinaryWireJIT(b *testing.B) {
	ctx := context.Background()
	db, sess := setupPrefixWireBinDB(b, 500, false)
	defer sess.Close()
	defer db.Close()

	oids := []int32{pgDirectOIDInt8, pgDirectOIDInt4, pgDirectOIDInt2, pgDirectOIDFloat8, pgDirectOIDBool}
	binFmt := []int16{1}
	const q = `SELECT id, i4, i2, price, paid FROM pw_single WHERE id >= $1 AND id <= $2`
	p, err := sess.Prepare(ctx, q)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()

	for _, span := range []int64{200, 500} {
		args := []any{int64(1), span}
		buf := make([]byte, 0, int(span)*64)
		b.Run(fmt.Sprintf("span=%d/WriteDirectPGv3_JIT", span), func(b *testing.B) {
			if _, _, h, err := p.WriteDirectPGv3(ctx, buf[:0], oids, binFmt, args, nil); err != nil || !h {
				b.Fatalf("warmup: h=%v err=%v", h, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				var n int64
				var h bool
				var werr error
				buf, n, h, werr = p.WriteDirectPGv3(ctx, buf[:0], oids, binFmt, args, nil)
				if werr != nil || !h || n != span {
					b.Fatalf("exec: n=%d h=%v err=%v", n, h, werr)
				}
			}
		})
		b.Run(fmt.Sprintf("span=%d/ReferenceQuery", span), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				out, n := encodePrefixWireRef(b, sess, q, oids, args...)
				if n != span || len(out) == 0 {
					b.Fatalf("ref: n=%d len=%d", n, len(out))
				}
			}
		})
	}
}
