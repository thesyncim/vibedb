package driver

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/pgv3enc"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestVRS1WireDirectWireFrameChangesAndVRT1Parity(t *testing.T) {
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

	// 2. A change elsewhere in the table leaves this row's frame as good, once a
	// query has taken the change in.
	if _, err := sess.Exec(ctx, `UPDATE docs SET val = 987654321 WHERE id = 6`); err != nil {
		t.Fatal(err)
	}
	col := db.connector.db.tables.get("docs").collection
	if _, delta, ok := col.AttachedVRS1LiveWithDelta(); !ok || delta == nil {
		t.Fatal("the columns stopped following the table")
	}
	vc := p.statement.vrs1Cache
	for _, id := range []int64{5, 6} {
		want, _ := encodeRowViaQueryForParity(t, p, ctx, id, colOIDs, nil)
		dst, _, handled, err := p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{id}, 1, nil)
		if err != nil || !handled || !bytes.Equal(dst, want) {
			t.Fatalf("row %d after a change: %q, want %q (handled=%v err=%v)", id, dst, want, handled, err)
		}
	}
	allocsChanged := testing.AllocsPerRun(500, func() {
		var handled bool
		dst, _, handled, err = p.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{5}, 1, nil)
		if err != nil || !handled {
			t.Fatalf("frame after a change: err=%v handled=%v", err, handled)
		}
	})
	if allocsChanged != 0 {
		t.Fatalf("frame after a change allocs = %.2f, want 0", allocsChanged)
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

	// 4. A changed row comes from the table.
	if _, err := sess.Exec(ctx, `UPDATE docs SET val = 777777 WHERE id = 5`); err != nil {
		t.Fatal(err)
	}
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
	wf := vc.wfEntry
	if wf == nil {
		idx := db.TableVRS1Index("items")
		if idx == nil {
			b.Fatal("expected live VRS1 index")
		}
		if err := vc.ensureFactCache(idx); err != nil {
			b.Fatal(err)
		}
		wf = vc.ensureWireFrameEntry(idx, colOIDs, nil)
		if wf == nil {
			b.Fatal("expected wire-frame cache entry")
		}
	}

	b.Run("wire_frame_clean", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var ok bool
			dst, ok = wf.encodeRow(dst[:0], 41)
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

	// Warm wire frame cache once, with a range too long for the stored columns.
	dst, _, _, err = pAsc.WriteDirectPGv3Int64(ctx, dst[:0], colOIDs, nil, [2]int64{1, 2500}, 2, nil)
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
	if wf == nil {
		idx := db.TableVRS1Index("items")
		if idx == nil {
			b.Fatal("expected live VRS1 index")
		}
		if err := vc.ensureFactCache(idx); err != nil {
			b.Fatal(err)
		}
		wf = vc.ensureWireFrameEntry(idx, colOIDs, nil)
		if wf == nil {
			b.Fatal("expected wire-frame cache entry")
		}
	}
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
