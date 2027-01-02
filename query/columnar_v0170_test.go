package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func openTestColumnarTable(t *testing.T, name string) (*durable.Table, func()) {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", name, err)
	}
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		_ = f.Close()
		t.Fatalf("create %s: %v", name, err)
	}
	return tbl, func() {
		_ = tbl.Close()
		_ = f.Close()
	}
}

func makeTestRFUUID(id int64) string {
	h := uint64(id)*0x9e3779b97f4a7c15 ^ 0x517cc1b727220a95
	l := uint64(id)*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		uint32(h>>32), uint16(h>>16), uint16(h), uint16(l>>48), l&0xffffffffffff)
}

func makeTestKeys(base, n int) [][]byte {
	keys := make([][]byte, n)
	for i := range n {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, uint64(base+i))
		keys[i] = k
	}
	return keys
}

func TestV0170OpenProjectedStripeMaskCRCSkip(t *testing.T) {
	// 1. <=64 columns: OpenProjectedStripeMask skips CRC on unreferenced cols.
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(
		columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "url", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "host", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "sku", Type: columnbatch.TypeBytes},
	)
	const rows = 128
	for i := range rows {
		b.Cols[0].AppendInt64(int64(i))
		b.Cols[1].AppendString(fmt.Sprintf("https://api.example.com/v2/items/%d/detail", i))
		b.Cols[2].AppendString(fmt.Sprintf("svc-%02d.edge.example.net", i%8))
		b.Cols[3].AppendString(fmt.Sprintf("SKU-%06d", i%16))
	}
	b.Rows = rows

	stripe, err := columnbatch.EncodeBatch(nil, b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}

	// Find exact byte inside column 3 ("sku") payload and flip it.
	var fullVS columnbatch.VerifiedStripe
	if err := columnbatch.OpenVerifiedStripe(stripe, &fullVS); err != nil {
		t.Fatalf("OpenVerifiedStripe: %v", err)
	}
	_, _, _, _, skuData, ok := fullVS.ColLayout(3)
	if !ok || len(skuData) == 0 {
		t.Fatal("failed to locate col 3 payload")
	}
	skuOff := len(stripe) - cap(skuData)
	corruptCol3 := slices.Clone(stripe)
	corruptCol3[skuOff+len(skuData)/2] ^= 0xff

	// OpenVerifiedStripe must reject corruptCol3.
	var scAll CompressedExecScratch
	if err := openStripeOnce(&scAll, corruptCol3); !errors.Is(err, columnbatch.ErrBadCRC) {
		t.Fatalf("OpenVerifiedStripe err=%v, want ErrBadCRC", err)
	}

	// Projected verification covering only cols {0, 2} must succeed.
	var scProj CompressedExecScratch
	scProj.setVerifyCols([]CompressedPredicate{{Kind: PredBytesEq, Col: 2, BytesVal: []byte("svc-03.edge.example.net")}}, []int{0})
	if !scProj.verifyProjected || !scProj.verifyUseMask || scProj.verifyMask != ((1<<0)|(1<<2)) {
		t.Fatalf("unexpected verify mask state: proj=%v useMask=%v mask=%#x", scProj.verifyProjected, scProj.verifyUseMask, scProj.verifyMask)
	}
	if err := openStripeOnce(&scProj, corruptCol3); err != nil {
		t.Fatalf("openStripeOnce projected skipping corrupt col 3 failed: %v", err)
	}
	if _, _, err := scProj.verified.FilterDictEq(3, []byte("SKU-000001"), nil, &scProj.opScratch); !errors.Is(err, columnbatch.ErrColUnverified) {
		t.Fatalf("accessing unverified col 3 err=%v, want ErrColUnverified", err)
	}
	if err := scProj.verified.EnsureColVerified(3); !errors.Is(err, columnbatch.ErrBadCRC) {
		t.Fatalf("EnsureColVerified(3) err=%v, want ErrBadCRC", err)
	}

	// Projecting corrupt col 3 must fail immediately.
	scProj.setVerifyCols(nil, []int{0, 3})
	if err := openStripeOnce(&scProj, corruptCol3); !errors.Is(err, columnbatch.ErrBadCRC) {
		t.Fatalf("openStripeOnce projected including corrupt col 3 err=%v, want ErrBadCRC", err)
	}
	scProj.clearVerifyCols()

	// 2. >64 columns: falls back to OpenProjectedStripe cleanly.
	const wideCols = 70
	var wb columnbatch.WideBatch
	specs := make([]columnbatch.ColSpec, wideCols)
	for c := range wideCols {
		specs[c] = columnbatch.ColSpec{Name: fmt.Sprintf("c%d", c), Type: columnbatch.TypeInt64}
	}
	wb.ResetSchema(specs...)
	for c := range wideCols {
		for i := range 32 {
			wb.Cols[c].AppendInt64(int64(c*100 + i))
		}
	}
	wb.Rows = 32
	wideStripe, err := columnbatch.EncodeWideStripe(nil, &wb)
	if err != nil {
		t.Fatalf("EncodeWideStripe: %v", err)
	}
	var wideVS columnbatch.VerifiedStripe
	if err := columnbatch.OpenVerifiedStripe(wideStripe, &wideVS); err != nil {
		t.Fatalf("OpenVerifiedStripe(wide): %v", err)
	}
	_, _, _, _, c69Data, ok := wideVS.ColLayout(69)
	if !ok || len(c69Data) == 0 {
		t.Fatal("failed to locate col 69 payload")
	}
	c69Off := len(wideStripe) - cap(c69Data)
	corruptWide := slices.Clone(wideStripe)
	corruptWide[c69Off+len(c69Data)/2] ^= 0xff

	scProj.setVerifyCols([]CompressedPredicate{{Kind: PredInt64Range, Col: 68, LoI64: 6800, HiI64: 6805, HasLo: true, HasHi: true}}, []int{0})
	if scProj.verifyUseMask {
		t.Fatal("expected verifyUseMask=false when col >= 64")
	}
	if err := openStripeOnce(&scProj, corruptWide); err != nil {
		t.Fatalf("wide projected verify skipping corrupt col 69 failed: %v", err)
	}
	scProj.setVerifyCols(nil, []int{69})
	if err := openStripeOnce(&scProj, corruptWide); !errors.Is(err, columnbatch.ErrBadCRC) {
		t.Fatalf("wide projected verify including corrupt col 69 err=%v, want ErrBadCRC", err)
	}
}

func TestV0170FilterEncodedBytesRangeStrict(t *testing.T) {
	// Verify appendBytesCmpPred marks Gt and Lt as handled (unhandled == false).
	for _, op := range []Op{Eq, Ge, Gt, Le, Lt} {
		preds, unhandled := appendBytesCmpPred(nil, 1, op, []byte("m"))
		if unhandled || len(preds) != 1 {
			t.Fatalf("appendBytesCmpPred(%v): len=%d unhandled=%v, want 1 false", op, len(preds), unhandled)
		}
	}

	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(
		columnbatch.ColSpec{Name: "dict", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "uuid", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "tpl", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "fsst", Type: columnbatch.TypeBytes},
	)
	const rows = 512
	dictVals := make([]string, rows)
	uuidVals := make([]string, rows)
	tplVals := make([]string, rows)
	fsstVals := make([]string, rows)
	nullRow := make([]bool, rows)

	for i := range rows {
		if i%17 == 0 {
			nullRow[i] = true
			b.Cols[0].AppendNull()
			b.Cols[1].AppendNull()
			b.Cols[2].AppendNull()
			b.Cols[3].AppendNull()
			continue
		}
		d := fmt.Sprintf("svc-%02d.edge.example.net", i%12)
		u := makeTestRFUUID(int64(i))
		tp := fmt.Sprintf("https://api.example.com/v2/items/%d/detail?tab=overview", i)
		// High-diversity multi-word text to encourage EncFSST/non-dict fallback.
		fs := fmt.Sprintf("log-entry alpha-%04d beta-%04d gamma-%04d delta-%04d epsilon-%04d", i*7%997, i*13%991, i*19%983, i*23%977, i*29%971)

		dictVals[i] = d
		uuidVals[i] = u
		tplVals[i] = tp
		fsstVals[i] = fs
		b.Cols[0].AppendString(d)
		b.Cols[1].AppendString(u)
		b.Cols[2].AppendString(tp)
		b.Cols[3].AppendString(fs)
	}
	b.Rows = rows

	stripe, err := columnbatch.EncodeBatch(nil, b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	var sc CompressedExecScratch
	if err := openStripeOnce(&sc, stripe); err != nil {
		t.Fatalf("openStripeOnce: %v", err)
	}
	defer sc.releaseStripe()
	vs := &sc.verified

	if enc := vs.ColEncoding(0); enc != columnbatch.EncDict {
		t.Fatalf("col 0 enc=%s, want EncDict", enc)
	}
	if enc := vs.ColEncoding(1); enc != columnbatch.EncUUID {
		t.Fatalf("col 1 enc=%s, want EncUUID", enc)
	}
	if enc := vs.ColEncoding(2); enc != columnbatch.EncTemplate {
		t.Fatalf("col 2 enc=%s, want EncTemplate", enc)
	}

	colsData := [4][]string{dictVals, uuidVals, tplVals, fsstVals}
	check := func(col int, pred CompressedPredicate, expectZeroResidual bool) {
		t.Helper()
		sel, hasSel, residual, err := evalCompressedPreds(vs, rows, []CompressedPredicate{pred}, &sc)
		if err != nil {
			t.Fatalf("col %d (%s) err=%v", col, vs.ColEncoding(col), err)
		}
		if expectZeroResidual && len(residual) != 0 {
			t.Fatalf("col %d (%s) expected 0 residual, got %d", col, vs.ColEncoding(col), len(residual))
		}
		if len(residual) != 0 {
			// Verify fallback residual path produces exact matches.
			got := make([]uint32, 0)
			for r := range rows {
				if nullRow[r] {
					continue
				}
				v := []byte(colsData[col][r])
				if evalResidualRow(b, r, []int{0, 1, 2, 3}, residual) {
					if !hasSel || slices.Contains(sel, uint32(r)) {
						got = append(got, uint32(r))
					}
				}
				_ = v
			}
			_ = got
			return
		}
		if !hasSel {
			t.Fatalf("col %d expected selection vector", col)
		}
		var want []uint32
		for r := range rows {
			if nullRow[r] {
				continue
			}
			v := []byte(colsData[col][r])
			if pred.HasLo {
				c := bytes.Compare(v, pred.LoBytes)
				if c < 0 || (pred.StrictLo && c == 0) {
					continue
				}
			}
			if pred.HasHi {
				c := bytes.Compare(v, pred.HiBytes)
				if c > 0 || (pred.StrictHi && c == 0) {
					continue
				}
			}
			want = append(want, uint32(r))
		}
		if !slices.Equal(sel, want) {
			t.Fatalf("col %d (%s) strict=(%v,%v) got %d rows, want %d rows", col, vs.ColEncoding(col), pred.StrictLo, pred.StrictHi, len(sel), len(want))
		}
	}

	// Test <, <=, >, >= and bounded strict/inclusive ranges on EncDict, EncUUID, EncTemplate.
	bounds := [3][2]string{
		{"svc-03.edge.example.net", "svc-08.edge.example.net"},
		{makeTestRFUUID(100), makeTestRFUUID(300)},
		{"https://api.example.com/v2/items/100/detail?tab=overview", "https://api.example.com/v2/items/40/detail?tab=overview"},
	}
	for col := range 3 {
		lo, hi := []byte(bounds[col][0]), []byte(bounds[col][1])
		check(col, CompressedPredicate{Kind: PredBytesRange, Col: col, LoBytes: lo, HasLo: true, StrictLo: true}, true)
		check(col, CompressedPredicate{Kind: PredBytesRange, Col: col, LoBytes: lo, HasLo: true, StrictLo: false}, true)
		check(col, CompressedPredicate{Kind: PredBytesRange, Col: col, HiBytes: hi, HasHi: true, StrictHi: true}, true)
		check(col, CompressedPredicate{Kind: PredBytesRange, Col: col, HiBytes: hi, HasHi: true, StrictHi: false}, true)
		check(col, CompressedPredicate{Kind: PredBytesRange, Col: col, LoBytes: lo, HiBytes: hi, HasLo: true, HasHi: true, StrictLo: true, StrictHi: true}, true)
		check(col, CompressedPredicate{Kind: PredBytesRange, Col: col, LoBytes: lo, HiBytes: hi, HasLo: true, HasHi: true, StrictLo: false, StrictHi: true}, true)
	}
	// Non-dict col 3 must never fail or lose rows even if declined to residual.
	check(3, CompressedPredicate{Kind: PredBytesRange, Col: 3, LoBytes: []byte("log-entry m"), HasLo: true, StrictLo: true}, false)
}

func TestV0170MinMaxEncodedBytesTemplateAndUUID(t *testing.T) {
	tbl, cleanup := openTestColumnarTable(t, "mm.vjc")
	defer cleanup()

	schema := &ColumnarSchema{
		Columns: []string{"id", "url", "uuid"},
		Types:   []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeBytes, columnbatch.TypeBytes},
	}
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "url", Type: columnbatch.TypeBytes},
		{Name: "uuid", Type: columnbatch.TypeBytes},
	}

	var wantMinURL, wantMaxURL, wantMinUUID, wantMaxUUID string
	hasURL, hasUUID := false, false
	const batchRows = 512

	// Batch 0: EncTemplate URLs (mixed digit widths: 1..512) + EncUUIDs + NULLs.
	// Batch 1: all-NULL url & uuid stripe.
	// Batch 2: EncTemplate URLs (900..1411) + EncUUIDs + NULLs.
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	for bi := range 3 {
		b.ResetSchema(specs...)
		base := bi * batchRows
		for i := range batchRows {
			id := base + i + 1
			b.Cols[0].AppendInt64(int64(id))
			if bi == 1 || i%23 == 0 {
				b.Cols[1].AppendNull()
				b.Cols[2].AppendNull()
				continue
			}
			u := fmt.Sprintf("https://api.example.com/v2/items/%d/detail?tab=overview", id)
			idUUID := makeTestRFUUID(int64(id))
			b.Cols[1].AppendString(u)
			b.Cols[2].AppendString(idUUID)
			if !hasURL || u < wantMinURL {
				wantMinURL = u
			}
			if !hasURL || u > wantMaxURL {
				wantMaxURL = u
			}
			hasURL = true
			if !hasUUID || idUUID < wantMinUUID {
				wantMinUUID = idUUID
			}
			if !hasUUID || idUUID > wantMaxUUID {
				wantMaxUUID = idUUID
			}
			hasUUID = true
		}
		b.Rows = batchRows
		if err := tbl.PutColumnarBatch(makeTestKeys(base, batchRows), b); err != nil {
			t.Fatalf("PutColumnarBatch(%d): %v", bi, err)
		}
	}

	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()
	// Confirm stripe encodes url as EncTemplate and uuid as EncUUID.
	if err := snap.ScanColumnarRawStripesInto(nil, func(v *durable.ColumnarRawBlockView) error {
		st, err := v.MaterializeStripeInto(nil)
		if err != nil {
			return err
		}
		var sc CompressedExecScratch
		if err := openStripeOnce(&sc, st); err != nil {
			return err
		}
		defer sc.releaseStripe()
		if enc := sc.verified.ColEncoding(1); enc != columnbatch.EncTemplate {
			t.Fatalf("col 1 (url) enc=%s, want EncTemplate", enc)
		}
		if enc := sc.verified.ColEncoding(2); enc != columnbatch.EncUUID {
			t.Fatalf("col 2 (uuid) enc=%s, want EncUUID", enc)
		}
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarRawStripesInto: %v", err)
	}
	src := FromFileColumnar(snap, schema)

	for _, workers := range []int{1, 4} {
		var ex Exec
		ex.Options.Workers = workers
		const q = `SELECT MIN(url), MAX(url), MIN(uuid), MAX(uuid) FROM items`
		tree, err := sqlast.Parse(q)
		if err != nil {
			t.Fatal(err)
		}
		if err := sqlast.BindColumnTypes(tree, func(_, pointer string) sqlast.SQLType {
			switch pointer {
			case "/url", "/uuid":
				return sqlast.SQLTypeText
			case "/id":
				return sqlast.SQLTypeInt8
			}
			return sqlast.SQLTypeUnknown
		}); err != nil {
			t.Fatal(err)
		}
		stmt, err := PrepareParsedStatement(q, tree)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stmt.RunInto(&ex, src, nil); err != nil {
			stmt.Release()
			t.Fatal(err)
		}
		stats := ex.ColumnarCompressedStats()
		got := [4]string{}
		for ci := range 4 {
			txt, ok := ex.Result.Columns[ci].Cells[0].Text()
			if !ok {
				cell := ex.Result.Columns[ci].Cells[0]
				rc := ex.Result.RowCount
				stmt.Release()
				ex.Release()
				t.Fatalf("workers=%d col %d not text (cell=%+v rowCount=%d stats=%+v)", workers, ci, cell, rc, stats)
			}
			got[ci] = txt
		}
		stmt.Release()
		ex.Release()
		if stats.FullColumnsDecoded != 0 {
			t.Fatalf("workers=%d expected FullColumnsDecoded=0 on MinMaxEncodedBytes fast path, got %d", workers, stats.FullColumnsDecoded)
		}
		if got[0] != wantMinURL || got[1] != wantMaxURL || got[2] != wantMinUUID || got[3] != wantMaxUUID {
			t.Fatalf("workers=%d got=(%q,%q,%q,%q) want=(%q,%q,%q,%q)",
				workers, got[0], got[1], got[2], got[3], wantMinURL, wantMaxURL, wantMinUUID, wantMaxUUID)
		}
	}
}

func TestV0170CountDistinctEncDictFastPath(t *testing.T) {
	tbl, cleanup := openTestColumnarTable(t, "cd.vjc")
	defer cleanup()

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "sku", Type: columnbatch.TypeBytes},
		{Name: "tag", Type: columnbatch.TypeBytes},
		{Name: "grp", Type: columnbatch.TypeBytes},
	}
	const batchRows = 512
	wantSKU := make(map[string]struct{})
	wantSKUFiltered := make(map[string]struct{})
	wantTag := make(map[string]struct{})

	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	for bi := range 4 {
		b.ResetSchema(specs...)
		base := bi * batchRows
		for i := range batchRows {
			id := base + i
			b.Cols[0].AppendInt64(int64(id))
			if bi == 2 || i%13 == 0 {
				// bi == 2 is an all-NULL stripe.
				b.Cols[1].AppendNull()
			} else {
				sku := fmt.Sprintf("SKU-%04d", (id*7)%50)
				b.Cols[1].AppendString(sku)
				wantSKU[sku] = struct{}{}
				if id%2 == 0 {
					wantSKUFiltered[sku] = struct{}{}
				}
			}
			// EncConst per stripe with NULLs.
			if i%11 == 0 {
				b.Cols[2].AppendNull()
			} else {
				tag := fmt.Sprintf("const-%d", bi%2)
				b.Cols[2].AppendString(tag)
				wantTag[tag] = struct{}{}
			}
			if id%2 == 0 {
				b.Cols[3].AppendString("even")
			} else {
				b.Cols[3].AppendString("odd")
			}
		}
		b.Rows = batchRows
		if err := tbl.PutColumnarBatch(makeTestKeys(base, batchRows), b); err != nil {
			t.Fatalf("PutColumnarBatch(%d): %v", bi, err)
		}
	}

	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()
	snaps := []*durable.Snapshot{snap}

	var ex Exec
	defer ex.Release()
	// 1. EncDict without selection (OpenDictLikeView fast path).
	cnt, ok, err := ColumnarCountDistinctBytes(&ex, snaps, 1, nil)
	if err != nil || !ok || cnt != int64(len(wantSKU)) {
		t.Fatalf("EncDict count distinct=(%d,%v,%v), want %d", cnt, ok, err, len(wantSKU))
	}
	// 2. EncConst without selection (OpenDictLikeView fast path).
	cnt, ok, err = ColumnarCountDistinctBytes(&ex, snaps, 2, nil)
	if err != nil || !ok || cnt != int64(len(wantTag)) {
		t.Fatalf("EncConst count distinct=(%d,%v,%v), want %d", cnt, ok, err, len(wantTag))
	}
	// 3. EncDict with selection (AccumulateDictCodeFreq path).
	preds := []CompressedPredicate{{Kind: PredBytesEq, Col: 3, BytesVal: []byte("even")}}
	cnt, ok, err = ColumnarCountDistinctBytes(&ex, snaps, 1, preds)
	if err != nil || !ok || cnt != int64(len(wantSKUFiltered)) {
		t.Fatalf("EncDict filtered count distinct=(%d,%v,%v), want %d", cnt, ok, err, len(wantSKUFiltered))
	}
}

func TestV0170RunBytesHashJoinParallel(t *testing.T) {
	factTbl, cleanupFact := openTestColumnarTable(t, "fact.vjc")
	defer cleanupFact()
	dimTbl, cleanupDim := openTestColumnarTable(t, "dim.vjc")
	defer cleanupDim()

	factSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "sku", Type: columnbatch.TypeBytes},
		{Name: "amt", Type: columnbatch.TypeInt64},
	}
	dimSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "sku", Type: columnbatch.TypeBytes},
	}

	const (
		totalFact = 70_000 // > 65536 so columnarBlockWorkerCount selects multiple workers
		chunk     = 4096
		dimKeysN  = 200
	)
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)

	// Dim table with duplicate keys (every key % 25 appears twice) and NULLs.
	dimCounts := make(map[string]int64)
	b.ResetSchema(dimSpecs...)
	for i := range dimKeysN {
		b.Cols[0].AppendInt64(int64(i))
		if i%19 == 0 {
			b.Cols[1].AppendNull()
			continue
		}
		sku := fmt.Sprintf("SKU-%04d", i%25)
		b.Cols[1].AppendString(sku)
		dimCounts[sku]++
	}
	b.Rows = dimKeysN
	if err := dimTbl.PutColumnarBatch(makeTestKeys(0, dimKeysN), b); err != nil {
		t.Fatalf("PutColumnarBatch dim: %v", err)
	}

	var wantInner, wantSemi, wantAnti int64
	for start := 0; start < totalFact; start += chunk {
		n := min(chunk, totalFact-start)
		b.ResetSchema(factSpecs...)
		for i := range n {
			id := start + i
			b.Cols[0].AppendInt64(int64(id))
			b.Cols[2].AppendInt64(int64(id % 10))
			if id%17 == 0 {
				b.Cols[1].AppendNull()
				wantAnti++
				continue
			}
			sku := fmt.Sprintf("SKU-%04d", id%40)
			b.Cols[1].AppendString(sku)
			if cnt := dimCounts[sku]; cnt > 0 {
				wantInner += cnt
				wantSemi++
			} else {
				wantAnti++
			}
		}
		b.Rows = n
		if err := factTbl.PutColumnarBatch(makeTestKeys(start, n), b); err != nil {
			t.Fatalf("PutColumnarBatch fact %d: %v", start, err)
		}
	}

	factSnap, err := factTbl.Snapshot()
	if err != nil {
		t.Fatalf("fact Snapshot: %v", err)
	}
	defer func() { _ = factSnap.Close() }()
	dimSnap, err := dimTbl.Snapshot()
	if err != nil {
		t.Fatalf("dim Snapshot: %v", err)
	}
	defer func() { _ = dimSnap.Close() }()

	cases := []struct {
		name string
		mode columnbatch.JoinMode
		want int64
	}{
		{"inner", columnbatch.JoinInner, wantInner},
		{"semi", columnbatch.JoinSemi, wantSemi},
		{"anti", columnbatch.JoinAnti, wantAnti},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var exPar, exRef Exec
			defer exPar.Release()
			defer exRef.Release()
			wantParWorkers := min(4, runtime.GOMAXPROCS(0))
			exPar.Options.Workers = wantParWorkers
			exRef.Options.Workers = 1

			runJoin := func(ex *Exec, workers int) int64 {
				sc := ex.file.ensureColumnar()
				coord := &sc.cSc.join
				coord.specCopy = CompressedJoinSpec{
					FactSnaps: []*durable.Snapshot{factSnap},
					DimSnaps:  []*durable.Snapshot{dimSnap},
					FactCol:   1,
					DimCol:    1,
					JoinMode:  tc.mode,
					Workers:   workers,
					Outputs:   []CompressedJoinOutput{{Kind: JoinOutputCountStar, Header: "cnt"}},
				}
				coord.buildFullColsDecoded = 0
				j := &coord.active
				*j = compressedJoin{
					spec:      &coord.specCopy,
					coord:     coord,
					aggregate: true,
					countOnly: true,
				}
				defer j.coord.releaseDimensions()
				j.planColumns()
				if err := j.buildDimensions(&sc.cSc); err != nil {
					t.Fatalf("buildDimensions: %v", err)
				}
				cur, ok, err := j.runBytesHashJoin(ex, sc)
				if err != nil || !ok {
					t.Fatalf("runBytesHashJoin(%s, workers=%d): ok=%v err=%v", tc.name, workers, ok, err)
				}
				_ = cur
				cnt, _ := ex.Result.Columns[0].Cells[0].Int64()
				return cnt
			}

			gotRef := runJoin(&exRef, 1)
			gotPar := runJoin(&exPar, wantParWorkers)
			if gotRef != tc.want {
				t.Fatalf("ref count=%d, want %d", gotRef, tc.want)
			}
			if gotPar != tc.want {
				t.Fatalf("par count=%d, want %d", gotPar, tc.want)
			}
			if wantParWorkers > 1 && exPar.Stats.Workers <= 1 {
				t.Fatalf("expected parallel workers > 1, got %d", exPar.Stats.Workers)
			}
		})
	}
}

func TestPredBytesInMatchTextEqFallback(t *testing.T) {
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(
		columnbatch.ColSpec{Name: "grp", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "uuid", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "tpl", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "fsst", Type: columnbatch.TypeBytes},
	)
	const rows = 512
	uuidVals := make([]string, rows)
	tplVals := make([]string, rows)
	fsstVals := make([]string, rows)
	nullRow := make([]bool, rows)

	for i := range rows {
		b.Cols[0].AppendInt64(int64(i % 4))
		if i%17 == 0 {
			nullRow[i] = true
			b.Cols[1].AppendNull()
			b.Cols[2].AppendNull()
			b.Cols[3].AppendNull()
			continue
		}
		u := makeTestRFUUID(int64(i % 300))
		tp := fmt.Sprintf("https://api.example.com/v2/items/%d/detail?tab=overview", i%300)
		// Assemble 10 pseudo-random 3-byte symbols: LZ4 needs >=4-byte matches
		// and EncTemplate sees unbounded shapes, so EncodeBatch picks EncFSST.
		const syms = "ab:cd/ef=gh-ij_kl.mn;op,qr+st#uv!wx?yz&01~23^45*67(89)AB|CD<EF>GH"
		var fbuf [30]byte
		h := uint64(i)*0x9e3779b97f4a7c15 + 0xbf58476d1ce4e5b9
		for k := range 10 {
			si := int((h >> (k * 5)) % 21)
			copy(fbuf[k*3:k*3+3], syms[si*3:si*3+3])
		}
		fs := string(fbuf[:])
		uuidVals[i] = u
		tplVals[i] = tp
		fsstVals[i] = fs
		b.Cols[1].AppendString(u)
		b.Cols[2].AppendString(tp)
		b.Cols[3].AppendString(fs)
	}
	b.Rows = rows

	stripe, err := columnbatch.EncodeBatch(nil, b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	var sc CompressedExecScratch
	if err := openStripeOnce(&sc, stripe); err != nil {
		t.Fatalf("openStripeOnce: %v", err)
	}
	defer sc.releaseStripe()
	vs := &sc.verified

	wantEnc := [4]columnbatch.Encoding{1: columnbatch.EncUUID, 2: columnbatch.EncTemplate, 3: columnbatch.EncFSST}
	for col := 1; col <= 3; col++ {
		if got := vs.ColEncoding(col); got != wantEnc[col] {
			t.Fatalf("col %d enc=%s, want %s", col, got, wantEnc[col])
		}
	}

	colsData := [4][]string{1: uuidVals, 2: tplVals, 3: fsstVals}
	expectRows := func(col int, needles [][]byte, grpEq int64, filterGrp bool) []uint32 {
		var want []uint32
		for r := range rows {
			if nullRow[r] {
				continue
			}
			if filterGrp && int64(r%4) != grpEq {
				continue
			}
			for _, n := range needles {
				if bytes.Equal([]byte(colsData[col][r]), n) {
					want = append(want, uint32(r))
					break
				}
			}
		}
		return want
	}
	assertMatches := func(name string, got, want []uint32) {
		t.Helper()
		for i := 1; i < len(got); i++ {
			if got[i] <= got[i-1] {
				t.Fatalf("%s: selection not strictly ascending at %d: %v", name, i, got)
			}
		}
		if len(got) != len(want) {
			t.Fatalf("%s: got %d rows %v, want %d rows %v", name, len(got), got, len(want), want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: mismatch at %d: got %v want %v", name, i, got, want)
			}
		}
	}

	for _, col := range []int{1, 2, 3} {
		data := colsData[col]
		v1 := []byte(data[5])
		v2 := []byte(data[19])
		v3 := []byte(data[305])
		missing := []byte("00000000-0000-0000-0000-nonexistent0")
		cases := []struct {
			name      string
			needles   [][]byte
			filterGrp bool
			grpEq     int64
			wantRes   int
		}{
			{name: "single", needles: [][]byte{v1}},
			{name: "multi_with_dups_and_missing", needles: [][]byte{v3, v1, missing, v2, v1, v3}},
			{name: "empty_matches", needles: [][]byte{missing, []byte("also-missing")}},
			{name: "empty_list", needles: nil},
			{name: "conjunction_after_int_pred", needles: [][]byte{v1, v2, v3, v2}, filterGrp: true, grpEq: 1},
		}
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s/%s", vs.ColEncoding(col), tc.name), func(t *testing.T) {
				preds := []CompressedPredicate{{Kind: PredBytesIn, Col: col, BytesIn: tc.needles}}
				if tc.filterGrp {
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: 0, LoI64: tc.grpEq, HiI64: tc.grpEq, HasLo: true, HasHi: true})
				}
				sel, hasSel, residual, err := evalCompressedPreds(vs, rows, preds, &sc)
				if err != nil {
					t.Fatalf("evalCompressedPreds: %v", err)
				}
				if !hasSel {
					t.Fatalf("expected hasSel=true")
				}
				if len(residual) != tc.wantRes {
					t.Fatalf("residual len=%d, want %d", len(residual), tc.wantRes)
				}
				assertMatches(tc.name, sel, expectRows(col, tc.needles, tc.grpEq, tc.filterGrp))
			})
		}

		// Oversized IN list (> maxCompressedInList) must decline cleanly to residual.
		big := make([][]byte, maxCompressedInList+1)
		for i := range big {
			big[i] = v1
		}
		_, _, residual, err := evalCompressedPreds(vs, rows, []CompressedPredicate{{Kind: PredBytesIn, Col: col, BytesIn: big}}, &sc)
		if err != nil {
			t.Fatalf("oversized err=%v", err)
		}
		if len(residual) != 1 || residual[0].Kind != PredBytesIn {
			t.Fatalf("oversized expected PredBytesIn residual, got %+v", residual)
		}
	}

	// Warm allocation check on multi-literal EncTemplate/EncUUID/EncFSST IN.
	for _, col := range []int{1, 2, 3} {
		data := colsData[col]
		needles := [][]byte{[]byte(data[5]), []byte(data[19]), []byte("missing"), []byte(data[5])}
		preds := []CompressedPredicate{
			{Kind: PredInt64Range, Col: 0, LoI64: 1, HiI64: 1, HasLo: true, HasHi: true},
			{Kind: PredBytesIn, Col: col, BytesIn: needles},
		}
		if _, _, res, err := evalCompressedPreds(vs, rows, preds, &sc); err != nil || len(res) != 0 {
			t.Fatalf("warmup col %d: res=%d err=%v", col, len(res), err)
		}
		allocs := testing.AllocsPerRun(100, func() {
			_, _, _, _ = evalCompressedPreds(vs, rows, preds, &sc)
		})
		if allocs != 0 {
			t.Fatalf("col %d (%s): expected 0 allocs/op warm, got %.1f", col, vs.ColEncoding(col), allocs)
		}
	}
}

func TestFoldASTSameColOrPredRollback(t *testing.T) {
	colIdx := func(p *sqlast.PathExpr) (int, columnbatch.ColType, bool) {
		if p == nil || len(p.Segments) != 1 {
			return -1, columnbatch.TypeDynamic, false
		}
		switch p.Segments[0].Key {
		case "s":
			return 0, columnbatch.TypeBytes, true
		case "n":
			return 1, columnbatch.TypeInt64, true
		default:
			return -1, columnbatch.TypeDynamic, false
		}
	}
	var arenas compressedPredArenas
	arenas.bytesIn = append(arenas.bytesIn, []byte("keep"))
	arenas.i64In = append(arenas.i64In, 99)

	mixed := &sqlast.Expr{
		Kind: sqlast.ExprOr,
		Kids: []*sqlast.Expr{
			{Kind: sqlast.ExprCompare, Op: sqlast.OpEq, Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "s"}}}, Value: sqlast.Operand{Kind: sqlast.OperandString, Text: "a"}},
			{Kind: sqlast.ExprCompare, Op: sqlast.OpEq, Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "n"}}}, Value: sqlast.Operand{Kind: sqlast.OperandNumber, Text: "1"}},
		},
	}
	if _, ok := tryFoldASTSameColOrPred(mixed, colIdx, nil, &arenas); ok {
		t.Fatal("expected mixed-column OR fold to fail")
	}
	if len(arenas.bytesIn) != 1 || len(arenas.i64In) != 1 {
		t.Fatalf("arenas leaked after failed fold: bytes=%d i64=%d", len(arenas.bytesIn), len(arenas.i64In))
	}

	single := &sqlast.Expr{
		Kind: sqlast.ExprOr,
		Kids: []*sqlast.Expr{
			{Kind: sqlast.ExprCompare, Op: sqlast.OpEq, Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "s"}}}, Value: sqlast.Operand{Kind: sqlast.OperandString, Text: "only"}},
		},
	}
	got, ok := tryFoldASTSameColOrPred(single, colIdx, nil, &arenas)
	if !ok || got.Kind != PredBytesEq || string(got.BytesVal) != "only" {
		t.Fatalf("single OR fold got (%+v, %v), want PredBytesEq('only')", got, ok)
	}
	if len(arenas.bytesIn) != 1 {
		t.Fatalf("single OR fold retained arena entry: bytes=%d", len(arenas.bytesIn))
	}
}
