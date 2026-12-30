package storeio

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/thesyncim/vibecodec/structuralfsst"
)

func (t *fsstTable) parseFromBody(src []byte) bool {
	if !t.inner.ParseFromBody(src) {
		return false
	}
	t.syncFromInner()
	return true
}

func trainFSSTInto(sample [][]byte, sc *fsstScratch) *fsstTable {
	trained := sc.inner.TrainTable(sample)
	sc.table.reset()
	for i := range trained.Count() {
		sc.table.add(fsstSymbol{val: trained.Val(i), len: trained.Len(i)})
	}
	return &sc.table
}

func tryEncodeFSST(dst []byte, rows [][]byte, sc *fsstScratch) ([]byte, bool) {
	if sc == nil {
		return structuralfsst.TryEncodeInto(dst, rows, nil)
	}
	sc.inner.SetHintBody(sc.hintBody)
	out, ok := structuralfsst.TryEncodeInto(dst, rows, &sc.inner)
	sc.inner.SetHintBody(nil)
	return out, ok
}

func tryEncodeFSSTBounded(dst []byte, rows [][]byte, maxBytes int, sc *fsstScratch) ([]byte, bool) {
	if sc == nil {
		return structuralfsst.EncodeBoundedInto(dst, rows, maxBytes, nil)
	}
	sc.inner.SetHintBody(sc.hintBody)
	out, ok := structuralfsst.EncodeBoundedInto(dst, rows, maxBytes, &sc.inner)
	sc.inner.SetHintBody(nil)
	return out, ok
}

func TestCompactPrimaryBaseFSSTHintReuseAndFallback(t *testing.T) {
	const baseRows = 128
	var storeID [16]byte
	storeID[0] = 7
	docs := []string{
		"distributed consensus raft linearizable transaction log replication quorum leader",
		"columnar compression bitpacking simd neon avx2 zero allocation cache line",
		"hybrid vector search rabitq quantization bm25 roaring bitmap filter topk",
		"postgres wire protocol prepared statement streaming cursor execution batch",
	}

	makeRecords := func(n int) []CommonPrimaryLeafRecord {
		recs := make([]CommonPrimaryLeafRecord, n)
		for i := range n {
			k := fmt.Appendf(nil, "k%05d", i)
			v := fmt.Appendf(nil, `{"body":"%s doc%d","grp":%d,"id":%d,"val":%d}`,
				docs[i%len(docs)], i%13, (i%16)+1, i+1, (i*37)%100000)
			recs[i] = CommonPrimaryLeafRecord{
				Key:   k,
				Value: CommonPrimaryLeafValue{Inline: v},
				Slot:  uint8(i),
			}
		}
		return recs
	}

	builder := NewUnifiedPrimaryLeafBuilder()
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	baseRecs := makeRecords(baseRows)
	basePage, err := EncodeBestCompactPrimaryStripe(
		dst,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 1},
		storeID, baseRecs, builder,
	)
	if err != nil {
		t.Fatalf("encode base: %v", err)
	}
	baseCopy := append([]byte(nil), basePage...)
	hdr, _, err := OpenPage(baseCopy)
	if err != nil {
		t.Fatalf("open base page: %v", err)
	}
	view, ok := AdmittedCachedCompactPrimaryStripePage(hdr, baseCopy, storeID, 1)
	if !ok {
		t.Fatal("admit base stripe page failed")
	}

	// Verify hint reuse on baseRows+1 produces exact round-trip output with
	// comparable compressed size.
	recsPlus := makeRecords(baseRows + 1)
	builder.SetBaseFSSTHint(&view)
	hintedPage, err := EncodeBestCompactPrimaryStripe(
		dst,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 1},
		storeID, recsPlus, builder,
	)
	builder.SetBaseFSSTHint(nil)
	if err != nil {
		t.Fatalf("encode with hint: %v", err)
	}
	hintedCopy := append([]byte(nil), hintedPage...)

	freshPage, err := EncodeBestCompactPrimaryStripe(
		dst,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 1},
		storeID, recsPlus, builder,
	)
	if err != nil {
		t.Fatalf("encode fresh: %v", err)
	}
	if len(hintedCopy) > len(freshPage)+len(freshPage)/10 {
		t.Fatalf("hinted size regressed: hinted=%d fresh=%d", len(hintedCopy), len(freshPage))
	}
	hh, _, err := OpenPage(hintedCopy)
	if err != nil {
		t.Fatalf("open hinted page: %v", err)
	}
	hv, ok := AdmittedCachedCompactPrimaryStripePage(hh, hintedCopy, storeID, 1)
	if !ok || hv.Len() != baseRows+1 {
		t.Fatalf("admit hinted stripe: ok=%v len=%d", ok, hv.Len())
	}
	var got []byte
	for i := range recsPlus {
		var decOK bool
		got, decOK = hv.AppendValue(got[:0], i)
		if !decOK || string(got) != string(recsPlus[i].Value.Inline) {
			t.Fatalf("row %d mismatch: ok=%v got=%q want=%q", i, decOK, got, recsPlus[i].Value.Inline)
		}
	}

	// Fail-closed validation on malformed/truncated FSST hint bodies.
	var tbl fsstTable
	for name, bad := range map[string][]byte{
		"empty":     nil,
		"short":     []byte{structuralMagic0, structuralMagic1},
		"badKind":   []byte{structuralMagic0, structuralMagic1, structuralVersion, byte(StructuralRaw), 0, 0, 0, 0, 1, 1, 'a'},
		"zeroSyms":  []byte{structuralMagic0, structuralMagic1, structuralVersion, byte(StructuralFSST), 0, 0, 0, 0, 0},
		"truncLens": []byte{structuralMagic0, structuralMagic1, structuralVersion, byte(StructuralFSST), 0, 0, 0, 0, 2, 1},
		"truncSyms": []byte{structuralMagic0, structuralMagic1, structuralVersion, byte(StructuralFSST), 0, 0, 0, 0, 1, 4, 'a', 'b'},
		"zeroLen":   []byte{structuralMagic0, structuralMagic1, structuralVersion, byte(StructuralFSST), 0, 0, 0, 0, 1, 0},
	} {
		if tbl.parseFromBody(bad) {
			t.Fatalf("parseFromBody accepted invalid hint %q", name)
		}
	}
}

func TestCompactPrimaryMultiShapeFSSTHintAndBulkCache(t *testing.T) {
	var storeID [16]byte
	storeID[0] = 9
	docs := []string{
		"distributed consensus raft linearizable transaction log replication quorum leader",
		"columnar compression bitpacking simd neon avx2 zero allocation cache line",
		"hybrid vector search rabitq quantization bm25 roaring bitmap filter topk",
		"postgres wire protocol prepared statement streaming cursor execution batch",
	}
	makeMultiShape := func(n int) []CommonPrimaryLeafRecord {
		recs := make([]CommonPrimaryLeafRecord, n)
		for i := range n {
			k := fmt.Appendf(nil, "1|ent-%06d|acct-%05d", i/2, i)
			var v []byte
			if i%7 == 0 {
				v = fmt.Appendf(nil, `{"body":"%s %d","del":%d,"extra":%d,"id":"ent-%06d"}`, docs[i%len(docs)], i, 1700000000+i, i%5, i)
			} else {
				v = fmt.Appendf(nil, `{"body":"%s %d","del":null,"id":"ent-%06d"}`, docs[i%len(docs)], i, i)
			}
			recs[i] = CommonPrimaryLeafRecord{
				Key:   k,
				Value: CommonPrimaryLeafValue{Inline: v},
				Slot:  uint8(i),
			}
		}
		return recs
	}

	builder := NewUnifiedPrimaryLeafBuilder()
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	baseRecs := makeMultiShape(128)
	basePage, err := EncodeBestCompactPrimaryStripe(
		dst,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 2},
		storeID, baseRecs, builder,
	)
	if err != nil {
		t.Fatalf("encode multi-shape base: %v", err)
	}
	baseCopy := append([]byte(nil), basePage...)
	bh, _, err := OpenPage(baseCopy)
	if err != nil {
		t.Fatalf("open multi-shape base: %v", err)
	}
	bv, ok := AdmittedCachedCompactPrimaryStripePage(bh, baseCopy, storeID, 2)
	if !ok || bv.shapeCount < 2 {
		t.Fatalf("expected multi-shape base stripe: ok=%v shapes=%d", ok, bv.shapeCount)
	}

	recsPlus := makeMultiShape(136)
	builder.SetBaseFSSTHint(&bv)
	hintedPage, err := EncodeBestCompactPrimaryStripe(
		dst,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 2},
		storeID, recsPlus, builder,
	)
	builder.SetBaseFSSTHint(nil)
	if err != nil {
		t.Fatalf("encode multi-shape hinted: %v", err)
	}
	hintedCopy := append([]byte(nil), hintedPage...)
	hh, _, err := OpenPage(hintedCopy)
	if err != nil {
		t.Fatalf("open multi-shape hinted: %v", err)
	}
	hv, ok := AdmittedCachedCompactPrimaryStripePage(hh, hintedCopy, storeID, 2)
	if !ok || hv.Len() != len(recsPlus) {
		t.Fatalf("admit multi-shape hinted: ok=%v len=%d", ok, hv.Len())
	}
	var got []byte
	for i := range recsPlus {
		var decOK bool
		got, decOK = hv.AppendValue(got[:0], i)
		if !decOK || string(got) != string(recsPlus[i].Value.Inline) {
			t.Fatalf("multi-shape row %d mismatch: ok=%v got=%q want=%q", i, decOK, got, recsPlus[i].Value.Inline)
		}
	}

	// Bulk multi-shape caching and clean reset on SetBulkFSSTHints(false).
	builder.SetBulkFSSTHints(true)
	bulk1, err := EncodeBestCompactPrimaryStripe(
		dst,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 3},
		storeID, baseRecs, builder,
	)
	if err != nil {
		t.Fatalf("bulk1: %v", err)
	}
	bulk1Copy := append([]byte(nil), bulk1...)
	bulk2, err := EncodeBestCompactPrimaryStripe(
		dst,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 4},
		storeID, recsPlus, builder,
	)
	if err != nil {
		t.Fatalf("bulk2: %v", err)
	}
	bulk2Copy := append([]byte(nil), bulk2...)
	builder.SetBulkFSSTHints(false)
	for si := range builder.compact.bulkShapeHints {
		if len(builder.compact.bulkShapeHints[si].Template) != 0 || builder.compact.bulkShapeHints[si].SkipMask != 0 {
			t.Fatalf("bulkShapeHints[%d] not cleared on disable", si)
		}
	}
	for _, tc := range []struct {
		page   []byte
		bucket BucketID
		recs   []CommonPrimaryLeafRecord
	}{
		{bulk1Copy, 3, baseRecs},
		{bulk2Copy, 4, recsPlus},
	} {
		h, _, err := OpenPage(tc.page)
		if err != nil {
			t.Fatalf("open bulk bucket %d: %v", tc.bucket, err)
		}
		v, ok := AdmittedCachedCompactPrimaryStripePage(h, tc.page, storeID, tc.bucket)
		if !ok || v.Len() != len(tc.recs) {
			t.Fatalf("admit bulk bucket %d: ok=%v len=%d", tc.bucket, ok, v.Len())
		}
		for i := range tc.recs {
			var decOK bool
			got, decOK = v.AppendValue(got[:0], i)
			if !decOK || string(got) != string(tc.recs[i].Value.Inline) {
				t.Fatalf("bulk bucket %d row %d mismatch", tc.bucket, i)
			}
		}
	}
}

func TestBulkShapeHintsCopyMergeAndWideShapes(t *testing.T) {
	storeID := [16]byte{0x44, 0x55}
	src := NewUnifiedPrimaryLeafBuilder()
	src.SetBulkFSSTHints(true)
	defer src.SetBulkFSSTHints(false)

	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	// Encode 12 distinct shapes (exceeding the previous 4-slot limit).
	for sh := range 12 {
		recs := make([]CommonPrimaryLeafRecord, 48)
		for i := range recs {
			recs[i] = CommonPrimaryLeafRecord{
				Key: fmt.Appendf(nil, "s%02d-k%04d", sh, i),
				Value: CommonPrimaryLeafValue{
					Inline: fmt.Appendf(nil, `{"f%02d":"https://cdn.example.com/resource/path/%06d/avatar.jpg","n":%d}`, sh, i, i),
				},
				Slot: uint8(i),
			}
		}
		if _, err := EncodeBestCompactPrimaryStripe(
			dst,
			CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: BucketID(sh + 1)},
			storeID, recs, src,
		); err != nil {
			t.Fatalf("shape %d encode: %v", sh, err)
		}
	}
	cached := 0
	for si := range src.compact.bulkShapeHints {
		if len(src.compact.bulkShapeHints[si].Template) > 0 {
			cached++
		}
	}
	if cached != 12 {
		t.Fatalf("cached shapes = %d, want 12", cached)
	}

	worker := NewUnifiedPrimaryLeafBuilder()
	worker.CopyBulkFSSTHintsFrom(src)
	// Add a 13th shape on worker and merge back into src.
	recs13 := make([]CommonPrimaryLeafRecord, 48)
	for i := range recs13 {
		recs13[i] = CommonPrimaryLeafRecord{
			Key: fmt.Appendf(nil, "s12-k%04d", i),
			Value: CommonPrimaryLeafValue{
				Inline: fmt.Appendf(nil, `{"f12":"https://cdn.example.com/resource/path/%06d/extra.jpg","m":%d}`, i, i),
			},
			Slot: uint8(i),
		}
	}
	if _, err := EncodeBestCompactPrimaryStripe(
		dst,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 13},
		storeID, recs13, worker,
	); err != nil {
		t.Fatalf("shape 12 encode on worker: %v", err)
	}
	src.MergeBulkFSSTHintsFrom(worker)
	cachedAfter := 0
	for si := range src.compact.bulkShapeHints {
		if len(src.compact.bulkShapeHints[si].Template) > 0 {
			cachedAfter++
		}
	}
	if cachedAfter != 13 {
		t.Fatalf("cached shapes after merge = %d, want 13", cachedAfter)
	}
	// Reset clears everything cleanly.
	src.SetBulkFSSTHints(false)
	for si := range src.compact.bulkShapeHints {
		if len(src.compact.bulkShapeHints[si].Template) != 0 || src.compact.bulkShapeHints[si].SkipMask != 0 {
			t.Fatalf("slot %d not cleared", si)
		}
	}
}

func TestTryEncodeFSSTBoundedAndDictEarlyExit(t *testing.T) {
	rows := make([][]byte, 128)
	for i := range rows {
		rows[i] = fmt.Appendf(nil, "acct-%05d-suffix-%03d", i, i*7)
	}
	var sc fsstScratch
	// Tight maxPayload below the mathematical lower bound must decline cleanly.
	if enc, ok := tryEncodeFSSTBounded(nil, rows, 32, &sc); ok || len(enc) != 0 {
		t.Fatalf("expected lower-bound decline, got ok=%v len=%d", ok, len(enc))
	}
	// Budget slightly above lower bound but below encoded frame size must abort cleanly.
	if enc, ok := tryEncodeFSSTBounded(nil, rows, 500, &sc); ok || len(enc) != 0 {
		t.Fatalf("expected early-abort decline, got ok=%v len=%d", ok, len(enc))
	}

	// measureDictionaryWithLimit must clear s.dict[0] on early bailout so
	// callers never observe a truncated dictionary.
	var cs compactStreamScratch
	limit := 100
	gotBytes := cs.measureDictionaryWithLimit(rows, limit)
	if gotBytes <= limit {
		t.Fatalf("expected dictionary bailout above %d, got %d", limit, gotBytes)
	}
	if len(cs.dict[0]) != 0 {
		t.Fatalf("expected cleared dict on bailout, got %d entries", len(cs.dict[0]))
	}
}

func TestBulkUnionFirstStripePayloadParityAndHints(t *testing.T) {
	storeID := [16]byte{0x77, 0x88}
	// Construct sparse multi-shape object records (>= 4 singleton object shapes)
	// so union encoding strictly beats standard encoding.
	makeSparse := func(base, n int) []CommonPrimaryLeafRecord {
		recs := make([]CommonPrimaryLeafRecord, n)
		for i := range n {
			k := fmt.Appendf(nil, "u%08d", base+i)
			var extra string
			if i%5 == 0 {
				extra = fmt.Sprintf(`,"opt_%02d":"val_%04d"`, i%13, base+i)
			}
			var v []byte
			if i < 6 {
				// Guarantee >= 6 distinct singleton shapes per leaf (sorted keys).
				v = fmt.Appendf(nil, `{"a":"https://cdn.example.com/u/%08d.jpg","id":%d%s,"s%d":"unique-field-%04d","tag":"t%d"}`,
					base+i, base+i, extra, i, base+i, i%4)
			} else {
				v = fmt.Appendf(nil, `{"a":"https://cdn.example.com/u/%08d.jpg","id":%d%s,"tag":"t%d"}`,
					base+i, base+i, extra, i%4)
			}
			recs[i] = CommonPrimaryLeafRecord{
				Key:   k,
				Value: CommonPrimaryLeafValue{Inline: v},
				Slot:  uint8(i),
			}
		}
		return recs
	}

	builder := NewUnifiedPrimaryLeafBuilder()
	builder.SetBulkFSSTHints(true)
	defer builder.SetBulkFSSTHints(false)
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)

	// Leaf 1 learns bulkUnionPreferred = true via the regular path.
	recs1 := makeSparse(0, 80)
	p1, err := EncodeBestCompactPrimaryStripe(dst, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 1}, storeID, recs1, builder)
	if err != nil {
		t.Fatalf("leaf 1 encode: %v", err)
	}
	p1Copy := append([]byte(nil), p1...)
	if !builder.compact.bulkUnionPreferred {
		t.Fatal("expected leaf 1 to enable bulkUnionPreferred on sparse multi-shape leaf")
	}

	// Copy hints to a worker builder and encode Leaf 2 via buildUnionFirstStripePayload.
	worker := NewUnifiedPrimaryLeafBuilder()
	worker.CopyBulkFSSTHintsFrom(builder)
	if !worker.compact.bulkUnionPreferred || worker.compact.bulkUnionRecheck == 0 {
		t.Fatal("expected CopyBulkFSSTHintsFrom to propagate bulkUnionPreferred")
	}
	beforeRecheck := worker.compact.bulkUnionRecheck
	recs2 := makeSparse(1000, 80)
	p2, err := EncodeBestCompactPrimaryStripe(dst, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 2}, storeID, recs2, worker)
	if err != nil {
		t.Fatalf("leaf 2 union-first encode: %v", err)
	}
	p2Copy := append([]byte(nil), p2...)
	if worker.compact.bulkUnionRecheck != beforeRecheck-1 {
		t.Fatalf("expected union-first fast path to decrement bulkUnionRecheck: before=%d after=%d", beforeRecheck, worker.compact.bulkUnionRecheck)
	}

	// Verify both leaves decode identically to source rows.
	var got []byte
	for _, tc := range []struct {
		page   []byte
		bucket BucketID
		recs   []CommonPrimaryLeafRecord
	}{
		{p1Copy, 1, recs1},
		{p2Copy, 2, recs2},
	} {
		h, _, err := OpenPage(tc.page)
		if err != nil {
			t.Fatalf("open bucket %d: %v", tc.bucket, err)
		}
		if h.PayloadLength == 0 || tc.page[PageHeaderSize+11]&compactPrimaryHasUnion == 0 {
			t.Fatalf("bucket %d missing compactPrimaryHasUnion flag", tc.bucket)
		}
		v, ok := AdmittedCachedCompactPrimaryStripePage(h, tc.page, storeID, tc.bucket)
		if !ok || v.Len() != len(tc.recs) {
			t.Fatalf("admit bucket %d: ok=%v len=%d", tc.bucket, ok, v.Len())
		}
		for i := range tc.recs {
			var decOK bool
			got, decOK = v.AppendValue(got[:0], i)
			if !decOK || string(got) != string(tc.recs[i].Value.Inline) {
				t.Fatalf("bucket %d row %d mismatch:\ngot =%s\nwant=%s", tc.bucket, i, got, tc.recs[i].Value.Inline)
			}
		}
	}

	// Also verify buildUnionFirstStripePayload preserves explicit non-identity slots
	// and matches standard decoding under MergeBulkFSSTHintsFrom.
	slotted := makeSparse(2000, 32)
	for i := range slotted {
		slotted[i].Slot = uint8((i*7 + 3) % len(slotted))
	}
	p3, err := EncodeBestCompactPrimaryStripe(dst, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 3}, storeID, slotted, worker)
	if err != nil {
		t.Fatalf("slotted union-first encode: %v", err)
	}
	p3Copy := append([]byte(nil), p3...)
	h3, _, err := OpenPage(p3Copy)
	if err != nil {
		t.Fatalf("open slotted: %v", err)
	}
	v3, ok := AdmittedCachedCompactPrimaryStripePage(h3, p3Copy, storeID, 3)
	if !ok || v3.Len() != len(slotted) {
		t.Fatalf("admit slotted: ok=%v len=%d", ok, v3.Len())
	}
	scratch := NewPrimaryLeafMutationScratch(CommonPrimaryLeafMaxExtentBytes)
	rendered, err := v3.RenderRecordsWithScratch(scratch)
	if err != nil || len(rendered) != len(slotted) {
		t.Fatalf("render slotted: err=%v len=%d", err, len(rendered))
	}
	for i := range slotted {
		if string(rendered[i].Value.Inline) != string(slotted[i].Value.Inline) {
			t.Fatalf("slotted row %d value mismatch", i)
		}
		if rendered[i].Slot != slotted[i].Slot {
			t.Fatalf("slotted row %d slot=%d, want %d", i, rendered[i].Slot, slotted[i].Slot)
		}
	}
	builder.MergeBulkFSSTHintsFrom(worker)
	builder.SetBulkFSSTHints(false)
	if builder.compact.bulkUnionPreferred || builder.compact.bulkUnionRecheck != 0 {
		t.Fatal("SetBulkFSSTHints(false) did not clear union-first state")
	}
}

func TestDirectUnionBulkFitAndFallback(t *testing.T) {
	var storeID [16]byte
	storeID[0] = 9

	makeRows := func(base, count int) []CommonPrimaryLeafRecord {
		recs := make([]CommonPrimaryLeafRecord, count)
		for i := range count {
			id := base + i
			k := fmt.Appendf(nil, "k%07d", id)
			var details string
			switch id % 3 {
			case 0:
				details = fmt.Sprintf(`{"k%d":"v%d","name":"user-%d","tags":["a","b"]}`, id, id, id)
			case 1:
				details = fmt.Sprintf(`{"extra":"x-%d","name":"user-%d","note":"hello \"world\" %d"}`, id, id, id)
			default:
				details = fmt.Sprintf(`{"name":"user-%d","role":"speaker"}`, id)
			}
			uuid := fmt.Sprintf("12345678-1234-4234-8234-%012d", id)
			ts := fmt.Sprintf("2026-12-30T12:%02d:%02d.123456Z", (id/60)%60, id%60)
			v := fmt.Appendf(nil, `{"details":%s,"id":%d,"joined":"%s","uid":"%s"}`, details, id, ts, uuid)
			recs[i] = CommonPrimaryLeafRecord{
				Key:   k,
				Value: CommonPrimaryLeafValue{Inline: v},
				Slot:  uint8(i),
			}
		}
		return recs
	}

	builder := NewUnifiedPrimaryLeafBuilder()
	builder.SetBulkFSSTHints(true)
	builder.SetBulkCanonical(true)
	builder.SetTypedDocument(func(dst, row []byte) ([]byte, error) {
		return append(dst, row...), nil
	})

	// Leaf 0 discovers union-first preference.
	rows0 := makeRows(0, 200)
	fit0, payload0, err := FitCompactPrimaryStripePrefix(rows0, builder, 0)
	if err != nil || fit0 <= 0 || payload0 == nil {
		t.Fatalf("warmup fit failed: fit=%d err=%v", fit0, err)
	}
	if !builder.compact.bulkUnionPreferred || builder.compact.bulkUnionRecheck == 0 {
		t.Fatalf("expected union-first preference after warmup")
	}

	// Copy hints to worker and fit via direct union fast path even with TypedDocument registered.
	worker := NewUnifiedPrimaryLeafBuilder()
	worker.SetBulkCanonical(true)
	worker.SetTypedDocument(func(dst, row []byte) ([]byte, error) {
		return append(dst, row...), nil
	})
	worker.CopyBulkFSSTHintsFrom(builder)

	rows1 := makeRows(1000, 200)
	if !worker.canDirectUnionFit(rows1) {
		t.Fatal("expected worker.canDirectUnionFit to be true")
	}
	fit1, payload1, err := FitCompactPrimaryStripePrefix(rows1, worker, fit0)
	if err != nil || fit1 <= 0 || payload1 == nil {
		t.Fatalf("direct union fit failed: fit=%d err=%v", fit1, err)
	}
	if payload1[11]&compactPrimaryHasUnion == 0 {
		t.Fatal("expected direct union payload to carry compactPrimaryHasUnion flag")
	}
	if len(worker.compact.union.bulkKeyBlock) == 0 {
		t.Fatal("expected direct union to populate bulkKeyBlock")
	}

	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	page, err := EncodeCompactPrimaryStripeImage(dst, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 1}, payload1)
	if err != nil {
		t.Fatalf("seal direct union image: %v", err)
	}
	hdr, _, err := OpenPage(page)
	if err != nil {
		t.Fatalf("open sealed page: %v", err)
	}
	v, ok := AdmittedCachedCompactPrimaryStripePage(hdr, page, storeID, 1)
	if !ok || v.Len() != fit1 {
		t.Fatalf("admit direct union stripe: ok=%v len=%d want=%d", ok, v.Len(), fit1)
	}
	if err := v.validateUnionShape(0, fit1); err != nil {
		t.Fatalf("validateUnionShape: %v", err)
	}
	var got []byte
	for i := range fit1 {
		var decOK bool
		got, decOK = v.AppendValue(got[:0], i)
		if !decOK || string(got) != string(rows1[i].Value.Inline) {
			t.Fatalf("row %d mismatch:\ngot =%s\nwant=%s", i, got, rows1[i].Value.Inline)
		}
	}

	// Merge hints back into builder and confirm byte-budget hint propagated.
	builder.MergeBulkFSSTHintsFrom(worker)
	if !bytes.Equal(builder.compact.union.bulkKeyBlock, worker.compact.union.bulkKeyBlock) {
		t.Fatal("MergeBulkFSSTHintsFrom did not copy union bulkKeyBlock")
	}

	// Heterogeneous row keys must fall back cleanly without error.
	mixed := makeRows(2000, 120)
	mixed[5].Value.Inline = []byte(`{"alt":1,"id":2005}`)
	fitM, payloadM, err := FitCompactPrimaryStripePrefix(mixed, worker, fit1)
	if err != nil || fitM <= 0 || payloadM == nil {
		t.Fatalf("mixed-schema fallback fit failed: fit=%d err=%v", fitM, err)
	}
	// Non-'{' records (e.g. VRT1 binary tuples) must not engage direct union.
	nonObj := makeRows(3000, 8)
	nonObj[0].Value.Inline = []byte("VRT1dummy")
	if worker.canDirectUnionFit(nonObj) {
		t.Fatal("expected canDirectUnionFit to reject non-'{' record")
	}
	pageM, err := EncodeCompactPrimaryStripeImage(dst, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 2}, payloadM)
	if err != nil {
		t.Fatalf("seal mixed fallback image: %v", err)
	}
	hdrM, _, err := OpenPage(pageM)
	if err != nil {
		t.Fatalf("open mixed page: %v", err)
	}
	vM, ok := AdmittedCachedCompactPrimaryStripePage(hdrM, pageM, storeID, 2)
	if !ok || vM.Len() != fitM {
		t.Fatalf("admit mixed stripe: ok=%v len=%d want=%d", ok, vM.Len(), fitM)
	}
	for i := range fitM {
		var decOK bool
		got, decOK = vM.AppendValue(got[:0], i)
		if !decOK || string(got) != string(mixed[i].Value.Inline) {
			t.Fatalf("mixed row %d mismatch:\ngot =%s\nwant=%s", i, got, mixed[i].Value.Inline)
		}
	}

	// Clear clears union hints and byte budget.
	builder.SetBulkFSSTHints(false)
	if len(builder.compact.union.bulkKeyBlock) != 0 || builder.compact.bulkRawTargetBytes != 0 {
		t.Fatal("SetBulkFSSTHints(false) did not clear union hints and bulkRawTargetBytes")
	}
}
