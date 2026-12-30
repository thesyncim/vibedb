package storeio

import (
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
