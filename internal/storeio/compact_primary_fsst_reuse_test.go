package storeio

import (
	"fmt"
	"testing"
)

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
		if parseFSSTTableFromBody(&tbl, bad) {
			t.Fatalf("parseFSSTTableFromBody accepted invalid hint %q", name)
		}
	}
}
