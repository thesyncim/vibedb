package storeio

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/benchcorpus"
	"github.com/thesyncim/vibejson"
)

func canonicalizeBenchJSON(src []byte) ([]byte, error) {
	return vibejson.AppendCanonicalize(nil, src)
}

func unionCorpusSmallUniform(n int) []CommonPrimaryLeafRecord {
	recs := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		recs[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%08d", i),
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"id":%d,"k":"v%05d","n":%d}`, i, i%10, i*3)},
		}
	}
	return recs
}

func unionCorpusAPIUniform(n int) []CommonPrimaryLeafRecord {
	recs := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		recs[i] = CommonPrimaryLeafRecord{
			Key: fmt.Appendf(nil, "k%08d", i),
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil,
				`{"account_id":%d,"amount":%d,"city":"city-%02d","country":"US","created_at":"2026-01-01T00:00:00Z","currency":"USD","description":"payment transaction for order number %08d processed cleanly","device":"ios-app-v4","email":"user%06d@example.com","env":"prod","fee":%d,"id":%d,"ip":"10.0.%d.%d","merchant":"merchant-%03d","method":"card","note":"automated billing cycle settlement record","order_id":"ord-%08d","region":"us-east-1","retries":%d,"settled":true,"source":"api","status":"ok","tenant":"acme-corp","tier":"pro","trace_id":"tr-%012d","user_agent":"Mozilla/5.0 (compatible)","version":2}`,
				i%100, 1000+i*17, i%20, i, i%500, i%15, i, (i/256)%256, i%256, i%50, i, i%3, i)},
		}
	}
	return recs
}

func unionCorpusWideUniform(n int) []CommonPrimaryLeafRecord {
	rng := rand.New(rand.NewSource(99))
	recs := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		var b bytes.Buffer
		fmt.Fprintf(&b, `{"id":%d`, i)
		for k := range 40 {
			fmt.Fprintf(&b, `,"f%02d":%d`, k, rng.Intn(100000))
		}
		b.WriteByte('}')
		recs[i] = CommonPrimaryLeafRecord{Key: fmt.Appendf(nil, "k%08d", i), Value: CommonPrimaryLeafValue{Inline: b.Bytes()}}
	}
	return recs
}

func unionCorpusOpt24(n int) []CommonPrimaryLeafRecord {
	rng := rand.New(rand.NewSource(42))
	recs := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		var b bytes.Buffer
		fmt.Fprintf(&b, `{"id":%d`, i)
		for k := range 24 {
			if rng.Intn(2) == 0 {
				fmt.Fprintf(&b, `,"k%02d":"v%05d"`, k, rng.Intn(100000))
			}
		}
		b.WriteByte('}')
		recs[i] = CommonPrimaryLeafRecord{Key: fmt.Appendf(nil, "k%08d", i), Value: CommonPrimaryLeafValue{Inline: b.Bytes()}}
	}
	return recs
}

func unionCorpusDataKeys(n int) []CommonPrimaryLeafRecord {
	rng := rand.New(rand.NewSource(7))
	recs := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		var b bytes.Buffer
		fmt.Fprintf(&b, `{"id":%d,"k%03d":%d,"t":%d}`, i, rng.Intn(1000), rng.Intn(1000), i%5)
		recs[i] = CommonPrimaryLeafRecord{Key: fmt.Appendf(nil, "k%08d", i), Value: CommonPrimaryLeafValue{Inline: b.Bytes()}}
	}
	return recs
}

func unionCorpusMixedAPI(n int) []CommonPrimaryLeafRecord {
	rng := rand.New(rand.NewSource(123))
	recs := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		var b bytes.Buffer
		fmt.Fprintf(&b, `{"id":%d`, i)
		if rng.Intn(2) == 0 {
			fmt.Fprintf(&b, `,"a":"val-%d"`, rng.Intn(20))
		}
		if rng.Intn(3) != 0 {
			fmt.Fprintf(&b, `,"b":%d`, rng.Intn(1000))
		}
		if rng.Intn(2) == 0 {
			fmt.Fprintf(&b, `,"c":%t`, rng.Intn(2) == 0)
		}
		if rng.Intn(4) == 0 {
			fmt.Fprintf(&b, `,"d":null`)
		}
		if rng.Intn(3) == 0 {
			fmt.Fprintf(&b, `,"e":"user-%04d@ex.com"`, rng.Intn(500))
		}
		if rng.Intn(2) == 0 {
			fmt.Fprintf(&b, `,"f":{"x":%d,"y":%d}`, rng.Intn(10), rng.Intn(10))
		}
		if rng.Intn(3) == 0 {
			fmt.Fprintf(&b, `,"g":"tag-%d"`, rng.Intn(8))
		}
		if rng.Intn(2) == 0 {
			fmt.Fprintf(&b, `,"h":%d`, rng.Intn(100000))
		}
		if rng.Intn(4) == 0 {
			fmt.Fprintf(&b, `,"i":[%d,%d]`, rng.Intn(5), rng.Intn(5))
		}
		if rng.Intn(2) == 0 {
			fmt.Fprintf(&b, `,"j":"2026-01-%02d"`, 1+rng.Intn(28))
		}
		b.WriteByte('}')
		recs[i] = CommonPrimaryLeafRecord{Key: fmt.Appendf(nil, "k%08d", i), Value: CommonPrimaryLeafValue{Inline: b.Bytes()}}
	}
	return recs
}

func unionCorpusBench(n int) []CommonPrimaryLeafRecord {
	c := benchcorpus.Corpus(n, false)
	recs := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		recs[i] = CommonPrimaryLeafRecord{Key: []byte(c[i].Key), Value: CommonPrimaryLeafValue{Inline: c[i].JSON}}
	}
	return recs
}

func TestCompactPrimaryUnionRoundTripAndEdgeCases(t *testing.T) {
	recs := []CommonPrimaryLeafRecord{
		{Key: []byte("k00"), Value: CommonPrimaryLeafValue{Inline: []byte(`{}`)}},
		{Key: []byte("k01"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"a":null,"b":1}`)}},
		{Key: []byte("k02"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"b":2,"c":"hello"}`)}},
		{Key: []byte("k03"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"a":true,"c":"x\"y\\z","d":{"n":1}}`)}},
		{Key: []byte("k04"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"a":false,"arr":[1,2,3],"d":{"n":2}}`)}},
		{Key: []byte("k05"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"a\"b":1,"c":null,"é":"café"}`)}},
		{Key: []byte("k06"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"a":null,"b":null,"c":null}`)}},
		{Key: []byte("k07"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"b":3,"z":"end"}`)}},
	}
	seed := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: seed, Generation: 1, Bucket: 0, PageSize: 64 << 10}
	builder := NewUnifiedPrimaryLeafBuilder()
	page, err := EncodeBestCompactPrimaryStripe(make([]byte, 64<<10), header, seed, recs, builder)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(page, seed, 0,
		PageRef{Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, unifiedTestBounds())
	if err != nil {
		t.Fatal(err)
	}
	var dst []byte
	for i, want := range recs {
		var ok bool
		dst, ok = view.AppendValue(dst[:0], i)
		if !ok || !bytes.Equal(dst, want.Value.Inline) {
			t.Fatalf("row %d: ok=%v got=%q want=%q", i, ok, dst, want.Value.Inline)
		}
		vl, vlOK := view.ValueLength(i)
		if !vlOK || vl != len(want.Value.Inline) {
			t.Fatalf("row %d ValueLength: ok=%v got=%d want=%d", i, vlOK, vl, len(want.Value.Inline))
		}
	}
	if !view.hasUnion {
		t.Log("note: edge case leaf did not select union (standard was smaller)")
	}
}

func TestCompactPrimaryUnionMergeAndColumnProjection(t *testing.T) {
	recs := unionCorpusOpt24(128)
	seed := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: seed, Generation: 1, Bucket: 0, PageSize: 64 << 10}
	builder := NewUnifiedPrimaryLeafBuilder()
	bounds := unifiedTestBounds()
	page, err := EncodeBestCompactPrimaryStripe(make([]byte, 64<<10), header, seed, recs, builder)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(page, seed, 0,
		PageRef{Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, bounds)
	if err != nil {
		t.Fatal(err)
	}
	if !view.hasUnion {
		t.Fatal("expected opt24 to use union shape")
	}
	// Verify every row round-trips identically.
	var dst []byte
	for i, want := range recs {
		var ok bool
		dst, ok = view.AppendValue(dst[:0], i)
		if !ok || !bytes.Equal(dst, want.Value.Inline) {
			t.Fatalf("row %d: ok=%v got=%q want=%q", i, ok, dst, want.Value.Inline)
		}
		vl, ok := view.ValueLength(i)
		if !ok || vl != len(want.Value.Inline) {
			t.Fatalf("row %d ValueLength=%d(%v) want=%d", i, vl, ok, len(want.Value.Inline))
		}
	}
	// Verify native dense columnar projection via ColumnBlockWorkspace.loadUnion.
	filter, err := NewUnifiedProjectionFilter([][]byte{[]byte("/id"), []byte("/k00"), []byte("/absent")})
	if err != nil {
		t.Fatal(err)
	}
	var ws ColumnBlockWorkspace
	if !ws.load(&view, filter.resolvers, 0, view.rows) {
		t.Fatal("loadUnion declined opt24 leaf")
	}
	if ws.blocks[0].Nulls != nil || ws.blocks[0].Count != 128 {
		t.Fatalf("/id block: nulls=%v count=%d", ws.blocks[0].Nulls != nil, ws.blocks[0].Count)
	}
	if ws.blocks[2].Kind != ColumnBlockMissing {
		t.Fatalf("/absent block kind=%v, want Missing", ws.blocks[2].Kind)
	}
	// Check /k00 dense values match the actual rows where k00 is present.
	b := ws.blocks[1]
	d := 0
	for r := range 128 {
		has := bytes.Contains(recs[r].Value.Inline, []byte(`"k00":`))
		bit := b.Nulls == nil || b.Nulls[r>>6]&(uint64(1)<<uint(r&63)) == 0
		if bit != has {
			t.Fatalf("row %d k00 present=%v want=%v", r, bit, has)
		}
		if bit {
			sp := b.Spans[d]
			got := b.Data[sp.Start:sp.End]
			if !bytes.Contains(recs[r].Value.Inline, append([]byte(`"k00":`), got...)) {
				t.Fatalf("row %d k00 val=%q not in %s", r, got, recs[r].Value.Inline)
			}
			d++
		}
	}
	if d != b.Count {
		t.Fatalf("k00 dense count=%d want=%d", b.Count, d)
	}
	// Verify MergeCompactPrimaryStripe matches full encode byte-for-byte.
	changes := []CompactPrimaryChange{
		{Key: recs[0].Key, Remove: true},
		{Key: recs[10].Key, Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":10,"k00":"v99999","extra":null}`)}},
		{Key: []byte("k99999999"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":999,"k05":"v00001"}`)}},
	}
	merged, rows, err := MergeCompactPrimaryStripe(make([]byte, 64<<10), header, &view, changes, CompactPrimaryStripeMaxRows, builder)
	if err != nil {
		t.Fatal(err)
	}
	expected := make([]CommonPrimaryLeafRecord, 0, len(recs))
	for i, r := range recs {
		if i == 0 {
			continue
		}
		if i == 10 {
			expected = append(expected, CommonPrimaryLeafRecord{Key: r.Key, Value: changes[1].Value})
			continue
		}
		expected = append(expected, r)
	}
	expected = append(expected, CommonPrimaryLeafRecord{Key: changes[2].Key, Value: changes[2].Value})
	if rows != len(expected) {
		t.Fatalf("merged rows=%d want=%d", rows, len(expected))
	}
	wantPage, err := EncodeBestCompactPrimaryStripe(make([]byte, 64<<10), header, seed, expected, builder)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(merged, wantPage) {
		t.Fatalf("merged page differs from full encode (%d vs %d bytes)", len(merged), len(wantPage))
	}
}

func TestCompactPrimaryUnionAbsentVsNullProjection(t *testing.T) {
	recs := []CommonPrimaryLeafRecord{
		{Key: []byte("k0"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"a":1,"b":null}`)}},
		{Key: []byte("k1"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"a":2}`)}},
		{Key: []byte("k2"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"b":"x","c":true}`)}},
		{Key: []byte("k3"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"a":3,"c":false}`)}},
		{Key: []byte("k4"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"b":null,"c":null}`)}},
		{Key: []byte("k5"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"a":4,"b":"y","c":true}`)}},
	}
	seed := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: seed, Generation: 1, Bucket: 0, PageSize: 64 << 10}
	builder := NewUnifiedPrimaryLeafBuilder()
	page, err := EncodeBestCompactPrimaryStripe(make([]byte, 64<<10), header, seed, recs, builder)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(page, seed, 0,
		PageRef{Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, unifiedTestBounds())
	if err != nil {
		t.Fatal(err)
	}
	if !view.hasUnion {
		t.Fatal("expected union shape")
	}
	filter, err := NewUnifiedProjectionFilter([][]byte{[]byte("/b")})
	if err != nil {
		t.Fatal(err)
	}
	var ws ColumnBlockWorkspace
	if !ws.load(&view, filter.resolvers, 0, view.rows) {
		t.Fatal("loadUnion failed")
	}
	if ws.blocks[0].Kind == ColumnBlockMissing {
		t.Fatal("expected non-missing /b block")
	}
	b := ws.blocks[0]
	wantPresent := []bool{true, false, true, false, true, true}
	wantVals := []string{"null", `"x"`, "null", `"y"`}
	d := 0
	for r, wp := range wantPresent {
		gotP := b.Nulls[r>>6]&(uint64(1)<<uint(r&63)) == 0
		if gotP != wp {
			t.Fatalf("row %d present=%v want=%v", r, gotP, wp)
		}
		if gotP {
			sp := b.Spans[d]
			if string(b.Data[sp.Start:sp.End]) != wantVals[d] {
				t.Fatalf("val %d = %q want %q", d, b.Data[sp.Start:sp.End], wantVals[d])
			}
			d++
		}
	}
}

func TestCompactPrimaryUnionCorruptionRejected(t *testing.T) {
	recs := unionCorpusOpt24(128)
	seed := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: seed, Generation: 1, Bucket: 0, PageSize: 64 << 10}
	builder := NewUnifiedPrimaryLeafBuilder()
	page, err := EncodeBestCompactPrimaryStripe(make([]byte, 64<<10), header, seed, recs, builder)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	checkReject := func(name string, mutate func(payload []byte)) {
		t.Helper()
		cp := bytes.Clone(page)
		hdr, payload, err := OpenPage(cp)
		if err != nil {
			t.Fatal(err)
		}
		mutate(payload)
		cpHeader := hdr
		_ = cpHeader
		if _, err := sealPage(cp, false); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenCompactPrimaryStripe(cp, seed, 0,
			PageRef{Offset: 4096, Length: uint32(len(cp)), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
			1, unifiedTestBounds()); err == nil {
			t.Fatalf("%s: expected corruption error, got nil", name)
		}
	}
	checkReject("cleared union flag", func(payload []byte) {
		payload[11] &^= compactPrimaryHasUnion
	})
	checkReject("bad mask mode", func(payload []byte) {
		keyBytes := int(binary.LittleEndian.Uint32(payload[12:]))
		shapeStart := compactPrimaryHeaderBytes + 4 + keyBytes
		payload[shapeStart+7] = 9
	})
	checkReject("bad mask tail bit", func(payload []byte) {
		keyBytes := int(binary.LittleEndian.Uint32(payload[12:]))
		shapeCodeBytes := int(binary.LittleEndian.Uint32(payload[16:]))
		rankBytes := int(binary.LittleEndian.Uint32(payload[20:]))
		slotBytes := int(binary.LittleEndian.Uint32(payload[28:]))
		shapeStart := compactPrimaryHeaderBytes + 4 + keyBytes + slotBytes + shapeCodeBytes + rankBytes
		// Flip bit in always bitmap trailing byte (25 cols -> 4 bytes, top 7 bits unused).
		keyLen := int(binary.LittleEndian.Uint32(payload[shapeStart+compactPrimaryShapeHeader:]))
		alwaysOff := shapeStart + compactPrimaryShapeHeader + 4 + keyLen
		payload[alwaysOff+3] |= 0x80
	})
}

func TestCompactPrimaryUnionKVBag(t *testing.T) {
	recs := unionCorpusDataKeys(128)
	seed := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: seed, Generation: 1, Bucket: 0, PageSize: 64 << 10}
	builder := NewUnifiedPrimaryLeafBuilder()
	bounds := unifiedTestBounds()
	page, err := EncodeBestCompactPrimaryStripe(make([]byte, 64<<10), header, seed, recs, builder)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(page, seed, 0,
		PageRef{Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, bounds)
	if err != nil {
		t.Fatal(err)
	}
	u, ok := view.unionShapeEntry(0)
	if !ok || !u.hasKV {
		t.Fatalf("expected data_keys to use union with KV bag (ok=%v hasKV=%v)", ok, u.hasKV)
	}
	// Exact round-trip and ValueLength.
	var dst []byte
	for i, want := range recs {
		var ok bool
		dst, ok = view.AppendValue(dst[:0], i)
		if !ok || !bytes.Equal(dst, want.Value.Inline) {
			t.Fatalf("row %d: ok=%v got=%q want=%q", i, ok, dst, want.Value.Inline)
		}
		vl, ok := view.ValueLength(i)
		if !ok || vl != len(want.Value.Inline) {
			t.Fatalf("row %d ValueLength=%d(%v) want=%d", i, vl, ok, len(want.Value.Inline))
		}
	}
	// Find one singleton key from row 0 for KV-bag projection test.
	var mems []unionMember
	mems, ok = scanCanonicalObjectMembers(recs[0].Value.Inline, mems)
	if !ok {
		t.Fatal("scan row 0")
	}
	var singletonKey []byte
	for _, m := range mems {
		k := recs[0].Value.Inline[m.keyStart+1 : m.keyEnd-1]
		if !bytes.Equal(k, []byte("id")) && !bytes.Equal(k, []byte("t")) {
			singletonKey = k
			break
		}
	}
	if len(singletonKey) == 0 {
		t.Fatal("expected a singleton key in row 0")
	}
	filter, err := NewUnifiedProjectionFilter([][]byte{[]byte("/id"), append([]byte("/"), singletonKey...), []byte("/nope")})
	if err != nil {
		t.Fatal(err)
	}
	var ws ColumnBlockWorkspace
	if !ws.load(&view, filter.resolvers, 0, view.rows) {
		t.Fatal("loadUnion failed on KV bag leaf")
	}
	if ws.blocks[0].Nulls != nil || ws.blocks[0].Count != 128 {
		t.Fatalf("/id block: nulls=%v count=%d", ws.blocks[0].Nulls != nil, ws.blocks[0].Count)
	}
	if ws.blocks[1].Count < 1 || ws.blocks[1].Nulls == nil {
		t.Fatalf("singleton block: count=%d nulls=%v", ws.blocks[1].Count, ws.blocks[1].Nulls != nil)
	}
	if ws.blocks[1].Nulls[0]&1 != 0 {
		t.Fatal("expected row 0 bit clear (present) for row 0's singleton key")
	}
	if ws.blocks[2].Kind != ColumnBlockMissing {
		t.Fatalf("/nope block kind=%v want Missing", ws.blocks[2].Kind)
	}
	// Merge parity: delete row 0, update row 5, insert a row that shares a key.
	changes := []CompactPrimaryChange{
		{Key: recs[0].Key, Remove: true},
		{Key: recs[5].Key, Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":5,"k999":42,"t":2}`)}},
		{Key: []byte("k99999999"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":999,"k999":7,"t":1}`)}},
	}
	merged, rows, err := MergeCompactPrimaryStripe(make([]byte, 64<<10), header, &view, changes, CompactPrimaryStripeMaxRows, builder)
	if err != nil {
		t.Fatal(err)
	}
	expected := make([]CommonPrimaryLeafRecord, 0, len(recs))
	for i, r := range recs {
		if i == 0 {
			continue
		}
		if i == 5 {
			expected = append(expected, CommonPrimaryLeafRecord{Key: r.Key, Value: changes[1].Value})
			continue
		}
		expected = append(expected, r)
	}
	expected = append(expected, CommonPrimaryLeafRecord{Key: changes[2].Key, Value: changes[2].Value})
	if rows != len(expected) {
		t.Fatalf("merged rows=%d want=%d", rows, len(expected))
	}
	wantPage, err := EncodeBestCompactPrimaryStripe(make([]byte, 64<<10), header, seed, expected, builder)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(merged, wantPage) {
		t.Fatalf("merged KV-bag page differs from full encode (%d vs %d bytes)", len(merged), len(wantPage))
	}
	// Fail-closed corruption test: zero out kvTotal in the KV bag header.
	cp := bytes.Clone(page)
	_, payload, err := OpenPage(cp)
	if err != nil {
		t.Fatal(err)
	}
	keyBytes := int(binary.LittleEndian.Uint32(payload[12:]))
	shapeCodeBytes := int(binary.LittleEndian.Uint32(payload[16:]))
	rankBytes := int(binary.LittleEndian.Uint32(payload[20:]))
	slotBytes := int(binary.LittleEndian.Uint32(payload[28:]))
	shapeStart := compactPrimaryHeaderBytes + 4 + keyBytes + slotBytes + shapeCodeBytes + rankBytes
	tmplBytes := int(binary.LittleEndian.Uint32(payload[shapeStart+8:]))
	streamStart := shapeStart + compactPrimaryShapeHeader + tmplBytes
	raw := payload[streamStart:]
	for range u.cols {
		st, err := openCompactStream(raw)
		if err != nil {
			t.Fatal(err)
		}
		streamStart += st.encoded
		raw = raw[st.encoded:]
	}
	binary.LittleEndian.PutUint32(payload[streamStart:], 0)
	if _, err := sealPage(cp, false); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenCompactPrimaryStripe(cp, seed, 0,
		PageRef{Offset: 4096, Length: uint32(len(cp)), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, bounds); err == nil {
		t.Fatal("expected corrupted KV bag header to be rejected")
	}
}

func TestCompactPrimaryUnionCorpusReport(t *testing.T) {
	corpora := []struct {
		name string
		recs []CommonPrimaryLeafRecord
	}{
		{"small_uniform", unionCorpusSmallUniform(128)},
		{"benchcorpus", unionCorpusBench(128)},
		{"api_uniform", unionCorpusAPIUniform(128)},
		{"wide_uniform", unionCorpusWideUniform(128)},
		{"opt24", unionCorpusOpt24(128)},
		{"data_keys", unionCorpusDataKeys(128)},
		{"mixed_api", unionCorpusMixedAPI(128)},
	}
	seed := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: seed, Generation: 1, Bucket: 0, PageSize: 64 << 10}
	builder := NewUnifiedPrimaryLeafBuilder()
	bounds := unifiedTestBounds()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	buf := make([]byte, 64<<10)
	for _, c := range corpora {
		rawBytes := 0
		var joined bytes.Buffer
		for _, r := range c.recs {
			rawBytes += len(r.Value.Inline)
			joined.Write(r.Value.Inline)
		}
		flateBytes := flateSize(t, joined.Bytes(), flate.BestSpeed)
		start := time.Now()
		const encReps = 50
		var page []byte
		var err error
		for range encReps {
			page, err = EncodeBestCompactPrimaryStripe(buf, header, seed, c.recs, builder)
			if err != nil {
				t.Fatalf("%s: encode: %v", c.name, err)
			}
		}
		encNs := float64(time.Since(start).Nanoseconds()) / float64(encReps*len(c.recs))
		_, payload, err := OpenPage(page)
		if err != nil {
			t.Fatal(err)
		}
		shapes := binary.LittleEndian.Uint16(payload[8:])
		isUnion := payload[11]&compactPrimaryHasUnion != 0
		view, err := OpenCompactPrimaryStripe(page, seed, 0,
			PageRef{Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
			1, bounds)
		if err != nil {
			t.Fatalf("%s: open: %v", c.name, err)
		}
		var dst []byte
		start = time.Now()
		const decReps = 100
		for range decReps {
			for i := range c.recs {
				var ok bool
				dst, ok = view.AppendValue(dst[:0], i)
				if !ok {
					t.Fatalf("%s: decode row %d failed", c.name, i)
				}
			}
		}
		decNs := float64(time.Since(start).Nanoseconds()) / float64(decReps*len(c.recs))
		for i, want := range c.recs {
			var ok bool
			dst, ok = view.AppendValue(dst[:0], i)
			if !ok {
				t.Fatalf("%s row %d decode failed", c.name, i)
			}
			if !bytes.Equal(dst, want.Value.Inline) {
				canon, cErr := canonicalizeBenchJSON(want.Value.Inline)
				if cErr != nil || !bytes.Equal(dst, canon) {
					t.Fatalf("%s row %d mismatch: got=%q want=%q", c.name, i, dst, canon)
				}
			}
		}
		n := float64(len(c.recs))
		t.Logf("%-14s raw=%5.1f flate=%5.1f payload=%5.1f B/row shapes=%d union=%-5t enc=%6.0f ns/r dec=%5.0f ns/r",
			c.name, float64(rawBytes)/n, float64(flateBytes)/n, float64(len(payload))/n, shapes, isUnion, encNs, decNs)
	}
}

func TestCompactPrimaryUnionZeroAllocs(t *testing.T) {
	corpora := []struct {
		name string
		recs []CommonPrimaryLeafRecord
		path []byte
	}{
		{"opt24", unionCorpusOpt24(128), []byte("/k00")},
		{"data_keys", unionCorpusDataKeys(128), []byte("/id")},
		{"mixed_api", unionCorpusMixedAPI(128), []byte("/id")},
	}
	seed := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: seed, Generation: 1, Bucket: 0, PageSize: 64 << 10}
	builder := NewUnifiedPrimaryLeafBuilder()
	bounds := unifiedTestBounds()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	buf := make([]byte, 64<<10)
	dst := make([]byte, 0, 4096)
	var ws ColumnBlockWorkspace
	for _, c := range corpora {
		t.Run(c.name, func(t *testing.T) {
			// Warm encode once.
			page, err := EncodeBestCompactPrimaryStripe(buf, header, seed, c.recs, builder)
			if err != nil {
				t.Fatal(err)
			}
			// Pin warm encode == 0 allocs.
			encAllocs := testing.AllocsPerRun(10, func() {
				var e error
				page, e = EncodeBestCompactPrimaryStripe(buf, header, seed, c.recs, builder)
				if e != nil {
					t.Fatal(e)
				}
			})
			if encAllocs != 0 {
				t.Fatalf("encode allocs/run = %.2f, want 0", encAllocs)
			}
			ref := PageRef{Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf}
			// Warm open + decode all rows once.
			view, err := OpenCompactPrimaryStripe(page, seed, 0, ref, 1, bounds)
			if err != nil {
				t.Fatal(err)
			}
			if !view.hasUnion {
				t.Fatalf("expected union shape for %s", c.name)
			}
			for i := range c.recs {
				var ok bool
				dst, ok = view.AppendValue(dst[:0], i)
				if !ok {
					t.Fatalf("decode row %d failed", i)
				}
			}
			decAllocs := testing.AllocsPerRun(10, func() {
				v, e := OpenCompactPrimaryStripe(page, seed, 0, ref, 1, bounds)
				if e != nil {
					t.Fatal(e)
				}
				for i := range c.recs {
					var ok bool
					dst, ok = v.AppendValue(dst[:0], i)
					if !ok {
						t.Fatalf("decode row %d failed", i)
					}
				}
			})
			if decAllocs != 0 {
				t.Fatalf("open+decode allocs/run = %.2f, want 0", decAllocs)
			}
			// Warm ColumnBlock projection once.
			var res [1]UnifiedHoleResolver
			if err := res[0].SetPath(c.path); err != nil {
				t.Fatal(err)
			}
			if !ws.loadUnion(&view, res[:], 0, len(c.recs)) {
				t.Fatalf("loadUnion failed for %s", c.name)
			}
			colAllocs := testing.AllocsPerRun(10, func() {
				if !ws.loadUnion(&view, res[:], 0, len(c.recs)) {
					t.Fatalf("loadUnion failed for %s", c.name)
				}
			})
			if colAllocs != 0 {
				t.Fatalf("loadUnion allocs/run = %.2f, want 0", colAllocs)
			}
			// Warm VisitResolvedProjection once.
			var seen [1]int
			var shapeWork [1]UnifiedProjectionShapeWorkspace
			var streamWork [1]UnifiedProjectionStreamWorkspace
			var fields [1]UnifiedProjectionField
			valueScratch := make([]byte, 0, 1024)
			visit := func(row int, f []UnifiedProjectionField) error { return nil }
			if ok, _, _, err := view.VisitResolvedProjection(res[:], seen[:], shapeWork[:], streamWork[:], fields[:], valueScratch, -1, visit); !ok || err != nil {
				t.Fatalf("VisitResolvedProjection failed: ok=%v err=%v", ok, err)
			}
			projAllocs := testing.AllocsPerRun(10, func() {
				if ok, _, _, err := view.VisitResolvedProjection(res[:], seen[:], shapeWork[:], streamWork[:], fields[:], valueScratch, -1, visit); !ok || err != nil {
					t.Fatalf("VisitResolvedProjection failed: ok=%v err=%v", ok, err)
				}
			})
			if projAllocs != 0 {
				t.Fatalf("VisitResolvedProjection allocs/run = %.2f, want 0", projAllocs)
			}
		})
	}
}

func BenchmarkCompactPrimaryUnion(b *testing.B) {
	corpora := []struct {
		name string
		recs []CommonPrimaryLeafRecord
	}{
		{"small_uniform", unionCorpusSmallUniform(128)},
		{"benchcorpus", unionCorpusBench(128)},
		{"api_uniform", unionCorpusAPIUniform(128)},
		{"wide_uniform", unionCorpusWideUniform(128)},
		{"opt24", unionCorpusOpt24(128)},
		{"data_keys", unionCorpusDataKeys(128)},
		{"mixed_api", unionCorpusMixedAPI(128)},
	}
	seed := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: seed, Generation: 1, Bucket: 0, PageSize: 64 << 10}
	builder := NewUnifiedPrimaryLeafBuilder()
	bounds := unifiedTestBounds()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	buf := make([]byte, 64<<10)
	for _, c := range corpora {
		page, err := EncodeBestCompactPrimaryStripe(buf, header, seed, c.recs, builder)
		if err != nil {
			b.Fatal(err)
		}
		ref := PageRef{Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf}
		view, err := OpenCompactPrimaryStripe(page, seed, 0, ref, 1, bounds)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(c.name+"/encode", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := EncodeBestCompactPrimaryStripe(buf, header, seed, c.recs, builder); err != nil {
					b.Fatal(err)
				}
			}
		})
		dst := make([]byte, 0, 4096)
		b.Run(c.name+"/decode", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for i := range c.recs {
					var ok bool
					dst, ok = view.AppendValue(dst[:0], i)
					if !ok {
						b.Fatal("decode failed")
					}
				}
			}
		})
	}
}

func TestCompactPrimaryUnionShapeEntryFallback(t *testing.T) {
	seed := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: seed, Generation: 1, Bucket: 0, PageSize: 64 << 10}
	builder := NewUnifiedPrimaryLeafBuilder()
	bounds := unifiedTestBounds()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	recs := unionCorpusMixedAPI(128)
	buf := make([]byte, 64<<10)
	page, err := EncodeBestCompactPrimaryStripe(buf, header, seed, recs, builder)
	if err != nil {
		t.Fatal(err)
	}
	ref := PageRef{Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf}
	view, err := OpenCompactPrimaryStripe(page, seed, 0, ref, 1, bounds)
	if err != nil {
		t.Fatal(err)
	}
	if !view.hasUnion {
		t.Fatal("expected union-shape stripe for unionCorpusMixedAPI")
	}

	slot0 := uint8(0)
	if rank0, found := view.FindKey(recs[0].Key); !found {
		t.Fatal("missing recs[0].Key")
	} else if view.rows <= CommonPrimaryLeafWideSlots {
		var slotOK bool
		if slot0, slotOK = view.PostingSlot(rank0); !slotOK {
			t.Fatal("missing posting slot for recs[0].Key")
		}
	}
	replacementVal := []byte(`{"id":999}`)
	canonical, ok, err := builder.canonicalSpanIndex(replacementVal)
	if err != nil || !ok {
		t.Fatalf("canonicalSpanIndex: ok=%v err=%v", ok, err)
	}
	scratch := make([]byte, 0, 256)
	patch, out, resolved, err := view.PatchStableCanonicalReplacementScalarPatch(recs[0].Key, slot0, canonical, scratch)
	if err != nil || resolved || patch != (CommonPrimaryUnifiedScalarPatch{}) {
		t.Fatalf("PatchStableCanonicalReplacementScalarPatch on union stripe: patch=%+v resolved=%v err=%v, want zero,false,nil", patch, resolved, err)
	}
	scratch = out[:0]

	dst := make([]byte, len(page))
	replacements := []CommonPrimaryUnifiedReplacement{{Key: recs[0].Key, Value: replacementVal, Slot: slot0}}
	if got, patched, patchErr := view.PatchCompactPrimaryStripeReplacements(dst, 2, replacements, builder); patchErr != nil || patched || got != nil {
		t.Fatalf("PatchCompactPrimaryStripeReplacements on union stripe: got=%v patched=%v err=%v, want nil,false,nil", got != nil, patched, patchErr)
	}

	// Also verify the scalar-patch-certified branches in batch bound and replacement column.
	fakePatch := CommonPrimaryUnifiedScalarPatch{
		bodyOffset: 0, canonicalOffset: 0,
		bodyLength: commonPrimaryUnifiedScalarPatchValid | 1, canonicalLength: 1,
	}
	if shape, hole, colOK, colErr := view.ScalarReplacementColumn(recs[0].Key, slot0, fakePatch); colErr != nil || colOK || shape != 0 || hole != 0 {
		t.Fatalf("ScalarReplacementColumn on union stripe: shape=%d hole=%d ok=%v err=%v, want 0,0,false,nil", shape, hole, colOK, colErr)
	}
	replacements[0].ScalarPatch = fakePatch
	if payload, boundOK, boundErr := view.ConservativeScalarReplacementBatchPayload(replacements); boundErr != nil || boundOK || payload != 0 {
		t.Fatalf("ConservativeScalarReplacementBatchPayload on union stripe: payload=%d ok=%v err=%v, want 0,false,nil", payload, boundOK, boundErr)
	}

	// Verify whole-stripe query fast paths and hole resolution decline cleanly without error.
	var resolver UnifiedHoleResolver
	if _, ok := view.ResolveHoles(nil, &resolver); ok {
		t.Fatal("ResolveHoles unexpectedly accepted union stripe")
	}
	if _, ok := view.CountDictionaryHoleEqual(make([]int, view.shapeCount), []byte("0")); ok {
		t.Fatal("CountDictionaryHoleEqual unexpectedly accepted union stripe")
	}
	if _, ok := view.CountResolvedDictionaryEqual(&resolver, []byte("0")); ok {
		t.Fatal("CountResolvedDictionaryEqual unexpectedly accepted union stripe")
	}
	if _, _, ok := view.CountResolvedSpellingEqual(&resolver, []byte("0"), nil); ok {
		t.Fatal("CountResolvedSpellingEqual unexpectedly accepted union stripe")
	}
	if _, ok := view.CountResolvedIntegerEqual(&resolver, 0); ok {
		t.Fatal("CountResolvedIntegerEqual unexpectedly accepted union stripe")
	}
	if _, ok := view.CountResolvedIntegerOrdered(&resolver, 0, UnifiedIntegerLess); ok {
		t.Fatal("CountResolvedIntegerOrdered unexpectedly accepted union stripe")
	}
	if _, ok := view.CountResolvedIntegerInterval(&resolver, UnifiedIntegerInterval{Lower: 0, Upper: 1}); ok {
		t.Fatal("CountResolvedIntegerInterval unexpectedly accepted union stripe")
	}
	if _, ok := view.CountResolvedIntegerExtrema(&resolver); ok {
		t.Fatal("CountResolvedIntegerExtrema unexpectedly accepted union stripe")
	}
	if _, _, _, ok := view.CountResolvedNumberEqual(&resolver, []byte("0"), 0, true, nil, nil); ok {
		t.Fatal("CountResolvedNumberEqual unexpectedly accepted union stripe")
	}

	// Warm allocation checks on the hot decline paths.
	replacements[0].ScalarPatch = CommonPrimaryUnifiedScalarPatch{}
	patchAllocs := testing.AllocsPerRun(20, func() {
		_, out, resolved, err := view.PatchStableCanonicalReplacementScalarPatch(recs[0].Key, slot0, canonical, scratch)
		if err != nil || resolved {
			t.Fatalf("unexpected resolved=%v err=%v", resolved, err)
		}
		scratch = out[:0]
	})
	if patchAllocs != 0 {
		t.Fatalf("PatchStableCanonicalReplacementScalarPatch union decline allocs/run = %.2f, want 0", patchAllocs)
	}
	replaceAllocs := testing.AllocsPerRun(20, func() {
		if _, patched, patchErr := view.PatchCompactPrimaryStripeReplacements(dst, 2, replacements, builder); patchErr != nil || patched {
			t.Fatalf("unexpected patched=%v err=%v", patched, patchErr)
		}
	})
	if replaceAllocs != 0 {
		t.Fatalf("PatchCompactPrimaryStripeReplacements union decline allocs/run = %.2f, want 0", replaceAllocs)
	}
	colAllocs := testing.AllocsPerRun(20, func() {
		if _, _, colOK, colErr := view.ScalarReplacementColumn(recs[0].Key, slot0, fakePatch); colErr != nil || colOK {
			t.Fatalf("unexpected ok=%v err=%v", colOK, colErr)
		}
	})
	if colAllocs != 0 {
		t.Fatalf("ScalarReplacementColumn union decline allocs/run = %.2f, want 0", colAllocs)
	}

	// Corrupt union flag cleared: OpenCompactPrimaryStripe must fail closed, and an
	// unvalidated view with hasUnion=false must still report ErrCommonPrimaryLeafCorrupt
	// from PatchStableCanonicalReplacementScalarPatch.
	noFlag := append([]byte(nil), page...)
	noFlag[PageHeaderSize+11] &^= compactPrimaryHasUnion
	if _, err := sealPage(noFlag, false); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenCompactPrimaryStripe(noFlag, seed, 0, ref, 1, bounds); !errors.Is(err, ErrCommonPrimaryLeafCorrupt) {
		t.Fatalf("OpenCompactPrimaryStripe with cleared hasUnion flag: err=%v, want ErrCommonPrimaryLeafCorrupt", err)
	}
	unvalidated := view
	unvalidated.hasUnion = false
	if _, _, _, err := unvalidated.PatchStableCanonicalReplacementScalarPatch(recs[0].Key, slot0, canonical, scratch); !errors.Is(err, ErrCommonPrimaryLeafCorrupt) {
		t.Fatalf("PatchStableCanonicalReplacementScalarPatch with cleared hasUnion: err=%v, want ErrCommonPrimaryLeafCorrupt", err)
	}

	// Corrupt union shape header with hasUnion flag still set must fail closed on open.
	badShape := append([]byte(nil), page...)
	shapeBase := PageHeaderSize + view.shapeStart
	badShape[shapeBase+4] = 0xff // cols > compactUnionMaxCols
	badShape[shapeBase+5] = 0xff
	if _, err := sealPage(badShape, false); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenCompactPrimaryStripe(badShape, seed, 0, ref, 1, bounds); !errors.Is(err, ErrCommonPrimaryLeafCorrupt) {
		t.Fatalf("OpenCompactPrimaryStripe with corrupt union shape header: err=%v, want ErrCommonPrimaryLeafCorrupt", err)
	}
}
