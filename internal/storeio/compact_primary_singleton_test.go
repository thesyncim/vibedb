package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibejson"
)

func singletonTestRecords(n int) []CommonPrimaryLeafRecord {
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

func TestCompactPrimarySharedSingletonShapeRoundTrip(t *testing.T) {
	recs := singletonTestRecords(128)
	rawBytes := 0
	for _, r := range recs {
		rawBytes += len(r.Value.Inline)
	}
	builder := NewUnifiedPrimaryLeafBuilder()
	seed := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: seed, Generation: 1, Bucket: 0, PageSize: 64 << 10}
	page, err := EncodeBestCompactPrimaryStripe(make([]byte, 64<<10), header, seed, recs, builder)
	if err != nil {
		t.Fatal(err)
	}
	_, payload, err := OpenPage(page)
	if err != nil {
		t.Fatal(err)
	}
	shapeCount := binary.LittleEndian.Uint16(payload[8:])
	if shapeCount != 1 {
		t.Fatalf("shapeCount=%d, want 1 shared raw shape", shapeCount)
	}
	if len(payload) >= rawBytes {
		t.Fatalf("payload=%d bytes, want smaller than raw=%d bytes", len(payload), rawBytes)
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
	}
	// opt24 now uses a single sparse union shape (smaller than raw-singleton
	// storage) while keeping keys as native dense columns.
	if !view.hasUnion || !view.isUnionShape(0) {
		t.Fatalf("expected union shape for 128-row opt24 fixture (hasUnion=%v)", view.hasUnion)
	}
	// Projection and column-path resolvers must still decline empty-template
	// raw shapes (used when singleton count is below the union threshold) rather
	// than treating object paths as missing (UnifiedHoleAbsent).
	var skeleton [1024]byte
	var tape [128]vibejson.IndexEntry
	if _, _, ok := compactProjectionTemplateIndex(compactPrimaryTemplateView{holes: 1}, skeleton[:], tape[:]); ok {
		t.Fatal("compactProjectionTemplateIndex must decline empty-template raw shape")
	}
	small := singletonTestRecords(3)
	smallPage, err := EncodeBestCompactPrimaryStripe(make([]byte, 64<<10), header, seed, small, builder)
	if err != nil {
		t.Fatal(err)
	}
	smallView, err := OpenCompactPrimaryStripe(smallPage, seed, 0,
		PageRef{Offset: 4096, Length: uint32(len(smallPage)), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, unifiedTestBounds())
	if err != nil {
		t.Fatal(err)
	}
	if smallView.hasUnion {
		t.Fatal("expected 3-row singleton fixture to stay on standard raw shape, not union")
	}
	entry, ok := smallView.shapeEntry(0)
	if !ok || entry.template.holes != 1 || len(entry.template.static) != 0 {
		t.Fatalf("unexpected raw shape template: ok=%v holes=%d static=%d", ok, entry.template.holes, len(entry.template.static))
	}
	if _, _, ok := compactProjectionTemplateIndex(entry.template, skeleton[:], tape[:]); ok {
		t.Fatal("compactProjectionTemplateIndex must decline empty-template raw shape")
	}
}

func TestCompactPrimarySharedSingletonShapeMergeMatchesEncode(t *testing.T) {
	seed := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: seed, Generation: 1, Bucket: 0, PageSize: 64 << 10}
	builder := NewUnifiedPrimaryLeafBuilder()
	bounds := unifiedTestBounds()

	// Start with two siblings sharing a template and several singleton rows
	// that collapse into the shared raw shape.
	initial := []CommonPrimaryLeafRecord{
		{Key: []byte("k0"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"a":1,"b":2}`)}},
		{Key: []byte("k1"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"a":3,"b":4}`)}},
		{Key: []byte("k2"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"x":1,"y":2}`)}},
		{Key: []byte("k3"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"p":1,"q":2,"r":3}`)}},
		{Key: []byte("k4"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"m":1,"n":2,"o":3,"w":4}`)}},
	}
	basePage, err := EncodeBestCompactPrimaryStripe(make([]byte, 64<<10), header, seed, initial, builder)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	baseView, err := OpenCompactPrimaryStripe(basePage, seed, 0,
		PageRef{Offset: 4096, Length: uint32(len(basePage)), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, bounds)
	if err != nil {
		t.Fatal(err)
	}
	// Delete k1 (making k0 a singleton from a template-backed shape) and insert
	// k5 matching k2 (turning a raw-stored singleton back into a 2-row template).
	changes := []CompactPrimaryChange{
		{Key: []byte("k1"), Remove: true},
		{Key: []byte("k5"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"x":9,"y":8}`)}},
	}
	mergedPage, rows, err := MergeCompactPrimaryStripe(make([]byte, 64<<10), header, &baseView, changes, CompactPrimaryStripeMaxRows, builder)
	if err != nil {
		t.Fatal(err)
	}
	expected := []CommonPrimaryLeafRecord{
		initial[0],
		initial[2],
		initial[3],
		initial[4],
		{Key: []byte("k5"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"x":9,"y":8}`)}},
	}
	if rows != len(expected) {
		t.Fatalf("rows=%d, want %d", rows, len(expected))
	}
	wantPage, err := EncodeBestCompactPrimaryStripe(make([]byte, 64<<10), header, seed, expected, builder)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mergedPage, wantPage) {
		t.Fatalf("merged page differs from full encode (%d vs %d bytes)", len(mergedPage), len(wantPage))
	}
}
