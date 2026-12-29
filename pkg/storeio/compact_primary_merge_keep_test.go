package storeio

import (
	"bytes"
	"fmt"
	"testing"
)

// A merge that changes one column repeats the bytes of the others, and the
// page holds the changed rows.
func TestMergeRepeatsUnchangedColumns(t *testing.T) {
	const rows = 1000
	document := func(row, v int) string {
		return fmt.Sprintf(`{"id":%d,"name":"item %d","v":%d,"w":%d}`, row, row%97, v, row*row%1013)
	}
	records := make([]CommonPrimaryLeafRecord, rows)
	for i := range records {
		records[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%06d", i),
			Value: CommonPrimaryLeafValue{Inline: []byte(document(i, i%100))},
		}
	}
	var builder UnifiedPrimaryLeafBuilder
	builder.SetKeepCodecs(true)
	open := func(page []byte, header CommonPrimaryLeafHeader) CompactPrimaryStripeView {
		t.Helper()
		logical, _ := CommonPrimaryLeafLogicalID(header.Bucket)
		view, err := OpenCompactPrimaryStripe(page, header.StoreID, header.Bucket, PageRef{
			Offset: 4096, LogicalID: logical, Generation: header.Generation, Length: uint32(len(page)), Kind: PagePrimaryLeaf,
		}, header.Generation, CommonPrimaryLeafBounds{FileEnd: 1 << 30, NextLogicalID: 1 << 40, AllocationQuantum: 4096})
		if err != nil {
			t.Fatal(err)
		}
		return view
	}
	header := CommonPrimaryLeafHeader{StoreID: [16]byte{1}, Generation: 2, Bucket: 9}
	page, err := EncodeBestCompactPrimaryStripe(make([]byte, CommonPrimaryLeafMaxExtentBytes), header, header.StoreID, records, &builder)
	if err != nil {
		t.Fatal(err)
	}
	base := open(page, header)
	var changes []CompactPrimaryChange
	for i := 5; i < rows; i += 17 {
		records[i].Value.Inline = []byte(document(i, i%100+1))
		changes = append(changes, CompactPrimaryChange{Key: records[i].Key, Value: records[i].Value})
	}
	repeated := 0
	for header.Generation = 3; header.Generation < 20; header.Generation++ {
		merged, n, err := MergeCompactPrimaryStripe(
			make([]byte, CommonPrimaryLeafMaxExtentBytes), header, &base, changes, CompactPrimaryStripeMaxRows, &builder)
		if err != nil || n != rows {
			t.Fatal(n, err)
		}
		view := open(merged, header)
		var value []byte
		for i := range records {
			var ok bool
			if value, ok = view.AppendValue(value[:0], i); !ok || !bytes.Equal(value, records[i].Value.Inline) {
				t.Fatalf("generation %d row %d is %s, want %s", header.Generation, i, value, records[i].Value.Inline)
			}
		}
		if columnBytes(t, &view, 1) == columnBytes(t, &base, 1) && columnBytes(t, &view, 3) == columnBytes(t, &base, 3) &&
			columnBytes(t, &view, 2) != columnBytes(t, &base, 2) {
			repeated++
		}
	}
	if repeated == 0 {
		t.Fatal("no merge repeated the unchanged columns")
	}
}

func columnBytes(t *testing.T, v *CompactPrimaryStripeView, hole int) string {
	t.Helper()
	entry, ok := v.shapeEntry(0)
	if !ok {
		t.Fatal("no shape")
	}
	raw := entry.streamRaw
	for {
		stream, ok := admittedCompactStreamWithDict(raw, v.dict)
		if !ok {
			t.Fatal("no column")
		}
		if hole == 0 {
			return string(raw[:stream.encoded])
		}
		raw, hole = raw[stream.encoded:], hole-1
	}
}
