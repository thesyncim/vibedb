package storeio

import (
	"bytes"
	"fmt"
	"testing"
)

// A row stored out of line holds a rank but no place in its shape's columns.
// Every path that finds a row's values by its rank must account for the rows
// above it, also when the leaf has a single shape.
func TestSingleShapeLeafWithOverflowRows(t *testing.T) {
	const rows = 200
	storeID := [16]byte{1, 2, 3}
	document := func(row, score int) []byte {
		return fmt.Appendf(nil, `{"id":%d,"score":%d,"tier":"t%d"}`, 1000+row, score, score%4)
	}
	overflowed := func(row int) bool { return row == 3 || row == 70 || row == 71 }
	records := make([]CommonPrimaryLeafRecord, rows)
	want := make([][]byte, rows)
	for row := range records {
		records[row] = CommonPrimaryLeafRecord{Key: fmt.Appendf(nil, "k%05d", row), Slot: uint8(row)}
		if overflowed(row) {
			records[row].Value.Overflow = PageRef{
				Offset: uint64(1+row) << 16, Length: 4096, LogicalID: uint64(500 + row), Generation: 1, Kind: PageOverflow,
			}
			continue
		}
		want[row] = document(row, (row*37)%512)
		records[row].Value.Inline = want[row]
	}
	const extent = 16384
	builder := NewUnifiedPrimaryLeafBuilder()
	header := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, PageSize: extent}
	page, err := EncodeCompactPrimaryStripe(make([]byte, extent), header, records, builder)
	if err != nil {
		t.Fatal(err)
	}
	open := func(page []byte) *CompactPrimaryStripeView {
		t.Helper()
		header, ok := decodePageHeader(page)
		if !ok {
			t.Fatal("page header")
		}
		view, ok := AdmittedCachedCompactPrimaryStripe(
			header, page[PageHeaderSize:PageHeaderSize+int(header.PayloadLength)], storeID, 0,
		)
		if !ok {
			t.Fatal("leaf")
		}
		view.page = page
		return &view
	}
	check := func(what string, view *CompactPrimaryStripeView) {
		t.Helper()
		if view.shapeCount != 1 || len(view.overflow) == 0 {
			t.Fatalf("%s: %d shapes, want one shape and overflow rows", what, view.shapeCount)
		}
		var point CompactPointScratch
		var masks MaskProjectScratch
		names := []string{"id", "score"}
		for row := range rows {
			if overflowed(row) {
				if !view.IsOverflow(row) {
					t.Fatalf("%s: row %d is inline", what, row)
				}
				continue
			}
			if got, ok := view.AppendValue(nil, row); !ok || !bytes.Equal(got, want[row]) {
				t.Fatalf("%s: row %d is %s, want %s", what, row, got, want[row])
			}
			var values [2]CompactPointValue
			_, found, ok := view.ProjectPointFields(row, "id", names, values[:], &point)
			got := fmt.Sprintf(`{"id":%d,"score":%d,`, values[0].IntVal, values[1].IntVal)
			if !found || !ok || !bytes.HasPrefix(want[row], []byte(got)) {
				t.Fatalf("%s: point projection of row %d is %s, want %s", what, row, got, want[row])
			}
			var selected [4]uint64
			selected[row>>6] = 1 << (row & 63)
			n, ok, err := view.ExtractMaskColumnsInto(selected, names, nil, nil, false, &masks)
			if err != nil || !ok || n != 1 {
				t.Fatalf("%s: mask projection of row %d: %d rows, %t, %v", what, row, n, ok, err)
			}
			got = fmt.Sprintf(`{"id":%d,"score":%d,`, masks.Col(0, 0).IntVal, masks.Col(1, 0).IntVal)
			if !bytes.HasPrefix(want[row], []byte(got)) {
				t.Fatalf("%s: mask projection of row %d is %s, want %s", what, row, got, want[row])
			}
		}
	}
	base := open(page)
	check("encoded", base)

	header.Generation = 2
	var changes []CompactPrimaryChange
	var replacements []CommonPrimaryUnifiedReplacement
	for _, row := range []int{1, 4, 69, 72, 199} {
		want[row] = document(row, 511-row)
		changes = append(changes, CompactPrimaryChange{Key: records[row].Key, Value: CommonPrimaryLeafValue{Inline: want[row]}})
		replacements = append(replacements, CommonPrimaryUnifiedReplacement{Key: records[row].Key, Value: want[row], Slot: uint8(row)})
	}
	patched, _, ok, err := TryPatchCompactLeafInPlace(make([]byte, extent), header, base, changes, builder)
	if err != nil || !ok {
		t.Fatalf("patch: %t, %v", ok, err)
	}
	check("patched", open(patched))
	patched, _, ok, err = TryPatchCompactLeafInPlaceReplacements(make([]byte, extent), header, base, replacements, builder)
	if err != nil || !ok {
		t.Fatalf("patch replacements: %t, %v", ok, err)
	}
	check("patched replacements", open(patched))
	merged, _, err := MergeCompactPrimaryStripe(make([]byte, extent), header, base, changes, rows, builder)
	if err != nil {
		t.Fatal(err)
	}
	check("merged", open(merged))
}
