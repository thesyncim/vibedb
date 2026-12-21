package storeio

import (
	"bytes"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchcorpus"
	"github.com/thesyncim/vibejson"
)

func stampedCompactTestRecords(count int, stamp func(row int) RowStamp) []CommonPrimaryLeafRecord {
	corpus := benchcorpus.Corpus(count, false)
	records := make([]CommonPrimaryLeafRecord, count)
	for i := range corpus {
		records[i] = CommonPrimaryLeafRecord{
			Key: []byte(corpus[i].Key), Value: CommonPrimaryLeafValue{Inline: corpus[i].JSON},
			Stamp: stamp(i),
		}
	}
	return records
}

func openStampedCompactTestPage(t testing.TB, records []CommonPrimaryLeafRecord) ([]byte, CompactPrimaryStripeView) {
	t.Helper()
	storeID := unifiedTestStoreID()
	page, err := EncodeBestCompactPrimaryStripe(
		make([]byte, CommonPrimaryLeafMaxExtentBytes),
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0},
		storeID, records, NewUnifiedPrimaryLeafBuilder(),
	)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{
			Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID,
			Generation: 1, Kind: PagePrimaryLeaf,
		},
		1, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatal(err)
	}
	return page, view
}

func TestCompactPrimaryStripeStampsRoundTrip(t *testing.T) {
	const wall = int64(1_766_300_000_000_000_000)
	for _, tc := range []struct {
		name  string
		stamp func(row int) RowStamp
	}{
		{"one entry", func(int) RowStamp { return RowStamp{Wall: wall} }},
		{"consecutive logical", func(row int) RowStamp { return RowStamp{Wall: wall, Logical: int32(row)} }},
		{"spread over an hour", func(row int) RowStamp {
			return RowStamp{Wall: wall + int64(row)*3_600_000_000_000/400, Logical: int32(row % 3)}
		}},
		{"extremes", func(row int) RowStamp {
			if row%2 == 0 {
				return RowStamp{Wall: 1<<63 - 1, Logical: 1<<31 - 1}
			}
			return RowStamp{Logical: 1}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			records := stampedCompactTestRecords(400, tc.stamp)
			_, view := openStampedCompactTestPage(t, records)
			if !view.HasStamps() {
				t.Fatal("stamped stripe reports no stamps")
			}
			for row := range records {
				got, ok := view.StampAt(row)
				if !ok || got != records[row].Stamp {
					t.Fatalf("row %d stamp=%+v ok=%v want=%+v", row, got, ok, records[row].Stamp)
				}
			}
			if _, ok := view.StampAt(len(records)); ok {
				t.Fatal("stamp past the last row")
			}
			rendered, err := view.RenderRecordsWithScratch(NewPrimaryLeafMutationScratch(CommonPrimaryLeafMaxExtentBytes))
			if err != nil {
				t.Fatal(err)
			}
			for row := range rendered {
				if rendered[row].Stamp != records[row].Stamp {
					t.Fatalf("rendered row %d stamp=%+v want=%+v", row, rendered[row].Stamp, records[row].Stamp)
				}
			}
			// A rebuild from rendered records reproduces the stripe exactly.
			again, _ := openStampedCompactTestPage(t, rendered)
			first, _ := openStampedCompactTestPage(t, records)
			if !bytes.Equal(again, first) {
				t.Fatal("rebuild from rendered records changed the stripe")
			}
		})
	}
}

// TestCompactPrimaryStripeStampSpaceCost pins the per-row cost of stamps: a
// leaf written by one entry pays only the 16-byte section header, and an
// unstamped leaf pays nothing.
func TestCompactPrimaryStripeStampSpaceCost(t *testing.T) {
	const rows = 400
	const wall = int64(1_766_300_000_000_000_000)
	plain := stampedCompactTestRecords(rows, func(int) RowStamp { return RowStamp{} })
	builder := NewUnifiedPrimaryLeafBuilder()
	unstamped, err := BuildCompactPrimaryStripePayload(plain, builder)
	if err != nil {
		t.Fatal(err)
	}
	unstampedBytes := len(unstamped)
	if unstamped[11]&compactPrimaryHasStamps != 0 {
		t.Fatal("unstamped stripe sets the stamp flag")
	}
	for _, tc := range []struct {
		name  string
		stamp func(row int) RowStamp
		want  int
	}{
		{"one entry", func(int) RowStamp { return RowStamp{Wall: wall} }, compactPrimaryStampHeader},
		// 400 distinct logical counters: 9 bits a row.
		{"one clock, many logical", func(row int) RowStamp { return RowStamp{Wall: wall, Logical: int32(row)} },
			compactPrimaryStampHeader + (rows*9+7)/8},
		// Rows a millisecond apart over 400 ms: 29 bits a row.
		{"milliseconds apart", func(row int) RowStamp { return RowStamp{Wall: wall + int64(row)*1_000_000} },
			compactPrimaryStampHeader + (rows*29+7)/8},
	} {
		stamped, err := BuildCompactPrimaryStripePayload(stampedCompactTestRecords(rows, tc.stamp), builder)
		if err != nil {
			t.Fatal(err)
		}
		if got := len(stamped) - unstampedBytes; got != tc.want {
			t.Fatalf("%s: stamp section costs %d bytes, want %d", tc.name, got, tc.want)
		}
		t.Logf("%s: %d stamp bytes for %d rows (%.2f bytes a row)", tc.name, tc.want, rows, float64(tc.want)/rows)
	}
}

func TestCompactPrimaryStripeRefusesMixedStamps(t *testing.T) {
	records := stampedCompactTestRecords(50, func(row int) RowStamp {
		if row == 17 {
			return RowStamp{}
		}
		return RowStamp{Wall: 10, Logical: int32(row)}
	})
	if _, err := BuildCompactPrimaryStripePayload(records, NewUnifiedPrimaryLeafBuilder()); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("mixed stamps: err=%v, want ErrInvalidWrite", err)
	}
	records[17].Stamp = RowStamp{Wall: -1}
	if _, err := BuildCompactPrimaryStripePayload(records, NewUnifiedPrimaryLeafBuilder()); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("negative stamp: err=%v, want ErrInvalidWrite", err)
	}
}

func TestCompactPrimaryStripeStampSectionCorruption(t *testing.T) {
	records := stampedCompactTestRecords(64, func(row int) RowStamp {
		return RowStamp{Wall: 1000 + int64(row), Logical: 1}
	})
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayload(records, builder)
	if err != nil {
		t.Fatal(err)
	}
	payload = bytes.Clone(payload)
	// 64 wall deltas of 6 bits and no logical deltas follow the header.
	section := len(payload) - compactPrimaryStampHeader - (64*6+7)/8
	open := func(payload []byte) error {
		_, err := decodeCompactStripe(payload, PageHeader{Generation: 1, PageSize: 64 << 10},
			unifiedTestStoreID(), 0, unifiedTestBounds(), true, false, false)
		return err
	}
	if err := open(payload); err != nil {
		t.Fatalf("intact stamped payload: %v", err)
	}
	for _, tc := range []struct {
		name   string
		damage func([]byte) []byte
	}{
		{"flag without section", func(p []byte) []byte {
			return bytes.Clone(p[:section])
		}},
		{"truncated deltas", func(p []byte) []byte { return bytes.Clone(p[:len(p)-1]) }},
		{"wall width too wide", func(p []byte) []byte {
			p = bytes.Clone(p)
			p[section+12] = 64
			return p
		}},
		{"reserved bytes", func(p []byte) []byte {
			p = bytes.Clone(p)
			p[section+14] = 1
			return p
		}},
		{"section without flag", func(p []byte) []byte {
			p = bytes.Clone(p)
			p[11] &^= compactPrimaryHasStamps
			return p
		}},
		{"unknown flag", func(p []byte) []byte {
			p = bytes.Clone(p)
			p[11] |= 1 << 2
			return p
		}},
	} {
		if err := open(tc.damage(payload)); !errors.Is(err, ErrCommonPrimaryLeafCorrupt) {
			t.Fatalf("%s: err=%v, want ErrCommonPrimaryLeafCorrupt", tc.name, err)
		}
	}
}

// TestStampedRecordsRefusedOutsideTheCompactStripe proves no other leaf class
// can silently drop a row's version, and that the compact patch lanes, which
// carry no stamps, decline a stamped stripe to the complete planner.
func TestStampedRecordsRefusedOutsideTheCompactStripe(t *testing.T) {
	records := stampedCompactTestRecords(8, func(row int) RowStamp { return RowStamp{Wall: 5, Logical: int32(row)} })
	for row := range records {
		records[row].Slot = uint8(row)
	}
	storeID := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: CommonPrimaryLeafWideBytes}
	if _, err := EncodeCommonPrimaryLeaf(
		make([]byte, CommonPrimaryLeafWideBytes), CommonPrimaryLeafWide, header, storeID, records, unifiedTestBounds(),
	); !errors.Is(err, ErrPrimaryLeafStampUnsupported) {
		t.Fatalf("common leaf: err=%v, want ErrPrimaryLeafStampUnsupported", err)
	}
	if _, err := EncodeCommonPrimaryUnifiedLeaf(
		make([]byte, CommonPrimaryLeafWideBytes), header, storeID, records, unifiedTestBounds(),
		NewUnifiedPrimaryLeafBuilder(),
	); !errors.Is(err, ErrPrimaryLeafStampUnsupported) {
		t.Fatalf("unified leaf: err=%v, want ErrPrimaryLeafStampUnsupported", err)
	}

	_, view := openStampedCompactTestPage(t, records)
	if _, ok, err := view.PatchCompactPrimaryStripeReplacements(
		make([]byte, CommonPrimaryLeafMaxExtentBytes), 2,
		[]CommonPrimaryUnifiedReplacement{{Key: records[3].Key, Value: records[3].Value.Inline, Slot: 3}},
		NewUnifiedPrimaryLeafBuilder(),
	); ok || err != nil {
		t.Fatalf("stamped stripe patch: ok=%v err=%v, want a decline", ok, err)
	}
	canonical, err := vibejson.AppendCanonicalize(nil, records[3].Value.Inline)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, resolved, err := view.PatchStableCanonicalReplacementScalarPatch(
		records[3].Key, 3, unifiedScalarCanonicalIndex(t, canonical), nil,
	); resolved || err != nil {
		t.Fatalf("stamped stripe scalar certificate: resolved=%v err=%v, want a decline", resolved, err)
	}
	if _, ok, err := view.ConservativeScalarReplacementBatchPayload(
		[]CommonPrimaryUnifiedReplacement{{Key: records[3].Key, Value: records[3].Value.Inline, Slot: 3}},
	); ok || err != nil {
		t.Fatalf("stamped stripe batch bound: ok=%v err=%v, want a decline", ok, err)
	}
}
