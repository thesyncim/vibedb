package pgwirecluster

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCWPTDirectVCC1ParityAndZeroAllocs(t *testing.T) {
	const n = 256
	countries := []string{"DE", "FR", "IT", "ES", "NL", "BE", "AT", "JP", "UK", "US"}
	currencies := []string{"EUR", "EUR", "EUR", "EUR", "EUR", "EUR", "EUR", "JPY", "GBP", "USD"}
	recs := make([]storeio.CommonPrimaryLeafRecord, n)
	for i := range n {
		created := int64(1700000000 + ((uint64(i) * 2654435761) & 0x3fffff))
		updated := created + int64((i%5)*15)
		if i%31 == 0 {
			updated = created + 123456
		}
		ci := i % len(countries)
		cur := currencies[ci]
		if i%41 == 0 {
			cur = "CHF"
		}
		recs[i] = storeio.CommonPrimaryLeafRecord{
			Key: fmt.Appendf(nil, "k%06d", i),
			Value: storeio.CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"created_at":%d,"updated_at":%d,"country":%q,"currency":%q}`,
				created, updated, countries[ci], cur)},
		}
	}
	builder := storeio.NewUnifiedPrimaryLeafBuilder()
	var storeID [16]byte
	storeID[0] = 0x43
	extent := 4096
	var page []byte
	for {
		var err error
		page, err = storeio.EncodeCompactPrimaryStripeWithVCC1(
			make([]byte, extent),
			storeio.CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent)},
			recs, builder,
		)
		if err == nil {
			break
		}
		extent <<= 1
		if extent > 1<<20 {
			t.Fatalf("EncodeCompactPrimaryStripeWithVCC1: %v", err)
		}
	}
	logicalID, _ := storeio.CommonPrimaryLeafLogicalID(0)
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           1 << 20,
		NextLogicalID:     storeio.PrimaryFirstDynamicLogicalID + 1000,
		AllocationQuantum: 4096,
	}
	view, err := storeio.OpenCompactPrimaryStripe(
		page, storeID, 0,
		storeio.PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: storeio.PagePrimaryLeaf},
		1, bounds,
	)
	if err != nil {
		t.Fatal(err)
	}
	f, err := storeio.NewUnifiedProjectionFilter([][]byte{
		[]byte("/created_at"), []byte("/updated_at"), []byte("/country"), []byte("/currency"),
	})
	if err != nil {
		t.Fatal(err)
	}
	var rw storeio.RawStreamWorkspace
	rows, streams, ok := rw.ExtractRawColumnStreams(&view, f)
	if !ok || rows != n {
		t.Fatalf("ExtractRawColumnStreams: ok=%v rows=%d", ok, rows)
	}
	wire, err := colwire.AppendPassthroughBatch(nil, n, streams)
	if err != nil {
		t.Fatal(err)
	}

	cols := []column{
		{name: "created_at", typ: typeInt8},
		{name: "updated_at", typ: typeInt8},
		{name: "country", typ: typeText},
		{name: "currency", typ: typeText},
	}

	for _, tc := range []struct {
		name    string
		formats []int16
	}{
		{"all_text", []int16{0}},
		{"all_binary", []int16{1}},
		{"mixed", []int16{1, 0, 1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cw CWPTDataRowWriter
			var dec colwire.PassthroughDecoder
			if _, err := dec.Decode(wire); err != nil {
				t.Fatal(err)
			}
			if err := cw.beginCWPT(&dec, directCols(cols), tc.formats); err != nil {
				t.Fatalf("beginCWPT: %v", err)
			}
			var out []byte
			largest := 64
			out, end, err := cw.appendPlannedRange(out, 0, n, 1<<24, &largest)
			if err != nil || end != n {
				t.Fatalf("appendPlannedRange: end=%d err=%v", end, err)
			}
			if len(out) == 0 {
				t.Fatalf("empty DataRow output")
			}

			allocs := testing.AllocsPerRun(50, func() {
				if _, err := dec.Decode(wire); err != nil {
					t.Fatal(err)
				}
				if err := cw.beginCWPT(&dec, directCols(cols), tc.formats); err != nil {
					t.Fatal(err)
				}
				largest = 64
				out, end, err = cw.appendPlannedRange(out[:0], 0, n, 1<<24, &largest)
				if err != nil || end != n {
					t.Fatalf("appendPlannedRange warm: end=%d err=%v", end, err)
				}
			})
			if allocs != 0 {
				t.Fatalf("CWPTDataRowWriter VCC1 %s warm allocs=%v, want 0", tc.name, allocs)
			}
		})
	}
}
