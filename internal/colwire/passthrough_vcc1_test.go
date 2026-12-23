package colwire

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func buildVCC1PassthroughStreams(t testing.TB, n int) ([]storeio.RawColumnStream, []storeio.CommonPrimaryLeafRecord) {
	t.Helper()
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
	storeID[0] = 0x42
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
		t.Fatalf("ExtractRawColumnStreams failed: ok=%v rows=%d", ok, rows)
	}
	if streams[1].Kind != storeio.RawStreamCrossDelta || streams[3].Kind != storeio.RawStreamCrossFD {
		t.Fatalf("expected CrossDelta & CrossFD streams, got %v & %v", streams[1].Kind, streams[3].Kind)
	}
	return append([]storeio.RawColumnStream(nil), streams...), recs
}

func TestPassthroughVCC1RoundTripParityAndZeroAllocs(t *testing.T) {
	const n = 256
	streams, recs := buildVCC1PassthroughStreams(t, n)

	wire, err := AppendPassthroughBatch(nil, n, streams)
	if err != nil {
		t.Fatalf("AppendPassthroughBatch: %v", err)
	}
	var dec PassthroughDecoder
	rest, err := dec.Decode(wire)
	if err != nil || len(rest) != 0 {
		t.Fatalf("Decode: err=%v rest=%d", err, len(rest))
	}
	var ws PassthroughBlockScratch
	var blocks []storeio.ColumnBlock
	blocks, err = dec.DecodeToBlocks(blocks, &ws)
	if err != nil {
		t.Fatalf("DecodeToBlocks: %v", err)
	}
	if len(blocks) != 4 || blocks[1].Kind != storeio.ColumnBlockInts || blocks[3].Kind != storeio.ColumnBlockDict {
		t.Fatalf("unexpected decoded blocks: len=%d k1=%v k3=%v", len(blocks), blocks[1].Kind, blocks[3].Kind)
	}
	for i := range n {
		var wantCreated, wantUpdated int64
		var wantCountry, wantCurrency string
		if _, err := fmt.Sscanf(string(recs[i].Value.Inline), `{"created_at":%d,"updated_at":%d,"country":%q,"currency":%q}`,
			&wantCreated, &wantUpdated, &wantCountry, &wantCurrency); err != nil {
			t.Fatal(err)
		}
		if blocks[0].Ints[i] != wantCreated || blocks[1].Ints[i] != wantUpdated {
			t.Fatalf("row %d ints got (%d,%d) want (%d,%d)", i, blocks[0].Ints[i], blocks[1].Ints[i], wantCreated, wantUpdated)
		}
		gotCur := string(blocks[3].Entries[blocks[3].Codes[i]])
		if gotCur != fmt.Sprintf("%q", wantCurrency) {
			t.Fatalf("row %d currency got %s want %q", i, gotCur, wantCurrency)
		}
	}

	// Strict fail-closed validation against tampered CrossDelta/CrossFD references.
	badSelf := append([]storeio.RawColumnStream(nil), streams...)
	badSelf[1].SubKind = 1
	badWire, err := AppendPassthroughBatch(nil, n, badSelf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dec.Decode(badWire); err == nil {
		t.Fatalf("expected Decode to reject self-referencing CrossDelta")
	}

	badOOB := append([]storeio.RawColumnStream(nil), streams...)
	badOOB[3].SubKind = 99
	badWire, err = AppendPassthroughBatch(nil, n, badOOB)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dec.Decode(badWire); err == nil {
		t.Fatalf("expected Decode to reject out-of-bounds CrossFD ref")
	}

	badKind := append([]storeio.RawColumnStream(nil), streams...)
	badKind[3].SubKind = 0 // CrossFD pointing at int column
	badWire, err = AppendPassthroughBatch(nil, n, badKind)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dec.Decode(badWire); err == nil {
		t.Fatalf("expected Decode to reject CrossFD pointing to non-dict column")
	}

	badCycle := append([]storeio.RawColumnStream(nil), streams...)
	badCycle[0] = badCycle[1]
	badCycle[0].SubKind = 1
	badCycle[1].SubKind = 0
	badWire, err = AppendPassthroughBatch(nil, n, badCycle)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dec.Decode(badWire); err == nil {
		t.Fatalf("expected Decode to reject cyclic CrossDelta references")
	}

	// Warm zero-alloc gate.
	allocs := testing.AllocsPerRun(50, func() {
		wire, err = AppendPassthroughBatch(wire[:0], n, streams)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		blocks, err = dec.DecodeToBlocks(blocks[:0], &ws)
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("VCC1 passthrough warm allocs=%v, want 0", allocs)
	}
}
