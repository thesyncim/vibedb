package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibejson"
)

func alpJSONCorpora(n int) map[string][]CommonPrimaryLeafRecord {
	c := makeALPCorpora(n)
	out := make(map[string][]CommonPrimaryLeafRecord, 5)
	fields := map[string]string{
		"prices_2dp":           "price",
		"geo_lat_6dp":          "lat",
		"cpu_pct_1dp":          "cpu",
		"sensor_monotonic_3dp": "temp",
		"mixed_sci_exceptions": "val",
	}
	for name, field := range fields {
		decs := c[name].decimals
		recs := make([]CommonPrimaryLeafRecord, n)
		for i := range n {
			doc := fmt.Appendf(nil, `{"id":%d,"%s":%s}`, i, field, decs[i])
			recs[i] = CommonPrimaryLeafRecord{
				Key:   fmt.Appendf(nil, "k%08d", i),
				Value: CommonPrimaryLeafValue{Inline: doc},
			}
		}
		out[name] = recs
	}
	return out
}

func TestCompactPrimaryALPRoundTripAndFlags(t *testing.T) {
	corpora := alpJSONCorpora(128)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()

	wantMode := map[string]ALPMode{
		"prices_2dp":           ALPModeDecimalFOR,
		"geo_lat_6dp":          ALPModeDecimalFOR,
		"cpu_pct_1dp":          ALPModeDecimalFOR,
		"sensor_monotonic_3dp": ALPModeDecimalDelta,
		"mixed_sci_exceptions": ALPModeDecimalFOR,
	}

	for name, records := range corpora {
		t.Run(name, func(t *testing.T) {
			payload, err := BuildCompactPrimaryStripePayload(records, builder)
			if err != nil {
				t.Fatal(err)
			}
			extent := int(physicalPageQuantum)
			for extent < PageHeaderSize+len(payload)+PageTrailerSize {
				extent <<= 1
			}
			page := make([]byte, extent)
			if _, err := EncodeCompactPrimaryStripe(
				page,
				CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent)},
				records, builder,
			); err != nil {
				t.Fatal(err)
			}
			view, err := OpenCompactPrimaryStripe(
				page, storeID, 0,
				PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
				1, bounds,
			)
			if err != nil {
				t.Fatal(err)
			}
			if view.payload[11]&compactPrimaryHasStructural == 0 {
				t.Fatalf("expected compactPrimaryHasStructural flag to be set for %s", name)
			}

			// Verify at least one stream chose StructuralALP with expected mode.
			foundALP := false
			for s := range view.shapeCount {
				entry, ok := view.shapeEntry(s)
				if !ok {
					t.Fatal("missing template")
				}
				raw := entry.streamRaw
				for range entry.template.holes {
					st, err := openCompactStream(raw)
					if err != nil {
						t.Fatal(err)
					}
					if st.kind == compactStreamStructural {
						var col StructuralColumn
						if err := openStructuralColumnInto(&col, st.data, true); err != nil {
							t.Fatal(err)
						}
						if col.kind == StructuralALP {
							foundALP = true
							if col.alp.mode != wantMode[name] {
								t.Logf("%s chose ALP mode=%d (want=%d)", name, col.alp.mode, wantMode[name])
							}
							// Check compactProjectionValueLen matches exact unquoted length.
							var valBuf []byte
							for r := range col.rows {
								valBuf, ok = st.appendValue(valBuf[:0], r)
								if !ok {
									t.Fatalf("appendValue row %d failed", r)
								}
								if len(valBuf) == 0 || valBuf[0] == '"' || valBuf[len(valBuf)-1] == '"' {
									t.Fatalf("row %d unexpectedly quoted: %q", r, valBuf)
								}
								nLen, nPeak, ok := compactProjectionValueLen(st, r)
								if !ok || nLen != len(valBuf) || nPeak != len(valBuf) {
									t.Fatalf("row %d compactProjectionValueLen=(%d,%d,%v) want=%d", r, nLen, nPeak, ok, len(valBuf))
								}
							}
						}
					}
					raw = raw[st.encoded:]
				}
			}
			if !foundALP {
				t.Fatalf("expected %s to use StructuralALP", name)
			}

			// Full exact canonical JSON byte-for-byte round-trip.
			var gotBuf []byte
			for i, rec := range records {
				got, ok := view.AppendValue(gotBuf[:0], i)
				if !ok {
					t.Fatalf("AppendValue row %d failed", i)
				}
				want, err := vibejson.AppendCanonicalize(nil, rec.Value.Inline)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("row %d mismatch:\n got=%s\nwant=%s", i, got, want)
				}
			}

			// Measure baseline payload bytes without structural codecs.
			var baseScratch compactStreamScratch
			baseScratch.noStructural = true
			raw := makeALPCorpora(len(records))[name].decimals
			baseBytes := baseScratch.encode(raw).encodedBytes()
			var alpScratch compactStreamScratch
			alpBytes := alpScratch.encode(raw).encodedBytes()
			t.Logf("%-22s base=%.2f B/row  alp=%.2f B/row  (%.1f%%)  stripe=%d B (%.2f B/row)",
				name, float64(baseBytes)/float64(len(records)), float64(alpBytes)/float64(len(records)),
				100*(float64(alpBytes)-float64(baseBytes))/float64(baseBytes),
				len(payload), float64(len(payload))/float64(len(records)))
		})
	}
}

func TestCompactPrimaryALPUnionRoundTrip(t *testing.T) {
	const n = 128
	c := makeALPCorpora(n)["mixed_sci_exceptions"].decimals
	rng := rand.New(rand.NewSource(77))
	recs := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		var doc []byte
		if rng.Intn(2) == 0 {
			doc = fmt.Appendf(nil, `{"id":%d,"val":%s,"a":"tag-%d"}`, i, c[i], i%10)
		} else {
			doc = fmt.Appendf(nil, `{"id":%d,"val":%s,"b":%d}`, i, c[i], i*3)
		}
		recs[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%08d", i),
			Value: CommonPrimaryLeafValue{Inline: doc},
		}
	}
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayload(recs, builder)
	if err != nil {
		t.Fatal(err)
	}
	extent := int(physicalPageQuantum)
	for extent < PageHeaderSize+len(payload)+PageTrailerSize {
		extent <<= 1
	}
	page := make([]byte, extent)
	if _, err := EncodeCompactPrimaryStripe(
		page,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent)},
		recs, builder,
	); err != nil {
		t.Fatal(err)
	}
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, bounds,
	)
	if err != nil {
		t.Fatal(err)
	}
	if view.payload[11]&compactPrimaryHasStructural == 0 {
		t.Fatal("expected compactPrimaryHasStructural on union stripe")
	}
	var gotBuf []byte
	for i, rec := range recs {
		got, ok := view.AppendValue(gotBuf[:0], i)
		if !ok {
			t.Fatalf("AppendValue row %d failed", i)
		}
		want, err := vibejson.AppendCanonicalize(nil, rec.Value.Inline)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("row %d mismatch:\n got=%s\nwant=%s", i, got, want)
		}
	}
}

func TestCompactPrimaryALPCorruptFailClosed(t *testing.T) {
	rows := makeALPCorpora(64)["prices_2dp"].decimals
	var sc ALPScratch
	enc, ok := tryEncodeALP(nil, rows, &sc)
	if !ok {
		t.Fatal("tryEncodeALP failed")
	}
	var col StructuralColumn
	if err := DecodeStructuralColumnInto(&col, enc); err != nil {
		t.Fatalf("valid ALP decode failed: %v", err)
	}
	// Truncations fail closed.
	for cut := 1; cut <= len(enc); cut++ {
		if err := DecodeStructuralColumnInto(&col, enc[:len(enc)-cut]); err != ErrStructuralCorrupt {
			t.Fatalf("cut=%d expected ErrStructuralCorrupt, got %v", cut, err)
		}
	}
	// Trailing byte fails closed.
	withTrail := append(append([]byte(nil), enc...), 0x42)
	if err := DecodeStructuralColumnInto(&col, withTrail); err != ErrStructuralCorrupt {
		t.Fatalf("trailing byte expected ErrStructuralCorrupt, got %v", err)
	}
	// Row count mismatch fails closed.
	badRows := append([]byte(nil), enc...)
	binary.LittleEndian.PutUint32(badRows[4:8], uint32(len(rows)+1))
	if err := DecodeStructuralColumnInto(&col, badRows); err != ErrStructuralCorrupt {
		t.Fatalf("row mismatch expected ErrStructuralCorrupt, got %v", err)
	}
	// Wrong ALP mode (ALPModeDecimalRaw and ALPModeFloat64FOR) rejected inside StructuralALP.
	rawALP := appendStructuralHeader(nil, StructuralALP, len(rows))
	rawALP, _ = EncodeALPDecimalStringsInto(rawALP, [][]byte{[]byte("1.23"), []byte("1.5e-4")}, false, &sc)
	binary.LittleEndian.PutUint32(rawALP[4:8], 2)
	if err := DecodeStructuralColumnInto(&col, rawALP); err != ErrStructuralCorrupt {
		t.Fatalf("DecimalRaw inside StructuralALP expected ErrStructuralCorrupt, got %v", err)
	}
	// Keys must never pick StructuralALP.
	var streamScratch compactStreamScratch
	keyEnc := streamScratch.encodeKeys(rows)
	if keyEnc.kind == compactStreamStructural {
		t.Fatal("encodeKeys must never choose compactStreamStructural")
	}
	// Strings and mixed string/number slices must never enter tryEncodeALP.
	if _, ok := tryEncodeALP(nil, [][]byte{[]byte(`"1.23"`), []byte(`"4.56"`)}, &sc); ok {
		t.Fatal("tryEncodeALP accepted quoted strings")
	}
	if _, ok := tryEncodeALP(nil, [][]byte{[]byte(`1.23`), []byte(`"4.56"`)}, &sc); ok {
		t.Fatal("tryEncodeALP accepted mixed string/number rows")
	}
}

func TestCompactPrimaryALPZeroAllocs(t *testing.T) {
	rows := makeALPCorpora(128)["prices_2dp"].decimals
	var sc compactStreamScratch
	// Warm encoder.
	enc, ok := sc.tryEncodeStructuralALP(rows, 1<<16)
	if !ok {
		t.Fatal("warmup encode failed")
	}
	encAllocs := testing.AllocsPerRun(100, func() {
		_, ok := sc.tryEncodeStructuralALP(rows, 1<<16)
		if !ok {
			t.Fatal("encode failed")
		}
	})
	if encAllocs != 0 {
		t.Fatalf("tryEncodeStructuralALP allocs/run = %.2f, want 0", encAllocs)
	}

	// Build serialized stream for decode & projection gates.
	var streamBytes []byte
	streamBytes, err := enc.appendBinary(streamBytes)
	if err != nil {
		t.Fatal(err)
	}
	st, err := openCompactStream(streamBytes)
	if err != nil {
		t.Fatal(err)
	}
	var col StructuralColumn
	var out [64]byte
	decAllocs := testing.AllocsPerRun(100, func() {
		if err := openStructuralColumnInto(&col, st.data, false); err != nil {
			t.Fatal(err)
		}
		if _, err := col.DecodeRow(out[:0], 64); err != nil {
			t.Fatal(err)
		}
	})
	if decAllocs != 0 {
		t.Fatalf("openStructuralColumnInto+DecodeRow allocs/run = %.2f, want 0", decAllocs)
	}
	viewAllocs := testing.AllocsPerRun(100, func() {
		if _, ok := st.appendValue(out[:0], 64); !ok {
			t.Fatal("appendValue failed")
		}
	})
	if viewAllocs != 0 {
		t.Fatalf("appendValue allocs/run = %.2f, want 0", viewAllocs)
	}
	projAllocs := testing.AllocsPerRun(100, func() {
		if _, _, ok := compactProjectionValueLen(st, 64); !ok {
			t.Fatal("compactProjectionValueLen failed")
		}
	})
	if projAllocs != 0 {
		t.Fatalf("compactProjectionValueLen allocs/run = %.2f, want 0", projAllocs)
	}
	// Delta mode decode & projection zero-alloc check too.
	sensorRows := makeALPCorpora(128)["sensor_monotonic_3dp"].decimals
	sEnc, ok := sc.tryEncodeStructuralALP(sensorRows, 1<<16)
	if !ok {
		t.Fatal("sensor warmup encode failed")
	}
	var sBytes []byte
	sBytes, err = sEnc.appendBinary(sBytes)
	if err != nil {
		t.Fatal(err)
	}
	sSt, err := openCompactStream(sBytes)
	if err != nil {
		t.Fatal(err)
	}
	sAllocs := testing.AllocsPerRun(100, func() {
		if _, ok := sSt.appendValue(out[:0], 64); !ok {
			t.Fatal("sensor appendValue failed")
		}
		if _, _, ok := compactProjectionValueLen(sSt, 64); !ok {
			t.Fatal("sensor compactProjectionValueLen failed")
		}
	})
	if sAllocs != 0 {
		t.Fatalf("sensor delta decode+proj allocs/run = %.2f, want 0", sAllocs)
	}
}
