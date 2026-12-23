package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibejson"
)

func makeStructuralJSONRecords(n int, docFn func(int) []byte) []CommonPrimaryLeafRecord {
	recs := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		recs[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%08d", i),
			Value: CommonPrimaryLeafValue{Inline: docFn(i)},
		}
	}
	return recs
}

func structuralJSONCorpora(n int) map[string][]CommonPrimaryLeafRecord {
	rng := rand.New(rand.NewSource(42))
	hosts := []string{"api.example.com", "cdn.vibedb.io", "auth.internal.net", "metrics.prod.local"}
	endpoints := []string{"/v1/users/profile", "/v2/orders/checkout", "/assets/js/bundle.min.js", "/api/events/ingest", "/healthz/ready"}
	agents := []string{
		"Mozilla/5.0 (Macintosh; Intel Mac OS X 14_7) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
		"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/130.0.0.0 Safari/537.36",
		"curl/8.7.1 (darwin24.0) libcurl/8.7.1 OpenSSL/3.3.2 zlib/1.3.1",
	}
	return map[string][]CommonPrimaryLeafRecord{
		"timestamp_ms": makeStructuralJSONRecords(n, func(i int) []byte {
			sec := (i * 17) % 60
			min := ((i * 17) / 60) % 60
			hr := ((i * 17) / 3600) % 24
			day := 1 + ((i * 17) / 86400)
			ms := (i * 137) % 1000
			return fmt.Appendf(nil, `{"id":%d,"ts":"2026-01-%02dT%02d:%02d:%02d.%03dZ"}`, i, day, hr, min, sec, ms)
		}),
		"uuid": makeStructuralJSONRecords(n, func(i int) []byte {
			u := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x", rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
			return fmt.Appendf(nil, `{"id":%d,"uid":"%s"}`, i, u)
		}),
		"uuid_mixed_case": makeStructuralJSONRecords(n, func(i int) []byte {
			u := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x", rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
			if i&1 == 1 {
				u = fmt.Sprintf("%08X-%04X-4%03X-A%03X-%012X", rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
			}
			return fmt.Appendf(nil, `{"id":%d,"uid":"%s"}`, i, u)
		}),
		"ipv4": makeStructuralJSONRecords(n, func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"ip":"%d.%d.%d.%d"}`, i, 10+(i%200), (i*7)%256, (i*13)%256, (i*29)%256)
		}),
		"ipv6": makeStructuralJSONRecords(n, func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"ip":"%x:%x:%x:%x:%x:%x:%x:%x"}`,
				i, 0x2000+rng.Intn(0x1fff), 0x1000+rng.Intn(0xefff), 0x1000+rng.Intn(0xefff), 0x1000+rng.Intn(0xefff),
				0x1000+rng.Intn(0xefff), 0x1000+rng.Intn(0xefff), 0x1000+rng.Intn(0xefff), 0x1000+rng.Intn(0xefff))
		}),
		"urls": makeStructuralJSONRecords(n, func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"url":"https://%s%s?req=%08x&ts=%d"}`, i, hosts[i%len(hosts)], endpoints[rng.Intn(len(endpoints))], rng.Uint32(), 1700000000+i)
		}),
		"emails": makeStructuralJSONRecords(n, func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"email":"user.%06d@%s"}`, i, i, hosts[i%len(hosts)])
		}),
		"user_agents": makeStructuralJSONRecords(n, func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"ua":"%s rid=%08x"}`, i, agents[i%len(agents)], rng.Uint32())
		}),
		"escaped": makeStructuralJSONRecords(n, func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"msg":"line\n\"%s\"\\path\t%08x\u0041 end of message payload"}`, i, endpoints[i%len(endpoints)], rng.Uint32())
		}),
	}
}

func TestCompactPrimaryStructuralRoundTripAndFlags(t *testing.T) {
	corpora := structuralJSONCorpora(128)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()

	wantKind := map[string]StructuralKind{
		"timestamp_ms":    StructuralTimestamp,
		"uuid":            StructuralUUID,
		"uuid_mixed_case": StructuralUUID,
		"ipv4":            StructuralIP,
		"ipv6":            StructuralIP,
		"urls":            StructuralFSST,
		"user_agents":     StructuralFSST,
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
			if view.Len() != len(records) {
				t.Fatalf("rows=%d want=%d", view.Len(), len(records))
			}

			// Verify exact structural header flag and expected structural kind.
			hasFlag := view.payload[11]&compactPrimaryHasStructural != 0
			var foundKind StructuralKind
			foundStructural := false
			if entry, ok := view.shapeEntry(0); ok {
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
						foundStructural = true
						foundKind = col.Kind()
					}
					raw = raw[st.encoded:]
				}
			}
			if foundStructural != hasFlag {
				t.Fatalf("header flag mismatch: hasFlag=%v foundStructural=%v", hasFlag, foundStructural)
			}
			if want, check := wantKind[name]; check {
				if !foundStructural || foundKind != want {
					t.Fatalf("corpus %s: foundStructural=%v kind=%s, want %s", name, foundStructural, foundKind, want)
				}
			}

			// Verify exact canonical byte-for-byte round-trip + point lookup.
			var keyBuf, valBuf, wantBuf []byte
			for row, rec := range records {
				k, ok := view.AppendKey(keyBuf[:0], row)
				if !ok || !bytes.Equal(k, rec.Key) {
					t.Fatalf("row %d key mismatch", row)
				}
				v, ok := view.AppendValue(valBuf[:0], row)
				if !ok {
					t.Fatalf("row %d value decode failed", row)
				}
				wantBuf, err = vibejson.AppendCanonicalize(wantBuf[:0], rec.Value.Inline)
				if err != nil || !bytes.Equal(v, wantBuf) {
					t.Fatalf("row %d value mismatch:\ngot  %s\nwant %s", row, v, wantBuf)
				}
				found, ok := view.FindKey(rec.Key)
				if !ok || found != row {
					t.Fatalf("row %d FindKey=%d ok=%v", row, found, ok)
				}
			}

			// Fail-closed: clearing compactPrimaryHasStructural must be rejected.
			if hasFlag {
				corrupt := bytes.Clone(page)
				corrupt[PageHeaderSize+11] &^= compactPrimaryHasStructural
				if _, err := sealInitializedPage(corrupt); err != nil {
					t.Fatal(err)
				}
				if _, err := OpenCompactPrimaryStripe(
					corrupt, storeID, 0,
					PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
					1, bounds,
				); err == nil {
					t.Fatal("expected rejection when compactPrimaryHasStructural cleared")
				}
			}

			// MergeCompactPrimaryStripe must produce byte-identical output to fresh build.
			mergeBuilder := NewUnifiedPrimaryLeafBuilder()
			changes := []CompactPrimaryChange{
				{Key: records[10].Key, Remove: true},
				{Key: fmt.Appendf(nil, "k%08d", len(records)+5), Value: CommonPrimaryLeafValue{Inline: records[0].Value.Inline}},
			}
			header := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent)}
			mergedPage, mergedRows, err := MergeCompactPrimaryStripe(make([]byte, 64<<10), header, &view, changes, CompactPrimaryStripeMaxRows, mergeBuilder)
			if err != nil {
				t.Fatalf("merge: %v", err)
			}
			wantRecs := make([]CommonPrimaryLeafRecord, 0, len(records))
			for i, rec := range records {
				if i == 10 {
					continue
				}
				wantRecs = append(wantRecs, rec)
			}
			wantRecs = append(wantRecs, CommonPrimaryLeafRecord{Key: changes[1].Key, Value: changes[1].Value})
			if mergedRows != len(wantRecs) {
				t.Fatalf("merged rows=%d want=%d", mergedRows, len(wantRecs))
			}
			freshBuilder := NewUnifiedPrimaryLeafBuilder()
			wantPage, err := EncodeBestCompactPrimaryStripe(make([]byte, 64<<10), header, storeID, wantRecs, freshBuilder)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(mergedPage, wantPage) {
				t.Fatalf("merge not byte-identical: merged=%dB fresh=%dB", len(mergedPage), len(wantPage))
			}

			// Timestamp stream equality scan check.
			if name == "timestamp_ms" {
				entry, ok := view.shapeEntry(0)
				if !ok {
					t.Fatal("missing shape 0")
				}
				raw := entry.streamRaw
				var tsStream compactStreamView
				for range entry.template.holes {
					st, err := openCompactStream(raw)
					if err != nil {
						t.Fatal(err)
					}
					if st.kind == compactStreamStructural {
						tsStream = st
					}
					raw = raw[st.encoded:]
				}
				want := []byte(`"2026-01-01T00:00:00.000Z"`)
				matched, _, supported := tsStream.countSpellingEqual(want, nil)
				if !supported || matched != 1 {
					t.Fatalf("timestamp countSpellingEqual: matched=%d supported=%v, want 1/true", matched, supported)
				}
				miss, _, supported := tsStream.countSpellingEqual([]byte(`"2026-09-09T00:00:00.000Z"`), nil)
				if !supported || miss != 0 {
					t.Fatalf("timestamp miss: matched=%d supported=%v, want 0/true", miss, supported)
				}
			}

			// Native ColumnBlock projection must match canonical values.
			var projField string
			switch name {
			case "timestamp_ms":
				projField = "ts"
			case "uuid", "uuid_mixed_case":
				projField = "uid"
			case "ipv4", "ipv6":
				projField = "ip"
			case "urls":
				projField = "url"
			case "emails":
				projField = "email"
			case "user_agents":
				projField = "ua"
			case "escaped":
				projField = "msg"
			}
			filter, err := NewUnifiedProjectionFilter([][]byte{[]byte("/" + projField)})
			if err != nil {
				t.Fatal(err)
			}
			var ws ColumnBlockWorkspace
			if !ws.load(&view, filter.resolvers, 0, view.Len()) {
				t.Fatalf("ColumnBlockWorkspace.load(%s) failed", projField)
			}
			// Also verify compactProjectionValueLen matches decoded value length.
			entry, _ := view.shapeEntry(0)
			raw := entry.streamRaw
			for range entry.template.holes {
				st, err := openCompactStream(raw)
				if err != nil {
					t.Fatal(err)
				}
				if st.kind == compactStreamStructural {
					var vb []byte
					for row := 0; row < st.count; row++ {
						vb, ok := st.appendValue(vb[:0], row)
						if !ok {
							t.Fatalf("appendValue row %d failed", row)
						}
						cur, peak, ok := compactProjectionValueLen(st, row)
						if !ok || cur != len(vb) || peak != len(vb) {
							t.Fatalf("row %d length bounds=%d/%d ok=%v, want %d", row, cur, peak, ok, len(vb))
						}
					}
				}
				raw = raw[st.encoded:]
			}
		})
	}
}

func TestCompactPrimaryStructuralUnionAndKeyReject(t *testing.T) {
	rng := rand.New(rand.NewSource(77))
	records := makeStructuralJSONRecords(128, func(i int) []byte {
		uid := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x", rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
		var b bytes.Buffer
		fmt.Fprintf(&b, `{"id":%d,"uid":"%s","ip":"10.1.%d.%d"`, i, uid, (i/256)%256, i%256)
		for k := range 8 {
			if rng.Intn(2) == 0 {
				fmt.Fprintf(&b, `,"opt%d":%d`, k, rng.Intn(100))
			}
		}
		b.WriteByte('}')
		return b.Bytes()
	})
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayload(records, builder)
	if err != nil {
		t.Fatal(err)
	}
	if payload[11]&compactPrimaryHasUnion == 0 {
		t.Fatal("expected union template")
	}
	if payload[11]&compactPrimaryHasStructural == 0 {
		t.Fatal("expected compactPrimaryHasStructural on union template")
	}
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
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
		1, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatal(err)
	}
	var valBuf, wantBuf []byte
	for row, rec := range records {
		v, ok := view.AppendValue(valBuf[:0], row)
		if !ok {
			t.Fatalf("union row %d decode failed", row)
		}
		wantBuf, err = vibejson.AppendCanonicalize(wantBuf[:0], rec.Value.Inline)
		if err != nil || !bytes.Equal(v, wantBuf) {
			t.Fatalf("union row %d mismatch:\ngot  %s\nwant %s", row, v, wantBuf)
		}
	}

	// Clearing compactPrimaryHasStructural on a union stripe must fail closed.
	corrupt := bytes.Clone(page)
	corrupt[PageHeaderSize+11] &^= compactPrimaryHasStructural
	if _, err := sealInitializedPage(corrupt); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenCompactPrimaryStripe(
		corrupt, storeID, 0,
		PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, unifiedTestBounds(),
	); err == nil {
		t.Fatal("expected rejection when union compactPrimaryHasStructural cleared")
	}

	// Keys must never use compactStreamStructural.
	keys := make([][]byte, 16)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, `"2026-01-01T00:00:%02d.000Z"`, i)
	}
	var sc compactStreamScratch
	enc := sc.encodeKeys(keys)
	if enc.kind == compactStreamStructural {
		t.Fatal("encodeKeys must never choose compactStreamStructural")
	}
	// Crafted key stream with compactStreamStructural must fail closed.
	var colBuf []byte
	var stScratch StructuralScratch
	colBuf, _ = encodeStructuralBestInto(colBuf, [][]byte{[]byte("2026-01-01T00:00:00.000Z"), []byte("2026-01-01T00:00:01.000Z")}, 1024, &stScratch)
	var fakeKey []byte
	fakeKey, err = (compactStreamEncoding{kind: compactStreamStructural, count: 2, data: colBuf}).appendBinary(fakeKey)
	if err != nil {
		t.Fatal(err)
	}
	var crafted [compactPrimaryHeaderBytes]byte
	copy(crafted[:], compactPrimaryMagic)
	binary.LittleEndian.PutUint32(crafted[4:], 2)
	binary.LittleEndian.PutUint16(crafted[8:], 1)
	crafted[11] = compactPrimaryHasStructural
	binary.LittleEndian.PutUint32(crafted[12:], uint32(len(fakeKey)))
	craftedPayload := append(crafted[:], fakeKey...)
	if _, err := decodeCompactStripe(craftedPayload, PageHeader{}, storeID, 0, unifiedTestBounds(), true, false, false); err == nil {
		t.Fatal("expected decodeCompactStripe to reject compactStreamStructural key stream")
	}
}

func TestCompactPrimaryStructuralZeroAllocs(t *testing.T) {
	corpora := structuralJSONCorpora(128)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()

	for _, name := range []string{"timestamp_ms", "uuid", "ipv4", "urls", "user_agents"} {
		t.Run(name, func(t *testing.T) {
			records := corpora[name]
			builder := NewUnifiedPrimaryLeafBuilder()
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
			ref := PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf}
			view, err := OpenCompactPrimaryStripe(page, storeID, 0, ref, 1, bounds)
			if err != nil {
				t.Fatal(err)
			}

			// Encode warm: 0 allocs.
			encRun := func() {
				if _, err := BuildCompactPrimaryStripePayload(records, builder); err != nil {
					t.Fatal(err)
				}
			}
			for range 4 {
				encRun()
			}
			if allocs := testing.AllocsPerRun(20, encRun); allocs != 0 {
				t.Fatalf("encode %s: %.1f allocs/run, want 0", name, allocs)
			}

			// Open + full scan decode warm: 0 allocs.
			var valBuf []byte
			decRun := func() {
				v, err := OpenCompactPrimaryStripe(page, storeID, 0, ref, 1, bounds)
				if err != nil {
					t.Fatal(err)
				}
				for row := range v.Len() {
					var ok bool
					if valBuf, ok = v.AppendValue(valBuf[:0], row); !ok {
						t.Fatal("decode failed")
					}
				}
			}
			for range 4 {
				decRun()
			}
			if allocs := testing.AllocsPerRun(20, decRun); allocs != 0 {
				t.Fatalf("decode %s: %.1f allocs/run, want 0", name, allocs)
			}

			// Point read warm: 0 allocs.
			ptKey := records[64].Key
			ptRun := func() {
				row, ok := view.FindKey(ptKey)
				if !ok {
					t.Fatal("FindKey miss")
				}
				if valBuf, ok = view.AppendValue(valBuf[:0], row); !ok {
					t.Fatal("AppendValue failed")
				}
			}
			for range 4 {
				ptRun()
			}
			if allocs := testing.AllocsPerRun(20, ptRun); allocs != 0 {
				t.Fatalf("point %s: %.1f allocs/run, want 0", name, allocs)
			}
		})
	}
}

func BenchmarkCompactPrimaryStructuralMatrix(b *testing.B) {
	const n = 128
	jsonCorpora := structuralJSONCorpora(n)
	sets := []struct {
		name    string
		records []CommonPrimaryLeafRecord
	}{
		{"small_uniform", unionCorpusSmallUniform(n)},
		{"benchcorpus", unionCorpusBench(n)},
		{"api_uniform", unionCorpusAPIUniform(n)},
		{"wide_uniform", unionCorpusWideUniform(n)},
		{"opt24", unionCorpusOpt24(n)},
		{"data_keys", unionCorpusDataKeys(n)},
		{"mixed_api", unionCorpusMixedAPI(n)},
		{"timestamp_ms", jsonCorpora["timestamp_ms"]},
		{"uuid", jsonCorpora["uuid"]},
		{"ipv4", jsonCorpora["ipv4"]},
		{"urls", jsonCorpora["urls"]},
		{"emails", jsonCorpora["emails"]},
		{"user_agents", jsonCorpora["user_agents"]},
	}
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()

	for _, sc := range sets {
		records := sc.records
		rawBytes := 0
		var flateRows [][]byte
		for _, r := range records {
			canon, err := canonicalizeBenchJSON(r.Value.Inline)
			if err != nil {
				b.Fatal(err)
			}
			rawBytes += len(canon)
			flateRows = append(flateRows, canon)
		}
		flateB := float64(structuralFlateSize(flateRows)) / float64(n)
		builder := NewUnifiedPrimaryLeafBuilder()
		payload, err := BuildCompactPrimaryStripePayload(records, builder)
		if err != nil {
			b.Fatal(err)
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
			b.Fatal(err)
		}
		ref := PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf}
		payloadB := float64(len(payload)) / float64(n)
		rawB := float64(rawBytes) / float64(n)
		hasSt := payload[11]&compactPrimaryHasStructural != 0

		b.Run(sc.name+"/enc", func(b *testing.B) {
			for range 4 {
				_, _ = BuildCompactPrimaryStripePayload(records, builder)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := BuildCompactPrimaryStripePayload(records, builder); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(rawB, "raw-B/row")
			b.ReportMetric(flateB, "flate-B/row")
			b.ReportMetric(payloadB, "B/row")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
			if hasSt {
				b.ReportMetric(1, "structural")
			}
		})
		b.Run(sc.name+"/dec", func(b *testing.B) {
			var valBuf []byte
			for range 4 {
				v, _ := OpenCompactPrimaryStripe(page, storeID, 0, ref, 1, bounds)
				for row := range v.Len() {
					valBuf, _ = v.AppendValue(valBuf[:0], row)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				v, err := OpenCompactPrimaryStripe(page, storeID, 0, ref, 1, bounds)
				if err != nil {
					b.Fatal(err)
				}
				for row := range v.Len() {
					var ok bool
					if valBuf, ok = v.AppendValue(valBuf[:0], row); !ok {
						b.Fatal("decode failed")
					}
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		})
	}
}

func TestCompactPrimaryStructuralABReport(t *testing.T) {
	const n = 128
	jsonCorpora := structuralJSONCorpora(n)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	for _, name := range []string{"timestamp_ms", "uuid", "ipv4", "ipv6", "urls", "emails", "user_agents"} {
		records := jsonCorpora[name]
		rawBytes := 0
		var flateRows [][]byte
		for _, r := range records {
			canon, err := canonicalizeBenchJSON(r.Value.Inline)
			if err != nil {
				t.Fatal(err)
			}
			rawBytes += len(canon)
			flateRows = append(flateRows, canon)
		}
		flateB := float64(structuralFlateSize(flateRows)) / float64(n)
		bOff := NewUnifiedPrimaryLeafBuilder()
		bOff.compact.stream.noStructural = true
		pOff, err := BuildCompactPrimaryStripePayload(records, bOff)
		if err != nil {
			t.Fatal(err)
		}
		bOn := NewUnifiedPrimaryLeafBuilder()
		pOn, err := BuildCompactPrimaryStripePayload(records, bOn)
		if err != nil {
			t.Fatal(err)
		}
		if len(pOn) >= len(pOff) {
			t.Fatalf("%s: structural payload %dB >= baseline %dB", name, len(pOn), len(pOff))
		}
		// Confirm the encoded page opens cleanly.
		extent := int(physicalPageQuantum)
		for extent < PageHeaderSize+len(pOn)+PageTrailerSize {
			extent <<= 1
		}
		page := make([]byte, extent)
		if _, err := EncodeCompactPrimaryStripe(
			page,
			CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent)},
			records, bOn,
		); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenCompactPrimaryStripe(
			page, storeID, 0,
			PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
			1, bounds,
		); err != nil {
			t.Fatal(err)
		}
		offB := float64(len(pOff)) / float64(n)
		onB := float64(len(pOn)) / float64(n)
		t.Logf("%-12s raw=%5.2f  flate=%5.2f  main=%5.2f  now=%5.2f (%+.1f%%, %.2fx smaller)",
			name, float64(rawBytes)/float64(n), flateB, offB, onB, (onB-offB)/offB*100, offB/onB)
	}
}
