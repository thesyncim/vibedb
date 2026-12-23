package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibejson"
)

func tableDictCorpora(n, seed int) map[string][]CommonPrimaryLeafRecord {
	rng := rand.New(rand.NewSource(int64(seed)))
	hosts := []string{"api.example.com", "cdn.vibedb.io", "auth.internal.net", "metrics.prod.local"}
	endpoints := []string{"/v1/users/profile", "/v2/orders/checkout", "/assets/js/bundle.min.js", "/api/events/ingest", "/healthz/ready"}
	agents := []string{
		"Mozilla/5.0 (Macintosh; Intel Mac OS X 14_7) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
		"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/130.0.0.0 Safari/537.36",
		"curl/8.7.1 (darwin24.0) libcurl/8.7.1 OpenSSL/3.3.2 zlib/1.3.1",
	}
	baseID := seed * 10000
	makeRecs := func(fn func(int) []byte) []CommonPrimaryLeafRecord {
		recs := make([]CommonPrimaryLeafRecord, n)
		for i := range n {
			recs[i] = CommonPrimaryLeafRecord{
				Key:   fmt.Appendf(nil, "k%08d", baseID+i),
				Value: CommonPrimaryLeafValue{Inline: fn(i)},
			}
		}
		return recs
	}
	return map[string][]CommonPrimaryLeafRecord{
		"urls": makeRecs(func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"url":"https://%s%s?req=%08x&ts=%d"}`, baseID+i, hosts[i%len(hosts)], endpoints[rng.Intn(len(endpoints))], rng.Uint32(), 1700000000+baseID+i)
		}),
		"emails": makeRecs(func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"email":"user.%06d@%s"}`, baseID+i, baseID+i, hosts[i%len(hosts)])
		}),
		"user_agents": makeRecs(func(i int) []byte {
			return fmt.Appendf(nil, `{"id":%d,"ua":"%s rid=%08x"}`, baseID+i, agents[i%len(agents)], rng.Uint32())
		}),
		"api_uniform": makeRecs(func(i int) []byte {
			id := baseID + i
			return fmt.Appendf(nil,
				`{"account_id":%d,"amount":%d,"city":"city-%02d","country":"US","created_at":"2026-01-01T00:00:00Z","currency":"USD","description":"payment transaction for order number %08d processed cleanly","device":"ios-app-v4","email":"user%06d@example.com","env":"prod","fee":%d,"id":%d,"ip":"10.0.%d.%d","merchant":"merchant-%03d","method":"card","note":"automated billing cycle settlement record","order_id":"ord-%08d","region":"us-east-1","retries":%d,"settled":true,"source":"api","status":"ok","tenant":"acme-corp","tier":"pro","trace_id":"tr-%012d","user_agent":"Mozilla/5.0 (compatible)","version":2}`,
				id%100, 1000+id*17, id%20, id, id%500, id%15, id, (id/256)%256, id%256, id%50, id, id%3, id)
		}),
		"opt24": makeRecs(func(i int) []byte {
			r := rand.New(rand.NewSource(int64(42 + baseID + i)))
			var b bytes.Buffer
			fmt.Fprintf(&b, `{"id":%d`, baseID+i)
			for k := range 24 {
				if r.Intn(2) == 0 {
					fmt.Fprintf(&b, `,"k%02d":"v%05d"`, k, r.Intn(100000))
				}
			}
			b.WriteByte('}')
			return b.Bytes()
		}),
		"mixed_api": makeRecs(func(i int) []byte {
			r := rand.New(rand.NewSource(int64(123 + baseID + i)))
			var b bytes.Buffer
			fmt.Fprintf(&b, `{"id":%d`, baseID+i)
			if r.Intn(2) == 0 {
				fmt.Fprintf(&b, `,"a":"val-%d"`, r.Intn(20))
			}
			if r.Intn(3) != 0 {
				fmt.Fprintf(&b, `,"b":%d`, r.Intn(1000))
			}
			if r.Intn(2) == 0 {
				fmt.Fprintf(&b, `,"c":%t`, r.Intn(2) == 0)
			}
			b.WriteByte('}')
			return b.Bytes()
		}),
	}
}

// buildTableDictFromStripe encodes a training leaf once without a dictionary
// and registers every shape template (standard inline template OR union shared
// keyBlock+always header) and every inline FSST symbol table into a TableDict.
func buildTableDictFromStripe(t testing.TB, records []CommonPrimaryLeafRecord) *TableDict {
	t.Helper()
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayload(records, builder)
	if err != nil {
		t.Fatal(err)
	}
	extent := compactPrimaryStripeExtentClass(PageHeaderSize + len(payload) + PageTrailerSize)
	page := make([]byte, extent)
	if _, err := EncodeBestCompactPrimaryStripe(
		page,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent)},
		storeID, records, builder,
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
	var db TableDictBuilder
	var sc TableDictScratch
	db.Reset(1)
	for s := range view.shapeCount {
		if view.isUnionShape(s) {
			u, ok := view.unionShapeEntry(s)
			if !ok {
				t.Fatal("missing union entry")
			}
			// Register union shared header: keyLen(4) + keyBlock + always.
			var hdr []byte
			hdr = binary.LittleEndian.AppendUint32(hdr, uint32(len(u.keyData)))
			hdr = append(hdr, u.keyData...)
			hdr = append(hdr, u.always...)
			if _, err := db.AddTemplate(hdr); err != nil {
				t.Fatal(err)
			}
			raw := u.streamRaw
			for range u.cols {
				st, err := openCompactStream(raw)
				if err != nil {
					t.Fatal(err)
				}
				if st.kind == compactStreamStructural {
					var col StructuralColumn
					if err := openStructuralColumnInto(&col, st.data, true); err == nil && col.kind == StructuralFSST {
						rows, _ := decodeAllRowsForTrain(t, &col)
						if _, err := db.TrainAndAddFSST(rows, &sc); err != nil {
							t.Fatal(err)
						}
					}
				}
				raw = raw[st.encoded:]
			}
			continue
		}
		entry, ok := view.shapeEntry(s)
		if !ok {
			t.Fatal("missing shape entry")
		}
		if _, err := db.AddTemplate(entry.template.raw); err != nil {
			t.Fatal(err)
		}
		raw := entry.streamRaw
		for range entry.template.holes {
			st, err := openCompactStream(raw)
			if err != nil {
				t.Fatal(err)
			}
			if st.kind == compactStreamStructural {
				var col StructuralColumn
				if err := openStructuralColumnInto(&col, st.data, true); err == nil && col.kind == StructuralFSST {
					rows, _ := decodeAllRowsForTrain(t, &col)
					if _, err := db.TrainAndAddFSST(rows, &sc); err != nil {
						t.Fatal(err)
					}
				}
			}
			raw = raw[st.encoded:]
		}
	}
	return db.Build()
}

func decodeAllRowsForTrain(t testing.TB, col *StructuralColumn) ([][]byte, []byte) {
	t.Helper()
	var buf []byte
	out := make([][]byte, col.rows)
	var err error
	buf, out, err = col.DecodeAll(buf, out)
	if err != nil {
		t.Fatal(err)
	}
	return out, buf
}

func TestCompactPrimaryTableDictRoundTripAndFlags(t *testing.T) {
	const n = 128
	train := tableDictCorpora(n, 1)
	test := tableDictCorpora(n, 2)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()

	projPaths := map[string]string{
		"urls":        "/url",
		"emails":      "/email",
		"user_agents": "/ua",
		"api_uniform": "/description",
		"opt24":       "/id",
		"mixed_api":   "/id",
	}

	for _, name := range []string{"urls", "emails", "user_agents", "api_uniform", "opt24", "mixed_api"} {
		t.Run(name, func(t *testing.T) {
			dict := buildTableDictFromStripe(t, train[name])
			recs := test[name]

			// Baseline without dict must never set compactPrimaryHasTableDict.
			basePayload, err := BuildCompactPrimaryStripePayload(recs, builder)
			if err != nil {
				t.Fatal(err)
			}
			if basePayload[11]&compactPrimaryHasTableDict != 0 {
				t.Fatal("baseline unexpectedly set compactPrimaryHasTableDict")
			}

			// Encode fresh leaf with TableDict.
			dictPayload, err := BuildCompactPrimaryStripePayloadWithDict(recs, builder, dict)
			if err != nil {
				t.Fatal(err)
			}
			if dictPayload[11]&compactPrimaryHasTableDict == 0 {
				t.Fatalf("expected compactPrimaryHasTableDict on %s", name)
			}
			if len(dictPayload) >= len(basePayload) {
				t.Fatalf("%s: dict payload=%d >= base=%d", name, len(dictPayload), len(basePayload))
			}

			extent := compactPrimaryStripeExtentClass(PageHeaderSize + len(dictPayload) + PageTrailerSize)
			page := make([]byte, extent)
			page, err = EncodeBestCompactPrimaryStripeWithDict(
				page,
				CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0, PageSize: uint32(extent)},
				storeID, recs, builder, dict,
			)
			if err != nil {
				t.Fatal(err)
			}
			ref := PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
			// Opening without dict MUST fail closed.
			if _, err := OpenCompactPrimaryStripe(page, storeID, 0, ref, 2, bounds); err == nil {
				t.Fatal("expected OpenCompactPrimaryStripe without dict to fail closed")
			}
			view, err := OpenCompactPrimaryStripeWithDict(page, storeID, 0, ref, 2, bounds, dict)
			if err != nil {
				t.Fatalf("OpenCompactPrimaryStripeWithDict: %v", err)
			}

			// Full exact byte-for-byte canonical round-trip.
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

			// Projection check.
			filter, err := NewUnifiedProjectionFilter([][]byte{[]byte(projPaths[name])})
			if err != nil {
				t.Fatal(err)
			}
			shapeWork := make([]UnifiedProjectionShapeWorkspace, view.shapeCount)
			streamWork := make([]UnifiedProjectionStreamWorkspace, view.shapeCount)
			var fields [1]UnifiedProjectionField
			seen := make([]int, view.shapeCount)
			projRows := 0
			ok, _, _, err := view.VisitResolvedProjection(
				filter.resolvers, seen, shapeWork, streamWork, fields[:], make([]byte, 0, 1024), -1,
				func(row int, f []UnifiedProjectionField) error {
					projRows++
					return nil
				},
			)
			if !ok || err != nil || projRows != len(recs) {
				t.Fatalf("VisitResolvedProjection: ok=%v err=%v rows=%d want=%d", ok, err, projRows, len(recs))
			}

			// ColumnBlock decode check.
			var ws ColumnBlockWorkspace
			if !ws.load(&view, filter.resolvers, 0, view.rows) {
				t.Fatalf("ColumnBlockWorkspace.load declined %s", name)
			}

			t.Logf("%-12s base=%6d B (%.2f B/r)  dict=%6d B (%.2f B/r)  delta=%.1f%%  tpls=%d fsst=%d",
				name,
				len(basePayload), float64(len(basePayload))/float64(n),
				len(dictPayload), float64(len(dictPayload))/float64(n),
				100*(float64(len(dictPayload))-float64(len(basePayload)))/float64(len(basePayload)),
				dict.TemplateCount(), dict.FSSTCount())
		})
	}
}

func TestCompactPrimaryTableDictCorruptFailClosed(t *testing.T) {
	const n = 64
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()

	train := tableDictCorpora(n, 1)
	test := tableDictCorpora(n, 2)
	for _, name := range []string{"urls", "opt24"} {
		t.Run(name, func(t *testing.T) {
			dict := buildTableDictFromStripe(t, train[name])
			recs := test[name]
			payload, err := BuildCompactPrimaryStripePayloadWithDict(recs, builder, dict)
			if err != nil {
				t.Fatal(err)
			}
			extent := compactPrimaryStripeExtentClass(PageHeaderSize + len(payload) + PageTrailerSize)
			page := make([]byte, extent)
			page, err = EncodeBestCompactPrimaryStripeWithDict(
				page,
				CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0, PageSize: uint32(extent)},
				storeID, recs, builder, dict,
			)
			if err != nil {
				t.Fatal(err)
			}
			ref := PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}

			// 1. Missing TableDict fails closed.
			if _, err := OpenCompactPrimaryStripeWithDict(page, storeID, 0, ref, 2, bounds, nil); err == nil {
				t.Fatal("expected nil dict to fail closed")
			}

			// 2. Empty TableDict (out-of-range template & FSST IDs) fails closed.
			var emptyBuilder TableDictBuilder
			emptyDict := emptyBuilder.Build()
			if _, err := OpenCompactPrimaryStripeWithDict(page, storeID, 0, ref, 2, bounds, emptyDict); err == nil {
				t.Fatal("expected empty dict (bad ID) to fail closed")
			}

			// 3. Clearing compactPrimaryHasTableDict flag fails closed.
			badFlagPayload := append([]byte(nil), payload...)
			badFlagPayload[11] &^= compactPrimaryHasTableDict
			badPage := make([]byte, extent)
			if _, err := encodeCompactPrimaryStripePayload(badPage, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0, PageSize: uint32(extent)}, badFlagPayload); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenCompactPrimaryStripeWithDict(badPage, storeID, 0, ref, 2, bounds, dict); err == nil {
				t.Fatal("expected missing compactPrimaryHasTableDict flag to fail closed")
			}

			// 4. Keys never choose compactStreamDictFSST.
			var ss compactStreamScratch
			ss.tableDict = dict
			rawStrs := make([][]byte, n)
			for i := range n {
				rawStrs[i] = fmt.Appendf(nil, `"https://api.example.com/v1/users/profile?req=%08x"`, i)
			}
			keyEnc := ss.encodeKeys(rawStrs)
			if keyEnc.kind == compactStreamDictFSST || keyEnc.kind == compactStreamStructural {
				t.Fatalf("encodeKeys chose forbidden kind=%d", keyEnc.kind)
			}

			// 5. Truncated / bad-magic VFD1 fails closed in OpenFSSTColumn.
			var col TableDictFSSTColumn
			if err := dict.OpenFSSTColumn([]byte("BAD1\x00\x00\x00\x00\x00\x00"), &col); err == nil {
				t.Fatal("expected bad VFD1 magic to fail")
			}
			if err := dict.OpenFSSTColumn([]byte("VFD1\x99\x00\x00\x00\x00\x00"), &col); err == nil {
				t.Fatal("expected invalid VFD1 dictID to fail")
			}
		})
	}
}

func TestCompactPrimaryTableDictZeroAllocs(t *testing.T) {
	const n = 128
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	train := tableDictCorpora(n, 1)
	test := tableDictCorpora(n, 2)

	for _, tc := range []struct {
		name string
		path string
	}{
		{"urls", "/url"},
		{"opt24", "/id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dict := buildTableDictFromStripe(t, train[tc.name])
			recs := test[tc.name]
			page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
			hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}

			// Warm encode + open.
			enc, err := EncodeBestCompactPrimaryStripeWithDict(page, hdr, storeID, recs, builder, dict)
			if err != nil {
				t.Fatal(err)
			}
			ref := PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
			view, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, ref, 2, bounds, dict)
			if err != nil {
				t.Fatal(err)
			}

			encAllocs := testing.AllocsPerRun(50, func() {
				if _, err := EncodeBestCompactPrimaryStripeWithDict(page, hdr, storeID, recs, builder, dict); err != nil {
					t.Fatal(err)
				}
			})
			if encAllocs != 0 {
				t.Fatalf("EncodeBestCompactPrimaryStripeWithDict allocs/run = %.2f, want 0", encAllocs)
			}

			openAllocs := testing.AllocsPerRun(50, func() {
				if _, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, ref, 2, bounds, dict); err != nil {
					t.Fatal(err)
				}
			})
			if openAllocs != 0 {
				t.Fatalf("OpenCompactPrimaryStripeWithDict allocs/run = %.2f, want 0", openAllocs)
			}

			var valBuf [512]byte
			valAllocs := testing.AllocsPerRun(50, func() {
				if _, ok := view.AppendValue(valBuf[:0], 64); !ok {
					t.Fatal("AppendValue failed")
				}
			})
			if valAllocs != 0 {
				t.Fatalf("AppendValue allocs/run = %.2f, want 0", valAllocs)
			}

			filter, err := NewUnifiedProjectionFilter([][]byte{[]byte(tc.path)})
			if err != nil {
				t.Fatal(err)
			}
			var shapeWork [4]UnifiedProjectionShapeWorkspace
			var streamWork [8]UnifiedProjectionStreamWorkspace
			var fields [1]UnifiedProjectionField
			var seen [4]int
			valueScratch := make([]byte, 0, 1024)
			visit := func(row int, f []UnifiedProjectionField) error { return nil }
			if ok, _, _, err := view.VisitResolvedProjection(filter.resolvers, seen[:], shapeWork[:], streamWork[:], fields[:], valueScratch, -1, visit); !ok || err != nil {
				t.Fatalf("warmup VisitResolvedProjection failed: ok=%v err=%v", ok, err)
			}
			projAllocs := testing.AllocsPerRun(50, func() {
				if ok, _, _, err := view.VisitResolvedProjection(filter.resolvers, seen[:], shapeWork[:], streamWork[:], fields[:], valueScratch, -1, visit); !ok || err != nil {
					t.Fatal("VisitResolvedProjection failed")
				}
			})
			if projAllocs != 0 {
				t.Fatalf("VisitResolvedProjection allocs/run = %.2f, want 0", projAllocs)
			}

			var ws ColumnBlockWorkspace
			if !ws.load(&view, filter.resolvers, 0, view.rows) {
				t.Fatal("warmup ColumnBlockWorkspace.load failed")
			}
			cbAllocs := testing.AllocsPerRun(50, func() {
				if !ws.load(&view, filter.resolvers, 0, view.rows) {
					t.Fatal("ColumnBlockWorkspace.load failed")
				}
			})
			if cbAllocs != 0 {
				t.Fatalf("ColumnBlockWorkspace.load allocs/run = %.2f, want 0", cbAllocs)
			}
		})
	}
}

func FuzzCompactPrimaryTableDict(f *testing.F) {
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	dict := buildTableDictFromStripe(f, tableDictCorpora(32, 1)["urls"])
	recs := tableDictCorpora(32, 2)["urls"]
	payload, err := BuildCompactPrimaryStripePayloadWithDict(recs, builder, dict)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(payload)
	f.Add(append([]byte(nil), payload[:len(payload)-1]...))

	page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < compactPrimaryHeaderBytes || len(data) > CommonPrimaryLeafMaxExtentBytes-PageHeaderSize-PageTrailerSize {
			return
		}
		extent := compactPrimaryStripeExtentClass(PageHeaderSize + len(data) + PageTrailerSize)
		if extent > len(page) {
			return
		}
		hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0, PageSize: uint32(extent)}
		enc, err := encodeCompactPrimaryStripePayload(page[:extent], hdr, data)
		if err != nil {
			return
		}
		ref := PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
		view, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, ref, 2, bounds, dict)
		if err != nil {
			return
		}
		var out []byte
		for r := range view.rows {
			_, _ = view.AppendValue(out[:0], r)
		}
	})
}

func BenchmarkCompactPrimaryTableDict(b *testing.B) {
	const (
		rowsPerLeaf = 128
		numLeaves   = 1000
	)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	train := tableDictCorpora(rowsPerLeaf, 1)
	leaf := tableDictCorpora(rowsPerLeaf, 2)

	for _, name := range []string{"urls", "emails", "user_agents", "api_uniform", "opt24", "mixed_api"} {
		dict := buildTableDictFromStripe(b, train[name])
		recs := leaf[name]
		builder := NewUnifiedPrimaryLeafBuilder()
		hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}
		pageBase := make([]byte, CommonPrimaryLeafMaxExtentBytes)
		pageDict := make([]byte, CommonPrimaryLeafMaxExtentBytes)

		encBase, err := EncodeBestCompactPrimaryStripe(pageBase, hdr, storeID, recs, builder)
		if err != nil {
			b.Fatal(err)
		}
		basePayload, _ := BuildCompactPrimaryStripePayload(recs, builder)
		encDict, err := EncodeBestCompactPrimaryStripeWithDict(pageDict, hdr, storeID, recs, builder, dict)
		if err != nil {
			b.Fatal(err)
		}
		dictPayload, _ := BuildCompactPrimaryStripePayloadWithDict(recs, builder, dict)

		refBase := PageRef{Offset: 4096, Length: uint32(len(encBase)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
		viewBase, err := OpenCompactPrimaryStripe(encBase, storeID, 0, refBase, 2, bounds)
		if err != nil {
			b.Fatal(err)
		}
		refDict := PageRef{Offset: 4096, Length: uint32(len(encDict)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
		viewDict, err := OpenCompactPrimaryStripeWithDict(encDict, storeID, 0, refDict, 2, bounds, dict)
		if err != nil {
			b.Fatal(err)
		}

		b.Run(name+"/encode_base", func(b *testing.B) {
			b.ReportMetric(float64(len(basePayload))/float64(rowsPerLeaf), "B/row")
			b.ReportAllocs()
			for b.Loop() {
				if _, err := EncodeBestCompactPrimaryStripe(pageBase, hdr, storeID, recs, builder); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(name+"/encode_dict", func(b *testing.B) {
			b.ReportMetric(float64(len(dictPayload))/float64(rowsPerLeaf), "B/row")
			b.ReportAllocs()
			for b.Loop() {
				if _, err := EncodeBestCompactPrimaryStripeWithDict(pageDict, hdr, storeID, recs, builder, dict); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(name+"/decode_base", func(b *testing.B) {
			var out [1024]byte
			b.ReportAllocs()
			for b.Loop() {
				for r := range rowsPerLeaf {
					if _, ok := viewBase.AppendValue(out[:0], r); !ok {
						b.Fatal("decode failed")
					}
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rowsPerLeaf), "ns/row")
		})
		b.Run(name+"/decode_dict", func(b *testing.B) {
			var out [1024]byte
			b.ReportAllocs()
			for b.Loop() {
				for r := range rowsPerLeaf {
					if _, ok := viewDict.AppendValue(out[:0], r); !ok {
						b.Fatal("decode failed")
					}
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rowsPerLeaf), "ns/row")
		})
		_ = numLeaves
	}
}
