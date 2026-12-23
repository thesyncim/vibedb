package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"net/netip"
	"slices"
	"testing"

	"github.com/thesyncim/vibejson"
)

func makeRichLateMatRecords(n, seed int) ([]CommonPrimaryLeafRecord, []string) {
	rng := rand.New(rand.NewSource(int64(seed)))
	hosts := []string{"api.example.com", "cdn.vibedb.io", "auth.internal.net", "metrics.prod.local"}
	endpoints := []string{"/v1/users/profile", "/v2/orders/checkout", "/assets/js/bundle.min.js", "/api/events/ingest", "/healthz/ready"}
	tenants := []string{"acme", "globex", "initech", "umbrella"}
	baseID := seed * 1000
	recs := make([]CommonPrimaryLeafRecord, n)
	rawURLs := make([]string, n)
	for i := range n {
		id := baseID + i
		sec := (i * 17) % 60
		mn := ((i * 17) / 60) % 60
		hr := ((i * 17) / 3600) % 24
		day := 1 + ((i * 17) / 86400)
		ms := (i * 137) % 1000
		ts := fmt.Sprintf("2026-01-%02dT%02d:%02d:%02d.%03dZ", day, hr, mn, sec, ms)
		uid := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x",
			rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
		ip := fmt.Sprintf("10.%d.%d.%d", (i*3)%256, (i*7)%256, (i*13)%256)
		cents := int64(50 + rng.Intn(99950))
		price := fmt.Sprintf("%d.%02d", cents/100, cents%100)
		url := fmt.Sprintf("https://%s%s?req=%08x&ts=%d", hosts[i%len(hosts)], endpoints[rng.Intn(len(endpoints))], rng.Uint32(), 1700000000+id)
		rawURLs[i] = url
		note := `"ok"`
		if i%5 == 0 {
			note = "null"
		}
		doc := fmt.Appendf(nil,
			`{"id":%d,"ip":"%s","note":%s,"price":%s,"tenant":"%s","ts":"%s","uid":"%s","url":"%s"}`,
			id, ip, note, price, tenants[i%len(tenants)], ts, uid, url,
		)
		recs[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%08d", id),
			Value: CommonPrimaryLeafValue{Inline: doc},
		}
	}
	return recs, rawURLs
}

func openRichLateMatView(t testing.TB, n int) (CompactPrimaryStripeView, *TableDict, []CommonPrimaryLeafRecord) {
	t.Helper()
	train, _ := makeRichLateMatRecords(n, 1)
	test, _ := makeRichLateMatRecords(n, 2)
	dict := buildTableDictFromStripe(t, train)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}
	enc, err := EncodeBestCompactPrimaryStripeWithDict(page, hdr, storeID, test, builder, dict)
	if err != nil {
		t.Fatal(err)
	}
	ref := PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
	view, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, ref, 2, bounds, dict)
	if err != nil {
		t.Fatal(err)
	}
	return view, dict, test
}

func bruteLateMat(t testing.TB, view *CompactPrimaryStripeView, q *LeafQuery) ([]int, [][]string, []uint64) {
	t.Helper()
	var buf []byte
	var rows []int
	var projVals [][]string
	var masks []uint64
	for r := range view.rows {
		doc, ok := view.AppendValue(buf[:0], r)
		if !ok {
			t.Fatalf("AppendValue row %d failed", r)
		}
		fields := parseTopLevelJSONFields(t, doc)
		pass := true
		for i := range q.Preds {
			p := &q.Preds[i]
			val, present := fields[string(p.Key)]
			if !evalPredicateOnValue(p, val, present) {
				pass = false
				break
			}
		}
		if pass && len(q.OrPreds) > 0 {
			hit := false
			for i := range q.OrPreds {
				p := &q.OrPreds[i]
				val, present := fields[string(p.Key)]
				if evalPredicateOnValue(p, val, present) {
					hit = true
					break
				}
			}
			pass = hit
		}
		if !pass {
			continue
		}
		rows = append(rows, r)
		var out []string
		var mm uint64
		for c, k := range q.Project {
			val, present := fields[string(k)]
			if !present {
				out = append(out, "")
				mm |= uint64(1) << uint(c)
			} else {
				out = append(out, string(val))
			}
		}
		projVals = append(projVals, out)
		masks = append(masks, mm)
	}
	return rows, projVals, masks
}

func parseTopLevelJSONFields(t testing.TB, doc []byte) map[string][]byte {
	t.Helper()
	out := make(map[string][]byte)
	var tapeBuf [128]vibejson.IndexEntry
	tape, err := vibejson.BuildIndex(doc, tapeBuf[:])
	if err != nil {
		t.Fatalf("parse %s: %v", doc, err)
	}
	entries := tape.Entries
	child := 1
	for range int(entries[0].Count()) {
		val := child + 1
		var kbuf [256]byte
		k, ok := compactProjectionKeyBytes(doc, &entries[child], kbuf[:0])
		if !ok {
			t.Fatal("bad key")
		}
		rawVal := doc[entries[val].Start:entries[val].End]
		out[string(k)] = append([]byte(nil), rawVal...)
		child = val + int(entries[val].Next)
	}
	return out
}

func assertLateMatMatches(t *testing.T, name string, view *CompactPrimaryStripeView, q *LeafQuery, sc *LateMatScratch) int {
	t.Helper()
	wantRows, wantVals, wantMasks := bruteLateMat(t, view, q)
	var gotRows []int
	var gotVals [][]string
	var gotMasks []uint64
	cnt, supported, err := view.ExecuteLateMat(q, sc, func(row int, vals [][]byte, missingMask uint64) error {
		gotRows = append(gotRows, row)
		s := make([]string, len(vals))
		for i, v := range vals {
			s[i] = string(v)
		}
		gotVals = append(gotVals, s)
		gotMasks = append(gotMasks, missingMask)
		return nil
	})
	if err != nil || !supported {
		t.Fatalf("%s: ExecuteLateMat err=%v supported=%v", name, err, supported)
	}
	if cnt != len(wantRows) || !slices.Equal(gotRows, wantRows) {
		t.Fatalf("%s: rows mismatch cnt=%d got=%v want=%v", name, cnt, gotRows, wantRows)
	}
	for i := range wantRows {
		if gotMasks[i] != wantMasks[i] || !slices.Equal(gotVals[i], wantVals[i]) {
			t.Fatalf("%s row %d: got=(%v,%#x) want=(%v,%#x)", name, wantRows[i], gotVals[i], gotMasks[i], wantVals[i], wantMasks[i])
		}
	}
	return cnt
}

func TestCompressedLateMatParity(t *testing.T) {
	view, _, recs := openRichLateMatView(t, 128)
	var sc LateMatScratch

	// Grab real values from row 10 for exact predicates.
	f10 := parseTopLevelJSONFields(t, recs[10].Value.Inline)
	ts10, _, _, _, _ := parseTimestampStrict(f10["ts"][1 : len(f10["ts"])-1])
	var uid10 [16]byte
	_, _ = parseUUIDStrict(uid10[:], f10["uid"][1:len(f10["uid"])-1])
	addr10, _ := netip.ParseAddr(string(f10["ip"][1 : len(f10["ip"])-1]))
	ip10 := addr10.As4()
	url10 := f10["url"][1 : len(f10["url"])-1]

	// 1. Compound AND across ALL codec families (int, ts, ip, uuid, alp, dict, VFC1 url).
	assertLateMatMatches(t, "compound_all_codecs", &view, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("url"), Op: LeafPredPrefixString, Str: []byte("https://")},
			{Key: []byte("price"), Op: LeafPredRangeDecimal, DecLo: ALPDecimal{0, 2}, DecHi: ALPDecimal{100000, 2}, LoIncl: true, HiIncl: true},
			{Key: []byte("tenant"), Op: LeafPredEqString, Str: []byte("initech")},
			{Key: []byte("id"), Op: LeafPredRangeInt, IntLo: 2000, IntHi: 2100, LoIncl: true, HiIncl: true},
			{Key: []byte("ts"), Op: LeafPredRangeTimestamp, TSLo: ts10, TSHi: ts10 + 1000_000_000_000, LoIncl: true, HiIncl: true},
		},
		Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
	}, &sc)

	// 2. Exact UUID + IPv4 + URL match.
	assertLateMatMatches(t, "exact_uuid_ip_url", &view, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("uid"), Op: LeafPredEqUUID, UUID: uid10},
			{Key: []byte("ip"), Op: LeafPredEqIPv4, IPv4: ip10},
			{Key: []byte("url"), Op: LeafPredEqString, Str: url10},
		},
		Project: [][]byte{[]byte("id"), []byte("tenant")},
	}, &sc)

	// 3. OR group + IS NULL / IS NOT NULL + Negate.
	assertLateMatMatches(t, "or_and_nulls", &view, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("note"), Op: LeafPredIsNull},
		},
		OrPreds: []LeafPredicate{
			{Key: []byte("tenant"), Op: LeafPredEqString, Str: []byte("acme")},
			{Key: []byte("id"), Op: LeafPredEqInt, IntLo: 2010},
		},
		Project: [][]byte{[]byte("id"), []byte("note"), []byte("tenant")},
	}, &sc)

	assertLateMatMatches(t, "is_not_null_in_negate", &view, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("note"), Op: LeafPredIsNotNull},
			{Key: []byte("tenant"), Op: LeafPredInStrings, Strs: [][]byte{[]byte("globex"), []byte("umbrella")}},
			{Key: []byte("id"), Op: LeafPredEqInt, IntLo: 2001, Negate: true},
		},
		Project: [][]byte{[]byte("id"), []byte("note")},
	}, &sc)

	// 4. 0%-match short-circuit.
	cnt := assertLateMatMatches(t, "short_circuit_zero", &view, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("id"), Op: LeafPredEqInt, IntLo: 999999},
			{Key: []byte("url"), Op: LeafPredPrefixString, Str: []byte("https://")},
		},
		Project: [][]byte{[]byte("id")},
	}, &sc)
	if cnt != 0 || !sc.ShortCircuited {
		t.Fatalf("expected ShortCircuited=true cnt=0, got cnt=%d sc=%v", cnt, sc.ShortCircuited)
	}

	// 5. Absent required AND-key O(1) template skip.
	cnt = assertLateMatMatches(t, "absent_key_tpl_skip", &view, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("nonexistent_col"), Op: LeafPredEqInt, IntLo: 1},
		},
		Project: [][]byte{[]byte("id")},
	}, &sc)
	if cnt != 0 || !sc.SkippedByTemplate {
		t.Fatalf("expected SkippedByTemplate=true cnt=0, got cnt=%d skip=%v", cnt, sc.SkippedByTemplate)
	}

	// 6. Sparse union opt24 (IS MISSING vs present + template skip).
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	uDict := buildTableDictFromStripe(t, tableDictCorpora(128, 1)["opt24"])
	uRecs := tableDictCorpora(128, 2)["opt24"]
	page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	enc, err := EncodeBestCompactPrimaryStripeWithDict(page, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}, storeID, uRecs, builder, uDict)
	if err != nil {
		t.Fatal(err)
	}
	ref := PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
	uView, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, ref, 2, bounds, uDict)
	if err != nil {
		t.Fatal(err)
	}
	assertLateMatMatches(t, "union_opt24_missing", &uView, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("k00"), Op: LeafPredIsMissing},
		},
		Project: [][]byte{[]byte("id"), []byte("k00"), []byte("k01")},
	}, &sc)
	assertLateMatMatches(t, "union_opt24_present_and_or", &uView, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("k00"), Op: LeafPredIsNotNull},
		},
		OrPreds: []LeafPredicate{
			{Key: []byte("k01"), Op: LeafPredIsNotNull},
			{Key: []byte("k02"), Op: LeafPredIsNotNull},
		},
		Project: [][]byte{[]byte("id"), []byte("k00"), []byte("k01")},
	}, &sc)
	cnt = assertLateMatMatches(t, "union_opt24_tpl_skip", &uView, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("k99"), Op: LeafPredEqString, Str: []byte("x")},
		},
		Project: [][]byte{[]byte("id")},
	}, &sc)
	if cnt != 0 || !sc.SkippedByTemplate {
		t.Fatalf("expected union SkippedByTemplate=true cnt=0, got cnt=%d skip=%v", cnt, sc.SkippedByTemplate)
	}

	// 7. Multi-shape mixed_api parity.
	mDict := buildTableDictFromStripe(t, tableDictCorpora(128, 1)["mixed_api"])
	mRecs := tableDictCorpora(128, 2)["mixed_api"]
	encM, err := EncodeBestCompactPrimaryStripeWithDict(page, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}, storeID, mRecs, builder, mDict)
	if err != nil {
		t.Fatal(err)
	}
	refM := PageRef{Offset: 4096, Length: uint32(len(encM)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
	mView, err := OpenCompactPrimaryStripeWithDict(encM, storeID, 0, refM, 2, bounds, mDict)
	if err != nil {
		t.Fatal(err)
	}
	assertLateMatMatches(t, "multishape_mixed_api", &mView, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("b"), Op: LeafPredRangeInt, IntLo: 100, IntHi: 800, LoIncl: true, HiIncl: true},
		},
		Project: [][]byte{[]byte("id"), []byte("a"), []byte("b")},
	}, &sc)

	// 8. Constant literal template fields (holes == 0) + nested object (holes > 1 -> supported=false).
	constRecs := make([]CommonPrimaryLeafRecord, 64)
	for i := range constRecs {
		constRecs[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%03d", i),
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"id":%d,"kind":"evt","v":7,"meta":{"a":%d,"b":%d}}`, i, i*2, i+3)},
		}
	}
	encC, err := EncodeBestCompactPrimaryStripeWithDict(page, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}, storeID, constRecs, builder, nil)
	if err != nil {
		t.Fatal(err)
	}
	refC := PageRef{Offset: 4096, Length: uint32(len(encC)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
	cView, err := OpenCompactPrimaryStripeWithDict(encC, storeID, 0, refC, 2, bounds, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Constant match + constant projection.
	assertLateMatMatches(t, "const_match_proj", &cView, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("kind"), Op: LeafPredEqString, Str: []byte("evt")},
			{Key: []byte("v"), Op: LeafPredEqInt, IntLo: 7},
			{Key: []byte("id"), Op: LeafPredRangeInt, IntLo: 10, IntHi: 20, LoIncl: true, HiIncl: true},
		},
		Project: [][]byte{[]byte("id"), []byte("kind"), []byte("v")},
	}, &sc)
	// Constant mismatch -> 0 matches.
	cnt = assertLateMatMatches(t, "const_mismatch", &cView, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("kind"), Op: LeafPredEqString, Str: []byte("other")},
		},
		Project: [][]byte{[]byte("id")},
	}, &sc)
	if cnt != 0 || !sc.ShortCircuited {
		t.Fatalf("expected const mismatch ShortCircuited=true cnt=0, got cnt=%d sc=%v", cnt, sc.ShortCircuited)
	}
	// Referenced nested object with holes > 1 fails closed (supported=false).
	if _, supported, err := cView.ExecuteLateMat(&LeafQuery{
		Preds:   []LeafPredicate{{Key: []byte("id"), Op: LeafPredEqInt, IntLo: 10}},
		Project: [][]byte{[]byte("meta")},
	}, &sc, nil); err != nil || supported {
		t.Fatalf("nested holes>1 expected supported=false err=nil, got supported=%v err=%v", supported, err)
	}

	// 9. Multi-chunk (>256 rows) standard leaf parity.
	bigView, _, _ := openRichLateMatView(t, 300)
	assertLateMatMatches(t, "multichunk_300", &bigView, &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("id"), Op: LeafPredRangeInt, IntLo: 2050, IntHi: 2290, LoIncl: true, HiIncl: true},
			{Key: []byte("tenant"), Op: LeafPredEqString, Str: []byte("acme")},
		},
		Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
	}, &sc)

	// 10. Overflow rows fail closed (supported=false).
	ovView := view
	ovView.overflow = []byte{1}
	if _, supported, err := ovView.ExecuteLateMat(&LeafQuery{
		Preds:   []LeafPredicate{{Key: []byte("id"), Op: LeafPredEqInt, IntLo: 2000}},
		Project: [][]byte{[]byte("id")},
	}, &sc, nil); err != nil || supported {
		t.Fatalf("overflow expected supported=false err=nil, got supported=%v err=%v", supported, err)
	}
}

func TestCompressedLateMatZeroAllocs(t *testing.T) {
	view, _, _ := openRichLateMatView(t, 128)
	var sc LateMatScratch
	visit := func(row int, vals [][]byte, missingMask uint64) error { return nil }

	check := func(name string, q *LeafQuery, v *CompactPrimaryStripeView) {
		t.Helper()
		if _, ok, err := v.ExecuteLateMat(q, &sc, visit); !ok || err != nil {
			t.Fatalf("%s warmup failed: ok=%v err=%v", name, ok, err)
		}
		if allocs := testing.AllocsPerRun(100, func() {
			if _, ok, err := v.ExecuteLateMat(q, &sc, visit); !ok || err != nil {
				t.Fatal("ExecuteLateMat failed")
			}
		}); allocs != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", name, allocs)
		}
	}

	check("std_compound_and_proj", &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("id"), Op: LeafPredRangeInt, IntLo: 2000, IntHi: 2060, LoIncl: true, HiIncl: true},
			{Key: []byte("tenant"), Op: LeafPredEqString, Str: []byte("acme")},
			{Key: []byte("price"), Op: LeafPredRangeDecimal, DecLo: ALPDecimal{0, 2}, DecHi: ALPDecimal{50000, 2}, LoIncl: true, HiIncl: true},
			{Key: []byte("url"), Op: LeafPredPrefixString, Str: []byte("https://api.")},
		},
		Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
	}, &view)

	check("std_short_circuit", &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("id"), Op: LeafPredEqInt, IntLo: 999999},
			{Key: []byte("url"), Op: LeafPredPrefixString, Str: []byte("https://")},
		},
		Project: [][]byte{[]byte("id")},
	}, &view)

	check("std_tpl_skip", &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("missing_col"), Op: LeafPredEqInt, IntLo: 1},
		},
		Project: [][]byte{[]byte("id")},
	}, &view)

	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	uDict := buildTableDictFromStripe(t, tableDictCorpora(128, 1)["opt24"])
	uRecs := tableDictCorpora(128, 2)["opt24"]
	page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	enc, err := EncodeBestCompactPrimaryStripeWithDict(page, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}, storeID, uRecs, builder, uDict)
	if err != nil {
		t.Fatal(err)
	}
	ref := PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
	uView, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, ref, 2, bounds, uDict)
	if err != nil {
		t.Fatal(err)
	}
	check("union_opt24", &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("k00"), Op: LeafPredIsNotNull},
		},
		Project: [][]byte{[]byte("id"), []byte("k00"), []byte("k01")},
	}, &uView)
}

func FuzzCompressedLateMat(f *testing.F) {
	f.Add(int64(2000), int64(2080), int64(0), int64(50000), "https://api.", false)
	f.Add(int64(2010), int64(2010), int64(10000), int64(90000), "https://cdn.", true)

	view, _, _ := openRichLateMatView(f, 64)
	var sc LateMatScratch
	f.Fuzz(func(t *testing.T, idLo, idHi, decLo, decHi int64, pfx string, neg bool) {
		if idLo > idHi {
			idLo, idHi = idHi, idLo
		}
		if decLo > decHi {
			decLo, decHi = decHi, decLo
		}
		q := &LeafQuery{
			Preds: []LeafPredicate{
				{Key: []byte("id"), Op: LeafPredRangeInt, IntLo: idLo, IntHi: idHi, LoIncl: true, HiIncl: true, Negate: neg},
				{Key: []byte("price"), Op: LeafPredRangeDecimal, DecLo: ALPDecimal{decLo, 2}, DecHi: ALPDecimal{decHi, 2}, LoIncl: true, HiIncl: true},
				{Key: []byte("url"), Op: LeafPredPrefixString, Str: []byte(pfx)},
			},
			Project: [][]byte{[]byte("id"), []byte("price"), []byte("note")},
		}
		assertLateMatMatches(t, "fuzz", &view, q, &sc)
	})
}

func BenchmarkCompressedLateMat(b *testing.B) {
	view, _, _ := openRichLateMatView(b, 128)
	var sc LateMatScratch
	visit := func(row int, vals [][]byte, missingMask uint64) error { return nil }

	cases := []struct {
		name string
		q    *LeafQuery
	}{
		{"sel_0.1pct_1row", &LeafQuery{
			Preds: []LeafPredicate{
				{Key: []byte("id"), Op: LeafPredEqInt, IntLo: 2042},
				{Key: []byte("url"), Op: LeafPredPrefixString, Str: []byte("https://")},
			},
			Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
		}},
		{"sel_1pct_2row", &LeafQuery{
			Preds: []LeafPredicate{
				{Key: []byte("id"), Op: LeafPredRangeInt, IntLo: 2010, IntHi: 2011, LoIncl: true, HiIncl: true},
				{Key: []byte("price"), Op: LeafPredRangeDecimal, DecLo: ALPDecimal{0, 2}, DecHi: ALPDecimal{100000, 2}, LoIncl: true, HiIncl: true},
			},
			Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
		}},
		{"sel_10pct", &LeafQuery{
			Preds: []LeafPredicate{
				{Key: []byte("id"), Op: LeafPredRangeInt, IntLo: 2000, IntHi: 2012, LoIncl: true, HiIncl: true},
				{Key: []byte("url"), Op: LeafPredPrefixString, Str: []byte("https://")},
			},
			Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
		}},
		{"sel_50pct", &LeafQuery{
			Preds: []LeafPredicate{
				{Key: []byte("id"), Op: LeafPredRangeInt, IntLo: 2000, IntHi: 2063, LoIncl: true, HiIncl: true},
				{Key: []byte("url"), Op: LeafPredPrefixString, Str: []byte("https://")},
			},
			Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
		}},
		{"short_circuit_0pct", &LeafQuery{
			Preds: []LeafPredicate{
				{Key: []byte("id"), Op: LeafPredEqInt, IntLo: 999999},
				{Key: []byte("url"), Op: LeafPredPrefixString, Str: []byte("https://")},
			},
			Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
		}},
		{"absent_key_tpl_skip", &LeafQuery{
			Preds: []LeafPredicate{
				{Key: []byte("nonexistent_col"), Op: LeafPredEqInt, IntLo: 1},
			},
			Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
		}},
	}

	for _, tc := range cases {
		b.Run(tc.name+"/late_mat", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, ok, err := view.ExecuteLateMat(tc.q, &sc, visit); !ok || err != nil {
					b.Fatal("late mat failed")
				}
			}
		})
		b.Run(tc.name+"/full_decode", func(b *testing.B) {
			var docBuf [1024]byte
			var tapeBuf [128]vibejson.IndexEntry
			var kbuf [64]byte
			b.ReportAllocs()
			for b.Loop() {
				for r := range view.rows {
					doc, ok := view.AppendValue(docBuf[:0], r)
					if !ok {
						b.Fatal("AppendValue failed")
					}
					tape, err := vibejson.BuildIndex(doc, tapeBuf[:])
					if err != nil {
						b.Fatal(err)
					}
					entries := tape.Entries
					pass := true
					for i := range tc.q.Preds {
						p := &tc.q.Preds[i]
						var raw []byte
						present := false
						child := 1
						for range int(entries[0].Count()) {
							val := child + 1
							k, _ := compactProjectionKeyBytes(doc, &entries[child], kbuf[:0])
							if bytes.Equal(k, p.Key) {
								raw = doc[entries[val].Start:entries[val].End]
								present = true
								break
							}
							child = val + int(entries[val].Next)
						}
						if !evalPredicateOnValue(p, raw, present) {
							pass = false
							break
						}
					}
					if pass {
						_ = doc
					}
				}
			}
		})
	}
	_ = binary.LittleEndian
}
