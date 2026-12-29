package storeio

import (
	"fmt"
	"testing"
)

func TestFindKeyPointParityAndZeroAllocs(t *testing.T) {
	// Constant-width alphabet keys (typical indexed primary key encoding).
	const n = 200
	constRecs := make([]CommonPrimaryLeafRecord, n)
	for i := 0; i < n; i++ {
		constRecs[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%06d", i*2),
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"id":%d,"s":"v%d"}`, i*2, i)},
		}
	}
	vConst := compactProjectionTestView(t, constRecs)
	var sc CompactPointScratch
	for i := 0; i < n; i++ {
		k := constRecs[i].Key
		wantRank, wantOK := vConst.FindKey(k)
		gotRank, gotOK := vConst.FindKeyPoint(k)
		if gotRank != wantRank || gotOK != wantOK {
			t.Fatalf("const hit %q: got (%d,%v) want (%d,%v)", k, gotRank, gotOK, wantRank, wantOK)
		}
		gotRank, gotOK = vConst.FindKeyPointScratch(k, &sc)
		if gotRank != wantRank || gotOK != wantOK {
			t.Fatalf("const scratch hit %q: got (%d,%v) want (%d,%v)", k, gotRank, gotOK, wantRank, wantOK)
		}
		// Absent odd key between rows.
		miss := fmt.Appendf(nil, "k%06d", i*2+1)
		wantRank, wantOK = vConst.FindKey(miss)
		gotRank, gotOK = vConst.FindKeyPointScratch(miss, &sc)
		if gotRank != wantRank || gotOK != wantOK {
			t.Fatalf("const miss %q: got (%d,%v) want (%d,%v)", miss, gotRank, gotOK, wantRank, wantOK)
		}
	}
	for _, edge := range []string{"", "a", "z999999", "k000000x", "k00000!", "k999999"} {
		wantRank, wantOK := vConst.FindKey([]byte(edge))
		gotRank, gotOK := vConst.FindKeyPointScratch([]byte(edge), &sc)
		if gotRank != wantRank || gotOK != wantOK {
			t.Fatalf("const edge %q: got (%d,%v) want (%d,%v)", edge, gotRank, gotOK, wantRank, wantOK)
		}
	}

	if allocs := testing.AllocsPerRun(200, func() {
		rank, ok := vConst.FindKeyPointScratch(constRecs[137].Key, &sc)
		if !ok || rank != 137 {
			t.Fatalf("got (%d,%v)", rank, ok)
		}
	}); allocs != 0 {
		t.Fatalf("FindKeyPointScratch allocated %.2f allocs/run", allocs)
	}

	// Variable-width alphabet keys with prefix and suffix.
	varKeys := [][]byte{
		[]byte("px-1-sx"), []byte("px-10-sx"), []byte("px-100-sx"),
		[]byte("px-12-sx"), []byte("px-2-sx"), []byte("px-20-sx"),
		[]byte("px-3-sx"), []byte("px-99-sx"),
	}
	varRecs := make([]CommonPrimaryLeafRecord, len(varKeys))
	for i, k := range varKeys {
		varRecs[i] = CommonPrimaryLeafRecord{
			Key:   k,
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"id":%d}`, i)},
		}
	}
	vVar := compactProjectionTestView(t, varRecs)
	for _, probe := range [][]byte{
		[]byte("px-1-sx"), []byte("px-10-sx"), []byte("px-100-sx"),
		[]byte("px-11-sx"), []byte("px-20-sx"), []byte("px-99-sx"),
		[]byte("px-0-sx"), []byte("py-1-sx"), []byte("px-1-sy"),
		[]byte("px-1000-sx"),
	} {
		wantRank, wantOK := vVar.FindKey(probe)
		gotRank, gotOK := vVar.FindKeyPointScratch(probe, &sc)
		if gotRank != wantRank || gotOK != wantOK {
			t.Fatalf("var probe %q: got (%d,%v) want (%d,%v)", probe, gotRank, gotOK, wantRank, wantOK)
		}
	}
	// Front-coded variable-length keys exercise frontLowerBoundFast.
	frontRecs := make([]CommonPrimaryLeafRecord, 64)
	for i := 0; i < len(frontRecs); i++ {
		frontRecs[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "acct-%03d-profile-%02d", i, i%10),
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"id":%d}`, i)},
		}
	}
	vFront := compactProjectionTestView(t, frontRecs)
	for i := 0; i < len(frontRecs); i++ {
		wantRank, wantOK := vFront.FindKey(frontRecs[i].Key)
		gotRank, gotOK := vFront.FindKeyPointScratch(frontRecs[i].Key, &sc)
		if gotRank != wantRank || gotOK != wantOK {
			t.Fatalf("front hit %q: got (%d,%v) want (%d,%v)", frontRecs[i].Key, gotRank, gotOK, wantRank, wantOK)
		}
		miss := fmt.Appendf(nil, "acct-%03d-profile-99", i)
		wantRank, wantOK = vFront.FindKey(miss)
		gotRank, gotOK = vFront.FindKeyPointScratch(miss, &sc)
		if gotRank != wantRank || gotOK != wantOK {
			t.Fatalf("front miss %q: got (%d,%v) want (%d,%v)", miss, gotRank, gotOK, wantRank, wantOK)
		}
	}
	// Long key (>32 middle bytes) delegates cleanly to FindKey.
	longKey := append([]byte("k"), make([]byte, 40)...)
	for i := range longKey[1:] {
		longKey[i+1] = '0'
	}
	wantRank, wantOK := vConst.FindKey(longKey)
	gotRank, gotOK := vConst.FindKeyPointScratch(longKey, &sc)
	if gotRank != wantRank || gotOK != wantOK {
		t.Fatalf("long probe: got (%d,%v) want (%d,%v)", gotRank, gotOK, wantRank, wantOK)
	}
}

func TestFindKeyPointAlphabetSuffixEdgeCase(t *testing.T) {
	// suffix[0] == alphabet[0] with len(suffix) > 1:
	// "p" + "a"*k + "az" sorts in descending order of k ("paaaaaz" < "paaz" < "paz")
	// because 'a' < 'z' at the first byte of suffix. Middle-code length comparison
	// alone returns the wrong sign when candLen != targetLen.
	buildView := func(t *testing.T, keys [][]byte) CompactPrimaryStripeView {
		t.Helper()
		var s compactStreamScratch
		enc, ok := s.encodeAlphabet(0, keys, 0)
		if !ok {
			t.Fatalf("encodeAlphabet rejected keys")
		}
		if len(enc.dict) != 3 {
			t.Fatalf("expected 3 dict entries (alphabet, prefix, suffix), got %d", len(enc.dict))
		}
		dictDir := make([]byte, 4)
		aEnd := len(enc.dict[0])
		pEnd := aEnd + len(enc.dict[1])
		dictDir[0], dictDir[1] = byte(aEnd), byte(aEnd>>8)
		dictDir[2], dictDir[3] = byte(pEnd), byte(pEnd>>8)
		dictData := make([]byte, 0, pEnd+len(enc.dict[2]))
		dictData = append(dictData, enc.dict[0]...)
		dictData = append(dictData, enc.dict[1]...)
		dictData = append(dictData, enc.dict[2]...)
		return CompactPrimaryStripeView{
			rows: len(keys),
			key: compactStreamView{
				kind:      enc.kind,
				width:     enc.width,
				count:     enc.count,
				dictCount: len(enc.dict),
				dictDir:   dictDir,
				dictData:  dictData,
				data:      enc.data,
			},
		}
	}

	const block = compactStreamRestart
	// Multi-byte suffix starting with alphabet[0] ('a'): "az".
	// Block 0 (rows 0..63) contains 63 keys "paa" + 6-bit {a,b} + "az" followed
	// by "paaz" (row 63, mid="a", len 1). Every key in block 0 is strictly < "paz"
	// because at index 2 they have 'a' < 'z'. Block 1 starts at "paz" (row 64,
	// mid="", len 0), followed by "pbaz" (row 65, mid="b", len 1).
	keys := make([][]byte, 0, block+2)
	for i := 0; i < block-1; i++ {
		k := make([]byte, 0, 11)
		k = append(k, "paa"...)
		for bit := 5; bit >= 0; bit-- {
			if (i>>uint(bit))&1 == 0 {
				k = append(k, 'a')
			} else {
				k = append(k, 'b')
			}
		}
		k = append(k, "az"...)
		keys = append(keys, k)
	}
	keys = append(keys, []byte("paaz")) // row 63 (block-1)
	keys = append(keys, []byte("paz"))  // row 64 (block, block 1 header)
	keys = append(keys, []byte("pbaz")) // row 65
	view := buildView(t, keys)
	var sc CompactPointScratch
	// Confirm the encoded dictionary has alphabet[0] == 'a' and suffix == "az".
	if len(view.key.dictData) == 0 || view.key.dictData[0] != 'a' || string(view.key.dictData[len(view.key.dictData)-2:]) != "az" {
		t.Fatalf("unexpected alphabet/suffix dictData=%q", view.key.dictData)
	}
	// Probing "paaz" (rank 63) compares first against block 1 header "paz"
	// (candLen=0, targetLen=1). Without the fix, findAlphabetKeyFast compares
	// middle lengths only, falsely concludes "paz" < "paaz", searches right,
	// and reports "paaz" missing. With the fix, it falls back (handled=false).
	if got, ok, handled := view.findAlphabetKeyFast(keys[block-1], &sc); handled {
		t.Fatalf("expected findAlphabetKeyFast to fall back for %q, got (%d,%v,true)", keys[block-1], got, ok)
	}
	if got, ok := view.FindKeyPointScratch(keys[block-1], &sc); !ok || got != block-1 {
		t.Fatalf("FindKeyPointScratch(%q) = (%d,%v), want (%d,true)", keys[block-1], got, ok, block-1)
	}
	// Also verify the block-header exact hit for keys[block] ("paz") when
	// candLen == targetLen (midBlock = 1 hits immediately).
	if got, ok, handled := view.findAlphabetKeyFast(keys[block], &sc); !handled || !ok || got != block {
		t.Fatalf("expected exact block-header hit for keys[block], got (%d,%v,%v)", got, ok, handled)
	}
	// Single-block view where block header shares targetLen with target, so
	// the block binary search succeeds and the variable-length inner loop
	// hits the r > 0 && l != targetLen && suffixMayReorder guard.
	innerKeys := [][]byte{
		[]byte("paaaz"), // r=0, mid="aa" (len 2)
		[]byte("paaz"),  // r=1, mid="a"  (len 1)
		[]byte("pabaz"), // r=2, mid="ab" (len 2)
		[]byte("pbaz"),  // r=3, mid="b"  (len 1)
	}
	innerView := buildView(t, innerKeys)
	if got, ok, handled := innerView.findAlphabetKeyFast([]byte("pabaz"), &sc); handled {
		t.Fatalf("expected inner-loop fallback for %q, got (%d,%v,true)", "pabaz", got, ok)
	}
	// Single-byte suffix equal to alphabet[0] ("a") cannot reorder prefix-related lengths.
	// Keep middle length <= 32 (findAlphabetKeyFast's fast-path cap).
	singleKeys := make([][]byte, 0, 34)
	singleKeys = append(singleKeys, []byte("pa"))
	for i := 1; i <= 32; i++ {
		k := make([]byte, 0, 1+i+1)
		k = append(k, 'p')
		for j := 0; j < i; j++ {
			k = append(k, 'a')
		}
		k = append(k, 'a')
		singleKeys = append(singleKeys, k)
	}
	// Add one 'b' key so alphabet is {'a','b'} and suffix is "a".
	singleKeys = append(singleKeys, []byte("pba"))
	singleView := buildView(t, singleKeys)
	for i, k := range singleKeys {
		got, ok, handled := singleView.findAlphabetKeyFast(k, &sc)
		if !handled || !ok || got != i {
			t.Fatalf("single-byte suffix key[%d]=%q: got (%d,%v,%v), want (%d,true,true)", i, k, got, ok, handled, i)
		}
	}
}

func TestProjectPointFieldsParityAndFallbacks(t *testing.T) {
	const n = 128
	recs := make([]CommonPrimaryLeafRecord, n)
	for i := 0; i < n; i++ {
		b := "false"
		if i%2 == 0 {
			b = "true"
		}
		recs[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "r%04d", i),
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"id":%d,"score":%d,"name":"u%d","flag":%s,"empty":null}`, i, i*10+3, i, b)},
		}
	}
	view := compactProjectionTestView(t, recs)

	var sc CompactPointScratch
	var vals [5]CompactPointValue
	proj := []string{"score", "name", "flag", "empty", "missing"}
	for i := 0; i < n; i += 7 {
		wv, wOK, sup := view.ProjectPointFields(i, "id", proj, vals[:], &sc)
		if !sup || !wOK {
			t.Fatalf("row %d: whereFound=%v supported=%v", i, wOK, sup)
		}
		if wv.Kind != CompactPointInt64 || wv.IntVal != int64(i) {
			t.Fatalf("row %d: id=%+v", i, wv)
		}
		if vals[0].Kind != CompactPointInt64 || vals[0].IntVal != int64(i*10+3) {
			t.Fatalf("row %d: score=%+v", i, vals[0])
		}
		wantName := fmt.Sprintf("u%d", i)
		if vals[1].Kind != CompactPointString || string(vals[1].Text) != wantName {
			t.Fatalf("row %d: name=%+v want %q", i, vals[1], wantName)
		}
		if vals[2].Kind != CompactPointBool || vals[2].BoolVal != (i%2 == 0) {
			t.Fatalf("row %d: flag=%+v", i, vals[2])
		}
		if vals[3].Kind != CompactPointNull {
			t.Fatalf("row %d: empty=%+v", i, vals[3])
		}
		if vals[4].Kind != CompactPointMissing {
			t.Fatalf("row %d: missing=%+v", i, vals[4])
		}
	}
	// Repeat projection with cached field mapping and confirm parity.
	wv, wOK, sup := view.ProjectPointFields(42, "id", proj, vals[:], &sc)
	if !sup || !wOK || wv.IntVal != 42 || vals[0].IntVal != 423 || string(vals[1].Text) != "u42" {
		t.Fatalf("cached repeat mismatch: wv=%+v vals=%+v sup=%v wOK=%v", wv, vals, sup, wOK)
	}
	// Missing whereKey on single-shape leaf returns whereFound=false, supported=true.
	if _, wOK, sup := view.ProjectPointFields(0, "nonexistent", proj[:1], vals[:1], &sc); !sup || wOK {
		t.Fatalf("missing whereKey: whereFound=%v supported=%v", wOK, sup)
	}
	// Warm zero-alloc gate (cached projection mapping).
	if allocs := testing.AllocsPerRun(200, func() {
		_, wOK, sup := view.ProjectPointFields(42, "id", proj, vals[:], &sc)
		if !sup || !wOK {
			t.Fatalf("whereFound=%v supported=%v", wOK, sup)
		}
	}); allocs != 0 {
		t.Fatalf("ProjectPointFields allocated %.2f allocs/run", allocs)
	}

	// Escaped string declines cleanly.
	escRecs := []CommonPrimaryLeafRecord{
		{Key: []byte("a"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":1,"s":"hi\nworld"}`)}},
		{Key: []byte("b"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":2,"s":"ok"}`)}},
	}
	vEsc := compactProjectionTestView(t, escRecs)
	if _, _, sup := vEsc.ProjectPointFields(0, "id", []string{"s"}, vals[:1], &sc); sup {
		t.Fatalf("expected escaped string to fall back")
	}

	// Float declines cleanly.
	fltRecs := []CommonPrimaryLeafRecord{
		{Key: []byte("a"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":1,"x":1.5}`)}},
		{Key: []byte("b"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":2,"x":2.5}`)}},
	}
	vFlt := compactProjectionTestView(t, fltRecs)
	if _, _, sup := vFlt.ProjectPointFields(0, "id", []string{"x"}, vals[:1], &sc); sup {
		t.Fatalf("expected float to fall back")
	}

	// Multi-shape leaf declines cleanly.
	multiRecs := []CommonPrimaryLeafRecord{
		{Key: []byte("a"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":1,"a":1}`)}},
		{Key: []byte("b"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":2,"b":2}`)}},
	}
	vMulti := compactProjectionTestView(t, multiRecs)
	if _, _, sup := vMulti.ProjectPointFields(0, "id", []string{"a"}, vals[:1], &sc); sup {
		t.Fatalf("expected multi-shape leaf to fall back")
	}

	// Nested object declines cleanly.
	nestRecs := []CommonPrimaryLeafRecord{
		{Key: []byte("a"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":1,"obj":{"x":1}}`)}},
		{Key: []byte("b"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":2,"obj":{"x":2}}`)}},
	}
	vNest := compactProjectionTestView(t, nestRecs)
	if _, _, sup := vNest.ProjectPointFields(0, "id", []string{"obj"}, vals[:1], &sc); sup {
		t.Fatalf("expected nested object leaf to fall back")
	}

	// Negative zero declines cleanly.
	negZeroRecs := []CommonPrimaryLeafRecord{
		{Key: []byte("a"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":1,"x":-0}`)}},
		{Key: []byte("b"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"id":2,"x":0}`)}},
	}
	vNegZero := compactProjectionTestView(t, negZeroRecs)
	if _, _, sup := vNegZero.ProjectPointFields(0, "id", []string{"x"}, vals[:1], &sc); sup {
		t.Fatalf("expected -0 to fall back")
	}
}

// TestProjectPointFieldsWithoutWhere projects rows without a WHERE column, for
// leaves of one shape with and without literal members and for two shapes.
func TestProjectPointFieldsWithoutWhere(t *testing.T) {
	for name, format := range map[string][2]string{
		"holes":   {`{"id":%d,"s":"v%d","n":%d}`, `{"id":%d,"s":"v%d","n":%d}`},
		"literal": {`{"id":%d,"s":"v%d","z":null,"n":%d}`, `{"id":%d,"s":"v%d","z":null,"n":%d}`},
		"shapes":  {`{"id":%d,"s":"v%d","n":%d}`, `{"id":%d,"s":"v%d","n":%d,"x":true}`},
	} {
		t.Run(name, func(t *testing.T) {
			const n = 100
			records := make([]CommonPrimaryLeafRecord, n)
			for i := range records {
				records[i] = CommonPrimaryLeafRecord{
					Key:   fmt.Appendf(nil, "k%04d", i),
					Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, format[i%2], i, i*7%31, i*i%53)},
				}
			}
			v := compactProjectionTestView(t, records)
			var sc CompactPointScratch
			dst := make([]CompactPointValue, 3)
			// Two passes: the second one finds the template resolved.
			for range 2 {
				for i := range n {
					clear(dst)
					_, found, ok := v.ProjectPointFields(i, "", []string{"n", "absent", "s"}, dst, &sc)
					if !found || !ok || dst[0].IntVal != int64(i*i%53) || dst[0].Kind != CompactPointInt64 ||
						dst[1].Kind != CompactPointMissing || string(dst[2].Text) != fmt.Sprintf("v%d", i*7%31) {
						t.Fatalf("row %d = %+v found %v supported %v", i, dst, found, ok)
					}
				}
			}
		})
	}
}

func TestFrontLowerBoundFastSWARWindowsAndPrefixInt(t *testing.T) {
	// Exercise front-coded suffix=2 (3-row SWAR window) and suffix=1 (4-row SWAR window)
	// plus matched==14 / matched>=15 boundary transitions.
	for _, tc := range []struct {
		name string
		key  func(i int) []byte
	}{
		{"suffix2_pair", func(i int) []byte { return []byte{'k', 'e', 'y', ':', byte(1 + i/100), byte(i % 100), 0} }},
		{"suffix1_wide", func(i int) []byte { return []byte{0x80, 0x01, 0x02, 0x03, byte('a' + (i / 60)), byte(1 + (i % 60))} }},
		{"matched14_15", func(i int) []byte { return fmt.Appendf(nil, "0123456789abcd:%03d", i) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const n = 200
			recs := make([]CommonPrimaryLeafRecord, n)
			for i := range n {
				recs[i] = CommonPrimaryLeafRecord{
					Key:   tc.key(i),
					Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"code":"ent-%06d","grp":%d,"ts":%d}`, i, i%8, 1700000000+i*10)},
				}
			}
			view := compactProjectionTestView(t, recs)
			var sc CompactPointScratch
			for i := range n {
				wantRank, wantOK := view.FindKey(recs[i].Key)
				gotRank, gotOK := view.FindKeyPointScratch(recs[i].Key, &sc)
				if gotRank != wantRank || gotOK != wantOK {
					t.Fatalf("hit %d: got (%d,%v) want (%d,%v)", i, gotRank, gotOK, wantRank, wantOK)
				}
				miss := append(append([]byte(nil), recs[i].Key...), 'z')
				wantRank, wantOK = view.FindKey(miss)
				gotRank, gotOK = view.FindKeyPointScratch(miss, &sc)
				if gotRank != wantRank || gotOK != wantOK {
					t.Fatalf("miss %d: got (%d,%v) want (%d,%v)", i, gotRank, gotOK, wantRank, wantOK)
				}
			}
			// Duplicate projKeys + whereKey == projKey + missing projKey.
			proj := []string{"missing", "code", "ts", "code", "grp"}
			var dst [5]CompactPointValue
			for i := 0; i < n; i += 11 {
				wv, wf, sup := view.ProjectPointFields(i, "code", proj, dst[:], &sc)
				wantCode := fmt.Sprintf("ent-%06d", i)
				if !sup || !wf || wv.Kind != CompactPointString || string(wv.Text) != wantCode {
					t.Fatalf("row %d where=%+v wf=%v sup=%v", i, wv, wf, sup)
				}
				if dst[0].Kind != CompactPointMissing ||
					dst[1].Kind != CompactPointString || string(dst[1].Text) != wantCode ||
					dst[2].Kind != CompactPointInt64 || dst[2].IntVal != int64(1700000000+i*10) ||
					dst[3].Kind != CompactPointString || string(dst[3].Text) != wantCode ||
					dst[4].Kind != CompactPointInt64 || dst[4].IntVal != int64(i%8) {
					t.Fatalf("row %d dst=%+v", i, dst)
				}
			}
		})
	}
}

func TestCmpAlphabetWordUnalignedSpanningNineBytes(t *testing.T) {
	// 12 symbols * 5 bits = 60 bits: when bitPos&7 >= 5, the encoded key spans
	// 9 bytes and cannot be extracted with a single shifted Uint64 load.
	const (
		targetLen = 12
		symWidth  = 5
		alphaLen  = uint64(20)
		symMask   = uint64((1 << symWidth) - 1)
		wordMask  = (uint64(1) << (targetLen * symWidth)) - 1
	)
	codes := [targetLen]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 17}
	var targetWord uint64
	for i, c := range codes {
		targetWord |= uint64(c) << uint(i*symWidth)
	}
	for bitOff := range 8 {
		data := make([]byte, 12)
		for i, c := range codes {
			pos := bitOff + i*symWidth
			for b := range symWidth {
				if (c>>uint(b))&1 != 0 {
					data[(pos+b)>>3] |= 1 << uint((pos+b)&7)
				}
			}
		}
		cmp, valid := cmpAlphabetWord(data, len(data)*8, bitOff, targetLen, symWidth, uint(symWidth), symMask, alphaLen, wordMask, targetWord, codes[:])
		if !valid || cmp != 0 {
			t.Fatalf("bitOff=%d exact: got (%d,%v), want (0,true)", bitOff, cmp, valid)
		}
		smaller := codes
		smaller[targetLen-1] = 1
		var smallerWord uint64
		for i, c := range smaller {
			smallerWord |= uint64(c) << uint(i*symWidth)
		}
		cmp, valid = cmpAlphabetWord(data, len(data)*8, bitOff, targetLen, symWidth, uint(symWidth), symMask, alphaLen, wordMask, smallerWord, smaller[:])
		if !valid || cmp != 1 {
			t.Fatalf("bitOff=%d cand>target: got (%d,%v), want (1,true)", bitOff, cmp, valid)
		}
	}
}
