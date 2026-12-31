package storeio

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
)

func buildTestCompactStripe(t testing.TB, keys []string, docs []string) CompactPrimaryStripeView {
	t.Helper()
	recs := make([]CommonPrimaryLeafRecord, len(keys))
	for i := range keys {
		recs[i] = CommonPrimaryLeafRecord{
			Key:   []byte(keys[i]),
			Value: CommonPrimaryLeafValue{Inline: []byte(docs[i])},
		}
	}
	_, view := buildCompactPrimaryTestStripeView(t, recs, 1)
	return view
}

func TestMaskProjectColumnsParityWideMultiShape(t *testing.T) {
	const rows = 120
	keys := make([]string, rows)
	docs := make([]string, rows)
	for i := range rows {
		keys[i] = fmt.Sprintf("evt-%08d", i+1)
		parent := "null"
		if i%3 == 0 {
			parent = fmt.Sprintf(`"evt-%08d"`, i)
		}
		deleted := "null"
		if i%11 == 0 {
			deleted = fmt.Sprintf("%d", 1700000000000+int64(i)*100)
		}
		attrs := fmt.Sprintf(`{"priority":"normal","seq":%d}`, i)
		if i%5 == 0 {
			attrs = fmt.Sprintf(`{"priority":"high","category":"alert","seq":%d}`, i)
		}
		docs[i] = fmt.Sprintf(
			`{"tenant_id":1,"event_id":"evt-%08d","entity_id":"ent-%06d","account_id":"acct-%05d","parent_event_id":%s,"kind":"note","body":"status update payload %d repeated text to make the row realistic and wide across unused columns","body_tsv":"'status':1 'update':2 'payload':3","attrs":%s,"attachments":[],"annotation_counts":{"like":1},"reply_count":%d,"pinned":%t,"silent":false,"deleted_at":%s,"created_at":%d,"updated_at":%d}`,
			i+1, i%7, i%19, parent, i, attrs, i%5, i%4 == 0, deleted, 1700000000000+int64(i)*10, 1700000000005+int64(i)*10,
		)
	}

	view := buildTestCompactStripe(t, keys, docs)
	var selected [4]uint64
	for i := range rows {
		if i%2 == 0 || i%7 == 0 {
			selected[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	projKeys := []string{"event_id", "account_id", "created_at", "deleted_at", "pinned", "attrs", "nonexistent_col"}
	var sc MaskProjectScratch
	nRows, ok, err := view.ExtractMaskColumnsInto(selected, projKeys, nil, nil, false, &sc)
	if err != nil {
		t.Fatalf("ExtractMaskColumnsInto: %v", err)
	}
	if !ok {
		t.Fatal("expected allProjected=true on wide multi-shape stripe")
	}

	wantIdx := 0
	var wantDocs []map[string]any
	for i := range rows {
		if selected[i>>6]&(uint64(1)<<uint(i&63)) == 0 {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(docs[i]), &m); err != nil {
			t.Fatal(err)
		}
		wantDocs = append(wantDocs, m)
		if got := string(sc.Key(wantIdx)); got != keys[i] {
			t.Fatalf("row %d key = %q, want %q", wantIdx, got, keys[i])
		}
		for ci, pk := range projKeys {
			got := sc.Col(ci, wantIdx)
			wantVal, exists := m[pk]
			switch {
			case !exists:
				if got.Kind != CompactPointMissing {
					t.Fatalf("row %d col %s: got kind %d, want Missing", wantIdx, pk, got.Kind)
				}
			case wantVal == nil:
				if got.Kind != CompactPointNull {
					t.Fatalf("row %d col %s: got kind %d, want Null", wantIdx, pk, got.Kind)
				}
			case pk == "attrs":
				if got.Kind != CompactPointRaw {
					t.Fatalf("row %d col %s: got kind %d, want Raw", wantIdx, pk, got.Kind)
				}
				var gotM map[string]any
				if err := json.Unmarshal(got.Raw, &gotM); err != nil {
					t.Fatalf("row %d attrs unmarshal %q: %v", wantIdx, got.Raw, err)
				}
				if fmt.Sprintf("%v", gotM) != fmt.Sprintf("%v", wantVal) {
					t.Fatalf("row %d attrs mismatch: got %v want %v", wantIdx, gotM, wantVal)
				}
			default:
				switch w := wantVal.(type) {
				case string:
					if got.Kind != CompactPointString || string(got.Text) != w {
						t.Fatalf("row %d col %s: got (%d,%q), want %q", wantIdx, pk, got.Kind, got.Text, w)
					}
				case float64:
					if got.Kind != CompactPointInt64 || got.IntVal != int64(w) {
						t.Fatalf("row %d col %s: got (%d,%d), want %d", wantIdx, pk, got.Kind, got.IntVal, int64(w))
					}
				case bool:
					if got.Kind != CompactPointBool || got.BoolVal != w {
						t.Fatalf("row %d col %s: got (%d,%t), want %t", wantIdx, pk, got.Kind, got.BoolVal, w)
					}
				}
			}
		}
		wantIdx++
	}
	if nRows != len(wantDocs) {
		t.Fatalf("nRows = %d, want %d", nRows, len(wantDocs))
	}

	// Verify key bounds pruning.
	nBounded, ok, err := view.ExtractMaskColumnsInto(selected, projKeys, []byte("evt-00000020"), []byte("evt-00000060"), true, &sc)
	if err != nil || !ok {
		t.Fatalf("bounded extract: ok=%t err=%v", ok, err)
	}
	for ri := range nBounded {
		k := sc.Key(ri)
		if bytes.Compare(k, []byte("evt-00000020")) <= 0 || bytes.Compare(k, []byte("evt-00000060")) >= 0 {
			t.Fatalf("key %q out of (0020, 0060)", k)
		}
	}

	// Verify warm 0.00 allocs/run.
	allocs := testing.AllocsPerRun(200, func() {
		n, ok, err := view.ExtractMaskColumnsInto(selected, projKeys, nil, nil, false, &sc)
		if err != nil || !ok || n != wantIdx {
			t.Fatalf("warm call failed: n=%d ok=%t err=%v", n, ok, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm ExtractMaskColumnsInto allocs/run = %.2f, want 0", allocs)
	}
}

func TestMaskProjectColumnsDeclinesEscapedAndNestedStringSafely(t *testing.T) {
	keys := []string{"k1", "k2"}
	docs := []string{
		`{"id":1,"name":"plain","note":"hello \"quoted\""}`,
		`{"id":2,"name":"clean","note":"ok"}`,
	}
	view := buildTestCompactStripe(t, keys, docs)
	var selected [4]uint64
	selected[0] = 0b11
	var sc MaskProjectScratch
	_, ok, err := view.ExtractMaskColumnsInto(selected, []string{"id", "note"}, nil, nil, false, &sc)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if ok {
		t.Fatal("expected clean fallback (allProjected=false) for escaped string value")
	}
}

func BenchmarkMaskProjectVsVisitSelectedPostingRows(b *testing.B) {
	const rows = 128
	keys := make([]string, rows)
	docs := make([]string, rows)
	for i := range rows {
		keys[i] = fmt.Sprintf("evt-%08d", i+1)
		docs[i] = fmt.Sprintf(
			`{"tenant_id":1,"event_id":"evt-%08d","entity_id":"ent-000020","account_id":"acct-%05d","parent_event_id":null,"kind":"note","body":"scheduled maintenance window completed for shard group %d with latency metrics nominal across primary and standby replicas and checkpoint queue drained cleanly before traffic ramp","body_tsv":"'scheduled':1 'maintenance':2 'window':3 'completed':4 'shard':5 'group':6 'latency':7 'metrics':8","attrs":{"priority":"normal","source":"api","seq":%d},"attachments":[],"annotation_counts":{"like":1},"reply_count":%d,"pinned":%t,"silent":false,"deleted_at":null,"created_at":%d,"updated_at":%d}`,
			i+1, i%32, i%32, i, i%5, i%9 == 0, 1700000000000+int64(i)*10, 1700000000004+int64(i)*10,
		)
	}
	view := buildTestCompactStripe(b, keys, docs)
	var selected [4]uint64
	for i := range rows {
		if i%4 == 0 {
			selected[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	projKeys := []string{"event_id", "account_id", "kind", "created_at", "deleted_at"}
	var sc MaskProjectScratch
	var rawScratch []byte
	b.Run("MaskProject_5of17", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for i := 0; i < b.N; i++ {
			n, ok, err := view.ExtractMaskColumnsInto(selected, projKeys, nil, nil, false, &sc)
			if err != nil || !ok {
				b.Fatalf("n=%d ok=%t err=%v", n, ok, err)
			}
			for ri := range n {
				sink += sc.Col(3, ri).IntVal
			}
		}
		_ = sink
	})
	b.Run("VisitSelectedPostingRows_FullJSON", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			var err error
			rawScratch, err = view.VisitSelectedPostingRows(selected, rawScratch[:0], func(_ uint8, _, raw []byte, _ bool) error {
				sink += len(raw)
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
		_ = sink
	})
}

func TestMaskProjectSubfieldsAndCacheInvalidation(t *testing.T) {
	const rows = 40
	keys := make([]string, rows)
	docs := make([]string, rows)
	for i := range rows {
		keys[i] = fmt.Sprintf("ev-%06d", i)
		switch i % 4 {
		case 0:
			// Static literal priority="normal" inside nested attrs.
			docs[i] = fmt.Sprintf(`{"id":%q,"kind":"a","flag":true,"attrs":{"priority":"normal","seq":%d}}`, keys[i], i)
		case 1:
			// Static literal priority="high" inside nested attrs with nested decoy key.
			docs[i] = fmt.Sprintf(`{"id":%q,"kind":"b","flag":false,"attrs":{"meta":{"priority":"normal"},"priority":"high","seq":%d}}`, keys[i], i)
		case 2:
			// Missing priority key inside attrs.
			docs[i] = fmt.Sprintf(`{"id":%q,"kind":"a","flag":true,"attrs":{"other":"x","seq":%d}}`, keys[i], i)
		default:
			// Duplicate priority key must fall back cleanly to raw JSON.
			docs[i] = fmt.Sprintf(`{"id":%q,"kind":"c","flag":false,"attrs":{"priority":"normal","priority":"high","seq":%d}}`, keys[i], i)
		}
	}
	view := buildTestCompactStripe(t, keys, docs)
	var selected [4]uint64
	selected[0] = (uint64(1) << rows) - 1
	projKeys := []string{"id", "kind", "flag", "attrs"}
	var sc MaskProjectScratch

	// First run with Subfields extracting attrs.priority.
	sc.SetSubfields([]MaskSubfieldSpec{{ColIdx: 3, SubKey: "priority"}})
	n, ok, err := view.ExtractMaskColumnsInto(selected, projKeys, nil, nil, false, &sc)
	if err != nil || !ok || n != rows {
		t.Fatalf("subfield extract failed: n=%d ok=%t err=%v", n, ok, err)
	}
	for ri := range n {
		got := sc.Col(3, ri)
		switch ri % 4 {
		case 0:
			if got.Kind != CompactPointString && got.Kind != CompactPointRaw {
				t.Fatalf("row %d: unexpected kind %v", ri, got.Kind)
			}
			if got.Kind == CompactPointString && string(got.Text) != "normal" {
				t.Fatalf("row %d: got %q, want normal", ri, got.Text)
			}
		case 1:
			if got.Kind != CompactPointString && got.Kind != CompactPointRaw {
				t.Fatalf("row %d: unexpected kind %v", ri, got.Kind)
			}
			if got.Kind == CompactPointString && string(got.Text) != "high" {
				t.Fatalf("row %d: got %q, want high", ri, got.Text)
			}
		case 2:
			if got.Kind != CompactPointMissing {
				t.Fatalf("row %d: got kind %v, want Missing", ri, got.Kind)
			}
		case 3:
			if got.Kind != CompactPointRaw {
				t.Fatalf("row %d: duplicate key must fall back to Raw, got kind %v", ri, got.Kind)
			}
		}
	}

	// Clearing subfields must invalidate the cached template plan and return full attrs JSON.
	sc.SetSubfields(nil)
	n, ok, err = view.ExtractMaskColumnsInto(selected, projKeys, nil, nil, false, &sc)
	if err != nil || !ok || n != rows {
		t.Fatalf("full extract failed: n=%d ok=%t err=%v", n, ok, err)
	}
	for ri := range n {
		got := sc.Col(3, ri)
		if got.Kind != CompactPointRaw || len(got.Raw) == 0 || got.Raw[0] != '{' {
			t.Fatalf("row %d after SetSubfields(nil): expected raw object, got kind=%v raw=%q", ri, got.Kind, got.Raw)
		}
	}
	// Verify dictionary cache also decodes kind/flag accurately without copying bools.
	for ri := range n {
		wantFlag := ri%4 == 0 || ri%4 == 2
		gotFlag := sc.Col(2, ri)
		if gotFlag.Kind != CompactPointBool || gotFlag.BoolVal != wantFlag {
			t.Fatalf("row %d flag: got %+v, want %t", ri, gotFlag, wantFlag)
		}
	}
}

func maskTemplateFixture(t testing.TB) CompactPrimaryStripeView {
	t.Helper()
	const n = 64
	keys, docs := make([]string, n), make([]string, n)
	for i := range n {
		keys[i] = fmt.Sprintf("key-%02d", i)
		if i%2 == 0 {
			docs[i] = fmt.Sprintf(`{"id":%d}`, i)
		} else {
			docs[i] = fmt.Sprintf(`{"extra":%d,"id":%d}`, i+100, i)
		}
	}
	v := buildTestCompactStripe(t, keys, docs)
	if v.shapeCount != 2 || v.hasUnion {
		t.Fatalf("unexpected test shapes %d, union %v", v.shapeCount, v.hasUnion)
	}
	return v
}

func TestMaskProjectPinsCurrentTemplates(t *testing.T) {
	v := maskTemplateFixture(t)
	var sc MaskProjectScratch
	keys := []string{"id"}
	if n, ok, err := v.ExtractMaskColumnsInto([4]uint64{1}, keys, nil, nil, false, &sc); n != 1 || !ok || err != nil {
		t.Fatalf("warm first shape: %d %v %v", n, ok, err)
	}
	// Reproduce a full ring whose next victim is the first shape. Row 0
	// hits that slot, then row 1 misses before the column decoder starts.
	sc.cacheNext = int(sc.shapeTplIdx[v.rowShape(0)])
	n, ok, err := v.ExtractMaskColumnsInto([4]uint64{^uint64(0)}, keys, nil, nil, false, &sc)
	if n != v.Len() || !ok || err != nil {
		t.Fatalf("project both shapes: %d %v %v", n, ok, err)
	}
	for i := range n {
		if val := sc.Col(0, i); val.Kind != CompactPointInt64 || val.IntVal != int64(i) {
			t.Fatalf("row %d: %+v", i, val)
		}
	}
}

func BenchmarkMaskProjectMetadata(b *testing.B) {
	v := maskTemplateFixture(b)
	keys := []string{"id"}
	for _, cold := range []bool{true, false} {
		name := "warm"
		if cold {
			name = "first"
		}
		b.Run(name, func(b *testing.B) {
			var sc MaskProjectScratch
			project := func() {
				n, ok, err := v.ExtractMaskColumnsSkipKeys([4]uint64{^uint64(0)}, keys, nil, nil, false, true, &sc)
				if n != v.Len() || !ok || err != nil || sc.Col(0, n-1).IntVal != int64(n-1) {
					b.Fatalf("project both shapes: %d %v %v", n, ok, err)
				}
			}
			project()
			b.ReportAllocs()
			for b.Loop() {
				if cold {
					sc = MaskProjectScratch{}
				}
				project()
			}
		})
	}
}

func TestMaskProjectInlineZeroAlloc(t *testing.T) {
	v := maskTemplateFixture(t)
	keys := []string{"id"}
	var sc MaskProjectScratch
	if n := testing.AllocsPerRun(30, func() {
		sc = MaskProjectScratch{}
		got, ok, err := v.ExtractMaskColumnsInto([4]uint64{^uint64(0)}, keys, nil, nil, false, &sc)
		if got != v.Len() || !ok || err != nil || len(sc.Key(0)) != cap(sc.Key(0)) || sc.Col(0, 63).IntVal != 63 {
			t.Fatalf("cold projection rows=%d ok=%v err=%v", got, ok, err)
		}
	}); n != 0 {
		t.Fatalf("cold projection: %.2f allocations", n)
	}
	for _, views := range sc.shapeStreams {
		for _, st := range views[:cap(views)] {
			if st.dict != nil || st.data != nil || st.dictData != nil || st.dictDir != nil {
				t.Fatal("scratch retained a page view")
			}
		}
	}
	for _, ranks := range [][]int{{-1}, {v.Len()}, {5, 2}} {
		if n, ok, err := v.ExtractRowColumns(ranks, keys, &sc); n != 0 || ok || err != nil {
			t.Fatalf("bad ranks %v accepted", ranks)
		}
	}
}

type maskWaitingProjector struct{}

func (maskWaitingProjector) ProjectRow(row []byte, keys []string, dst []CompactPointValue, stride int, text *[]byte) bool {
	start := len(*text)
	*text = append(*text, row[8:]...)
	dst[0] = CompactPointValue{Kind: CompactPointRaw, Raw: (*text)[start:]}
	return true
}

func TestMaskProjectMergeLifetime(t *testing.T) {
	v := maskTemplateFixture(t)
	var sc MaskProjectScratch
	sc.KeepRaw = true
	keys := []string{"id"}
	n, ok, err := v.ExtractMaskColumnsInto([4]uint64{1}, keys, nil, nil, false, &sc)
	if n != 1 || !ok || err != nil {
		t.Fatalf("rows=%d ok=%v err=%v", n, ok, err)
	}
	// A typed leaf has already rendered one non-integer into the text arena.
	sc.waitingText = append(make([]byte, 0, 32), "1.25"...)
	sc.cols[0] = CompactPointValue{Kind: CompactPointRaw, Raw: sc.waitingText}
	rows := []MaskWaitingRow{
		{Slot: 1, Value: []byte("VRT1\x01\x00\x00\x002.25")},
		{Slot: 2, Value: []byte(`{"id":"borrowed"}`)},
	}
	if n, ok := v.MergeMaskWaitingRows(rows, keys, true, maskWaitingProjector{}, &sc); n != 3 || !ok {
		t.Fatalf("merge rows=%d ok=%v", n, ok)
	}
	if string(sc.Col(0, 0).Raw) != "1.25" || string(sc.Col(0, 1).Raw) != "2.25" || string(sc.Col(0, 2).Text) != "borrowed" {
		t.Fatalf("unexpected merged cells %+v", sc.cols)
	}
	old := sc.cols
	if _, ok, err := v.ExtractMaskColumnsInto([4]uint64{}, keys, nil, nil, false, &sc); !ok || err != nil {
		t.Fatalf("empty projection ok=%v err=%v", ok, err)
	}
	if old[2].Raw != nil || old[2].Text != nil {
		t.Fatal("scratch retained a waiting row")
	}
}
