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
