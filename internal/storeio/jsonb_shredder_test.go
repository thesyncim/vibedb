package storeio

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
)

func makeRealisticJSONBCorpus(n int) [][]byte {
	rng := rand.New(rand.NewPCG(0x564A5331, 0x20261223))
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1", "sa-east-1"}
	tiers := []string{"free", "pro", "team", "enterprise"}
	docs := make([][]byte, n)
	for i := range n {
		var buf bytes.Buffer
		buf.WriteByte('{')
		fmt.Fprintf(&buf, `"score":%d`, (i*17+rng.IntN(100))%1000)
		fmt.Fprintf(&buf, `,"region":%q`, regions[i%len(regions)])
		fmt.Fprintf(&buf, `,"tier":%q`, tiers[i%len(tiers)])
		fmt.Fprintf(&buf, `,"active":%t`, i%3 != 0)
		fmt.Fprintf(&buf, `,"latency_ms":%.2f`, float64(10+rng.IntN(5000))/100.0)
		// Explicit JSON null vs absent key:
		// - i%10 == 0 -> explicit {"note": null}
		// - i%10 == 1..6 -> {"note": "..."}
		// - i%10 == 7..9 -> absent
		switch i % 10 {
		case 0:
			buf.WriteString(`,"note":null`)
		case 1, 2, 3, 4, 5, 6:
			fmt.Fprintf(&buf, `,"note":"evt_%d"`, i%64)
		}
		// Rare tail keys (residual JSONB).
		if i%25 == 0 {
			fmt.Fprintf(&buf, `,"debug_id":"dbg_%d"`, i)
		}
		if i%50 == 0 {
			buf.WriteString(`,"meta":{"ver":2,"flags":[1,3]}`)
		}
		buf.WriteByte('}')
		cp := make([]byte, buf.Len())
		copy(cp, buf.Bytes())
		docs[i] = cp
	}
	return docs
}

func TestJSONBShredderRoundTripAndPGNullSemantics(t *testing.T) {
	docs := makeRealisticJSONBCorpus(2048)
	// Add tricky edge cases: empty object, escaped string, type conflict on score, explicit null.
	docs[0] = []byte(`{}`)
	docs[1] = []byte(`{"score":"high","region":"eu-central-1","tier":"pro","active":false,"latency_ms":1.25,"note":"line1\n\"quoted\""}`)
	docs[2] = []byte(`{"score":999,"region":"us-east-1","tier":"enterprise","active":true,"latency_ms":-0.5,"note":null}`)
	docs[3] = []byte(`{"score":50,"region":"us-east-1","tier":"free","active":true,"latency_ms":0}`)

	var sc ShredScratch
	prof, err := ProfileJSONBBatch(docs, ShredOptions{MinPresence: 0.5, MinTypePurity: 0.85}, nil, &sc)
	if err != nil {
		t.Fatalf("ProfileJSONBBatch: %v", err)
	}
	if len(prof.Cols) < 5 {
		t.Fatalf("expected >=5 shredded columns, got %d (%+v)", len(prof.Cols), prof.Cols)
	}

	frame, err := EncodeShreddedJSONBInto(nil, docs, prof.Cols, &sc)
	if err != nil {
		t.Fatalf("EncodeShreddedJSONBInto: %v", err)
	}

	var view ShredView
	if err := OpenShredViewInto(frame, &view); err != nil {
		t.Fatalf("OpenShredViewInto: %v", err)
	}

	// 1. Lossless JSON reconstruction parity for every row.
	recData, recSpans, err := view.ReconstructAllInto(nil, nil, &sc)
	if err != nil {
		t.Fatalf("ReconstructAllInto: %v", err)
	}
	for i := range docs {
		var want, got map[string]any
		if err := json.Unmarshal(docs[i], &want); err != nil {
			t.Fatalf("orig unmarshal %d: %v", i, err)
		}
		gotJSON := recData[recSpans[i].Start:recSpans[i].End]
		if err := json.Unmarshal(gotJSON, &got); err != nil {
			t.Fatalf("got unmarshal %d (%s): %v", i, gotJSON, err)
		}
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("row %d mismatch:\nwant=%s\ngot =%s", i, docs[i], gotJSON)
		}
	}

	// Also verify single-row ReconstructRowInto on edge rows.
	for _, r := range []int{0, 1, 2, 3, 50, 2047} {
		out, err := view.ReconstructRowInto(nil, r, &sc)
		if err != nil {
			t.Fatalf("ReconstructRowInto(%d): %v", r, err)
		}
		var want, got map[string]any
		_ = json.Unmarshal(docs[r], &want)
		_ = json.Unmarshal(out, &got)
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("ReconstructRowInto(%d) mismatch:\nwant=%s\ngot =%s", r, docs[r], out)
		}
	}

	// 2. Exact PG JSON `attrs ? 'note'` semantics (explicit null == TRUE, absent == FALSE).
	gotHasNote, err := view.HasKeyInto(nil, []byte("note"), &sc)
	if err != nil {
		t.Fatalf("HasKeyInto(note): %v", err)
	}
	var wantHasNote []uint32
	for i, d := range docs {
		var m map[string]any
		_ = json.Unmarshal(d, &m)
		if _, ok := m["note"]; ok {
			wantHasNote = append(wantHasNote, uint32(i))
		}
	}
	if !slices.Equal(gotHasNote, wantHasNote) {
		t.Fatalf("HasKeyInto(note) mismatch: got=%d want=%d", len(gotHasNote), len(wantHasNote))
	}
	cntNote, err := view.CountHasKey([]byte("note"), &sc)
	if err != nil || cntNote != len(wantHasNote) {
		t.Fatalf("CountHasKey(note) = (%d,%v), want %d", cntNote, err, len(wantHasNote))
	}

	// Verify fallback key `score` (row 1 has string "high" in residual).
	gotHasScore, err := view.HasKeyInto(nil, []byte("score"), &sc)
	if err != nil {
		t.Fatalf("HasKeyInto(score): %v", err)
	}
	if !slices.Contains(gotHasScore, 1) || slices.Contains(gotHasScore, 0) {
		t.Fatalf("fallback key presence wrong for rows 0/1")
	}

	// 3. `attrs->>'k'` returns found=false for explicit null and absent.
	if _, ok, err := view.ExtractTextInto(2, []byte("note"), nil, &sc); err != nil || ok {
		t.Fatalf("ExtractTextInto(row=2 null note) = ok=%v err=%v, want false", ok, err)
	}
	if txt, ok, err := view.ExtractTextInto(1, []byte("note"), nil, &sc); err != nil || !ok || string(txt) != "line1\n\"quoted\"" {
		t.Fatalf("ExtractTextInto(row=1 escaped note) = (%q,%v,%v)", txt, ok, err)
	}
	if txt, ok, err := view.ExtractTextInto(1, []byte("score"), nil, &sc); err != nil || !ok || string(txt) != "high" {
		t.Fatalf("ExtractTextInto(row=1 conflict score) = (%q,%v,%v)", txt, ok, err)
	}
	if txt, ok, err := view.ExtractTextInto(2, []byte("score"), nil, &sc); err != nil || !ok || string(txt) != "999" {
		t.Fatalf("ExtractTextInto(row=2 int score) = (%q,%v,%v)", txt, ok, err)
	}

	// 4. `(attrs->>'score')::int > 900` filter parity.
	gotScoreGT, err := view.FilterIntInto(nil, []byte("score"), CascadeOpGt, 900, 0, &sc)
	if err != nil {
		t.Fatalf("FilterIntInto: %v", err)
	}
	var wantScoreGT []uint32
	for i, d := range docs {
		var m map[string]any
		_ = json.Unmarshal(d, &m)
		if v, ok := m["score"].(float64); ok && int64(v) > 900 {
			wantScoreGT = append(wantScoreGT, uint32(i))
		}
	}
	if !slices.Equal(gotScoreGT, wantScoreGT) {
		t.Fatalf("FilterIntInto(>900) got=%d want=%d", len(gotScoreGT), len(wantScoreGT))
	}

	// 5. `attrs @> '{"note":null}'`, single-key KV, and multi-key object containment.
	gotNullNote, err := view.ContainsKVInto(nil, []byte("note"), []byte("null"), &sc)
	if err != nil {
		t.Fatalf("ContainsKVInto(note:null): %v", err)
	}
	var wantNullNote []uint32
	for i, d := range docs {
		var m map[string]any
		_ = json.Unmarshal(d, &m)
		if v, ok := m["note"]; ok && v == nil {
			wantNullNote = append(wantNullNote, uint32(i))
		}
	}
	if !slices.Equal(gotNullNote, wantNullNote) {
		t.Fatalf("ContainsKVInto(note:null) mismatch: got=%d want=%d", len(gotNullNote), len(wantNullNote))
	}

	gotObj, err := view.ContainsObjectInto(nil, []byte(`{"region":"eu-central-1","tier":"team","active":true}`), &sc)
	if err != nil {
		t.Fatalf("ContainsObjectInto: %v", err)
	}
	var wantObj []uint32
	for i, d := range docs {
		var m map[string]any
		_ = json.Unmarshal(d, &m)
		if m["region"] == "eu-central-1" && m["tier"] == "team" && m["active"] == true {
			wantObj = append(wantObj, uint32(i))
		}
	}
	if !slices.Equal(gotObj, wantObj) {
		t.Fatalf("ContainsObjectInto mismatch: got=%d want=%d", len(gotObj), len(wantObj))
	}

	// Residual-only key containment.
	gotDbg, err := view.ContainsKVInto(nil, []byte("debug_id"), []byte(`"dbg_25"`), &sc)
	if err != nil || !slices.Equal(gotDbg, []uint32{25}) {
		t.Fatalf("ContainsKVInto(debug_id) = (%v,%v), want [25]", gotDbg, err)
	}
}

func TestJSONBShredderFailClosedCorruption(t *testing.T) {
	docs := makeRealisticJSONBCorpus(128)
	var sc ShredScratch
	prof, err := ProfileJSONBBatch(docs, ShredOptions{}, nil, &sc)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := EncodeShreddedJSONBInto(nil, docs, prof.Cols, &sc)
	if err != nil {
		t.Fatal(err)
	}

	var v ShredView
	if err := OpenShredViewInto(frame[:len(frame)-1], &v); err == nil {
		t.Fatal("expected error on truncated frame")
	}
	withTrailing := append(append([]byte(nil), frame...), 0xaa)
	if err := OpenShredViewInto(withTrailing, &v); err == nil {
		t.Fatal("expected error on trailing byte")
	}
	// Flip every offset sample across header, directory, body, and CRC trailer.
	mut := make([]byte, len(frame))
	for _, pos := range []int{0, 4, 5, 6, 8, 12, 16, 20, 24, len(frame) / 2, len(frame) - 1} {
		copy(mut, frame)
		mut[pos] ^= 0x01
		if err := OpenShredViewInto(mut, &v); err == nil {
			t.Fatalf("expected error for bit flip at byte %d", pos)
		}
	}
	// Valid CRC over corrupted colFlags must still fail closed.
	copy(mut, frame)
	mut[5] = 1
	binary.LittleEndian.PutUint32(mut[len(mut)-4:], crc32SumVJS(mut[:len(mut)-4]))
	if err := OpenShredViewInto(mut, &v); err == nil {
		t.Fatal("expected error on non-zero flags with recomputed CRC")
	}
}

func crc32SumVJS(b []byte) uint32 {
	return crc32.Checksum(b, vjsCRCTable)
}

func TestJSONBShredderZeroAllocsWarm(t *testing.T) {
	if vjwRaceEnabled() {
		t.Skip("alloc gates run without -race")
	}
	docs := makeRealisticJSONBCorpus(4096)
	var sc ShredScratch
	var cols []ShredColumnSchema
	prof, err := ProfileJSONBBatch(docs, ShredOptions{}, cols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	cols = prof.Cols
	frame, err := EncodeShreddedJSONBInto(nil, docs, cols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var view ShredView
	if err := OpenShredViewInto(frame, &view); err != nil {
		t.Fatal(err)
	}

	var sel []uint32
	var txt []byte
	keyScore := []byte("score")
	keyNote := []byte("note")
	keyRegion := []byte("region")
	keyActive := []byte("active")
	probe := []byte(`{"region":"eu-central-1","tier":"team","active":true}`)

	check := func(name string, fn func()) {
		t.Helper()
		fn() // warm up
		if a := testing.AllocsPerRun(50, fn); a != 0 {
			t.Fatalf("%s warm allocs=%.2f, want 0", name, a)
		}
	}
	check("ProfileJSONBBatch", func() {
		var err error
		prof, err = ProfileJSONBBatch(docs, ShredOptions{}, cols[:0], &sc)
		if err != nil {
			t.Fatal(err)
		}
		cols = prof.Cols
	})
	check("EncodeShreddedJSONBInto", func() {
		var err error
		frame, err = EncodeShreddedJSONBInto(frame[:0], docs, cols, &sc)
		if err != nil {
			t.Fatal(err)
		}
	})
	check("OpenShredViewInto", func() {
		if err := OpenShredViewInto(frame, &view); err != nil {
			t.Fatal(err)
		}
	})
	check("HasKeyInto", func() {
		var err error
		sel, err = view.HasKeyInto(sel[:0], keyNote, &sc)
		if err != nil {
			t.Fatal(err)
		}
	})
	check("CountHasKey", func() {
		if _, err := view.CountHasKey(keyNote, &sc); err != nil {
			t.Fatal(err)
		}
	})
	check("ExtractTextInto", func() {
		var err error
		txt, _, err = view.ExtractTextInto(42, keyRegion, txt[:0], &sc)
		if err != nil {
			t.Fatal(err)
		}
	})
	check("FilterIntInto", func() {
		var err error
		sel, err = view.FilterIntInto(sel[:0], keyScore, CascadeOpGt, 900, 0, &sc)
		if err != nil {
			t.Fatal(err)
		}
	})
	check("FilterBoolInto", func() {
		var err error
		sel, err = view.FilterBoolInto(sel[:0], keyActive, true, &sc)
		if err != nil {
			t.Fatal(err)
		}
	})
	check("FilterStringInto", func() {
		var err error
		sel, err = view.FilterStringInto(sel[:0], keyRegion, CascadeOpEq, []byte("eu-central-1"), nil, &sc)
		if err != nil {
			t.Fatal(err)
		}
	})
	check("ContainsObjectInto", func() {
		var err error
		sel, err = view.ContainsObjectInto(sel[:0], probe, &sc)
		if err != nil {
			t.Fatal(err)
		}
	})
	check("ReconstructRowInto", func() {
		var err error
		txt, err = view.ReconstructRowInto(txt[:0], 42, &sc)
		if err != nil {
			t.Fatal(err)
		}
	})
}

func BenchmarkJSONBShredder64k(b *testing.B) {
	const rows = 65536
	docs := makeRealisticJSONBCorpus(rows)
	rawBytes := 0
	for _, d := range docs {
		rawBytes += len(d)
	}
	var sc ShredScratch
	var cols []ShredColumnSchema
	prof, err := ProfileJSONBBatch(docs, ShredOptions{}, cols, &sc)
	if err != nil {
		b.Fatal(err)
	}
	cols = prof.Cols
	frame, err := EncodeShreddedJSONBInto(nil, docs, cols, &sc)
	if err != nil {
		b.Fatal(err)
	}
	var view ShredView
	if err := OpenShredViewInto(frame, &view); err != nil {
		b.Fatal(err)
	}
	b.Logf("VJS1 64k rows: raw=%d B (%.2f B/row)  shredded=%d B (%.2f B/row)  ratio=%.2fx  cols=%d",
		rawBytes, float64(rawBytes)/rows, len(frame), float64(len(frame))/rows,
		float64(rawBytes)/float64(len(frame)), view.ColCount())
	for i := range view.ColCount() {
		c := &view.cols[i]
		if c.colType == ShredBool {
			b.Logf("  col[%d] %s type=bool data=%dB", i, c.key, len(c.data))
		} else {
			b.Logf("  col[%d] %s type=%d root=%s inner=%s data=%dB nulls=%v fall=%v",
				i, c.key, c.colType, c.cscView.Scheme(), c.cscView.InnerScheme(), len(c.data), c.hasNulls, c.hasFallback)
		}
	}

	b.Run("profile_64k", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			prof, err = ProfileJSONBBatch(docs, ShredOptions{}, cols[:0], &sc)
			if err != nil {
				b.Fatal(err)
			}
			cols = prof.Cols
		}
	})
	b.Run("has_key_count_vjs1", func(b *testing.B) {
		key := []byte("note")
		b.ReportAllocs()
		for range b.N {
			c, err := view.CountHasKey(key, &sc)
			if err != nil || c == 0 {
				b.Fatal(c, err)
			}
		}
	})
	b.Run("has_key_count_raw", func(b *testing.B) {
		key := []byte("note")
		b.ReportAllocs()
		for range b.N {
			c := 0
			for _, d := range docs {
				if jsonObjectHasKey(d, key, &sc.unescBuf) {
					c++
				}
			}
			if c == 0 {
				b.Fatal("empty")
			}
		}
	})
	b.Run("int_gt_900_vjs1", func(b *testing.B) {
		key := []byte("score")
		var sel []uint32
		sel, err = view.FilterIntInto(sel[:0], key, CascadeOpGt, 900, 0, &sc)
		if err != nil || len(sel) == 0 {
			b.Fatal(len(sel), err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			sel, err = view.FilterIntInto(sel[:0], key, CascadeOpGt, 900, 0, &sc)
			if err != nil || len(sel) == 0 {
				b.Fatal(len(sel), err)
			}
		}
	})
	b.Run("int_gt_900_raw", func(b *testing.B) {
		key := []byte("score")
		var sel []uint32
		b.ReportAllocs()
		for range b.N {
			sel = sel[:0]
			for i, d := range docs {
				sc.unescBuf = sc.unescBuf[:0]
				_ = scanJSONObject(d, func(k, _ []byte, kind jsonValKind, iv int64, _ float64, _ bool, _ []byte) {
					if bytes.Equal(k, key) && kind == jvInt && iv > 900 {
						sel = append(sel, uint32(i))
					}
				}, &sc.unescBuf)
			}
			if len(sel) == 0 {
				b.Fatal("empty")
			}
		}
	})
	b.Run("contains_obj_vjs1", func(b *testing.B) {
		probe := []byte(`{"region":"eu-central-1","tier":"team","active":true}`)
		var sel []uint32
		sel, err = view.ContainsObjectInto(sel[:0], probe, &sc)
		if err != nil || len(sel) == 0 {
			b.Fatal(len(sel), err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			sel, err = view.ContainsObjectInto(sel[:0], probe, &sc)
			if err != nil || len(sel) == 0 {
				b.Fatal(len(sel), err)
			}
		}
	})
	b.Run("contains_obj_raw", func(b *testing.B) {
		var sel []uint32
		b.ReportAllocs()
		for range b.N {
			sel = sel[:0]
			for i, d := range docs {
				sc.unescBuf = sc.unescBuf[:0]
				mReg, mTier, mAct := false, false, false
				_ = scanJSONObject(d, func(k, _ []byte, kind jsonValKind, _ int64, _ float64, bv bool, sv []byte) {
					switch string(k) {
					case "region":
						mReg = kind == jvString && string(sv) == "eu-central-1"
					case "tier":
						mTier = kind == jvString && string(sv) == "team"
					case "active":
						mAct = kind == jvBool && bv
					}
				}, &sc.unescBuf)
				if mReg && mTier && mAct {
					sel = append(sel, uint32(i))
				}
			}
			if len(sel) == 0 {
				b.Fatal("empty")
			}
		}
	})
}
