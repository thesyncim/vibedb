package storeio

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"
)

func testVRT1BridgeSchema(t testing.TB) *VRT1Schema {
	t.Helper()
	s, err := CompileVRT1Schema([]VRT1ColumnSpec{
		{Name: "id", Kind: VRT1ColInt64},
		{Name: "score", Kind: VRT1ColFloat64},
		{Name: "active", Kind: VRT1ColBool},
		{Name: "region", Kind: VRT1ColText},
		{Name: "ts", Kind: VRT1ColTimestamp},
		{Name: "uid", Kind: VRT1ColUUID},
		{Name: "note", Kind: VRT1ColText},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func makeVRT1BridgeDataset(rows int) ([]VRT1ColumnInput, [][]byte) {
	regions := [][]byte{[]byte("us-east-1"), []byte("us-west-2"), []byte("eu-west-1"), []byte("ap-south-1")}
	ids := make([]int64, rows)
	scores := make([]float64, rows)
	actives := make([]bool, rows)
	regionCol := make([][]byte, rows)
	ts := make([]int64, rows)
	uids := make([][16]byte, rows)
	notes := make([][]byte, rows)
	nullsScore := make([]byte, vrt1BitmapBytes(rows))
	nullsNote := make([]byte, vrt1BitmapBytes(rows))
	nullsID := make([]byte, vrt1BitmapBytes(rows))
	type jsonRow struct {
		ID     int64   `json:"id"`
		Score  float64 `json:"score"`
		Active bool    `json:"active"`
		Region string  `json:"region"`
		TS     int64   `json:"ts"`
		UID    string  `json:"uid"`
		Note   string  `json:"note"`
	}
	jsonRows := make([][]byte, rows)
	for i := range rows {
		ids[i] = int64(1_000_000 + i)
		scores[i] = float64(1000+i%500) / 10.0
		actives[i] = (i & 1) == 0
		regionCol[i] = regions[i%len(regions)]
		ts[i] = 1735000000_000_000_000 + int64(i)*1_000_000
		uids[i] = [16]byte{byte(i), byte(i >> 8), 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
		notes[i] = []byte(fmt.Sprintf("order-%06d-status-ok", i))
		if i%17 == 0 {
			nullsScore[i>>3] |= 1 << (uint(i) & 7)
		}
		if i%19 == 0 {
			nullsNote[i>>3] |= 1 << (uint(i) & 7)
		}
		if i < 2 {
			// Exercise leading NULLs in DeltaFOR.
			nullsID[i>>3] |= 1 << (uint(i) & 7)
		}
		b, _ := json.Marshal(jsonRow{
			ID: ids[i], Score: scores[i], Active: actives[i],
			Region: string(regionCol[i]), TS: ts[i],
			UID:  "01020304-0506-0708-090a-0b0c0d0e0f10",
			Note: string(notes[i]),
		})
		jsonRows[i] = b
	}
	cols := []VRT1ColumnInput{
		{Kind: VRT1ColInt64, Ints: ids, Nulls: nullsID},
		{Kind: VRT1ColFloat64, Floats: scores, Nulls: nullsScore},
		{Kind: VRT1ColBool, Bools: actives},
		{Kind: VRT1ColText, Texts: regionCol},
		{Kind: VRT1ColTimestamp, Ints: ts},
		{Kind: VRT1ColUUID, UUIDs: uids},
		{Kind: VRT1ColText, Texts: notes, Nulls: nullsNote},
	}
	return cols, jsonRows
}

func TestCompactVRT1StripeRoundTripAndEdgeCases(t *testing.T) {
	schema := testVRT1BridgeSchema(t)
	for _, n := range []int{0, 1, 2, 7, 8, 65, 513} {
		t.Run(fmt.Sprintf("rows=%d", n), func(t *testing.T) {
			cols, _ := makeVRT1BridgeDataset(n)
			var scratch VRT1StripeScratch
			enc, err := EncodeCompactVRT1StripeInto(nil, schema, n, cols, &scratch)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			stripe, err := OpenCompactVRT1Stripe(enc, schema)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			if stripe.RowCount() != n {
				t.Fatalf("rows=%d want=%d", stripe.RowCount(), n)
			}
			ids, idNulls, err := stripe.ProjectInt64ColumnInto(nil, nil, 0)
			if err != nil {
				t.Fatalf("project id: %v", err)
			}
			scores, scNulls, err := stripe.ProjectFloat64ColumnInto(nil, nil, 1, &scratch)
			if err != nil {
				t.Fatalf("project score: %v", err)
			}
			actives, _, err := stripe.ProjectBoolColumnInto(nil, nil, 2)
			if err != nil {
				t.Fatalf("project active: %v", err)
			}
			_, regions, _, err := stripe.ProjectTextColumnInto(nil, nil, nil, 3, &scratch)
			if err != nil {
				t.Fatalf("project region: %v", err)
			}
			ts, _, err := stripe.ProjectInt64ColumnInto(nil, nil, 4)
			if err != nil {
				t.Fatalf("project ts: %v", err)
			}
			uids, _, err := stripe.ProjectUUIDColumnInto(nil, nil, 5)
			if err != nil {
				t.Fatalf("project uid: %v", err)
			}
			_, notes, noteNulls, err := stripe.ProjectTextColumnInto(nil, nil, nil, 6, &scratch)
			if err != nil {
				t.Fatalf("project note: %v", err)
			}
			for r := range n {
				idNull := len(cols[0].Nulls) != 0 && (cols[0].Nulls[r>>3]&(1<<(uint(r)&7))) != 0
				gotIDNull := len(idNulls) != 0 && (idNulls[r>>3]&(1<<(uint(r)&7))) != 0
				if idNull != gotIDNull || (!idNull && ids[r] != cols[0].Ints[r]) {
					t.Fatalf("row %d id mismatch: got=(%d,%v) want=(%d,%v)", r, ids[r], gotIDNull, cols[0].Ints[r], idNull)
				}
				ptID, ptNull, err := stripe.ReadRowInt64(0, r)
				if err != nil || ptNull != idNull || (!idNull && ptID != cols[0].Ints[r]) {
					t.Fatalf("row %d ReadRowInt64 = (%d,%v,%v) want=(%d,%v)", r, ptID, ptNull, err, cols[0].Ints[r], idNull)
				}
				scNull := len(cols[1].Nulls) != 0 && (cols[1].Nulls[r>>3]&(1<<(uint(r)&7))) != 0
				gotScNull := len(scNulls) != 0 && (scNulls[r>>3]&(1<<(uint(r)&7))) != 0
				if scNull != gotScNull || (!scNull && math.Float64bits(scores[r]) != math.Float64bits(cols[1].Floats[r])) {
					t.Fatalf("row %d score mismatch", r)
				}
				if actives[r] != cols[2].Bools[r] {
					t.Fatalf("row %d active mismatch", r)
				}
				if !bytes.Equal(regions[r], cols[3].Texts[r]) {
					t.Fatalf("row %d region mismatch: %q != %q", r, regions[r], cols[3].Texts[r])
				}
				ptReg, _, err := stripe.ReadRowText(nil, 3, r, &scratch)
				if err != nil || !bytes.Equal(ptReg, cols[3].Texts[r]) {
					t.Fatalf("row %d ReadRowText(region) = (%q,%v)", r, ptReg, err)
				}
				if ts[r] != cols[4].Ints[r] {
					t.Fatalf("row %d ts mismatch", r)
				}
				if uids[r] != cols[5].UUIDs[r] {
					t.Fatalf("row %d uid mismatch", r)
				}
				noteNull := len(cols[6].Nulls) != 0 && (cols[6].Nulls[r>>3]&(1<<(uint(r)&7))) != 0
				gotNoteNull := len(noteNulls) != 0 && (noteNulls[r>>3]&(1<<(uint(r)&7))) != 0
				if noteNull != gotNoteNull || (!noteNull && !bytes.Equal(notes[r], cols[6].Texts[r])) {
					t.Fatalf("row %d note mismatch", r)
				}
			}
		})
	}
}

func TestCompactVRT1StripeFailClosedAndZeroAllocs(t *testing.T) {
	schema := testVRT1BridgeSchema(t)
	cols, _ := makeVRT1BridgeDataset(256)
	var scratch VRT1StripeScratch
	enc, err := EncodeCompactVRT1StripeInto(nil, schema, 256, cols, &scratch)
	if err != nil {
		t.Fatal(err)
	}
	// Every single byte flip must be rejected by CRC32C.
	bad := append([]byte(nil), enc...)
	for i := range bad {
		bad[i] ^= 0x01
		if _, err := OpenCompactVRT1Stripe(bad, schema); !errors.Is(err, ErrCompactVRT1Corrupt) {
			t.Fatalf("byte flip at %d accepted: %v", i, err)
		}
		bad[i] ^= 0x01
	}
	// Truncation must be rejected.
	if _, err := OpenCompactVRT1Stripe(enc[:len(enc)-1], schema); !errors.Is(err, ErrCompactVRT1Corrupt) {
		t.Fatalf("truncated accepted: %v", err)
	}
	// Warm zero-alloc gate.
	encBuf := make([]byte, 0, len(enc)*2)
	encBuf, err = EncodeCompactVRT1StripeInto(encBuf[:0], schema, 256, cols, &scratch)
	if err != nil {
		t.Fatal(err)
	}
	stripe, err := OpenCompactVRT1Stripe(encBuf, schema)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]int64, 0, 256)
	nulls := make([]byte, 0, 64)
	floats := make([]float64, 0, 256)
	bools := make([]bool, 0, 256)
	uuids := make([][16]byte, 0, 256)
	txtBytes := make([]byte, 0, 8192)
	txtSpans := make([][]byte, 0, 256)

	if a := testing.AllocsPerRun(100, func() {
		encBuf, err = EncodeCompactVRT1StripeInto(encBuf[:0], schema, 256, cols, &scratch)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("EncodeCompactVRT1StripeInto allocs=%v want=0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		st, err := OpenCompactVRT1Stripe(encBuf, schema)
		if err != nil {
			t.Fatal(err)
		}
		ids, nulls, err = st.ProjectInt64ColumnInto(ids[:0], nulls[:0], 0)
		if err != nil {
			t.Fatal(err)
		}
		floats, nulls, err = st.ProjectFloat64ColumnInto(floats[:0], nulls[:0], 1, &scratch)
		if err != nil {
			t.Fatal(err)
		}
		bools, nulls, err = st.ProjectBoolColumnInto(bools[:0], nulls[:0], 2)
		if err != nil {
			t.Fatal(err)
		}
		_, txtSpans, nulls, err = st.ProjectTextColumnInto(txtBytes[:0], txtSpans[:0], nulls[:0], 3, &scratch)
		if err != nil {
			t.Fatal(err)
		}
		uuids, nulls, err = st.ProjectUUIDColumnInto(uuids[:0], nulls[:0], 5)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("Project* allocs=%v want=0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		if _, _, err := stripe.ReadRowInt64(4, 123); err != nil {
			t.Fatal(err)
		}
		if txtBytes, _, err = stripe.ReadRowText(txtBytes[:0], 3, 123, &scratch); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("ReadRow* allocs=%v want=0", a)
	}
}

func FuzzCompactVRT1(f *testing.F) {
	schema := testVRT1BridgeSchema(f)
	cols, _ := makeVRT1BridgeDataset(32)
	var scratch VRT1StripeScratch
	seed, err := EncodeCompactVRT1StripeInto(nil, schema, 32, cols, &scratch)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte("VRS1\x01\x00\x07\x00\x00\x00\x00\x00\x00\x00\x00\x00"))
	f.Fuzz(func(t *testing.T, data []byte) {
		st, err := OpenCompactVRT1Stripe(data, schema)
		if err != nil {
			return
		}
		var sc VRT1StripeScratch
		_, _, _ = st.ProjectInt64ColumnInto(nil, nil, 0)
		_, _, _ = st.ProjectFloat64ColumnInto(nil, nil, 1, &sc)
		_, _, _ = st.ProjectBoolColumnInto(nil, nil, 2)
		_, _, _, _ = st.ProjectTextColumnInto(nil, nil, nil, 3, &sc)
		_, _, _ = st.ProjectInt64ColumnInto(nil, nil, 4)
		_, _, _ = st.ProjectUUIDColumnInto(nil, nil, 5)
		_, _, _, _ = st.ProjectTextColumnInto(nil, nil, nil, 6, &sc)
		if st.RowCount() > 0 {
			_, _, _ = st.ReadRowInt64(0, st.RowCount()/2)
			_, _, _ = st.ReadRowText(nil, 3, st.RowCount()/2, &sc)
		}
	})
}

func BenchmarkCompactVRT1VsJSON(b *testing.B) {
	const rows = 1024
	schema := testVRT1BridgeSchema(b)
	cols, jsonRows := makeVRT1BridgeDataset(rows)
	var jsonTotal int
	for _, r := range jsonRows {
		jsonTotal += len(r)
	}
	var scratch VRT1StripeScratch
	encBuf := make([]byte, 0, jsonTotal)
	var err error
	encBuf, err = EncodeCompactVRT1StripeInto(encBuf[:0], schema, rows, cols, &scratch)
	if err != nil {
		b.Fatal(err)
	}
	stripe, err := OpenCompactVRT1Stripe(encBuf, schema)
	if err != nil {
		b.Fatal(err)
	}
	vrsBytes := len(encBuf)
	b.Logf("rows=%d VRS1=%d B (%.2f B/row) JSON=%d B (%.2f B/row) ratio=%.2fx",
		rows, vrsBytes, float64(vrsBytes)/rows, jsonTotal, float64(jsonTotal)/rows, float64(jsonTotal)/float64(vrsBytes))

	ids := make([]int64, 0, rows)
	nulls := make([]byte, 0, vrt1BitmapBytes(rows))
	floats := make([]float64, 0, rows)
	bools := make([]bool, 0, rows)
	uuids := make([][16]byte, 0, rows)
	txtBytes := make([]byte, 0, rows*32)
	txtSpans := make([][]byte, 0, rows)

	b.Run("vrs1_encode_1024", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			encBuf, err = EncodeCompactVRT1StripeInto(encBuf[:0], schema, rows, cols, &scratch)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("json_encode_1024", func(b *testing.B) {
		type jrow struct {
			ID     int64   `json:"id"`
			Score  float64 `json:"score"`
			Active bool    `json:"active"`
			Region string  `json:"region"`
			TS     int64   `json:"ts"`
			UID    string  `json:"uid"`
			Note   string  `json:"note"`
		}
		var out jrow
		b.ReportAllocs()
		for b.Loop() {
			for i := range rows {
				out = jrow{
					ID: cols[0].Ints[i], Score: cols[1].Floats[i], Active: cols[2].Bools[i],
					Region: string(cols[3].Texts[i]), TS: cols[4].Ints[i],
					UID: "01020304-0506-0708-090a-0b0c0d0e0f10", Note: string(cols[6].Texts[i]),
				}
				if _, err := json.Marshal(&out); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("vrs1_project_id_1024", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			ids, nulls, err = stripe.ProjectInt64ColumnInto(ids[:0], nulls[:0], 0)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("vrs1_project_region_dict_1024", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			txtBytes, txtSpans, nulls, err = stripe.ProjectTextColumnInto(txtBytes[:0], txtSpans[:0], nulls[:0], 3, &scratch)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("vrs1_full_scan_1024", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			ids, nulls, err = stripe.ProjectInt64ColumnInto(ids[:0], nulls[:0], 0)
			if err != nil {
				b.Fatal(err)
			}
			floats, nulls, err = stripe.ProjectFloat64ColumnInto(floats[:0], nulls[:0], 1, &scratch)
			if err != nil {
				b.Fatal(err)
			}
			bools, nulls, err = stripe.ProjectBoolColumnInto(bools[:0], nulls[:0], 2)
			if err != nil {
				b.Fatal(err)
			}
			txtBytes, txtSpans, nulls, err = stripe.ProjectTextColumnInto(txtBytes[:0], txtSpans[:0], nulls[:0], 3, &scratch)
			if err != nil {
				b.Fatal(err)
			}
			ids, nulls, err = stripe.ProjectInt64ColumnInto(ids[:0], nulls[:0], 4)
			if err != nil {
				b.Fatal(err)
			}
			uuids, nulls, err = stripe.ProjectUUIDColumnInto(uuids[:0], nulls[:0], 5)
			if err != nil {
				b.Fatal(err)
			}
			txtBytes, txtSpans, nulls, err = stripe.ProjectTextColumnInto(txtBytes[:0], txtSpans[:0], nulls[:0], 6, &scratch)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("json_full_scan_1024", func(b *testing.B) {
		type jrow struct {
			ID     int64   `json:"id"`
			Score  float64 `json:"score"`
			Active bool    `json:"active"`
			Region string  `json:"region"`
			TS     int64   `json:"ts"`
			UID    string  `json:"uid"`
			Note   string  `json:"note"`
		}
		var out jrow
		b.ReportAllocs()
		for b.Loop() {
			for i := range rows {
				if err := json.Unmarshal(jsonRows[i], &out); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("vrs1_point_read_region", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if txtBytes, _, err = stripe.ReadRowText(txtBytes[:0], 3, 512, &scratch); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("json_point_read_region", func(b *testing.B) {
		var out struct {
			Region string `json:"region"`
		}
		b.ReportAllocs()
		for b.Loop() {
			if err := json.Unmarshal(jsonRows[512], &out); err != nil {
				b.Fatal(err)
			}
		}
	})
}
