package durable

import (
	"bytes"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// A binary row projects as its document does.
func TestTypedRowProjectsAsItsDocument(t *testing.T) {
	schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
		{Name: "i", Kind: TypedColInt64}, {Name: "f", Kind: TypedColFloat64}, {Name: "b", Kind: TypedColBool},
		{Name: "s", Kind: TypedColText}, {Name: "u", Kind: TypedColUUID}, {Name: "z", Kind: TypedColText},
	})
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{"z", "u", "absent", "s", "b", "f", "i"}
	floats := []float64{0, math.Copysign(0, -1), 1, -7, 0.5, -1e-9, 1e14, 999999999999999, 1e15, 1 << 53, 1e300, -123.25}
	texts := []string{"", "plain", "é", `a "quote"`, `back\slash`, "line\nbreak", "\x01"}
	rng := rand.New(rand.NewPCG(1, 9))
	var row, document, text []byte
	got, want := make([]PointFieldValue, len(keys)), make([]PointFieldValue, len(keys))
	for range 2000 {
		values := []TypedValue{
			{Kind: TypedColInt64, Int64: rng.Int64() >> rng.IntN(64)},
			{Kind: TypedColFloat64, Float: floats[rng.IntN(len(floats))]},
			{Kind: TypedColBool, Bool: rng.IntN(2) == 0},
			{Kind: TypedColText, Text: []byte(texts[rng.IntN(len(texts))])},
			{Kind: TypedColUUID, UUID: [16]byte{0: byte(rng.Uint32()), 9: 0xab, 15: byte(rng.Uint32())}},
			{Kind: TypedColText, Text: []byte(texts[rng.IntN(len(texts))])},
		}
		for i := range values {
			if rng.IntN(5) == 0 {
				values[i] = TypedValue{Kind: values[i].Kind, Null: true}
			}
		}
		if row, err = EncodeTypedTupleInto(row[:0], schema, values); err != nil {
			t.Fatal(err)
		}
		if document, err = AppendVRT1AsCanonicalJSON(document[:0], schema, row); err != nil {
			t.Fatal(err)
		}
		for _, keep := range []*[]byte{nil, &text} {
			text = text[:0]
			ok := projectStoredRow(row, schema, keys, got, keep)
			wantOK := projectStoredRow(document, schema, keys, want, keep)
			if keep == nil && !ok && !values[4].Null {
				continue // a UUID needs a buffer
			}
			if ok != wantOK {
				t.Fatalf("%s: projected %v, its document %v", document, ok, wantOK)
			}
			for i := range keys {
				g, w := got[i], want[i]
				if ok && (g.Kind != w.Kind || g.IntVal != w.IntVal || g.BoolVal != w.BoolVal || !bytes.Equal(g.Text, w.Text) ||
					g.Kind == storeio.CompactPointRaw && !bytes.Equal(g.Raw, w.Raw)) {
					t.Fatalf("%s: %s = %+v, want %+v", document, keys[i], g, w)
				}
			}
		}
	}
	if projectStoredRow(row, nil, keys, got, nil) || projectStoredRow(row[:9], schema, keys, got, nil) {
		t.Fatal("projected a row without its schema or its end")
	}
	text = slices.Grow(text[:0], 256)
	if allocs := testing.AllocsPerRun(100, func() { text = text[:0]; projectStoredRow(row, schema, keys, got, &text) }); allocs != 0 {
		t.Fatalf("%.1f allocations, want 0", allocs)
	}
}
