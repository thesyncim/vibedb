package query

import (
	"fmt"
	"strings"
	"testing"
)

func testJSONObjValue(raw string) statementScalarValue {
	b := []byte(raw)
	return statementScalarValue{value: scalar{kind: kindContainer, raw: b}, cell: Cell{raw: b}, direct: true}
}

func TestJSONBConcatThresholds(t *testing.T) {
	t.Run("small_overlap_preserves_order", func(t *testing.T) {
		var arena []byte
		var charge int64
		got, err := evalJSONBConcat(
			testJSONObjValue(`{"a":1,"b":"short","c":3}`),
			testJSONObjValue(`{"b":"much_longer_value","d":4}`),
			&arena, nil, &charge,
		)
		if err != nil {
			t.Fatal(err)
		}
		const want = `{"a":1,"b":"much_longer_value","c":3,"d":4}`
		if string(got.cell.raw) != want {
			t.Fatalf("got %s, want %s", got.cell.raw, want)
		}
	})

	t.Run("large_spill_to_bytemap_and_overwrite", func(t *testing.T) {
		var lb, rb, wb strings.Builder
		lb.WriteByte('{')
		wb.WriteByte('{')
		for i := range 24 {
			if i > 0 {
				lb.WriteByte(',')
				wb.WriteByte(',')
			}
			fmt.Fprintf(&lb, `"k%d":%d`, i, i)
			if i == 5 || i == 19 {
				fmt.Fprintf(&wb, `"k%d":%d`, i, i+1000)
			} else {
				fmt.Fprintf(&wb, `"k%d":%d`, i, i)
			}
		}
		lb.WriteByte('}')

		rb.WriteByte('{')
		fmt.Fprintf(&rb, `"k5":1005,"k19":1019`)
		for i := 24; i < 36; i++ {
			fmt.Fprintf(&rb, `,"k%d":%d`, i, i)
			fmt.Fprintf(&wb, `,"k%d":%d`, i, i)
		}
		rb.WriteByte('}')
		wb.WriteByte('}')

		var arena []byte
		var charge int64
		got, err := evalJSONBConcat(
			testJSONObjValue(lb.String()),
			testJSONObjValue(rb.String()),
			&arena, nil, &charge,
		)
		if err != nil {
			t.Fatal(err)
		}
		if string(got.cell.raw) != wb.String() {
			t.Fatalf("got %s, want %s", got.cell.raw, wb.String())
		}
	})
}

func TestJSONBDeleteKeySetThresholds(t *testing.T) {
	var objB strings.Builder
	objB.WriteByte('{')
	for i := range 20 {
		if i > 0 {
			objB.WriteByte(',')
		}
		fmt.Fprintf(&objB, `"k%d":%d`, i, i)
	}
	objB.WriteByte('}')
	obj := testJSONObjValue(objB.String())

	t.Run("single_key", func(t *testing.T) {
		var arena []byte
		var charge int64
		got, err := evalJSONBDelete(0, obj, statementScalarValue{value: scalar{kind: kindString, sval: "k10"}}, &arena, nil, &charge)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(got.cell.raw), `"k10":`) {
			t.Fatalf("expected k10 deleted: %s", got.cell.raw)
		}
		if !strings.Contains(string(got.cell.raw), `"k9":9`) || !strings.Contains(string(got.cell.raw), `"k11":11`) {
			t.Fatalf("unexpected neighbors missing: %s", got.cell.raw)
		}
	})

	t.Run("small_inline_with_null", func(t *testing.T) {
		var arena []byte
		var charge int64
		got, err := evalJSONBDelete(0, obj, testJSONObjValue(`["k1",null,"k3","k18"]`), &arena, nil, &charge)
		if err != nil {
			t.Fatal(err)
		}
		for _, dropped := range []string{`"k1":`, `"k3":`, `"k18":`} {
			if strings.Contains(string(got.cell.raw), dropped) {
				t.Fatalf("expected %s deleted: %s", dropped, got.cell.raw)
			}
		}
		for _, kept := range []string{`"k0":0`, `"k2":2`, `"k19":19`} {
			if !strings.Contains(string(got.cell.raw), kept) {
				t.Fatalf("expected %s kept: %s", kept, got.cell.raw)
			}
		}
	})

	t.Run("large_spill_to_bytemap", func(t *testing.T) {
		var kb strings.Builder
		kb.WriteByte('[')
		for i := range 12 {
			if i > 0 {
				kb.WriteByte(',')
			}
			fmt.Fprintf(&kb, `"k%d"`, i*2)
		}
		kb.WriteByte(']')
		var arena []byte
		var charge int64
		got, err := evalJSONBDelete(0, obj, testJSONObjValue(kb.String()), &arena, nil, &charge)
		if err != nil {
			t.Fatal(err)
		}
		var wantB strings.Builder
		wantB.WriteByte('{')
		first := true
		for i := range 20 {
			if i%2 == 0 && i < 24 {
				continue
			}
			if !first {
				wantB.WriteByte(',')
			}
			first = false
			fmt.Fprintf(&wantB, `"k%d":%d`, i, i)
		}
		wantB.WriteByte('}')
		if string(got.cell.raw) != wantB.String() {
			t.Fatalf("got %s, want %s", got.cell.raw, wantB.String())
		}
	})

	t.Run("long_key_spill_to_bytemap", func(t *testing.T) {
		longKey := strings.Repeat("x", 150)
		longObj := testJSONObjValue(fmt.Sprintf(`{"%s":1,"keep":2}`, longKey))
		longArr := testJSONObjValue(fmt.Sprintf(`["%s"]`, longKey))
		var arena []byte
		var charge int64
		got, err := evalJSONBDelete(0, longObj, longArr, &arena, nil, &charge)
		if err != nil {
			t.Fatal(err)
		}
		if string(got.cell.raw) != `{"keep":2}` {
			t.Fatalf("got %s, want {\"keep\":2}", got.cell.raw)
		}
	})

	t.Run("array_delete_empty_and_spilled", func(t *testing.T) {
		arr := testJSONObjValue(`["a","b","c","d","e","f","g","h","i","j"]`)
		var arena []byte
		var charge int64
		got, err := evalJSONBDelete(0, arr, testJSONObjValue(`[]`), &arena, nil, &charge)
		if err != nil {
			t.Fatal(err)
		}
		if string(got.cell.raw) != `["a","b","c","d","e","f","g","h","i","j"]` {
			t.Fatalf("empty delete altered array: %s", got.cell.raw)
		}
		arena = arena[:0]
		charge = 0
		got, err = evalJSONBDelete(0, arr, testJSONObjValue(`["a","b","c","d","e","f","g","h","i"]`), &arena, nil, &charge)
		if err != nil {
			t.Fatal(err)
		}
		if string(got.cell.raw) != `["j"]` {
			t.Fatalf("got %s, want [\"j\"]", got.cell.raw)
		}
	})
}
