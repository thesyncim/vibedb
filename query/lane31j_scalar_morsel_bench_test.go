package query

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func TestLane31JJSONBZeroAlloc(t *testing.T) {
	if testing.Short() {
		t.Skip("short")
	}
	leftLarge := statementScalarValue{
		value:  scalar{kind: kindContainer, raw: []byte(buildBenchJSONObject(32, "a"))},
		cell:   Cell{raw: []byte(buildBenchJSONObject(32, "a"))},
		direct: true,
	}
	rightLarge := statementScalarValue{
		value:  scalar{kind: kindContainer, raw: []byte(buildBenchJSONObject(32, "b"))},
		cell:   Cell{raw: []byte(buildBenchJSONObject(32, "b"))},
		direct: true,
	}
	objLargeRaw := []byte(buildBenchJSONObject(32, "k"))
	keysLargeRaw := []byte(`["k1","k3","k5","k7","k9","k11","k13","k15","k17","k19","k21","k23"]`)
	objLarge := statementScalarValue{value: scalar{kind: kindContainer, raw: objLargeRaw}, cell: Cell{raw: objLargeRaw}, direct: true}
	keysLarge := statementScalarValue{value: scalar{kind: kindContainer, raw: keysLargeRaw}, cell: Cell{raw: keysLargeRaw}, direct: true}

	arena := make([]byte, 0, 4096)
	var charge int64

	// Warm once.
	if _, err := evalJSONBConcat(leftLarge, rightLarge, &arena, nil, &charge); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		arena = arena[:0]
		charge = 0
		if _, err := evalJSONBConcat(leftLarge, rightLarge, &arena, nil, &charge); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("evalJSONBConcat(LargeObj) allocs = %v, want 0", allocs)
	}

	if _, err := evalJSONBDelete(0, objLarge, keysLarge, &arena, nil, &charge); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		arena = arena[:0]
		charge = 0
		if _, err := evalJSONBDelete(0, objLarge, keysLarge, &arena, nil, &charge); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("evalJSONBDelete(KeyArrayLargeObj) allocs = %v, want 0", allocs)
	}
}

func TestLane31JJSONBDeleteArrayIntAndExtract(t *testing.T) {
	arrRaw := []byte(`["a","b","c","d","e"]`)
	arrVal := statementScalarValue{value: scalar{kind: kindContainer, raw: arrRaw}, cell: Cell{raw: arrRaw}, direct: true}
	arena := make([]byte, 0, 256)
	var charge int64
	gotPos, err := evalJSONBDelete(0, arrVal, statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: 2}}, &arena, nil, &charge)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotPos.value.raw) != `["a","b","d","e"]` {
		t.Fatalf("delete pos 2 = %q", gotPos.value.raw)
	}
	arena = arena[:0]
	gotNeg, err := evalJSONBDelete(0, arrVal, statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: -1}}, &arena, nil, &charge)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotNeg.value.raw) != `["a","b","c","d"]` {
		t.Fatalf("delete neg -1 = %q", gotNeg.value.raw)
	}
	arena = arena[:0]
	gotOOB, err := evalJSONBDelete(0, arrVal, statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: 99}}, &arena, nil, &charge)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotOOB.value.raw) != `["a","b","c","d","e"]` {
		t.Fatalf("delete oob = %q", gotOOB.value.raw)
	}
}

func TestLane31JDateTimeHelpers(t *testing.T) {
	var r statementScalar
	r.clock.Transaction = 1766776768_000000 // 2025-12-26T19:19:28Z
	r.values = []statementScalarValue{
		{value: scalar{kind: kindString, sval: "MONTH"}},
		{value: scalar{kind: kindString, sval: "2026-12-26T19:19:28Z"}},
	}
	arena := make([]byte, 0, 128)
	out, err := r.evalDateTimeNonStrictFunc("current_date", nil, 0, &arena)
	if err != nil {
		t.Fatal(err)
	}
	if out.value.sval != "2025-12-26" {
		t.Fatalf("current_date = %q, want 2025-12-26", out.value.sval)
	}
	arena = arena[:0]
	trunc, err := r.evalDateTimeFunc("date_trunc", []int32{0, 1}, 2, &arena)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(trunc.value.sval, "2026-12-01") {
		t.Fatalf("date_trunc(MONTH) = %q", trunc.value.sval)
	}
	arena = arena[:0]
	ext, err := r.evalDateTimeFunc("extract", []int32{0, 1}, 2, &arena)
	if err != nil {
		t.Fatal(err)
	}
	if !ext.value.isInt || ext.value.ival != 12 {
		t.Fatalf("extract(MONTH) = %+v, want 12", ext.value)
	}
}

func BenchmarkLane31JJSONExtractPathWideArray(b *testing.B) {
	var sb strings.Builder
	sb.WriteByte('[')
	for i := range 256 {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `"item_%d"`, i)
	}
	sb.WriteByte(']')
	raw := []byte(sb.String())
	var r statementScalar
	r.values = []statementScalarValue{
		{value: scalar{kind: kindContainer, raw: raw}, cell: Cell{raw: raw}, direct: true},
		{value: scalar{kind: kindString, sval: "2"}},
	}
	args := []int32{0, 1}
	arena := make([]byte, 0, 256)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		arena = arena[:0]
		if _, err := r.evalJSONFunc("json_extract_path_text", args, 2, &arena, nil, nil, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane31JBytesCompare(b *testing.B) {
	a := bytes.Repeat([]byte("vibedb_ordered_key_prefix_"), 16)
	c := bytes.Clone(a)
	c[len(c)-1] = 'z'
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if bytes.Compare(a, c) >= 0 {
			b.Fatal("unexpected")
		}
	}
}
