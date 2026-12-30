package query

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/qcell"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
)

func TestLane31JJSONBZeroAlloc(t *testing.T) {
	if testing.Short() {
		t.Skip("short")
	}
	leftRaw := []byte(buildBenchJSONObject(32, "a"))
	rightRaw := []byte(buildBenchJSONObject(32, "b"))
	leftLarge := statementScalarValue{
		Value:  sqlscalar.Scalar{Kind: kindContainer, Raw: leftRaw},
		Cell:   qcell.RawCell(qcell.KindContainer, leftRaw),
		Direct: true,
	}
	rightLarge := statementScalarValue{
		Value:  sqlscalar.Scalar{Kind: kindContainer, Raw: rightRaw},
		Cell:   qcell.RawCell(qcell.KindContainer, rightRaw),
		Direct: true,
	}
	objLargeRaw := []byte(buildBenchJSONObject(32, "k"))
	keysLargeRaw := []byte(`["k1","k3","k5","k7","k9","k11","k13","k15","k17","k19","k21","k23"]`)
	objLarge := statementScalarValue{Value: sqlscalar.Scalar{Kind: kindContainer, Raw: objLargeRaw}, Cell: qcell.RawCell(qcell.KindContainer, objLargeRaw), Direct: true}
	keysLarge := statementScalarValue{Value: sqlscalar.Scalar{Kind: kindContainer, Raw: keysLargeRaw}, Cell: qcell.RawCell(qcell.KindContainer, keysLargeRaw), Direct: true}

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
	arrVal := statementScalarValue{Value: sqlscalar.Scalar{Kind: kindContainer, Raw: arrRaw}, Cell: qcell.RawCell(qcell.KindContainer, arrRaw), Direct: true}
	arena := make([]byte, 0, 256)
	var charge int64
	gotPos, err := evalJSONBDelete(0, arrVal, statementScalarValue{Value: sqlscalar.Scalar{Kind: kindNumber, IsInt: true, IVal: 2}}, &arena, nil, &charge)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotPos.Value.Raw) != `["a","b","d","e"]` {
		t.Fatalf("delete pos 2 = %q", gotPos.Value.Raw)
	}
	arena = arena[:0]
	gotNeg, err := evalJSONBDelete(0, arrVal, statementScalarValue{Value: sqlscalar.Scalar{Kind: kindNumber, IsInt: true, IVal: -1}}, &arena, nil, &charge)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotNeg.Value.Raw) != `["a","b","c","d"]` {
		t.Fatalf("delete neg -1 = %q", gotNeg.Value.Raw)
	}
	arena = arena[:0]
	gotOOB, err := evalJSONBDelete(0, arrVal, statementScalarValue{Value: sqlscalar.Scalar{Kind: kindNumber, IsInt: true, IVal: 99}}, &arena, nil, &charge)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotOOB.Value.Raw) != `["a","b","c","d","e"]` {
		t.Fatalf("delete oob = %q", gotOOB.Value.Raw)
	}
}

func TestLane31JDateTimeHelpers(t *testing.T) {
	var r statementScalar
	r.ensureState()
	r.state.Clock.Transaction = 1766776768_000000 // 2025-12-26T19:19:28Z
	r.state.Values = []statementScalarValue{
		{Value: sqlscalar.Scalar{Kind: kindString, SVal: "MONTH"}},
		{Value: sqlscalar.Scalar{Kind: kindString, SVal: "2026-12-26T19:19:28Z"}},
	}
	arena := make([]byte, 0, 128)
	out, err := r.evalFunc(&statementScalarNode{Kind: statementScalarFunc, FuncName: "current_date"}, &arena, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if out.Value.SVal != "2025-12-26" {
		t.Fatalf("current_date = %q, want 2025-12-26", out.Value.SVal)
	}
	arena = arena[:0]
	trunc, err := r.evalFunc(&statementScalarNode{Kind: statementScalarFunc, FuncName: "date_trunc", FuncArgs: []int32{0, 1}}, &arena, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(trunc.Value.SVal, "2026-12-01") {
		t.Fatalf("date_trunc(MONTH) = %q", trunc.Value.SVal)
	}
	arena = arena[:0]
	ext, err := r.evalFunc(&statementScalarNode{Kind: statementScalarFunc, FuncName: "extract", FuncArgs: []int32{0, 1}}, &arena, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !ext.Value.IsInt || ext.Value.IVal != 12 {
		t.Fatalf("extract(MONTH) = %+v, want 12", ext.Value)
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
	r.ensureState()
	r.state.Values = []statementScalarValue{
		{Value: sqlscalar.Scalar{Kind: kindContainer, Raw: raw}, Cell: qcell.RawCell(qcell.KindContainer, raw), Direct: true},
		{Value: sqlscalar.Scalar{Kind: kindString, SVal: "2"}},
	}
	node := statementScalarNode{Kind: statementScalarFunc, FuncName: "json_extract_path_text", FuncArgs: []int32{0, 1}}
	arena := make([]byte, 0, 256)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		arena = arena[:0]
		if _, err := r.evalFunc(&node, &arena, nil, nil, nil); err != nil {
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
