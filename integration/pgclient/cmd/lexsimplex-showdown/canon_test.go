package main

import (
	"math"
	"math/big"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

// TestCanonValueUnifiesDriverTypes pins the cross-driver equivalences the
// comparison relies on: each pair is how pgx and the embedded database/sql
// driver can surface the same SQL value.
func TestCanonValueUnifiesDriverTypes(t *testing.T) {
	day := time.Date(2004, 7, 25, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name     string
		pg, vibe any
	}{
		{"int widths", int32(42), int64(42)},
		{"smallint", int16(2020), int64(2020)},
		{"float4 vs float8", float32(0.1), 0.1},
		{"real integral", float32(70), int64(70)},
		{"numeric scale", pgtype.Numeric{Int: big.NewInt(123450), Exp: -2, Valid: true}, "1234.5"},
		{"numeric text", pgtype.Numeric{Int: big.NewInt(123450), Exp: -2, Valid: true}, 1234.5},
		{"numeric positive exp", pgtype.Numeric{Int: big.NewInt(12), Exp: 3, Valid: true}, int64(12000)},
		{"avg rounding", 0.33333333333333337, 0.3333333333333333},
		{"long numeric text", 89.96186666666667, "89.96186666666666666666666666666667"},
		{"date", day, "2004-07-25"},
		{"bytes", "abc", []byte("abc")},
		{"null", nil, nil},
		{"bool", true, true},
		{"daterange", pgtype.Range[any]{Lower: day, LowerType: pgtype.Inclusive, UpperType: pgtype.Unbounded, Valid: true}, "[2004-07-25,)"},
		{"daterange bounded", pgtype.Range[any]{Lower: day, Upper: day.AddDate(1, 0, 0), LowerType: pgtype.Inclusive, UpperType: pgtype.Exclusive, Valid: true}, "[2004-07-25,2005-07-25)"},
		{"jsonb map vs text", map[string]any{"b": float64(2), "a": "x"}, `{"a": "x", "b": 2}`},
		{"jsonb nested", map[string]any{"v": []any{float64(1), "two"}}, `{"v":[1,"two"]}`},
		{"text array", []any{"a", "b c"}, `{a,"b c"}`},
		{"text array null", []any{"a", nil}, `{a,NULL}`},
	}
	for _, c := range cases {
		if a, b := canonValue(c.pg), canonValue(c.vibe); a != b {
			t.Errorf("%s: canon(%#v)=%q canon(%#v)=%q", c.name, c.pg, a, c.vibe, b)
		}
	}
}

func TestCanonValueKeepsDistinctValuesDistinct(t *testing.T) {
	pairs := [][2]any{
		{"a", "b"},
		{int64(1), int64(2)},
		{0.1, 0.2},
		{1234.5, 1234.6},
		{nil, ""},
		{nil, "\\N "},
		{true, false},
		{"2004-07-25", "2004-07-26"},
		{map[string]any{"a": "1"}, map[string]any{"a": float64(1)}},
		{`{a,b}`, `{a,c}`},
		{"[2004-07-25,)", "(2004-07-25,)"},
		{"12345678901234567890", "12345678901234567891"},
	}
	for _, p := range pairs {
		if canonValue(p[0]) == canonValue(p[1]) {
			t.Errorf("canon(%#v) == canon(%#v) == %q", p[0], p[1], canonValue(p[0]))
		}
	}
}

func TestCanonFloat(t *testing.T) {
	cases := map[float64]string{
		0:            "0",
		70:           "70",
		-3:           "-3",
		0.1:          "0.1",
		1.0 / 3:      "0.333333",
		123456789.25: "123457000",
		1e20:         "1e+20",
		1.5e-7:       "1.5e-07",
		math.NaN():   "NaN",
		math.Inf(1):  "Infinity",
		math.Inf(-1): "-Infinity",
	}
	for in, want := range cases {
		if got := canonFloat(in); got != want {
			t.Errorf("canonFloat(%v) = %q, want %q", in, got, want)
		}
	}
}

func TestParsePGArray(t *testing.T) {
	got, ok := parsePGArray(`{a,"b,c","d\"e",NULL,"NULL"}`)
	if !ok {
		t.Fatal("parse failed")
	}
	want := []any{"a", "b,c", `d"e`, nil, "NULL"}
	if len(got) != len(want) {
		t.Fatalf("got %#v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("elem %d = %#v, want %#v", i, got[i], want[i])
		}
	}
	if _, ok := parsePGArray(`{{1,2},{3,4}}`); ok {
		t.Fatal("multi-dimensional literal must not parse as one-dimensional")
	}
	if got, ok := parsePGArray(`{}`); !ok || len(got) != 0 {
		t.Fatalf("empty array = %#v, %v", got, ok)
	}
}

func TestHashRowsOrderAndSeparators(t *testing.T) {
	a := [][]any{{int64(1), "x"}, {int64(2), "y"}}
	b := [][]any{{int32(2), []byte("y")}, {int64(1), "x"}}
	if hashRows(canonRows(a, false)) == hashRows(canonRows(b, false)) {
		t.Fatal("ordered hash must depend on row order")
	}
	if hashRows(canonRows(a, true)) != hashRows(canonRows(b, true)) {
		t.Fatal("unordered hash must ignore row order")
	}
	// Cell and row boundaries are part of the digest: ("ab","c") != ("a","bc")
	// and one two-cell row != two one-cell rows.
	if hashRows(canonRows([][]any{{"ab", "c"}}, false)) == hashRows(canonRows([][]any{{"a", "bc"}}, false)) {
		t.Fatal("cell boundary not hashed")
	}
	if hashRows(canonRows([][]any{{"a", "b"}}, false)) == hashRows(canonRows([][]any{{"a"}, {"b"}}, false)) {
		t.Fatal("row boundary not hashed")
	}
	if hashRows(nil) != hashRows([]string{}) {
		t.Fatal("empty results must hash equally")
	}
}

func TestKeyOverlap(t *testing.T) {
	ref := [][]any{{int64(1), 0.1}, {int64(2), 0.2}, {int64(3), 0.3}, {int64(4), 0.4}}
	cand := [][]any{{int32(2), 0.25}, {int64(1), 0.1}, {int64(9), 0.5}, {int64(4), 0.4}}
	if got := keyOverlap(ref, cand, []int{0}); got != 0.75 {
		t.Fatalf("overlap = %v, want 0.75", got)
	}
	if got := keyOverlap(nil, nil, []int{0}); got != 1 {
		t.Fatalf("empty/empty overlap = %v", got)
	}
	if got := keyOverlap(nil, cand, []int{0}); got != 0 {
		t.Fatalf("empty ref overlap = %v", got)
	}
	// Duplicated keys count as a multiset.
	dup := [][]any{{int64(1)}, {int64(1)}}
	if got := keyOverlap(dup, [][]any{{int64(1)}}, []int{0}); got != 0.5 {
		t.Fatalf("multiset overlap = %v", got)
	}
}

func TestFirstDifference(t *testing.T) {
	a := canonRows([][]any{{int64(1)}, {int64(2)}}, false)
	b := canonRows([][]any{{int64(1)}, {int64(3)}}, false)
	if got := firstDifference(a, b); got != "row 1: pg=2 vibedb=3" {
		t.Fatalf("got %q", got)
	}
	if got := firstDifference(a, a[:1]); got != "row count pg=2 vibedb=1" {
		t.Fatalf("got %q", got)
	}
}

func TestRowsClose(t *testing.T) {
	pg := canonRows([][]any{{"CPC:ART_474", int64(71), float32(0.09594595), float32(6.150255)}}, false)
	vdb := canonRows([][]any{{"CPC:ART_474", int64(71), 0.09594596, 6.1502549}}, false)
	if !rowsClose(pg, vdb) {
		t.Fatalf("float cells within tolerance must compare close: %q vs %q", pg, vdb)
	}
	for _, other := range [][]any{
		{"CPC:ART_475", int64(71), 0.09594596, 6.1502549},
		{"CPC:ART_474", int64(72), 0.09594596, 6.1502549},
		{"CPC:ART_474", int64(71), 0.0961, 6.1502549},
	} {
		if rowsClose(pg, canonRows([][]any{other}, false)) {
			t.Fatalf("%v must not compare close to %q", other, pg)
		}
	}
	if rowsClose(pg, nil) {
		t.Fatal("different row counts must not compare close")
	}
}

func TestRewritePlaceholders(t *testing.T) {
	got, order := rewritePlaceholders(`SELECT '$1', "a$2", x FROM t WHERE a = $2 AND b <=> $1::vector -- $3
 AND c = $10 AND d = 'it''s $4'`)
	want := `SELECT '$1', "a$2", x FROM t WHERE a = ? AND b <=> ?::vector -- $3
 AND c = ? AND d = 'it''s $4'`
	if got != want {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
	if len(order) != 3 || order[0] != 2 || order[1] != 1 || order[2] != 10 {
		t.Fatalf("order = %v", order)
	}
}
