package distribution

import (
	"bytes"
	"strings"
	"testing"
)

func TestTupleCodecOrderPreservingScalars(t *testing.T) {
	num := func(s string) Scalar {
		t.Helper()
		v, err := NewNumber(s)
		if err != nil {
			t.Fatalf("NewNumber(%q): %v", s, err)
		}
		return v
	}

	d99a := "1." + strings.Repeat("2", 97) + "1"
	d100a := "1." + strings.Repeat("2", 97) + "11"
	d100b := "1." + strings.Repeat("2", 97) + "12"
	d99b := "1." + strings.Repeat("2", 97) + "2"

	// Strictly ascending across all Numbers (<) all Strings.
	ordered := []Scalar{
		num("-1e999999999999999999999999"),
		num("-1e9223372036854775808"),
		num("-9223372036854775808"),
		num("-100"),
		num("-" + d99b),
		num("-" + d100b),
		num("-" + d100a),
		num("-" + d99a),
		num("-1.21"),
		num("-1.2001"),
		num("-1.2"),
		num("-1.19"),
		num("-1"),
		num("-2.2250738585072014e-308"),
		num("-5e-324"),
		num("-1e-999999999999999999999999"),
		num("0"),
		num("1e-999999999999999999999999"),
		num("5e-324"),
		num("2.2250738585072014e-308"),
		num("1"),
		num("1.19"),
		num("1.2"),
		num("1.2001"),
		num("1.21"),
		num(d99a),
		num(d100a),
		num(d100b),
		num(d99b),
		num("100"),
		num("9223372036854775807"),
		num("1e9223372036854775808"),
		num("1e999999999999999999999999"),
		NewString(""),
		NewString("\x00"),
		NewString("\x00\x00"),
		NewString("\x00a"),
		NewString("a"),
		NewString("a\x00"),
		NewString("a\x00\x00"),
		NewString("a\x00b"),
		NewString("a\x01"),
		NewString("aa"),
		NewString("ab"),
		NewString("b"),
		NewString("h\xc3\xa9llo"),
		NewString("\x80"),
		NewString("\xff"),
	}

	encoded := make([][]byte, len(ordered))
	for i, s := range ordered {
		b, err := CurrentTupleCodec.AppendScalar(nil, s)
		if err != nil {
			t.Fatalf("AppendScalar(%v): %v", s, err)
		}
		if n, ok := CanonicalTuplePrefixLen(b, 1); !ok || n != len(b) {
			t.Fatalf("CanonicalTuplePrefixLen(%x, 1) = (%d, %v), want (%d, true)", b, n, ok, len(b))
		}
		encoded[i] = b
	}

	for i := 0; i < len(encoded); i++ {
		for j := i + 1; j < len(encoded); j++ {
			if cmp := bytes.Compare(encoded[i], encoded[j]); cmp >= 0 {
				t.Fatalf("order violation at [%d] vs [%d]: %v (%x) vs %v (%x): cmp=%d",
					i, j, ordered[i], encoded[i], ordered[j], encoded[j], cmp)
			}
		}
	}
}

func TestTupleCodecOrderPreservingMultiColumn(t *testing.T) {
	num := func(s string) Scalar {
		t.Helper()
		v, err := NewNumber(s)
		if err != nil {
			t.Fatalf("NewNumber(%q): %v", s, err)
		}
		return v
	}

	// Strictly ascending 2-column tuples testing prefix & boundary cases.
	tuples := [][]Scalar{
		{num("-1.2001"), NewString("z")},
		{num("-1.2"), NewString("a")},
		{num("-1.2"), NewString("b")},
		{num("0"), NewString("")},
		{num("1.2"), NewString("a")},
		{num("1.2"), NewString("b")},
		{num("1.2001"), NewString("a")},
		{NewString("a"), NewString("b")},
		{NewString("a"), NewString("bc")},
		{NewString("a\x00"), NewString("")},
		{NewString("ab"), NewString("c")},
	}

	locator, err := CurrentTupleCodec.AppendTuple(nil, []Scalar{NewString("row-locator")})
	if err != nil {
		t.Fatal(err)
	}

	encoded := make([][]byte, len(tuples))
	for i, tup := range tuples {
		b, err := CurrentTupleCodec.AppendTuple(nil, tup)
		if err != nil {
			t.Fatalf("AppendTuple(%v): %v", tup, err)
		}
		withLocator := append(append([]byte(nil), b...), locator...)
		if n, ok := CanonicalTuplePrefixLen(withLocator, len(tup)); !ok || n != len(b) {
			t.Fatalf("CanonicalTuplePrefixLen(%x, %d) = (%d, %v), want (%d, true)",
				withLocator, len(tup), n, ok, len(b))
		}
		encoded[i] = b
	}

	for i := 0; i < len(encoded); i++ {
		for j := i + 1; j < len(encoded); j++ {
			if cmp := bytes.Compare(encoded[i], encoded[j]); cmp >= 0 {
				t.Fatalf("tuple order violation at [%d] vs [%d]: %v (%x) vs %v (%x): cmp=%d",
					i, j, tuples[i], encoded[i], tuples[j], encoded[j], cmp)
			}
		}
	}
}
