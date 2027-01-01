package driver

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func TestRound7WriteByteSlicePointer(t *testing.T) {
	val := []byte("hello")
	var nilPtr *[]byte

	got, err := operandValue(sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0}, []any{&val})
	if err != nil {
		t.Fatalf("operandValue(*[]byte): %v", err)
	}
	bs, ok := got.([]byte)
	if !ok || string(bs) != "hello" {
		t.Fatalf("operandValue(*[]byte) = %#v, want []byte(\"hello\")", got)
	}

	gotNil, err := operandValue(sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0}, []any{nilPtr})
	if err != nil {
		t.Fatalf("operandValue(nil *[]byte): %v", err)
	}
	if gotNil != nil {
		t.Fatalf("operandValue(nil *[]byte) = %#v, want nil", gotNil)
	}

	// Verify flatScalar encoding accepts both non-nil and nil *[]byte.
	n, err := flatScalarEncodedCapacityWithRaw(&val, 1024, false)
	if err != nil || n != uint64(len(`"hello"`)) {
		t.Fatalf("flatScalarEncodedCapacityWithRaw(&val) = (%d, %v), want (7, nil)", n, err)
	}
	nNil, err := flatScalarEncodedCapacityWithRaw(nilPtr, 1024, false)
	if err != nil || nNil != uint64(len("null")) {
		t.Fatalf("flatScalarEncodedCapacityWithRaw(nilPtr) = (%d, %v), want (4, nil)", nNil, err)
	}
}

func TestRound7AppendCopyCSVDirectEscapesCustomEscapeChar(t *testing.T) {
	opts := CopyExportOptions{
		Delim:   ',',
		Quote:   '"',
		Escape:  '\\',
		NullStr: "",
	}
	got := string(appendCopyCSVDirect(nil, []byte(`a\b"c`), opts))
	want := `"a\\b\"c"`
	if got != want {
		t.Fatalf("appendCopyCSVDirect = %q, want %q", got, want)
	}

	// Escape-only value (no delim, quote, or newline) must still be quoted & escaped.
	gotOnlyEsc := string(appendCopyCSVDirect(nil, []byte(`foo\bar`), opts))
	wantOnlyEsc := `"foo\\bar"`
	if gotOnlyEsc != wantOnlyEsc {
		t.Fatalf("appendCopyCSVDirect(escape only) = %q, want %q", gotOnlyEsc, wantOnlyEsc)
	}

	// Long value where escape char is past the first 8-byte SWAR word.
	gotLong := string(appendCopyCSVDirect(nil, []byte(`0123456789\end`), opts))
	wantLong := `"0123456789\\end"`
	if gotLong != wantLong {
		t.Fatalf("appendCopyCSVDirect(long) = %q, want %q", gotLong, wantLong)
	}
}
