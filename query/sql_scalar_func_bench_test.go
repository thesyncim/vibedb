package query

import (
	"bytes"
	"strings"
	"testing"
	"unicode"
)

func TestScalarFuncSWARASCIIParity(t *testing.T) {
	inputs := []string{
		"",
		"a",
		"A",
		"ab",
		"AbCdEfG",
		"01234567",
		"012345678",
		"HELLO, WORLD! 1234567890 @[]`{}",
		"already lowercase ascii string with spaces 1234567890",
		"MIXED Case String With Numbers 1234567890 And Symbols !@#$%^&*()_+=-~",
		"   \t\n\r  padded value \t\r\n   ",
		"   \t\n  ",
		"café résumé naïve",
		"hello 世界 UPPER lower",
		"prefix_ASCII_" + strings.Repeat("AbCdEfGh", 32) + "_é_" + strings.Repeat("XyZ!", 16),
	}
	var arena []byte
	for _, s := range inputs {
		// isASCII parity
		wantASCII := true
		for i := 0; i < len(s); i++ {
			if s[i] >= 0x80 {
				wantASCII = false
				break
			}
		}
		if got := isASCII(s); got != wantASCII {
			t.Fatalf("isASCII(%q) = %v, want %v", s, got, wantASCII)
		}
		// runeCountFast parity
		if got, want := runeCountFast(s), len([]rune(s)); got != want {
			t.Fatalf("runeCountFast(%q) = %d, want %d", s, got, want)
		}
		// appendLower parity
		arena = arena[:0]
		gotL, err := appendLower(&arena, s, nil, nil)
		if err != nil {
			t.Fatalf("appendLower(%q): %v", s, err)
		}
		var wb strings.Builder
		for _, r := range s {
			wb.WriteRune(unicode.ToLower(r))
		}
		if gotL != wb.String() {
			t.Fatalf("appendLower(%q) = %q, want %q", s, gotL, wb.String())
		}
		// appendUpper parity
		arena = arena[:0]
		gotU, err := appendUpper(&arena, s, nil, nil)
		if err != nil {
			t.Fatalf("appendUpper(%q): %v", s, err)
		}
		var wu strings.Builder
		for _, r := range s {
			wu.WriteRune(unicode.ToUpper(r))
		}
		if gotU != wu.String() {
			t.Fatalf("appendUpper(%q) = %q, want %q", s, gotU, wu.String())
		}
		// trimLeftSpaceFast / trimRightSpaceFast parity
		if got, want := trimLeftSpaceFast(s), strings.TrimLeftFunc(s, unicode.IsSpace); got != want {
			t.Fatalf("trimLeftSpaceFast(%q) = %q, want %q", s, got, want)
		}
		if got, want := trimRightSpaceFast(s), strings.TrimRightFunc(s, unicode.IsSpace); got != want {
			t.Fatalf("trimRightSpaceFast(%q) = %q, want %q", s, got, want)
		}
	}
	// Explicit boundary check for SWAR range edges '@'(0x40), 'A'(0x41), 'Z'(0x5a), '['(0x5b),
	// '`'(0x60), 'a'(0x61), 'z'(0x7a), '{'(0x7b), 0x00, 0x7f.
	var edgeBuf bytes.Buffer
	for b := 0; b < 128; b++ {
		edgeBuf.WriteByte(byte(b))
	}
	edges := edgeBuf.String()
	arena = arena[:0]
	gotL, err := appendLower(&arena, edges, nil, nil)
	if err != nil || gotL != strings.ToLower(edges) {
		t.Fatalf("edges lower mismatch: err=%v", err)
	}
	arena = arena[:0]
	gotU, err := appendUpper(&arena, edges, nil, nil)
	if err != nil || gotU != strings.ToUpper(edges) {
		t.Fatalf("edges upper mismatch: err=%v", err)
	}
}

func BenchmarkScalarFuncs(b *testing.B) {
	mixed := "Order_ID=12345678; Customer=ACME_CORP_INTERNATIONAL; Region=US-EAST-1; Status=CONFIRMED; Note=Standard Priority Delivery Payload 2026!"
	lowerOnly := strings.ToLower(mixed)
	padded := "   \t  " + mixed + "   \r\n "
	partA := "customer_prefix_"
	partB := "0123456789abcdef"

	var r statementScalar
	r.values = make([]statementScalarValue, 4)
	arena := make([]byte, 0, 1024)

	var nodeLower, nodeUpper, nodeLength, nodeSubstr, nodeConcat, nodeTrim, nodeAbs, nodeRound statementScalarNode
	nodeLower.funcName = "lower"
	nodeLower.funcArgs = []int32{0}
	nodeUpper.funcName = "upper"
	nodeUpper.funcArgs = []int32{0}
	nodeLength.funcName = "length"
	nodeLength.funcArgs = []int32{0}
	nodeSubstr.funcName = "substr"
	nodeSubstr.funcArgs = []int32{0, 1, 2}
	nodeConcat.funcName = "concat"
	nodeConcat.funcArgs = []int32{0, 1}
	nodeTrim.funcName = "trim"
	nodeTrim.funcArgs = []int32{0}
	nodeAbs.funcName = "abs"
	nodeAbs.funcArgs = []int32{0}
	nodeRound.funcName = "round"
	nodeRound.funcArgs = []int32{0, 1}

	b.Run("lower_mixed_128B", func(b *testing.B) {
		r.values[0] = statementScalarValue{value: scalar{kind: kindString, sval: mixed}}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			arena = arena[:0]
			if _, err := r.evalFunc(&nodeLower, &arena, nil, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("lower_already_128B", func(b *testing.B) {
		r.values[0] = statementScalarValue{value: scalar{kind: kindString, sval: lowerOnly}}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			arena = arena[:0]
			if _, err := r.evalFunc(&nodeLower, &arena, nil, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("upper_mixed_128B", func(b *testing.B) {
		r.values[0] = statementScalarValue{value: scalar{kind: kindString, sval: mixed}}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			arena = arena[:0]
			if _, err := r.evalFunc(&nodeUpper, &arena, nil, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("length_128B", func(b *testing.B) {
		r.values[0] = statementScalarValue{value: scalar{kind: kindString, sval: mixed}}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			arena = arena[:0]
			if _, err := r.evalFunc(&nodeLength, &arena, nil, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("substr_128B", func(b *testing.B) {
		r.values[0] = statementScalarValue{value: scalar{kind: kindString, sval: mixed}}
		r.values[1] = statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: 19}}
		r.values[2] = statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: 32}}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			arena = arena[:0]
			if _, err := r.evalFunc(&nodeSubstr, &arena, nil, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("concat_2", func(b *testing.B) {
		r.values[0] = statementScalarValue{value: scalar{kind: kindString, sval: partA}}
		r.values[1] = statementScalarValue{value: scalar{kind: kindString, sval: partB}}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			arena = arena[:0]
			if _, err := r.evalFunc(&nodeConcat, &arena, nil, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("trim_padded_128B", func(b *testing.B) {
		r.values[0] = statementScalarValue{value: scalar{kind: kindString, sval: padded}}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			arena = arena[:0]
			if _, err := r.evalFunc(&nodeTrim, &arena, nil, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("abs_int", func(b *testing.B) {
		r.values[0] = statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: -987654}}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			arena = arena[:0]
			if _, err := r.evalFunc(&nodeAbs, &arena, nil, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("round_2", func(b *testing.B) {
		r.values[0] = statementScalarValue{value: scalar{kind: kindNumber, num: []byte("12345.6789")}}
		r.values[1] = statementScalarValue{value: scalar{kind: kindNumber, isInt: true, ival: 2}}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			arena = arena[:0]
			if _, err := r.evalFunc(&nodeRound, &arena, nil, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}
