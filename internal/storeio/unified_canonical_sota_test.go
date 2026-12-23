package storeio

import (
	"bytes"
	"math"
	"testing"
)

func TestUnifiedCanonicalSWARAndHexParity(t *testing.T) {
	quoteCases := []struct {
		in   string
		want string
	}{
		{"", `""`},
		{"hello", `"hello"`},
		{"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ", `"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"`},
		{"abcdefg\"h", `"abcdefg\"h"`},
		{"abcdefgh\\i", `"abcdefgh\\i"`},
		{"a\nb\rc\td\be\ff\x00\x1f", `"a\nb\rc\td\be\ff\u0000\u001f"`},
		{"utf8-αβγ-\u2028-\u2029-end", `"utf8-αβγ-\u2028-\u2029-end"`},
	}
	var dst [256]byte
	for _, tc := range quoteCases {
		got := string(appendCanonicalQuoted(dst[:0], []byte(tc.in)))
		if got != tc.want {
			t.Fatalf("appendCanonicalQuoted(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	rawCases := []struct {
		raw  string
		want bool
	}{
		{`"0123456789abcdef0123456789abcdef"`, true},
		{`"hello\"world\n\r\t\b\f\\\u0001\u2028\u2029"`, true},
		{`"hello\/world"`, false},
		{`"hello\u000aworld"`, false},
		{`"hello\u001Fworld"`, false},
		{`"hello\u0020world"`, false},
		{`"01234567` + "\u2028" + `end"`, false},
		{`"01234567` + "\u2029" + `end"`, false},
	}
	for _, tc := range rawCases {
		if got := rawQuotedStringIsCanonical([]byte(tc.raw)); got != tc.want {
			t.Fatalf("rawQuotedStringIsCanonical(%q) = %v, want %v", tc.raw, got, tc.want)
		}
	}

	for _, tc := range []struct {
		in    string
		wantV int
		wantL bool
	}{
		{"0000", 0, true},
		{"2028", 0x2028, true},
		{"abcd", 0xabcd, true},
		{"abCd", 0xabcd, false},
		{"FFFF", 0xffff, false},
		{"000g", -1, false},
		{"000", -1, false},
	} {
		v, l := hex4Lower([]byte(tc.in))
		if v != tc.wantV || l != tc.wantL {
			t.Fatalf("hex4Lower(%q) = (%#x, %v), want (%#x, %v)", tc.in, v, l, tc.wantV, tc.wantL)
		}
	}

	var vb [16]byte
	for _, val := range []int64{0, 1, -1, 63, -64, 64, -65, 12345, -12345, math.MaxInt32, math.MinInt32, math.MaxInt64, math.MinInt64} {
		enc := AppendZigzagVarint(vb[:0], val)
		got, n := DecodeZigzagVarint(enc)
		if got != val || n != len(enc) {
			t.Fatalf("zigzag(%d): got (%d, %d), want (%d, %d)", val, got, n, val, len(enc))
		}
	}
	// Truncated and oversized fail closed.
	if _, n := DecodeZigzagVarint(nil); n != 0 {
		t.Fatalf("empty decode n=%d, want 0", n)
	}
	if _, n := DecodeZigzagVarint([]byte{0x80}); n != 0 {
		t.Fatalf("truncated 1B decode n=%d, want 0", n)
	}
	if _, n := DecodeZigzagVarint([]byte{0x80, 0x80}); n != 0 {
		t.Fatalf("truncated 2B decode n=%d, want 0", n)
	}
	if _, n := DecodeZigzagVarint([]byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02}); n != 0 {
		t.Fatalf("overflow 10B decode n=%d, want 0", n)
	}

	// Warm zero-alloc gates.
	ascii := bytes.Repeat([]byte("vibedb-canonical-json-value-"), 4)
	quoted := append(append([]byte{'"'}, ascii...), '"')
	z3 := AppendZigzagVarint(nil, 12345)
	num := []byte("12345678901234567")

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"append_quoted_ascii", func() { _ = appendCanonicalQuoted(dst[:0], ascii) }},
		{"raw_canonical_ascii", func() { _ = rawQuotedStringIsCanonical(quoted) }},
		{"decode_zigzag_3b", func() { _, _ = DecodeZigzagVarint(z3) }},
		{"canonical_int_value", func() { _, _ = CanonicalIntValue(num) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if a := testing.AllocsPerRun(500, tc.fn); a != 0 {
				t.Fatalf("%s allocs = %.2f, want 0", tc.name, a)
			}
		})
	}
}

func BenchmarkUnifiedCanonicalSOTA(b *testing.B) {
	ascii := bytes.Repeat([]byte("vibedb-canonical-json-value-"), 5)
	quoted := append(append([]byte{'"'}, ascii...), '"')
	var dst [256]byte
	hexIn := []byte("202a")
	z1 := AppendZigzagVarint(nil, 42)
	z3 := AppendZigzagVarint(nil, 54321)
	num := []byte("12345678901234567")

	b.Run("append_quoted_ascii", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = appendCanonicalQuoted(dst[:0], ascii)
		}
	})
	b.Run("raw_canonical_ascii", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = rawQuotedStringIsCanonical(quoted)
		}
	})
	b.Run("hex4_lower", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = hex4Lower(hexIn)
		}
	})
	b.Run("decode_zigzag_1b", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = DecodeZigzagVarint(z1)
		}
	})
	b.Run("decode_zigzag_3b", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = DecodeZigzagVarint(z3)
		}
	})
	b.Run("canonical_int_value", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = CanonicalIntValue(num)
		}
	})
}
