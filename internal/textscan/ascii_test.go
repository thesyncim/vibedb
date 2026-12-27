package textscan

import (
	"bytes"
	"strings"
	"testing"
)

func TestASCIIAndHex(t *testing.T) {
	for i := range 256 {
		c := byte(i)
		digit := '0' <= c && c <= '9'
		upper := 'A' <= c && c <= 'Z'
		lower := 'a' <= c && c <= 'z'
		if IsDigit(c) != digit || IsAlpha(c) != (upper || lower) || IsSpace(c) != strings.ContainsRune(" \t\r\n\v\f", rune(c)) {
			t.Fatalf("ASCII class for byte %#02x", c)
		}
		lo, hi := c, c
		if upper {
			lo += 32
		}
		if lower {
			hi -= 32
		}
		if Lower(c) != lo || Upper(c) != hi {
			t.Fatalf("case conversion for byte %#02x", c)
		}
		if got, want := HexDigit(c), byte(strings.IndexByte("0123456789abcdef", lo)); got != want {
			t.Fatalf("digit for %#02x = %d, want %d", c, got, want)
		}
	}
	if Hex4('a', '1', 'F', '0') != 0xa1f0 || Hex4('0', '0', '0', '0') != 0 {
		t.Error("wrong value for a four-digit escape")
	}
	for i := range 4 {
		digits := [4]byte{'f', 'f', 'f', 'f'}
		digits[i] = 'g'
		if Hex4(digits[0], digits[1], digits[2], digits[3]) != -1 {
			t.Fatalf("accepted %q", digits)
		}
	}
}

func TestScanAndEscapeZeroAlloc(t *testing.T) {
	src := []byte("\x00\x1b\b\f\n\r\t\"\\<>&/é")
	const want = "prefix\\u0000\\u001b\\b\\f\\n\\r\\t\\\"\\\\<>&/é"
	buf := make([]byte, 0, len(want))
	b := append(bytes.Repeat([]byte{'a'}, 255), '\n', '"', 0xff)
	allocs := testing.AllocsPerRun(200, func() {
		if FindJSONEscape(b) != 255 || FindEither(b, '"', '\\') != 256 || FindNonASCII(b) != 257 {
			t.Fatal("wrong delimiter offset")
		}
		out := append(buf, "prefix"...)
		for _, c := range src {
			out = AppendJSONEscapedByte(out, c)
		}
		if string(out) != want {
			t.Fatalf("got %q, want %q", out, want)
		}
	})
	if allocs != 0 {
		t.Fatalf("%g allocations per scan and escape", allocs)
	}
}
