//go:build !race

package orderedkey

import (
	"strings"
	"testing"
)

func TestStringEscapedTailZeroAlloc(t *testing.T) {
	text := strings.Repeat("café\x00", 64)
	raw := []byte(text)
	dst := make([]byte, 0, len(text)+64+3)
	if allocs := testing.AllocsPerRun(200, func() {
		var ok bool
		dst, ok = AppendStringString(dst[:0], text, Descending)
		if !ok || len(dst) != cap(dst) {
			t.Fatal("unexpected string encoding")
		}
		dst, ok = AppendString(dst[:0], raw, Descending)
		if !ok || len(dst) != cap(dst) {
			t.Fatal("unexpected byte encoding")
		}
	}); allocs != 0 {
		t.Fatalf("escaped tail allocated %.2f allocs/op, want 0", allocs)
	}
}

func TestEncodeAndDecodeAllHotPathsZeroAlloc(t *testing.T) {
	dst := make([]byte, 0, 512)
	dec := make([]byte, 0, 512)
	longStr := string(benchLong)

	// Pre-build a composite key covering asc/desc strings, numbers, wide exponent, bool, null.
	var key []byte
	var ok bool
	key, ok = AppendString(key, benchLong, Ascending)
	if !ok {
		t.Fatal("str asc")
	}
	key, ok = AppendStringString(key, longStr, Descending)
	if !ok {
		t.Fatal("str desc")
	}
	key, ok = AppendJSONString(key, benchJSON, Descending)
	if !ok {
		t.Fatal("json desc")
	}
	key, ok = AppendNumber(key, benchInt, Ascending)
	if !ok {
		t.Fatal("int asc")
	}
	key, ok = AppendNumberString(key, "-12345.678e-3", Descending)
	if !ok {
		t.Fatal("dec desc")
	}
	key, ok = AppendNumber(key, benchWide, Descending)
	if !ok {
		t.Fatal("wide desc")
	}
	key, ok = AppendBool(key, true, Descending)
	if !ok {
		t.Fatal("bool desc")
	}
	key, ok = AppendNull(key, Descending)
	if !ok {
		t.Fatal("null desc")
	}

	if allocs := testing.AllocsPerRun(200, func() {
		buf := dst[:0]
		buf, _ = AppendString(buf, benchLong, Ascending)
		buf, _ = AppendStringString(buf, longStr, Descending)
		buf, _ = AppendJSONString(buf, benchJSON, Descending)
		buf, _ = AppendNumber(buf, benchInt, Ascending)
		buf, _ = AppendNumberString(buf, "-12345.678e-3", Descending)
		buf, _ = AppendNumber(buf, benchWide, Descending)
		buf, _ = AppendBool(buf, true, Descending)
		buf, _ = AppendNull(buf, Descending)
		_, _ = StringEncodedSize(benchLong)
		_, _ = JSONStringEncodedSize(benchJSON)
		_, _ = NumberEncodedSize(benchDecimal)
		dst = buf

		out, off := dec[:0], 0
		for off < len(key) {
			var err error
			_, out, off, err = DecodeComponent(out, key, off)
			if err != nil {
				t.Fatal(err)
			}
		}
		dec = out
	}); allocs != 0 {
		t.Fatalf("orderedkey hot encode/size/decode allocated %.2f allocs/op, want 0", allocs)
	}
}
