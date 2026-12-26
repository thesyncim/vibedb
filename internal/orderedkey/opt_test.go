package orderedkey

import (
	"bytes"
	"strings"
	"testing"
)

func TestSWARStringBoundariesAndParity(t *testing.T) {
	// Test every length 0..35, embedded NUL at every byte offset 0..16, valid UTF-8
	// multi-byte chars at every offset, and invalid UTF-8 at every offset.
	dirs := []Direction{Ascending, Descending}

	for n := 0; n <= 35; n++ {
		raw := bytes.Repeat([]byte("a"), n)
		for _, dir := range dirs {
			gotB, okB := AppendString(nil, raw, dir)
			gotS, okS := AppendStringString(nil, string(raw), dir)
			if !okB || !okS || !bytes.Equal(gotB, gotS) {
				t.Fatalf("len=%d dir=%v parity failed: okB=%v okS=%v", n, dir, okB, okS)
			}
			sz, okSz := StringEncodedSize(raw)
			if !okSz || sz != len(gotB) {
				t.Fatalf("len=%d StringEncodedSize=%d,%v want %d", n, sz, okSz, len(gotB))
			}
			comp, out, next, err := DecodeComponent(nil, gotB, 0)
			if err != nil || next != len(gotB) || comp.Kind != KindString || comp.Descending != (dir == Descending) || !bytes.Equal(out, raw) {
				t.Fatalf("len=%d dir=%v decode mismatch: err=%v next=%d out=%q", n, dir, err, next, out)
			}
		}
	}

	// Embedded NUL and multi-byte UTF-8 at every byte lane 0..16.
	for pos := 0; pos <= 16; pos++ {
		for _, insert := range [][]byte{{0x00}, []byte("é"), []byte("🚀"), {0x00, 0x00}} {
			raw := append(bytes.Repeat([]byte("x"), pos), insert...)
			raw = append(raw, bytes.Repeat([]byte("y"), 11)...)
			for _, dir := range dirs {
				gotB, okB := AppendString(nil, raw, dir)
				gotS, okS := AppendStringString(nil, string(raw), dir)
				if !okB || !okS || !bytes.Equal(gotB, gotS) {
					t.Fatalf("pos=%d insert=%x dir=%v failed", pos, insert, dir)
				}
				sz, okSz := StringEncodedSize(raw)
				if !okSz || sz != len(gotB) {
					t.Fatalf("pos=%d insert=%x size=%d,%v want %d", pos, insert, sz, okSz, len(gotB))
				}
				comp, out, next, err := DecodeComponent(nil, gotB, 0)
				if err != nil || next != len(gotB) || comp.Kind != KindString || !bytes.Equal(out, raw) {
					t.Fatalf("pos=%d insert=%x dir=%v decode failed: err=%v", pos, insert, dir, err)
				}
			}
		}
	}

	// Invalid UTF-8 at every byte lane 0..16 must fail closed and leave dst[:start] intact.
	for pos := 0; pos <= 16; pos++ {
		bad := append(bytes.Repeat([]byte("a"), pos), 0xff, 'z', 'z')
		for _, dir := range dirs {
			prefix := []byte("keep")
			outB, okB := AppendString(prefix, bad, dir)
			if okB || !bytes.Equal(outB, prefix) {
				t.Fatalf("AppendString accepted invalid UTF-8 at pos=%d dir=%v (ok=%v out=%q)", pos, dir, okB, outB)
			}
			outS, okS := AppendStringString(prefix, string(bad), dir)
			if okS || !bytes.Equal(outS, prefix) {
				t.Fatalf("AppendStringString accepted invalid UTF-8 at pos=%d dir=%v", pos, dir)
			}
			if _, okSz := StringEncodedSize(bad); okSz {
				t.Fatalf("StringEncodedSize accepted invalid UTF-8 at pos=%d", pos)
			}
			// JSON string with invalid raw UTF-8 must also fail closed.
			jsonBad := append(append([]byte{'"'}, bad...), '"')
			outJ, okJ := AppendJSONString(prefix, jsonBad, dir)
			if okJ || !bytes.Equal(outJ, prefix) {
				t.Fatalf("AppendJSONString accepted invalid UTF-8 at pos=%d dir=%v", pos, dir)
			}
			if _, okJSz := JSONStringEncodedSize(jsonBad); okJSz {
				t.Fatalf("JSONStringEncodedSize accepted invalid UTF-8 at pos=%d", pos)
			}
		}
	}

	// Malformed & truncated decoded string keys across SWAR lanes.
	for pos := 0; pos <= 16; pos++ {
		// Bad escape 0x00, 0x01 after pos ASCII bytes.
		asc := append([]byte{tagString}, bytes.Repeat([]byte("a"), pos)...)
		asc = append(asc, 0x00, 0x01)
		if _, _, _, err := DecodeComponent(nil, asc, 0); err != ErrMalformedKey {
			t.Fatalf("pos=%d bad asc escape err=%v want ErrMalformedKey", pos, err)
		}
		// Truncated right after 0x00.
		trunc := append([]byte{tagString}, bytes.Repeat([]byte("a"), pos)...)
		trunc = append(trunc, 0x00)
		if _, _, _, err := DecodeComponent(nil, trunc, 0); err != ErrKeyTruncated {
			t.Fatalf("pos=%d trunc asc err=%v want ErrKeyTruncated", pos, err)
		}
		// Invalid UTF-8 embedded in an otherwise valid framed key (both Asc and Desc).
		invUTF8 := append([]byte{tagString}, bytes.Repeat([]byte("a"), pos)...)
		invUTF8 = append(invUTF8, 0xfe, 'b', 0x00, 0x00)
		if _, _, _, err := DecodeComponent(nil, invUTF8, 0); err != ErrMalformedKey {
			t.Fatalf("pos=%d invalid UTF-8 asc err=%v want ErrMalformedKey", pos, err)
		}
		invDesc := bytes.Clone(invUTF8)
		invert(invDesc)
		if _, _, _, err := DecodeComponent(nil, invDesc, 0); err != ErrMalformedKey {
			t.Fatalf("pos=%d invalid UTF-8 desc err=%v want ErrMalformedKey", pos, err)
		}
	}

	// Descending JSON string with escapes, surrogates, and non-ASCII UTF-8 must match AppendString.
	rawJSON := []byte(`"hello\u0000world\n\t\"\\\/é🚀` + strings.Repeat("Z", 24) + `\uD83D\uDE00"`)
	decodedExpected := []byte("hello\x00world\n\t\"\\/é🚀" + strings.Repeat("Z", 24) + "😀")
	for _, dir := range dirs {
		gotJSON, ok := AppendJSONString(nil, rawJSON, dir)
		if !ok {
			t.Fatalf("AppendJSONString failed dir=%v", dir)
		}
		wantStr, ok := AppendString(nil, decodedExpected, dir)
		if !ok {
			t.Fatalf("AppendString failed dir=%v", dir)
		}
		if !bytes.Equal(gotJSON, wantStr) {
			t.Fatalf("AppendJSONString dir=%v != AppendString", dir)
		}
		sz, ok := JSONStringEncodedSize(rawJSON)
		if !ok || sz != len(gotJSON) {
			t.Fatalf("JSONStringEncodedSize = %d,%v want %d", sz, ok, len(gotJSON))
		}
	}
}

func TestLane30CSWARJSONAndInt64Edges(t *testing.T) {
	dirs := []Direction{Ascending, Descending}

	// Clean printable ASCII JSON strings across lengths 0..80 (including 0x7f).
	for n := 0; n <= 80; n++ {
		inner := bytes.Repeat([]byte("A"), n)
		if n > 0 {
			inner[n-1] = 0x7f
		}
		raw := append(append([]byte{'"'}, inner...), '"')
		for _, dir := range dirs {
			gotJ, okJ := AppendJSONString(nil, raw, dir)
			wantS, okS := AppendString(nil, inner, dir)
			if !okJ || !okS || !bytes.Equal(gotJ, wantS) {
				t.Fatalf("clean JSON len=%d dir=%v mismatch", n, dir)
			}
			sz, okSz := JSONStringEncodedSize(raw)
			if !okSz || sz != len(gotJ) {
				t.Fatalf("clean JSON size len=%d got=%d,%v want %d", n, sz, okSz, len(gotJ))
			}
		}
	}

	// Control bytes, quote, backslash, and non-ASCII at every lane 0..17.
	for pos := 0; pos <= 17; pos++ {
		for _, esc := range []struct {
			raw string
			dec []byte
		}{
			{`\"`, []byte{'"'}},
			{`\\`, []byte{'\\'}},
			{`\n`, []byte{'\n'}},
			{`\u0000`, []byte{0}},
			{"é", []byte("é")},
		} {
			raw := `"` + strings.Repeat("b", pos) + esc.raw + strings.Repeat("c", 11) + `"`
			dec := append(bytes.Repeat([]byte("b"), pos), esc.dec...)
			dec = append(dec, bytes.Repeat([]byte("c"), 11)...)
			for _, dir := range dirs {
				gotJ, okJ := AppendJSONString(nil, []byte(raw), dir)
				wantS, okS := AppendString(nil, dec, dir)
				if !okJ || !okS || !bytes.Equal(gotJ, wantS) {
					t.Fatalf("esc pos=%d raw=%s dir=%v mismatch", pos, raw, dir)
				}
			}
		}
		// Unescaped control byte 0x1f and 0x00 must fail closed.
		for _, ctrl := range []byte{0x00, 0x01, 0x1f} {
			raw := append([]byte{'"'}, bytes.Repeat([]byte("a"), pos)...)
			raw = append(raw, ctrl, 'x', '"')
			if _, ok := AppendJSONString(nil, raw, Ascending); ok {
				t.Fatalf("accepted unescaped ctrl 0x%02x at pos=%d", ctrl, pos)
			}
			if _, ok := JSONStringEncodedSize(raw); ok {
				t.Fatalf("sized unescaped ctrl 0x%02x at pos=%d", ctrl, pos)
			}
		}
	}

	// AppendInt64Ascending + SmallInteger around every power of 2 and power of 10.
	check := func(v int64) {
		got := AppendInt64Ascending(nil, v)
		got2, ok := AppendNumber(nil, []byte(strings.TrimSpace(string(appendInt(nil, v)))), Ascending)
		if !ok || !bytes.Equal(got, got2) {
			t.Fatalf("AppendInt64Ascending(%d) mismatch: %x vs %x", v, got, got2)
		}
		if v > -1_000_000_000_000_000_000 && v < 1_000_000_000_000_000_000 {
			sv, ok := SmallInteger(string(got))
			if !ok || sv != v {
				t.Fatalf("SmallInteger(%d) = %d,%v", v, sv, ok)
			}
		}
	}
	check(0)
	check(1)
	check(-1)
	check(1<<63 - 1)
	check(-1 << 63)
	for _, p := range pow10Uint64[:19] {
		if p <= 1<<63-1 {
			check(int64(p))
			check(int64(p - 1))
			check(-int64(p))
			check(-int64(p - 1))
			if p < 1<<63-1 {
				check(int64(p + 1))
				check(-int64(p + 1))
			}
		}
	}
	for k := uint(0); k < 63; k++ {
		v := int64(1) << k
		check(v)
		check(v - 1)
		check(-v)
		check(-(v - 1))
	}

	// decodeExponent 1-byte fast path edge cases.
	if _, _, err := decodeExponent([]byte{expHeaderZero + 1}, 0, 0); err != ErrKeyTruncated {
		t.Fatalf("truncated 1-byte exp: got %v want ErrKeyTruncated", err)
	}
	if _, _, err := decodeExponent([]byte{expHeaderZero + 1, 0}, 0, 0); err != ErrMalformedKey {
		t.Fatalf("zero 1-byte exp: got %v want ErrMalformedKey", err)
	}
	if e, next, err := decodeExponent([]byte{expHeaderZero + 1, 42}, 0, 0); err != nil || e.compact != 42 || next != 2 {
		t.Fatalf("valid 1-byte exp: got %+v,%d,%v", e, next, err)
	}
	if e, next, err := decodeExponent([]byte{^(expHeaderZero + 1), ^byte(255)}, 0, 0xff); err != nil || e.compact != 255 || next != 2 {
		t.Fatalf("valid desc 1-byte exp: got %+v,%d,%v", e, next, err)
	}
}

func appendInt(dst []byte, v int64) []byte {
	if v == 0 {
		return append(dst, '0')
	}
	if v < 0 {
		dst = append(dst, '-')
		u := uint64(-v)
		var buf [20]byte
		i := len(buf)
		for u > 0 {
			i--
			buf[i] = byte('0' + u%10)
			u /= 10
		}
		return append(dst, buf[i:]...)
	}
	u := uint64(v)
	var buf [20]byte
	i := len(buf)
	for u > 0 {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
	}
	return append(dst, buf[i:]...)
}
