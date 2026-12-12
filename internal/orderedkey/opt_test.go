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
