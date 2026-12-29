package pginput

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"
)

func TestByteaVectorParity(t *testing.T) {
	for _, n := range []int{0, 1, 2, 7, 8, 15, 16, 17, 31, 32, 33, 47, 48, 63, 64, 65, 127, 128, 129, 4096, 65539} {
		for _, off := range []int{0, 1, 7, 15} {
			raw := make([]byte, n+off)
			for i := range raw {
				raw[i] = byte(i * 37)
				if raw[i] == '\\' {
					raw[i] = 0
				}
			}
			s := string(raw)[off:]
			checkByteaExpansion(t, s, s, off)
			for _, p := range []int{0, 1, 7, 8, 15, 16, 17, 31, 32, 63, n} {
				if p > n {
					continue
				}
				checkByteaExpansion(t, s[:p]+`\377\\`+s[p:], s[:p]+"\xff\\"+s[p:], off)
				got, err := AppendByteaHex(nil, s[:p]+`\q`+s[p:])
				if err != ErrByteaSyntax || string(got) != `\x`+hex.EncodeToString([]byte(s[:p])) {
					t.Fatalf("invalid escape n=%d p=%d", n, p)
				}
			}
			body := strings.Repeat("aB09cDEF", 1+(n+off)/8)[off : off+n]
			x, y := make([]byte, n+off), make([]byte, n+off)
			if !foldHex(x[off:], body) || !foldHexScalar(y[off:], body) || !bytes.Equal(x, y) {
				t.Fatalf("fold n=%d off=%d", n, off)
			}
		}
	}
	for p := 0; p < 65; p++ {
		for c := 0; c < 256; c++ {
			s := strings.Repeat("A", p) + string([]byte{byte(c)}) + strings.Repeat("0", 65-p)
			var x, y [66]byte
			if a, b := foldHex(x[:], s), foldHexScalar(y[:], s); a != b || a && x != y {
				t.Fatalf("fold p=%d c=%d", p, c)
			}
		}
	}
}

func checkByteaExpansion(t *testing.T, s, decoded string, off int) {
	t.Helper()
	buf := make([]byte, off, off+2+2*len(s))
	got, err := AppendByteaHex(buf, s)
	if err != nil || string(got[off:]) != `\x`+hex.EncodeToString([]byte(decoded)) {
		t.Fatalf("expand n=%d off=%d err=%v", len(s), off, err)
	}
}
