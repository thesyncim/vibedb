package pgdump

import (
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/textscan"
)

func naiveTabOrSlash(b []byte) (int, bool) {
	for i, c := range b {
		if c == '\t' {
			return i, false
		}
		if c == '\\' {
			return i, true
		}
	}
	return -1, false
}

func naiveJSONEscape(b []byte) int {
	for i, c := range b {
		if c < 0x20 || c == '"' || c == '\\' {
			return i
		}
	}
	return -1
}

func naiveQuoteOrSlash(b []byte) int {
	for i, c := range b {
		if c == '\'' || c == '\\' {
			return i
		}
	}
	return -1
}

func naiveCommentSpecial(b []byte) int {
	for i, c := range b {
		if c == '/' || c == '*' {
			return i
		}
	}
	return -1
}

func TestSIMDScanMatchesNaive(t *testing.T) {
	buf := make([]byte, 140)
	for length := 0; length <= len(buf); length++ {
		for i := range buf[:length] {
			buf[i] = 'a'
		}
		for pos := 0; pos <= length; pos++ {
			for _, b := range []byte{0x00, 0x09, 0x0a, 0x1f, 0x20, 0x21, '"', '$', '\'', '*', '-', '/', ';', 'E', 'e', '\\', 0x7f, 0x80, 0x9f, 0xa0, 0xff} {
				if pos < length {
					buf[pos] = b
				}
				s := buf[:length]
				gotI, gotS := findTabOrSlash(s)
				wantI, wantS := naiveTabOrSlash(s)
				if gotI != wantI || gotS != wantS {
					t.Fatalf("findTabOrSlash len=%d pos=%d b=0x%02x: got (%d,%t) want (%d,%t)", length, pos, b, gotI, gotS, wantI, wantS)
				}
				if got := textscan.FindJSONEscape(s); got != naiveJSONEscape(s) {
					t.Fatalf("findJSONEscape len=%d pos=%d b=0x%02x: got %d want %d", length, pos, b, got, naiveJSONEscape(s))
				}
				if got := textscan.FindEither(s, '\'', '\\'); got != naiveQuoteOrSlash(s) {
					t.Fatalf("findQuoteOrSlash len=%d pos=%d b=0x%02x: got %d want %d", length, pos, b, got, naiveQuoteOrSlash(s))
				}
				if got := textscan.FindEither(s, '/', '*'); got != naiveCommentSpecial(s) {
					t.Fatalf("findCommentSpecial len=%d pos=%d b=0x%02x: got %d want %d", length, pos, b, got, naiveCommentSpecial(s))
				}
				if got := findSQLNormalSpecial(s); got != findSQLNormalSpecialScalar(s) {
					t.Fatalf("findSQLNormalSpecial len=%d pos=%d b=0x%02x: got %d want %d", length, pos, b, got, findSQLNormalSpecialScalar(s))
				}
				if pos < length {
					buf[pos] = 'a'
				}
			}
		}
	}
	rng := rand.New(rand.NewPCG(42, 99))
	for range 2000 {
		n := rng.IntN(256)
		rb := make([]byte, n)
		for i := range rb {
			rb[i] = byte(rng.IntN(256))
		}
		gotI, gotS := findTabOrSlash(rb)
		wantI, wantS := naiveTabOrSlash(rb)
		if gotI != wantI || gotS != wantS {
			t.Fatalf("rand findTabOrSlash: got (%d,%t) want (%d,%t)", gotI, gotS, wantI, wantS)
		}
		if got := textscan.FindJSONEscape(rb); got != naiveJSONEscape(rb) {
			t.Fatalf("rand findJSONEscape: got %d want %d", got, naiveJSONEscape(rb))
		}
		if got := textscan.FindEither(rb, '\'', '\\'); got != naiveQuoteOrSlash(rb) {
			t.Fatalf("rand findQuoteOrSlash: got %d want %d", got, naiveQuoteOrSlash(rb))
		}
		if got := textscan.FindEither(rb, '/', '*'); got != naiveCommentSpecial(rb) {
			t.Fatalf("rand findCommentSpecial: got %d want %d", got, naiveCommentSpecial(rb))
		}
		if got := findSQLNormalSpecial(rb); got != findSQLNormalSpecialScalar(rb) {
			t.Fatalf("rand findSQLNormalSpecial: got %d want %d", got, findSQLNormalSpecialScalar(rb))
		}
	}
}

func TestPGDumpHotPathsZeroAllocs(t *testing.T) {
	clean := buildBenchCopyRow(false)
	escaped := buildBenchCopyRow(true)
	var scratch CopyRowScratch
	_ = DecodeCopyRow(clean, &scratch)
	_ = DecodeCopyRow(escaped, &scratch)
	if a := testing.AllocsPerRun(200, func() { _ = DecodeCopyRow(clean, &scratch) }); a != 0 {
		t.Fatalf("DecodeCopyRow(clean) allocs = %.1f, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() { _ = DecodeCopyRow(escaped, &scratch) }); a != 0 {
		t.Fatalf("DecodeCopyRow(escaped) allocs = %.1f, want 0", a)
	}
	qArr := buildBenchPGArray(true)
	uArr := buildBenchPGArray(false)
	dst := make([]byte, 0, len(qArr)*2)
	if a := testing.AllocsPerRun(200, func() {
		var err error
		dst, err = AppendPGArrayToJSON(dst[:0], qArr)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("AppendPGArrayToJSON(quoted) allocs = %.1f, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		var err error
		dst, err = AppendPGArrayToJSON(dst[:0], uArr)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("AppendPGArrayToJSON(unquoted) allocs = %.1f, want 0", a)
	}
}
