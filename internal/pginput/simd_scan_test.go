package pginput

import (
	"math/rand/v2"
	"strings"
	"testing"
)

func naiveAllBits01(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] != '0' && s[i] != '1' {
			return false
		}
	}
	return true
}

func naiveAllHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'A' && c <= 'F' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func naiveQuoteOrSlash(s string) int {
	for i := 0; i < len(s); i++ {
		if s[i] == '"' || s[i] == '\\' {
			return i
		}
	}
	return -1
}

func TestPGInputSIMDScanMatchesNaive(t *testing.T) {
	buf := make([]byte, 140)
	// Test allBits01 & allHexASCII with every possible byte at every position.
	for _, length := range []int{0, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 129} {
		for i := range buf[:length] {
			buf[i] = '0'
		}
		if !allBits01(string(buf[:length])) || !allHexASCII(string(buf[:length])) {
			t.Fatalf("all-zero len=%d rejected", length)
		}
		for pos := 0; pos < length; pos++ {
			for _, b := range []byte{0x00, '/', '0', '1', '2', '9', ':', '@', 'A', 'F', 'G', '`', 'a', 'f', 'g', 0x7f, 0x80, 0xff} {
				buf[pos] = b
				s := string(buf[:length])
				if got := allBits01(s); got != naiveAllBits01(s) {
					t.Fatalf("allBits01 len=%d pos=%d b=0x%02x: got %t want %t", length, pos, b, got, naiveAllBits01(s))
				}
				if got := allHexASCII(s); got != naiveAllHex(s) {
					t.Fatalf("allHexASCII len=%d pos=%d b=0x%02x: got %t want %t", length, pos, b, got, naiveAllHex(s))
				}
			}
			buf[pos] = '0'
		}
	}
	// Test findQuoteOrSlash & findJSONBOutsideSpecial.
	for length := 0; length <= 140; length++ {
		for i := range buf[:length] {
			buf[i] = 'a'
		}
		for pos := 0; pos <= length; pos++ {
			for _, b := range []byte{0x00, '"', '-', '/', '0', '5', '9', ':', '\\', 0x80, 0xff} {
				if pos < length {
					buf[pos] = b
				}
				s := string(buf[:length])
				if got := findQuoteOrSlash(s); got != naiveQuoteOrSlash(s) {
					t.Fatalf("findQuoteOrSlash len=%d pos=%d b=0x%02x: got %d want %d", length, pos, b, got, naiveQuoteOrSlash(s))
				}
				if got := findJSONBOutsideSpecial(s); got != findJSONBOutsideSpecialScalar(s) {
					t.Fatalf("findJSONBOutsideSpecial len=%d pos=%d b=0x%02x: got %d want %d", length, pos, b, got, findJSONBOutsideSpecialScalar(s))
				}
				if pos < length {
					buf[pos] = 'a'
				}
			}
		}
	}
	rng := rand.New(rand.NewPCG(7, 13))
	for range 1000 {
		n := rng.IntN(200)
		rb := make([]byte, n)
		for i := range rb {
			rb[i] = byte(rng.IntN(256))
		}
		s := string(rb)
		if allBits01(s) != naiveAllBits01(s) {
			t.Fatal("rand allBits01 mismatch")
		}
		if allHexASCII(s) != naiveAllHex(s) {
			t.Fatal("rand allHexASCII mismatch")
		}
		if findQuoteOrSlash(s) != naiveQuoteOrSlash(s) {
			t.Fatal("rand findQuoteOrSlash mismatch")
		}
		if findJSONBOutsideSpecial(s) != findJSONBOutsideSpecialScalar(s) {
			t.Fatal("rand findJSONBOutsideSpecial mismatch")
		}
	}
}

func TestPGInputHotPathsZeroAllocs(t *testing.T) {
	var u [16]byte
	dst := make([]byte, 0, 64)
	byteaHex := `\x` + strings.Repeat("deadbeefcafebabe", 128)
	byteaEsc := strings.Repeat("plain-ascii-bytes-for-bytea-escape-fast-path-", 46)
	bits2k := "b" + strings.Repeat("01101001", 256)
	json2k := `{"doc":"` + strings.Repeat("The quick brown fox jumps over the lazy dog. ", 40) + `","count":12345,"ok":true}`

	checks := []struct {
		name string
		fn   func()
	}{
		{"UUID", func() { _ = UUID("550e8400-e29b-41d4-a716-446655440000", &u) }},
		{"AppendUUID", func() { dst = AppendUUID(dst[:0], &u) }},
		{"Integer", func() { _, _ = Integer("1234567890123456", 64, nil) }},
		{"ParseTimestampISO", func() { _, _, _ = ParseTimestamp("2026-12-22 10:20:30.123456+00:00", true, benchNow) }},
		{"ParseDateISO", func() { _, _ = ParseDate("2026-12-22", benchNow) }},
		{"Numeric", func() { _, _ = Numeric("1234567890.123456", 18, 6, nil) }},
		{"FloatHexNoExp", func() { _, _ = Float("0x1.fp3", 64, nil); _, _ = Float("0x1.8", 64, nil) }},
		{"ByteaHex2KiB", func() { _, _ = Bytea(byteaHex, nil) }},
		{"ByteaEscape2KiB", func() { _, _ = Bytea(byteaEsc, nil) }},
		{"BitString2KiB", func() { _, _ = BitString(bits2k, 0, true, nil) }},
		{"JSONBScalars2KiB", func() { _, _ = JSONBScalars(json2k, nil) }},
		{"Boolean", func() { _, _ = Boolean("true") }},
		{"LSN", func() { _ = LSN("16/B374D848") }},
	}
	for _, tc := range checks {
		if a := testing.AllocsPerRun(200, tc.fn); a != 0 {
			t.Fatalf("%s allocated %.1f times, want 0", tc.name, a)
		}
	}
}
