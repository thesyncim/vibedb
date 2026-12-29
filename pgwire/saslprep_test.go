package pgwire

import (
	"encoding/binary"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/saslprep"
)

func TestSASLprepRFC4013ExamplesAndMappings(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
		want string
	}{
		{name: "printable ASCII", in: "Printable-ASCII_1234!", want: "Printable-ASCII_1234!"},
		{name: "single space", in: " ", want: " "},
		{name: "leading/trailing space", in: " user ", want: " user "},
		{name: "RFC 4013 soft hyphen", in: "I\u00ADX", want: "IX"},
		{name: "RFC 4013 plain user", in: "user", want: "user"},
		{name: "RFC 4013 case preserved", in: "USER", want: "USER"},
		{name: "RFC 4013 feminine ordinal", in: "\u00AA", want: "a"},
		{name: "RFC 4013 Roman numeral IX", in: "\u2168", want: "IX"},
		{name: "RFC 4013 valid bidi", in: "\u0627\u0031\u0628", want: "\u0627\u0031\u0628"},
		{name: "B.1 ZWSP/ZWNJ/ZWJ/WJ/BOM", in: "a\u200Bb\u200Cc\u200Dd\u2060e\uFEFFf", want: "abcdef"},
		{name: "C.1.2 NBSP mapped to space", in: "user\u00A0name", want: "user name"},
		{name: "C.1.2 ideographic/en/narrow spaces", in: "a\u1680b\u2000c\u202Fd\u205Fe\u3000f", want: "a b c d e f"},
		{name: "NFD Latin-1 to NFC", in: "cafe\u0301", want: "caf\u00E9"},
		{name: "NFC Latin-1 unchanged", in: "caf\u00E9", want: "caf\u00E9"},
		{name: "fullwidth ASCII", in: "\uFF21\uFF22\uFF23\uFF11\uFF12", want: "ABC12"},
		{name: "ligature fi/fl/ffi", in: "\uFB01\uFB02\uFB03", want: "fiflffi"},
		{name: "Hangul Jamo composition", in: "\u1100\u1161\u11A8", want: "\uAC01"},
		{name: "Hangul syllable preserved", in: "\uAC00", want: "\uAC00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := saslprep.Normalize(tc.in)
			if err != nil {
				t.Fatalf("Normalize(%q) unexpected error: %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("Normalize(%q) = %q (%x), want %q (%x)", tc.in, got, got, tc.want, tc.want)
			}
		})
	}
}

func TestSASLprepRejectsProhibitedAndInvalidBidi(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
	}{
		{name: "C.2.1 NUL", in: "a\x00b"},
		{name: "C.2.1 BEL (RFC 4013)", in: "\u0007"},
		{name: "C.2.1 tab", in: "a\tb"},
		{name: "C.2.1 newline", in: "a\nb"},
		{name: "C.2.1 DEL", in: "a\x7fb"},
		{name: "C.2.2 U+0085", in: "a\u0085b"},
		{name: "C.2.2 U+180E", in: "a\u180Eb"},
		{name: "C.2.2 U+2028", in: "a\u2028b"},
		{name: "C.2.2 U+2061", in: "a\u2061b"},
		{name: "C.2.2 U+1D173", in: "a\U0001D173b"},
		{name: "C.3 private use BMP", in: "a\uE000b"},
		{name: "C.3 private use plane 15", in: "a\U000F0000b"},
		{name: "C.4 non-character FDD0", in: "a\uFDD0b"},
		{name: "C.4 non-character FFFE", in: "a\uFFFEb"},
		{name: "C.4 non-character 1FFFF", in: "a\U0001FFFFb"},
		{name: "C.6 U+FFFC", in: "a\uFFFCb"},
		{name: "C.6 U+FFFD", in: "a\uFFFDb"},
		{name: "C.7 U+2FF0", in: "a\u2FF0b"},
		{name: "C.8 U+0340", in: "a\u0340b"},
		{name: "C.8 U+200E LRM", in: "a\u200Eb"},
		{name: "C.8 U+202E RLO", in: "a\u202Eb"},
		{name: "C.9 U+E0001", in: "a\U000E0001b"},
		{name: "C.9 U+E0041", in: "a\U000E0041b"},
		{name: "RFC 4013 invalid bidi ends digit", in: "\u0627\u0031"},
		{name: "bidi mixed RandAL and L", in: "\u0627a\u0628"},
		{name: "bidi starts with L", in: "a\u0627\u0628"},
		{name: "invalid UTF-8", in: "bad\xffutf8"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := saslprep.Normalize(tc.in); err == nil {
				t.Fatalf("Normalize(%q) = %q, want error", tc.in, got)
			}
		})
	}
}

func TestSASLprepASCIIFastPathZeroAlloc(t *testing.T) {
	const pw = "correct-horse-battery-staple!"
	allocs := testing.AllocsPerRun(100, func() {
		got, err := saslprep.Normalize(pw)
		if err != nil || got != pw {
			t.Fatalf("Normalize(%q) = (%q, %v)", pw, got, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("ASCII fast path allocated %.1f times/op, want 0", allocs)
	}
}

func TestSCRAMNormalizesPasswordsWithSASLprep(t *testing.T) {
	for _, tc := range []struct {
		name           string
		serverPassword string
		clientPassword string
	}{
		{name: "NFC server vs NFD client", serverPassword: "caf\u00E9", clientPassword: "caf\u00E9"},
		{name: "NFD server vs NFC client", serverPassword: "cafe\u0301", clientPassword: "caf\u00E9"},
		{name: "soft hyphen stripped", serverPassword: "I\u00ADX", clientPassword: "IX"},
		{name: "NBSP mapped to space", serverPassword: "user\u00A0name", clientPassword: "user name"},
		{name: "fullwidth ASCII", serverPassword: "\uFF21\uFF22\uFF23", clientPassword: "ABC"},
		{name: "Roman numeral IX", serverPassword: "\u2168", clientPassword: "IX"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := scramServer(t, "alice", tc.serverPassword)
			c := dial(t, srv)
			sc := &scramClient{t: t, c: c, user: "alice", password: tc.clientPassword, gs2: "n"}
			m := sc.authenticate()
			if m.tag != msgAuthentication || int32(binary.BigEndian.Uint32(m.body)) != authOK {
				t.Fatalf("SCRAM with SASLprep (%q vs %q) returned %q: %s",
					tc.serverPassword, tc.clientPassword, string(rune(m.tag)), formatError(m.body))
			}
		})
	}
}

func TestDriverHashSCRAMSHA256UsesSASLprep(t *testing.T) {
	encoded, err := sqldriver.HashSCRAMSHA256("cafe\u0301")
	if err != nil {
		t.Fatalf("HashSCRAMSHA256(NFD): %v", err)
	}
	if !strings.HasPrefix(encoded, "SCRAM-SHA-256$") {
		t.Fatalf("unexpected verifier format: %q", encoded)
	}
	if _, err := sqldriver.HashSCRAMSHA256("\u00AD"); err == nil {
		t.Fatal("HashSCRAMSHA256 accepted password that becomes empty after SASLprep")
	}
	if _, err := sqldriver.HashSCRAMSHA256("\u0627\u0031"); err == nil {
		t.Fatal("HashSCRAMSHA256 accepted invalid bidi password")
	}
}
