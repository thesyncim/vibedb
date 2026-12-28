package driver

import (
	"strings"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibejson/x/byteview"
)

func eqFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	if a == b {
		return true
	}
	for i := range len(a) {
		ca, cb := a[i], b[i]
		if ca == cb {
			continue
		}
		la := ca | 0x20
		if la != cb|0x20 || la-'a' > 'z'-'a' {
			return false
		}
	}
	return true
}

func hasPrefixFoldASCII(s, prefix string) bool {
	if len(s) < len(prefix) {
		return false
	}
	return eqFoldASCII(s[:len(prefix)], prefix)
}

func lowerASCIIByte(c byte) byte {
	if c-'A' <= 'Z'-'A' {
		return c + ('a' - 'A')
	}
	return c
}

func indexFoldASCII(s, needle string) int {
	if needle == "" {
		return 0
	}
	first := lowerASCIIByte(needle[0])
	for i := 0; i <= len(s)-len(needle); i++ {
		if lowerASCIIByte(s[i]) == first && eqFoldASCII(s[i:i+len(needle)], needle) {
			return i
		}
	}
	return -1
}

func containsFoldASCII(s, needle string) bool { return indexFoldASCII(s, needle) >= 0 }

// foldBuffer lends a normalized SQL token for a lookup or comparison.
// The view expires on the next use. Persistent identifiers use owned strings.
type foldBuffer [256]byte

// Parsers can capture input in errors or temporary field lists. Reuse a
// fixed-size buffer at these sites and discard parser errors before Put.
var parserFoldBuffers = memlife.NewPool[foldBuffer](nil, nil)

func (b *foldBuffer) lower(s string) string { return b.fold(s, 'A') }
func (b *foldBuffer) upper(s string) string { return b.fold(s, 'a') }

func (b *foldBuffer) fold(s string, from byte) string {
	// Copy only when the token is not already in the requested case.
	changed := false
	for i := range len(s) {
		c := s[i]
		if c >= 0x80 || len(s) > len(b) {
			if from == 'A' {
				return strings.ToLower(s)
			}
			return strings.ToUpper(s)
		}
		if c-from < 26 {
			if !changed {
				copy(b[:], s[:i])
				changed = true
			}
			c ^= 0x20
		}
		if changed {
			b[i] = c
		}
	}
	if !changed {
		return s
	}
	return byteview.String(b[:len(s):len(s)])
}

func foldASCIIOwned(s string, from byte) string {
	for i := range len(s) {
		c := s[i]
		if c >= 0x80 {
			if from == 'A' {
				return strings.ToLower(s)
			}
			return strings.ToUpper(s)
		}
		if c-from < 26 {
			out := make([]byte, len(s))
			copy(out, s[:i])
			for j := i; j < len(s); j++ {
				ch := s[j]
				if ch >= 0x80 {
					if from == 'A' {
						return strings.ToLower(s)
					}
					return strings.ToUpper(s)
				}
				if ch-from < 26 {
					ch ^= 0x20
				}
				out[j] = ch
			}
			return string(out)
		}
	}
	return s
}

func lowerASCIIOwned(s string) string { return foldASCIIOwned(s, 'A') }
func upperASCIIOwned(s string) string { return foldASCIIOwned(s, 'a') }
