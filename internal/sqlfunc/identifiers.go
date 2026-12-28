package sqlfunc

import (
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibejson/x/byteview"
)

// identifierBuffer owns changed names for one parse or normalization pass.
// Appends never overwrite a returned spelling. Names already in lower-case
// ASCII can continue to use their immutable source directly.
type identifierBuffer []byte

func (b *identifierBuffer) lower(s string) string {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 'A' && c <= 'Z' || c >= utf8.RuneSelf {
			start := len(*b)
			*b = append(*b, s[:i]...)
			*b = appendLowerUTF8(*b, byteview.Bytes(s[i:]))
			return byteview.String((*b)[start:len(*b):len(*b)])
		}
	}
	return s
}

func (b *identifierBuffer) qualified(schema, name string) string {
	start := len(*b)
	*b = appendLowerUTF8(*b, byteview.Bytes(schema))
	*b = append(*b, '.')
	*b = appendLowerUTF8(*b, byteview.Bytes(name))
	return byteview.String((*b)[start:len(*b):len(*b)])
}

// matchWord returns the canonical literal so the caller can keep or emit it
// without constructing a new string for a mixed-case token.
func matchWord(s string, words ...string) string {
	for _, word := range words {
		if strings.EqualFold(s, word) {
			return word
		}
	}
	return ""
}
