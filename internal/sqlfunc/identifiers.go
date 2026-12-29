package sqlfunc

import "github.com/thesyncim/vibeexpr/sqltext"

// identifierBuffer owns changed names for one parse or normalization pass.
// Appends never overwrite a returned spelling. Names already in lower-case
// ASCII can continue to use their immutable source directly.
type identifierBuffer sqltext.IdentifierBuffer

func (b *identifierBuffer) lower(s string) string {
	return (*sqltext.IdentifierBuffer)(b).Lower(s)
}

func (b *identifierBuffer) qualified(schema, name string) string {
	return (*sqltext.IdentifierBuffer)(b).Qualified(schema, name)
}

// matchWord returns the canonical literal so the caller can keep or emit it
// without constructing a new string for a mixed-case token.
func matchWord(s string, words ...string) string {
	return sqltext.MatchWord(s, words...)
}
