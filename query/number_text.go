package query

import "github.com/thesyncim/vibeexpr/sqldecimal"

// AppendPositionalNumber appends the SQL text spelling of a JSON number:
// plain positional digits, as PostgreSQL prints integer and numeric values.
// The engine keeps computed numbers in a canonical exponent form
// (1.2e1, 3e1, 1.25e-3) so serial, parallel and spilled evaluation produce
// byte-identical encodings; that form is an internal encoding, not a client
// spelling. A number without an exponent is appended unchanged. Input that is
// not a well-formed JSON number is appended unchanged too.
func AppendPositionalNumber(dst, raw []byte) []byte {
	return sqldecimal.AppendPositionalNumber(dst, raw)
}

// PositionalNumberLen is the number of bytes AppendPositionalNumber appends
// for raw, computed without writing them.
func PositionalNumberLen(raw []byte) int {
	return sqldecimal.PositionalNumberLen(raw)
}
