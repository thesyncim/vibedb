// Package statstatements implements bounded, lock-sharded SQL statement
// execution statistics (pg_stat_statements), live session activity tracking
// (pg_stat_activity), and exact cluster-wide aggregation across VibeDB
// gateway nodes.
package statstatements

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/cespare/xxhash/v2"
)

// MaxNormalizedQueryBytes bounds the length of retained normalized SQL text
// so oversized ad-hoc statements cannot bloat memory.
const MaxNormalizedQueryBytes = 4096

var placeholderTable = [65]string{
	"", "$1", "$2", "$3", "$4", "$5", "$6", "$7", "$8",
	"$9", "$10", "$11", "$12", "$13", "$14", "$15", "$16",
	"$17", "$18", "$19", "$20", "$21", "$22", "$23", "$24",
	"$25", "$26", "$27", "$28", "$29", "$30", "$31", "$32",
	"$33", "$34", "$35", "$36", "$37", "$38", "$39", "$40",
	"$41", "$42", "$43", "$44", "$45", "$46", "$47", "$48",
	"$49", "$50", "$51", "$52", "$53", "$54", "$55", "$56",
	"$57", "$58", "$59", "$60", "$61", "$62", "$63", "$64",
}

// equalFoldASCII reports whether raw equals upper (which must be uppercase ASCII)
// ignoring ASCII case, with zero allocations.
func equalFoldASCII(raw, upper string) bool {
	if len(raw) != len(upper) {
		return false
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != upper[i] {
			return false
		}
	}
	return true
}

func appendPlaceholder(dst []byte, idx int) []byte {
	if idx > 0 && idx < len(placeholderTable) {
		return append(dst, placeholderTable[idx]...)
	}
	dst = append(dst, '$')
	return strconv.AppendInt(dst, int64(idx), 10)
}

// QueryID computes the deterministic 64-bit xxhash identifier of a normalized SQL string.
func QueryID(normalized string) uint64 {
	if normalized == "" {
		return 0
	}
	return xxhash.Sum64String(normalized)
}

// NormalizeSQL lexically normalizes sql into a canonical query fingerprint and
// computes its deterministic 64-bit xxhash QueryID.
//
// Normalization:
//   - strips -- line comments and nested /* ... */ block comments
//   - collapses redundant whitespace and removes trailing semicolons
//   - replaces string literals ('...', E'...', B'...', X'...', $$...$$),
//     numeric literals (integers, floats, scientific notation, hex 0x...),
//     boolean literals (TRUE/FALSE), and positional parameters ($1, ?) with
//     sequential canonical placeholders ($1, $2, ...)
//   - collapses IN (...) constant/placeholder lists to IN ($N) while leaving
//     subqueries such as IN (SELECT ...) intact
//   - preserves double-quoted identifiers verbatim
func NormalizeSQL(sql string) (string, uint64) {
	if sql == "" {
		return "", 0
	}
	var stack [512]byte
	norm, qid := normalizeSQLInto(stack[:0], sql)
	if qid == 0 {
		return "", 0
	}
	return string(norm), qid
}

// normalizeSQLInto lexically normalizes sql into dst[:0] and returns the
// normalized bytes and deterministic 64-bit xxhash QueryID. Callers supplying
// a sufficiently sized stack or reusable buffer execute zero heap allocations.
func normalizeSQLInto(dst []byte, sql string) ([]byte, uint64) {
	if sql == "" {
		return dst[:0], 0
	}

	b := dst[:0]
	want := min(len(sql), MaxNormalizedQueryBytes)
	if cap(b) < want {
		b = make([]byte, 0, want)
	}

	paramIdx := 0

	n := len(sql)
	i := 0
	prevKind := tokNone
	prevWord := ""
	needSpace := false

	emitToken := func(text string, kind tokenKind, word string) {
		if len(b) > 0 && needSpace {
			b = append(b, ' ')
		}
		b = append(b, text...)
		prevKind = kind
		prevWord = word
		needSpace = true
	}
	emitPlaceholder := func() {
		if len(b) > 0 && needSpace {
			b = append(b, ' ')
		}
		paramIdx++
		b = appendPlaceholder(b, paramIdx)
		prevKind = tokLiteral
		prevWord = ""
		needSpace = true
	}

	for i < n {
		c := sql[i]

		// 1. Whitespace.
		if isASCIIWhitespace(c) {
			i++
			continue
		}

		// 2. Line comment: -- ... \n
		if c == '-' && i+1 < n && sql[i+1] == '-' {
			i += 2
			for i < n && sql[i] != '\n' {
				i++
			}
			continue
		}

		// 3. Block comment: /* ... */ (supports PostgreSQL nesting).
		if c == '/' && i+1 < n && sql[i+1] == '*' {
			i = skipBlockComment(sql, i)
			continue
		}

		// 4. Double-quoted identifier: "foo""bar"
		if c == '"' {
			end := scanDoubleQuoted(sql, i)
			if prevKind == tokDot || prevKind == tokLParen {
				needSpace = false
			}
			emitToken(sql[i:end], tokIdent, "")
			i = end
			continue
		}

		// 5. Prefixed string literals: E'...', B'...', X'...', N'...', U&'...'
		if end, ok := scanPrefixedString(sql, i); ok {
			if prevKind == tokLParen {
				needSpace = false
			}
			emitPlaceholder()
			i = end
			continue
		}

		// 6. Standard single-quoted string literal: 'foo''bar'
		if c == '\'' {
			end := scanSingleQuoted(sql, i, false)
			if prevKind == tokLParen {
				needSpace = false
			}
			emitPlaceholder()
			i = end
			continue
		}

		// 7. Dollar-quoted string ($$...$$, $tag$...$tag$) or positional param ($1).
		if c == '$' {
			if end, ok := scanDollarQuoted(sql, i); ok {
				if prevKind == tokLParen {
					needSpace = false
				}
				emitPlaceholder()
				i = end
				continue
			}
			if end, ok := scanPositionalParam(sql, i); ok {
				if prevKind == tokLParen {
					needSpace = false
				}
				emitPlaceholder()
				i = end
				continue
			}
		}

		// 8. Question-mark placeholder.
		if c == '?' {
			if prevKind == tokLParen {
				needSpace = false
			}
			emitPlaceholder()
			i++
			continue
		}

		// 9. Signed numeric literal in value position (e.g. = -42, (-1), , +3.5).
		if (c == '-' || c == '+') && canStartSignedNumber(prevKind, prevWord) && i+1 < n && (isASCIIDigit(sql[i+1]) || (sql[i+1] == '.' && i+2 < n && isASCIIDigit(sql[i+2]))) {
			end := scanNumber(sql, i+1)
			if prevKind == tokLParen {
				needSpace = false
			}
			emitPlaceholder()
			i = end
			continue
		}

		// 10. Unsigned numeric or hex literal: 0x1a, 123, 3.14, .5, 1e-5
		if isASCIIDigit(c) || (c == '.' && i+1 < n && isASCIIDigit(sql[i+1]) && prevKind != tokIdent && prevKind != tokRParen) {
			end := scanNumber(sql, i)
			if prevKind == tokLParen {
				needSpace = false
			}
			emitPlaceholder()
			i = end
			continue
		}

		// 11. Unquoted identifier or keyword (including TRUE/FALSE booleans).
		if isIdentStart(c) {
			end := i + 1
			for end < n && isIdentCont(sql[end]) {
				end++
			}
			raw := sql[i:end]
			if prevKind != tokDot && (equalFoldASCII(raw, "TRUE") || equalFoldASCII(raw, "FALSE")) {
				if prevKind == tokLParen {
					needSpace = false
				}
				emitPlaceholder()
			} else {
				if prevKind == tokDot || prevKind == tokLParen {
					needSpace = false
				}
				emitToken(raw, tokIdent, raw)
			}
			i = end
			continue
		}

		// 12. Punctuation and operators.
		switch c {
		case '(':
			// Check for IN (<constant list>) collapsing!
			if prevKind == tokIdent && equalFoldASCII(prevWord, "IN") {
				if closeIdx, ok := matchConstantList(sql, i); ok {
					b = append(b, ' ', '(')
					paramIdx++
					b = appendPlaceholder(b, paramIdx)
					b = append(b, ')')
					prevKind = tokRParen
					prevWord = ""
					needSpace = true
					i = closeIdx + 1
					continue
				}
			}
			if prevKind == tokLParen {
				needSpace = false
			}
			emitToken("(", tokLParen, "")
			needSpace = false
			i++
		case ')':
			b = append(b, ')')
			prevKind = tokRParen
			prevWord = ""
			needSpace = true
			i++
		case ',':
			b = append(b, ',')
			prevKind = tokComma
			prevWord = ""
			needSpace = true
			i++
		case '.':
			b = append(b, '.')
			prevKind = tokDot
			prevWord = ""
			needSpace = false
			i++
		case ';':
			// Strip trailing semicolons; keep internal semicolons for multi-statement batches.
			next := skipWSAndComments(sql, i+1)
			if next >= n {
				i = n
				continue
			}
			b = append(b, ';')
			prevKind = tokSemi
			prevWord = ""
			needSpace = true
			i++
		default:
			// Multi-char operators: ::, !=, <>, <=, >=, ||, ->, ->>, #>, #>>, @>, <@, &&
			end := i + 1
			if end < n && isTwoCharOp(c, sql[end]) {
				end++
				if end < n && ((c == '-' && sql[i+1] == '>' && sql[end] == '>') || (c == '#' && sql[i+1] == '>' && sql[end] == '>')) {
					end++
				}
			}
			op := sql[i:end]
			if op == "::" {
				b = append(b, ':', ':')
				prevKind = tokDot // attach right type identifier directly
				prevWord = ""
				needSpace = false
			} else {
				if prevKind == tokLParen {
					needSpace = false
				}
				emitToken(op, tokOp, op)
			}
			i = end
		}
	}

	// Trim ASCII whitespace in-place.
	start := 0
	for start < len(b) && isASCIIWhitespace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isASCIIWhitespace(b[end-1]) {
		end--
	}
	norm := b[start:end]
	if len(norm) == 0 {
		return dst[:0], 0
	}
	if len(norm) > MaxNormalizedQueryBytes {
		cut := MaxNormalizedQueryBytes - 3
		for cut > 0 && !utf8.RuneStart(norm[cut]) {
			cut--
		}
		norm = append(norm[:cut], '.', '.', '.')
	}
	return norm, xxhash.Sum64(norm)
}

type tokenKind uint8

const (
	tokNone tokenKind = iota
	tokIdent
	tokLiteral
	tokLParen
	tokRParen
	tokComma
	tokDot
	tokOp
	tokSemi
)

func canStartSignedNumber(prevKind tokenKind, prevWord string) bool {
	switch prevKind {
	case tokNone, tokLParen, tokComma, tokOp, tokSemi:
		return true
	case tokIdent:
		switch len(prevWord) {
		case 2:
			return equalFoldASCII(prevWord, "OR") || equalFoldASCII(prevWord, "IN") ||
				equalFoldASCII(prevWord, "IS") || equalFoldASCII(prevWord, "ON") ||
				equalFoldASCII(prevWord, "BY") || equalFoldASCII(prevWord, "AS")
		case 3:
			return equalFoldASCII(prevWord, "AND") || equalFoldASCII(prevWord, "NOT") ||
				equalFoldASCII(prevWord, "SET") || equalFoldASCII(prevWord, "ANY") ||
				equalFoldASCII(prevWord, "ALL")
		case 4:
			return equalFoldASCII(prevWord, "WHEN") || equalFoldASCII(prevWord, "THEN") ||
				equalFoldASCII(prevWord, "ELSE") || equalFoldASCII(prevWord, "CASE") ||
				equalFoldASCII(prevWord, "LIKE") || equalFoldASCII(prevWord, "FROM") ||
				equalFoldASCII(prevWord, "INTO") || equalFoldASCII(prevWord, "SOME")
		case 5:
			return equalFoldASCII(prevWord, "WHERE") || equalFoldASCII(prevWord, "LIMIT") ||
				equalFoldASCII(prevWord, "ILIKE")
		case 6:
			return equalFoldASCII(prevWord, "SELECT") || equalFoldASCII(prevWord, "VALUES") ||
				equalFoldASCII(prevWord, "OFFSET") || equalFoldASCII(prevWord, "HAVING")
		case 7:
			return equalFoldASCII(prevWord, "DEFAULT") || equalFoldASCII(prevWord, "BETWEEN")
		case 8:
			return equalFoldASCII(prevWord, "DISTINCT")
		case 9:
			return equalFoldASCII(prevWord, "RETURNING")
		}
	}
	return false
}

// matchConstantList checks whether sql[openParen:] is a parenthesized
// comma-separated non-empty list of literal constants / placeholders
// (e.g. "(1, 2, 3)", "('a', 'b')", "($1, $2, $3)", "(-1, true, NULL)").
// Returns the index of the matching ')' and true if so.
func matchConstantList(sql string, openParen int) (int, bool) {
	n := len(sql)
	if openParen >= n || sql[openParen] != '(' {
		return 0, false
	}
	i := openParen + 1
	items := 0
	for {
		i = skipWSAndComments(sql, i)
		if i >= n {
			return 0, false
		}
		if sql[i] == ')' {
			if items == 0 {
				return 0, false
			}
			return i, true
		}
		if items > 0 {
			if sql[i] != ',' {
				return 0, false
			}
			i = skipWSAndComments(sql, i+1)
			if i >= n {
				return 0, false
			}
		}

		// Scan one constant/placeholder element.
		next, ok := scanListConstant(sql, i)
		if !ok {
			return 0, false
		}
		items++
		i = next
	}
}

func scanListConstant(sql string, i int) (int, bool) {
	n := len(sql)
	if i >= n {
		return 0, false
	}
	c := sql[i]
	if end, ok := scanPrefixedString(sql, i); ok {
		return end, true
	}
	if c == '\'' {
		return scanSingleQuoted(sql, i, false), true
	}
	if c == '$' {
		if end, ok := scanDollarQuoted(sql, i); ok {
			return end, true
		}
		if end, ok := scanPositionalParam(sql, i); ok {
			return end, true
		}
		return 0, false
	}
	if c == '?' {
		return i + 1, true
	}
	if c == '-' || c == '+' {
		if i+1 < n && (isASCIIDigit(sql[i+1]) || (sql[i+1] == '.' && i+2 < n && isASCIIDigit(sql[i+2]))) {
			return scanNumber(sql, i+1), true
		}
		return 0, false
	}
	if isASCIIDigit(c) || (c == '.' && i+1 < n && isASCIIDigit(sql[i+1])) {
		return scanNumber(sql, i), true
	}
	if isIdentStart(c) {
		end := i + 1
		for end < n && isIdentCont(sql[end]) {
			end++
		}
		word := sql[i:end]
		if equalFoldASCII(word, "TRUE") || equalFoldASCII(word, "FALSE") || equalFoldASCII(word, "NULL") {
			return end, true
		}
		return 0, false
	}
	return 0, false
}

func skipWSAndComments(sql string, i int) int {
	n := len(sql)
	for i < n {
		if isASCIIWhitespace(sql[i]) {
			i++
			continue
		}
		if sql[i] == '-' && i+1 < n && sql[i+1] == '-' {
			i += 2
			for i < n && sql[i] != '\n' {
				i++
			}
			continue
		}
		if sql[i] == '/' && i+1 < n && sql[i+1] == '*' {
			i = skipBlockComment(sql, i)
			continue
		}
		break
	}
	return i
}

func skipBlockComment(sql string, i int) int {
	n := len(sql)
	i += 2
	depth := 1
	for i < n && depth > 0 {
		if sql[i] == '/' && i+1 < n && sql[i+1] == '*' {
			depth++
			i += 2
			continue
		}
		if sql[i] == '*' && i+1 < n && sql[i+1] == '/' {
			depth--
			i += 2
			continue
		}
		i++
	}
	return i
}

func scanDoubleQuoted(sql string, i int) int {
	n := len(sql)
	i++ // skip opening "
	for i < n {
		if sql[i] == '"' {
			i++
			if i < n && sql[i] == '"' {
				i++
				continue
			}
			return i
		}
		i++
	}
	return n
}

func scanPrefixedString(sql string, i int) (int, bool) {
	n := len(sql)
	if i+1 >= n {
		return 0, false
	}
	c := sql[i]
	if (c == 'e' || c == 'E') && sql[i+1] == '\'' {
		return scanSingleQuoted(sql, i+1, true), true
	}
	if (c == 'b' || c == 'B' || c == 'x' || c == 'X' || c == 'n' || c == 'N') && sql[i+1] == '\'' {
		return scanSingleQuoted(sql, i+1, false), true
	}
	if (c == 'u' || c == 'U') && i+2 < n && sql[i+1] == '&' && sql[i+2] == '\'' {
		return scanSingleQuoted(sql, i+2, false), true
	}
	return 0, false
}

func scanSingleQuoted(sql string, i int, backslashEscape bool) int {
	n := len(sql)
	i++ // skip opening '
	for i < n {
		c := sql[i]
		if backslashEscape && c == '\\' {
			i += 2
			continue
		}
		if c == '\'' {
			i++
			if i < n && sql[i] == '\'' {
				i++
				continue
			}
			return i
		}
		i++
	}
	return n
}

func scanDollarQuoted(sql string, i int) (int, bool) {
	n := len(sql)
	if i >= n || sql[i] != '$' {
		return 0, false
	}
	j := i + 1
	if j < n && isASCIIDigit(sql[j]) {
		// Positional param ($1), not dollar-quoted string.
		return 0, false
	}
	for j < n && sql[j] != '$' {
		if !isIdentCont(sql[j]) {
			return 0, false
		}
		j++
	}
	if j >= n || sql[j] != '$' {
		return 0, false
	}
	tag := sql[i : j+1]
	rest := sql[j+1:]
	if idx := strings.Index(rest, tag); idx >= 0 {
		return j + 1 + idx + len(tag), true
	}
	return n, true
}

func scanPositionalParam(sql string, i int) (int, bool) {
	n := len(sql)
	if i+1 >= n || sql[i] != '$' || !isASCIIDigit(sql[i+1]) {
		return 0, false
	}
	j := i + 1
	for j < n && isASCIIDigit(sql[j]) {
		j++
	}
	return j, true
}

func scanNumber(sql string, i int) int {
	n := len(sql)
	// Hex literal: 0x... / 0X...
	if sql[i] == '0' && i+2 < n && (sql[i+1] == 'x' || sql[i+1] == 'X') && isHexDigit(sql[i+2]) {
		j := i + 2
		for j < n && (isHexDigit(sql[j]) || sql[j] == '_') {
			j++
		}
		return j
	}
	j := i
	hasDot := false
	for j < n {
		if isASCIIDigit(sql[j]) || sql[j] == '_' {
			j++
			continue
		}
		if sql[j] == '.' && !hasDot {
			hasDot = true
			j++
			continue
		}
		break
	}
	// Scientific notation exponent: e[+-]?digits
	if j < n && (sql[j] == 'e' || sql[j] == 'E') {
		k := j + 1
		if k < n && (sql[k] == '+' || sql[k] == '-') {
			k++
		}
		if k < n && isASCIIDigit(sql[k]) {
			for k < n && (isASCIIDigit(sql[k]) || sql[k] == '_') {
				k++
			}
			j = k
		}
	}
	return j
}

func isASCIIWhitespace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\f' || b == '\v'
}

func isASCIIDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

func isHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func isIdentStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_' || b >= 0x80
}

func isIdentCont(b byte) bool {
	return isIdentStart(b) || isASCIIDigit(b) || b == '$'
}

func isTwoCharOp(a, b byte) bool {
	switch a {
	case ':':
		return b == ':' || b == '='
	case '!':
		return b == '=' || b == '~'
	case '<':
		return b == '=' || b == '>' || b == '@' || b == '<'
	case '>':
		return b == '=' || b == '>'
	case '|':
		return b == '|'
	case '&':
		return b == '&'
	case '-':
		return b == '>'
	case '#':
		return b == '>'
	case '@':
		return b == '>'
	case '~':
		return b == '*'
	}
	return false
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes]
}
