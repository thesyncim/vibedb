package pgfts

import (
	"strconv"
	"unicode"
	"unicode/utf8"
)

// CompileToTINQLInto compiles a PostgreSQL TSQuery AST directly into VibeDB
// TINQL syntax appended to dst, returning the compiled TINQL slice and a
// boolean exact flag.
//
// Soundness guarantee:
//   - When exact == true, executing tinql against a tin.Index configured with
//     q.Config.TINAnalyzer() produces 100% identical document matches to
//     Match(to_tsvector(q.Config, doc), q) with no post-recheck required.
//   - When exact == false (e.g., for weight filters :A, <N> with N != 1, or
//     negation over inexact sub-expressions), tinql is always a sound superset
//     of the true PostgreSQL result set (zero false negatives), so the caller
//     can use TIN as an index prefilter and post-recheck candidates with Match.
//
// CompileToTINQLInto is read-only on q (goroutine-safe) and executes with
// 0 B/op, 0 allocs/op when cap(dst) suffices.
func CompileToTINQLInto(dst []byte, q *TSQuery) (tinql []byte, exact bool) {
	start := len(dst)
	if q == nil || q.Empty() {
		return dst[start:], true
	}
	var isAll bool
	dst, exact, isAll = emitTINQL(dst, q, q.Root, 0)
	if isAll && len(dst) == start {
		dst = append(dst, '*')
	}
	return dst[start:], exact
}

// tinqlPrec tracks operator precedence when emitting parenthesized TINQL:
// 1 = OR, 2 = AND, 3 = AND NOT, 4 = THEN/proximity, 5 = atomic (term/phrase/group).
const (
	tinPrecRoot   = 0
	tinPrecOr     = 1
	tinPrecAnd    = 2
	tinPrecAndNot = 3
	tinPrecProx   = 4
	tinPrecAtom   = 5
)

// isExactTINQL reports whether node idx compiles to 100% exact TINQL (no
// weight filters, no <N> with N != 1, no unrepresentable negations inside
// phrases, and all terms valid single TINQL tokens). Used to guarantee
// soundness under OpNot (never negating an over-approximation).
func isExactTINQL(q *TSQuery, idx int32) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		if n.WeightMask != 0 {
			return false
		}
		if n.Prefix {
			lex := q.LexemeBytes(idx)
			if q.Config == ConfigPortuguese && hasPortugueseStopwordWithPrefix(lex) {
				return false
			}
			return isCleanTINQLTerm(lex, true)
		}
		return isCleanTINQLTerm(q.RawBytes(idx), false)
	case OpNot:
		return isExactTINQL(q, n.Left)
	case OpAnd, OpOr:
		return isExactTINQL(q, n.Left) && isExactTINQL(q, n.Right)
	case OpPhrase:
		if n.Dist != 1 {
			return false
		}
		if isSimpleAdjPhraseChain(q, idx, false) {
			return true
		}
		return isExactSpanOperand(q, n.Left) && isExactSpanOperand(q, n.Right)
	default:
		return false
	}
}

// isExactSpanOperand reports whether idx produces exact 1-token-or-phrase spans
// safe to feed into TINQL THEN/0 (no OpNot, no OpAnd, no OpAll).
func isExactSpanOperand(q *TSQuery, idx int32) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		if n.WeightMask != 0 {
			return false
		}
		if n.Prefix {
			lex := q.LexemeBytes(idx)
			if q.Config == ConfigPortuguese && hasPortugueseStopwordWithPrefix(lex) {
				return false
			}
			return isCleanTINQLTerm(lex, true)
		}
		return isCleanTINQLTerm(q.RawBytes(idx), false)
	case OpOr:
		return isExactSpanOperand(q, n.Left) && isExactSpanOperand(q, n.Right)
	case OpPhrase:
		if n.Dist != 1 {
			return false
		}
		return isExactSpanOperand(q, n.Left) && isExactSpanOperand(q, n.Right)
	default:
		return false
	}
}

// hasOpNot reports whether subtree idx contains an OpNot node (which compiles
// to document-level * AND NOT and cannot safely be placed inside THEN/N).
func hasOpNot(q *TSQuery, idx int32) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpNot:
		return true
	case OpAnd, OpOr, OpPhrase:
		return hasOpNot(q, n.Left) || hasOpNot(q, n.Right)
	default:
		return false
	}
}

type adjPhraseKind uint8

const (
	adjPhraseNone adjPhraseKind = iota
	adjPhraseExact
	adjPhraseWeighted
)

// simpleAdjPhraseChainKind classifies idx in a single traversal as not a simple
// adjacent phrase chain, an exact unweighted chain, or a weighted superset chain.
func simpleAdjPhraseChainKind(q *TSQuery, idx int32) adjPhraseKind {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		if n.Prefix || !isCleanPhraseWord(q.RawBytes(idx)) {
			return adjPhraseNone
		}
		if n.WeightMask != 0 {
			return adjPhraseWeighted
		}
		return adjPhraseExact
	case OpPhrase:
		if n.Dist != 1 {
			return adjPhraseNone
		}
		lk := simpleAdjPhraseChainKind(q, n.Left)
		if lk == adjPhraseNone {
			return adjPhraseNone
		}
		rk := simpleAdjPhraseChainKind(q, n.Right)
		if rk == adjPhraseNone {
			return adjPhraseNone
		}
		if lk == adjPhraseWeighted || rk == adjPhraseWeighted {
			return adjPhraseWeighted
		}
		return adjPhraseExact
	default:
		return adjPhraseNone
	}
}

// isSimpleAdjPhraseChain reports whether idx is a tree of Dist == 1 OpPhrase
// nodes over plain non-prefix lexemes safe to emit as a quoted TINQL phrase
// "w1 w2 ...". When allowWeights is true, weight-filtered lexemes are allowed
// (producing a sound superset with exact == false).
func isSimpleAdjPhraseChain(q *TSQuery, idx int32, allowWeights bool) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		if n.Prefix {
			return false
		}
		if !allowWeights && n.WeightMask != 0 {
			return false
		}
		raw := q.RawBytes(idx)
		return isCleanPhraseWord(raw)
	case OpPhrase:
		if n.Dist != 1 {
			return false
		}
		return isSimpleAdjPhraseChain(q, n.Left, allowWeights) &&
			isSimpleAdjPhraseChain(q, n.Right, allowWeights)
	default:
		return false
	}
}

// isCleanTINQLTerm reports whether term can be emitted directly as a single
// TINQL word (or prefix*) without conflicting with TINQL keywords, delimiters,
// or multi-token splits.
func isCleanTINQLTerm(term []byte, prefix bool) bool {
	if len(term) == 0 {
		return false
	}
	if term[0] == ':' {
		return false
	}
	for i := 0; i < len(term); {
		c := term[i]
		if c < utf8.RuneSelf {
			if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' {
				i++
				continue
			}
			// Uppercase letters could match TINQL keywords or case-fold;
			// punctuation/wildcards would alter TINQL tokenization.
			return false
		}
		r, size := utf8.DecodeRune(term[i:])
		if r == utf8.RuneError && size <= 1 {
			return false
		}
		l := unicode.ToLower(r)
		if !unicode.IsLetter(l) && !unicode.IsDigit(l) {
			return false
		}
		if !prefix && r != l {
			return false
		}
		i += size
	}
	return true
}

// isCleanPhraseWord reports whether raw is a clean word safe inside TINQL "...".
// Leading '_' is excluded because TINQL interprets '_' inside phrases as a
// wildcard gap token.
func isCleanPhraseWord(raw []byte) bool {
	if !isCleanTINQLTerm(raw, false) {
		return false
	}
	return raw[0] != '_'
}

// emitTINQL appends TINQL for node idx into dst.
// Returns (newDst, exact, isMatchAll).
func emitTINQL(dst []byte, q *TSQuery, idx int32, parentPrec int) ([]byte, bool, bool) {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		return emitTINQLLexeme(dst, q, idx)

	case OpNot:
		// Soundness: we can only negate an EXACT sub-expression. Negating an
		// over-approximation would drop true matches (false negatives).
		if !isExactTINQL(q, n.Left) {
			return append(dst, '*'), false, true
		}
		needParens := parentPrec > tinPrecAndNot
		if needParens {
			dst = append(dst, '(')
		}
		dst = append(dst, "* AND NOT "...)
		var childExact bool
		dst, childExact, _ = emitTINQL(dst, q, n.Left, tinPrecAtom)
		if needParens {
			dst = append(dst, ')')
		}
		return dst, childExact, false

	case OpAnd:
		return emitTINQLAnd(dst, q, n.Left, n.Right, parentPrec)

	case OpOr:
		return emitTINQLOr(dst, q, n.Left, n.Right, parentPrec)

	case OpPhrase:
		return emitTINQLPhrase(dst, q, idx, parentPrec)

	default:
		return append(dst, '*'), false, true
	}
}

func emitTINQLLexeme(dst []byte, q *TSQuery, idx int32) ([]byte, bool, bool) {
	n := q.Nodes[idx]
	exact := n.WeightMask == 0

	if n.Prefix {
		lex := q.LexemeBytes(idx)
		if q.Config == ConfigPortuguese && hasPortugueseStopwordWithPrefix(lex) {
			exact = false
		}
		if !isCleanTINQLTerm(lex, true) {
			// Emit sanitized prefix if possible, else match-all superset.
			mark := len(dst)
			dst = appendSanitizedTINQLWord(dst, lex)
			if len(dst) == mark {
				return append(dst, '*'), false, true
			}
			dst = append(dst, '*')
			return dst, false, false
		}
		dst = append(dst, lex...)
		dst = append(dst, '*')
		return dst, exact, false
	}

	// Emit folded pre-stem token (RawBytes) so tin.Index runs its configured
	// analyzer exactly once (preventing double-stemming of non-idempotent stems
	// such as Portuguese "responsabilidade" -> "respons" -> "respom").
	raw := q.RawBytes(idx)
	if !isCleanTINQLTerm(raw, false) {
		mark := len(dst)
		dst = appendSanitizedTINQLWord(dst, raw)
		if len(dst) == mark {
			return append(dst, '*'), false, true
		}
		return dst, false, false
	}
	dst = append(dst, raw...)
	return dst, exact, false
}

func appendSanitizedTINQLWord(dst, b []byte) []byte {
	for i := 0; i < len(b); {
		c := b[i]
		if c < utf8.RuneSelf {
			if c >= 'A' && c <= 'Z' {
				dst = append(dst, c+('a'-'A'))
			} else if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' {
				dst = append(dst, c)
			}
			i++
			continue
		}
		r, size := utf8.DecodeRune(b[i:])
		i += size
		if isCombiningMark(r) {
			continue
		}
		if f := foldRune(r); f != 0 {
			dst = append(dst, f)
			continue
		}
		l := unicode.ToLower(r)
		if unicode.IsLetter(l) || unicode.IsDigit(l) {
			var enc [utf8.UTFMax]byte
			en := utf8.EncodeRune(enc[:], l)
			dst = append(dst, enc[:en]...)
		}
	}
	return dst
}

func emitTINQLAnd(dst []byte, q *TSQuery, leftIdx, rightIdx int32, parentPrec int) ([]byte, bool, bool) {
	ln := q.Nodes[leftIdx]
	rn := q.Nodes[rightIdx]

	// Idiomatic TINQL A AND NOT B when right child is OpNot.
	if rn.Op == OpNot {
		if !isExactTINQL(q, rn.Left) {
			// Drop inexact negated operand to keep a sound superset.
			var lExact, lAll bool
			dst, lExact, lAll = emitTINQL(dst, q, leftIdx, parentPrec)
			_ = lExact
			return dst, false, lAll
		}
		needParens := parentPrec > tinPrecAndNot
		if needParens {
			dst = append(dst, '(')
		}
		var lExact, rExact bool
		dst, lExact, _ = emitTINQL(dst, q, leftIdx, tinPrecAndNot)
		dst = append(dst, " AND NOT "...)
		dst, rExact, _ = emitTINQL(dst, q, rn.Left, tinPrecAtom)
		if needParens {
			dst = append(dst, ')')
		}
		return dst, lExact && rExact, false
	}

	// Symmetric !A & B -> B AND NOT A when left is OpNot and right is positive.
	if ln.Op == OpNot {
		if !isExactTINQL(q, ln.Left) {
			var rExact, rAll bool
			dst, rExact, rAll = emitTINQL(dst, q, rightIdx, parentPrec)
			_ = rExact
			return dst, false, rAll
		}
		needParens := parentPrec > tinPrecAndNot
		if needParens {
			dst = append(dst, '(')
		}
		var rExact, lExact bool
		dst, rExact, _ = emitTINQL(dst, q, rightIdx, tinPrecAndNot)
		dst = append(dst, " AND NOT "...)
		dst, lExact, _ = emitTINQL(dst, q, ln.Left, tinPrecAtom)
		if needParens {
			dst = append(dst, ')')
		}
		return dst, rExact && lExact, false
	}

	// Check if either operand collapses to match-all (*) due to inexact negation.
	if collapsesToMatchAll(q, leftIdx) {
		var rExact, rAll bool
		dst, rExact, rAll = emitTINQL(dst, q, rightIdx, parentPrec)
		_ = rExact
		return dst, false, rAll
	}
	if collapsesToMatchAll(q, rightIdx) {
		var lExact, lAll bool
		dst, lExact, lAll = emitTINQL(dst, q, leftIdx, parentPrec)
		_ = lExact
		return dst, false, lAll
	}

	needParens := parentPrec > tinPrecAnd
	if needParens {
		dst = append(dst, '(')
	}
	var lExact, rExact bool
	dst, lExact, _ = emitTINQL(dst, q, leftIdx, tinPrecAnd)
	dst = append(dst, " AND "...)
	dst, rExact, _ = emitTINQL(dst, q, rightIdx, tinPrecAnd)
	if needParens {
		dst = append(dst, ')')
	}
	return dst, lExact && rExact, false
}

func emitTINQLOr(dst []byte, q *TSQuery, leftIdx, rightIdx int32, parentPrec int) ([]byte, bool, bool) {
	// If either side collapses to *, A OR * == * (sound superset).
	if collapsesToMatchAll(q, leftIdx) || collapsesToMatchAll(q, rightIdx) {
		return append(dst, '*'), false, true
	}
	needParens := parentPrec > tinPrecOr
	if needParens {
		dst = append(dst, '(')
	}
	var lExact, rExact bool
	dst, lExact, _ = emitTINQL(dst, q, leftIdx, tinPrecOr)
	dst = append(dst, " OR "...)
	dst, rExact, _ = emitTINQL(dst, q, rightIdx, tinPrecOr)
	if needParens {
		dst = append(dst, ')')
	}
	return dst, lExact && rExact, false
}

func emitTINQLPhrase(dst []byte, q *TSQuery, idx int32, parentPrec int) ([]byte, bool, bool) {
	n := q.Nodes[idx]

	// Fast path 1: contiguous <-> chain of plain words -> TINQL "w1 w2 ...".
	// Exact when no lexeme carries a weight filter; sound superset (exact=false)
	// when a weight filter is present.
	if n.Dist == 1 {
		switch simpleAdjPhraseChainKind(q, idx) {
		case adjPhraseExact:
			dst = append(dst, '"')
			dst = emitSimplePhraseWords(dst, q, idx, true)
			dst = append(dst, '"')
			return dst, true, false
		case adjPhraseWeighted:
			dst = append(dst, '"')
			dst = emitSimplePhraseWords(dst, q, idx, true)
			dst = append(dst, '"')
			return dst, false, false
		}
	}

	// If either side contains OpNot (or collapses to *), TINQL forbids * inside
	// THEN/N. Emit the positive side(s) as a sound superset with exact=false.
	leftHasNot := hasOpNot(q, n.Left) || collapsesToMatchAll(q, n.Left)
	rightHasNot := hasOpNot(q, n.Right) || collapsesToMatchAll(q, n.Right)
	if leftHasNot || rightHasNot {
		switch {
		case leftHasNot && rightHasNot:
			return append(dst, '*'), false, true
		case leftHasNot:
			var rAll bool
			dst, _, rAll = emitTINQL(dst, q, n.Right, parentPrec)
			return dst, false, rAll
		default:
			var lAll bool
			dst, _, lAll = emitTINQL(dst, q, n.Left, parentPrec)
			return dst, false, lAll
		}
	}

	// Distance 0 (<0>, co-located positions): emit sound AND superset.
	if n.Dist == 0 {
		needParens := parentPrec > tinPrecAnd
		if needParens {
			dst = append(dst, '(')
		}
		dst, _, _ = emitTINQL(dst, q, n.Left, tinPrecAnd)
		dst = append(dst, " AND "...)
		dst, _, _ = emitTINQL(dst, q, n.Right, tinPrecAnd)
		if needParens {
			dst = append(dst, ')')
		}
		return dst, false, false
	}

	// Distance == 1 (<->) with prefix or OR operands -> THEN/0 (exact if both
	// operands are exact span operands; otherwise tight sound superset).
	// Distance > 1 (<N>) -> THEN/(N-1) (matches 1..N distance: tight sound
	// superset with exact = false for post-recheck!).
	exact := n.Dist == 1 && isExactSpanOperand(q, n.Left) && isExactSpanOperand(q, n.Right)
	needParens := parentPrec > tinPrecProx
	if needParens {
		dst = append(dst, '(')
	}
	dst, _, _ = emitTINQL(dst, q, n.Left, tinPrecAtom)
	dst = append(dst, " THEN/"...)
	dst = strconv.AppendUint(dst, uint64(n.Dist-1), 10)
	dst = append(dst, ' ')
	dst, _, _ = emitTINQL(dst, q, n.Right, tinPrecAtom)
	if needParens {
		dst = append(dst, ')')
	}
	return dst, exact, false
}

func emitSimplePhraseWords(dst []byte, q *TSQuery, idx int32, first bool) []byte {
	n := q.Nodes[idx]
	if n.Op == OpLexeme {
		if !first {
			dst = append(dst, ' ')
		}
		return append(dst, q.RawBytes(idx)...)
	}
	dst = emitSimplePhraseWords(dst, q, n.Left, first)
	return emitSimplePhraseWords(dst, q, n.Right, false)
}

func collapsesToMatchAll(q *TSQuery, idx int32) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpNot:
		return !isExactTINQL(q, n.Left)
	case OpOr:
		return collapsesToMatchAll(q, n.Left) || collapsesToMatchAll(q, n.Right)
	case OpAnd:
		return collapsesToMatchAll(q, n.Left) && collapsesToMatchAll(q, n.Right)
	case OpPhrase:
		return (hasOpNot(q, n.Left) || collapsesToMatchAll(q, n.Left)) &&
			(hasOpNot(q, n.Right) || collapsesToMatchAll(q, n.Right))
	default:
		return false
	}
}
