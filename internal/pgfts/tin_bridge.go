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
	dst, exact, isAll = q.emitTINQL(dst, q.Root, 0)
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
// Phrase operands need a span, so they also exclude document-level NOT and AND.
func (q *TSQuery) isExactTINQL(idx int32, inPhrase bool) bool {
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
		return !inPhrase && q.isExactTINQL(n.Left, false)
	case OpAnd, OpOr:
		if inPhrase && n.Op == OpAnd {
			return false
		}
		return q.isExactTINQL(n.Left, inPhrase) && q.isExactTINQL(n.Right, inPhrase)
	case OpPhrase:
		if n.Dist != 1 {
			return false
		}
		if !inPhrase && q.adjacentPhraseKind(idx, false) == adjPhraseExact {
			return true
		}
		return q.isExactTINQL(n.Left, true) && q.isExactTINQL(n.Right, true)
	default:
		return false
	}
}

// hasOpNot reports whether subtree idx contains an OpNot node (which compiles
// to document-level * AND NOT and cannot safely be placed inside THEN/N).
func (q *TSQuery) hasOpNot(idx int32) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpNot:
		return true
	case OpAnd, OpOr, OpPhrase:
		return q.hasOpNot(n.Left) || q.hasOpNot(n.Right)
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

// adjacentPhraseKind classifies idx in a single traversal as not a simple
// adjacent phrase chain, an exact unweighted chain, or a weighted superset chain.
func (q *TSQuery) adjacentPhraseKind(idx int32, allowWeights bool) adjPhraseKind {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		if n.Prefix || !allowWeights && n.WeightMask != 0 || !isCleanPhraseWord(q.RawBytes(idx)) {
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
		lk := q.adjacentPhraseKind(n.Left, allowWeights)
		if lk == adjPhraseNone {
			return adjPhraseNone
		}
		rk := q.adjacentPhraseKind(n.Right, allowWeights)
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
func (q *TSQuery) emitTINQL(dst []byte, idx int32, parentPrec int) ([]byte, bool, bool) {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		return q.emitTINQLLexeme(dst, idx)

	case OpNot:
		// Soundness: we can only negate an EXACT sub-expression. Negating an
		// over-approximation would drop true matches (false negatives).
		if !q.isExactTINQL(n.Left, false) {
			return append(dst, '*'), false, true
		}
		needParens := parentPrec > tinPrecAndNot
		if needParens {
			dst = append(dst, '(')
		}
		dst = append(dst, "* AND NOT "...)
		var childExact bool
		dst, childExact, _ = q.emitTINQL(dst, n.Left, tinPrecAtom)
		if needParens {
			dst = append(dst, ')')
		}
		return dst, childExact, false

	case OpAnd:
		return q.emitTINQLAnd(dst, n.Left, n.Right, parentPrec)

	case OpOr:
		return q.emitTINQLOr(dst, n.Left, n.Right, parentPrec)

	case OpPhrase:
		return q.emitTINQLPhrase(dst, idx, parentPrec)

	default:
		return append(dst, '*'), false, true
	}
}

func (q *TSQuery) emitTINQLLexeme(dst []byte, idx int32) ([]byte, bool, bool) {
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

func (q *TSQuery) emitTINQLAnd(dst []byte, leftIdx, rightIdx int32, parentPrec int) ([]byte, bool, bool) {
	ln := q.Nodes[leftIdx]
	rn := q.Nodes[rightIdx]

	// Idiomatic TINQL A AND NOT B when right child is OpNot.
	if rn.Op == OpNot {
		if !q.isExactTINQL(rn.Left, false) {
			// Drop inexact negated operand to keep a sound superset.
			var lExact, lAll bool
			dst, lExact, lAll = q.emitTINQL(dst, leftIdx, parentPrec)
			_ = lExact
			return dst, false, lAll
		}
		needParens := parentPrec > tinPrecAndNot
		if needParens {
			dst = append(dst, '(')
		}
		var lExact, rExact bool
		dst, lExact, _ = q.emitTINQL(dst, leftIdx, tinPrecAndNot)
		dst = append(dst, " AND NOT "...)
		dst, rExact, _ = q.emitTINQL(dst, rn.Left, tinPrecAtom)
		if needParens {
			dst = append(dst, ')')
		}
		return dst, lExact && rExact, false
	}

	// Symmetric !A & B -> B AND NOT A when left is OpNot and right is positive.
	if ln.Op == OpNot {
		if !q.isExactTINQL(ln.Left, false) {
			var rExact, rAll bool
			dst, rExact, rAll = q.emitTINQL(dst, rightIdx, parentPrec)
			_ = rExact
			return dst, false, rAll
		}
		needParens := parentPrec > tinPrecAndNot
		if needParens {
			dst = append(dst, '(')
		}
		var rExact, lExact bool
		dst, rExact, _ = q.emitTINQL(dst, rightIdx, tinPrecAndNot)
		dst = append(dst, " AND NOT "...)
		dst, lExact, _ = q.emitTINQL(dst, ln.Left, tinPrecAtom)
		if needParens {
			dst = append(dst, ')')
		}
		return dst, rExact && lExact, false
	}

	// Check if either operand collapses to match-all (*) due to inexact negation.
	if q.collapsesToMatchAll(leftIdx) {
		var rExact, rAll bool
		dst, rExact, rAll = q.emitTINQL(dst, rightIdx, parentPrec)
		_ = rExact
		return dst, false, rAll
	}
	if q.collapsesToMatchAll(rightIdx) {
		var lExact, lAll bool
		dst, lExact, lAll = q.emitTINQL(dst, leftIdx, parentPrec)
		_ = lExact
		return dst, false, lAll
	}

	needParens := parentPrec > tinPrecAnd
	if needParens {
		dst = append(dst, '(')
	}
	var lExact, rExact bool
	dst, lExact, _ = q.emitTINQL(dst, leftIdx, tinPrecAnd)
	dst = append(dst, " AND "...)
	dst, rExact, _ = q.emitTINQL(dst, rightIdx, tinPrecAnd)
	if needParens {
		dst = append(dst, ')')
	}
	return dst, lExact && rExact, false
}

func (q *TSQuery) emitTINQLOr(dst []byte, leftIdx, rightIdx int32, parentPrec int) ([]byte, bool, bool) {
	// If either side collapses to *, A OR * == * (sound superset).
	if q.collapsesToMatchAll(leftIdx) || q.collapsesToMatchAll(rightIdx) {
		return append(dst, '*'), false, true
	}
	needParens := parentPrec > tinPrecOr
	if needParens {
		dst = append(dst, '(')
	}
	var lExact, rExact bool
	dst, lExact, _ = q.emitTINQL(dst, leftIdx, tinPrecOr)
	dst = append(dst, " OR "...)
	dst, rExact, _ = q.emitTINQL(dst, rightIdx, tinPrecOr)
	if needParens {
		dst = append(dst, ')')
	}
	return dst, lExact && rExact, false
}

func (q *TSQuery) emitTINQLPhrase(dst []byte, idx int32, parentPrec int) ([]byte, bool, bool) {
	n := q.Nodes[idx]

	// Fast path 1: contiguous <-> chain of plain words -> TINQL "w1 w2 ...".
	// Exact when no lexeme carries a weight filter; sound superset (exact=false)
	// when a weight filter is present.
	if n.Dist == 1 {
		if kind := q.adjacentPhraseKind(idx, true); kind != adjPhraseNone {
			dst = append(dst, '"')
			dst = q.emitSimplePhraseWords(dst, idx, true)
			dst = append(dst, '"')
			return dst, kind == adjPhraseExact, false
		}
	}

	// If either side contains OpNot (or collapses to *), TINQL forbids * inside
	// THEN/N. Emit the positive side(s) as a sound superset with exact=false.
	leftHasNot := q.hasOpNot(n.Left) || q.collapsesToMatchAll(n.Left)
	rightHasNot := q.hasOpNot(n.Right) || q.collapsesToMatchAll(n.Right)
	if leftHasNot || rightHasNot {
		switch {
		case leftHasNot && rightHasNot:
			return append(dst, '*'), false, true
		case leftHasNot:
			var rAll bool
			dst, _, rAll = q.emitTINQL(dst, n.Right, parentPrec)
			return dst, false, rAll
		default:
			var lAll bool
			dst, _, lAll = q.emitTINQL(dst, n.Left, parentPrec)
			return dst, false, lAll
		}
	}

	// Distance 0 (<0>, co-located positions): emit sound AND superset.
	if n.Dist == 0 {
		needParens := parentPrec > tinPrecAnd
		if needParens {
			dst = append(dst, '(')
		}
		dst, _, _ = q.emitTINQL(dst, n.Left, tinPrecAnd)
		dst = append(dst, " AND "...)
		dst, _, _ = q.emitTINQL(dst, n.Right, tinPrecAnd)
		if needParens {
			dst = append(dst, ')')
		}
		return dst, false, false
	}

	// Distance == 1 (<->) with prefix or OR operands -> THEN/0 (exact if both
	// operands are exact span operands; otherwise tight sound superset).
	// Distance > 1 (<N>) -> THEN/(N-1) (matches 1..N distance: tight sound
	// superset with exact = false for post-recheck!).
	exact := n.Dist == 1 && q.isExactTINQL(n.Left, true) && q.isExactTINQL(n.Right, true)
	needParens := parentPrec > tinPrecProx
	if needParens {
		dst = append(dst, '(')
	}
	dst, _, _ = q.emitTINQL(dst, n.Left, tinPrecAtom)
	dst = append(dst, " THEN/"...)
	dst = strconv.AppendUint(dst, uint64(n.Dist-1), 10)
	dst = append(dst, ' ')
	dst, _, _ = q.emitTINQL(dst, n.Right, tinPrecAtom)
	if needParens {
		dst = append(dst, ')')
	}
	return dst, exact, false
}

func (q *TSQuery) emitSimplePhraseWords(dst []byte, idx int32, first bool) []byte {
	n := q.Nodes[idx]
	if n.Op == OpLexeme {
		if !first {
			dst = append(dst, ' ')
		}
		return append(dst, q.RawBytes(idx)...)
	}
	dst = q.emitSimplePhraseWords(dst, n.Left, first)
	return q.emitSimplePhraseWords(dst, n.Right, false)
}

func (q *TSQuery) collapsesToMatchAll(idx int32) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpNot:
		return !q.isExactTINQL(n.Left, false)
	case OpOr:
		return q.collapsesToMatchAll(n.Left) || q.collapsesToMatchAll(n.Right)
	case OpAnd:
		return q.collapsesToMatchAll(n.Left) && q.collapsesToMatchAll(n.Right)
	case OpPhrase:
		return (q.hasOpNot(n.Left) || q.collapsesToMatchAll(n.Left)) &&
			(q.hasOpNot(n.Right) || q.collapsesToMatchAll(n.Right))
	default:
		return false
	}
}
