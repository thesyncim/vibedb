package query

import (
	"fmt"
	"strconv"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// inLinearMax is the membership size below which eval compares linearly rather
// than binary-searching. A handful of predictable, cache-resident comparisons
// beats a branchy search; the crossover is where the mispredicted binary search
// starts winning on comparison count.
const inLinearMax = 8

// readsColumn reports whether evaluating p reads value column col. It is what
// splits the scan into a filter phase and a late-materialization phase, so it
// must answer for eval and only for eval: containPlan is deliberately not
// walked, because that derived equality tree exists to choose index candidates
// and is never evaluated against an extracted column. Counting it would pull
// columns that do not exist into the filter phase.
// A boolean node reads no column of its own, and its col field is left at the
// zero value rather than at -1 — so the leaf test has to be reached through the
// kind, never through col alone, or every conjunction, disjunction, and
// negation would claim to read value column zero and drag the first projected
// path into the filter phase.
//
// A join leaf (predInBound or predAntiBound) is a leaf like any other: it carries the outer join
// path's real column index, so it reaches the default arm and classifies that
// column into the filter phase, which is where a predicate's column belongs. It
// must not be added to the boolean arm above — a join leaf reads a column, and
// treating it as a node that reads none would leave WHERE evaluating against a
// column the filter phase never extracted.
func (p *compiledPredicate) readsColumn(col int) bool {
	if p == nil {
		return false
	}
	switch p.kind {
	case predAnd, predOr, predNot, predMarkBound:
		for _, kid := range p.kids {
			if kid.readsColumn(col) {
				return true
			}
		}
		return false
	case predCorrelationKnown:
		return false
	case predCmpPath:
		return p.col == col || p.slot == col
	default:
		return p.col == col
	}
}

// The comparison-acceptance mask is the three-bit set of compareScalar signs an
// operator accepts: bit 0 for "less", bit 1 for "equal", bit 2 for "greater".
// Every one of the six operators is one of these sets, which is what lets a
// column scan decide the operator once and then test a whole column with a
// shift instead of re-entering a six-way switch on every row.
const (
	acceptLess uint8 = 1 << iota
	acceptEqual
	acceptGreater
)

func acceptMask(op Op) uint8 {
	switch op {
	case Eq:
		return acceptEqual
	case Ne:
		return acceptLess | acceptGreater
	case Lt:
		return acceptLess
	case Le:
		return acceptLess | acceptEqual
	case Gt:
		return acceptGreater
	case Ge:
		return acceptGreater | acceptEqual
	default:
		return 0
	}
}

// canSelectSpan reports whether p and all of its conjunctive children are
// supported by the hoisted span/selection-vector evaluator without needing
// per-row evalScratch state.
func (p *compiledPredicate) canSelectSpan() bool {
	if p.sem != semanticDefault {
		return false
	}
	switch p.kind {
	case predCmp, predIn, predExists, predIsNull, predIsString:
		return true
	case predAnd:
		for _, kid := range p.kids {
			if !kid.canSelectSpan() {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// selectSpan is eval applied to a range of one column in one pass, appending
// the rows it accepts. Hoisting the predicate kind and the comparison operator out
// of the row loop is the entire point: the generic path re-decides what kind of
// predicate this is and which comparison it wants on every row of the scan, and
// the answer is the same for all of them.
//
// Conjunctive predAnd trees whose leaves are all supported are evaluated in
// vectorized selection-vector fashion: the first leaf populates dst, and each
// subsequent leaf filters the appended suffix of dst in-place, short-circuiting
// as soon as no rows survive.
//
// It declines, returning false, for shapes that require per-row evalScratch
// state or non-conjunctive boolean trees.
func (p *compiledPredicate) selectSpan(dst []int, cols [][]scalar, lo, hi int) ([]int, bool) {
	if p.sem != semanticDefault {
		return dst, false
	}
	switch p.kind {
	case predCmp:
		col, lit, accept := cols[p.col][lo:hi], p.lit, acceptMask(p.op)
		if lit.kind == kindNumber && lit.isInt {
			litVal := lit.ival
			for row, cell := range col {
				if cell.kind == kindNumber && cell.isInt {
					var sign int
					if cell.ival < litVal {
						sign = -1
					} else if cell.ival > litVal {
						sign = 1
					}
					if accept&(1<<uint(sign+1)) != 0 {
						dst = append(dst, lo+row)
					}
				} else if cell.kind != kindNull && accept&(1<<uint(compareScalar(cell, lit)+1)) != 0 {
					dst = append(dst, lo+row)
				}
			}
			return dst, true
		}
		for row, cell := range col {
			// A null or absent cell satisfies no comparison, the same rule
			// evalCmp applies; test it with IsNull or Exists.
			if cell.kind != kindNull && accept&(1<<uint(compareScalar(cell, lit)+1)) != 0 {
				dst = append(dst, lo+row)
			}
		}
		return dst, true
	case predIn:
		col := cols[p.col][lo:hi]
		for row := range col {
			if p.member(col[row]) {
				dst = append(dst, lo+row)
			}
		}
		return dst, true
	case predExists:
		col := cols[p.col][lo:hi]
		for row, cell := range col {
			if present(cell) {
				dst = append(dst, lo+row)
			}
		}
		return dst, true
	case predIsNull:
		col := cols[p.col][lo:hi]
		for row, cell := range col {
			if cell.kind == kindNull {
				dst = append(dst, lo+row)
			}
		}
		return dst, true
	case predIsString:
		col := cols[p.col][lo:hi]
		for row, cell := range col {
			if cell.kind == kindString {
				dst = append(dst, lo+row)
			}
		}
		return dst, true
	case predAnd:
		if !p.canSelectSpan() {
			return dst, false
		}
		if len(p.kids) == 0 {
			for row := lo; row < hi; row++ {
				dst = append(dst, row)
			}
			return dst, true
		}
		base := len(dst)
		dst, ok := p.kids[0].selectSpan(dst, cols, lo, hi)
		if !ok {
			return dst[:base], false
		}
		for _, kid := range p.kids[1:] {
			if len(dst) == base {
				return dst, true
			}
			kept := kid.filterSpan(dst[base:], cols)
			dst = dst[:base+len(kept)]
		}
		return dst, true
	default:
		// predInBound declines with the rest. Hoisting would buy nothing: a
		// join leaf's per-row cost is the membership search or the keyed probe
		// behind it, not the switch that dispatches to it, and a span form
		// would need the evaluator scratch threaded through a signature that
		// exists precisely to avoid carrying one.
		return dst, false
	}
}

// filterSpan filters row indices in sel in-place against p, returning the
// surviving prefix of sel. Callers must ensure p.canSelectSpan() is true.
func (p *compiledPredicate) filterSpan(sel []int, cols [][]scalar) []int {
	switch p.kind {
	case predCmp:
		col, lit, accept := cols[p.col], p.lit, acceptMask(p.op)
		w := 0
		if lit.kind == kindNumber && lit.isInt {
			litVal := lit.ival
			for _, row := range sel {
				cell := col[row]
				if cell.kind == kindNumber && cell.isInt {
					var sign int
					if cell.ival < litVal {
						sign = -1
					} else if cell.ival > litVal {
						sign = 1
					}
					if accept&(1<<uint(sign+1)) != 0 {
						sel[w] = row
						w++
					}
				} else if cell.kind != kindNull && accept&(1<<uint(compareScalar(cell, lit)+1)) != 0 {
					sel[w] = row
					w++
				}
			}
			return sel[:w]
		}
		for _, row := range sel {
			cell := col[row]
			if cell.kind != kindNull && accept&(1<<uint(compareScalar(cell, lit)+1)) != 0 {
				sel[w] = row
				w++
			}
		}
		return sel[:w]
	case predIn:
		col := cols[p.col]
		w := 0
		for _, row := range sel {
			if p.member(col[row]) {
				sel[w] = row
				w++
			}
		}
		return sel[:w]
	case predExists:
		col := cols[p.col]
		w := 0
		for _, row := range sel {
			if present(col[row]) {
				sel[w] = row
				w++
			}
		}
		return sel[:w]
	case predIsNull:
		col := cols[p.col]
		w := 0
		for _, row := range sel {
			if col[row].kind == kindNull {
				sel[w] = row
				w++
			}
		}
		return sel[:w]
	case predIsString:
		col := cols[p.col]
		w := 0
		for _, row := range sel {
			if col[row].kind == kindString {
				sel[w] = row
				w++
			}
		}
		return sel[:w]
	case predAnd:
		for _, kid := range p.kids {
			if len(sel) == 0 {
				return sel
			}
			sel = kid.filterSpan(sel, cols)
		}
		return sel
	default:
		return sel[:0]
	}
}

// eval evaluates the predicate for one row against the extracted columns. s is
// the per-evaluator scratch: the containment indexer's entry storage, and the
// join bindings a predInBound leaf reads plus the probe state it writes.
//
// It is a parameter rather than a Workspace field because the filter phase runs
// on several goroutines over disjoint row ranges, each of which needs its own
// mutable scratch. A join leaf makes that concrete rather than theoretical — a
// lookup-bound one decodes a document and counts a probe per row — so the
// scratch is what keeps the split safe rather than merely tidy.
func (p *compiledPredicate) eval(cols [][]scalar, row int, s *evalScratch) bool {
	switch p.kind {
	case predCmp:
		if p.sem != semanticDefault {
			return evalCmpSemantic(p.sem, cols[p.col][row], p.op, p.lit)
		}
		return evalCmp(cols[p.col][row], p.op, p.lit)
	case predCmpPath:
		if s.err != nil {
			return false
		}
		left, right := cols[p.col][row], cols[p.slot][row]
		value, err := compareSQLPathScalarsSemantic(p.sem, int(p.lit.ival), left, p.op, right)
		if err != nil {
			s.parkError(err)
			return false
		}
		return value == triTrue
	case predCmpPathBound:
		if s.err != nil || p.slot < 0 || p.slot >= len(s.correlations) {
			return false
		}
		left, right := cols[p.col][row], s.correlations[p.slot]
		value, err := compareSQLPathScalarsSemantic(p.sem, int(p.lit.ival), left, p.op, right)
		if err != nil {
			// A left-authored outer operand was normalized to local-left execution.
			// Reorient only the cold diagnostic; the already-normalized operator is
			// exactly what the successful comparison must execute.
			if comparison, ok := err.(*sqlPathComparisonError); ok && p.lit.bval {
				comparison.left, comparison.right = comparison.right, comparison.left
				comparison.operator = p.lit.sval
			}
			s.parkError(err)
			return false
		}
		return value == triTrue
	case predCmpBound:
		if p.slot < 0 || p.slot >= len(s.correlations) {
			return false
		}
		right := s.correlations[p.slot]
		if p.sem != semanticDefault {
			return right.kind != kindNull && evalCmpSemantic(p.sem, cols[p.col][row], p.op, right)
		}
		return right.kind != kindNull && evalCmp(cols[p.col][row], p.op, right)
	case predCorrelationKnown:
		return p.slot >= 0 && p.slot < len(s.correlations) &&
			s.correlations[p.slot].kind != kindNull
	case predIn:
		return p.member(cols[p.col][row])
	case predLike:
		cell := cols[p.col][row]
		return cell.kind == kindString && likeMatch(p.pattern, cell.sval, p.insensitive)
	case predRegex:
		cell := cols[p.col][row]
		return cell.kind == kindString && p.re != nil && p.re.MatchString(cell.sval)
	case predJSONExists:
		cell := cols[p.col][row]
		raw := cell.raw
		if cell.kind == kindString {
			raw = byteview.Bytes(cell.sval)
		}
		if len(raw) == 0 {
			return false
		}
		idx, err := s.containsTape(raw)
		if err != nil {
			return false
		}
		return evalJSONKeyExists(idx.Root(), p.lits, p.insensitive)
	case predArrayQuant:
		cell := cols[p.col][row]
		if cell.kind == kindNull {
			return false
		}
		raw := cell.raw
		if cell.kind == kindString {
			raw = byteview.Bytes(cell.sval)
		}
		if len(raw) == 0 {
			return false
		}
		idx, err := s.containsTape(raw)
		if err != nil {
			return false
		}
		res := evalArrayQuantTri(idx.Root(), p.lit, p.op, p.insensitive)
		if p.slot != 0 {
			return res == triFalse
		}
		return res == triTrue
	case predMatch:
		return s.evalMatch(p, cols, row)
	case predInBound:
		return s.binds[p.slot].matches(cols[p.col][row], &s.probes[p.slot])
	case predSQLInBound:
		return s.binds[p.slot].matchesSQL(
			cols[p.col][row], &s.probes[p.slot], p.slot, joinOrigin(p.lit.ival),
		)
	case predSQLAntiBound:
		matched := s.binds[p.slot].matchesSQL(
			cols[p.col][row], &s.probes[p.slot], p.slot, joinOrigin(p.lit.ival),
		)
		return s.probes[p.slot].err == nil && !matched
	case predAntiBound:
		// This is existential negation, not SQL NOT applied to an UNKNOWN
		// comparison. NULL/missing cannot find an equality partner, so matches
		// returns false and the anti predicate keeps the row.
		return !s.binds[p.slot].matches(cols[p.col][row], &s.probes[p.slot])
	case predMarkBound:
		return s.marks[p.slot].matches(cols, row, s)
	case predMarkRef:
		// Reference nodes are compile-time filter-column metadata and are never
		// installed as independently evaluable predicates.
		return false
	case predContains:
		cell := cols[p.col][row]
		if len(cell.raw) == 0 {
			return false // absent haystack contains nothing
		}
		haystack, err := s.containsTape(cell.raw)
		return err == nil && haystack.Root().Contains(p.needle.Root())
	case predExists:
		return present(cols[p.col][row])
	case predIsNull:
		return cols[p.col][row].kind == kindNull
	case predIsString:
		return cols[p.col][row].kind == kindString
	case predAnd:
		for _, kid := range p.kids {
			if !kid.eval(cols, row, s) {
				return false
			}
		}
		return true
	case predOr:
		for _, kid := range p.kids {
			if kid.eval(cols, row, s) {
				return true
			}
		}
		return false
	default: // predNot
		return !p.kids[0].eval(cols, row, s)
	}
}

func evalJSONKeyExists(root vibejson.Node, keys []scalar, allKeys bool) bool {
	if len(keys) == 0 {
		return allKeys
	}
	switch root.Kind() {
	case document.Object:
		if len(keys) == 1 {
			return jsonObjectHasKey(root, keys[0].sval)
		}
		if allKeys {
			for _, k := range keys {
				if !jsonObjectHasKey(root, k.sval) {
					return false
				}
			}
			return true
		}
		for _, k := range keys {
			if jsonObjectHasKey(root, k.sval) {
				return true
			}
		}
		return false
	case document.Array:
		if allKeys {
			for _, k := range keys {
				if !jsonArrayHasString(root, k.sval) {
					return false
				}
			}
			return true
		}
		for _, k := range keys {
			if jsonArrayHasString(root, k.sval) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func jsonObjectHasKey(obj vibejson.Node, target string) bool {
	it, ok := obj.ObjectIter()
	if !ok {
		return false
	}
	var scratch [64]byte
	for {
		k, _, hasNext := it.Next()
		if !hasNext {
			return false
		}
		decoded, _ := k.AppendText(scratch[:0])
		if string(decoded) == target {
			return true
		}
	}
}

func jsonArrayHasString(arr vibejson.Node, target string) bool {
	it, ok := arr.ArrayIter()
	if !ok {
		return false
	}
	var scratch [64]byte
	for {
		el, hasNext := it.Next()
		if !hasNext {
			return false
		}
		if el.Kind() == document.String {
			decoded, _ := el.AppendText(scratch[:0])
			if string(decoded) == target {
				return true
			}
		}
	}
}

func decodeArrayElemScalar(el vibejson.Node, scratch *[]byte) (scalar, bool) {
	switch el.Kind() {
	case document.Bool:
		bv, _ := el.Bool()
		return scalar{kind: kindBool, bval: bv}, true
	case document.String:
		if raw, clean := el.StringBytes(); clean {
			return scalar{kind: kindString, sval: byteview.String(raw)}, true
		}
		if *scratch == nil {
			*scratch = make([]byte, 0, 64)
		}
		*scratch, _ = el.AppendText((*scratch)[:0])
		return scalar{kind: kindString, sval: byteview.String(*scratch)}, true
	case document.Number:
		raw := el.Raw().Bytes()
		s := scalar{kind: kindNumber, num: raw}
		if iv, err := strconv.ParseInt(byteview.String(raw), 10, 64); err == nil {
			s.isInt = true
			s.ival = iv
		}
		return s, true
	default:
		return scalar{}, false
	}
}

func evalArrayQuant(root vibejson.Node, left scalar, op Op, isAll bool) bool {
	if root.Kind() != document.Array {
		return false
	}
	it, ok := root.ArrayIter()
	if !ok {
		return isAll
	}
	var scratch []byte
	for {
		el, hasNext := it.Next()
		if !hasNext {
			return isAll
		}
		right, ok := decodeArrayElemScalar(el, &scratch)
		if !ok {
			if isAll {
				return false
			}
			continue
		}
		matched := evalCmp(left, op, right)
		if isAll && !matched {
			return false
		}
		if !isAll && matched {
			return true
		}
	}
}

// validateLikePattern checks the only malformed pattern this matcher cannot
// interpret: a trailing escape. The default SQL LIKE escape is backslash; an
// explicit ESCAPE clause is rejected by the SQL parser because this compact
// matcher deliberately has one fixed escape rule.
func validateLikePattern(pattern string) error {
	for i := 0; i < len(pattern); {
		r, n := utf8.DecodeRuneInString(pattern[i:])
		if r == '\\' {
			if i+n == len(pattern) {
				return fmt.Errorf("trailing backslash escape")
			}
			_, next := utf8.DecodeRuneInString(pattern[i+n:])
			i += n + next
			continue
		}
		i += n
	}
	return nil
}

// likeMatch implements the usual greedy LIKE matcher without allocating per
// row. The last '%' is a backtracking point: when the literal after it does
// not fit, the wildcard consumes one more input code point and matching
// resumes at the first literal after the wildcard. Pattern and input are UTF-8
// strings, so '_' and escaped literals operate on Unicode code points rather
// than bytes.
func likeMatch(pattern, text string, insensitive bool) bool {
	pi, ti := 0, 0
	star, starText := -1, -1
	for ti < len(text) {
		kind, r, next, ok := likeToken(pattern, pi)
		switch {
		case ok && kind == '%':
			star, starText = next, ti
			pi = next
			continue
		case ok && (kind == '_' || (kind == 'c' && runeEqual(r, runeAt(text, ti), insensitive))):
			pi = next
			ti += runeSize(text, ti)
			continue
		case star >= 0:
			starText += runeSize(text, starText)
			ti = starText
			pi = star
			continue
		default:
			return false
		}
	}
	for pi < len(pattern) {
		kind, _, next, ok := likeToken(pattern, pi)
		if !ok || kind != '%' {
			return false
		}
		pi = next
	}
	return true
}

// likeToken returns a pattern token. kind is '%' or '_' for wildcards and
// 'c' for a literal code point, including one escaped by backslash.
func likeToken(pattern string, pos int) (kind byte, literal rune, next int, ok bool) {
	if pos >= len(pattern) {
		return 0, 0, pos, false
	}
	r, n := utf8.DecodeRuneInString(pattern[pos:])
	if r == '%' || r == '_' {
		return byte(r), 0, pos + n, true
	}
	if r == '\\' {
		if pos+n >= len(pattern) {
			return 0, 0, pos, false
		}
		literal, m := utf8.DecodeRuneInString(pattern[pos+n:])
		return 'c', literal, pos + n + m, true
	}
	return 'c', r, pos + n, true
}

func runeAt(s string, pos int) rune {
	r, _ := utf8.DecodeRuneInString(s[pos:])
	return r
}

func runeSize(s string, pos int) int {
	_, n := utf8.DecodeRuneInString(s[pos:])
	return n
}

func runeEqual(a, b rune, insensitive bool) bool {
	if a == b || !insensitive {
		return a == b
	}
	for folded := unicode.SimpleFold(a); folded != a; folded = unicode.SimpleFold(folded) {
		if folded == b {
			return true
		}
	}
	return false
}

func foldASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func likeMatchBytes(pattern string, text []byte, insensitive bool) bool {
	pi, ti, star, starText := 0, 0, -1, -1
	for ti < len(text) {
		kind, r, next, ok := likeToken(pattern, pi)
		tr, tsz := utf8.DecodeRune(text[ti:])
		switch {
		case ok && kind == '%':
			star, starText, pi = next, ti, next
		case ok && (kind == '_' || (kind == 'c' && runeEqual(r, tr, insensitive))):
			pi, ti = next, ti+tsz
		case star >= 0:
			_, ssz := utf8.DecodeRune(text[starText:])
			starText += ssz
			ti, pi = starText, star
		default:
			return false
		}
	}
	for pi < len(pattern) {
		kind, _, next, ok := likeToken(pattern, pi)
		if !ok || kind != '%' {
			return false
		}
		pi = next
	}
	return true
}

// member reports whether cell equals one of a membership's sorted, deduplicated
// alternatives. A null or absent cell satisfies none of them, the same rule
// evalCmp applies. Small sets compare linearly because the branch predictor
// handles a short run better than a search; larger ones binary-search.
func (p *compiledPredicate) member(cell scalar) bool {
	if cell.kind == kindNull {
		return false
	}
	if p.sem != semanticDefault {
		for i := range p.lits {
			if compareSemantic(p.sem, p.lits[i], cell) == 0 {
				return true
			}
		}
		return false
	}
	if len(p.lits) <= inLinearMax {
		for i := range p.lits {
			if compareScalar(p.lits[i], cell) == 0 {
				return true
			}
		}
		return false
	}
	lo, hi := 0, len(p.lits)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if compareScalar(p.lits[mid], cell) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(p.lits) && compareScalar(p.lits[lo], cell) == 0
}

// evalCmp evaluates one comparison. A null or absent cell never satisfies a
// value comparison — the SQL-like rule that keeps null out of ordered results
// and out of the filter.
func evalCmp(cell scalar, op Op, lit scalar) bool {
	if cell.kind == kindNull {
		return false
	}
	c := compareScalar(cell, lit)
	switch op {
	case Eq:
		return c == 0
	case Ne:
		return c != 0
	case Lt:
		return c < 0
	case Le:
		return c <= 0
	case Gt:
		return c > 0
	case Ge:
		return c >= 0
	default:
		return false
	}
}

// present reports whether a classified cell came from a path that resolved to
// a value — including an explicit null, whose raw bytes are non-empty — as
// opposed to an absent path, whose classification carries no bytes.
func present(cell scalar) bool {
	return cell.kind != kindNull || len(cell.raw) > 0
}
