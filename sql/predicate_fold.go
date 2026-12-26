package sql

import (
	"encoding/binary"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/pginput"
)

// compareWithScalarRight builds the comparison of a stored path or aggregate
// with a computed right operand. A right side that folds to a typed constant
// ('x'::text, ('5'::bigint)::numeric is not one, 'true'::bool is) keeps the
// native path/literal lane so index planning still sees a plain comparison.
func (p *Parser) compareWithScalarRight(
	op CmpOp, agg AggKind, path *PathExpr, right *ScalarExpr, operatorPos, pos int,
) *Expr {
	e := p.exprs.one()
	if value, ok := directTypedConstantOperand(right); ok {
		*e = Expr{Kind: ExprCompare, Op: op, Agg: agg, Column: -1, Path: path, Value: value, Pos: pos}
		return e
	}
	// 'x'::text is the string itself: a text-domain cast applied directly to
	// a string literal converts nothing; for ordered/equality comparison
	// operators (OpEq..OpGe), timestamp casts canonicalize their literal so
	// index-pushable ExprCompare matches canonical stored values.
	if right.Kind == ScalarCast && right.Cast == ScalarCastText && right.Left != nil &&
		right.Left.Kind == ScalarLiteral && right.Left.Value.Kind == OperandString {
		val := right.Left.Value
		val.Type = castLiteralType(right)
		if op >= OpEq && op <= OpGe {
			switch right.CastHint {
			case ScalarCastHintTimestamptz:
				if canon, ok := CanonicalizeTimestamptzUTC(val.Text); ok {
					val.Text = canon
				}
			case ScalarCastHintTimestamp:
				if canon, ok := CanonicalizeTimestampNoTZ(val.Text); ok {
					val.Text = canon
				}
			}
		}
		*e = Expr{Kind: ExprCompare, Op: op, Agg: agg, Column: -1, Path: path, Value: val, Pos: pos}
		return e
	}
	*e = Expr{
		Kind: ExprScalarCompare, Op: op, Column: -1,
		ScalarLeft:  p.scalarFromColumn(ResultColumn{Agg: agg, Path: path, Pos: pos}),
		ScalarRight: right,
		Value:       Operand{Pos: operatorPos},
		Pos:         pos,
	}
	return e
}

// lowerConstantPathComparison keeps typed constants and reversed numeric
// comparisons on the same path/literal plan as their forward forms. This
// lets the join planner filter a table before building intermediate rows.
func lowerConstantPathComparison(node *Expr) bool {
	if node == nil || node.Kind != ExprScalarCompare {
		return false
	}
	if path, ok := scalarPathExpression(node.ScalarLeft); ok {
		if value, typed := directTypedConstantOperand(node.ScalarRight); typed {
			*node = Expr{
				Kind: ExprCompare, Op: node.Op, Column: -1,
				Path: path, Value: value, Pos: node.Pos,
			}
			return true
		}
		return false
	}
	path, ok := scalarPathExpression(node.ScalarRight)
	if !ok {
		return false
	}
	value, typed := directTypedConstantOperand(node.ScalarLeft)
	if !typed && (node.ScalarLeft == nil || node.ScalarLeft.Kind != ScalarLiteral || value.Kind != OperandNumber) {
		return false
	}
	*node = Expr{
		Kind: ExprCompare, Op: reverseComparisonOp(node.Op), Column: -1,
		Path: path, Value: value, Pos: node.Pos,
	}
	return true
}

func scalarPathExpression(expr *ScalarExpr) (*PathExpr, bool) {
	if expr == nil || expr.Kind != ScalarPath || expr.Path == nil {
		return nil, false
	}
	return expr.Path, true
}

func directTypedConstantOperand(expr *ScalarExpr) (Operand, bool) {
	value, typed, ok := foldTypedConstantOperand(expr)
	return value, typed && ok
}

// castLiteralType is the type a cast in the text domain gives a string
// constant: text for a string type. Any other type is stored as text too, and
// its constant takes the type of the column it is compared with.
func castLiteralType(cast *ScalarExpr) SQLType {
	if cast.CastHint == ScalarCastHintNone {
		return SQLTypeText
	}
	return SQLTypeUnknown
}

// foldTypedConstantOperand recognizes typed integers and source-independent BOOL/TEXT cast
// chains. Successful allocation-free conversions can retain the native
// path/literal predicate lane. Bad input on a valid outer cast deliberately
// returns ok=false so execution remains lazy, including in dead CASE arms.
func foldTypedConstantOperand(expr *ScalarExpr) (Operand, bool, bool) {
	if expr == nil {
		return Operand{}, false, false
	}
	if expr.Kind == ScalarLiteral {
		if expr.Value.Kind == OperandParam {
			return Operand{}, false, false
		}
		return expr.Value, false, true
	}
	if expr.Kind == ScalarCast && expr.TypedConstant && expr.Cast == ScalarCastNumeric && expr.Left != nil && expr.Left.Kind == ScalarLiteral && expr.Left.Value.Kind == OperandNumber {
		return expr.Left.Value, true, true
	}
	if expr.Kind != ScalarCast ||
		(expr.Cast != ScalarCastText && expr.Cast != ScalarCastBoolean) {
		return Operand{}, false, false
	}
	value, typed, ok := foldTypedConstantOperand(expr.Left)
	if !ok {
		return Operand{}, typed, false
	}
	typed = typed || expr.TypedConstant
	if !typed {
		return value, false, true
	}
	if expr.Cast == ScalarCastText {
		switch value.Kind {
		case OperandString:
			value.Type = castLiteralType(expr)
			return value, true, true
		case OperandBool:
			text := "false"
			if value.Bool {
				text = "true"
			}
			return Operand{Kind: OperandString, Text: text, Type: castLiteralType(expr), Pos: expr.Pos}, true, true
		case OperandNumber:
			return Operand{Kind: OperandString, Text: value.Text, Type: castLiteralType(expr), Pos: expr.Pos}, true, true
		default:
			return Operand{}, true, false
		}
	}
	switch value.Kind {
	case OperandBool:
		return value, true, true
	case OperandString:
		boolean, valid := pginput.Boolean(value.Text)
		if !valid {
			return Operand{}, true, false
		}
		return Operand{Kind: OperandBool, Bool: boolean, Pos: expr.Pos}, true, true
	default:
		return Operand{}, true, false
	}
}

func reverseComparisonOp(op CmpOp) CmpOp {
	switch op {
	case OpLt:
		return OpGt
	case OpLe:
		return OpGe
	case OpGt:
		return OpLt
	case OpGe:
		return OpLe
	default:
		return op
	}
}

func rewriteLikeEscapeToBackslash(pattern, esc string) string {
	var escRune rune
	hasEsc := len(esc) != 0
	if hasEsc {
		escRune, _ = utf8.DecodeRuneInString(esc)
	}
	asciiEsc := hasEsc && escRune < utf8.RuneSelf
	if !hasEsc && strings.IndexByte(pattern, '\\') < 0 {
		return pattern
	}
	if asciiEsc && strings.IndexByte(pattern, byte(escRune)) < 0 && strings.IndexByte(pattern, '\\') < 0 {
		return pattern
	}
	var buf [128]byte
	var out []byte
	if len(pattern) <= len(buf)/2 {
		out = buf[:0]
	} else {
		out = make([]byte, 0, len(pattern)+8)
	}
	start := 0
	changed := false
	if !hasEsc || asciiEsc {
		escByte := byte(escRune)
		for i := 0; i < len(pattern); i++ {
			b := pattern[i]
			if hasEsc && b == escByte && i+1 < len(pattern) {
				_, sz := utf8.DecodeRuneInString(pattern[i+1:])
				out = append(out, pattern[start:i]...)
				out = append(out, '\\')
				out = append(out, pattern[i+1:i+1+sz]...)
				i += sz
				start = i + 1
				changed = true
				continue
			}
			if b == '\\' {
				out = append(out, pattern[start:i]...)
				out = append(out, '\\', '\\')
				start = i + 1
				changed = true
			}
		}
	} else {
		for i := 0; i < len(pattern); {
			r, sz := utf8.DecodeRuneInString(pattern[i:])
			if r == escRune && i+sz < len(pattern) {
				nextIdx := i + sz
				_, nextSz := utf8.DecodeRuneInString(pattern[nextIdx:])
				out = append(out, pattern[start:i]...)
				out = append(out, '\\')
				out = append(out, pattern[nextIdx:nextIdx+nextSz]...)
				i = nextIdx + nextSz
				start = i
				changed = true
				continue
			}
			if r == '\\' {
				out = append(out, pattern[start:i]...)
				out = append(out, '\\', '\\')
				i += sz
				start = i
				changed = true
				continue
			}
			i += sz
		}
	}
	if !changed {
		return pattern
	}
	out = append(out, pattern[start:]...)
	return string(out)
}

// parseOperand parses a comparison right-hand side: a literal or a placeholder.
//
// NULL is rejected rather than accepted as a literal, and the reason is the
// deepest semantic difference between this dialect and SQL. In SQL `x = NULL`
// is UNKNOWN, never true, so writing it is always a mistake; in the engine a
// null cell satisfies no comparison at all, so the same expression is always
// false. Both readings make the expression useless, and both make IS NULL the
// thing the author meant, so refusing it costs nothing and removes the one
// spelling whose meaning would depend on which of the two semantics a reader
// had in mind.
func (p *Parser) parseOperand() (Operand, error) {
	pos := p.tok.pos
	if target, supported, known := scalarTypedStringHead(p.tok); known {
		head := p.tok
		p.advance()
		p.consumeTypedHeadTimestampQualifier(&head)
		if p.tok.kind != tokString && head.kind == tokIdent &&
			equalFoldASCII(head.text, "pg_catalog") && p.tok.kind == tokDot {
			path, err := p.continuePath(head, false)
			if err != nil {
				return Operand{}, err
			}
			if err := p.rejectQualifiedTypedStringPath(head, path); err != nil {
				return Operand{}, err
			}
			return Operand{}, p.errHere("expected a scalar comparison operand")
		}
		return p.parseTypedOperandAfterHead(head, target, supported)
	}
	switch p.tok.kind {
	case tokNumber:
		text := p.internString(p.tok.text)
		p.advance()
		return Operand{Kind: OperandNumber, Text: text, Pos: pos}, nil
	case tokString:
		text := p.internToken(p.tok)
		p.advance()
		return Operand{Kind: OperandString, Text: text, Pos: pos}, nil
	case tokParam:
		if p.params >= maxParams {
			return Operand{}, p.errfHere("a statement may hold at most %d placeholders", maxParams)
		}
		ordinal := p.params
		p.params++
		p.advance()
		return Operand{Kind: OperandParam, Ordinal: ordinal, Pos: pos}, nil
	case tokIdent:
		switch p.tok.kw {
		case kwTrue:
			p.advance()
			return Operand{Kind: OperandBool, Bool: true, Pos: pos}, nil
		case kwFalse:
			p.advance()
			return Operand{Kind: OperandBool, Pos: pos}, nil
		case kwNull:
			return Operand{}, p.errHere("NULL is not a comparison operand: no value compares equal to it; write `IS NULL` or `IS NOT NULL`")
		}
		return Operand{}, p.errHere("expected a literal or '?': the right side of a comparison is a constant, because the engine compares a stored value against one")
	case tokQuotedIdent:
		return Operand{}, p.errHere("a double-quoted name is an identifier, not a string; string literals use single quotes")
	}
	return Operand{}, p.errHere("expected a literal or '?'")
}

// parseTypedOperandAfterHead retains legacy operand lanes (IN, BETWEEN, and
// DML VALUES) when a BOOL/TEXT cast chain has a final native literal. Chains
// that require a row-time scalar conversion are refused explicitly instead of
// leaving a trailing :: token to degrade into a syntax error.
func (p *Parser) parseTypedOperandAfterHead(
	head token, target ScalarCastTarget, supported bool,
) (Operand, error) {
	value, err := p.parseTypedStringAfterHead(head, target, supported)
	if err != nil || p.tok.kind != tokDoubleColon {
		return value, err
	}
	castPos := p.tok.pos
	expr := p.newTypedStringCast(head, target, value)
	expr, err = p.parseScalarTypecasts(expr, scalarWhere)
	if err != nil {
		return Operand{}, err
	}
	if folded, ok := directTypedConstantOperand(expr); ok {
		return folded, nil
	}
	return Operand{}, newFeatureNotSupportedError(
		p.lx.src, castPos,
		"this typed-constant cast chain needs scalar evaluation in an operand-only clause; use it in a SELECT expression or direct comparison",
	)
}

func appendOperandJSON(dst []byte, op Operand) []byte {
	switch op.Kind {
	case OperandString:
		return appendJSONQuoted(dst, op.Text)
	case OperandNumber:
		return append(dst, op.Text...)
	case OperandBool:
		if op.Bool {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case OperandNull:
		return append(dst, "null"...)
	case OperandJSON:
		return append(dst, op.Text...)
	default:
		return append(dst, "null"...)
	}
}

func appendJSONQuoted(dst []byte, s string) []byte {
	const (
		hexDigits = "0123456789abcdef"
		lsb       = 0x0101010101010101
		msb       = 0x8080808080808080
		ctrlMask  = 0x2020202020202020
		quoteMask = 0x2222222222222222
		slashMask = 0x5c5c5c5c5c5c5c5c
	)
	dst = append(dst, '"')
	start := 0
	i := 0
	for i < len(s) {
		for i+8 <= len(s) {
			w := binary.LittleEndian.Uint64([]byte(s[i : i+8]))
			q := w ^ quoteMask
			b := w ^ slashMask
			hasCtrl := (w - ctrlMask) & ^w & msb
			hasQuote := (q - lsb) & ^q & msb
			hasSlash := (b - lsb) & ^b & msb
			if hasCtrl|hasQuote|hasSlash != 0 {
				break
			}
			i += 8
		}
		if i >= len(s) {
			break
		}
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			i++
			continue
		}
		if start < i {
			dst = append(dst, s[start:i]...)
		}
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0x0f])
		}
		i++
		start = i
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	return append(dst, '"')
}
