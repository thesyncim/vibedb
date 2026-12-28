package sql

import "unicode/utf8"

// SimilarToError reports a SIMILAR TO pattern or escape that PostgreSQL's
// similar_to_escape rejects, with PostgreSQL's SQLSTATE.
type SimilarToError struct {
	code, msg, hint string
}

func (e *SimilarToError) Error() string    { return e.msg }
func (e *SimilarToError) SQLState() string { return e.code }
func (e *SimilarToError) SQLHint() string  { return e.hint }

var (
	// ErrSimilarToEscape is an ESCAPE string longer than one character.
	ErrSimilarToEscape error = &SimilarToError{code: "22025", msg: "invalid escape string", hint: "Escape string must be empty or one character."}
	// ErrSimilarToSeparators is a pattern with more than two
	// escape-double-quote separators.
	ErrSimilarToSeparators error = &SimilarToError{code: "2200C", msg: "SQL regular expression may not contain more than two escape-double-quote separators"}
)

// SimilarToRegex translates a SQL SIMILAR TO pattern into the anchored regular
// expression PostgreSQL's similar_to_escape produces, so `x SIMILAR TO p
// ESCAPE e` means exactly `x ~ similar_to_escape(p, e)`. hasEscape false means
// no ESCAPE clause, which selects the default escape character, a backslash;
// an empty escape disables escaping.
//
// The translation follows PostgreSQL's similar_escape_internal: % becomes .*,
// _ becomes ., ( opens a non-capturing group, \ . ^ $ are taken literally,
// bracket expressions pass through with their own rules, an escaped character
// is literal, and escape-double-quote separators split the pattern into the
// three parts SUBSTRING ... SIMILAR uses.
func SimilarToRegex(pattern, escape string, hasEscape bool) (string, error) {
	out, err := AppendSimilarToRegex(make([]byte, 0, len(pattern)+16), pattern, escape, hasEscape)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

// AppendSimilarToRegex appends SimilarToRegex's translation to dst, so a
// per-row translation can reuse a statement arena.
func AppendSimilarToRegex(dst []byte, pattern, escape string, hasEscape bool) ([]byte, error) {
	escRune, useEscape := '\\', true
	if hasEscape {
		switch utf8.RuneCountInString(escape) {
		case 0:
			useEscape = false
		case 1:
			escRune, _ = utf8.DecodeRuneInString(escape)
		default:
			return dst, ErrSimilarToEscape
		}
	}
	out := append(dst, "^(?:"...)
	// charclass: 0 outside a bracket expression, 1 right after its opening
	// '[' (or "[^"), where ']' is a literal member, 2 further inside.
	charclass := 0
	afterEscape := false
	quotes := 0
	for _, r := range pattern {
		switch {
		case afterEscape:
			afterEscape = false
			if r == '"' && charclass == 0 {
				switch quotes {
				case 0:
					out = append(out, "){1,1}?("...)
				case 1:
					out = append(out, "){1,1}(?:"...)
				default:
					return dst, ErrSimilarToSeparators
				}
				quotes++
				continue
			}
			out = append(out, '\\')
			out = utf8.AppendRune(out, r)
			if charclass == 1 {
				charclass = 2
			}
		case useEscape && r == escRune:
			afterEscape = true
		case charclass > 0:
			switch {
			case r == '\\':
				out = append(out, '\\', '\\')
				charclass = 2
			case r == '^' && charclass == 1 && out[len(out)-1] == '[':
				out = append(out, '^')
			case r == ']' && charclass == 2:
				out = append(out, ']')
				charclass = 0
			default:
				out = utf8.AppendRune(out, r)
				charclass = 2
			}
		case r == '[':
			out = append(out, '[')
			charclass = 1
		case r == '%':
			out = append(out, '.', '*')
		case r == '_':
			out = append(out, '.')
		case r == '(':
			out = append(out, "(?:"...)
		case r == '\\' || r == '.' || r == '^' || r == '$':
			out = append(out, '\\', byte(r))
		default:
			out = utf8.AppendRune(out, r)
		}
	}
	return append(out, ')', '$'), nil
}

// parseSimilarToPattern parses "TO pattern [ESCAPE escape]" after SIMILAR.
// Both operands are general expressions, as in PostgreSQL. When both are
// string constants the pattern is translated once here and literal is true;
// otherwise the result is a similar_to_escape(pattern[, escape]) call that
// translates each row's pattern at run time.
func (p *Parser) parseSimilarToPattern(ctx scalarExprContext) (regex *ScalarExpr, literal bool, err error) {
	if !tokenTextEqual(p.tok, "TO") {
		return nil, false, p.errHere("expected TO after SIMILAR")
	}
	p.advance() // TO
	pattern, err := p.parseScalarExpression(ctx)
	if err != nil {
		return nil, false, err
	}
	var escape *ScalarExpr
	if p.atKeyword(kwEscape) {
		p.advance()
		if escape, err = p.parseScalarExpression(ctx); err != nil {
			return nil, false, err
		}
	}
	if pattern.isStringConstant() && (escape == nil || escape.isStringConstant()) {
		escText := ""
		if escape != nil {
			escText = escape.Value.Text
		}
		// An invalid pattern is left to similar_to_escape, which raises
		// PostgreSQL's SQLSTATE when the expression is evaluated.
		if translated, err := SimilarToRegex(pattern.Value.Text, escText, escape != nil); err == nil {
			lit := p.newScalar(ScalarLiteral, pattern.Pos)
			lit.Value = Operand{Kind: OperandString, Text: translated, Pos: pattern.Pos}
			return lit, true, nil
		}
	}
	fn := p.newScalar(ScalarFunc, pattern.Pos)
	fn.Value = Operand{Kind: OperandString, Text: "similar_to_escape", Pos: pattern.Pos}
	n := 1
	if escape != nil {
		n = 2
	}
	args := p.scalarState().whenRuns.allocDirty(n)
	args[0] = ScalarWhen{Result: pattern, Pos: pattern.Pos}
	if escape != nil {
		args[1] = ScalarWhen{Result: escape, Pos: escape.Pos}
	}
	fn.Whens = args
	return fn, false, nil
}

func (e *ScalarExpr) isStringConstant() bool {
	return e != nil && e.Kind == ScalarLiteral && e.Value.Kind == OperandString
}
