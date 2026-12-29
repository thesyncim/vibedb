package sql

import (
	"strconv"
	"strings"
)

// --- paths -----------------------------------------------------------------

// parseKeyPath parses a GROUP BY or ORDER BY key, rejecting an aggregate call
// with reason. The rejection is here rather than at validation because the
// aggregate's '(' is the byte to point at, and by validation time the position
// is gone.
func (p *Parser) parseKeyPath(reason string) (*PathExpr, error) {
	switch _, head, state := p.tryAggregate(); state {
	case aggCall:
		return nil, p.errHere(reason)
	case aggHeadOnly:
		return p.continuePath(head, false)
	}
	return p.parsePath(false)
}

// parsePath parses a path beginning at the current token. allowStar admits the
// 'alias.*' form, which only the SELECT list accepts.
func (p *Parser) parsePath(allowStar bool) (*PathExpr, error) {
	switch p.tok.kind {
	case tokIdent:
		if err := p.checkNameable("a field path"); err != nil {
			return nil, err
		}
	case tokQuotedIdent:
	case tokParam:
		return nil, p.errHere("a placeholder cannot name a path: the engine compiles paths into the plan, so they must be known when the statement is prepared")
	case tokStar:
		return nil, p.errHere("'*' must stand alone in the SELECT list or be qualified as alias.*")
	default:
		return nil, p.errHere("expected a field path")
	}
	head := p.tok
	p.advance()
	if head.kind != tokQuotedIdent && !head.esc && head.text == DocumentColumn {
		return nil, p.errfAt(
			head.pos,
			"%q names the whole replacement document only as UPDATE's SET target; "+
				"INSERT one complete document with VALUES (document), include its declared primary-key field, and use ordinary JSON field names everywhere else",
			DocumentColumn,
		)
	}
	return p.continuePath(head, allowStar)
}

// continuePath parses the '.'-segment and '[...]'-subscript tail of a path
// whose head identifier is already consumed.
func (p *Parser) continuePath(head token, allowStar bool) (*PathExpr, error) {
	// Paths never nest. Build directly in the unused tail of the segment
	// arena, then publish only the exact length once parsing succeeds.
	segs := p.segs.tail()
	segs = p.segs.extendRun(segs, Segment{Key: p.internToken(head)})
	// A head is a candidate range variable only when a '.' follows it
	// immediately. The rule is purely syntactic on purpose; see the package
	// documentation for why, and for how a field that shares a range
	// variable's name is still addressable.
	eligible := p.tok.kind == tokDot
	qualifier := ""
	if eligible {
		qualifier = segs[0].Key
	}
	star := false
	step := false
	document := false
	qualifiedFieldPos := -1
	nestedPos := -1
	if head.kind == tokQuotedIdent && !head.esc && head.text == DocumentColumn {
		segs = segs[:0]
		eligible, document = false, true
	}

loop:
	for {
		switch p.tok.kind {
		case tokDot:
			if nestedPos < 0 && len(segs) >= 2 {
				nestedPos = p.tok.pos
			}
			p.advance()
			if len(segs) == 1 && eligible && !document && p.tok.kind == tokQuotedIdent && !p.tok.esc && p.tok.text == DocumentColumn {
				qualifiedFieldPos = p.tok.pos
				p.advance()
				star, document = true, true
				continue
			}
			if p.tok.kind == tokStar {
				if !allowStar {
					return nil, p.errHere("'*' is only allowed in the SELECT list")
				}
				if len(segs) != 1 || !eligible {
					return nil, p.errHere("'*' may only follow a range variable, as in u.*")
				}
				p.advance()
				star = true
				break loop
			}
			switch p.tok.kind {
			case tokIdent:
				if err := p.checkNameable("a field name after '.'"); err != nil {
					return nil, err
				}
			case tokQuotedIdent:
			default:
				return nil, p.errHere("expected a field name after '.'")
			}
			if qualifiedFieldPos < 0 && len(segs) == 1 && eligible {
				qualifiedFieldPos = p.tok.pos
			}
			segs = p.segs.extendRun(segs, Segment{Key: p.internToken(p.tok)})
			step = false
			p.advance()
		case tokJSONArrow:
			if nestedPos < 0 && len(segs) >= 2 {
				nestedPos = p.tok.pos
			}
			p.advance()
			seg, err := p.parseJSONAccessor()
			if err != nil {
				return nil, err
			}
			segs = p.segs.extendRun(segs, seg)
			step = true
		case tokLBracket:
			if nestedPos < 0 && len(segs) >= 2 {
				nestedPos = p.tok.pos
			}
			p.advance()
			seg, err := p.parseSubscript()
			if err != nil {
				return nil, err
			}
			segs = p.segs.extendRun(segs, seg)
			step = true
			if err := p.expect(tokRBracket, "']'"); err != nil {
				return nil, err
			}
		default:
			break loop
		}
	}
	// A path butted against '(' is a function call. Catching it here rather
	// than letting the '(' fall through as unexpected input is what turns
	// "expected FROM" — pointing at a byte the author did not think was
	// wrong — into a message naming the five reductions that do exist.
	if p.tok.kind == tokLParen {
		return nil, p.errfHere(
			"%q is not a supported function: the engine computes COUNT, SUM, AVG, MIN, and MAX, and SCORE() over a ==> full-text query",
			head.text)
	}
	path := p.newPath(head.pos, segs, eligible, star)
	column := 1 // segments up to the column: a step from "$doc" names one
	if document && eligible {
		column = 2
	}
	path.JSONStep = step && len(segs) > column
	p.pending[len(p.pending)-1].document = document && ((!eligible && len(segs) == 0) || (eligible && len(segs) == 1))
	p.pending[len(p.pending)-1].documentRoot = document
	p.pending[len(p.pending)-1].quoted = head.kind == tokQuotedIdent
	p.pending[len(p.pending)-1].qualifier = qualifier
	if qualifiedFieldPos >= 0 {
		p.pending[len(p.pending)-1].qualifiedFieldPos = qualifiedFieldPos + 1
	}
	if nestedPos >= 0 {
		p.pending[len(p.pending)-1].nestedPos = nestedPos + 1
	}
	return path, nil
}

// JSON object accessors are compiled exactly like native path segments.
func (p *Parser) parseJSONAccessor() (Segment, error) {
	if p.tok.kind == tokNumber {
		n, err := strconv.Atoi(p.tok.text)
		if err != nil || n < 0 {
			return Segment{}, newFeatureNotSupportedError(p.lx.src, p.tok.pos,
				"JSON -> and ->> array index must be a non-negative integer")
		}
		p.advance()
		return Segment{Index: n, IsIndex: true}, nil
	}
	if p.tok.kind == tokString {
		key := p.internToken(p.tok)
		numeric := len(key) != 0
		for i := 0; i < len(key) && numeric; i++ {
			numeric = key[i] >= '0' && key[i] <= '9'
		}
		if !numeric {
			p.advance()
			return Segment{Key: key}, nil
		}
	}
	return Segment{}, newFeatureNotSupportedError(p.lx.src, p.tok.pos,
		"JSON -> and ->> require a constant non-numeric object key or non-negative integer array index")
}

// parseSubscript parses the content of a '[...]' accessor: a non-negative
// array index, or a quoted key for a name the dotted form cannot spell.
func (p *Parser) parseSubscript() (Segment, error) {
	switch p.tok.kind {
	case tokNumber:
		n, err := strconv.Atoi(p.tok.text)
		if err != nil || n < 0 {
			return Segment{}, p.errHere("an array subscript must be a non-negative integer that fits in an int")
		}
		p.advance()
		return Segment{Index: n, IsIndex: true}, nil
	case tokString, tokQuotedIdent:
		key := p.internToken(p.tok)
		p.advance()
		return Segment{Key: key}, nil
	case tokParam:
		return Segment{}, p.errHere("a placeholder cannot be a subscript: paths are compiled into the plan when the statement is prepared")
	}
	return Segment{}, p.errHere("expected an array index or a quoted key inside '[]'")
}

// checkNameable rejects a reserved word where want was expected, naming the
// quoted form that would make it a name. The two readings — a misplaced clause
// keyword, and a field that happens to be spelled like one — are both covered
// by the one message, because the parser cannot tell which the author meant and
// guessing would make the wrong half of the audience worse off.
func (p *Parser) checkNameable(want string) error {
	if !reserved(p.tok.kw) {
		return nil
	}
	return p.errfAt(p.tok.pos,
		"expected %s, but found the reserved word %s; write %q to use it as a name",
		want, p.tok.text, p.tok.text)
}

// newPath records a path for resolution and returns it.
func (p *Parser) newPath(pos int, segs []Segment, eligible, star bool) *PathExpr {
	path := &p.paths.allocDirty(1)[0]
	p.segs.used += len(segs)
	stored := segs[:len(segs):len(segs)]
	if len(stored) == 0 {
		stored = nil
	}
	*path = PathExpr{Source: -1, Segments: stored, Pos: pos}
	p.pending = append(p.pending, pendingPath{path: path, eligible: eligible, star: star})
	return path
}

// Text equality can use the native indexed/routed path predicate when no
// non-string JSON value can stringify to the literal. This is a sufficient
// condition from the JSON grammar, never an assumption about stored types.
func (e *Expr) lowerTextPathEquality() {
	if e.Op != OpEq {
		return
	}
	left, right := e.ScalarLeft, e.ScalarRight
	if left.Kind == ScalarLiteral {
		left, right = right, left
	}
	if left.Kind != ScalarCast || left.Cast != ScalarCastText || left.Left == nil ||
		left.Left.Kind != ScalarPath || right.Kind != ScalarLiteral || right.Value.Kind != OperandString {
		return
	}
	text := strings.TrimSpace(right.Value.Text)
	if text == "true" || text == "false" {
		return
	}
	if len(text) != 0 {
		c := text[0]
		if c == '{' || c == '[' || c == '-' || c >= '0' && c <= '9' {
			return
		}
	}
	*e = Expr{Kind: ExprCompare, Op: OpEq, Column: -1,
		Path: left.Left.Path, Value: right.Value, Pos: e.Pos}
}
