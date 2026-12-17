package sqlfunc

import (
	"slices"
	"strconv"
	"strings"
)

// TransitionQuery is a static SELECT over the left transition relation
// (Trigger.Transition) and at most one second relation. Relation names are
// independent of the SQL fragments, so binding never replaces user text.
type TransitionQuery struct {
	Right                          string
	SQL                            string
	Outputs                        int
	insert, projection, join, tail string
}

func (q *TransitionQuery) selectSQL(left, right string) string {
	var b strings.Builder
	b.Grow(32 + len(q.projection) + len(left) + len(right) + len(q.join) + len(q.tail))
	b.WriteString("SELECT ")
	b.WriteString(q.projection)
	b.WriteString(" FROM ")
	quoteTransition(&b, left)
	b.WriteString(" AS l")
	if q.Right != "" {
		b.WriteString(q.join)
		quoteTransition(&b, right)
		b.WriteString(" AS r")
	}
	b.WriteString(q.tail)
	return b.String()
}

func (q *TransitionQuery) bind(old bool) string {
	left, right := "new", "old"
	if old {
		left, right = right, left
	}
	return "BEGIN " + q.insert + " " + q.selectSQL(left, right) + "; RETURN NULL; END;"
}

// Keep the single-row projection, hash joins and online aggregates on their
// existing paths. This scan only selects the grammar. The parser independently
// consumes every token and re-emits SQL from a closed set of operations.
func (p *triggerParser) needsTransitionQuery() bool {
	l, t := p.lexer, p.tok
	joined, aggregate, on, using := false, false, false, false
	for t.kind != tokSemi && t.kind != tokEOF {
		switch {
		case t.isKeyword("WHERE"), t.isKeyword("HAVING"), t.isKeyword("LEFT"), t.isKeyword("RIGHT"), t.isKeyword("FULL"), t.isKeyword("CROSS"), t.isKeyword("AND"), t.isKeyword("OR"):
			return true
		case t.isKeyword("ON"):
			on = true
		case t.isKeyword("USING"):
			using = true
		case using && t.kind == tokComma:
			return true
		case t.isKeyword("JOIN"):
			joined = true
		case t.isKeyword("GROUP"):
			aggregate = true
		case t.isKeyword("COUNT"), t.isKeyword("SUM"), t.isKeyword("AVG"), t.isKeyword("MIN"), t.isKeyword("MAX"):
			if next, err := l.peek(); err == nil && next.kind == tokLParen {
				aggregate = true
			}
		case on && t.kind == tokLParen:
			return true
		}
		var err error
		t, err = l.next()
		if err != nil {
			return false
		}
	}
	return joined && aggregate
}

type transitionQueryParser struct {
	*triggerParser
	left, right          string
	using                []string
	groups, unaggregated []transitionColumn
	aggregate            bool
}

type transitionColumn struct{ side, name string }

func (p *triggerParser) transitionQuery(tr *Trigger, n int) {
	q := &TransitionQuery{Outputs: n, insert: p.sql.String()}
	// Parse FROM first so projection qualifiers resolve without retaining a
	// general-purpose SQL AST. Only bare relation names and aliases are valid.
	src := triggerParser{lexer: p.lexer, tok: p.tok}
	for src.err == nil && !src.tok.isKeyword("FROM") && src.tok.kind != tokSemi && src.tok.kind != tokEOF {
		src.advance()
	}
	src.require("FROM")
	sourceStart := src.tok.start
	var groups, plain [4]transitionColumn
	tp := transitionQueryParser{triggerParser: p, groups: groups[:0], unaggregated: plain[:0]}
	tr.Transition, tp.left = src.transitionRelation()
	if src.err != nil {
		p.err = src.err
		return
	}
	switch {
	case src.tok.isKeyword("LEFT"), src.tok.isKeyword("RIGHT"), src.tok.isKeyword("FULL"):
		switch {
		case src.tok.isKeyword("LEFT"):
			q.join = " LEFT JOIN "
		case src.tok.isKeyword("RIGHT"):
			q.join = " RIGHT JOIN "
		default:
			q.join = " FULL JOIN "
		}
		src.advance()
		if src.tok.isKeyword("OUTER") {
			src.advance()
		}
	case src.tok.isKeyword("CROSS"):
		q.join = " CROSS JOIN "
		src.advance()
	case src.tok.isKeyword("INNER"):
		q.join = " JOIN "
		src.advance()
	case src.tok.isKeyword("JOIN"):
		q.join = " JOIN "
	}
	if q.join != "" {
		src.require("JOIN")
		q.Right, tp.right = src.transitionRelation()
		if src.err != nil {
			p.err = src.err
			return
		}
		if tr.Transition == q.Right || tp.left == tp.right {
			p.err = src.expected("distinct transition tables")
			return
		}
		if src.tok.isKeyword("USING") && q.join != " CROSS JOIN " {
			src.advance()
			if src.tok.kind != tokLParen {
				p.err = src.expected("(")
				return
			}
			src.advance()
			for src.err == nil {
				name := src.identifier()
				if slices.Contains(tp.using, name) {
					p.err = src.expected("distinct join columns")
					return
				}
				tp.using = append(tp.using, name)
				if src.tok.kind != tokComma {
					break
				}
				src.advance()
			}
			if src.err != nil || src.tok.kind != tokRParen {
				p.err = src.expected(")")
				return
			}
			src.advance()
		}
	}
	if src.err != nil {
		p.err = src.err
		return
	}
	p.sql.Reset()
	p.sql.Grow(min(128, sourceStart-p.tok.start+8))
	for i := 0; i < n && p.err == nil; i++ {
		if i != 0 {
			p.punct(tokComma, ",")
		}
		tp.operand(true, true)
	}
	p.require("FROM")
	if p.err != nil {
		return
	}
	// The lookahead and the validated projection must agree on FROM.
	if p.tok.start != sourceStart {
		p.err = p.expected("a transition source")
		return
	}
	q.projection = p.sql.String()
	p.sql.Reset()
	p.lexer, p.tok = src.lexer, src.tok
	p.sql.Grow(min(256, len(p.lexer.src)-p.tok.start+8))
	if q.join != "" && q.join != " CROSS JOIN " {
		if len(tp.using) != 0 {
			p.sql.WriteString(" USING (")
			for i, col := range tp.using {
				if i != 0 {
					p.sql.WriteByte(',')
				}
				p.quotedName(col)
				tp.record(col)
			}
			p.sql.WriteByte(')')
		} else {
			p.require("ON")
			p.sql.WriteString(" ON ")
			tp.predicate(false, 0)
		}
	}
	if p.tok.isKeyword("WHERE") {
		p.advance()
		p.sql.WriteString(" WHERE ")
		tp.predicate(false, 0)
	}
	if p.tok.isKeyword("GROUP") {
		p.advance()
		p.require("BY")
		p.sql.WriteString(" GROUP BY ")
		for p.err == nil {
			col := tp.field()
			tp.groups = append(tp.groups, col)
			if p.tok.kind != tokComma {
				break
			}
			p.punct(tokComma, ",")
		}
	}
	if p.tok.isKeyword("HAVING") {
		p.advance()
		p.sql.WriteString(" HAVING ")
		tp.aggregate = true
		tp.predicate(true, 0)
	}
	if tp.aggregate || len(tp.groups) > 0 {
		for _, col := range tp.unaggregated {
			if !slices.Contains(tp.groups, col) {
				p.err = p.expected("GROUP BY for non-aggregate columns")
				return
			}
		}
	}
	p.semi()
	if p.err != nil {
		return
	}
	q.tail = p.sql.String()
	q.SQL = q.selectSQL(tr.Transition, q.Right)
	tr.Query = q
	p.sql.Reset()
	p.sql.Grow(len(q.insert) + 10 + n*4)
	p.sql.WriteString(q.insert)
	p.sql.WriteString(" VALUES (")
	for i := 1; i <= n; i++ {
		if i > 1 {
			p.sql.WriteByte(',')
		}
		p.sql.WriteByte('$')
		p.sql.WriteString(strconv.Itoa(i))
	}
	p.sql.WriteByte(')')
	tr.InsertSQL = p.sql.String()
}

func (q *transitionQueryParser) record(col string) {
	if !slices.Contains(q.columns, col) {
		q.columns = append(q.columns, col)
	}
}

func (q *transitionQueryParser) field() transitionColumn {
	side, col := q.transitionField()
	switch {
	case side == q.left || side == "" && q.right == "":
		side = "l"
	case q.right != "" && side == q.right:
		side = "r"
	case side == "" && slices.Contains(q.using, col):
	default:
		q.err = q.expected("column qualified by a transition table")
		return transitionColumn{}
	}
	if side != "" {
		q.sql.WriteString(side)
		q.sql.WriteByte('.')
	}
	q.quotedName(col)
	q.record(col)
	return transitionColumn{side, col}
}

func (q *transitionQueryParser) operand(allowAggregate, tracked bool) {
	if q.err != nil {
		return
	}
	switch {
	case q.tok.kind == tokString, q.tok.kind == tokInt, q.tok.kind == tokFloat, q.tok.kind == tokPlus, q.tok.kind == tokMinus, q.tok.isKeyword("TRUE"), q.tok.isKeyword("FALSE"):
		q.literal()
		return
	case q.tok.isKeyword("NULL"):
		q.sql.WriteString("NULL")
		q.advance()
		return
	case allowAggregate && (q.tok.isKeyword("COUNT") || q.tok.isKeyword("SUM") || q.tok.isKeyword("AVG") || q.tok.isKeyword("MIN") || q.tok.isKeyword("MAX")):
		if next, err := q.lexer.peek(); err == nil && next.kind == tokLParen {
			q.aggregate = true
			count := q.tok.isKeyword("COUNT")
			q.sql.WriteString(strings.ToUpper(q.tok.lit))
			q.advance()
			q.punct(tokLParen, "(")
			if count && q.tok.kind == tokStar {
				q.punct(tokStar, "*")
			} else {
				q.field()
			}
			q.punct(tokRParen, ")")
			return
		}
	}
	col := q.field()
	if tracked {
		q.unaggregated = append(q.unaggregated, col)
	}
}

func (q *transitionQueryParser) predicate(having bool, depth int) {
	if depth > 64 {
		q.err = q.expected("shallower transition predicate")
		return
	}
	for q.err == nil {
		if q.tok.isKeyword("NOT") {
			q.sql.WriteString("NOT ")
			q.advance()
		}
		if q.tok.kind == tokLParen {
			q.punct(tokLParen, "(")
			q.predicate(having, depth+1)
			q.punct(tokRParen, ")")
		} else {
			q.operand(having, having)
			if q.tok.isKeyword("IS") {
				q.sql.WriteString(" IS ")
				q.advance()
				if q.tok.isKeyword("NOT") {
					q.sql.WriteString("NOT ")
					q.advance()
				}
				q.require("NULL")
				q.sql.WriteString("NULL")
			} else {
				switch q.tok.kind {
				case tokEq, tokNeq, tokGt, tokGte, tokLt, tokLte:
					q.sql.WriteString(q.tok.raw)
					q.advance()
				default:
					q.err = q.expected("comparison or IS NULL")
					return
				}
				q.operand(having, having)
			}
		}
		if !q.tok.isKeyword("AND") && !q.tok.isKeyword("OR") {
			return
		}
		q.sql.WriteByte(' ')
		q.sql.WriteString(strings.ToUpper(q.tok.lit))
		q.sql.WriteByte(' ')
		q.advance()
	}
}
