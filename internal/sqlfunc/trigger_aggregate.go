package sqlfunc

import (
	"slices"
	"strings"
)

// TriggerAggregate identifies one output slot, with Input indexing Columns.
// COUNT(*) needs no input and uses -1. Empty Name projects a grouping column.
type TriggerAggregate struct {
	Name  string
	Input int
}

func (p *triggerParser) hasTransitionAggregate() bool {
	l, t := p.lexer, p.tok
	for t.kind == tokIdent || t.kind == tokDot || t.kind == tokComma {
		if t.isKeyword("FROM") {
			break
		}
		next, err := l.next()
		if err != nil {
			break
		}
		if next.kind == tokLParen {
			return true
		}
		t = next
	}
	return false
}

func (p *triggerParser) transitionAggregate(tr *Trigger, n int) {
	var qualifier string
	column := func() int {
		q, name := p.transitionField()
		if q != "" {
			if qualifier != "" && qualifier != q {
				p.err = p.expected("one transition relation")
				return -1
			}
			qualifier = q
		}
		if i := slices.Index(p.columns, name); i >= 0 {
			return i
		}
		p.columns = append(p.columns, name)
		return len(p.columns) - 1
	}
	for i := 0; i < n && p.err == nil; i++ {
		if i != 0 {
			if p.tok.kind != tokComma {
				p.err = p.expected("another projected column")
				return
			}
			p.advance()
		}
		next, err := p.lexer.peek()
		if err != nil {
			p.err = err
			return
		}
		if next.kind != tokLParen {
			tr.Aggregates = append(tr.Aggregates, TriggerAggregate{Input: column()})
			continue
		}
		op := p.tok.triggerAggregate()
		if op == "" {
			p.err = p.expected("COUNT, SUM, MIN, MAX or AVG")
			return
		}
		p.advance() // function name
		p.advance() // opening parenthesis (peeked above)
		idx := -1
		if op == "COUNT" && p.tok.kind == tokStar {
			p.advance()
		} else {
			idx = column()
		}
		if p.tok.kind != tokRParen {
			p.err = p.expected("')'")
			return
		}
		p.advance()
		tr.Aggregates = append(tr.Aggregates, TriggerAggregate{Name: op, Input: idx})
	}
	p.require("FROM")
	var alias string
	tr.Transition, alias = p.transitionRelation()
	if p.tok.isKeyword("GROUP") {
		p.advance()
		p.require("BY")
		for p.err == nil {
			idx := column()
			if !slices.Contains(tr.GroupBy, idx) {
				tr.GroupBy = append(tr.GroupBy, idx)
			}
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
	}
	for _, a := range tr.Aggregates {
		if a.Name == "" && !slices.Contains(tr.GroupBy, a.Input) {
			p.err = p.expected("GROUP BY for non-aggregate columns")
			return
		}
	}
	if p.err == nil && qualifier != "" && qualifier != alias {
		p.err = p.expected("matching transition qualifier")
	}
	p.semi()
	tr.InsertSQL = p.sql.String()
}

func (t *Trigger) bindAggregate(old bool) string {
	var b strings.Builder
	b.WriteString("BEGIN ")
	b.WriteString(t.InsertSQL)
	b.WriteString(" SELECT ")
	for i, a := range t.Aggregates {
		if i != 0 {
			b.WriteByte(',')
		}
		if a.Name == "" {
			quoteTransition(&b, t.Columns[a.Input])
			continue
		}
		b.WriteString(a.Name)
		b.WriteByte('(')
		if a.Input < 0 {
			b.WriteByte('*')
		} else {
			b.WriteByte('"')
			b.WriteString(strings.ReplaceAll(t.Columns[a.Input], `"`, `""`))
			b.WriteByte('"')
		}
		b.WriteByte(')')
	}
	if old {
		b.WriteString(` FROM "old"`)
	} else {
		b.WriteString(` FROM "new"`)
	}
	for i, col := range t.GroupBy {
		if i == 0 {
			b.WriteString(" GROUP BY ")
		} else {
			b.WriteByte(',')
		}
		quoteTransition(&b, t.Columns[col])
	}
	b.WriteString("; RETURN NULL; END;")
	return b.String()
}

func (t token) triggerAggregate() string {
	return t.keyword("COUNT", "SUM", "AVG", "MIN", "MAX")
}
