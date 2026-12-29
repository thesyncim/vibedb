package sqlfunc

import "strings"

// TransitionJoin records both equality operands separately from the projection.
type TransitionJoin struct {
	Right, Key, RightKey, Operator string
	rightColumns                   []bool
}

func (p *triggerParser) transitionField() (qualifier, name string) {
	name = p.identifier()
	if p.err == nil && p.tok.kind == tokDot {
		p.advance()
		qualifier, name = name, p.identifier()
	}
	return qualifier, name
}

func (p *triggerParser) transitionRelation() (name, alias string) {
	name = p.identifier()
	alias = name
	if p.tok.isKeyword("AS") {
		p.advance()
		alias = p.identifier()
	} else if p.tok.kind == tokIdent && !p.tok.isKeyword("INNER") && !p.tok.isKeyword("JOIN") && !p.tok.isKeyword("ON") && !p.tok.isKeyword("USING") && !p.tok.isKeyword("GROUP") && !p.tok.isKeyword("LEFT") && !p.tok.isKeyword("RIGHT") && !p.tok.isKeyword("FULL") && !p.tok.isKeyword("CROSS") && !p.tok.isKeyword("WHERE") && !p.tok.isKeyword("HAVING") {
		alias = p.identifier()
	}
	return name, alias
}

func (p *triggerParser) transitionProjection(tr *Trigger, n int) {
	p.advance()
	if p.needsTransitionQuery() {
		p.transitionQuery(tr, n)
		return
	}
	if p.hasTransitionAggregate() {
		p.transitionAggregate(tr, n)
		return
	}
	qualifiers := make([]string, 0, n)
	for i := 0; i < n && p.err == nil; i++ {
		if i > 0 {
			if p.tok.kind != tokComma {
				p.err = p.expected("another projected column")
				return
			}
			p.advance()
		}
		q, name := p.transitionField()
		qualifiers = append(qualifiers, q)
		p.columns = append(p.columns, name)
	}
	p.require("FROM")
	var left string
	tr.Transition, left = p.transitionRelation()
	if p.err != nil {
		return
	}
	if p.tok.isKeyword("JOIN") || p.tok.isKeyword("INNER") {
		if p.tok.isKeyword("INNER") {
			p.advance()
		}
		p.require("JOIN")
		rightTable, right := p.transitionRelation()
		if p.err != nil {
			return
		}
		if right == left || tr.Transition == rightTable {
			p.err = p.expected("distinct transition tables")
			return
		}
		join := &TransitionJoin{Operator: "=", Right: rightTable, rightColumns: make([]bool, n)}
		tr.Join = join
		var using bool
		if p.tok.isKeyword("USING") {
			using = true
			p.advance()
			if p.tok.kind != tokLParen {
				p.err = p.expected("(")
				return
			}
			p.advance()
			join.Key = p.identifier()
			join.RightKey = join.Key
			if p.tok.kind != tokRParen {
				p.err = p.expected(")")
				return
			}
			p.advance()
		} else {
			p.require("ON")
			l, k := p.transitionField()
			switch p.tok.kind {
			case tokEq, tokLt, tokLte, tokGt, tokGte:
				join.Operator = p.tok.lit
			case tokNeq:
				join.Operator = "<>"
			default:
				p.err = p.expected("comparison of transition keys")
				return
			}
			p.advance()
			r, k2 := p.transitionField()
			if !(l == left && r == right || r == left && l == right) {
				p.err = p.expected("matching key columns from both transition tables")
				return
			}
			if l == right {
				k, k2 = k2, k
				join.Operator = reverseTransitionOp(join.Operator)
			}
			join.Key, join.RightKey = k, k2
		}
		for i, q := range qualifiers {
			if q == right {
				join.rightColumns[i] = true
			} else if q != left && !(q == "" && using && p.columns[i] == join.Key) {
				p.err = p.expected("qualified transition column")
				return
			}
		}
		// Include both join operands in schema validation even if not selected.
		p.columns = append(p.columns, join.Key, join.RightKey)
	} else {
		for _, q := range qualifiers {
			if q != "" && q != left {
				p.err = p.expected("matching transition qualifier")
				return
			}
		}
	}
	p.semi()
	tr.InsertSQL = p.sql.String()
}

func quoteTransition(b *strings.Builder, col string) {
	b.WriteByte('"')
	b.WriteString(strings.ReplaceAll(col, "\"", "\"\""))
	b.WriteByte('"')
}

// Preserve the join key in the immutable binding and map aliases to
// canonical names. The driver validates the key again at schema recovery.
func (t *Trigger) BindTransition(old bool) string {
	if t.Query != nil {
		return t.Query.bind(old)
	}
	if len(t.Aggregates) > 0 {
		return t.bindAggregate(old)
	}
	if t.Join == nil {
		return t.TransitionValues(old)
	}
	var b strings.Builder
	b.WriteString("BEGIN ")
	b.WriteString(t.InsertSQL)
	b.WriteString(" SELECT ")
	for i, col := range t.Columns[:len(t.Join.rightColumns)] {
		if i != 0 {
			b.WriteByte(',')
		}
		if old != t.Join.rightColumns[i] {
			b.WriteString("old.")
		} else {
			b.WriteString("new.")
		}
		quoteTransition(&b, col)
	}
	key, other, op := t.Join.Key, t.Join.RightKey, t.Join.Operator
	if !old {
		key, other = other, key
		op = reverseTransitionOp(op)
	}
	if key == other && op == "=" {
		b.WriteString(" FROM old JOIN new USING (")
		quoteTransition(&b, key)
		b.WriteByte(')')
	} else {
		b.WriteString(" FROM old JOIN new ON old.")
		quoteTransition(&b, key)
		b.WriteString(op)
		b.WriteString("new.")
		quoteTransition(&b, other)
	}
	b.WriteString("; RETURN NULL; END;")
	return b.String()
}

// TransitionValues lowers a projection to the ordinary immutable image program.
func (t *Trigger) TransitionValues(old bool) string {
	var b strings.Builder
	b.WriteString("BEGIN ")
	b.WriteString(t.InsertSQL)
	b.WriteString(" VALUES (")
	cols := t.Columns
	if t.Join != nil {
		cols = cols[:len(t.Join.rightColumns)]
	}
	for i, col := range cols {
		if i > 0 {
			b.WriteByte(',')
		}
		if old != (t.Join != nil && t.Join.rightColumns[i]) {
			b.WriteString("OLD.")
		} else {
			b.WriteString("NEW.")
		}
		quoteTransition(&b, col)
	}
	b.WriteString("); RETURN NULL; END;")
	return b.String()
}

func reverseTransitionOp(op string) string {
	switch op {
	case "<":
		return ">"
	case ">":
		return "<"
	case "<=":
		return ">="
	case ">=":
		return "<="
	}
	return op
}
