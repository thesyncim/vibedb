package sqlfunc

import "strings"

// TriggerAggregate identifies one output slot, with Input indexing Columns.
// COUNT(*) needs no input and uses -1.
type TriggerAggregate struct {
	Name  string
	Input int
}

func (p *triggerParser) transitionAggregate(tr *Trigger, n int) {
	var qualifier string
	for i := 0; i < n && p.err == nil; i++ {
		if i != 0 {
			if p.tok.kind != tokComma {
				p.err = p.expected("another aggregate")
				return
			}
			p.advance()
		}
		if p.tok.quoted {
			p.err = p.expected("aggregate function")
			return
		}
		op := strings.ToUpper(p.identifier())
		switch op {
		case "COUNT", "SUM", "MIN", "MAX", "AVG":
		default:
			p.err = p.expected("COUNT, SUM, MIN, MAX or AVG")
			return
		}
		if p.tok.kind != tokLParen {
			p.err = p.expected("'('")
			return
		}
		p.advance()
		idx := -1
		if op == "COUNT" && p.tok.kind == tokStar {
			p.advance()
		} else {
			name := p.identifier()
			if p.tok.kind == tokDot {
				if qualifier != "" && qualifier != name {
					p.err = p.expected("one transition relation")
					return
				}
				qualifier = name
				p.advance()
				name = p.identifier()
			}
			idx = len(p.columns)
			for j, col := range p.columns {
				if col == name {
					idx = j
					break
				}
			}
			if idx == len(p.columns) {
				p.columns = append(p.columns, name)
			}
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
	b.WriteString("; RETURN NULL; END;")
	return b.String()
}
