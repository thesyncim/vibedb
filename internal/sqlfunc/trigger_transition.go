package sqlfunc

import "strings"

// Only projections preserve cardinality and can be evaluated directly on the
// transition stream. Reject joins, filters and expressions at definition time.
func (p *triggerParser) transitionProjection(tr *Trigger, n int) {
	p.advance()
	var qualifier string
	for i := 0; i < n && p.err == nil; i++ {
		if i > 0 {
			if p.tok.kind != tokComma {
				p.err = p.expected("another projected column")
				return
			}
			p.advance()
		}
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
		p.columns = append(p.columns, name)
	}
	p.require("FROM")
	tr.Transition = p.identifier()
	if p.err == nil && qualifier != "" && qualifier != tr.Transition {
		p.err = p.expected("matching transition qualifier")
	}
	p.semi()
	tr.InsertSQL = p.sql.String()
}

// BindTransition lowers a projection to the ordinary immutable image program.
// All user identifiers go through the same quoting rules as static inserts.
func (t *Trigger) BindTransition(old bool) string {
	var b strings.Builder
	b.WriteString("BEGIN ")
	b.WriteString(t.InsertSQL)
	b.WriteString(" VALUES (")
	for i, col := range t.Columns {
		if i > 0 {
			b.WriteByte(',')
		}
		if old {
			b.WriteString("OLD.")
		} else {
			b.WriteString("NEW.")
		}
		b.WriteByte('"')
		b.WriteString(strings.ReplaceAll(col, "\"", "\"\""))
		b.WriteByte('"')
	}
	b.WriteString("); RETURN NULL; END;")
	return b.String()
}
