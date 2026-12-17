package sqlfunc

import "strings"

func (p *triggerParser) quotedName(name string) {
	p.sql.WriteByte('"')
	p.sql.WriteString(strings.ReplaceAll(name, `"`, `""`))
	p.sql.WriteByte('"')
}

func (p *triggerParser) identifier() string {
	if p.err != nil {
		return ""
	}
	if p.tok.kind != tokIdent || p.tok.lit == "" || !triggerText(p.tok.lit) {
		p.err = p.expected("identifier")
		return ""
	}
	name := p.tok.lit
	if !p.tok.quoted {
		name = strings.ToLower(name)
	}
	p.advance()
	return name
}

func (p *triggerParser) punct(kind tokKind, raw string) {
	if p.err != nil {
		return
	}
	if p.tok.kind != kind {
		p.err = p.expected(raw)
		return
	}
	p.sql.WriteString(raw)
	p.advance()
}

func (p *triggerParser) rewrite(tr *Trigger) {
	p.field()
	if p.err != nil {
		return
	}
	tr.RewriteColumn = p.columns[0]
	p.sql.Reset()
	if p.tok.kind != tokAssign && p.tok.kind != tokEq {
		p.err = p.expected("assignment to NEW field")
		return
	}
	p.advance()
	p.expression(0)
	p.semi()
	tr.RewriteExpr = p.sql.String()
}

// Re-emit only scalar arithmetic and concatenation. Preserve grouping and
// leave precedence to the query compiler used for the bound expression.
func (p *triggerParser) expression(depth int) {
	if depth > 64 {
		p.err = p.expected("shallower expression")
		return
	}
	for p.err == nil {
		switch {
		case p.tok.kind == tokLParen:
			p.punct(tokLParen, "(")
			p.expression(depth + 1)
			p.punct(tokRParen, ")")
		case p.tok.isKeyword("LOWER"), p.tok.isKeyword("UPPER"), p.tok.isKeyword("TRIM"),
			p.tok.isKeyword("ABS"), p.tok.isKeyword("COALESCE"):
			variadic := p.tok.isKeyword("COALESCE")
			p.sql.WriteString(strings.ToUpper(p.tok.lit))
			p.advance()
			p.punct(tokLParen, "(")
			p.expression(depth + 1)
			for variadic && p.err == nil && p.tok.kind == tokComma {
				p.punct(tokComma, ", ")
				p.expression(depth + 1)
			}
			p.punct(tokRParen, ")")
		default:
			p.value(false)
		}
		switch p.tok.kind {
		case tokPlus, tokMinus, tokStar, tokSlash, tokPercent, tokConcat:
			p.sql.WriteByte(' ')
			p.sql.WriteString(p.tok.raw)
			p.sql.WriteByte(' ')
			p.advance()
		default:
			return
		}
	}
}

func (p *triggerParser) value(parameter bool) {
	switch {
	case p.tok.isKeyword("NEW"), p.tok.isKeyword("OLD"):
		p.readField(parameter)
	case p.tok.isKeyword("NULL"):
		p.sql.WriteString("NULL")
		p.advance()
	default:
		p.literal()
	}
}

func (p *triggerParser) insert(tr *Trigger) {
	p.require("INSERT", "INTO")
	table := p.identifier()
	if p.tok.kind == tokDot && table == "public" {
		p.advance()
		table = p.identifier()
	}
	tr.InsertTable = table
	p.sql.WriteString("INSERT INTO ")
	p.quotedName(table)
	p.sql.WriteByte(' ')
	p.punct(tokLParen, "(")
	n := 0
	for p.err == nil {
		p.quotedName(p.identifier())
		n++
		if p.tok.kind != tokComma {
			break
		}
		p.punct(tokComma, ", ")
	}
	p.punct(tokRParen, ")")
	if p.err == nil && p.tok.isKeyword("SELECT") {
		p.transitionProjection(tr, n)
		return
	}
	p.require("VALUES")
	p.sql.WriteString(" VALUES ")
	p.punct(tokLParen, "(")
	for i := 0; i < n && p.err == nil; i++ {
		if i > 0 {
			p.punct(tokComma, ", ")
			if p.err != nil {
				return
			}
		}
		if _, ok := (TriggerContext{}).value(p.tok); ok {
			p.sql.WriteString(p.tok.raw)
			p.advance()
		} else {
			p.value(true)
		}
	}
	p.punct(tokRParen, ")")
	p.semi()
	tr.InsertSQL = p.sql.String()
}
