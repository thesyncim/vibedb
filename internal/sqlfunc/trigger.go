package sqlfunc

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Trigger is a validated row program. Bind Columns to the source schema
// before compiling any SQL. InsertSQL has one positional argument for each
// entry in Columns. For rewrites Columns starts with the assignment target.
// Body retains the action source for immutable catalog bindings.
type Trigger struct {
	Predicate, Message         string
	RewriteColumn, RewriteExpr string
	InsertTable, InsertSQL     string
	Body                       string
	Columns                    []string
	ReturnNull                 bool
}

// CompileTrigger consumes a decoded PL/pgSQL body. Only NEW field references
// can bind to the proposed row. Each action is a single static statement.
func CompileTrigger(body string) (*Trigger, error) {
	p := triggerParser{lexer: lexer{src: body}, columns: make([]string, 0, 2)}
	p.sql.Grow(min(48, len(body)))
	p.advance()
	p.require("BEGIN")
	if p.err != nil {
		return nil, p.err
	}
	var tr Trigger
	switch {
	case p.tok.isKeyword("NEW"):
		tr.Body = body
		p.rewrite(&tr)
	case p.tok.isKeyword("INSERT"):
		tr.Body = body
		p.insert(&tr)
	default:
		if err := p.validator(&tr); err != nil {
			return nil, err
		}
	}
	p.require("RETURN")
	if tr.InsertSQL != "" && p.tok.isKeyword("NULL") {
		tr.ReturnNull = true
		p.advance()
	} else {
		p.require("NEW")
	}
	p.semi()
	p.require("END")
	if p.tok.kind == tokSemi {
		p.advance()
	}
	if p.err != nil {
		return nil, p.err
	}
	if p.tok.kind != tokEOF {
		return nil, p.expected("end of trigger body")
	}
	tr.Columns = p.columns
	return &tr, nil
}

func (p *triggerParser) validator(tr *Trigger) error {
	p.require("IF")
	p.condition(0)
	p.require("THEN", "RAISE", "EXCEPTION")
	if p.err != nil {
		return p.err
	}
	if p.tok.kind != tokString || !triggerText(p.tok.lit) {
		return p.expected("a literal exception message")
	}
	msg := p.tok.lit
	if strings.Contains(msg, "%") {
		if strings.Contains(strings.ReplaceAll(msg, "%%", ""), "%") {
			return p.expected("a RAISE message without format arguments")
		}
		msg = strings.ReplaceAll(msg, "%%", "%")
	}
	p.advance()
	p.semi()
	p.require("END", "IF")
	p.semi()
	tr.Message, tr.Predicate = msg, p.sql.String()
	return p.err
}

// ValidateTriggerPredicate checks the canonical, already-bound expression
// carried in a replicated table declaration. Only quoted column references
// replace NEW fields. Require the exact output of the trigger compiler.
func ValidateTriggerPredicate(predicate string) ([]string, error) {
	p := triggerParser{lexer: lexer{src: predicate}, bound: true}
	p.sql.Grow(len(predicate))
	p.advance()
	p.condition(0)
	if p.err != nil {
		return nil, p.err
	}
	if p.tok.kind != tokEOF || p.sql.String() != predicate {
		return nil, p.expected("canonical trigger predicate")
	}
	return p.columns, nil
}

type triggerParser struct {
	bound   bool
	lexer   lexer
	tok     token
	err     error
	sql     strings.Builder
	columns []string
}

func (p *triggerParser) advance() {
	if p.err == nil {
		p.tok, p.err = p.lexer.next()
	}
}

func (p *triggerParser) expected(what string) error {
	return fmt.Errorf("%w: expected %s at trigger offset %d", ErrCompile, what, p.tok.start)
}

func (p *triggerParser) require(words ...string) {
	for _, word := range words {
		if p.err != nil {
			return
		}
		if !p.tok.isKeyword(word) {
			p.err = p.expected(word)
			return
		}
		p.advance()
	}
}

func (p *triggerParser) semi() {
	if p.err == nil && p.tok.kind != tokSemi {
		p.err = p.expected("';'")
	}
	p.advance()
}

func triggerText(s string) bool { return utf8.ValidString(s) && strings.IndexByte(s, 0) < 0 }

// Re-emit tokens instead of slicing the body. Comments, quoted identifiers
// and strings may all contain syntactically significant text.
func (p *triggerParser) field() {
	p.readField(false)
}

func (p *triggerParser) readField(parameter bool) {
	if !p.bound {
		p.require("NEW")
		if p.err != nil {
			return
		}
		if p.tok.kind != tokDot {
			p.err = p.expected("'.' after NEW")
			return
		}
		p.advance()
		if p.err != nil {
			return
		}
	} else if !p.tok.quoted {
		p.err = p.expected("quoted column")
		return
	}
	if p.tok.kind != tokIdent || p.tok.lit == "" || !triggerText(p.tok.lit) {
		p.err = p.expected("column name")
		return
	}
	name := p.tok.lit
	if !p.tok.quoted {
		name = strings.ToLower(name)
	}
	p.columns = append(p.columns, name)
	if parameter {
		p.sql.WriteByte('$')
		p.sql.WriteString(strconv.Itoa(len(p.columns)))
	} else {
		p.quotedName(name)
	}
	p.advance()
}

func (p *triggerParser) condition(depth int) {
	if depth > 64 && p.err == nil {
		p.err = p.expected("shallower predicate")
		return
	}
	for p.err == nil {
		if p.tok.isKeyword("NOT") {
			p.sql.WriteString("NOT ")
			p.advance()
		}
		if p.tok.kind == tokLParen {
			p.sql.WriteByte('(')
			p.advance()
			p.condition(depth + 1)
			if p.err != nil {
				return
			}
			if p.tok.kind != tokRParen {
				p.err = p.expected("')'")
				return
			}
			p.sql.WriteByte(')')
			p.advance()
		} else {
			p.field()
			if p.err != nil {
				return
			}
			p.comparison()
		}
		if p.err != nil {
			return
		}
		switch {
		case p.tok.isKeyword("AND"):
			p.sql.WriteString(" AND ")
		case p.tok.isKeyword("OR"):
			p.sql.WriteString(" OR ")
		default:
			return
		}
		p.advance()
	}
}

func (p *triggerParser) comparison() {
	if p.tok.isKeyword("IS") {
		p.advance()
		if p.tok.isKeyword("NOT") {
			p.sql.WriteString(" IS NOT NULL")
			p.advance()
		} else {
			p.sql.WriteString(" IS NULL")
		}
		p.require("NULL")
		return
	}
	switch p.tok.kind {
	case tokEq, tokNeq, tokGt, tokGte, tokLt, tokLte:
		p.sql.WriteByte(' ')
		p.sql.WriteString(p.tok.raw)
		p.sql.WriteByte(' ')
		p.advance()
	default:
		p.err = p.expected("comparison or IS NULL")
		return
	}
	if p.err != nil {
		return
	}
	if p.bound && p.tok.quoted || !p.bound && p.tok.isKeyword("NEW") {
		p.field()
		return
	}
	p.literal()
}

func (p *triggerParser) literal() {
	if p.tok.kind == tokMinus || p.tok.kind == tokPlus {
		if p.tok.kind == tokMinus {
			p.sql.WriteByte('-')
		}
		p.advance()
		if p.err != nil {
			return
		}
		if p.tok.kind != tokInt && p.tok.kind != tokFloat {
			p.err = p.expected("numeric literal")
			return
		}
	}
	switch {
	case p.tok.kind == tokString && triggerText(p.tok.lit):
		p.sql.WriteByte('\'')
		p.sql.WriteString(strings.ReplaceAll(p.tok.lit, "'", "''"))
		p.sql.WriteByte('\'')
	case p.tok.kind == tokInt || p.tok.kind == tokFloat || p.tok.isKeyword("TRUE") || p.tok.isKeyword("FALSE"):
		p.sql.WriteString(p.tok.raw)
	default:
		p.err = p.expected("literal or NEW field")
		return
	}
	p.advance()
}
