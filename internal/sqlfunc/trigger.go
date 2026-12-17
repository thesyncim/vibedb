package sqlfunc

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// Trigger describes a BEFORE row validator. Predicate is the condition for
// raising Message. Bind Columns to the
// target schema and compile Predicate once with the row predicate executor.
// SQL UNKNOWN then takes the same path as FALSE, as in PL/pgSQL IF.
type Trigger struct {
	Predicate string
	Message   string
	Columns   []string
}

// CompileTrigger consumes a decoded PL/pgSQL body. The accepted program
// has one IF ... THEN RAISE EXCEPTION ... END IF followed by RETURN NEW.
// Only NEW field references and literal comparisons reach the row executor.
// In particular an OLD reference cannot accidentally bind to the new row.
func CompileTrigger(body string) (*Trigger, error) {
	p := triggerParser{lexer: lexer{src: body}, columns: make([]string, 0, 2)}
	p.sql.Grow(min(48, len(body)))
	p.advance()
	p.require("BEGIN", "IF")
	p.condition(0)
	p.require("THEN", "RAISE", "EXCEPTION")
	if p.err != nil {
		return nil, p.err
	}
	if p.tok.kind != tokString || !triggerText(p.tok.lit) {
		return nil, p.expected("a literal exception message")
	}
	msg := p.tok.lit
	if strings.Contains(msg, "%") {
		if strings.Contains(strings.ReplaceAll(msg, "%%", ""), "%") {
			return nil, p.expected("a RAISE message without format arguments")
		}
		msg = strings.ReplaceAll(msg, "%%", "%")
	}
	p.advance()
	p.semi()
	p.require("END", "IF")
	p.semi()
	p.require("RETURN", "NEW")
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
	return &Trigger{Predicate: p.sql.String(), Message: msg, Columns: p.columns}, nil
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
	p.sql.WriteByte('"')
	p.sql.WriteString(strings.ReplaceAll(name, `"`, `""`))
	p.sql.WriteByte('"')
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
