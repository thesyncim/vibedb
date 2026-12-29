package sqlfunc

import "strings"

// TriggerStep is a forward-only instruction. A predicate jumps on false
// or NULL. A nonzero jump without a predicate skips later branches.
type TriggerStep struct {
	Action, Predicate *Trigger
	Jump              int
	Message           string
}

func compileTriggerBlock(body string) (*Trigger, error) {
	simple, err := parseTriggerImages(body, false)
	if err == nil {
		return simple, nil
	}
	p := triggerParser{lexer: lexer{src: body}}
	tr := &Trigger{Body: body}
	p.advance()
	if p.tok.isKeyword("DECLARE") || hasTriggerHandler(body) || hasTriggerExecute(body) {
		return compileTriggerVM(body)
	}
	p.require("BEGIN")
	if p.tok.isKeyword("FOR") || p.tok.isKeyword("BEGIN") {
		return compileTriggerVM(body)
	}
	p.triggerBlock(tr, 0)
	if p.err != nil {
		return nil, p.err
	}
	if tr.InsertTable != "" && tr.RewriteColumn != "" {
		return nil, p.expected("a BEFORE or AFTER program")
	}
	p.require("RETURN")
	switch {
	case p.tok.isKeyword("NULL") && tr.RewriteColumn == "":
		tr.ReturnNull = true
		p.advance()
	case p.tok.isKeyword("OLD") && tr.RewriteColumn == "":
		tr.ReturnOld = true
		p.advance()
	default:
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
	return tr, nil
}

func (p *triggerParser) triggerBlock(tr *Trigger, depth int) {
	if depth > 64 {
		p.err = p.expected("shallower trigger block")
		return
	}
	start := len(tr.Steps)
	for p.err == nil && !p.tok.isKeyword("END") && !p.tok.isKeyword("ELSIF") && !p.tok.isKeyword("ELSE") && !p.tok.isKeyword("RETURN") {
		switch {
		case p.tok.isKeyword("IF"):
			p.triggerBranches(tr, depth+1)
		case p.tok.isKeyword("RAISE"):
			p.require("RAISE", "EXCEPTION")
			if p.err != nil {
				return
			}
			if p.tok.kind != tokString || !triggerText(p.tok.lit) || strings.Contains(strings.ReplaceAll(p.tok.lit, "%%", ""), "%") {
				p.err = p.expected("literal RAISE message")
				return
			}
			tr.Steps = append(tr.Steps, TriggerStep{Message: strings.ReplaceAll(p.tok.lit, "%%", "%")})
			p.advance()
			p.semi()
		case p.tok.isKeyword("INSERT"), p.tok.isKeyword("NEW"):
			raw := p.triggerFragment(false)
			if p.err != nil {
				return
			}
			p.semi()
			action, err := parseTriggerImages("BEGIN "+raw+"; RETURN NEW; END;", false)
			if err != nil {
				p.err = err
				return
			}
			if action.Transition != "" {
				p.err = p.expected("standalone transition projection")
				return
			}
			tr.includeAction(action)
			tr.Steps = append(tr.Steps, TriggerStep{Action: action})
		default:
			p.err = p.expected("assignment, INSERT, RAISE or IF")
		}
	}
	if p.err == nil && start == len(tr.Steps) {
		p.err = p.expected("trigger action")
	}
}

// Token boundaries keep semicolons and THEN inside literals and comments
// from terminating the expression. Each fragment goes through the same
// restricted compiler as the corresponding standalone action.
func (p *triggerParser) triggerFragment(predicate bool) string {
	start := p.tok.start
	for p.err == nil && p.tok.kind != tokEOF && p.tok.kind != tokSemi && !(predicate && p.tok.isKeyword("THEN")) {
		p.advance()
	}
	if p.err != nil {
		return ""
	}
	return p.lexer.src[start:p.tok.start]
}

func (tr *Trigger) includeAction(a *Trigger) {
	if tr.InsertTable == "" {
		tr.InsertTable = a.InsertTable
	}
	if tr.RewriteColumn == "" {
		tr.RewriteColumn = a.RewriteColumn
	}
	tr.Columns = append(tr.Columns, a.Columns...)
	tr.UsesOld = tr.UsesOld || a.UsesOld
}

func (p *triggerParser) triggerBranches(tr *Trigger, depth int) {
	var exits []int
	for p.err == nil {
		p.advance()
		raw := p.triggerFragment(true)
		p.require("THEN")
		if p.err != nil {
			return
		}
		predicate, err := parseTriggerImages("BEGIN IF "+raw+" THEN RAISE EXCEPTION ''; END IF; RETURN NEW; END;", false)
		if err != nil {
			p.err = err
			return
		}
		tr.includeAction(predicate)
		test := len(tr.Steps)
		tr.Steps = append(tr.Steps, TriggerStep{Predicate: predicate})
		p.triggerBlock(tr, depth)
		if p.err != nil {
			return
		}
		if p.tok.isKeyword("ELSIF") || p.tok.isKeyword("ELSE") {
			exits = append(exits, len(tr.Steps))
			tr.Steps = append(tr.Steps, TriggerStep{})
		}
		tr.Steps[test].Jump = len(tr.Steps)
		if p.tok.isKeyword("ELSIF") {
			continue
		}
		if p.tok.isKeyword("ELSE") {
			p.advance()
			p.triggerBlock(tr, depth)
		}
		p.require("END", "IF")
		p.semi()
		for _, i := range exits {
			tr.Steps[i].Jump = len(tr.Steps)
		}
		return
	}
}
