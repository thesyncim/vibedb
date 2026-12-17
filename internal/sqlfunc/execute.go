package sqlfunc

import (
	"fmt"
	"strings"
)

// Literal commands can be prepared ahead of time. Other expressions produce
// a command slot that the owner validates and prepares during the call.
// USING expressions run once, in source order, only on the chosen branch.
type executeStmt struct {
	command string
	dynamic exprNode
	using   []exprNode
}

func (*executeStmt) stmtTag() {}

func (p *parser) parseExecute() (stmtNode, error) {
	_, _ = p.l.next()
	expr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	var using []exprNode
	t, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if t.isKeyword("USING") {
		_, _ = p.l.next()
		for {
			arg, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			using = append(using, arg)
			sep, err := p.l.peek()
			if err != nil {
				return nil, err
			}
			if sep.kind != tokComma {
				break
			}
			_, _ = p.l.next()
		}
	}
	if err := p.expectSemi("EXECUTE"); err != nil {
		return nil, err
	}
	return executeCommand(expr, using)
}

func executeCommand(expr exprNode, using []exprNode) (stmtNode, error) {
	switch e := expr.(type) {
	case *litExpr:
		if e.kind == KindText {
			return &executeStmt{command: e.s, using: using}, nil
		}
	case *caseExpr:
		if e.elseExpr == nil {
			break
		}
		fallback, err := executeCommand(e.elseExpr, using)
		if err != nil {
			return nil, err
		}
		choice := &caseStmt{switchExpr: e.switchExpr, hasElse: true, elseStmts: []stmtNode{fallback}}
		for _, w := range e.whens {
			command, err := executeCommand(w.then, using)
			if err != nil {
				return nil, err
			}
			choice.branches = append(choice.branches, caseStmtBranch{conds: []exprNode{w.cond}, stmts: []stmtNode{command}})
		}
		return choice, nil
	}
	return &executeStmt{dynamic: expr, using: using}, nil
}

func (c *compiler) emitExecute(s *executeStmt) error {
	// SQL $n refers to USING, never directly to the procedure parameters.
	// Repeated placeholders share a slot even for volatile expressions.
	var cmdSlot uint32
	if s.dynamic != nil {
		if err := c.emitExpr(s.dynamic); err != nil {
			return err
		}
		cmdSlot = c.allocLocal()
		c.emit(opStoreLocal, cmdSlot, 0)
	}
	slots := make([]int, len(s.using))
	for i, arg := range s.using {
		if err := c.emitExpr(arg); err != nil {
			return err
		}
		slot := c.allocLocal()
		c.emit(opStoreLocal, slot, 0)
		slots[i] = int(slot) + 1
	}
	if s.dynamic != nil {
		// Empty SQL identifies a runtime command. A valid static mutation is
		// never empty. A trigger compiler accepting only INSERT will reject it.
		if err := c.addMutation("", append([]int{int(cmdSlot) + 1}, slots...)); err != nil {
			return err
		}
		c.emit(opMutation, c.mutations, 0)
		c.mutations++
		return nil
	}
	lex := lexer{src: s.command}
	var b strings.Builder
	var order []int
	last := 0
	for first := true; ; first = false {
		t, err := lex.next()
		if err != nil {
			return err
		}
		if first && !t.isKeyword("INSERT") && !t.isKeyword("UPDATE") && !t.isKeyword("DELETE") {
			return &blockError{"0A000", fmt.Errorf("%w: EXECUTE requires one mutation", ErrCompile)}
		}
		if t.kind == tokEOF {
			break
		}
		if t.kind == tokSemi {
			tail, err := lex.next()
			if err != nil {
				return err
			}
			if tail.kind != tokEOF {
				return fmt.Errorf("%w: multiple EXECUTE commands", ErrCompile)
			}
			b.WriteString(s.command[last:t.start])
			last = len(s.command)
			break
		}
		if t.kind != tokParam {
			continue
		}
		if t.paramIdx > len(slots) {
			return &blockError{"42P02", fmt.Errorf("%w: no USING parameter %s", ErrCompile, t.raw)}
		}
		b.WriteString(s.command[last:t.start])
		b.WriteByte('?')
		last = t.end
		order = append(order, slots[t.paramIdx-1])
	}
	b.WriteString(s.command[last:])
	if err := c.addMutation(b.String(), order); err != nil {
		return err
	}
	c.emit(opMutation, c.mutations, 0)
	c.mutations++
	return nil
}
