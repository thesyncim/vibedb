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
	targets []string
	strict  bool
}

func (*executeStmt) stmtTag() {}

func (p *parser) parseExecute() (stmtNode, error) {
	return p.parseExecuteCommand(false)
}
func (p *parser) parseExecuteCommand(cursor bool) (stmtNode, error) {
	_, _ = p.l.next()
	expr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	var using []exprNode
	var targets []string
	var strict bool
	for {
		t, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		switch {
		case !cursor && t.isKeyword("INTO") && targets == nil:
			_, _ = p.l.next()
			for {
				name, err := p.l.next()
				if err != nil {
					return nil, err
				}
				if targets == nil && name.isKeyword("STRICT") {
					strict = true
					name, err = p.l.next()
					if err != nil {
						return nil, err
					}
				}
				if name.kind != tokIdent {
					return nil, fmt.Errorf("%w: expected EXECUTE INTO target", ErrCompile)
				}
				targets = append(targets, p.names.lower(name.lit))
				sep, err := p.l.peek()
				if err != nil {
					return nil, err
				}
				if sep.kind != tokComma {
					break
				}
				_, _ = p.l.next()
			}
		case t.isKeyword("USING") && using == nil:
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
		default:
			if err := p.expectSemi("EXECUTE"); err != nil {
				return nil, err
			}
			if cursor || len(targets) > 0 {
				return &executeStmt{dynamic: expr, targets: targets, strict: strict, using: using}, nil
			}
			return executeCommand(expr, using)
		}
	}
}

func isLiteralDDL(cmd string) bool {
	l := lexer{src: cmd}
	t, err := l.next()
	if err != nil {
		return false
	}
	return t.isKeyword("CREATE") || t.isKeyword("DROP") || t.isKeyword("ALTER") || t.isKeyword("TRUNCATE")
}

func executeCommand(expr exprNode, using []exprNode) (stmtNode, error) {
	switch e := expr.(type) {
	case *litExpr:
		if e.kind == KindText && !isLiteralDDL(e.s) {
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
	dynamic := s.dynamic
	if dynamic == nil && c.hasDynamic {
		dynamic = &litExpr{kind: KindText, s: s.command}
	}
	var cmdSlot uint32
	if dynamic != nil {
		c.hasDynamic = true
		if err := c.emitExpr(dynamic); err != nil {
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
	if dynamic != nil {
		// Empty SQL identifies a runtime command. A valid static mutation is
		// never empty. A trigger compiler accepting only INSERT will reject it.
		if err := c.addMutation("", append([]int{int(cmdSlot) + 1}, slots...)); err != nil {
			return err
		}
		return c.emitInto(s.targets, s.strict, false)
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

// emitInto shares one result-assignment program across static and dynamic SQL.
func (c *compiler) emitInto(targets []string, strict, single bool) error {
	index := c.mutations
	c.emit(opMutation, index, 0)
	c.mutations++
	return c.emitAssignment(index, targets, strict, single)
}

func (c *compiler) emitAssignment(index uint32, targets []string, strict, single bool) error {
	if len(targets) > 0 {
		// Stage result fields separately, then assign through the ordinary
		// PL/pgSQL casts and NOT NULL checks after cardinality validation.
		for _, name := range targets {
			if b, ok := c.lookupLocal(name); ok && b.record != nil {
				if len(targets) != 1 {
					return fmt.Errorf("%w: record must be the only INTO target", ErrCompile)
				}
				c.fn.setInto(index, IntoTargets{Count: 1, Strict: strict, Single: single, record: b.record})
				c.emit(opRecordApply, index, b.slot)
				return nil
			}
		}
		first := c.fn.numLocals
		for range targets {
			c.allocLocal()
		}
		c.fn.setInto(index, IntoTargets{First: first, Count: len(targets), Strict: strict, Single: single})
		for i, name := range targets {
			b, ok := c.lookupLocal(name)
			if !ok || b.isConst {
				return fmt.Errorf("%w: INTO requires a writable variable, got %q", ErrCompile, name)
			}
			c.emit(opLoadLocal, uint32(first+i), 0)
			c.storeBinding(b)
		}
	}
	return nil
}

// IntoTargets identifies the temporary VM slots populated by an EXECUTE
// callback. First is zero-based, unlike SQL positional parameters.
type IntoTargets struct {
	Move         bool
	Direction    FetchDirection
	Offset       int
	Cursor       int
	record       *recordLayout
	First, Count int
	Strict       bool
	Single       bool // Static DML RETURNING rejects multiple rows even without STRICT.
}

func (fn *CompiledFunc) IntoTargets(index int) IntoTargets {
	return fn.lookupInto(uint32(index))
}
