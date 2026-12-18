package sqlfunc

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

// FetchDirection selects one row relative to a procedure-local cursor.
type FetchDirection uint8

const (
	FetchNext FetchDirection = iota
	FetchPrior
	FetchFirst
	FetchLast
	FetchAbsolute
	FetchRelative
	MoveCount // Signed MOVE FORWARD or BACKWARD count.
)

// CursorExecutor owns a call's cursor snapshots. OPEN is an ordinary
// ExecMutation with IntoTargets.Cursor set. CLOSE has an empty target.
// FETCH writes staged slots, including nulls when the cursor is exhausted.
type CursorExecutor interface {
	ExecCursor(context.Context, int, IntoTargets, []Value) (bool, error)
}

func (s *EvalScratch) execCursor(id int, target IntoTargets, locals []Value) (bool, error) {
	host, ok := s.mutation.(CursorExecutor)
	if !ok || s.blockCtx == nil || s.depth != 1 {
		return false, fmt.Errorf("%w: cursor requires a procedure executor", ErrRuntime)
	}
	if err := s.blockCtx.Err(); err != nil {
		return false, err
	}
	return host.ExecCursor(s.blockCtx, id, target, locals)
}

type cursorParam struct {
	name   string
	target castTarget
}

type cursorStmt struct {
	move      bool
	args      []exprNode
	name      string
	open      bool
	query     stmtNode
	direction FetchDirection
	offset    int
	targets   []string
}

func (*cursorStmt) stmtTag() {}

func (p *parser) cursorKeyword(word string) error {
	t, err := p.l.next()
	if err != nil {
		return err
	}
	if !t.isKeyword(word) {
		return fmt.Errorf("%w: expected %s, got %q", ErrCompile, word, t.raw)
	}
	return nil
}

func (p *parser) parseCursorDecl(d declVar) (declVar, error) {
	p.hasCursor = true
	d.typeName = "refcursor"
	t, err := p.l.next()
	if err != nil {
		return d, err
	}
	if t.isKeyword("REFCURSOR") {
		return d, p.expectSemi("refcursor declaration")
	}
	if t.isKeyword("NO") {
		if err = p.cursorKeyword("SCROLL"); err != nil {
			return d, err
		}
		d.noScroll = true
	}
	if !t.isKeyword("CURSOR") {
		if err = p.cursorKeyword("CURSOR"); err != nil {
			return d, err
		}
	}
	next, err := p.l.peek()
	if err != nil {
		return d, err
	}
	if next.kind == tokLParen {
		_, _ = p.l.next()
		for {
			name, err := p.l.next()
			if err != nil || name.kind != tokIdent {
				return d, fmt.Errorf("%w: expected cursor parameter name", ErrCompile)
			}
			for _, arg := range d.cursorArgs {
				if strings.EqualFold(arg.name, name.lit) {
					return d, fmt.Errorf("%w: duplicate cursor parameter %q", ErrCompile, name.lit)
				}
			}
			typ, err := p.parseCastTypeName()
			if err != nil {
				return d, err
			}
			target, err := parseCastTarget(typ)
			if err != nil {
				return d, err
			}
			d.cursorArgs = append(d.cursorArgs, cursorParam{name: strings.ToLower(name.lit), target: target})
			delim, err := p.l.next()
			if err != nil {
				return d, err
			}
			if delim.kind == tokRParen {
				break
			}
			if delim.kind != tokComma {
				return d, fmt.Errorf("%w: expected , or ) after cursor parameter", ErrCompile)
			}
		}
	}
	d.cursorQuery, err = p.cursorQuery(false)
	return d, err
}

func (p *parser) cursorQuery(dynamic bool) (stmtNode, error) {
	if err := p.cursorKeyword("FOR"); err != nil {
		return nil, err
	}
	t, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if dynamic && t.isKeyword("EXECUTE") {
		return p.parseExecuteCommand(true)
	}
	if !t.isKeyword("SELECT") {
		return nil, fmt.Errorf("%w: cursor requires SELECT", ErrCompile)
	}
	return p.parseSQLCommand(true)
}

func (p *parser) cursorOffset() (int, error) {
	n, err := p.l.next()
	if err != nil {
		return 0, err
	}
	sign := 1
	if n.kind == tokMinus || n.kind == tokPlus {
		if n.kind == tokMinus {
			sign = -1
		}
		n, err = p.l.next()
		if err != nil {
			return 0, err
		}
	}
	if n.kind != tokInt {
		return 0, fmt.Errorf("%w: expected integer cursor offset", ErrCompile)
	}
	v, err := strconv.ParseInt(n.raw, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid cursor offset", ErrCompile)
	}
	return sign * int(v), nil
}

func (p *parser) fetchSource(s *cursorStmt, t token) (token, error) {
	var err error
	switch {
	case t.isKeyword("NEXT"):
	case t.isKeyword("PRIOR"):
		s.direction = FetchPrior
	case t.isKeyword("FIRST"):
		s.direction = FetchFirst
	case t.isKeyword("LAST"):
		s.direction = FetchLast
	case t.isKeyword("ABSOLUTE"), t.isKeyword("RELATIVE"):
		s.direction = FetchAbsolute
		if t.isKeyword("RELATIVE") {
			s.direction = FetchRelative
		}
		s.offset, err = p.cursorOffset()
		if err != nil {
			return token{}, err
		}
	case s.move && (t.isKeyword("FORWARD") || t.isKeyword("BACKWARD") || t.isKeyword("ALL") || t.kind == tokInt):
		s.direction = MoveCount
		s.offset = 1
		if t.isKeyword("ALL") {
			s.offset = 1<<31 - 1
		} else if t.kind == tokInt {
			v, e := strconv.ParseInt(t.raw, 10, 32)
			if e != nil {
				return token{}, fmt.Errorf("%w: invalid move count", ErrCompile)
			}
			s.offset = int(v)
		} else {
			next, e := p.l.peek()
			if e != nil {
				return token{}, e
			}
			if next.isKeyword("ALL") {
				_, _ = p.l.next()
				s.offset = 1<<31 - 1
			} else if next.kind == tokInt || next.kind == tokPlus || next.kind == tokMinus {
				s.offset, err = p.cursorOffset()
				if err != nil {
					return token{}, err
				}
			}
			if t.isKeyword("BACKWARD") {
				s.offset = -s.offset
			}
		}
	case t.isKeyword("FROM"), t.isKeyword("IN"):
		return p.l.next()
	default:
		return t, nil
	}
	t, err = p.l.next()
	if err == nil && (t.isKeyword("FROM") || t.isKeyword("IN")) {
		return p.l.next()
	}
	return t, err
}

func (p *parser) parseCursorStmt() (stmtNode, error) {
	verb, _ := p.l.next()
	t, err := p.l.next()
	if err != nil {
		return nil, err
	}
	s := &cursorStmt{open: verb.isKeyword("OPEN"), move: verb.isKeyword("MOVE")}
	if s.move || verb.isKeyword("FETCH") {
		t, err = p.fetchSource(s, t)
		if err != nil {
			return nil, err
		}
	}
	if t.kind != tokIdent {
		return nil, fmt.Errorf("%w: expected cursor name", ErrCompile)
	}
	s.name = strings.ToLower(t.lit)
	switch {
	case s.open:
		next, e := p.l.peek()
		if e != nil {
			return nil, e
		}
		if next.kind == tokLParen {
			_, _ = p.l.next()
			s.args, err = p.parseCallArgs()
			if err != nil {
				return nil, err
			}
			return s, p.expectSemi(verb.raw)
		}
		if next.isKeyword("SCROLL") {
			_, _ = p.l.next()
		}
		if next.kind != tokSemi {
			s.query, err = p.cursorQuery(true)
			return s, err
		}
	case verb.isKeyword("FETCH"):
		if err = p.cursorKeyword("INTO"); err != nil {
			return nil, err
		}
		var spec mutationStmt
		if err = p.parseStaticTargets(&spec, &t); err != nil {
			return nil, err
		}
		if spec.strict {
			return nil, fmt.Errorf("%w: FETCH does not accept STRICT", ErrCompile)
		}
		s.targets = spec.targets
	}
	return s, p.expectSemi(verb.raw)
}

func (c *compiler) emitCursor(s *cursorStmt) error {
	b, ok := c.lookupLocal(s.name)
	if !ok || b.cursor == nil {
		return fmt.Errorf("%w: %q is not a cursor", ErrCompile, s.name)
	}
	id := b.slot + 1
	if s.open {
		q := s.query
		if q == nil {
			q = b.cursor.cursorQuery
		} else if b.cursor.cursorQuery != nil {
			return fmt.Errorf("%w: cursor already has a query", ErrCompile)
		}
		if q == nil {
			return fmt.Errorf("%w: expected FOR query on unbound cursor", ErrCompile)
		}
		params := b.cursor.cursorArgs
		if len(s.args) != len(params) {
			return fmt.Errorf("%w: cursor %q expects %d arguments, got %d", ErrCompile, s.name, len(params), len(s.args))
		}
		if len(params) > 0 {
			// Evaluate all OPEN arguments in the caller scope before exposing the
			// parameter names to the bound SELECT. They never enter the SQL text.
			first := c.fn.numLocals
			for range params {
				c.allocLocal()
			}
			for i, arg := range s.args {
				if err := c.emitExpr(arg); err != nil {
					return err
				}
				c.emit(opCast, uint32(params[i].target), 0)
				c.emit(opStoreLocal, uint32(first+i), 0)
			}
			c.pushScope()
			defer c.popScope()
			for i, param := range params {
				c.scopes[len(c.scopes)-1][param.name] = localBinding{slot: uint32(first + i), isConst: true, cursorArg: true}
			}
		}
		index := c.mutations
		if err := c.emitStmt(q); err != nil {
			return err
		}
		if c.fn.into == nil {
			c.fn.into = make(map[uint32]IntoTargets)
		}
		c.fn.into[index] = IntoTargets{Cursor: int(id)}
		return nil
	}
	if !s.move && len(s.targets) == 0 {
		c.emit(opCursor, id, 0)
		return nil
	}
	if b.cursor.noScroll && s.direction != FetchNext && !(s.direction == MoveCount && s.offset > 0) {
		return fmt.Errorf("%w: NO SCROLL requires NEXT", ErrUnsupportedBlock)
	}
	// Reserve the high end of the INTO namespace for FETCH assignments.
	// They have no SQL plan and do not consume a mutation index.
	index := ^uint32(len(c.fn.code))
	c.emit(opCursor, id, index)
	c.emit(opStoreLocal, c.foundSlot, 0)
	if err := c.emitAssignment(index, s.targets, false, false); err != nil {
		return err
	}
	if c.fn.into == nil {
		c.fn.into = make(map[uint32]IntoTargets)
	}
	target := c.fn.into[index]
	target.Move = s.move
	target.Direction, target.Offset = s.direction, s.offset
	c.fn.into[index] = target
	return nil
}
