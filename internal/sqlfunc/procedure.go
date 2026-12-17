package sqlfunc

import (
	"context"
	"fmt"
	"strings"
)

// CompileProcedure enables DML only in a void procedure. The owner
// validates and prepares static statements once. An empty command marks
// dynamic SQL with the command slot followed by USING slots. The order contains
// one-based local slot numbers, including slots for loop variables.
func CompileProcedure(spec FuncSpec, add func(string, []int) error) (*CompiledFunc, error) {
	norm, err := spec.Normalized()
	if err != nil {
		return nil, err
	}
	if norm.ReturnType != "void" || norm.Language != "plpgsql" || add == nil {
		return nil, fmt.Errorf("%w: expected a PL/pgSQL procedure", ErrCompile)
	}
	return compileProgram(norm, add)
}

// MutationExecutor runs one prepared statement in the caller's transaction.
// The frame is borrowed and scoped to this callback. Only INTO result
// slots may be written by the executor.
type MutationExecutor interface {
	ExecMutation(context.Context, int, []Value) error
}

func (fn *CompiledFunc) EvalProcedure(ctx context.Context, args []Value, scratch *EvalScratch, exec MutationExecutor) error {
	if scratch == nil {
		scratch = NewEvalScratch()
	}
	scratch.mutation = exec
	defer func() { scratch.mutation = nil }()
	return fn.EvalBlockArgs(ctx, args, scratch)
}

func (s *EvalScratch) execMutation(index uint32, locals []Value) error {
	if s.mutation == nil || s.blockCtx == nil || s.depth != 1 {
		return fmt.Errorf("%w: procedure requires a transaction", ErrRuntime)
	}
	if err := s.blockCtx.Err(); err != nil {
		return err
	}
	return s.mutation.ExecMutation(s.blockCtx, int(index), locals)
}

type mutationStmt struct {
	src    string
	tokens []token
}

func (*mutationStmt) stmtTag() {}

func (p *parser) parseMutation() (stmtNode, error) {
	stmt := &mutationStmt{}
	for {
		t, err := p.l.next()
		if err != nil {
			return nil, err
		}
		switch t.kind {
		case tokEOF:
			return nil, fmt.Errorf("%w: expected ; after SQL mutation", ErrCompile)
		case tokSemi:
			stmt.src = p.l.src[stmt.tokens[0].start:t.start]
			return stmt, nil
		default:
			stmt.tokens = append(stmt.tokens, t)
		}
	}
}

// Only the statement shape reaches the SQL parser. Never interpolate a value
// into the SQL text. INSERT VALUES has no target-row namespace, so local
// names there are unambiguous. In row expressions use positional arguments
// and reject unqualified variable/column collisions.
func (c *compiler) emitMutation(s *mutationStmt) error {
	tokens := s.tokens
	base := tokens[0].start
	insert := tokens[0].isKeyword("INSERT")
	var b strings.Builder
	var order []int
	last := 0
	values := false
	rowExpr := false
	for i, t := range tokens {
		slot := 0
		switch {
		case t.kind == tokParam:
			if t.paramIdx > c.numParam {
				return &blockError{"42P02", fmt.Errorf("%w: no parameter %s", ErrCompile, t.raw)}
			}
			slot = t.paramIdx
		case t.kind != tokIdent || t.quoted:
			continue
		case insert && t.isKeyword("VALUES"):
			values = true
			continue
		case t.isKeyword("WHERE") || t.isKeyword("SET") || t.isKeyword("SELECT") || t.isKeyword("ON") || t.isKeyword("RETURNING"):
			rowExpr = true
			values = false
			continue
		default:
			if !rowExpr && !values || i > 0 && (tokens[i-1].kind == tokDot || tokens[i-1].kind == tokColonCast) ||
				i+1 < len(tokens) && (tokens[i+1].kind == tokDot || tokens[i+1].kind == tokLParen) {
				continue
			}
			local, ok := c.lookupLocal(strings.ToLower(t.lit))
			if !ok {
				continue
			}
			if !values {
				return &blockError{"42702", fmt.Errorf("%w: ambiguous reference %q in row expression, use positional parameters and qualify columns", ErrCompile, t.raw)}
			}
			slot = int(local.slot) + 1
		}
		b.WriteString(s.src[last : t.start-base])
		b.WriteByte('?')
		last = t.end - base
		order = append(order, slot)
	}
	sql := s.src
	if last > 0 {
		b.WriteString(s.src[last:])
		sql = b.String()
	}
	if err := c.addMutation(sql, order); err != nil {
		return err
	}
	c.emit(opMutation, c.mutations, 0)
	c.mutations++
	return nil
}
