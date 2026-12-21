package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// joinOnScalarEntry maps one authored computed/scalar ON leaf expression to
// its compiled predicate root inside the stage's reusable statementScalar.
type joinOnScalarEntry struct {
	expr    *sqlast.Expr
	predIdx int32
}

type joinOnScalarDep struct {
	ast      *sqlast.PathExpr
	prepared relationJoinPath
}

// joinOnScalarProgram evaluates computed scalar expressions in JOIN ON
// conditions (e.g. `ON upper(d.short_code) = c.dst_code`,
// `ON df.id = COALESCE(a.parent_id, a.id)`, `ON x::text ILIKE '%pat%'`,
// `ON upper(x) = ANY($1)`) during pair formation so INNER, LEFT, RIGHT, and
// FULL outer joins preserve exact PostgreSQL null-extension semantics.
//
// It reuses statementScalar's own compiled evaluator over a 1-row synthetic
// Result whose cells are refilled in-place per pair, avoiding per-pair heap
// allocations on warm execution.
type joinOnScalarProgram struct {
	scalar    statementScalar
	deps      []joinOnScalarDep
	entries   []joinOnScalarEntry
	rowResult Result
	depText   []byte
	evalArena []byte
	aggBudget aggregateBudget
	// aggLimit bounds one pair's exact-decimal arithmetic: the statement's
	// AggregateBytes (runStage sets it).
	aggLimit int64
	bound    bool
}

func isJoinOnScalarExpr(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	switch expr.Kind {
	case sqlast.ExprScalarCompare, sqlast.ExprScalarIsNull, sqlast.ExprScalarTruth:
		return true
	case sqlast.ExprArrayQuant:
		return true
	case sqlast.ExprLike:
		return expr.ScalarLeft != nil || expr.ScalarRight != nil
	case sqlast.ExprContains:
		return len(expr.List) > 0
	default:
		return false
	}
}

func (j *statementRelationJoin) prepareJoinOnScalarExpr(
	expr *sqlast.Expr,
	stage *relationJoinStage,
) (bool, error) {
	if !isJoinOnScalarExpr(expr) {
		return false, nil
	}
	if stage.onScalars == nil {
		stage.onScalars = new(joinOnScalarProgram)
	}
	prog := stage.onScalars
	prevDeps := len(prog.scalar.deps)
	predIdx, err := prog.scalar.compileCasePredicate(j.owner, expr)
	if err != nil {
		return true, err
	}
	for i := prevDeps; i < len(prog.scalar.deps); i++ {
		depPath := prog.scalar.deps[i].path
		prepared, err := j.preparePath(depPath)
		if err != nil {
			return true, err
		}
		prog.deps = append(prog.deps, joinOnScalarDep{
			ast:      depPath,
			prepared: prepared,
		})
		prog.rowResult.Columns = append(prog.rowResult.Columns, ResultColumn{
			Cells: make([]Cell, 1),
		})
	}
	prog.rowResult.RowCount = 1
	prog.entries = append(prog.entries, joinOnScalarEntry{
		expr:    expr,
		predIdx: predIdx,
	})
	return true, nil
}

func (p *joinOnScalarProgram) bind(owner *Statement, args []any) error {
	if p == nil || p.bound {
		return nil
	}
	r := &p.scalar
	for i := range r.nodes {
		node := &r.nodes[i]
		if node.kind == statementScalarFunc {
			if node.compiledRegex == nil {
				node.boundRegex = r.precompileBoundRegexFunc(node.funcName, node.funcArgs)
			}
			continue
		}
		if node.kind != statementScalarLiteral {
			continue
		}
		if node.arrayParam {
			var rawArg any
			switch node.operand.Kind {
			case sqlast.OperandParam:
				if node.operand.Ordinal < 0 || node.operand.Ordinal >= len(args) {
					return fmt.Errorf("query: ON placeholder ordinal is out of range")
				}
				rawArg = args[node.operand.Ordinal]
			case sqlast.OperandString:
				rawArg = node.operand.Text
			case sqlast.OperandNull:
				node.boundArray = node.boundArray[:0]
				node.boundArrayHasNull = false
				node.boundArrayIsNull = true
				node.known = false
				continue
			default:
				return fmt.Errorf("%w: ANY/ALL array operand must be an array parameter or literal", ErrParameterType)
			}
			var comp *compiler
			if owner != nil {
				comp = &owner.c
			}
			parsed, hasNull, isNull, err := parseArrayParamScalars(node.boundArray, comp, rawArg)
			if err != nil {
				return err
			}
			node.boundArray = parsed
			node.boundArrayHasNull = hasNull
			node.boundArrayIsNull = isNull
			node.known = !isNull
			continue
		}
		var (
			val   any
			known bool
			err   error
		)
		if owner != nil {
			val, known, err = owner.operand(node.operand, args)
		} else {
			var tmp Statement
			val, known, err = tmp.operand(node.operand, args)
		}
		if err != nil {
			return err
		}
		node.known = known
		if !known {
			node.bound = scalar{kind: kindNull}
			continue
		}
		var lit literal
		if owner != nil {
			lit, err = owner.c.makeLiteral(val)
		} else {
			var tmp compiler
			lit, err = tmp.makeLiteral(val)
		}
		if err != nil {
			return err
		}
		node.bound = classifyLiteral(lit)
	}
	p.bound = true
	return nil
}

func (p *joinOnScalarProgram) resetBind() {
	if p == nil {
		return
	}
	p.bound = false
	p.depText = resetOrDropSlice(p.depText, 1)
	p.evalArena = resetOrDropSlice(p.evalArena, 1)
}

func (p *joinOnScalarProgram) release() {
	if p == nil {
		return
	}
	p.scalar = statementScalar{}
	p.deps = nil
	p.entries = nil
	p.rowResult = Result{}
	p.depText = nil
	p.evalArena = nil
	p.bound = false
}

func (j *statementRelationJoin) evalJoinOnScalarExpr(
	stage *relationJoinStage,
	expr *sqlast.Expr,
	left, right *relationSpool,
	lrow, rrow int,
	args []any,
) (bool, tri, error) {
	prog := stage.onScalars
	if prog == nil {
		return false, triFalse, nil
	}
	predIdx := int32(-1)
	for i := range prog.entries {
		if prog.entries[i].expr == expr {
			predIdx = prog.entries[i].predIdx
			break
		}
	}
	if predIdx < 0 {
		return false, triFalse, nil
	}
	if !prog.bound {
		if err := prog.bind(j.owner, args); err != nil {
			return true, triFalse, err
		}
	}
	prog.depText = prog.depText[:0]
	prog.evalArena = prog.evalArena[:0]
	prog.aggBudget.begin(prog.aggLimit)
	for i := range prog.deps {
		dep := &prog.deps[i]
		prepared := dep.prepared
		var val scalar
		var err error
		if dep.ast.MergedUsing == 0 && prepared.source == stage.index {
			prepared.column -= stage.rightOffset
			val, err = relationJoinPathScalar(right, rrow, prepared, &prog.depText)
		} else {
			val, err = relationJoinPathScalar(left, lrow, prepared, &prog.depText)
		}
		if err != nil {
			return true, triFalse, err
		}
		prog.rowResult.Columns[i].Cells[0] = scalarToJoinOnCell(val)
	}
	val, err := prog.scalar.evalCasePredicate(
		&prog.rowResult, 0, predIdx, &prog.evalArena,
		&prog.aggBudget, nil, nil, nil,
	)
	return true, val, err
}

func scalarToJoinOnCell(v scalar) Cell {
	switch v.kind {
	case kindNull:
		return nullCell()
	case kindBool:
		if v.bval {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
		return Cell{kind: TypeBool, raw: falseBytes}
	case kindNumber:
		c := Cell{kind: TypeNumber, raw: v.num}
		if v.isInt {
			c.flag = cellInteger
			c.word = uint64(v.ival)
		}
		return c
	case kindString:
		return Cell{kind: TypeString, text: v.sval, raw: v.raw}
	default:
		return Cell{kind: TypeJSON, raw: v.raw}
	}
}
