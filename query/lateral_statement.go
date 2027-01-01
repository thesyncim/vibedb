package query

import (
	"fmt"
	"math"
	"reflect"
	"regexp"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// LateralBindingValueError reports a captured value that the SQL literal
// compiler cannot represent without changing its type.
type LateralBindingValueError struct {
	Binding int
	Pos     int
	Kind    ValueType
}

func (e *LateralBindingValueError) Error() string {
	return fmt.Sprintf("query: LATERAL binding %d at byte %d has non-scalar type %v", e.Binding+1, e.Pos, e.Kind)
}

func (e *LateralBindingValueError) Position() int {
	if e == nil {
		return 0
	}
	return e.Pos
}

// statementLateral is the prepared adapter between SQL's correlation sidecar
// and the relation-join pipeline. It owns no state on ordinary statements.
type statementLateral struct {
	spec         *sqlast.LateralSpec
	params       int
	bindings     []relationJoinPath
	bindingAST   []sqlast.PathExpr
	args         []any
	slots        []lateralBindingSlot
	values       []scalar
	argUse       []bool
	argParamIdx  []int
	hasSynthArgs bool
	bindingUse   []bool
	inherited    []lateralInheritedBinding
	bindingReady bool
	correlation  statementCorrelationPlan
	childEpoch   uint64

	outputs      []lateralOutput
	names        []string
	schema       []OutputColumn
	localOutputs int
	gates        []lateralGateExpr
	gateParam    int
	group        lateralGroupProgram

	rights        []relationSpool
	active        []int64
	workspace     int64
	bindingActive int64
	evaluations   uint64
}

type lateralBindingSlot struct {
	lookup []byte
	b      bool
	s      string
	n      Number
	value  scalar
}

type lateralOutput struct {
	local   int
	binding int
	agg     sqlast.AggKind
	order   ExtremeOrder
}

type lateralGateExpr struct {
	kind        sqlast.ExprKind
	op          sqlast.CmpOp
	negated     bool
	insensitive bool
	left        int
	right       int
	value       sqlast.Operand
	list        []sqlast.Operand
	kids        []lateralGateExpr
	re          *regexp.Regexp
}

func (l *statementLateral) gatesPass(join *statementRelationJoin, cancel *CancelFlag) (bool, error) {
	for i := range l.gates {
		if err := cancel.checkpoint(i); err != nil {
			return false, err
		}
		value, err := l.evalGate(join, &l.gates[i], cancel)
		if err != nil {
			return false, err
		}
		if value != triTrue {
			return false, nil
		}
	}
	return true, cancel.err()
}

func lateralTriInit(kind sqlast.ExprKind) (out, short tri) {
	if kind == sqlast.ExprOr {
		return triFalse, triTrue
	}
	return triTrue, triFalse
}

func (l *statementLateral) evalCompareLiteral(
	join *statementRelationJoin, cell scalar, op sqlast.CmpOp, operand sqlast.Operand,
) (tri, error) {
	literal, known, err := join.joinOperand(operand, l.args)
	if err != nil {
		return triFalse, err
	}
	return compareTri(cell, havingLit{value: literal, known: known}, Op(op)), nil
}

func (l *statementLateral) evalBetween(
	join *statementRelationJoin, cell scalar, list []sqlast.Operand, label string,
) (tri, error) {
	if len(list) != 2 {
		return triFalse, fmt.Errorf("query: invalid %s BETWEEN", label)
	}
	lo, err := l.evalCompareLiteral(join, cell, sqlast.OpGe, list[0])
	if err != nil {
		return triFalse, err
	}
	hi, err := l.evalCompareLiteral(join, cell, sqlast.OpLe, list[1])
	if err != nil {
		return triFalse, err
	}
	return andTri(lo, hi), nil
}

func (l *statementLateral) evalIn(
	join *statementRelationJoin, cell scalar, list []sqlast.Operand, cancel *CancelFlag,
) (tri, error) {
	if cell.kind == kindNull {
		return triUnknown, nil
	}
	value := triFalse
	for i := range list {
		if err := cancel.checkpoint(i); err != nil {
			return triFalse, err
		}
		literal, known, err := join.joinOperand(list[i], l.args)
		if err != nil {
			return triFalse, err
		}
		if !known {
			if value == triFalse {
				value = triUnknown
			}
			continue
		}
		if compareScalar(cell, literal) == 0 {
			return triTrue, nil
		}
	}
	return value, nil
}

func (l *statementLateral) evalLateralCommonLeaf(
	join *statementRelationJoin, kind sqlast.ExprKind, op sqlast.CmpOp, negated bool,
	cell scalar, value sqlast.Operand, list []sqlast.Operand, label string, cancel *CancelFlag,
) (tri, error) {
	var (
		out tri
		err error
	)
	switch kind {
	case sqlast.ExprIsNull:
		out = boolTri(cell.kind == kindNull)
	case sqlast.ExprCompare:
		out, err = l.evalCompareLiteral(join, cell, op, value)
	case sqlast.ExprBetween:
		out, err = l.evalBetween(join, cell, list, label)
	case sqlast.ExprIn:
		out, err = l.evalIn(join, cell, list, cancel)
	default:
		return triFalse, fmt.Errorf("query: unsupported %s kind %d", label, kind)
	}
	if err != nil {
		return triFalse, err
	}
	if negated {
		out = notTri(out)
	}
	return out, cancel.err()
}

func (l *statementLateral) evalGate(join *statementRelationJoin, gate *lateralGateExpr, cancel *CancelFlag) (tri, error) {
	switch gate.kind {
	case sqlast.ExprAnd, sqlast.ExprOr:
		out, short := lateralTriInit(gate.kind)
		for i := range gate.kids {
			if err := cancel.checkpoint(i); err != nil {
				return triFalse, err
			}
			value, err := l.evalGate(join, &gate.kids[i], cancel)
			if err != nil || value == short {
				return value, err
			}
			if value == triUnknown {
				out = triUnknown
			}
		}
		return out, nil
	case sqlast.ExprNot:
		if len(gate.kids) != 1 {
			return triFalse, fmt.Errorf("query: invalid prepared LATERAL NOT gate")
		}
		value, err := l.evalGate(join, &gate.kids[0], cancel)
		return notTri(value), err
	}
	if gate.left < 0 || gate.left >= len(l.slots) {
		return triFalse, fmt.Errorf("query: invalid prepared LATERAL gate binding")
	}
	cell := l.slots[gate.left].value
	if gate.kind == sqlast.ExprIsNull || gate.kind == sqlast.ExprBetween || gate.kind == sqlast.ExprIn ||
		(gate.kind == sqlast.ExprCompare && gate.right < 0) {
		return l.evalLateralCommonLeaf(join, gate.kind, gate.op, gate.negated, cell, gate.value, gate.list, "prepared LATERAL", cancel)
	}
	var (
		value tri
		err   error
	)
	switch gate.kind {
	case sqlast.ExprCompare:
		if gate.right >= len(l.slots) {
			return triFalse, fmt.Errorf("query: invalid prepared LATERAL right gate binding")
		}
		if value, err = compareSQLPathScalars(gate.value.Pos, cell, Op(gate.op), l.slots[gate.right].value); err != nil {
			return triFalse, err
		}
	case sqlast.ExprIsMissing:
		value = boolTri(cell.kind == kindNull && len(cell.raw) == 0)
	case sqlast.ExprLike, sqlast.ExprRegex:
		if gate.kind == sqlast.ExprRegex && gate.re != nil {
			if cell.kind == kindNull {
				value = triUnknown
				break
			}
			value = boolTri(cell.kind == kindString && gate.re.MatchString(cell.sval))
			break
		}
		pattern, known, err := l.evalGatePattern(join, gate.value, cell, gate.kind)
		if err != nil {
			return triFalse, err
		}
		if !known {
			value = triUnknown
			break
		}
		if gate.kind == sqlast.ExprLike {
			if err := validateLikePattern(pattern); err != nil {
				return triFalse, fmt.Errorf("query: invalid LATERAL gate LIKE pattern: %w", err)
			}
			value = boolTri(cell.kind == kindString && likeMatch(pattern, cell.sval, gate.insensitive))
		} else {
			flags := ""
			if gate.insensitive {
				flags = "i"
			}
			re, err := cachedPGRegexp(pattern, flags)
			if err != nil {
				return triFalse, fmt.Errorf("query: invalid LATERAL gate regex pattern: %w", err)
			}
			value = boolTri(cell.kind == kindString && re.MatchString(cell.sval))
		}
	default:
		return triFalse, fmt.Errorf("query: unsupported prepared LATERAL gate kind %d", gate.kind)
	}
	if gate.negated {
		value = notTri(value)
	}
	return value, cancel.err()
}

func (l *statementLateral) evalGatePattern(
	join *statementRelationJoin, operand sqlast.Operand, cell scalar, kind sqlast.ExprKind,
) (string, bool, error) {
	literal, known, err := join.joinOperand(operand, l.args)
	if err != nil || !known || cell.kind == kindNull {
		return "", false, err
	}
	if literal.kind != kindString {
		label := "LIKE"
		if kind == sqlast.ExprRegex {
			label = "regex"
		}
		return "", false, fmt.Errorf("%w: LATERAL gate %s pattern must be a string", ErrParameterType, label)
	}
	return literal.sval, true, nil
}

func (l *statementLateral) materializeRights(
	join *statementRelationJoin, op *relationJoinOperand, owner *Statement,
	parent *Exec, src Source, rootArgs []any, left *relationSpool, frame *statementFrame,
) error {
	if l == nil || op == nil || op.stmt == nil || left == nil {
		return fmt.Errorf("query: invalid LATERAL execution state")
	}
	l.evaluations = 0
	if err := l.group.begin(parent.Options); err != nil {
		return err
	}
	if err := l.bindArguments(rootArgs, op.ref.Query.ParamBase); err != nil {
		return err
	}
	defer clear(l.args)
	workspace := saturatedProduct(int64(left.rows), int64(reflect.TypeFor[relationSpool]().Size())+8)
	if workspace == math.MaxInt64 {
		return &IntermediateBudgetError{Resource: "LATERAL per-row workspace", Bytes: math.MaxInt64, Limit: frame.intermediate.limit}
	}
	if err := frame.intermediate.reserve("LATERAL per-row workspace", workspace); err != nil {
		return err
	}
	l.workspace = workspace
	l.resize(left.rows)
	for row := 0; row < left.rows; row++ {
		if err := parent.Options.Cancel.checkpoint(row); err != nil {
			return err
		}
		if err := l.bind(left, row, parent, frame, parent.Options.Cancel); err != nil {
			return err
		}
		passes, err := l.gatesPass(join, parent.Options.Cancel)
		if err != nil {
			l.releaseBinding(frame)
			return err
		}
		if !passes && l.gateParam < 0 {
			l.releaseBinding(frame)
			continue
		}
		if l.gateParam >= 0 {
			l.args[l.gateParam] = passes
		}
		nestedSource, err := src.subquerySource(owner.Table(), op.stmt.Table())
		if err != nil {
			l.releaseBinding(frame)
			return err
		}
		op.exec.Options = parent.Options
		bindPlan := l.hasSynthArgs || l.childEpoch != frame.epoch
		cursor, err := op.stmt.runIntoCorrelationFrame(
			&op.exec, nestedSource, l.args, frame, "LATERAL child result", l.values, bindPlan,
		)
		if err != nil {
			l.releaseBinding(frame)
			return err
		}
		if bindPlan {
			l.childEpoch = frame.epoch
		}
		l.evaluations++
		cleanupChild := func() {
			op.exec.clearBorrowedViews()
			op.stmt.releaseRelations(frame)
			l.releaseBinding(frame)
		}
		if op.stmt.outputs != l.localOutputs {
			cleanupChild()
			return &ApplyRightArityError{Columns: l.localOutputs, Got: op.stmt.outputs}
		}
		resultBytes := op.exec.Result.resultBytesUsed
		if err := frame.intermediate.reserve("LATERAL child result", resultBytes); err != nil {
			cleanupChild()
			return err
		}
		charge, materializeErr := l.materializeRight(join, cursor, &l.rights[row], frame, parent.Options.Cancel)
		frame.intermediate.release(resultBytes)
		cleanupChild()
		if materializeErr != nil {
			return materializeErr
		}
		l.active[row] = charge
	}
	return nil
}

func (l *statementLateral) materializeRight(
	join *statementRelationJoin, cursor Cursor, spool *relationSpool, frame *statementFrame, cancel *CancelFlag,
) (int64, error) {
	spool.reset()
	rows, payload, err := l.measureRight(join, cursor, cancel)
	if err != nil {
		return 0, err
	}
	charge := relationSpoolRetainedBytes(rows, len(l.outputs), payload)
	if charge == math.MaxInt64 {
		return 0, &IntermediateBudgetError{Resource: "LATERAL right relation", Bytes: math.MaxInt64, Limit: frame.intermediate.limit}
	}
	if err := frame.intermediate.reserve("LATERAL right relation", charge); err != nil {
		return 0, err
	}
	if err := cancel.err(); err != nil {
		frame.intermediate.release(charge)
		return 0, err
	}
	if err := spool.begin(rows, len(l.outputs), payload); err != nil {
		frame.intermediate.release(charge)
		return 0, err
	}
	if err := l.fillRight(join, cursor, spool, rows, cancel); err != nil {
		spool.reset()
		frame.intermediate.release(charge)
		return 0, err
	}
	return charge, nil
}

func (l *statementLateral) nextKeptRightRow(join *statementRelationJoin, cursor *Cursor, cancel *CancelFlag) (bool, error) {
	for {
		next, err := cursor.NextWithCancel(cancel)
		if err != nil || !next {
			return false, err
		}
		keep, err := l.keepRightRow(join, cursor, cancel)
		if err != nil {
			return false, err
		}
		if keep {
			return true, nil
		}
	}
}

func (l *statementLateral) measureRight(join *statementRelationJoin, cursor Cursor, cancel *CancelFlag) (rows int, payload int64, err error) {
	for {
		ok, nextErr := l.nextKeptRightRow(join, &cursor, cancel)
		if nextErr != nil {
			return 0, 0, nextErr
		}
		if !ok {
			return rows, payload, nil
		}
		if rows == math.MaxInt {
			return 0, 0, fmt.Errorf("query: LATERAL right row count overflows int")
		}
		rows++
		for column := range l.outputs {
			if err := cancel.checkpoint(column); err != nil {
				return 0, 0, err
			}
			cell, err := l.outputCell(&cursor, column, cancel)
			if err != nil {
				return 0, 0, err
			}
			bytes, err := relationCellOwnedBytesCancelable(cell, cancel)
			if err != nil {
				return 0, 0, err
			}
			payload = saturatedBytes(payload, int64(bytes))
		}
	}
}

func (l *statementLateral) fillRight(join *statementRelationJoin, cursor Cursor, spool *relationSpool, rows int, cancel *CancelFlag) error {
	for row := 0; ; row++ {
		ok, err := l.nextKeptRightRow(join, &cursor, cancel)
		if err != nil {
			return err
		}
		if !ok {
			if row != rows || spool.dataBytes() != spool.plannedData {
				return fmt.Errorf("query: LATERAL right relation changed during publication")
			}
			return nil
		}
		if row >= rows {
			return fmt.Errorf("query: LATERAL right relation grew during publication")
		}
		for column := range l.outputs {
			if err := cancel.checkpoint(column); err != nil {
				return err
			}
			cell, err := l.outputCell(&cursor, column, cancel)
			if err != nil {
				return err
			}
			owned, err := spool.ownCell(cell, cancel)
			if err != nil {
				return err
			}
			spool.columns[column].cells[row] = owned
		}
	}
}

func (l *statementLateral) outputCell(cursor *Cursor, column int, cancel *CancelFlag) (Cell, error) {
	if column < 0 || column >= len(l.outputs) {
		return Cell{}, fmt.Errorf("query: LATERAL output ordinal is out of range")
	}
	output := &l.outputs[column]
	if output.agg != sqlast.AggNone {
		return l.aggregateOutputCell(cursor, output, cancel)
	}
	if output.local >= 0 {
		if output.local >= l.localOutputs {
			return Cell{}, fmt.Errorf("query: LATERAL local output ordinal is out of range")
		}
		return cursor.Cell(output.local), nil
	}
	if output.binding < 0 || output.binding >= len(l.slots) {
		return Cell{}, fmt.Errorf("query: LATERAL projection binding is out of range")
	}
	return cellFromScalar(l.slots[output.binding].value), nil
}

func (l *statementLateral) resize(rows int) {
	if cap(l.rights) < rows {
		next := make([]relationSpool, rows)
		copy(next, l.rights)
		l.rights = next
	} else {
		l.rights = l.rights[:rows]
	}
	if cap(l.active) < rows {
		next := make([]int64, rows)
		copy(next, l.active)
		l.active = next
	} else {
		l.active = l.active[:rows]
		clear(l.active)
	}
	for i := range l.rights {
		l.rights[i].reset()
	}
}

func (l *statementLateral) runStage(
	join *statementRelationJoin, stage *relationJoinStage, op *relationJoinOperand,
	owner *Statement, parent *Exec, src Source, rootArgs []any,
	left, out *relationSpool, frame *statementFrame,
) (charge int64, pairs int, err error) {
	if err := l.materializeRights(join, op, owner, parent, src, rootArgs, left, frame); err != nil {
		return 0, 0, err
	}
	if err := join.validateLateralStageComparisonDomains(stage, left, l.rights, parent.Options.Cancel); err != nil {
		return 0, 0, err
	}
	pairLimit, err := normalizeJoinPairBytes(parent.Options)
	if err != nil {
		return 0, 0, err
	}
	var payload int64
	if pairs, err = l.walkStage(join, stage, left, nil, rootArgs, parent.Options.Cancel, pairLimit, &payload); err != nil {
		return 0, 0, err
	}
	if charge, err = beginTwoPassJoinStage("LATERAL APPLY relation", stage, out, parent, frame, pairs, payload); err != nil {
		return 0, 0, err
	}
	filled, err := l.walkStage(join, stage, left, out, rootArgs, parent.Options.Cancel, pairLimit, nil)
	return finishTwoPassJoinStage("LATERAL APPLY relation", out, frame, charge, pairs, filled, err)
}

func (l *statementLateral) walkStage(
	join *statementRelationJoin, stage *relationJoinStage, left, out *relationSpool,
	args []any, cancel *CancelFlag, pairLimit int64, payload *int64,
) (int, error) {
	return walkRelationJoinRows(
		"LATERAL join", join, stage, left, out, args, cancel, pairLimit, payload,
		func(lrow int) (*relationSpool, int, int) {
			right := &l.rights[lrow]
			return right, 0, right.rows
		},
		func(right *relationSpool, pairs, lrow, rrow int) error {
			for column := 0; column < stage.leftColumns; column++ {
				out.columns[column].owner = left.colOwner(column)
				out.columns[column].cells[pairs] = left.columns[column].cells[lrow]
			}
			if rrow < 0 {
				for column := stage.rightOffset; column < stage.outputColumns; column++ {
					out.columns[column].cells[pairs] = spoolNullBytesCell()
				}
			} else {
				for column := 0; column < len(right.columns); column++ {
					owned, err := out.copySpoolCell(right, column, rrow, cancel)
					if err != nil {
						return err
					}
					out.columns[stage.rightOffset+column].cells[pairs] = owned
				}
			}
			return join.writeUsing(stage, left, right, out, pairs, lrow, rrow)
		},
	)
}

func walkRelationJoinRows(
	label string, join *statementRelationJoin, stage *relationJoinStage,
	left, out *relationSpool, args []any, cancel *CancelFlag,
	pairLimit int64, payload *int64,
	rightRange func(lrow int) (right *relationSpool, lo, hi int),
	emit func(right *relationSpool, pairs, lrow, rrow int) error,
) (int, error) {
	pairs := 0
	record := func(right *relationSpool, lrow, rrow int) error {
		next, err := relationJoinNextPair(0, pairs, pairLimit)
		if err != nil {
			return err
		}
		if out != nil {
			if err := emit(right, pairs, lrow, rrow); err != nil {
				return err
			}
		} else if payload != nil {
			if err := join.lateralPairPayload(stage, left, right, lrow, rrow, payload); err != nil {
				return err
			}
		}
		pairs = next
		return nil
	}
	for lrow := 0; lrow < left.rows; lrow++ {
		if err := cancel.checkpoint(lrow); err != nil {
			return pairs, err
		}
		right, lo, hi := rightRange(lrow)
		found := false
		for rrow := lo; rrow < hi; rrow++ {
			if stage.ref.Join != sqlast.JoinCross {
				cond := stage.ref.On
				if cond == nil || cond.Expr == nil {
					return pairs, fmt.Errorf("query: %s has no ON expression", label)
				}
				value, err := join.evalJoinExpr(stage, cond.Expr, left, right, lrow, rrow, args)
				if err != nil {
					return pairs, err
				}
				if value != triTrue {
					continue
				}
			}
			found = true
			if err := record(right, lrow, rrow); err != nil {
				return pairs, err
			}
		}
		if !found && stage.ref.Join == sqlast.JoinLeft {
			if err := record(right, lrow, -1); err != nil {
				return pairs, err
			}
		}
	}
	return pairs, cancel.err()
}

func (join *statementRelationJoin) lateralPairPayload(
	stage *relationJoinStage, left, right *relationSpool, lrow, rrow int, payload *int64,
) error {
	if rrow >= 0 {
		for column := 0; column < len(right.columns); column++ {
			n, err := right.colOwner(column).ownedBytesOf(right.columns[column].cells[rrow], nil)
			if err != nil {
				return err
			}
			*payload = saturatedBytes(*payload, int64(n))
		}
	}
	for i := range stage.using {
		value, err := join.usingValue(stage, left, right, i, lrow, rrow)
		if err != nil {
			return err
		}
		if relationJoinOwnsDecodedText(value) {
			*payload = saturatedBytes(*payload, int64(len(value.sval)))
		}
	}
	return nil
}

func (l *statementLateral) releaseExecution(frame *statementFrame) {
	if l == nil {
		return
	}
	for i := range l.rights {
		l.rights[i].reset()
		if i < len(l.active) {
			frame.intermediate.release(l.active[i])
			l.active[i] = 0
		}
	}
	l.releaseBinding(frame)
	frame.intermediate.release(l.workspace)
	l.workspace = 0
}

func (l *statementLateral) discardExecution() {
	if l == nil {
		return
	}
	for i := range l.rights {
		l.rights[i].reset()
	}
	clear(l.active)
	l.workspace, l.bindingActive, l.bindingReady = 0, 0, false
}

func (l *statementLateral) release() {
	if l == nil {
		return
	}
	for i := range l.rights {
		l.rights[i].release()
	}
	l.group.release()
	*l = statementLateral{}
}
