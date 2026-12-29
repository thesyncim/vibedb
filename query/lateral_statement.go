package query

import (
	"fmt"
	"math"
	"reflect"
	"regexp"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// LateralBindingValueError reports a captured value that the SQL literal
// compiler cannot represent without changing its type. Correlation parameters
// are deliberately scalar: treating a JSON object or array as text would make
// an equality predicate return a plausible but incorrect answer.
type LateralBindingValueError struct {
	Binding int
	Pos     int
	Kind    ValueType
}

func (e *LateralBindingValueError) Error() string {
	return fmt.Sprintf(
		"query: LATERAL binding %d at byte %d has non-scalar type %v",
		e.Binding+1, e.Pos, e.Kind,
	)
}

func (e *LateralBindingValueError) Position() int {
	if e == nil {
		return 0
	}
	return e.Pos
}

// statementLateral is the prepared adapter between SQL's correlation sidecar
// and the relation-join pipeline. It owns no state on ordinary statements.
// One child Statement is rebound at most once for every left row (an
// outer-only FALSE/UNKNOWN gate can skip it); every produced right relation
// remains statement-owned until the completed join relation has been consumed,
// so no published scalar can outlive its bytes.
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

	outputs []lateralOutput
	names   []string
	// schema mirrors names for the exposed APPLY relation. It is prepared once
	// from local child outputs (and exact root bindings where available) so a
	// parent identity projection can preserve SQL transport types without
	// consulting live rows.
	schema       []OutputColumn
	localOutputs int
	gates        []lateralGateExpr
	group        lateralGroupProgram

	rights        []relationSpool
	active        []int64
	workspace     int64
	bindingActive int64

	evaluations uint64
}

type lateralBindingSlot struct {
	lookup []byte
	b      bool
	s      string
	n      Number
	value  scalar
}

// lateralOutput is one physical right-relation column after local wildcard
// expansion. Exactly one of local and binding is non-negative.
type lateralOutput struct {
	local   int
	binding int
	agg     sqlast.AggKind
	order   ExtremeOrder // MIN/MAX ordering of the argument type
}

// lateralGateExpr is a prepared outer-only WHERE conjunct. Such a conjunct is
// constant for one left row and can be evaluated before opening the child.
// Keeping this representation separate from sql.Expr prevents a correlated
// path from ever reaching the ordinary local-path compiler by accident.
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

func (l *statementLateral) gatesPass(
	join *statementRelationJoin,
	cancel *CancelFlag,
) (bool, error) {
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
	join *statementRelationJoin,
	cell scalar,
	op sqlast.CmpOp,
	operand sqlast.Operand,
) (tri, error) {
	literal, known, err := join.joinOperand(operand, l.args)
	if err != nil {
		return triFalse, err
	}
	return compareTri(cell, havingLit{value: literal, known: known}, Op(op)), nil
}

func (l *statementLateral) evalBetween(
	join *statementRelationJoin,
	cell scalar,
	list []sqlast.Operand,
	label string,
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
	join *statementRelationJoin,
	cell scalar,
	list []sqlast.Operand,
	cancel *CancelFlag,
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

func (l *statementLateral) evalGate(
	join *statementRelationJoin,
	gate *lateralGateExpr,
	cancel *CancelFlag,
) (tri, error) {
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
	var value tri
	var err error
	switch gate.kind {
	case sqlast.ExprCompare:
		if gate.right >= 0 {
			if gate.right >= len(l.slots) {
				return triFalse, fmt.Errorf("query: invalid prepared LATERAL right gate binding")
			}
			value, err = compareSQLPathScalars(
				gate.value.Pos, cell, Op(gate.op), l.slots[gate.right].value,
			)
		} else {
			value, err = l.evalCompareLiteral(join, cell, gate.op, gate.value)
		}
		if err != nil {
			return triFalse, err
		}
	case sqlast.ExprIsNull:
		value = boolTri(cell.kind == kindNull)
	case sqlast.ExprIsMissing:
		value = boolTri(cell.kind == kindNull && len(cell.raw) == 0)
	case sqlast.ExprBetween:
		value, err = l.evalBetween(join, cell, gate.list, "prepared LATERAL")
		if err != nil {
			return triFalse, err
		}
	case sqlast.ExprIn:
		value, err = l.evalIn(join, cell, gate.list, cancel)
		if err != nil {
			return triFalse, err
		}
	case sqlast.ExprLike:
		literal, known, err := join.joinOperand(gate.value, l.args)
		if err != nil {
			return triFalse, err
		}
		if !known || cell.kind == kindNull {
			value = triUnknown
			break
		}
		if literal.kind != kindString {
			return triFalse, fmt.Errorf(
				"%w: LATERAL gate LIKE pattern must be a string",
				ErrParameterType,
			)
		}
		if err := validateLikePattern(literal.sval); err != nil {
			return triFalse, fmt.Errorf("query: invalid LATERAL gate LIKE pattern: %w", err)
		}
		value = boolTri(cell.kind == kindString &&
			likeMatch(literal.sval, cell.sval, gate.insensitive))
	case sqlast.ExprRegex:
		re := gate.re
		if re == nil {
			literal, known, err := join.joinOperand(gate.value, l.args)
			if err != nil {
				return triFalse, err
			}
			if !known || cell.kind == kindNull {
				value = triUnknown
				break
			}
			if literal.kind != kindString {
				return triFalse, fmt.Errorf(
					"%w: LATERAL gate regex pattern must be a string",
					ErrParameterType,
				)
			}
			flags := ""
			if gate.insensitive {
				flags = "i"
			}
			re, err = cachedPGRegexp(literal.sval, flags)
			if err != nil {
				return triFalse, fmt.Errorf("query: invalid LATERAL gate regex pattern: %w", err)
			}
		} else if cell.kind == kindNull {
			value = triUnknown
			break
		}
		value = boolTri(cell.kind == kindString && re.MatchString(cell.sval))
	default:
		return triFalse, fmt.Errorf("query: unsupported prepared LATERAL gate kind %d", gate.kind)
	}
	if gate.negated {
		value = notTri(value)
	}
	return value, cancel.err()
}

func (l *statementLateral) materializeRights(
	join *statementRelationJoin,
	op *relationJoinOperand,
	owner *Statement,
	parent *Exec,
	src Source,
	rootArgs []any,
	left *relationSpool,
	frame *statementFrame,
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
	workspace := saturatedProduct(
		int64(left.rows), int64(reflect.TypeFor[relationSpool]().Size())+8,
	)
	if workspace == math.MaxInt64 {
		return &IntermediateBudgetError{
			Resource: "LATERAL per-row workspace", Bytes: math.MaxInt64,
			Limit: frame.intermediate.limit,
		}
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
		err := l.bind(left, row, parent, frame, parent.Options.Cancel)
		if err != nil {
			return err
		}
		passes, err := l.gatesPass(join, parent.Options.Cancel)
		if err != nil {
			l.releaseBinding(frame)
			return err
		}
		if !passes {
			l.releaseBinding(frame)
			continue
		}
		nestedSource, err := src.subquerySource(owner.Table(), op.stmt.Table())
		if err != nil {
			l.releaseBinding(frame)
			return err
		}
		op.exec.Options = parent.Options
		bindPlan := l.hasSynthArgs || l.childEpoch != frame.epoch
		cursor, err := op.stmt.runIntoCorrelationFrame(
			&op.exec, nestedSource, l.args, frame, "LATERAL child result",
			l.values, bindPlan,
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
		charge, materializeErr := l.materializeRight(
			join, cursor, &l.rights[row], frame, parent.Options.Cancel,
		)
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
	join *statementRelationJoin,
	cursor Cursor,
	spool *relationSpool,
	frame *statementFrame,
	cancel *CancelFlag,
) (int64, error) {
	spool.reset()
	rows, payload, err := l.measureRight(join, cursor, cancel)
	if err != nil {
		return 0, err
	}
	charge := relationSpoolRetainedBytes(rows, len(l.outputs), payload)
	if charge == math.MaxInt64 {
		return 0, &IntermediateBudgetError{
			Resource: "LATERAL right relation", Bytes: math.MaxInt64,
			Limit: frame.intermediate.limit,
		}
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

func (l *statementLateral) nextKeptRightRow(
	join *statementRelationJoin,
	cursor *Cursor,
	cancel *CancelFlag,
) (bool, error) {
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

func (l *statementLateral) measureRight(
	join *statementRelationJoin,
	cursor Cursor,
	cancel *CancelFlag,
) (rows int, payload int64, err error) {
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

func (l *statementLateral) fillRight(
	join *statementRelationJoin,
	cursor Cursor,
	spool *relationSpool,
	rows int,
	cancel *CancelFlag,
) error {
	row := 0
	for {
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
		row++
	}
}

func (l *statementLateral) outputCell(
	cursor *Cursor,
	column int,
	cancel *CancelFlag,
) (Cell, error) {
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
	join *statementRelationJoin,
	stage *relationJoinStage,
	op *relationJoinOperand,
	owner *Statement,
	parent *Exec,
	src Source,
	rootArgs []any,
	left, out *relationSpool,
	frame *statementFrame,
) (charge int64, pairs int, err error) {
	// This is the statement-accounted equivalent of ApplyKernel. The child is
	// evaluated exactly once for each gate-TRUE left row (and never for a
	// FALSE/UNKNOWN gate); each right relation reserves IntermediateBytes before
	// its spool grows. Keeping those spools until the final sizing pass avoids
	// both volatile double evaluation and partial publication. No tuple
	// memoization is attempted: the SQL front end has no immutability/volatility
	// proof strong enough to make reuse truthful yet.
	if err := l.materializeRights(
		join, op, owner, parent, src, rootArgs, left, frame,
	); err != nil {
		return 0, 0, err
	}
	if err := join.validateLateralStageComparisonDomains(
		stage, left, l.rights, parent.Options.Cancel,
	); err != nil {
		return 0, 0, err
	}
	pairLimit, err := normalizeJoinPairBytes(parent.Options)
	if err != nil {
		return 0, 0, err
	}
	var payload int64
	pairs, err = l.walkStage(join, stage, left, nil, rootArgs, parent.Options.Cancel, pairLimit, &payload)
	if err != nil {
		return 0, 0, err
	}
	charge, err = beginTwoPassJoinStage("LATERAL APPLY relation", stage, out, parent, frame, pairs, payload)
	if err != nil {
		return 0, 0, err
	}
	filled, err := l.walkStage(join, stage, left, out, rootArgs, parent.Options.Cancel, pairLimit, nil)
	return finishTwoPassJoinStage("LATERAL APPLY relation", out, frame, charge, pairs, filled, err)
}

func (l *statementLateral) walkStage(
	join *statementRelationJoin,
	stage *relationJoinStage,
	left, out *relationSpool,
	args []any,
	cancel *CancelFlag,
	pairLimit int64,
	payload *int64,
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
	label string,
	join *statementRelationJoin,
	stage *relationJoinStage,
	left, out *relationSpool,
	args []any,
	cancel *CancelFlag,
	pairLimit int64,
	payload *int64,
	rightRange func(lrow int) (right *relationSpool, lo, hi int),
	emit func(right *relationSpool, pairs, lrow, rrow int) error,
) (int, error) {
	pairs := 0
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
			next, err := relationJoinNextPair(0, pairs, pairLimit)
			if err != nil {
				return pairs, err
			}
			if out != nil {
				if err := emit(right, pairs, lrow, rrow); err != nil {
					return pairs, err
				}
			} else if payload != nil {
				if err := join.lateralPairPayload(stage, left, right, lrow, rrow, payload); err != nil {
					return pairs, err
				}
			}
			pairs = next
		}
		if !found && stage.ref.Join == sqlast.JoinLeft {
			next, err := relationJoinNextPair(0, pairs, pairLimit)
			if err != nil {
				return pairs, err
			}
			if out != nil {
				if err := emit(right, pairs, lrow, -1); err != nil {
					return pairs, err
				}
			} else if payload != nil {
				if err := join.lateralPairPayload(stage, left, right, lrow, -1, payload); err != nil {
					return pairs, err
				}
			}
			pairs = next
		}
	}
	return pairs, cancel.err()
}

func (join *statementRelationJoin) lateralPairPayload(
	stage *relationJoinStage,
	left, right *relationSpool,
	lrow, rrow int,
	payload *int64,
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
	l.workspace = 0
	l.bindingActive = 0
	l.bindingReady = false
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
