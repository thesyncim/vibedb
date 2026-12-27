package query

import (
	"fmt"
	"math"
	"regexp"
	"unicode/utf16"
	"unicode/utf8"
	"unsafe"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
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
		if err := cancellationCheckpoint(cancel, i); err != nil {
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
	return true, cancellationError(cancel)
}

func (l *statementLateral) evalGate(
	join *statementRelationJoin,
	gate *lateralGateExpr,
	cancel *CancelFlag,
) (tri, error) {
	switch gate.kind {
	case sqlast.ExprAnd:
		out := triTrue
		for i := range gate.kids {
			if err := cancellationCheckpoint(cancel, i); err != nil {
				return triFalse, err
			}
			value, err := l.evalGate(join, &gate.kids[i], cancel)
			if err != nil {
				return triFalse, err
			}
			if value == triFalse {
				return triFalse, nil
			}
			if value == triUnknown {
				out = triUnknown
			}
		}
		return out, nil
	case sqlast.ExprOr:
		out := triFalse
		for i := range gate.kids {
			if err := cancellationCheckpoint(cancel, i); err != nil {
				return triFalse, err
			}
			value, err := l.evalGate(join, &gate.kids[i], cancel)
			if err != nil {
				return triFalse, err
			}
			if value == triTrue {
				return triTrue, nil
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
	switch gate.kind {
	case sqlast.ExprCompare:
		if gate.right >= 0 {
			if gate.right >= len(l.slots) {
				return triFalse, fmt.Errorf("query: invalid prepared LATERAL right gate binding")
			}
			right := l.slots[gate.right].value
			compared, compareErr := compareSQLPathScalars(
				gate.value.Pos, cell, Op(gate.op), right,
			)
			if compareErr != nil {
				return triFalse, compareErr
			}
			value = compared
		} else {
			literal, known, err := join.joinOperand(gate.value, l.args)
			if err != nil {
				return triFalse, err
			}
			value = compareTri(cell, havingLit{value: literal, known: known}, Op(gate.op))
		}
	case sqlast.ExprIsNull:
		value = boolTri(cell.kind == kindNull)
	case sqlast.ExprIsMissing:
		value = boolTri(cell.kind == kindNull && len(cell.raw) == 0)
	case sqlast.ExprBetween:
		if len(gate.list) != 2 {
			return triFalse, fmt.Errorf("query: invalid prepared LATERAL BETWEEN gate")
		}
		lower, known, err := join.joinOperand(gate.list[0], l.args)
		if err != nil {
			return triFalse, err
		}
		lo := compareTri(cell, havingLit{value: lower, known: known}, Ge)
		upper, known, err := join.joinOperand(gate.list[1], l.args)
		if err != nil {
			return triFalse, err
		}
		hi := compareTri(cell, havingLit{value: upper, known: known}, Le)
		value = andTri(lo, hi)
	case sqlast.ExprIn:
		if cell.kind == kindNull {
			value = triUnknown
			break
		}
		value = triFalse
		for i := range gate.list {
			if err := cancellationCheckpoint(cancel, i); err != nil {
				return triFalse, err
			}
			literal, known, err := join.joinOperand(gate.list[i], l.args)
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
				value = triTrue
				break
			}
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
		if gate.re != nil {
			if cell.kind == kindNull {
				value = triUnknown
				break
			}
			value = boolTri(cell.kind == kindString && gate.re.MatchString(cell.sval))
			break
		}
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
		re, err := cachedPGRegexp(literal.sval, flags)
		if err != nil {
			return triFalse, fmt.Errorf("query: invalid LATERAL gate regex pattern: %w", err)
		}
		value = boolTri(cell.kind == kindString && re.MatchString(cell.sval))
	default:
		return triFalse, fmt.Errorf("query: unsupported prepared LATERAL gate kind %d", gate.kind)
	}
	if gate.negated {
		value = notTri(value)
	}
	return value, cancellationError(cancel)
}

func (l *statementLateral) bindArguments(rootArgs []any, base int) error {
	if l == nil || len(l.args) < l.params {
		return fmt.Errorf("query: invalid prepared LATERAL argument state")
	}
	if base < 0 || base+l.params > len(rootArgs) {
		return fmt.Errorf("query: invalid LATERAL placeholder range")
	}
	copy(l.args[:l.params], rootArgs[base:base+l.params])
	return nil
}

func (l *statementLateral) bind(
	left *relationSpool,
	row int,
	parent *Exec,
	frame *statementFrame,
	cancel *CancelFlag,
) error {
	if l == nil || len(l.bindings) != len(l.slots) ||
		len(l.values) != len(l.bindings) ||
		len(l.argUse) != len(l.bindings) ||
		len(l.inherited) != len(l.bindings) {
		return fmt.Errorf("query: invalid prepared LATERAL binding state")
	}
	l.bindingReady = false
	for i := range l.bindings {
		slot := &l.slots[i]
		var value scalar
		var err error
		if l.inherited[i].apply != nil {
			if parent == nil {
				return fmt.Errorf("query: inherited LATERAL binding has no parent execution")
			}
			value, err = parent.Workspace.correlationScalar(l.inherited[i].binding)
		} else {
			value, err = l.bindingScalar(
				left, row, l.bindings[i], slot, frame, cancel,
			)
		}
		if err != nil {
			return err
		}
		slot.value = value
		l.values[i] = value
		if l.argUse[i] {
			argVal, err := slot.argument(value, i, l.spec.Bindings[i].Pos)
			if err != nil {
				return err
			}
			if i < len(l.argParamIdx) && l.argParamIdx[i] >= 0 && l.argParamIdx[i] < len(l.args) {
				l.args[l.argParamIdx[i]] = argVal
			}
		}
	}
	l.bindingReady = true
	return nil
}

func (l *statementLateral) bindingScalar(
	left *relationSpool,
	row int,
	path relationJoinPath,
	slot *lateralBindingSlot,
	frame *statementFrame,
	cancel *CancelFlag,
) (scalar, error) {
	if left == nil || path.column < 0 || path.column >= len(left.columns) ||
		row < 0 || row >= left.rows {
		return scalar{kind: kindNull}, nil
	}
	root := left.scalarAt(path.column, row)
	if path.root {
		return root, cancellationError(cancel)
	}
	raw := root.raw
	if len(raw) == 0 {
		return scalar{kind: kindNull}, nil
	}
	resolved, ok, err := path.suffix.GetRawTrusted(raw)
	if err != nil || !ok {
		return scalar{kind: kindNull}, err
	}
	if resolved.Kind() != document.String {
		slot.lookup = slot.lookup[:0]
		return classifyRawInto(resolved, &slot.lookup), cancellationError(cancel)
	}
	if content, clean := resolved.StringBytes(); clean {
		return scalar{
			kind: kindString, sval: byteview.String(content), raw: resolved.Bytes(),
		}, cancellationError(cancel)
	}
	bytes, err := lateralDecodedJSONStringBytes(resolved.Bytes(), cancel)
	if err != nil {
		return scalar{}, err
	}
	if err := l.reserveBinding(frame, bytes); err != nil {
		return scalar{}, err
	}
	if cap(slot.lookup) < bytes {
		slot.lookup = make([]byte, 0, bytes)
	} else {
		slot.lookup = slot.lookup[:0]
	}
	decoded, err := lateralAppendDecodedJSONString(
		slot.lookup, resolved.Bytes(), cancel,
	)
	if err != nil {
		return scalar{}, err
	}
	if len(decoded) != bytes {
		return scalar{}, fmt.Errorf(
			"query: captured JSON string changed between sizing and binding",
		)
	}
	slot.lookup = decoded
	return scalar{
		kind: kindString, sval: byteview.String(decoded), raw: resolved.Bytes(),
	}, nil
}

func lateralDecodedJSONStringBytes(raw []byte, cancel *CancelFlag) (int, error) {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return 0, fmt.Errorf("query: invalid captured JSON string")
	}
	bytes := 0
	for i := 1; i < len(raw)-1; {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return 0, err
		}
		if raw[i] != '\\' {
			bytes++
			i++
			continue
		}
		if i+1 >= len(raw)-1 {
			return 0, fmt.Errorf("query: truncated captured JSON string escape")
		}
		switch raw[i+1] {
		case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
			bytes++
			i += 2
		case 'u':
			first, ok := lateralHexRune(raw, i+2)
			if !ok {
				return 0, fmt.Errorf("query: invalid captured JSON unicode escape")
			}
			r := rune(first)
			i += 6
			if utf16.IsSurrogate(r) {
				if r < 0xD800 || r > 0xDBFF || i+6 > len(raw)-1 ||
					raw[i] != '\\' || raw[i+1] != 'u' {
					return 0, fmt.Errorf("query: invalid captured JSON surrogate pair")
				}
				second, ok := lateralHexRune(raw, i+2)
				if !ok || second < 0xDC00 || second > 0xDFFF {
					return 0, fmt.Errorf("query: invalid captured JSON surrogate pair")
				}
				r = utf16.DecodeRune(r, rune(second))
				i += 6
			}
			width := utf8.RuneLen(r)
			if width < 0 || bytes > math.MaxInt-width {
				return 0, fmt.Errorf("query: captured JSON string size overflows int")
			}
			bytes += width
		default:
			return 0, fmt.Errorf("query: invalid captured JSON string escape")
		}
	}
	return bytes, cancellationError(cancel)
}

func lateralAppendDecodedJSONString(
	dst []byte,
	raw []byte,
	cancel *CancelFlag,
) ([]byte, error) {
	for i := 1; i < len(raw)-1; {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return nil, err
		}
		if raw[i] != '\\' {
			dst = append(dst, raw[i])
			i++
			continue
		}
		switch raw[i+1] {
		case '"', '\\', '/':
			dst = append(dst, raw[i+1])
			i += 2
		case 'b':
			dst = append(dst, '\b')
			i += 2
		case 'f':
			dst = append(dst, '\f')
			i += 2
		case 'n':
			dst = append(dst, '\n')
			i += 2
		case 'r':
			dst = append(dst, '\r')
			i += 2
		case 't':
			dst = append(dst, '\t')
			i += 2
		case 'u':
			first, ok := lateralHexRune(raw, i+2)
			if !ok {
				return nil, fmt.Errorf("query: invalid captured JSON unicode escape")
			}
			r := rune(first)
			i += 6
			if utf16.IsSurrogate(r) {
				second, ok := lateralHexRune(raw, i+2)
				if !ok {
					return nil, fmt.Errorf("query: invalid captured JSON surrogate pair")
				}
				r = utf16.DecodeRune(r, rune(second))
				i += 6
			}
			dst = utf8.AppendRune(dst, r)
		default:
			return nil, fmt.Errorf("query: invalid captured JSON string escape")
		}
	}
	return dst, cancellationError(cancel)
}

func lateralHexRune(raw []byte, start int) (uint16, bool) {
	if start < 0 || start+4 > len(raw) {
		return 0, false
	}
	var value uint16
	for _, b := range raw[start : start+4] {
		value <<= 4
		switch {
		case b >= '0' && b <= '9':
			value |= uint16(b - '0')
		case b >= 'a' && b <= 'f':
			value |= uint16(b-'a') + 10
		case b >= 'A' && b <= 'F':
			value |= uint16(b-'A') + 10
		default:
			return 0, false
		}
	}
	return value, true
}

func (l *statementLateral) reserveBinding(frame *statementFrame, bytes int) error {
	if bytes <= 0 {
		return nil
	}
	if err := frame.intermediate.reserve("LATERAL parameter tuple", int64(bytes)); err != nil {
		return err
	}
	l.bindingActive = saturatedBytes(l.bindingActive, int64(bytes))
	return nil
}

func (l *statementLateral) releaseBinding(frame *statementFrame) {
	if l == nil || frame == nil {
		return
	}
	frame.intermediate.release(l.bindingActive)
	l.bindingActive = 0
	l.bindingReady = false
	clear(l.values)
	for i := range l.slots {
		l.slots[i].value = scalar{}
	}
}

func (s *lateralBindingSlot) argument(value scalar, binding, pos int) (any, error) {
	switch value.kind {
	case kindNull:
		return nil, nil
	case kindBool:
		s.b = value.bval
		return &s.b, nil
	case kindNumber:
		s.n = Number(byteview.String(value.num))
		return &s.n, nil
	case kindString:
		s.s = value.sval
		return &s.s, nil
	default:
		return nil, &LateralBindingValueError{
			Binding: binding, Pos: pos, Kind: cellFromScalar(value).Kind(),
		}
	}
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
		int64(left.rows), int64(unsafe.Sizeof(relationSpool{})+unsafe.Sizeof(int64(0))),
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
		if err := cancellationCheckpoint(parent.Options.Cancel, row); err != nil {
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
		if op.stmt.outputs != l.localOutputs {
			clearExecBorrowedViews(&op.exec)
			op.stmt.releaseRelations(frame)
			l.releaseBinding(frame)
			return &ApplyRightArityError{Columns: l.localOutputs, Got: op.stmt.outputs}
		}
		resultBytes := op.exec.Result.resultBytesUsed
		if err := frame.intermediate.reserve("LATERAL child result", resultBytes); err != nil {
			clearExecBorrowedViews(&op.exec)
			op.stmt.releaseRelations(frame)
			l.releaseBinding(frame)
			return err
		}
		charge, materializeErr := l.materializeRight(
			join, cursor, &l.rights[row], frame, parent.Options.Cancel,
		)
		frame.intermediate.release(resultBytes)
		clearExecBorrowedViews(&op.exec)
		op.stmt.releaseRelations(frame)
		l.releaseBinding(frame)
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
	if err := cancellationError(cancel); err != nil {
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

func (l *statementLateral) measureRight(
	join *statementRelationJoin,
	cursor Cursor,
	cancel *CancelFlag,
) (rows int, payload int64, err error) {
	for {
		next, nextErr := cursor.nextWithCancel(cancel)
		if nextErr != nil {
			return 0, 0, nextErr
		}
		if !next {
			return rows, payload, nil
		}
		keep, keepErr := l.keepRightRow(join, &cursor, cancel)
		if keepErr != nil {
			return 0, 0, keepErr
		}
		if !keep {
			continue
		}
		if rows == math.MaxInt {
			return 0, 0, fmt.Errorf("query: LATERAL right row count overflows int")
		}
		rows++
		for column := range l.outputs {
			if err := cancellationCheckpoint(cancel, column); err != nil {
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
		next, err := cursor.nextWithCancel(cancel)
		if err != nil {
			return err
		}
		if !next {
			if row != rows || spool.dataBytes() != spool.plannedData {
				return fmt.Errorf("query: LATERAL right relation changed during publication")
			}
			return nil
		}
		keep, keepErr := l.keepRightRow(join, &cursor, cancel)
		if keepErr != nil {
			return keepErr
		}
		if !keep {
			continue
		}
		if row >= rows {
			return fmt.Errorf("query: LATERAL right relation grew during publication")
		}
		for column := range l.outputs {
			if err := cancellationCheckpoint(cancel, column); err != nil {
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
	pairs, err = l.walkStage(
		join, stage, left, nil, rootArgs, parent.Options.Cancel,
		pairLimit, &payload,
	)
	if err != nil {
		return 0, 0, err
	}
	charge = relationSpoolRetainedBytes(pairs, stage.outputColumns, payload)
	if charge == math.MaxInt64 {
		return 0, 0, &IntermediateBudgetError{
			Resource: "LATERAL APPLY relation", Bytes: math.MaxInt64,
			Limit: frame.intermediate.limit,
		}
	}
	if err := frame.intermediate.reserve("LATERAL APPLY relation", charge); err != nil {
		return 0, 0, err
	}
	if err := cancellationError(parent.Options.Cancel); err != nil {
		frame.intermediate.release(charge)
		return 0, 0, err
	}
	if err := out.begin(pairs, stage.outputColumns, payload); err != nil {
		frame.intermediate.release(charge)
		return 0, 0, err
	}
	filled, err := l.walkStage(
		join, stage, left, out, rootArgs, parent.Options.Cancel,
		pairLimit, nil,
	)
	if err != nil || filled != pairs {
		out.reset()
		frame.intermediate.release(charge)
		if err != nil {
			return 0, 0, err
		}
		return 0, 0, fmt.Errorf("query: LATERAL APPLY changed during publication")
	}
	return charge, pairs, nil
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
	pairs := 0
	for lrow := 0; lrow < left.rows; lrow++ {
		if err := cancellationCheckpoint(cancel, lrow); err != nil {
			return pairs, err
		}
		right := &l.rights[lrow]
		found := false
		for rrow := 0; rrow < right.rows; rrow++ {
			matched := true
			if stage.ref.Join != sqlast.JoinCross {
				cond := stage.ref.On
				if cond == nil || cond.Expr == nil {
					return pairs, fmt.Errorf("query: LATERAL join has no ON expression")
				}
				value, err := join.evalJoinExpr(
					stage, cond.Expr, left, right, lrow, rrow, args,
				)
				if err != nil {
					return pairs, err
				}
				matched = value == triTrue
			}
			if !matched {
				continue
			}
			found = true
			next, err := relationJoinNextPair(0, pairs, pairLimit)
			if err != nil {
				return pairs, err
			}
			if out != nil {
				for column := 0; column < stage.leftColumns; column++ {
					out.columns[column].owner = left.colOwner(column)
					out.columns[column].cells[pairs] = left.columns[column].cells[lrow]
				}
				for column := 0; column < len(right.columns); column++ {
					owned, err := out.copySpoolCell(right, column, rrow, cancel)
					if err != nil {
						return pairs, err
					}
					out.columns[stage.rightOffset+column].cells[pairs] = owned
				}
				if err := join.writeUsing(stage, left, right, out, pairs, lrow, rrow); err != nil {
					return pairs, err
				}
			} else if payload != nil {
				if err := lateralPairPayload(join, stage, left, right, lrow, rrow, payload); err != nil {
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
				for column := 0; column < stage.leftColumns; column++ {
					out.columns[column].owner = left.colOwner(column)
					out.columns[column].cells[pairs] = left.columns[column].cells[lrow]
				}
				for column := stage.rightOffset; column < stage.outputColumns; column++ {
					out.columns[column].cells[pairs] = spoolNullBytesCell()
				}
				if err := join.writeUsing(stage, left, right, out, pairs, lrow, -1); err != nil {
					return pairs, err
				}
			} else if payload != nil {
				if err := lateralPairPayload(join, stage, left, right, lrow, -1, payload); err != nil {
					return pairs, err
				}
			}
			pairs = next
		}
	}
	return pairs, cancellationError(cancel)
}

func lateralPairPayload(
	join *statementRelationJoin,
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
