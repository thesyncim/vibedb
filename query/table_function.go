package query

import (
	"fmt"
	"math"
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// statementTableFunction evaluates a FROM table function such as
// unnest(<array expression>) into one relation spool.
//
// As a join operand after other FROM items it is PostgreSQL's implicit
// LATERAL call: the arguments are evaluated once per left row (the same
// compiled scalar program and per-row dependency refill as computed JOIN ON
// leaves), and every left row's output rows are stored contiguously in one
// spool, bounded by bounds[lrow]..bounds[lrow+1]. As the first or only FROM
// item the arguments may read only placeholders (including correlation
// bindings a subquery receives as placeholders), and the spool is filled once.
//
// Warm execution reuses the spool columns and slabs, the evaluation arenas,
// and the JSON index tapes, so it allocates nothing once sized.
type statementTableFunction struct {
	fn   *sqlast.TableFunction
	prog joinOnScalarProgram
	args []statementScalarRange

	elems  relationSpool
	bounds []int32
	active int64

	index [][]vibejson.IndexEntry
	raws  [][]vibejson.RawValue
	text  []byte

	names       []string
	schema      []OutputColumn
	ordinalSpec []string
	specData    []byte
}

// TableFunctionArgumentError reports an unnest argument that is not an array.
type TableFunctionArgumentError struct {
	Pos  int
	Kind ValueType
}

func (e *TableFunctionArgumentError) Error() string {
	return fmt.Sprintf("query: unnest argument at byte %d must be an array, not %v", e.Pos, e.Kind)
}

func (e *TableFunctionArgumentError) Position() int {
	if e == nil {
		return 0
	}
	return e.Pos
}

// prepareTableFunction compiles ref's argument expressions. join is nil when
// the function is the statement's only FROM item; otherwise every argument
// dependency is prepared as a path into the accumulated left relation.
func (owner *Statement) prepareTableFunction(
	join *statementRelationJoin,
	ref *sqlast.TableRef,
) (*statementTableFunction, error) {
	fn := ref.Function
	if fn == nil || fn.Kind != sqlast.TableFunctionUnnest || len(fn.Args) == 0 {
		return nil, fmt.Errorf("query: malformed table function %q", ref.Alias)
	}
	if len(fn.Columns) != len(fn.Args)+boolInt(fn.Ordinality) {
		return nil, fmt.Errorf("query: table function %q has %d columns for %d arguments",
			ref.Alias, len(fn.Columns), len(fn.Args))
	}
	t := &statementTableFunction{fn: fn}
	t.args = make([]statementScalarRange, len(fn.Args))
	for i, arg := range fn.Args {
		rng, err := t.prog.scalar.compileCaseRange(owner, arg)
		if err != nil {
			return nil, err
		}
		t.args[i] = rng
	}
	if t.prog.scalar.subqueries != nil {
		return nil, sqlast.NewFeatureNotSupportedError(
			owner.text, fn.Args[0].Pos,
			"subqueries inside unnest(...) arguments are not supported",
		)
	}
	for i := range t.prog.scalar.deps {
		dep := t.prog.scalar.deps[i]
		if dep.agg != sqlast.AggNone {
			return nil, fmt.Errorf("query: aggregate inside a FROM function argument")
		}
		if join == nil {
			return nil, sqlast.NewFeatureNotSupportedError(
				owner.text, dep.path.Pos,
				"a FROM function argument may read only earlier FROM items and placeholders",
			)
		}
		prepared, err := join.preparePath(dep.path)
		if err != nil {
			return nil, owner.positionRelationJoinError(err, dep.path)
		}
		t.prog.deps = append(t.prog.deps, joinOnScalarDep{ast: dep.path, prepared: prepared})
		t.prog.rowResult.Columns = append(t.prog.rowResult.Columns, ResultColumn{
			Cells: make([]Cell, 1),
		})
	}
	t.prog.rowResult.RowCount = 1
	t.index = make([][]vibejson.IndexEntry, len(fn.Args))
	t.raws = make([][]vibejson.RawValue, len(fn.Args))
	t.names = append(t.names, fn.Columns...)
	t.schema = make([]OutputColumn, len(t.names))
	for i := range t.schema {
		t.schema[i] = OutputColumn{Header: t.names[i], Ordinal: uint32(i)}
	}
	if fn.Ordinality {
		last := len(t.schema) - 1
		t.schema[last].Type = TypeNumber
		t.schema[last].Representation = OutputSQLNumber
	}
	t.ordinalSpec = make([]string, len(t.names))
	for i := range t.ordinalSpec {
		start := len(t.specData)
		t.specData = append(t.specData, '/')
		t.specData = strconv.AppendInt(t.specData, int64(i), 10)
		t.ordinalSpec[i] = byteview.String(t.specData[start:len(t.specData):len(t.specData)])
	}
	return t, nil
}

// evalRow evaluates every argument for one left row (lrow < 0 when there is
// no left relation) and leaves each argument's elements in t.raws. It answers
// the number of output rows: the longest argument array.
func (t *statementTableFunction) evalRow(
	owner *Statement,
	left *relationSpool,
	lrow int,
	args []any,
	frame *statementFrame,
	cancel *CancelFlag,
) (int, error) {
	p := &t.prog
	if !p.bound {
		if err := p.bind(owner, args); err != nil {
			return 0, err
		}
	}
	p.depText = p.depText[:0]
	p.evalArena = p.evalArena[:0]
	p.aggBudget = aggregateBudget{}
	for i := range p.deps {
		val, err := left.joinPathScalar(lrow, p.deps[i].prepared, &p.depText)
		if err != nil {
			return 0, err
		}
		p.rowResult.Columns[i].Cells[0] = scalarToJoinOnCell(val)
	}
	var intermediate *intermediateBudget
	if frame != nil {
		intermediate = &frame.intermediate
	}
	var charge int64
	defer func() { intermediate.release(charge) }()
	rows := 0
	for k, rng := range t.args {
		t.raws[k] = t.raws[k][:0]
		if err := p.scalar.evalCaseRange(&p.rowResult, 0, rng, &p.evalArena,
			&p.aggBudget, intermediate, &charge, cancel); err != nil {
			return 0, err
		}
		value := p.scalar.values[rng.root]
		raw, err := tableFunctionArray(value, t.fn.Args[k].Pos, &p.evalArena, intermediate, &charge)
		if err != nil {
			return 0, err
		}
		if raw == nil {
			continue
		}
		idx, err := buildPooledJSONIndex(&t.index[k], raw)
		if err != nil {
			return 0, fmt.Errorf("query: unnest argument: %w", err)
		}
		it, ok := idx.Root().ArrayIter()
		if !ok {
			continue
		}
		for n := 0; ; n++ {
			if err := cancel.checkpoint(n); err != nil {
				return 0, err
			}
			el, more := it.NextRaw()
			if !more {
				break
			}
			t.raws[k] = append(t.raws[k], el)
		}
		rows = max(rows, len(t.raws[k]))
	}
	return rows, nil
}

// tableFunctionArray answers the JSON array bytes of an unnest argument, or
// nil for SQL NULL. Text is read as an array literal ('{a,b}' or '[...]'),
// which is how an untyped placeholder or correlation binding arrives.
func tableFunctionArray(
	value statementScalarValue,
	pos int,
	arena *[]byte,
	intermediate *intermediateBudget,
	charge *int64,
) ([]byte, error) {
	switch value.value.kind {
	case kindNull:
		return nil, nil
	case kindString:
		cast, err := castScalarArray(pos, value, arena, intermediate, charge)
		if err != nil {
			return nil, err
		}
		value = cast
	}
	raw := value.value.raw
	if len(raw) == 0 && value.direct {
		raw = value.cell.raw
	}
	if value.value.kind != kindContainer || len(raw) == 0 || raw[0] != '[' {
		return nil, &TableFunctionArgumentError{Pos: pos, Kind: valueTypeOfScalar(value.value)}
	}
	return raw, nil
}

// rowPayload measures the spool bytes one evaluated row needs.
func (t *statementTableFunction) rowPayload(rows int) int64 {
	var payload int64
	for k := range t.raws {
		for _, el := range t.raws[k] {
			payload = saturatedBytes(payload, int64(len(el.Src)))
			if el.Kind() == document.String {
				if _, clean := el.StringBytes(); !clean {
					t.text, _, _ = el.AppendText(t.text[:0])
					payload = saturatedBytes(payload, int64(len(t.text)))
				}
			}
		}
	}
	if t.fn.Ordinality {
		var digits [20]byte
		for i := 1; i <= rows; i++ {
			payload = saturatedBytes(payload, int64(len(strconv.AppendInt(digits[:0], int64(i), 10))))
		}
	}
	return payload
}

// writeRow publishes one evaluated row's output rows at spool row base.
func (t *statementTableFunction) writeRow(base, rows int, cancel *CancelFlag) error {
	s := &t.elems
	for k := range t.raws {
		column := s.columns[k].cells
		for i := 0; i < rows; i++ {
			if i >= len(t.raws[k]) {
				column[base+i] = spoolNullBytesCell()
				continue
			}
			slabID, off, owned, err := s.appendOwnedBytesSpan(t.raws[k][i].Src, cancel)
			if err != nil {
				return err
			}
			t.text = t.text[:0]
			value := classifyRawInto(vibejson.RawValue{Src: owned}, &t.text)
			switch value.kind {
			case kindNull:
				column[base+i] = spoolNullBytesCell()
			case kindBool:
				sc := s.makeCell(kindBool, len(owned) != 0, slabID, off, uint32(len(owned)))
				if value.bval {
					sc.flags |= spoolFlagBoolTrue
				}
				column[base+i] = sc
			case kindNumber:
				sc := s.makeCell(kindNumber, len(owned) != 0, slabID, off, uint32(len(owned)))
				if value.isInt {
					sc.flags |= spoolFlagIsInt
					sc.ival = value.ival
				}
				column[base+i] = sc
			case kindString:
				sc := s.makeCell(kindString, len(owned) != 0, slabID, off, uint32(len(owned)))
				if _, clean := (vibejson.RawValue{Src: owned}).StringBytes(); clean && len(owned) >= 2 {
					sc.flags |= spoolFlagSameSval
				} else if len(value.sval) != 0 {
					dSlab, dOff, decoded, err := s.appendOwnedBytesSpan(byteview.Bytes(value.sval), cancel)
					if err != nil {
						return err
					}
					sc.ival = s.addExtString(dSlab, dOff, uint32(len(decoded)))
				}
				column[base+i] = sc
			default:
				column[base+i] = s.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned)))
			}
		}
	}
	if t.fn.Ordinality {
		column := s.columns[len(t.raws)].cells
		var digits [20]byte
		for i := 0; i < rows; i++ {
			text := strconv.AppendInt(digits[:0], int64(i+1), 10)
			slabID, off, owned, err := s.appendOwnedBytesSpan(text, cancel)
			if err != nil {
				return err
			}
			sc := s.makeCell(kindNumber, len(owned) != 0, slabID, off, uint32(len(owned)))
			sc.flags |= spoolFlagIsInt
			sc.ival = int64(i + 1)
			column[base+i] = sc
		}
	}
	return nil
}

// fill evaluates the function for every row of left (or once when left is
// nil) and publishes all output rows into t.elems.
func (t *statementTableFunction) fill(
	owner *Statement,
	left *relationSpool,
	args []any,
	frame *statementFrame,
	cancel *CancelFlag,
	resource string,
) error {
	t.release(frame)
	leftRows := 1
	if left != nil {
		leftRows = left.rows
	}
	t.prog.bound = false
	var total int
	var payload int64
	for lrow := 0; lrow < leftRows; lrow++ {
		row := lrow
		if left == nil {
			row = -1
		}
		rows, err := t.evalRow(owner, left, row, args, frame, cancel)
		if err != nil {
			return err
		}
		if rows > math.MaxInt32-total {
			return &IntermediateBudgetError{Resource: resource, Bytes: math.MaxInt64, Limit: frame.intermediate.limit}
		}
		total += rows
		payload = saturatedBytes(payload, t.rowPayload(rows))
	}
	charge := relationSpoolRetainedBytes(total, len(t.names), payload)
	if charge == math.MaxInt64 {
		return &IntermediateBudgetError{Resource: resource, Bytes: math.MaxInt64, Limit: frame.intermediate.limit}
	}
	if err := frame.intermediate.reserve(resource, charge); err != nil {
		return err
	}
	t.active = charge
	if err := t.elems.begin(total, len(t.names), payload); err != nil {
		t.release(frame)
		return err
	}
	if cap(t.bounds) < leftRows+1 {
		t.bounds = make([]int32, leftRows+1)
	}
	t.bounds = t.bounds[:leftRows+1]
	base := 0
	for lrow := 0; lrow < leftRows; lrow++ {
		row := lrow
		if left == nil {
			row = -1
		}
		rows, err := t.evalRow(owner, left, row, args, frame, cancel)
		if err == nil && base+rows > total {
			err = fmt.Errorf("query: unnest argument changed between sizing and publication")
		}
		if err == nil {
			err = t.writeRow(base, rows, cancel)
		}
		if err != nil {
			t.release(frame)
			return err
		}
		t.bounds[lrow] = int32(base)
		base += rows
	}
	t.bounds[leftRows] = int32(base)
	if base != total {
		t.release(frame)
		return fmt.Errorf("query: unnest argument changed between sizing and publication")
	}
	t.elems.rows = total
	return nil
}

func (t *statementTableFunction) release(frame *statementFrame) {
	if t == nil {
		return
	}
	t.elems.reset()
	if frame != nil {
		frame.intermediate.release(t.active)
	}
	t.active = 0
	t.prog.depText = resetOrDropSlice(t.prog.depText, 1)
	t.prog.evalArena = resetOrDropSlice(t.prog.evalArena, 1)
}

func (t *statementTableFunction) discard() {
	if t == nil {
		return
	}
	t.elems.reset()
	t.active = 0
}

func beginTwoPassJoinStage(
	label string,
	stage *relationJoinStage,
	out *relationSpool,
	parent *Exec,
	frame *statementFrame,
	pairs int,
	payload int64,
) (int64, error) {
	charge := relationSpoolRetainedBytes(pairs, stage.outputColumns, payload)
	if charge == math.MaxInt64 {
		return 0, &IntermediateBudgetError{Resource: label, Bytes: math.MaxInt64, Limit: frame.intermediate.limit}
	}
	if err := frame.intermediate.reserve(label, charge); err != nil {
		return 0, err
	}
	if err := parent.Options.Cancel.err(); err != nil {
		frame.intermediate.release(charge)
		return 0, err
	}
	if err := out.begin(pairs, stage.outputColumns, payload); err != nil {
		frame.intermediate.release(charge)
		return 0, err
	}
	return charge, nil
}

func finishTwoPassJoinStage(
	label string,
	out *relationSpool,
	frame *statementFrame,
	charge int64,
	pairs, filled int,
	err error,
) (int64, int, error) {
	if err != nil || filled != pairs {
		out.reset()
		frame.intermediate.release(charge)
		if err != nil {
			return 0, 0, err
		}
		return 0, 0, fmt.Errorf("query: %s changed during publication", label)
	}
	return charge, pairs, nil
}

// runStage joins left with the function's per-row output (CROSS, INNER ON,
// or LEFT ON, which keeps a left row whose call produced no matching row).
func (t *statementTableFunction) runStage(
	join *statementRelationJoin,
	stage *relationJoinStage,
	owner *Statement,
	parent *Exec,
	args []any,
	left, out *relationSpool,
	frame *statementFrame,
) (charge int64, pairs int, err error) {
	if err := t.fill(owner, left, args, frame, parent.Options.Cancel, "FROM function relation"); err != nil {
		return 0, 0, err
	}
	pairLimit, err := normalizeJoinPairBytes(parent.Options)
	if err != nil {
		return 0, 0, err
	}
	var payload int64
	pairs, err = t.walkStage(join, stage, left, nil, args, parent.Options.Cancel, pairLimit, &payload)
	if err != nil {
		return 0, 0, err
	}
	charge, err = beginTwoPassJoinStage("FROM function join relation", stage, out, parent, frame, pairs, payload)
	if err != nil {
		return 0, 0, err
	}
	filled, err := t.walkStage(join, stage, left, out, args, parent.Options.Cancel, pairLimit, nil)
	return finishTwoPassJoinStage("FROM function join relation", out, frame, charge, pairs, filled, err)
}

func (t *statementTableFunction) walkStage(
	join *statementRelationJoin,
	stage *relationJoinStage,
	left, out *relationSpool,
	args []any,
	cancel *CancelFlag,
	pairLimit int64,
	payload *int64,
) (int, error) {
	right := &t.elems
	pairs := 0
	for lrow := 0; lrow < left.rows; lrow++ {
		if err := cancel.checkpoint(lrow); err != nil {
			return pairs, err
		}
		found := false
		for rrow := int(t.bounds[lrow]); rrow < int(t.bounds[lrow+1]); rrow++ {
			if stage.ref.Join != sqlast.JoinCross {
				cond := stage.ref.On
				if cond == nil || cond.Expr == nil {
					return pairs, fmt.Errorf("query: FROM function join has no ON expression")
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
				if err := join.writePair(stage, left, right, out, pairs, lrow, rrow); err != nil {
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
				if err := join.writePair(stage, left, right, out, pairs, lrow, -1); err != nil {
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
