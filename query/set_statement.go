package query

import (
	"errors"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

var errSetStatementConfig = errors.New("query: invalid prepared set statement")

// setStatementRunner is the prepare-neutral contract implemented by Statement
// and by focused runtime tests. Runners stay owned by lowering; a descriptor
// borrows their immutable metadata and a runtime reuses their execution state.
type setStatementRunner interface {
	Columns() []string
	NumParams() int
	Table() string
	AppendSchema([]OutputColumn) []OutputColumn
	runIntoFrame(
		*Exec, Source, []any, *statementFrame, string,
	) (Cursor, error)
	releaseRelations(*statementFrame)
}

// setStatementSourceIndependent marks a leaf that is completely described by
// its prepared payload and bindings. The marker is cold to set execution and
// lets VALUES run without manufacturing a fake physical table.
type setStatementSourceIndependent interface {
	setStatementSourceIndependent()
}

// setStatementResultConsumer is the cold SQL-tail hook. The generic prepared
// runtime copies the root directly when it is nil. A SQL query-expression tail
// instead consumes the still-live root relation through the ordinary compiled
// ORDER/LIMIT pipeline, so the set tree is never evaluated or materialized a
// second time.
type setStatementResultConsumer interface {
	consumePreparedSetResult(*setStatementRuntime, SetTreeResult, *CancelFlag) error
}

type setStatementLeaf struct {
	runner    setStatementRunner
	paramBase int
	coercions []setStatementColumnCoercion
}

// setStatementColumnCoercion is absent for the overwhelmingly common generic
// set leaf. SQL lowering installs it only when a bare unknown literal or
// parameter inherits BOOL/TEXT from a typed sibling. It is immutable prepared
// metadata; conversion mutates the leaf's already-owned Result cells before
// the set spool observes them.
type setStatementColumnCoercion struct {
	target OutputRepresentation
	pos    int
}

// setStatementDescriptor is immutable prepared metadata. plan owns its node
// slice; names and schema are copied from the syntactic first operand, as SQL
// requires, while every operation remains ordinal.
type setStatementDescriptor struct {
	plan    SetTreePlan
	leaves  []setStatementLeaf
	names   []string
	schema  []OutputColumn
	params  int
	driving string
}

func prepareSetStatementDescriptor(
	plan SetTreePlan,
	leaves []setStatementLeaf,
	firstOperand, params int,
) (*setStatementDescriptor, error) {
	if len(leaves) == 0 || firstOperand < 0 || firstOperand >= len(leaves) || params < 0 {
		return nil, fmt.Errorf(
			"query: set statement has %d leaves, first operand %d, and %d parameters: %w",
			len(leaves), firstOperand, params, errSetStatementConfig,
		)
	}

	d := &setStatementDescriptor{
		plan: SetTreePlan{
			Nodes: append([]SetTreeNode(nil), plan.Nodes...),
			Root:  plan.Root,
		},
		leaves: append([]setStatementLeaf(nil), leaves...),
		params: params,
	}
	for leaf := range d.leaves {
		runner := d.leaves[leaf].runner
		if runner == nil {
			return nil, fmt.Errorf(
				"query: set statement leaf %d has no prepared runner: %w",
				leaf, errSetStatementConfig,
			)
		}
		count := runner.NumParams()
		base := d.leaves[leaf].paramBase
		if count < 0 || base < 0 || base > params || count > params-base {
			return nil, fmt.Errorf(
				"query: set statement leaf %d parameter range [%d,%d) exceeds %d: %w",
				leaf, base, saturatedSetStatementParamEnd(base, count), params,
				errSetStatementConfig,
			)
		}
	}

	first := d.leaves[firstOperand].runner
	d.names = append(d.names, first.Columns()...)
	d.schema = first.AppendSchema(d.schema[:0])
	if len(d.schema) != len(d.names) {
		return nil, fmt.Errorf(
			"query: first set operand has %d names and %d schema columns: %w",
			len(d.names), len(d.schema), errSetStatementConfig,
		)
	}
	for column := range d.schema {
		d.schema[column].Header = d.names[column]
		d.schema[column].Ordinal = uint32(column)
	}
	d.driving = first.Table()

	var validator SetTreeExecutor
	validator.options = setTreeOptions{
		maxRows: -1, maxBytes: -1, maxDepth: -1, maxNodes: -1,
	}
	maxSlots, err := validator.preflightPlan(d.plan)
	if err == nil {
		err = validator.preparePlanStorage(len(d.plan.Nodes), maxSlots)
	}
	if err == nil {
		err = validator.validatePlan(d.plan)
	}
	validator.Release()
	if err != nil {
		return nil, err
	}

	used := make([]bool, len(d.leaves))
	for nodeIndex, node := range d.plan.Nodes {
		if node.Kind != SetTreeLeafNode {
			continue
		}
		if node.Source < 0 || node.Source >= len(d.leaves) {
			return nil, fmt.Errorf(
				"query: set-expression node %d names leaf %d outside %d runners: %w",
				nodeIndex, node.Source, len(d.leaves), ErrSetTreePlan,
			)
		}
		width := len(d.leaves[node.Source].runner.Columns())
		if node.Columns != width {
			return nil, &SetTreeArityError{
				Node: nodeIndex, Left: node.Columns, Right: width,
			}
		}
		used[node.Source] = true
	}
	for leaf := range used {
		if !used[leaf] {
			return nil, fmt.Errorf(
				"query: prepared set leaf %d is disconnected: %w",
				leaf, ErrSetTreePlan,
			)
		}
	}
	if !used[firstOperand] {
		return nil, fmt.Errorf(
			"query: first set operand %d is not in the plan: %w",
			firstOperand, ErrSetTreePlan,
		)
	}
	return d, nil
}

func saturatedSetStatementParamEnd(base, count int) int {
	if base < 0 || count < 0 || base > math.MaxInt-count {
		return math.MaxInt
	}
	return base + count
}

func (d *setStatementDescriptor) Columns() []string {
	if d == nil {
		return nil
	}
	return d.names[:len(d.names):len(d.names)]
}

func (d *setStatementDescriptor) AppendSchema(dst []OutputColumn) []OutputColumn {
	if d == nil {
		return dst
	}
	return append(dst, d.schema...)
}

func (d *setStatementDescriptor) NumParams() int {
	if d == nil {
		return 0
	}
	return d.params
}

// setStatementRuntime owns all mutable prepared execution state. It is
// single-consumer; independent runtimes over independently prepared runners
// share no state and may execute concurrently.
type setStatementRuntime struct {
	running  atomic.Bool
	desc     *setStatementDescriptor
	tree     SetTreeExecutor
	execs    []Exec
	cursor   Statement
	consumer setStatementResultConsumer

	parent *Exec
	source Source
	args   []any
	peak   int64
	// coerceArena is used only when a parameter inferred as SQL text arrives as
	// a number whose Cell does not retain an exact raw spelling. It is rewound
	// per leaf and retained across executions, keeping warmed coercion free of
	// heap allocation.
	coerceArena []byte
	// sqlOwner is non-nil only for a SQL-lowered set expression. It validates
	// inferred parameter input before LIMIT/OFFSET can suppress every output row.
	sqlOwner *statementSetSQL
}

func (r *setStatementRuntime) prepare(desc *setStatementDescriptor) error {
	if r == nil || desc == nil {
		return fmt.Errorf("query: nil prepared set runtime or descriptor: %w", errSetStatementConfig)
	}
	if r.running.Load() {
		return ErrSetTreeInUse
	}
	if r.desc != desc {
		r.Release()
	}
	r.desc = desc
	r.execs = resize(r.execs, len(desc.leaves))
	r.cursor.outputs = len(desc.names)
	return nil
}

func (r *setStatementRuntime) runIntoFrame(
	parent *Exec,
	src Source,
	args []any,
	frame *statementFrame,
) (cursor Cursor, err error) {
	if r == nil || r.desc == nil {
		return Cursor{}, fmt.Errorf("query: unprepared set statement runtime: %w", errSetStatementConfig)
	}
	if parent == nil || frame == nil {
		return Cursor{}, fmt.Errorf("query: set statement requires Exec and frame: %w", errSetStatementConfig)
	}
	if !r.running.CompareAndSwap(false, true) {
		return Cursor{}, ErrSetTreeInUse
	}
	defer r.running.Store(false)

	r.peak = 0
	parent.clearBorrowedViews()
	parent.Stats = ExecStats{}
	if len(args) != r.desc.params {
		return Cursor{}, fmt.Errorf(
			"query: set statement has %d placeholder(s) and %d argument(s) were bound",
			r.desc.params, len(args),
		)
	}
	if err := parent.Options.Cancel.err(); err != nil {
		return Cursor{}, err
	}
	if r.sqlOwner != nil {
		if err := r.sqlOwner.validateSetParameters(args, parent.Options.Cancel); err != nil {
			return Cursor{}, err
		}
	}

	r.parent, r.source, r.args = parent, src, args
	r.peak = frame.intermediate.used
	defer func() {
		r.parent = nil
		r.source = Source{}
		r.args = nil
		if err != nil {
			r.peak = 0
			parent.clearBorrowedViews()
		}
	}()
	options := SetTreeOptions{Cancel: parent.Options.Cancel, MaxBytes: -1}
	if err = r.tree.runInFrame(r.desc.plan, r, options, frame); err != nil {
		return Cursor{}, err
	}
	return r.cursor.cursor(&parent.Result), nil
}

// validateSetParameters performs PostgreSQL's inferred parameter input
// conversion even when a producing SELECT returns no rows. It is read-only and
// allocation-free on valid inputs.
func (r *statementSetSQL) validateSetParameters(args []any, cancel *CancelFlag) error {
	if r == nil || len(r.paramTypes) == 0 {
		return nil
	}
	for parameter, target := range r.paramTypes {
		if target == OutputJSON {
			continue
		}
		if err := cancel.checkpoint(parameter); err != nil {
			return err
		}
		kind, text, known, err := setSQLParameterInput(args[parameter])
		if err != nil {
			return err
		}
		if !known {
			continue
		}
		position := r.paramTypePosition(parameter)
		switch target {
		case OutputSQLBool:
			switch kind {
			case kindBool:
				continue
			case kindString:
				if _, ok := pginput.Boolean(text); ok {
					continue
				}
				return &ScalarInvalidTextError{Pos: position, Target: "BOOLEAN"}
			default:
				return &ScalarTypeError{
					Pos: position, Operation: "set common type boolean",
					Left: setSQLScalarKindType(kind), Right: TypeAny,
				}
			}
		case OutputSQLText, OutputSQLVarchar, OutputSQLName, OutputSQLBPChar:
			if kind == kindBool || kind == kindNumber || kind == kindString {
				continue
			}
			return &ScalarTypeError{
				Pos: position, Operation: "set common type text",
				Left: setSQLScalarKindType(kind), Right: TypeAny,
			}
		default:
			return fmt.Errorf(
				"query: invalid inferred set parameter target %d: %w",
				target, errSetStatementConfig,
			)
		}
	}
	return nil
}

func setSQLScalarKindType(kind scalarKind) ValueType {
	switch kind {
	case kindBool:
		return TypeBool
	case kindNumber:
		return TypeNumber
	case kindString:
		return TypeString
	case kindNull:
		return TypeNull
	default:
		return TypeAny
	}
}

// setSQLParameterInput mirrors Statement.argument without interning or
// retaining caller bytes.
func setSQLParameterInput(arg any) (kind scalarKind, text string, known bool, err error) {
	switch value := arg.(type) {
	case nil:
		return kindNull, "", false, nil
	case bool:
		return kindBool, "", true, nil
	case *bool:
		if value == nil {
			return kindNull, "", false, nil
		}
		return kindBool, "", true, nil
	case string:
		return kindString, value, true, nil
	case *string:
		if value == nil {
			return kindNull, "", false, nil
		}
		return kindString, *value, true, nil
	case []byte:
		return kindString, byteview.String(value), true, nil
	case Number:
		if validateErr := value.validate(); validateErr != nil {
			return 0, "", false, fmt.Errorf("query: literal: %w", validateErr)
		}
		return kindNumber, "", true, nil
	case *Number:
		if value == nil {
			return kindNull, "", false, nil
		}
		if validateErr := value.validate(); validateErr != nil {
			return 0, "", false, fmt.Errorf("query: literal: %w", validateErr)
		}
		return kindNumber, "", true, nil
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return kindNumber, "", true, nil
	case *int64:
		if value == nil {
			return kindNull, "", false, nil
		}
		return kindNumber, "", true, nil
	case float32:
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return 0, "", false, fmt.Errorf("query: non-finite numeric literal %v", value)
		}
		return kindNumber, "", true, nil
	case float64:
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return 0, "", false, fmt.Errorf("query: non-finite numeric literal %v", value)
		}
		return kindNumber, "", true, nil
	case *float64:
		if value == nil {
			return kindNull, "", false, nil
		}
		if math.IsNaN(*value) || math.IsInf(*value, 0) {
			return 0, "", false, fmt.Errorf("query: non-finite numeric literal %v", *value)
		}
		return kindNumber, "", true, nil
	case vibejson.RawValue:
		if _, ok := value.NumberBytes(); !ok {
			return 0, "", false, fmt.Errorf("query: raw SQL literal is not a JSON number")
		}
		return kindNumber, "", true, nil
	default:
		return 0, "", false, fmt.Errorf(
			"query: cannot bind %T as a SQL literal; bind a bool, an integer, a float, "+
				"a string, a []byte, a query.Number, a vibejson.RawValue number, their pointer-shaped zero-copy "+
				"forms, or nil", arg,
		)
	}
}

func (r *setStatementRuntime) materializeSetTreeLeaf(
	source, columns int,
	dst *relationSpool,
	frame *statementFrame,
	cancel *CancelFlag,
) (rows int, charge int64, err error) {
	if source < 0 || source >= len(r.desc.leaves) {
		return 0, 0, fmt.Errorf(
			"query: set-expression leaf %d has no prepared runner: %w",
			source, ErrSetTreeSource,
		)
	}
	leaf := &r.desc.leaves[source]
	if width := len(leaf.runner.Columns()); width != columns {
		return 0, 0, &SetTreeArityError{
			Node: source, Left: columns, Right: width,
		}
	}
	count := leaf.runner.NumParams()
	base := leaf.paramBase
	if count < 0 || base < 0 || base > len(r.args) || count > len(r.args)-base {
		return 0, 0, fmt.Errorf(
			"query: invalid prepared set leaf %d placeholder range: %w",
			source, errSetStatementConfig,
		)
	}
	leafSource := r.source
	if _, independent := leaf.runner.(setStatementSourceIndependent); !independent {
		var err error
		leafSource, err = setStatementLeafSource(
			r.source, r.desc.driving, leaf.runner.Table(),
		)
		if err != nil {
			return 0, 0, err
		}
	}
	exec := &r.execs[source]
	exec.Options = r.parent.Options
	resultBytes := int64(0)
	reserved := false
	defer func() {
		exec.clearBorrowedViews()
		leaf.runner.releaseRelations(frame)
		if reserved {
			frame.intermediate.release(resultBytes)
		}
	}()
	cursor, err := leaf.runner.runIntoFrame(
		exec, leafSource, r.args[base:base+count], frame,
		"set-expression leaf result",
	)
	if err != nil {
		return 0, 0, err
	}
	result := cursor.res
	if result == nil {
		result = &exec.Result
	}
	if err = validateSetStatementLeafResult(source, columns, result, cursor); err != nil {
		return 0, 0, err
	}
	if err = r.coerceSetStatementLeafResult(
		result, leaf.coercions, cancel,
	); err != nil {
		return 0, 0, err
	}
	r.parent.Stats.mergeSetStatement(exec.Stats)
	resultBytes = result.resultBytesUsed
	if err = frame.intermediate.reserve("set-expression leaf result", resultBytes); err != nil {
		return 0, 0, err
	}
	reserved = true
	r.observeIntermediate(frame.intermediate.used)
	charge, err = dst.materialize(
		cursor, columns, frame, cancel, "set-expression leaf spool",
	)
	if err != nil {
		return 0, 0, err
	}
	r.observeIntermediate(frame.intermediate.used)
	return dst.rows, charge, nil
}

func (r *setStatementRuntime) coerceSetStatementLeafResult(
	result *Result,
	coercions []setStatementColumnCoercion,
	cancel *CancelFlag,
) error {
	return coerceUnionResultColumns(
		result, coercions, &r.coerceArena, cancel,
		"set common type boolean", "set common type text",
		errSetStatementConfig, true,
	)
}

func coerceUnionResultColumns(
	result *Result,
	coercions []setStatementColumnCoercion,
	arena *[]byte,
	cancel *CancelFlag,
	boolOp, textOp string,
	invalidErr error,
	recomputeBudget bool,
) error {
	if result == nil || len(coercions) == 0 {
		return nil
	}
	*arena = (*arena)[:0]
	payload := int64(0)
	visited := 0
	for column := range result.Columns {
		coercion := setStatementColumnCoercion{}
		if column < len(coercions) {
			coercion = coercions[column]
		}
		if !recomputeBudget && coercion.target == OutputJSON {
			continue
		}
		rightKind := TypeAny
		if !recomputeBudget {
			rightKind = TypeString
			if coercion.target == OutputSQLBool {
				rightKind = TypeBool
			}
		}
		cells := result.Columns[column].Cells
		for row := range cells {
			if err := cancel.checkpoint(visited); err != nil {
				return err
			}
			visited++
			if coercion.target != OutputJSON {
				cell, err := coerceUnionCell(
					cells[row], coercion, arena, boolOp, textOp, rightKind, invalidErr,
				)
				if err != nil {
					return err
				}
				cells[row] = cell
			}
			if recomputeBudget {
				payload = saturatedBytes(payload, resultCellPayloadBytes(cells[row]))
			}
		}
	}
	if recomputeBudget {
		required, err := result.checkResultBudget(
			len(result.Columns), result.RowCount, payload,
		)
		if err != nil {
			return err
		}
		result.resultBytesUsed = required
		return nil
	}
	return cancel.err()
}

func coerceUnionCell(
	cell Cell,
	coercion setStatementColumnCoercion,
	arena *[]byte,
	boolOp, textOp string,
	rightKind ValueType,
	invalidErr error,
) (Cell, error) {
	if cell.kind == TypeNull {
		return cell, nil
	}
	switch coercion.target {
	case OutputSQLBool:
		if cell.kind == TypeBool {
			return cell, nil
		}
		if cell.kind != TypeString {
			return Cell{}, &ScalarTypeError{
				Pos: coercion.pos, Operation: boolOp,
				Left: cell.kind, Right: rightKind,
			}
		}
		value, ok := pginput.Boolean(cell.text)
		if !ok {
			return Cell{}, &ScalarInvalidTextError{
				Pos: coercion.pos, Target: "BOOLEAN",
			}
		}
		return cellFromScalar(scalar{kind: kindBool, bval: value}), nil
	case OutputSQLText, OutputSQLVarchar, OutputSQLName, OutputSQLBPChar:
		switch cell.kind {
		case TypeString:
			return cell, nil
		case TypeBool:
			text := "false"
			if cell.flag&cellTrue != 0 {
				text = "true"
			}
			return Cell{kind: TypeString, text: text}, nil
		case TypeNumber:
			raw := cell.raw
			if len(raw) == 0 {
				start := len(*arena)
				*arena = cell.AppendJSON(*arena)
				raw = (*arena)[start:len(*arena):len(*arena)]
			}
			return Cell{kind: TypeString, text: byteview.String(raw)}, nil
		default:
			return Cell{}, &ScalarTypeError{
				Pos: coercion.pos, Operation: textOp,
				Left: cell.kind, Right: rightKind,
			}
		}
	default:
		return Cell{}, fmt.Errorf("query: invalid coercion target %d: %w", coercion.target, invalidErr)
	}
}

func (r *Result) prepareNamedColumns(names []string, rows int) {
	columns := len(names)
	if cap(r.Columns) < columns {
		r.Columns = make([]ResultColumn, columns)
	} else {
		for column := columns; column < len(r.Columns); column++ {
			clear(r.Columns[column].Cells)
			r.Columns[column] = ResultColumn{}
		}
		r.Columns = r.Columns[:columns]
	}
	for column := 0; column < columns; column++ {
		cells := r.Columns[column].Cells
		if rows < len(cells) {
			clear(cells[rows:])
		}
		r.Columns[column].Header = names[column]
		r.Columns[column].Cells = resize(cells, rows)
	}
}

func validateSetStatementLeafResult(
	source, columns int,
	result *Result,
	cursor Cursor,
) error {
	if len(result.Columns) != columns {
		return &SetTreeArityError{
			Node: source, Left: columns, Right: len(result.Columns),
		}
	}
	if result.RowCount < 0 {
		return fmt.Errorf(
			"query: prepared set leaf %d returned negative row count %d: %w",
			source, result.RowCount, ErrSetTreeSource,
		)
	}
	if result.resultBytesUsed < 0 {
		return fmt.Errorf(
			"query: prepared set leaf %d returned negative result bytes %d: %w",
			source, result.resultBytesUsed, ErrSetTreeSource,
		)
	}
	for column := range result.Columns {
		if len(result.Columns[column].Cells) != result.RowCount {
			return fmt.Errorf(
				"query: prepared set leaf %d column %d has %d cells for %d rows: %w",
				source, column, len(result.Columns[column].Cells), result.RowCount,
				ErrSetTreeSource,
			)
		}
	}
	if cursor.res != result || cursor.st == nil || cursor.st.outputs != columns {
		return fmt.Errorf(
			"query: prepared set leaf %d returned a detached %d-column cursor: %w",
			source, columns, ErrSetTreeSource,
		)
	}
	return nil
}

func setStatementLeafSource(src Source, outer, collection string) (Source, error) {
	if src.kind == sourceFileOverlay && collection == outer {
		return src, nil
	}
	return src.subquerySource(outer, collection)
}

func (r *setStatementRuntime) consumeSetTreeResult(
	result SetTreeResult,
	cancel *CancelFlag,
) error {
	r.observeIntermediate(r.tree.PeakBytes())
	if result.Columns() != len(r.desc.names) {
		return &SetTreeArityError{
			Node: r.desc.plan.Root, Left: len(r.desc.names), Right: result.Columns(),
		}
	}
	if r.consumer != nil {
		return r.consumer.consumePreparedSetResult(r, result, cancel)
	}
	return r.parent.Result.materializeSetStatement(result, r.desc.names, r.parent.Options, cancel)
}

func (r *setStatementRuntime) observeIntermediate(bytes int64) {
	if bytes > r.peak {
		r.peak = bytes
	}
}

func (r *setStatementRuntime) PeakIntermediateBytes() int64 {
	if r == nil {
		return 0
	}
	return r.peak
}

func (dst *Result) materializeSetStatement(
	source SetTreeResult,
	names []string,
	options ExecOptions,
	cancel *CancelFlag,
) (err error) {
	rows, columns := source.Rows(), source.Columns()
	rowLimit, byteLimit, err := normalizeResultBudget(options)
	if err != nil {
		return err
	}
	dst.beginResultBudget(rowLimit, byteLimit)
	defer func() {
		if err != nil {
			dst.abortResult()
		}
	}()

	payload := int64(0)
	ownedPayload := int64(0)
	for row := 0; row < rows; row++ {
		if err = cancel.checkpoint(row); err != nil {
			return err
		}
		for column := 0; column < columns; column++ {
			if err = cancel.checkpoint(column); err != nil {
				return err
			}
			payload = saturatedBytes(
				payload, resultCellPayloadBytes(source.Cell(row, column)),
			)
			ownedPayload = saturatedBytes(
				ownedPayload, resultCellOwnedBytes(source.Cell(row, column)),
			)
		}
	}
	required, err := dst.checkResultBudget(columns, rows, payload)
	if err != nil {
		return err
	}
	if payload > int64(math.MaxInt) || ownedPayload > int64(math.MaxInt) {
		return dst.resultByteBudgetError(rows, math.MaxInt64)
	}
	if err = cancel.err(); err != nil {
		return err
	}

	dst.prepareNamedColumns(names, rows)
	dst.fileData.resetExact(int(ownedPayload))
	dst.resultBytesUsed = required
	for row := 0; row < rows; row++ {
		if err = cancel.checkpoint(row); err != nil {
			return err
		}
		for column := 0; column < columns; column++ {
			if err = cancel.checkpoint(column); err != nil {
				return err
			}
			dst.Columns[column].Cells[row] = dst.ownFileCell(source.Cell(row, column))
		}
	}
	if int64(dst.fileData.len()) != ownedPayload {
		return fmt.Errorf(
			"query: set statement result copied %d payload bytes after sizing %d: %w",
			dst.fileData.len(), ownedPayload, errRelationSpoolSizing,
		)
	}
	if err = cancel.err(); err != nil {
		return err
	}
	dst.RowCount = rows
	return nil
}

func (dst *ExecStats) mergeSetStatement(src ExecStats) {
	dst.Workers = max(dst.Workers, src.Workers)
	dst.RowsTotal = saturatedSetStatementUint64(dst.RowsTotal, src.RowsTotal)
	dst.RowsScanned = saturatedSetStatementUint64(dst.RowsScanned, src.RowsScanned)
	dst.ProjectedRows = saturatedSetStatementUint64(dst.ProjectedRows, src.ProjectedRows)
	dst.Batches = saturatedSetStatementUint64(dst.Batches, src.Batches)
	dst.PeakBatchRows = max(dst.PeakBatchRows, src.PeakBatchRows)
	dst.PeakBatchBytes = max(dst.PeakBatchBytes, src.PeakBatchBytes)
	dst.BufferedBytes = max(dst.BufferedBytes, src.BufferedBytes)
	dst.SpillRuns = saturatedSetStatementUint64(dst.SpillRuns, src.SpillRuns)
	dst.SpilledBytes = saturatedBytes(dst.SpilledBytes, src.SpilledBytes)
	dst.PrimaryRangeBounded = dst.PrimaryRangeBounded || src.PrimaryRangeBounded
	dst.IndexBounded = dst.IndexBounded || src.IndexBounded
	dst.IndexLookups = saturatedIntAdd(dst.IndexLookups, src.IndexLookups)
	dst.IndexPostingPages = saturatedIntAdd(dst.IndexPostingPages, src.IndexPostingPages)
	dst.IndexCertificateRows = saturatedSetStatementUint64(
		dst.IndexCertificateRows, src.IndexCertificateRows,
	)
	dst.IndexRecheckRows = saturatedSetStatementUint64(dst.IndexRecheckRows, src.IndexRecheckRows)
	dst.CandidateRows = saturatedSetStatementUint64(dst.CandidateRows, src.CandidateRows)
	dst.CandidateChunks = saturatedIntAdd(dst.CandidateChunks, src.CandidateChunks)
	dst.CoveringColumns = saturatedIntAdd(dst.CoveringColumns, src.CoveringColumns)
	dst.TokenFilterRows = saturatedSetStatementUint64(dst.TokenFilterRows, src.TokenFilterRows)
	dst.TokenFilterFallbackRows = saturatedSetStatementUint64(
		dst.TokenFilterFallbackRows, src.TokenFilterFallbackRows,
	)
	dst.JoinMemberships = saturatedIntAdd(dst.JoinMemberships, src.JoinMemberships)
	dst.JoinLookups = saturatedIntAdd(dst.JoinLookups, src.JoinLookups)
	dst.JoinKeys = saturatedSetStatementUint64(dst.JoinKeys, src.JoinKeys)
	dst.JoinProbes = saturatedSetStatementUint64(dst.JoinProbes, src.JoinProbes)
	dst.JoinFilters = saturatedIntAdd(dst.JoinFilters, src.JoinFilters)
	dst.JoinFilterKeys = saturatedSetStatementUint64(dst.JoinFilterKeys, src.JoinFilterKeys)
	dst.JoinFilterRejected = saturatedSetStatementUint64(
		dst.JoinFilterRejected, src.JoinFilterRejected,
	)
	dst.JoinBuilds = saturatedIntAdd(dst.JoinBuilds, src.JoinBuilds)
	dst.JoinBuildRows = saturatedSetStatementUint64(dst.JoinBuildRows, src.JoinBuildRows)
	dst.JoinPairs = saturatedSetStatementUint64(dst.JoinPairs, src.JoinPairs)
}

func saturatedSetStatementUint64(left, right uint64) uint64 {
	if left > math.MaxUint64-right {
		return math.MaxUint64
	}
	return left + right
}

func (r *setStatementRuntime) Release() {
	if r == nil || r.running.Load() {
		return
	}
	r.tree.Release()
	for exec := range r.execs {
		r.execs[exec].Release()
	}
	r.execs = nil
	r.cursor = Statement{}
	r.consumer = nil
	r.desc = nil
	r.parent = nil
	r.source = Source{}
	r.args = nil
	r.peak = 0
	r.coerceArena = nil
	r.sqlOwner = nil
}
