package query

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb-ext/filterterm"
	"github.com/thesyncim/vibedb-ext/qcell"
	"github.com/thesyncim/vibedb-ext/windowkernel"
)

// windowFunctionKind is independent of the SQL AST. Lowering supplies only
// ordinal input columns and already-validated window metadata.
type windowFunctionKind = windowkernel.FunctionKind

const (
	windowRowNumber   = windowkernel.RowNumber
	windowRank        = windowkernel.Rank
	windowDenseRank   = windowkernel.DenseRank
	windowLag         = windowkernel.Lag
	windowLead        = windowkernel.Lead
	windowCount       = windowkernel.Count
	windowSum         = windowkernel.Sum
	windowAvg         = windowkernel.Avg
	windowMin         = windowkernel.Min
	windowMax         = windowkernel.Max
	windowNTile       = windowkernel.NTile
	windowPercentRank = windowkernel.PercentRank
	windowCumeDist    = windowkernel.CumeDist
	windowFirstValue  = windowkernel.FirstValue
	windowLastValue   = windowkernel.LastValue
	windowNthValue    = windowkernel.NthValue
)

type windowNullOrder = windowkernel.NullOrder

const (
	windowNullsFirst = windowkernel.NullsFirst
	windowNullsLast  = windowkernel.NullsLast
)

type windowOrderKey struct {
	column     int
	descending bool
	nulls      windowNullOrder
}

type windowFrameBoundKind = windowkernel.FrameBoundKind

const (
	windowUnboundedPreceding = windowkernel.UnboundedPreceding
	windowPreceding          = windowkernel.Preceding
	windowCurrentRow         = windowkernel.CurrentRow
	windowFollowing          = windowkernel.Following
	windowUnboundedFollowing = windowkernel.UnboundedFollowing
)

type windowFrameBound struct {
	kind        windowFrameBoundKind
	offset      int
	rangeOffset scalar
}

type windowRowsFrame struct {
	unit      windowFrameUnit
	start     windowFrameBound
	end       windowFrameBound
	exclusion windowFrameExclusion
}

type windowFrameUnit = windowkernel.FrameUnit

const (
	windowFrameRows   = windowkernel.FrameRows
	windowFrameGroups = windowkernel.FrameGroups
	windowFrameRange  = windowkernel.FrameRange
)

type windowFrameExclusion = windowkernel.FrameExclusion

const (
	windowExcludeNoOthers   = windowkernel.ExcludeNoOthers
	windowExcludeCurrentRow = windowkernel.ExcludeCurrentRow
	windowExcludeGroup      = windowkernel.ExcludeGroup
	windowExcludeTies       = windowkernel.ExcludeTies
)

type windowNullTreatment = windowkernel.NullTreatment

const (
	windowRespectNulls = windowkernel.RespectNulls
	windowIgnoreNulls  = windowkernel.IgnoreNulls
)

type windowFunctionSpec struct {
	kind          windowFunctionKind
	column        int
	offset        int
	buckets       int
	nth           int
	frame         windowRowsFrame
	defaultVal    scalar
	hasDefault    bool
	nullTreatment windowNullTreatment
	fromLast      bool
	hasFilter     bool
	filterColumn  int
	distinct      bool
	float         bool
	order         ExtremeOrder
}

// windowPlan is borrowed for one synchronous execution.
type windowPlan struct {
	partition []int
	order     []windowOrderKey
	functions []windowFunctionSpec
}

var (
	errWindowInput = windowkernel.ErrWindowInput
	errWindowPlan  = windowkernel.ErrWindowPlan
	errWindowFrame = windowkernel.ErrWindowFrame
	errWindowSize  = windowkernel.ErrWindowSize
	errWindowAlias = windowkernel.ErrWindowAlias
)

func toQScalar(s scalar) qcell.Scalar {
	switch s.kind {
	case kindNull:
		return qcell.Scalar{Kind: qcell.KindNull, Raw: s.raw}
	case kindBool:
		return qcell.Scalar{Kind: qcell.KindBool, Bval: s.bval, Raw: s.raw}
	case kindNumber:
		return qcell.Scalar{Kind: qcell.KindNumber, Num: s.num, IsInt: s.isInt, Ival: s.ival, Raw: s.raw}
	case kindString:
		return qcell.Scalar{Kind: qcell.KindString, Sval: s.sval, Raw: s.raw}
	default:
		return qcell.Scalar{Kind: qcell.KindContainer, Sval: s.sval, Raw: s.raw}
	}
}

func toQCell(c Cell) qcell.Cell {
	switch c.kind {
	case TypeNull:
		if c.flag&cellMissing != 0 {
			return qcell.MissingCell()
		}
		return qcell.NullCell()
	case TypeBool:
		return qcell.BoolCell(c.flag&cellTrue != 0)
	case TypeNumber:
		if c.flag&cellInteger != 0 {
			return qcell.Cell{Kind: qcell.KindNumber, IsInt: true, Int: int64(c.word), Word: c.word, Raw: c.raw}
		}
		return qcell.Cell{Kind: qcell.KindNumber, Word: c.word, Raw: c.raw}
	case TypeString:
		return qcell.Cell{Kind: qcell.KindString, Text: c.text, Raw: c.raw}
	case TypeJSON:
		return qcell.Cell{Kind: qcell.KindContainer, Raw: c.raw, Text: c.text}
	default:
		return qcell.NullCell()
	}
}

func fromQCell(c qcell.Cell) Cell {
	switch c.Kind {
	case qcell.KindNull:
		flag := cellFlag(0)
		if c.IsMissing() {
			flag = cellMissing
		}
		return Cell{kind: TypeNull, flag: flag, raw: nullBytes}
	case qcell.KindBool:
		if c.Bool {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
		return Cell{kind: TypeBool, raw: falseBytes}
	case qcell.KindNumber:
		if c.IsInt {
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(c.Int), raw: c.Raw}
		}
		if len(c.Raw) == 0 && c.Word != 0 {
			return Cell{kind: TypeNumber, word: c.Word}
		}
		return Cell{kind: TypeNumber, flag: cellNumberRaw, word: c.Word, raw: c.Raw}
	case qcell.KindString:
		return Cell{kind: TypeString, text: c.Text, raw: c.Raw}
	default:
		return Cell{kind: TypeJSON, raw: c.Raw, text: c.Text}
	}
}

func (input *relationSpool) compareWindowOrderCells(left, right spoolCell, key windowOrderKey) int {
	return windowkernel.CompareOrderValues(
		toQScalar(input.scalarOf(left)),
		toQScalar(input.scalarOf(right)),
		windowkernel.OrderKey{
			Column:     key.column,
			Descending: key.descending,
			Nulls:      key.nulls,
		},
	)
}

func mapWindowErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, qcell.ErrCanceled) {
		return ErrCanceled
	}
	var bErr *qcell.IntermediateBudgetError
	if errors.As(err, &bErr) {
		return &IntermediateBudgetError{
			Resource: bErr.Resource,
			Bytes:    bErr.Bytes,
			Limit:    bErr.Limit,
		}
	}
	return err
}

// windowExecutor is a single-owner prepared physical operator backed by
// github.com/thesyncim/vibedb-ext/windowkernel.
type windowExecutor struct {
	inner        windowkernel.Executor
	inSpool      qcell.Spool
	budget       qcell.IntermediateBudget
	result       relationSpool
	orderScratch []windowkernel.OrderKey
	funcScratch  []windowkernel.FunctionSpec
}

func (e *windowExecutor) relation() *relationSpool { return &e.result }

func (e *windowExecutor) release() {
	if e == nil {
		return
	}
	e.inner.Release()
	e.inSpool.Release()
	e.result.release()
	e.orderScratch = nil
	e.funcScratch = nil
}

func (e *windowExecutor) execute(
	input *relationSpool,
	plan *windowPlan,
	frame *statementFrame,
	cancel *CancelFlag,
) (int64, error) {
	if input == nil || plan == nil {
		return 0, errWindowInput
	}
	if err := cancel.err(); err != nil {
		return 0, err
	}
	if e.result.columns != nil && len(input.columns) > 0 && &e.result == input {
		return 0, errWindowAlias
	}
	var qCancel *qcell.CancelFlag
	if cancel != nil {
		qCancel = &qcell.CancelFlag{}
		if cancel.Canceled() {
			qCancel.Cancel()
		}
	}
	rows := input.rows
	cols := len(input.columns)
	var payload int64
	for c := range cols {
		for r := range rows {
			qc := toQCell(cellFromScalar(input.scalarAt(c, r)))
			payload += int64(qcell.EncodedCellJSONBytes(qc))
			if qc.Kind == qcell.KindString && len(qc.Text) > 0 && len(qc.Raw) > 0 && bytes.IndexByte(qc.Raw, '\\') >= 0 {
				payload += int64(len(qc.Text))
			}
		}
	}
	if err := e.inSpool.Begin(rows, cols, payload); err != nil {
		return 0, mapWindowErr(err)
	}
	for c := range cols {
		for r := range rows {
			if err := cancel.checkpoint(r); err != nil {
				e.inSpool.Reset()
				return 0, err
			}
			sc, err := e.inSpool.OwnCell(toQCell(cellFromScalar(input.scalarAt(c, r))), qCancel)
			if err != nil {
				e.inSpool.Reset()
				return 0, mapWindowErr(err)
			}
			e.inSpool.Columns[c].Cells[r] = sc
		}
	}
	if cap(e.orderScratch) < len(plan.order) {
		e.orderScratch = make([]windowkernel.OrderKey, len(plan.order))
	}
	order := e.orderScratch[:len(plan.order)]
	for i, k := range plan.order {
		order[i] = windowkernel.OrderKey{Column: k.column, Descending: k.descending, Nulls: k.nulls}
	}
	if cap(e.funcScratch) < len(plan.functions) {
		e.funcScratch = make([]windowkernel.FunctionSpec, len(plan.functions))
	}
	funcs := e.funcScratch[:len(plan.functions)]
	for i, f := range plan.functions {
		funcs[i] = windowkernel.FunctionSpec{
			Kind:    f.kind,
			Column:  f.column,
			Offset:  f.offset,
			Buckets: f.buckets,
			Nth:     f.nth,
			Frame: windowkernel.Frame{
				Unit:      f.frame.unit,
				Start:     windowkernel.FrameBound{Kind: f.frame.start.kind, Offset: f.frame.start.offset, RangeOffset: toQScalar(f.frame.start.rangeOffset)},
				End:       windowkernel.FrameBound{Kind: f.frame.end.kind, Offset: f.frame.end.offset, RangeOffset: toQScalar(f.frame.end.rangeOffset)},
				Exclusion: f.frame.exclusion,
			},
			DefaultVal:    toQScalar(f.defaultVal),
			HasDefault:    f.hasDefault,
			NullTreatment: f.nullTreatment,
			FromLast:      f.fromLast,
			HasFilter:     f.hasFilter,
			FilterColumn:  f.filterColumn,
			Distinct:      f.distinct,
			Float:         f.float,
			Order:         qcell.ExtremeOrder(f.order),
		}
	}
	if frame != nil {
		e.budget.Begin(frame.intermediate.remaining())
	} else {
		e.budget.Begin(-1)
	}
	wkPlan := windowkernel.Plan{Partition: plan.partition, Order: order, Functions: funcs}
	_, err := e.inner.Execute(&e.inSpool, &wkPlan, &e.budget, qCancel)
	e.inSpool.Reset()
	if err != nil {
		e.result.reset()
		return 0, mapWindowErr(err)
	}
	res := e.inner.Result()
	outRows := res.Rows
	outCols := res.ColumnCount()
	var outPayload int64
	for c := range outCols {
		for r := range outRows {
			outPayload += int64(resultCellPayloadBytes(fromQCell(res.CellAtOrNull(c, r))))
		}
	}
	if err := e.result.begin(outRows, outCols, outPayload); err != nil {
		e.result.reset()
		return 0, err
	}
	for c := range outCols {
		for r := range outRows {
			sc, err := e.result.ownCell(fromQCell(res.CellAtOrNull(c, r)), cancel)
			if err != nil {
				e.result.reset()
				return 0, err
			}
			e.result.columns[c].cells[r] = sc
		}
	}
	e.inner.ResetResult()
	outCharge := relationSpoolRetainedBytes(outRows, outCols, int64(e.result.dataBytes()))
	if frame != nil {
		if err := frame.intermediate.reserve("window result", outCharge); err != nil {
			e.result.reset()
			return 0, err
		}
	}
	return outCharge, nil
}

func validateWindowFrame(frame windowRowsFrame, orderKeyCount ...int) error {
	if len(orderKeyCount) > 1 {
		return errWindowFrame
	}
	count := -1
	if len(orderKeyCount) == 1 {
		count = orderKeyCount[0]
	}
	return validateWindowFramePlan(frame, count)
}

func validateWindowFramePlan(frame windowRowsFrame, orderKeys int) error {
	if frame.unit > windowFrameRange || frame.exclusion > windowExcludeTies ||
		frame.start.kind > windowUnboundedFollowing || frame.end.kind > windowUnboundedFollowing {
		return errWindowFrame
	}
	if frame.start.kind == windowUnboundedFollowing ||
		frame.end.kind == windowUnboundedPreceding {
		return errWindowFrame
	}
	if !validateWindowFrameBound(frame.unit, frame.start) ||
		!validateWindowFrameBound(frame.unit, frame.end) {
		return errWindowFrame
	}
	if frame.unit == windowFrameRange && windowFrameHasOffset(frame) && orderKeys != 1 {
		return errWindowFrame
	}
	if compareWindowBounds(frame.unit, frame.start, frame.end) > 0 {
		return errWindowFrame
	}
	return nil
}

func validateWindowFrameBound(unit windowFrameUnit, bound windowFrameBound) bool {
	bounded := bound.kind == windowPreceding || bound.kind == windowFollowing
	if unit == windowFrameRange {
		if !bounded {
			return bound.offset == 0 && windowScalarUnset(bound.rangeOffset)
		}
		if bound.offset != 0 || bound.rangeOffset.kind != kindNumber ||
			len(bound.rangeOffset.num) == 0 {
			return false
		}
		offset := filterterm.ParseDecimal(bound.rangeOffset.num)
		return offset.Zero || !offset.Neg
	}
	if !windowScalarUnset(bound.rangeOffset) {
		return false
	}
	if !bounded {
		return bound.offset == 0
	}
	return bound.offset >= 0
}

func windowScalarUnset(value scalar) bool {
	return value.kind == kindNull && !value.bval && len(value.num) == 0 &&
		!value.isInt && value.ival == 0 && value.sval == "" && value.raw == nil
}

func windowFrameHasOffset(frame windowRowsFrame) bool {
	return frame.start.kind == windowPreceding || frame.start.kind == windowFollowing ||
		frame.end.kind == windowPreceding || frame.end.kind == windowFollowing
}

func compareWindowBounds(unit windowFrameUnit, left, right windowFrameBound) int {
	left = normalizeZeroWindowBound(left)
	right = normalizeZeroWindowBound(right)
	if left.kind != right.kind {
		if left.kind < right.kind {
			return -1
		}
		return 1
	}
	switch left.kind {
	case windowPreceding:
		if unit == windowFrameRange {
			return compareScalar(right.rangeOffset, left.rangeOffset)
		}
		return compareInts(right.offset, left.offset)
	case windowFollowing:
		if unit == windowFrameRange {
			return compareScalar(left.rangeOffset, right.rangeOffset)
		}
		return compareInts(left.offset, right.offset)
	default:
		return 0
	}
}

func normalizeZeroWindowBound(bound windowFrameBound) windowFrameBound {
	zero := bound.offset == 0
	if bound.rangeOffset.kind == kindNumber {
		zero = filterterm.ParseDecimal(bound.rangeOffset.num).Zero
	}
	if (bound.kind == windowPreceding || bound.kind == windowFollowing) && zero {
		bound.kind = windowCurrentRow
	}
	return bound
}

func compareInts(left, right int) int {
	switch {
	case left < right:
		return -1
	case left > right:
		return 1
	default:
		return 0
	}
}
