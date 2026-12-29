package query

import (
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"reflect"
)

const (
	windowIntSize int64 = wordBytes
	windowU32Size int64 = 4
)

var windowDistinctEntrySize = int64(reflect.TypeFor[windowDistinctEntry]().Size())

// windowFunctionKind is independent of the SQL AST. Lowering supplies only
// ordinal input columns and already-validated window metadata.
type windowFunctionKind uint8

const (
	windowRowNumber windowFunctionKind = iota
	windowRank
	windowDenseRank
	windowLag
	windowLead
	windowCount
	windowSum
	windowAvg
	windowMin
	windowMax
	windowNTile
	windowPercentRank
	windowCumeDist
	windowFirstValue
	windowLastValue
	windowNthValue
)

type windowNullOrder uint8

const (
	windowNullsFirst windowNullOrder = iota
	windowNullsLast
)

type windowOrderKey struct {
	column     int
	descending bool
	nulls      windowNullOrder
}

type windowFrameBoundKind uint8

const (
	windowUnboundedPreceding windowFrameBoundKind = iota
	windowPreceding
	windowCurrentRow
	windowFollowing
	windowUnboundedFollowing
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

type windowFrameUnit uint8

const (
	windowFrameRows windowFrameUnit = iota
	windowFrameGroups
	windowFrameRange
)

type windowFrameExclusion uint8

const (
	windowExcludeNoOthers windowFrameExclusion = iota
	windowExcludeCurrentRow
	windowExcludeGroup
	windowExcludeTies
)

// windowNullTreatment is physical metadata for the SQL null-treatment clause.
// The zero value deliberately preserves the historical/default RESPECT NULLS
// behavior. The engine's explicit null and missing marker are both SQL NULL
// for navigation, while a selected missing value remains distinguishable in
// the published result under RESPECT NULLS.
type windowNullTreatment uint8

const (
	windowRespectNulls windowNullTreatment = iota
	windowIgnoreNulls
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
	// float marks SUM or AVG over a float8 argument, which answers float8.
	float bool
	// order is MIN or MAX's ordering for the argument type.
	order ExtremeOrder
}

// windowPlan is borrowed for one synchronous execution. The kernel never
// retains these slices, which lets prepared lowering own metadata inline.
type windowPlan struct {
	partition []int
	order     []windowOrderKey
	functions []windowFunctionSpec
}

var (
	errWindowInput = errors.New("query: malformed window input")
	errWindowPlan  = errors.New("query: invalid window plan")
	errWindowFrame = errors.New("query: invalid window frame")
	errWindowSize  = errors.New("query: window size overflow")
	errWindowAlias = errors.New("query: window output aliases input")
)

// windowExecutor is a single-owner prepared physical operator. Its output has
// one column per function, indexed by original input row ordinal; the internal
// PARTITION/ORDER permutation never reorders the surrounding relation.
// execute is not safe for concurrent calls on one executor. Independent
// executors may read the same immutable relation concurrently.
type windowExecutor struct {
	order             []int
	sortScratch       []int
	radixPartKeys     []uint64
	radixOrdKeys      []uint64
	radixPartNull     []byte
	radixOrdNull      []byte
	radixHist         []int
	deque             []int
	dequePos          []int32
	dequeVals         []int64
	extrema           []int
	groups            []int
	nonNull           []int
	distinctGroupMask uint64
	distinctCtrl      []byte
	distinctSlots     []uint32
	distinctEntries   []windowDistinctEntry
	numberOut         []byte
	negative          []byte
	// numeric prints SUM and AVG with PostgreSQL's numeric scale, and scales
	// keeps the frame's input display scales so that scale survives
	// inverse transitions.
	numeric sqlScalarDecimal
	scales  windowScales

	aggregate       numberAcc
	rangeTarget     decimalSum
	rangeCandidate  decimalSum
	aggregateLease  aggregateLease
	aggregateBudget aggregateBudget
	distinctSeed    maphash.Seed
	distinctReady   bool

	result relationSpool
}

func (e *windowExecutor) relation() *relationSpool {
	if e == nil {
		return nil
	}
	return &e.result
}

// release drops every retained high-water buffer. It is idempotent; the zero
// value and a released executor are both ready for another execution.
func (e *windowExecutor) release() {
	if e == nil {
		return
	}
	*e = windowExecutor{}
}

func (e *windowExecutor) execute(
	input *relationSpool,
	plan *windowPlan,
	frame *statementFrame,
	cancel *CancelFlag,
) (charge int64, err error) {
	shape, baseCharge, resultWasEmpty, workReserved, baseReserved, err := e.beginExecute(input, plan, frame, cancel)
	if err != nil {
		return 0, err
	}
	var writer windowOutputWriter
	defer func() {
		e.finishExecuteDeferred(err, resultWasEmpty, frame, shape.workCharge, workReserved, baseReserved, writer.reservedPayload)
	}()
	if err = e.sortRows(input, plan, cancel); err != nil {
		return 0, err
	}
	writer, baseReserved, err = e.beginResultWriter(shape, baseCharge, frame, cancel)
	if err != nil {
		return 0, err
	}
	if err = e.walk(input, plan, shape, &writer, cancel); err != nil {
		return 0, err
	}
	charge, err = e.completeExecute(shape, frame, &writer, baseReserved, cancel)
	if err != nil {
		return 0, err
	}
	workReserved = false
	return charge, nil
}

func (e *windowExecutor) beginExecute(
	input *relationSpool,
	plan *windowPlan,
	frame *statementFrame,
	cancel *CancelFlag,
) (shape windowExecutionShape, baseCharge int64, resultWasEmpty, workReserved bool, baseReserved int64, err error) {
	if e == nil || frame == nil {
		return shape, 0, false, false, 0, fmt.Errorf("%w: nil executor or statement frame", errWindowInput)
	}
	if input == &e.result {
		return shape, 0, false, false, 0, errWindowAlias
	}
	resultWasEmpty = cap(e.result.columns) == 0 && e.result.dataCapacity() == 0
	e.result.reset()
	e.resetTransient()
	if err = cancel.err(); err != nil {
		return shape, 0, resultWasEmpty, false, 0, err
	}
	shape, err = input.measureWindowExecution(plan, cancel)
	if err != nil {
		return shape, 0, resultWasEmpty, false, 0, err
	}
	if err = frame.intermediate.reserve("window workspace", shape.workCharge); err != nil {
		return shape, 0, resultWasEmpty, false, 0, err
	}
	workReserved = true
	if err = e.prepare(shape, cancel); err != nil {
		frame.intermediate.release(shape.workCharge)
		return shape, 0, resultWasEmpty, false, 0, err
	}
	baseCharge = relationSpoolRetainedBytes(shape.rows, shape.functions, 0)
	if baseCharge == math.MaxInt64 {
		frame.intermediate.release(shape.workCharge)
		return shape, 0, resultWasEmpty, false, 0, errWindowSize
	}
	return shape, baseCharge, resultWasEmpty, workReserved, 0, nil
}

func (e *windowExecutor) beginResultWriter(
	shape windowExecutionShape,
	baseCharge int64,
	frame *statementFrame,
	cancel *CancelFlag,
) (windowOutputWriter, int64, error) {
	if err := frame.intermediate.reserve("window result", baseCharge); err != nil {
		return windowOutputWriter{}, 0, err
	}
	if err := e.result.beginGrow(shape.rows, shape.functions); err != nil {
		return windowOutputWriter{}, baseCharge, err
	}
	return windowOutputWriter{
		dst:        &e.result,
		frame:      frame,
		cancel:     cancel,
		baseCharge: baseCharge,
		initialCap: windowInitialDataHint(shape.rows, shape.functions),
	}, baseCharge, nil
}

func (e *windowExecutor) finishExecuteDeferred(
	err error,
	resultWasEmpty bool,
	frame *statementFrame,
	workCharge int64,
	workReserved bool,
	baseReserved, writerReserved int64,
) {
	if err != nil {
		if resultWasEmpty {
			e.result.release()
		} else {
			e.result.reset()
		}
		e.resetTransient()
		if held := baseReserved + writerReserved; held > 0 {
			frame.intermediate.release(held)
		}
	}
	if workReserved {
		frame.intermediate.release(workCharge)
	}
}

func (e *windowExecutor) completeExecute(
	shape windowExecutionShape,
	frame *statementFrame,
	writer *windowOutputWriter,
	baseReserved int64,
	cancel *CancelFlag,
) (int64, error) {
	if slack := writer.reservedPayload - writer.payload; slack > 0 {
		frame.intermediate.release(slack)
		writer.reservedPayload -= slack
	}
	if int64(e.result.dataBytes()) != writer.payload {
		return 0, fmt.Errorf(
			"%w: published payload %d, data %d",
			errWindowSize, writer.payload, e.result.dataBytes(),
		)
	}
	charge := relationSpoolRetainedBytes(shape.rows, shape.functions, writer.payload)
	if charge == math.MaxInt64 || charge != baseReserved+writer.reservedPayload {
		return 0, errWindowSize
	}
	if err := cancel.err(); err != nil {
		return 0, err
	}
	e.result.rows = shape.rows
	e.result.plannedData = e.result.dataBytes()
	frame.intermediate.release(shape.workCharge)
	e.resetTransient()
	return charge, nil
}

func (e *windowExecutor) resetTransient() {
	if e == nil {
		return
	}
	e.order = e.order[:0]
	e.sortScratch = e.sortScratch[:0]
	e.radixPartKeys = e.radixPartKeys[:0]
	e.radixOrdKeys = e.radixOrdKeys[:0]
	e.radixPartNull = e.radixPartNull[:0]
	e.radixOrdNull = e.radixOrdNull[:0]
	e.radixHist = e.radixHist[:0]
	e.deque = e.deque[:0]
	e.dequePos = e.dequePos[:0]
	e.dequeVals = e.dequeVals[:0]
	e.extrema = e.extrema[:0]
	e.groups = e.groups[:0]
	e.nonNull = e.nonNull[:0]
	e.distinctEntries = e.distinctEntries[:0]
	e.numberOut = e.numberOut[:0]
	e.negative = e.negative[:0]
	e.aggregate.reset()
	e.scales.reset()
	e.rangeTarget.reset()
	e.rangeCandidate.reset()
}

func ensureSliceLen[T any](s []T, n int) []T {
	if n == 0 {
		return s[:0]
	}
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}

func (e *windowExecutor) prepare(shape windowExecutionShape, cancel *CancelFlag) error {
	e.order = ensureSliceLen(e.order, shape.rows)
	e.sortScratch = ensureSliceLen(e.sortScratch, shape.rows)
	partN, ordN, histN := 0, 0, 0
	if shape.needsRadixPart {
		partN = shape.rows
	}
	if shape.needsRadixOrd {
		ordN = shape.rows
	}
	if shape.needsRadixPart || shape.needsRadixOrd {
		histN = radix11Passes * radix11Buckets
	}
	e.radixPartKeys = ensureSliceLen(e.radixPartKeys, partN)
	e.radixPartNull = ensureSliceLen(e.radixPartNull, partN)
	e.radixOrdKeys = ensureSliceLen(e.radixOrdKeys, ordN)
	e.radixOrdNull = ensureSliceLen(e.radixOrdNull, ordN)
	e.radixHist = ensureSliceLen(e.radixHist, histN)
	e.dequePos = ensureSliceLen(e.dequePos, shape.intDequeCap)
	e.dequeVals = ensureSliceLen(e.dequeVals, shape.intDequeCap)
	if shape.distinctEntries != 0 && !e.distinctReady {
		e.distinctSeed = maphash.MakeSeed()
		e.distinctReady = true
	}
	return e.prepareSharedScratch(shape, cancel)
}

func (e *windowExecutor) prepareSharedScratch(shape windowExecutionShape, cancel *CancelFlag) error {
	e.sortScratch = ensureSliceLen(e.sortScratch, shape.rows)
	if shape.needsDeque {
		e.deque = ensureSliceCap(e.deque, shape.rows)
	} else {
		e.deque = e.deque[:0]
	}
	e.extrema = ensureSliceLen(e.extrema, shape.extremaEntries)
	if shape.needsGroups {
		e.groups = ensureSliceCap(e.groups, shape.rows+1)
	} else {
		e.groups = e.groups[:0]
	}
	if shape.needsNonNull {
		e.nonNull = ensureSliceCap(e.nonNull, shape.rows)
	} else {
		e.nonNull = e.nonNull[:0]
	}
	if shape.distinctSlots == 0 {
		e.distinctCtrl = e.distinctCtrl[:0]
		e.distinctSlots = e.distinctSlots[:0]
		e.distinctGroupMask = 0
	} else {
		ctrlLen := shape.distinctSlots + swissGroupWidth
		e.distinctCtrl = ensureSliceLen(e.distinctCtrl, ctrlLen)
		if cancel == nil {
			fillSwissCtrlEmpty(e.distinctCtrl)
		} else {
			for i := 0; i < ctrlLen; i += 4096 {
				if err := cancel.checkpoint(i); err != nil {
					return err
				}
				fillSwissCtrlEmpty(e.distinctCtrl[i:min(i+4096, ctrlLen)])
			}
		}
		e.distinctSlots = ensureSliceLen(e.distinctSlots, shape.distinctSlots)
		e.distinctGroupMask = uint64(shape.distinctSlots/swissGroupWidth - 1)
	}
	e.distinctEntries = ensureSliceCap(e.distinctEntries, shape.distinctEntries)
	e.numberOut = ensureSliceCap(e.numberOut, shape.numberOutputBytes)
	e.negative = ensureSliceCap(e.negative, shape.negativeBytes)
	return nil
}

func (e *windowExecutor) nextPartitionEnd(
	input *relationSpool,
	partition []int,
	start int,
	cancel *CancelFlag,
) (int, error) {
	end := start + 1
	for end < len(e.order) {
		equal, err := input.windowPartitionEqual(
			partition, e.order[start], e.order[end], cancel,
		)
		if err != nil {
			return 0, err
		}
		if !equal {
			break
		}
		end++
	}
	return end, nil
}

func (e *windowExecutor) walk(
	input *relationSpool,
	plan *windowPlan,
	shape windowExecutionShape,
	writer *windowOutputWriter,
	cancel *CancelFlag,
) error {
	e.aggregateBudget.begin(shape.aggregateBytes)
	for column, function := range plan.functions {
		if err := cancel.checkpoint(column); err != nil {
			return err
		}
		for start := 0; start < len(e.order); {
			end, err := e.nextPartitionEnd(input, plan.partition, start, cancel)
			if err != nil {
				return err
			}
			if err := e.walkPartition(
				input, plan.order, function, column, start, end, writer, cancel,
			); err != nil {
				return err
			}
			start = end
		}
	}
	return cancel.err()
}

func (e *windowExecutor) walkPartition(
	input *relationSpool,
	order []windowOrderKey,
	function windowFunctionSpec,
	outputColumn, start, end int,
	writer *windowOutputWriter,
	cancel *CancelFlag,
) error {
	count := end - start
	e.groups = e.groups[:0]
	e.nonNull = e.nonNull[:0]
	if windowFunctionUsesFrame(function.kind) && windowFrameNeedsGroups(function.frame) {
		if err := e.buildWindowGroups(input, order, start, end, cancel); err != nil {
			return err
		}
	}
	if function.nullTreatment == windowIgnoreNulls {
		if err := e.buildWindowNonNull(
			input, function.column, start, end, cancel,
		); err != nil {
			return err
		}
	}
	switch function.kind {
	case windowRowNumber:
		for position := 0; position < count; position++ {
			if err := cancel.checkpoint(position); err != nil {
				return err
			}
			row := e.order[start+position]
			if err := writer.put(outputColumn, row, windowIntegerCell(position+1)); err != nil {
				return err
			}
		}
	case windowRank, windowDenseRank, windowPercentRank:
		rank, dense := 1, 1
		lastRatioRank := -1
		var lastRatioCell Cell
		for position := 0; position < count; position++ {
			if err := cancel.checkpoint(position); err != nil {
				return err
			}
			if position != 0 {
				peer, err := input.windowPeers(
					order, e.order[start+position-1], e.order[start+position], cancel,
				)
				if err != nil {
					return err
				}
				if !peer {
					rank = position + 1
					dense++
				}
			}
			cell := windowIntegerCell(rank)
			if function.kind == windowDenseRank {
				cell = windowIntegerCell(dense)
			} else if function.kind == windowPercentRank {
				if rank != lastRatioRank {
					var err error
					lastRatioCell, err = e.windowRatioCell(rank-1, max(count-1, 1))
					if err != nil {
						return err
					}
					lastRatioRank = rank
				}
				cell = lastRatioCell
			}
			if err := writer.put(outputColumn, e.order[start+position], cell); err != nil {
				return err
			}
		}
	case windowCumeDist:
		for groupStart := 0; groupStart < count; {
			groupEnd := groupStart + 1
			for groupEnd < count {
				peer, err := input.windowPeers(
					order, e.order[start+groupStart], e.order[start+groupEnd], cancel,
				)
				if err != nil {
					return err
				}
				if !peer {
					break
				}
				groupEnd++
			}
			cell, err := e.windowRatioCell(groupEnd, count)
			if err != nil {
				return err
			}
			for position := groupStart; position < groupEnd; position++ {
				if err := cancel.checkpoint(position); err != nil {
					return err
				}
				if err := writer.put(outputColumn, e.order[start+position], cell); err != nil {
					return err
				}
			}
			groupStart = groupEnd
		}
	case windowNTile:
		for position := 0; position < count; position++ {
			if err := cancel.checkpoint(position); err != nil {
				return err
			}
			tile, err := windowTile(position, count, function.buckets)
			if err != nil {
				return err
			}
			if err := writer.put(
				outputColumn, e.order[start+position], windowIntegerCell(tile),
			); err != nil {
				return err
			}
		}
	case windowLag, windowLead:
		for position := 0; position < count; position++ {
			if err := cancel.checkpoint(position); err != nil {
				return err
			}
			lead := function.kind == windowLead
			target, ok := windowOffsetPosition(position, count, function.offset, lead)
			if function.nullTreatment == windowIgnoreNulls {
				target, ok = windowNonNullOffsetPosition(
					e.nonNull, position, function.offset, lead,
				)
			}
			cell := nullCell()
			if ok {
				cell = cellFromScalar(input.scalarAt(function.column, e.order[start+target]))
			} else if function.hasDefault {
				cell = cellFromScalar(function.defaultVal)
			}
			if err := writer.put(outputColumn, e.order[start+position], cell); err != nil {
				return err
			}
		}
	case windowCount:
		if function.distinct {
			return e.walkSliding(
				input, order, function, outputColumn, start, end, writer, true, cancel,
			)
		}
		return e.walkCount(input, order, function, outputColumn, start, end, writer, cancel)
	case windowSum, windowAvg:
		return e.walkSliding(
			input, order, function, outputColumn, start, end, writer, function.distinct, cancel,
		)
	case windowMin, windowMax:
		return e.walkExtreme(input, order, function, outputColumn, start, end, writer, cancel)
	case windowFirstValue, windowLastValue, windowNthValue:
		group := 0
		for position := 0; position < count; position++ {
			if err := cancel.checkpoint(position); err != nil {
				return err
			}
			selection, err := e.resolveWindowFrameSelection(
				input, order, function.frame, start, position, count, &group, cancel,
			)
			if err != nil {
				return err
			}
			target, ok := windowValuePosition(function, selection, e.nonNull)
			cell := nullCell()
			if ok {
				cell = cellFromScalar(input.scalarAt(function.column, e.order[start+target]))
			}
			if err := writer.put(outputColumn, e.order[start+position], cell); err != nil {
				return err
			}
		}
	default:
		return errWindowPlan
	}
	return cancel.err()
}

func windowFunctionUsesFrame(kind windowFunctionKind) bool {
	return kind == windowCount || kind == windowSum || kind == windowAvg ||
		kind == windowMin || kind == windowMax || kind == windowFirstValue ||
		kind == windowLastValue || kind == windowNthValue
}

func windowFunctionIsAggregate(kind windowFunctionKind) bool {
	return kind >= windowCount && kind <= windowMax
}
