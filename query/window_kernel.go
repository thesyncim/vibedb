package query

import (
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"unsafe"
)

const (
	windowIntSize           = int64(unsafe.Sizeof(int(0)))
	windowU32Size           = int64(unsafe.Sizeof(uint32(0)))
	windowDistinctEntrySize = int64(unsafe.Sizeof(windowDistinctEntry{}))
)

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
	if e == nil || frame == nil {
		return 0, fmt.Errorf("%w: nil executor or statement frame", errWindowInput)
	}
	if input == &e.result {
		return 0, errWindowAlias
	}
	resultWasEmpty := cap(e.result.columns) == 0 && e.result.dataCapacity() == 0
	e.result.reset()
	e.resetTransient()
	if err := cancellationError(cancel); err != nil {
		return 0, err
	}
	shape, err := measureWindowExecution(input, plan, cancel)
	if err != nil {
		return 0, err
	}
	if err := frame.intermediate.reserve("window workspace", shape.workCharge); err != nil {
		return 0, err
	}
	workReserved := true
	baseReserved := int64(0)
	var writer windowOutputWriter
	defer func() {
		if err != nil {
			if resultWasEmpty {
				e.result.release()
			} else {
				e.result.reset()
			}
			e.resetTransient()
			if held := baseReserved + writer.reservedPayload; held > 0 {
				frame.intermediate.release(held)
			}
		}
		if workReserved {
			frame.intermediate.release(shape.workCharge)
		}
	}()

	if err = e.prepare(shape, cancel); err != nil {
		return 0, err
	}
	if err = e.sortRows(input, plan, cancel); err != nil {
		return 0, err
	}
	baseCharge := relationSpoolRetainedBytes(shape.rows, shape.functions, 0)
	if baseCharge == math.MaxInt64 {
		return 0, errWindowSize
	}
	if err = frame.intermediate.reserve("window result", baseCharge); err != nil {
		return 0, err
	}
	baseReserved = baseCharge
	if err = e.result.beginGrow(shape.rows, shape.functions); err != nil {
		return 0, err
	}
	writer = windowOutputWriter{
		dst:        &e.result,
		frame:      frame,
		cancel:     cancel,
		baseCharge: baseCharge,
		initialCap: windowInitialDataHint(shape.rows, shape.functions),
	}
	if err = e.walk(input, plan, shape, &writer, cancel); err != nil {
		return 0, err
	}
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
	charge = relationSpoolRetainedBytes(shape.rows, shape.functions, writer.payload)
	if charge == math.MaxInt64 || charge != baseReserved+writer.reservedPayload {
		return 0, errWindowSize
	}
	if err = cancellationError(cancel); err != nil {
		return 0, err
	}

	e.result.rows = shape.rows
	e.result.plannedData = e.result.dataBytes()
	frame.intermediate.release(shape.workCharge)
	workReserved = false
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

func (e *windowExecutor) prepare(shape windowExecutionShape, cancel *CancelFlag) error {
	if cap(e.order) < shape.rows {
		e.order = make([]int, shape.rows)
	} else {
		e.order = e.order[:shape.rows]
	}
	if cap(e.sortScratch) < shape.rows {
		e.sortScratch = make([]int, shape.rows)
	} else {
		e.sortScratch = e.sortScratch[:shape.rows]
	}
	if shape.needsRadixPart {
		if cap(e.radixPartKeys) < shape.rows {
			e.radixPartKeys = make([]uint64, shape.rows)
		} else {
			e.radixPartKeys = e.radixPartKeys[:shape.rows]
		}
		if cap(e.radixPartNull) < shape.rows {
			e.radixPartNull = make([]byte, shape.rows)
		} else {
			e.radixPartNull = e.radixPartNull[:shape.rows]
		}
	} else {
		e.radixPartKeys = e.radixPartKeys[:0]
		e.radixPartNull = e.radixPartNull[:0]
	}
	if shape.needsRadixOrd {
		if cap(e.radixOrdKeys) < shape.rows {
			e.radixOrdKeys = make([]uint64, shape.rows)
		} else {
			e.radixOrdKeys = e.radixOrdKeys[:shape.rows]
		}
		if cap(e.radixOrdNull) < shape.rows {
			e.radixOrdNull = make([]byte, shape.rows)
		} else {
			e.radixOrdNull = e.radixOrdNull[:shape.rows]
		}
	} else {
		e.radixOrdKeys = e.radixOrdKeys[:0]
		e.radixOrdNull = e.radixOrdNull[:0]
	}
	if shape.needsRadixPart || shape.needsRadixOrd {
		needHist := radix11Passes * radix11Buckets
		if cap(e.radixHist) < needHist {
			e.radixHist = make([]int, needHist)
		} else {
			e.radixHist = e.radixHist[:needHist]
		}
	} else {
		e.radixHist = e.radixHist[:0]
	}
	if shape.needsDeque {
		if cap(e.deque) < shape.rows {
			e.deque = make([]int, 0, shape.rows)
		} else {
			e.deque = e.deque[:0]
		}
	} else {
		e.deque = e.deque[:0]
	}
	if shape.intDequeCap != 0 {
		if cap(e.dequePos) < shape.intDequeCap {
			e.dequePos = make([]int32, shape.intDequeCap)
		} else {
			e.dequePos = e.dequePos[:shape.intDequeCap]
		}
		if cap(e.dequeVals) < shape.intDequeCap {
			e.dequeVals = make([]int64, shape.intDequeCap)
		} else {
			e.dequeVals = e.dequeVals[:shape.intDequeCap]
		}
	} else {
		e.dequePos = e.dequePos[:0]
		e.dequeVals = e.dequeVals[:0]
	}
	if shape.extremaEntries != 0 {
		if cap(e.extrema) < shape.extremaEntries {
			e.extrema = make([]int, shape.extremaEntries)
		} else {
			e.extrema = e.extrema[:shape.extremaEntries]
		}
	} else {
		e.extrema = e.extrema[:0]
	}
	if shape.needsGroups {
		need := shape.rows + 1
		if cap(e.groups) < need {
			e.groups = make([]int, 0, need)
		} else {
			e.groups = e.groups[:0]
		}
	} else {
		e.groups = e.groups[:0]
	}
	if shape.needsNonNull {
		if cap(e.nonNull) < shape.rows {
			e.nonNull = make([]int, 0, shape.rows)
		} else {
			e.nonNull = e.nonNull[:0]
		}
	} else {
		e.nonNull = e.nonNull[:0]
	}
	if shape.distinctEntries != 0 && !e.distinctReady {
		e.distinctSeed = maphash.MakeSeed()
		e.distinctReady = true
	}
	if shape.distinctSlots == 0 {
		e.distinctCtrl = e.distinctCtrl[:0]
		e.distinctSlots = e.distinctSlots[:0]
		e.distinctGroupMask = 0
	} else {
		ctrlLen := shape.distinctSlots + swissGroupWidth
		if cap(e.distinctCtrl) < ctrlLen {
			e.distinctCtrl = make([]byte, ctrlLen)
		} else {
			e.distinctCtrl = e.distinctCtrl[:ctrlLen]
		}
		if cancel == nil {
			fillSwissCtrlEmpty(e.distinctCtrl)
		} else {
			for i := 0; i < ctrlLen; i += 4096 {
				if err := cancellationCheckpoint(cancel, i); err != nil {
					return err
				}
				fillSwissCtrlEmpty(e.distinctCtrl[i:min(i+4096, ctrlLen)])
			}
		}
		if cap(e.distinctSlots) < shape.distinctSlots {
			e.distinctSlots = make([]uint32, shape.distinctSlots)
		} else {
			e.distinctSlots = e.distinctSlots[:shape.distinctSlots]
		}
		e.distinctGroupMask = uint64(shape.distinctSlots/swissGroupWidth - 1)
	}
	if cap(e.distinctEntries) < shape.distinctEntries {
		e.distinctEntries = make([]windowDistinctEntry, 0, shape.distinctEntries)
	} else {
		e.distinctEntries = e.distinctEntries[:0]
	}
	if cap(e.numberOut) < shape.numberOutputBytes {
		e.numberOut = make([]byte, 0, shape.numberOutputBytes)
	} else {
		e.numberOut = e.numberOut[:0]
	}
	if cap(e.negative) < shape.negativeBytes {
		e.negative = make([]byte, 0, shape.negativeBytes)
	} else {
		e.negative = e.negative[:0]
	}
	return nil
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
		if err := cancellationCheckpoint(cancel, column); err != nil {
			return err
		}
		for start := 0; start < len(e.order); {
			end := start + 1
			for end < len(e.order) {
				equal, err := windowPartitionEqual(
					input, plan.partition, e.order[start], e.order[end], cancel,
				)
				if err != nil {
					return err
				}
				if !equal {
					break
				}
				end++
			}
			if err := e.walkPartition(
				input, plan.order, function, column, start, end, writer, cancel,
			); err != nil {
				return err
			}
			start = end
		}
	}
	return cancellationError(cancel)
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
			if err := cancellationCheckpoint(cancel, position); err != nil {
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
			if err := cancellationCheckpoint(cancel, position); err != nil {
				return err
			}
			if position != 0 {
				peer, err := windowPeers(
					input, order, e.order[start+position-1], e.order[start+position], cancel,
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
				peer, err := windowPeers(
					input, order, e.order[start+groupStart], e.order[start+groupEnd], cancel,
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
				if err := cancellationCheckpoint(cancel, position); err != nil {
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
			if err := cancellationCheckpoint(cancel, position); err != nil {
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
			if err := cancellationCheckpoint(cancel, position); err != nil {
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
			return e.walkDistinct(
				input, order, function, outputColumn, start, end, writer, cancel,
			)
		}
		return e.walkCount(input, order, function, outputColumn, start, end, writer, cancel)
	case windowSum, windowAvg:
		if function.distinct {
			return e.walkDistinct(
				input, order, function, outputColumn, start, end, writer, cancel,
			)
		}
		return e.walkExact(input, order, function, outputColumn, start, end, writer, cancel)
	case windowMin, windowMax:
		return e.walkExtreme(input, order, function, outputColumn, start, end, writer, cancel)
	case windowFirstValue, windowLastValue, windowNthValue:
		group := 0
		for position := 0; position < count; position++ {
			if err := cancellationCheckpoint(cancel, position); err != nil {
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
	return cancellationError(cancel)
}

func windowFunctionUsesFrame(kind windowFunctionKind) bool {
	return kind == windowCount || kind == windowSum || kind == windowAvg ||
		kind == windowMin || kind == windowMax || kind == windowFirstValue ||
		kind == windowLastValue || kind == windowNthValue
}

func windowFunctionIsAggregate(kind windowFunctionKind) bool {
	return kind >= windowCount && kind <= windowMax
}

// windowFrameSelection is one contiguous frame with at most one contiguous
// exclusion. EXCLUDE TIES keeps the current row inside that excluded peer run.
// This representation is sufficient for every SQL frame exclusion while
// keeping row loops allocation-free and allowing sliding aggregates to retain
// their contiguous base-frame state.
