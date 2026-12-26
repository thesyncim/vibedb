package query

import (
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/filterterm"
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

type windowExecutionShape struct {
	rows              int
	functions         int
	needsDeque        bool
	needsRadixPart    bool
	needsRadixOrd     bool
	intDequeCap       int
	extremaEntries    int
	needsGroups       bool
	needsNonNull      bool
	distinctSlots     int
	distinctEntries   int
	aggregateBytes    int64
	numberOutputBytes int
	negativeBytes     int
	workCharge        int64
}

// execute computes every function in a single walk without exposing partially
// populated output. Workspace admission precedes workspace growth, fixed cell
// matrix admission precedes result allocation, payload bytes are reserved in
// amortized quanta before result data grows (with unused slack released on
// completion), and all reservations unwind on failure.
// The returned charge remains in frame until the caller finishes consuming
// result and releases it, matching relationSpool.materialize and setExecutor.
// errWindowAlias is rejected before reset so an aliased input is preserved.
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

func measureWindowExecution(
	input *relationSpool,
	plan *windowPlan,
	cancel *CancelFlag,
) (windowExecutionShape, error) {
	if input == nil || plan == nil {
		return windowExecutionShape{}, fmt.Errorf("%w: nil input or plan", errWindowInput)
	}
	if input.rows < 0 || input.plannedData < 0 || input.dataBytes() != input.plannedData {
		return windowExecutionShape{}, errWindowInput
	}
	for column := range input.columns {
		if len(input.columns[column].cells) != input.rows {
			return windowExecutionShape{}, fmt.Errorf(
				"%w: column %d has %d cells for %d rows",
				errWindowInput, column, len(input.columns[column].cells), input.rows,
			)
		}
	}
	columns := len(input.columns)
	for at, column := range plan.partition {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return windowExecutionShape{}, err
		}
		if column < 0 || column >= columns {
			return windowExecutionShape{}, fmt.Errorf(
				"%w: PARTITION BY column %d", errWindowPlan, column,
			)
		}
	}
	for at, key := range plan.order {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return windowExecutionShape{}, err
		}
		if key.column < 0 || key.column >= columns || key.nulls > windowNullsLast {
			return windowExecutionShape{}, fmt.Errorf(
				"%w: ORDER BY key %d", errWindowPlan, at,
			)
		}
	}

	shape := windowExecutionShape{rows: input.rows, functions: len(plan.functions)}
	maxNumberBytes := 0
	maxCompactWeight := int64(0)
	needsExact := false
	needsNumberBuffers := false
	sawNumber := false
	for at, function := range plan.functions {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return windowExecutionShape{}, err
		}
		if function.kind > windowNthValue || function.offset < 0 ||
			function.buckets < 0 || function.nth < 0 ||
			function.nullTreatment > windowIgnoreNulls {
			return windowExecutionShape{}, fmt.Errorf(
				"%w: function %d", errWindowPlan, at,
			)
		}
		aggregateFunction := windowFunctionIsAggregate(function.kind)
		if !aggregateFunction &&
			(function.hasFilter || function.filterColumn != 0 || function.distinct) {
			return windowExecutionShape{}, fmt.Errorf(
				"%w: function %d has aggregate metadata", errWindowPlan, at,
			)
		}
		if aggregateFunction {
			if !function.hasFilter && function.filterColumn != 0 ||
				function.hasFilter && (function.filterColumn < 0 || function.filterColumn >= columns) ||
				function.distinct && function.kind == windowCount && function.column < 0 {
				return windowExecutionShape{}, fmt.Errorf(
					"%w: aggregate function %d metadata", errWindowPlan, at,
				)
			}
			if function.hasFilter {
				for row := range input.columns[function.filterColumn].cells {
					if err := cancellationCheckpoint(cancel, row); err != nil {
						return windowExecutionShape{}, err
					}
					kind := input.kindAt(function.filterColumn, row)
					if kind != kindNull && kind != kindBool {
						return windowExecutionShape{}, fmt.Errorf(
							"%w: FILTER row %d is not boolean", errWindowPlan, row,
						)
					}
				}
			}
			if function.distinct && function.kind != windowMin && function.kind != windowMax {
				shape.distinctEntries = shape.rows
			}
		}
		switch function.kind {
		case windowRowNumber, windowRank, windowDenseRank,
			windowPercentRank, windowCumeDist:
			if function.column != -1 || function.offset != 0 || function.buckets != 0 ||
				function.nth != 0 || function.hasDefault ||
				function.nullTreatment != windowRespectNulls || function.fromLast {
				return windowExecutionShape{}, fmt.Errorf(
					"%w: ranking function %d has input column", errWindowPlan, at,
				)
			}
			if function.kind == windowPercentRank || function.kind == windowCumeDist {
				needsNumberBuffers = true
			}
		case windowNTile:
			if function.column != -1 || function.offset != 0 || function.buckets <= 0 ||
				function.nth != 0 || function.hasDefault ||
				function.nullTreatment != windowRespectNulls || function.fromLast {
				return windowExecutionShape{}, fmt.Errorf(
					"%w: NTILE function %d metadata", errWindowPlan, at,
				)
			}
		case windowLag, windowLead:
			if function.column < 0 || function.column >= columns ||
				function.buckets != 0 || function.nth != 0 || function.fromLast {
				return windowExecutionShape{}, fmt.Errorf(
					"%w: offset function %d column", errWindowPlan, at,
				)
			}
			shape.needsNonNull = shape.needsNonNull ||
				function.nullTreatment == windowIgnoreNulls
		case windowCount:
			if function.column < -1 || function.column >= columns ||
				function.offset != 0 || function.buckets != 0 || function.nth != 0 ||
				function.hasDefault || function.nullTreatment != windowRespectNulls ||
				function.fromLast {
				return windowExecutionShape{}, fmt.Errorf(
					"%w: COUNT function %d column", errWindowPlan, at,
				)
			}
		case windowSum, windowAvg, windowMin, windowMax:
			if function.column < 0 || function.column >= columns ||
				function.offset != 0 || function.buckets != 0 || function.nth != 0 ||
				function.hasDefault || function.nullTreatment != windowRespectNulls ||
				function.fromLast {
				return windowExecutionShape{}, fmt.Errorf(
					"%w: aggregate function %d column", errWindowPlan, at,
				)
			}
			if function.kind != windowMin && function.kind != windowMax {
				needsExact = true
				for row := range input.columns[function.column].cells {
					if err := cancellationCheckpoint(cancel, row); err != nil {
						return windowExecutionShape{}, err
					}
					if input.kindAt(function.column, row) != kindNumber {
						continue
					}
					num := input.rawAt(function.column, row)
					sawNumber = true
					maxNumberBytes = max(maxNumberBytes, len(num))
					d := filterterm.ParseDecimal(num)
					if !d.Zero && !d.Weight.Wide {
						weight := d.Weight.Compact
						if weight < 0 {
							if weight == math.MinInt64 {
								maxCompactWeight = math.MaxInt64
							} else {
								weight = -weight
							}
						}
						maxCompactWeight = max(maxCompactWeight, weight)
					}
				}
			}
		case windowFirstValue, windowLastValue, windowNthValue:
			if function.column < 0 || function.column >= columns ||
				function.offset != 0 || function.buckets != 0 || function.hasDefault ||
				(function.kind == windowNthValue) != (function.nth > 0) ||
				(function.fromLast && function.kind != windowNthValue) {
				return windowExecutionShape{}, fmt.Errorf(
					"%w: value function %d metadata", errWindowPlan, at,
				)
			}
			shape.needsNonNull = shape.needsNonNull ||
				function.nullTreatment == windowIgnoreNulls
		}
		if !windowFunctionUsesFrame(function.kind) {
			continue
		}
		if err := validateWindowFramePlan(function.frame, len(plan.order)); err != nil {
			return windowExecutionShape{}, err
		}
		if function.kind == windowMin || function.kind == windowMax {
			if function.frame.exclusion == windowExcludeNoOthers {
				shape.needsDeque = true
				if function.frame.unit == windowFrameRows && !function.hasFilter && !function.distinct && function.order == ExtremeJSON {
					shape.intDequeCap = max(shape.intDequeCap, windowRowsFrameDequeCap(function.frame, shape.rows))
				}
			} else {
				entries, ok := windowExtremaEntries(shape.rows)
				if !ok {
					return windowExecutionShape{}, errWindowSize
				}
				shape.extremaEntries = max(shape.extremaEntries, entries)
			}
		}
		shape.needsGroups = shape.needsGroups || windowFrameNeedsGroups(function.frame)
		if function.frame.unit != windowFrameRange || !windowFrameHasOffset(function.frame) {
			continue
		}
		needsExact = true
		needsNumberBuffers = true
		orderCol := plan.order[0].column
		for row := range input.columns[orderCol].cells {
			if err := cancellationCheckpoint(cancel, row); err != nil {
				return windowExecutionShape{}, err
			}
			kind := input.kindAt(orderCol, row)
			if kind == kindNull {
				continue
			}
			if kind != kindNumber {
				return windowExecutionShape{}, fmt.Errorf(
					"%w: RANGE ORDER BY row %d is not numeric", errWindowPlan, row,
				)
			}
			measureWindowNumber(input.scalarAt(orderCol, row), &sawNumber, &maxNumberBytes, &maxCompactWeight)
		}
		if function.frame.start.kind == windowPreceding ||
			function.frame.start.kind == windowFollowing {
			measureWindowNumber(
				function.frame.start.rangeOffset,
				&sawNumber, &maxNumberBytes, &maxCompactWeight,
			)
		}
		if function.frame.end.kind == windowPreceding ||
			function.frame.end.kind == windowFollowing {
			measureWindowNumber(
				function.frame.end.rangeOffset,
				&sawNumber, &maxNumberBytes, &maxCompactWeight,
			)
		}
	}

	if windowPlanEligibleForRadix(plan) {
		shape.needsRadixPart = len(plan.partition) == 1
		shape.needsRadixOrd = len(plan.order) == 1
	}
	intBytes := saturatedProduct(int64(shape.rows), int64(unsafe.Sizeof(int(0))))
	work := saturatedBytes(intBytes, intBytes) // order and stable-sort scratch
	if shape.needsRadixPart {
		work = saturatedBytes(work, saturatedProduct(int64(shape.rows), 9))
	}
	if shape.needsRadixOrd {
		work = saturatedBytes(work, saturatedProduct(int64(shape.rows), 9))
	}
	if shape.needsDeque {
		work = saturatedBytes(work, intBytes)
	}
	if shape.intDequeCap != 0 {
		ringBytes := saturatedProduct(int64(shape.intDequeCap), int64(4+8))
		work = saturatedBytes(work, ringBytes)
	}
	if shape.extremaEntries != 0 {
		work = saturatedBytes(work, saturatedProduct(
			int64(shape.extremaEntries), int64(unsafe.Sizeof(int(0))),
		))
	}
	if shape.needsGroups {
		if shape.rows == math.MaxInt {
			return windowExecutionShape{}, errWindowSize
		}
		groupBytes := saturatedProduct(
			int64(shape.rows+1), int64(unsafe.Sizeof(int(0))),
		)
		work = saturatedBytes(work, groupBytes)
	}
	if shape.needsNonNull {
		work = saturatedBytes(work, intBytes)
	}
	if shape.distinctEntries != 0 {
		var err error
		shape.distinctSlots, err = windowDistinctCapacity(shape.distinctEntries)
		if err != nil {
			return windowExecutionShape{}, err
		}
		ctrlBytes := saturatedBytes(int64(shape.distinctSlots), swissGroupWidth)
		work = saturatedBytes(work, ctrlBytes)
		work = saturatedBytes(work, saturatedProduct(
			int64(shape.distinctSlots), int64(unsafe.Sizeof(uint32(0))),
		))
		work = saturatedBytes(work, saturatedProduct(
			int64(shape.distinctEntries), int64(unsafe.Sizeof(windowDistinctEntry{})),
		))
	}
	if needsNumberBuffers {
		shape.numberOutputBytes = 512
		shape.negativeBytes = averageDigits + 2
	}
	if needsExact && sawNumber {
		base := saturatedBytes(
			int64(input.dataBytes()),
			saturatedBytes(int64(shape.rows), maxCompactWeight),
		)
		base = saturatedBytes(
			base, saturatedBytes(int64(maxNumberBytes), averageDigits+256),
		)
		shape.aggregateBytes = saturatedBytes(
			4*aggregateAccBaseBytes, saturatedProduct(base, 16),
		)
		shape.aggregateBytes = min(shape.aggregateBytes, defaultAggregateBytes)
		// AVG prints up to numeric's maximum display scale of fraction
		// digits beside the sum's own digits.
		outputBound := saturatedBytes(
			saturatedBytes(int64(maxNumberBytes), 256+numericMaxDisplayScale),
			min(maxCompactWeight, maxFixedAggregateJSON),
		)
		if outputBound > int64(math.MaxInt) {
			return windowExecutionShape{}, errWindowSize
		}
		shape.numberOutputBytes = max(shape.numberOutputBytes, max(int(outputBound), 512))
		if maxNumberBytes >= math.MaxInt {
			return windowExecutionShape{}, errWindowSize
		}
		shape.negativeBytes = max(
			maxNumberBytes+1, max(shape.numberOutputBytes+1, averageDigits+2),
		)
		work = saturatedBytes(work, shape.aggregateBytes)
	}
	if shape.numberOutputBytes != 0 {
		work = saturatedBytes(work, int64(shape.numberOutputBytes))
		work = saturatedBytes(work, int64(shape.negativeBytes))
	}
	if work == math.MaxInt64 || shape.aggregateBytes == math.MaxInt64 {
		return windowExecutionShape{}, errWindowSize
	}
	shape.workCharge = work
	return shape, cancellationError(cancel)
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

func windowFrameNeedsGroups(frame windowRowsFrame) bool {
	return frame.unit == windowFrameGroups || frame.unit == windowFrameRange ||
		frame.exclusion == windowExcludeGroup || frame.exclusion == windowExcludeTies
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

func measureWindowNumber(
	value scalar,
	sawNumber *bool,
	maxNumberBytes *int,
	maxCompactWeight *int64,
) {
	*sawNumber = true
	*maxNumberBytes = max(*maxNumberBytes, len(value.num))
	d := filterterm.ParseDecimal(value.num)
	if d.Zero || d.Weight.Wide {
		return
	}
	weight := d.Weight.Compact
	if weight < 0 {
		if weight == math.MinInt64 {
			weight = math.MaxInt64
		} else {
			weight = -weight
		}
	}
	*maxCompactWeight = max(*maxCompactWeight, weight)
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
		for i := 0; i < ctrlLen; i += swissGroupWidth {
			if i&4095 == 0 {
				if err := cancellationCheckpoint(cancel, i); err != nil {
					return err
				}
			}
			copy(e.distinctCtrl[i:i+swissGroupWidth], windowEmptyCtrlGroup[:])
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

func (e *windowExecutor) sortRows(
	input *relationSpool,
	plan *windowPlan,
	cancel *CancelFlag,
) error {
	for row := range e.order {
		if err := cancellationCheckpoint(cancel, row); err != nil {
			return err
		}
		e.order[row] = row
	}
	rows := len(e.order)
	if rows < 2 || len(plan.partition) == 0 && len(plan.order) == 0 {
		return cancellationError(cancel)
	}
	if handled, err := e.tryRadixSortRows(input, plan, cancel); handled || err != nil {
		return err
	}
	// Ordered input (including a single peer group) already has the stable
	// permutation. Stop at the first inversion so unordered input pays only
	// for its initial ordered run before entering the merge sort.
	ordered := true
	for row := 1; row < rows; row++ {
		comparison, err := compareWindowRows(input, plan, row-1, row, cancel)
		if err != nil {
			return err
		}
		if comparison > 0 {
			ordered = false
			break
		}
	}
	if ordered {
		return cancellationError(cancel)
	}
	src, dst := e.order, e.sortScratch
	for width := 1; width < rows; {
		for left := 0; left < rows; {
			middle := left + min(width, rows-left)
			right := middle + min(width, rows-middle)
			i, j := left, middle
			for out := left; out < right; out++ {
				if err := cancellationCheckpoint(cancel, out); err != nil {
					return err
				}
				takeLeft := j == right
				if !takeLeft && i < middle {
					comparison, err := compareWindowRows(
						input, plan, src[i], src[j], cancel,
					)
					if err != nil {
						return err
					}
					takeLeft = comparison <= 0
				}
				if takeLeft {
					dst[out] = src[i]
					i++
				} else {
					dst[out] = src[j]
					j++
				}
			}
			if right == rows {
				break
			}
			left = right
		}
		src, dst = dst, src
		if width > rows/2 {
			width = rows
		} else {
			width *= 2
		}
	}
	if len(src) != 0 && unsafe.SliceData(src) != unsafe.SliceData(e.order) {
		for row := range src {
			if err := cancellationCheckpoint(cancel, row); err != nil {
				return err
			}
			e.order[row] = src[row]
		}
	}
	return cancellationError(cancel)
}

func compareWindowRows(
	input *relationSpool,
	plan *windowPlan,
	left, right int,
	cancel *CancelFlag,
) (int, error) {
	for at, column := range plan.partition {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return 0, err
		}
		col := input.columns[column].cells
		owner := input.colOwner(column)
		if comparison := compareSpoolCells(
			owner, col[left], owner, col[right],
		); comparison != 0 {
			return comparison, nil
		}
	}
	for at, key := range plan.order {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return 0, err
		}
		col := input.columns[key.column].cells
		owner := input.colOwner(key.column)
		if comparison := compareWindowOrderCells(
			owner, col[left], col[right], key,
		); comparison != 0 {
			return comparison, nil
		}
	}
	return 0, cancellationError(cancel)
}

func compareWindowOrderCells(owner *relationSpool, left, right spoolCell, key windowOrderKey) int {
	if (left.flags|right.flags)&spoolFlagExternal != 0 {
		return compareWindowOrderValues(owner.scalarOf(left), owner.scalarOf(right), key)
	}
	lk, rk := left.kind(), right.kind()
	if lk == kindNull || rk == kindNull {
		if lk == rk {
			return 0
		}
		if (lk == kindNull) == (key.nulls == windowNullsFirst) {
			return -1
		}
		return 1
	}
	comparison := compareSpoolCells(owner, left, owner, right)
	if key.descending {
		return -comparison
	}
	return comparison
}

func compareWindowOrderValues(left, right scalar, key windowOrderKey) int {
	leftNull, rightNull := left.kind == kindNull, right.kind == kindNull
	if leftNull || rightNull {
		if leftNull == rightNull {
			return 0
		}
		if leftNull == (key.nulls == windowNullsFirst) {
			return -1
		}
		return 1
	}
	comparison := compareScalar(left, right)
	if key.descending {
		return -comparison
	}
	return comparison
}

func windowPartitionEqual(
	input *relationSpool,
	columns []int,
	left, right int,
	cancel *CancelFlag,
) (bool, error) {
	for at, column := range columns {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return false, err
		}
		col := input.columns[column].cells
		owner := input.colOwner(column)
		if compareSpoolCells(owner, col[left], owner, col[right]) != 0 {
			return false, nil
		}
	}
	return true, cancellationError(cancel)
}

func windowPeers(
	input *relationSpool,
	keys []windowOrderKey,
	left, right int,
	cancel *CancelFlag,
) (bool, error) {
	for at, key := range keys {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return false, err
		}
		col := input.columns[key.column].cells
		owner := input.colOwner(key.column)
		if compareWindowOrderCells(owner, col[left], col[right], key) != 0 {
			return false, nil
		}
	}
	return true, cancellationError(cancel)
}

const windowPayloadReserveQuantum int64 = 64 << 10

type windowOutputWriter struct {
	dst             *relationSpool
	frame           *statementFrame
	cancel          *CancelFlag
	baseCharge      int64
	payload         int64
	reservedPayload int64
	initialCap      int
	// local, when non-nil, captures payload-bearing cells into a worker-owned
	// pointer-free (noscan) buffer so parallel partition workers never race on
	// dst slab allocation or frame budget counters.
	local *windowLocalBuf
}

func windowInitialDataHint(rows, functions int) int {
	if rows <= 0 || functions <= 0 {
		return 0
	}
	cells := saturatedProduct(int64(rows), int64(functions))
	est := saturatedProduct(cells, 4)
	if est > windowPayloadReserveQuantum {
		return int(windowPayloadReserveQuantum)
	}
	return int(est)
}

func (w *windowOutputWriter) reservePayload(additional int64) error {
	if additional < 0 {
		return errWindowSize
	}
	if additional == 0 {
		return nil
	}
	nextPayload := saturatedBytes(w.payload, additional)
	if nextPayload == math.MaxInt64 || nextPayload > int64(math.MaxInt) ||
		saturatedBytes(w.baseCharge, nextPayload) == math.MaxInt64 {
		return errWindowSize
	}
	if nextPayload <= w.reservedPayload {
		w.payload = nextPayload
		return nil
	}
	deficit := nextPayload - w.reservedPayload
	grant := deficit
	if grant < windowPayloadReserveQuantum {
		grant = windowPayloadReserveQuantum
	}
	if w.frame.intermediate.limit >= 0 {
		rem := w.frame.intermediate.remaining()
		if deficit > rem {
			grant = deficit
		} else if grant > rem {
			grant = rem
		}
	}
	if err := w.frame.intermediate.reserve("window result", grant); err != nil {
		return err
	}
	w.reservedPayload += grant
	w.payload = nextPayload
	return nil
}

func (w *windowOutputWriter) remainingBudget() int64 {
	if w.frame == nil || w.frame.intermediate.limit < 0 {
		return -1
	}
	slack := w.reservedPayload - w.payload
	rem := w.frame.intermediate.remaining()
	return saturatedBytes(slack, rem)
}

func (w *windowOutputWriter) alloc(need int) []byte {
	return w.dst.allocGrowHint(need, w.initialCap, w.remainingBudget())
}

func (w *windowOutputWriter) allocSpan(need int) (slabID, off uint32, dst []byte) {
	return w.dst.allocGrowHintSpan(need, w.initialCap, w.remainingBudget())
}

func (w *windowOutputWriter) put(column, row int, cell Cell) error {
	if w.local != nil {
		return w.local.put(w.dst, column, row, cell, w.cancel)
	}
	s := w.dst
	col := s.columns[column].cells
	if cell.kind == TypeNull && cell.flag&cellMissing != 0 {
		col[row] = spoolMissingCell()
		return nil
	}
	if len(cell.raw) == 0 {
		switch cell.kind {
		case TypeNull:
			col[row] = spoolMissingCell()
			return nil
		case TypeBool:
			sc := spoolCell{flags: uint8(kindBool), slabID: spoolSlabNone, ival: -1}
			if value, _ := cell.Bool(); value {
				sc.flags |= spoolFlagBoolTrue
			}
			col[row] = sc
			return nil
		case TypeNumber:
			need := encodedCellJSONBytes(cell)
			if err := w.reservePayload(int64(need)); err != nil {
				return err
			}
			slabID, off, dst := w.allocSpan(need)
			written := cell.AppendJSON(dst[:0])
			if len(written) != need {
				return s.sizingError(0)
			}
			sc := s.makeCell(kindNumber, need != 0, slabID, off, uint32(need))
			if integer, ok := cell.Int64(); ok {
				sc.flags |= spoolFlagIsInt
				sc.ival = integer
			} else if packed, ok := packCompactDecimal(written); ok {
				sc.flags |= spoolFlagCompactDec
				sc.ival = packed
			}
			col[row] = sc
			return nil
		case TypeString:
			text, _ := cell.Text()
			encoded, escaped, err := relationEncodedStringBytesCancelable(text, w.cancel)
			if err != nil {
				return err
			}
			if encoded == math.MaxInt {
				return errWindowSize
			}
			totalNeed := encoded
			if escaped {
				if len(text) > math.MaxInt-encoded {
					return errWindowSize
				}
				totalNeed = encoded + len(text)
			}
			if err := w.reservePayload(int64(totalNeed)); err != nil {
				return err
			}
			slabID, off, raw := w.allocSpan(encoded)
			if err := encodeJSONStringInto(raw, text, escaped, w.cancel); err != nil {
				return err
			}
			sc := s.makeCell(kindString, len(raw) != 0, slabID, off, uint32(len(raw)))
			if !escaped && len(raw) >= 2 {
				sc.flags |= spoolFlagSameSval
				col[row] = sc
				return nil
			}
			if len(text) != 0 {
				dSlab, dOff, decoded := w.allocSpan(len(text))
				if err := copyStringCancelable(decoded, text, w.cancel); err != nil {
					return err
				}
				sc.ival = s.addExtString(dSlab, dOff, uint32(len(decoded)))
			}
			col[row] = sc
			return nil
		default:
			col[row] = spoolCell{flags: uint8(kindContainer), slabID: spoolSlabNone, ival: -1}
			return nil
		}
	}

	if cell.kind == TypeString {
		escaped, err := relationJSONStringEscapedCancelable(cell.raw, w.cancel)
		if err != nil {
			return err
		}
		needsDecoded := escaped || len(cell.raw) < 2
		totalNeed := len(cell.raw)
		var text string
		if needsDecoded {
			text, _ = cell.Text()
			if len(text) > math.MaxInt-totalNeed {
				return errWindowSize
			}
			totalNeed += len(text)
		}
		if err := w.reservePayload(int64(totalNeed)); err != nil {
			return err
		}
		slabID, off, raw := w.allocSpan(len(cell.raw))
		if err := copyBytesCancelable(raw, cell.raw, w.cancel); err != nil {
			return err
		}
		sc := s.makeCell(kindString, len(raw) != 0, slabID, off, uint32(len(raw)))
		if !needsDecoded {
			sc.flags |= spoolFlagSameSval
			col[row] = sc
			return nil
		}
		if len(text) != 0 {
			dSlab, dOff, decoded := w.allocSpan(len(text))
			if err := copyStringCancelable(decoded, text, w.cancel); err != nil {
				return err
			}
			sc.ival = s.addExtString(dSlab, dOff, uint32(len(decoded)))
		}
		col[row] = sc
		return nil
	}

	need := len(cell.raw)
	if err := w.reservePayload(int64(need)); err != nil {
		return err
	}
	slabID, off, raw := w.allocSpan(need)
	if err := copyBytesCancelable(raw, cell.raw, w.cancel); err != nil {
		return err
	}
	switch cell.kind {
	case TypeNull:
		col[row] = s.makeCell(kindNull, need != 0, slabID, off, uint32(need))
	case TypeBool:
		sc := s.makeCell(kindBool, need != 0, slabID, off, uint32(need))
		if value, _ := cell.Bool(); value {
			sc.flags |= spoolFlagBoolTrue
		}
		col[row] = sc
	case TypeNumber:
		sc := s.makeCell(kindNumber, need != 0, slabID, off, uint32(need))
		if integer, ok := cell.Int64(); ok {
			sc.flags |= spoolFlagIsInt
			sc.ival = integer
		} else if packed, ok := packCompactDecimal(raw); ok {
			sc.flags |= spoolFlagCompactDec
			sc.ival = packed
		}
		col[row] = sc
	default:
		col[row] = s.makeCell(kindContainer, need != 0, slabID, off, uint32(need))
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
				var err error
				cell, err = e.windowRatioCell(rank-1, max(count-1, 1))
				if err != nil {
					return err
				}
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
type windowFrameSelection struct {
	lo, hi         int
	skipLo, skipHi int
	keep           int
}

var windowEmptyCtrlGroup = [swissGroupWidth]byte{
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
}

// windowDistinctEntry is 100% pointer-free (noscan, 32 B — down from 104 B
// with 3 Go pointers). row indexes the immutable input relationSpool so
// equality checks and display-scale subtraction never copy scalar headers.
type windowDistinctEntry struct {
	hash  uint64
	row   int
	count int
	slot  uint32
}

func (s windowFrameSelection) excluded(position int) bool {
	return position >= s.skipLo && position < s.skipHi && position != s.keep
}

func (s windowFrameSelection) count() int {
	count := s.hi - s.lo - (s.skipHi - s.skipLo)
	if s.keep >= s.skipLo && s.keep < s.skipHi {
		count++
	}
	return count
}

func (s windowFrameSelection) positionAt(ordinal int) (int, bool) {
	if ordinal < 0 || ordinal >= s.count() {
		return 0, false
	}
	first := s.skipLo - s.lo
	if ordinal < first {
		return s.lo + ordinal, true
	}
	ordinal -= first
	if s.keep >= s.skipLo && s.keep < s.skipHi {
		if ordinal == 0 {
			return s.keep, true
		}
		ordinal--
	}
	return s.skipHi + ordinal, true
}

func windowExtremaEntries(rows int) (int, bool) {
	if rows <= 0 {
		return 0, rows == 0
	}
	leaves := 1
	for leaves < rows {
		if leaves > math.MaxInt/2 {
			return 0, false
		}
		leaves *= 2
	}
	if leaves > math.MaxInt/2 {
		return 0, false
	}
	return leaves * 2, true
}

func windowDistinctCapacity(entries int) (int, error) {
	if entries < 0 || uint64(entries) >= uint64(math.MaxUint32) {
		return 0, errWindowSize
	}
	if entries == 0 {
		return 0, nil
	}
	// 16-way SwissTable at 87.5% max load (14/16 slots per group).
	needSlots := (uint64(entries)*swissMaxLoadDen + swissMaxLoadNum - 1) / swissMaxLoadNum
	groups := uint64(1)
	for groups*swissGroupWidth < needSlots {
		if groups > uint64(math.MaxInt-swissGroupWidth)/(2*swissGroupWidth) {
			return 0, errWindowSize
		}
		groups <<= 1
	}
	return int(groups * swissGroupWidth), nil
}

func windowTile(position, rows, buckets int) (int, error) {
	if rows <= 0 || position < 0 || position >= rows || buckets <= 0 {
		return 0, errWindowPlan
	}
	base, extra := rows/buckets, rows%buckets
	if base == 0 {
		return position + 1, nil
	}
	if extra != 0 && base+1 > math.MaxInt/extra {
		return 0, errWindowSize
	}
	cutoff := (base + 1) * extra
	if position < cutoff {
		return position/(base+1) + 1, nil
	}
	return extra + (position-cutoff)/base + 1, nil
}

func (e *windowExecutor) windowRatioCell(numerator, denominator int) (Cell, error) {
	if numerator < 0 || denominator <= 0 {
		return Cell{}, errWindowSize
	}
	if numerator == 0 {
		e.numberOut = append(e.numberOut[:0], '0')
		return Cell{
			kind: TypeNumber, flag: cellNumberRaw | cellInteger,
			raw: e.numberOut, word: 0,
		}, nil
	}
	e.numberOut = strconv.AppendUint(e.numberOut[:0], uint64(numerator), 10)
	cell, ok, err := e.divideWindowAverage(
		false, e.numberOut, uint64(denominator), 0,
	)
	if err != nil {
		return Cell{}, err
	}
	if !ok {
		return Cell{}, errWindowSize
	}
	return cell, nil
}

func windowIntegerCell(value int) Cell {
	return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(value)}
}

func windowOffsetPosition(position, rows, offset int, lead bool) (int, bool) {
	if lead {
		if offset > rows-1-position {
			return 0, false
		}
		return position + offset, true
	}
	if offset > position {
		return 0, false
	}
	return position - offset, true
}

// buildWindowNonNull records partition-local sorted positions. The retained
// buffer is shared by navigation functions and rebuilt for each partition,
// bounding workspace to one integer per input row regardless of function
// count. Explicit null and the engine's missing marker both have kindNull.
func (e *windowExecutor) buildWindowNonNull(
	input *relationSpool,
	column, start, end int,
	cancel *CancelFlag,
) error {
	e.nonNull = e.nonNull[:0]
	for position := 0; position < end-start; position++ {
		if err := cancellationCheckpoint(cancel, position); err != nil {
			return err
		}
		if input.kindAt(column, e.order[start+position]) != kindNull {
			e.nonNull = append(e.nonNull, position)
		}
	}
	return cancellationError(cancel)
}

func windowLowerBound(positions []int, target int) int {
	lo, hi := 0, len(positions)
	for lo < hi {
		middle := lo + (hi-lo)/2
		if positions[middle] < target {
			lo = middle + 1
		} else {
			hi = middle
		}
	}
	return lo
}

func windowNonNullOffsetPosition(
	positions []int,
	position, offset int,
	lead bool,
) (int, bool) {
	// Offset zero names the current row; null treatment cannot move it because
	// no intervening value is counted. Existing physical plans permit zero.
	if offset == 0 {
		return position, true
	}
	at := windowLowerBound(positions, position)
	if lead {
		if at < len(positions) && positions[at] == position {
			at++
		}
		remaining := len(positions) - at
		if offset > remaining {
			return 0, false
		}
		return positions[at+offset-1], true
	}
	if offset > at {
		return 0, false
	}
	return positions[at-offset], true
}

func windowValuePosition(
	function windowFunctionSpec,
	selection windowFrameSelection,
	nonNull []int,
) (int, bool) {
	ordinal, fromLast := 0, false
	switch function.kind {
	case windowLastValue:
		fromLast = true
	case windowNthValue:
		ordinal = function.nth - 1
		fromLast = function.fromLast
	}
	if function.nullTreatment == windowIgnoreNulls {
		return windowSelectedNonNullPosition(nonNull, selection, ordinal, fromLast)
	}
	if fromLast {
		ordinal = selection.count() - 1 - ordinal
	}
	return selection.positionAt(ordinal)
}

// windowSelectedNonNullPosition resolves an ordinal without materializing a
// per-row filtered frame. A selection has at most three ordered pieces: the
// prefix before the exclusion, the current row retained by EXCLUDE TIES, and
// the suffix after the exclusion.
func windowSelectedNonNullPosition(
	positions []int,
	selection windowFrameSelection,
	ordinal int,
	fromLast bool,
) (int, bool) {
	if ordinal < 0 {
		return 0, false
	}
	prefixLo := windowLowerBound(positions, selection.lo)
	prefixHi := windowLowerBound(positions, selection.skipLo)
	suffixLo := windowLowerBound(positions, selection.skipHi)
	suffixHi := windowLowerBound(positions, selection.hi)
	keep := selection.keep >= selection.skipLo && selection.keep < selection.skipHi
	if keep {
		at := windowLowerBound(positions, selection.keep)
		keep = at < len(positions) && positions[at] == selection.keep
	}
	total := prefixHi - prefixLo + suffixHi - suffixLo
	if keep {
		total++
	}
	if ordinal >= total {
		return 0, false
	}
	if fromLast {
		ordinal = total - 1 - ordinal
	}
	prefix := prefixHi - prefixLo
	if ordinal < prefix {
		return positions[prefixLo+ordinal], true
	}
	ordinal -= prefix
	if keep {
		if ordinal == 0 {
			return selection.keep, true
		}
		ordinal--
	}
	return positions[suffixLo+ordinal], true
}

func (e *windowExecutor) resolveWindowFrameSelection(
	input *relationSpool,
	order []windowOrderKey,
	frame windowRowsFrame,
	partitionStart, position, rows int,
	group *int,
	cancel *CancelFlag,
) (windowFrameSelection, error) {
	if len(e.groups) >= 2 {
		advanceWindowGroup(e.groups, position, group)
	}
	var lo, hi int
	var err error
	if frame.unit == windowFrameRange {
		lo, hi, err = e.resolveWindowRange(
			input, order, frame, partitionStart, position, rows, *group, cancel,
		)
	} else {
		lo, hi = resolveWindowFrameAt(frame, position, rows, e.groups, group)
	}
	if err != nil {
		return windowFrameSelection{}, err
	}
	selection := windowFrameSelection{
		lo: lo, hi: hi, skipLo: hi, skipHi: hi, keep: -1,
	}
	switch frame.exclusion {
	case windowExcludeNoOthers:
		return selection, nil
	case windowExcludeCurrentRow:
		selection.skipLo = max(lo, position)
		selection.skipHi = min(hi, position+1)
	case windowExcludeGroup, windowExcludeTies:
		peerLo, peerHi := e.groups[*group], e.groups[*group+1]
		selection.skipLo = max(lo, peerLo)
		selection.skipHi = min(hi, peerHi)
		if frame.exclusion == windowExcludeTies && position >= lo && position < hi {
			selection.keep = position
		}
	}
	if selection.skipHi < selection.skipLo {
		selection.skipLo, selection.skipHi = hi, hi
		selection.keep = -1
	}
	return selection, cancellationError(cancel)
}

func advanceWindowGroup(groups []int, position int, group *int) {
	for *group+1 < len(groups)-1 && position >= groups[*group+1] {
		*group = *group + 1
	}
}

func (e *windowExecutor) resolveWindowRange(
	input *relationSpool,
	order []windowOrderKey,
	frame windowRowsFrame,
	partitionStart, position, rows, group int,
	cancel *CancelFlag,
) (int, int, error) {
	lo, err := e.resolveWindowRangeBound(
		input, order, frame.start, true, partitionStart, position, rows, group, cancel,
	)
	if err != nil {
		return 0, 0, err
	}
	hi, err := e.resolveWindowRangeBound(
		input, order, frame.end, false, partitionStart, position, rows, group, cancel,
	)
	if err != nil {
		return 0, 0, err
	}
	if hi < lo {
		hi = lo
	}
	return lo, hi, cancellationError(cancel)
}

func (e *windowExecutor) resolveWindowRangeBound(
	input *relationSpool,
	order []windowOrderKey,
	bound windowFrameBound,
	start bool,
	partitionStart, position, rows, group int,
	cancel *CancelFlag,
) (int, error) {
	switch bound.kind {
	case windowUnboundedPreceding:
		return 0, nil
	case windowCurrentRow:
		if start {
			return e.groups[group], nil
		}
		return e.groups[group+1], nil
	case windowUnboundedFollowing:
		return rows, nil
	}

	key := order[0]
	current := input.scalarAt(key.column, e.order[partitionStart+position])
	if current.kind == kindNull {
		if start {
			return e.groups[group], nil
		}
		return e.groups[group+1], nil
	}
	subtract := bound.kind == windowPreceding
	if key.descending {
		subtract = !subtract
	}
	target, wideTarget, err := e.windowRangeTarget(
		current, bound.rangeOffset, subtract, cancel,
	)
	if err != nil {
		return 0, err
	}
	lo, hi := 0, rows
	for lo < hi {
		if err := cancellationCheckpoint(cancel, lo); err != nil {
			return 0, err
		}
		middle := lo + (hi-lo)/2
		candidate := input.scalarAt(key.column, e.order[partitionStart+middle])
		comparison := 0
		if wideTarget {
			comparison, err = e.compareWideWindowRangeTarget(candidate, key, cancel)
			if err != nil {
				return 0, err
			}
		} else {
			comparison = compareWindowOrderValues(candidate, target, key)
		}
		if comparison < 0 || !start && comparison == 0 {
			lo = middle + 1
		} else {
			hi = middle
		}
	}
	return lo, cancellationError(cancel)
}

func (e *windowExecutor) windowRangeTarget(
	current, offset scalar,
	subtract bool,
	cancel *CancelFlag,
) (scalar, bool, error) {
	e.rangeTarget.reset()
	currentCoeff, currentScale, currentOK := windowCompactDecimal(current)
	offsetCoeff, offsetScale, offsetOK := windowCompactDecimal(offset)
	compact := currentOK && offsetOK
	if compact {
		if subtract {
			if offsetCoeff == math.MinInt64 {
				compact = false
			} else {
				offsetCoeff = -offsetCoeff
			}
		}
		if compact {
			scale := min(currentScale, offsetScale)
			leftShift, leftShiftOK := windowScaleDifference(currentScale, scale)
			rightShift, rightShiftOK := windowScaleDifference(offsetScale, scale)
			left, leftOK := multiplyPow10Int64(currentCoeff, leftShift)
			right, rightOK := multiplyPow10Int64(offsetCoeff, rightShift)
			coefficient, sumOK := checkedAddInt64(left, right)
			compact = leftShiftOK && rightShiftOK && leftOK && rightOK && sumOK
			if compact {
				e.rangeTarget.set = true
				e.rangeTarget.smallCoeff = coefficient
				e.rangeTarget.smallScale = scale
				e.rangeTarget.digits = intDigits64(coefficient)
			}
		}
	}
	if !compact {
		if err := e.setWideWindowRangeTarget(current, offset, subtract, cancel); err != nil {
			return scalar{}, false, err
		}
		return scalar{}, true, nil
	}
	cell, err := e.windowDecimalCell(&e.rangeTarget)
	if err != nil {
		return scalar{}, false, err
	}
	target := scalar{kind: kindNumber, num: cell.raw, raw: cell.raw}
	if integer, ok := cell.Int64(); ok {
		target.isInt, target.ival = true, integer
	}
	return target, false, nil
}

func windowCompactDecimal(value scalar) (coefficient, scale int64, ok bool) {
	if value.isInt {
		return value.ival, 0, true
	}
	d := filterterm.ParseDecimal(value.num)
	if d.Zero {
		return 0, 0, true
	}
	digits := len(d.IntDigits) + len(d.FracDigits)
	if digits > 18 || d.Weight.Wide {
		return 0, 0, false
	}
	for at := 0; at < digits; at++ {
		digit, _ := filterterm.SignificantDigit(&d, at)
		coefficient = coefficient*10 + int64(digit-'0')
	}
	if d.Neg {
		coefficient = -coefficient
	}
	scale, ok = checkedAddInt64(d.Weight.Compact, -int64(digits-1))
	return coefficient, scale, ok
}

func windowScaleDifference(high, low int64) (int64, bool) {
	if high < low {
		return 0, false
	}
	if low == math.MinInt64 {
		if high >= 0 {
			return 0, false
		}
		return high - low, true
	}
	return checkedAddInt64(high, -low)
}

func (e *windowExecutor) setWideWindowRangeTarget(
	current, offset scalar,
	subtract bool,
	cancel *CancelFlag,
) error {
	s := &e.rangeTarget
	inputBytes := saturatedBytes(int64(len(current.num)), int64(len(offset.num)))
	initialNeed := saturatedBytes(
		aggregateAccBaseBytes,
		saturatedProduct(saturatedBytes(inputBytes, 64), 16),
	)
	if initialNeed == math.MaxInt64 {
		return errWindowSize
	}
	if err := e.aggregateLease.reserve(&e.aggregateBudget, initialNeed); err != nil {
		return err
	}

	currentDecimal := filterterm.ParseDecimal(current.num)
	offsetDecimal := filterterm.ParseDecimal(offset.num)
	currentDigits, err := setWindowBigDecimal(
		&s.coeff, &s.scale, &currentDecimal, &s.aux, cancel,
	)
	if err != nil {
		return err
	}
	offsetDigits, err := setWindowBigDecimal(
		&s.termCoeff, &s.termScale, &offsetDecimal, &s.aux, cancel,
	)
	if err != nil {
		return err
	}
	if subtract {
		s.termCoeff.Neg(&s.termCoeff)
	}

	comparison := s.scale.Cmp(&s.termScale)
	shift := int64(0)
	switch {
	case comparison > 0:
		s.tmp.Sub(&s.scale, &s.termScale)
	case comparison < 0:
		s.tmp.Sub(&s.termScale, &s.scale)
	}
	if comparison != 0 {
		var ok bool
		shift, ok = boundedBigShift(&s.tmp, e.aggregateBudget.limit)
		if !ok {
			return budgetError(&e.aggregateBudget, math.MaxInt64)
		}
	}
	predicted := saturatedBytes(int64(max(currentDigits, offsetDigits)), shift)
	predicted = saturatedBytes(predicted, 1)
	need := saturatedBytes(
		aggregateAccBaseBytes,
		saturatedProduct(saturatedBytes(predicted, inputBytes+64), 16),
	)
	if need == math.MaxInt64 {
		return errWindowSize
	}
	if err := e.aggregateLease.reserve(&e.aggregateBudget, need); err != nil {
		return err
	}
	switch {
	case comparison > 0:
		if err := multiplyWindowPow10(&s.coeff, shift, &s.aux, cancel); err != nil {
			return err
		}
		s.scale.Set(&s.termScale)
	case comparison < 0:
		if err := multiplyWindowPow10(&s.termCoeff, shift, &s.aux, cancel); err != nil {
			return err
		}
	}
	s.coeff.Add(&s.coeff, &s.termCoeff)
	s.set = true
	s.big = true
	if s.coeff.Sign() == 0 {
		s.scale.SetInt64(0)
		s.digits = 1
		return cancellationError(cancel)
	}
	if predicted > int64(math.MaxInt) {
		return errWindowSize
	}
	s.digits = int(predicted)
	return cancellationError(cancel)
}

func (e *windowExecutor) compareWideWindowRangeTarget(
	candidate scalar,
	key windowOrderKey,
	cancel *CancelFlag,
) (int, error) {
	if candidate.kind == kindNull {
		if key.nulls == windowNullsFirst {
			return -1, nil
		}
		return 1, nil
	}
	c := &e.rangeCandidate
	c.reset()
	initialNeed := saturatedBytes(
		aggregateAccBaseBytes,
		saturatedProduct(saturatedBytes(int64(len(candidate.num)), 64), 16),
	)
	if initialNeed == math.MaxInt64 {
		return 0, errWindowSize
	}
	if err := e.aggregateLease.reserve(&e.aggregateBudget, initialNeed); err != nil {
		return 0, err
	}
	parsed := filterterm.ParseDecimal(candidate.num)
	digits, err := setWindowBigDecimal(
		&c.coeff, &c.scale, &parsed, &c.aux, cancel,
	)
	if err != nil {
		return 0, err
	}
	comparison := c.scale.Cmp(&e.rangeTarget.scale)
	shift := int64(0)
	if comparison > 0 {
		c.tmp.Sub(&c.scale, &e.rangeTarget.scale)
	} else if comparison < 0 {
		c.tmp.Sub(&e.rangeTarget.scale, &c.scale)
	}
	if comparison != 0 {
		var ok bool
		shift, ok = boundedBigShift(&c.tmp, e.aggregateBudget.limit)
		if !ok {
			return 0, budgetError(&e.aggregateBudget, math.MaxInt64)
		}
	}
	predicted := saturatedBytes(int64(max(digits, e.rangeTarget.digits)), shift)
	need := saturatedBytes(
		aggregateAccBaseBytes,
		saturatedProduct(saturatedBytes(predicted, int64(len(candidate.num))+64), 16),
	)
	if need == math.MaxInt64 {
		return 0, errWindowSize
	}
	if err := e.aggregateLease.reserve(&e.aggregateBudget, need); err != nil {
		return 0, err
	}

	var result int
	switch {
	case comparison > 0:
		c.termCoeff.Set(&c.coeff)
		if err := multiplyWindowPow10(&c.termCoeff, shift, &c.aux, cancel); err != nil {
			return 0, err
		}
		result = c.termCoeff.Cmp(&e.rangeTarget.coeff)
	case comparison < 0:
		c.termCoeff.Set(&e.rangeTarget.coeff)
		if err := multiplyWindowPow10(&c.termCoeff, shift, &c.aux, cancel); err != nil {
			return 0, err
		}
		result = c.coeff.Cmp(&c.termCoeff)
	default:
		result = c.coeff.Cmp(&e.rangeTarget.coeff)
	}
	if key.descending {
		result = -result
	}
	return result, cancellationError(cancel)
}

func setWindowBigDecimal(
	coefficient, scale *big.Int,
	value *filterterm.Decimal,
	scratch *big.Int,
	cancel *CancelFlag,
) (int, error) {
	coefficient.SetInt64(0)
	scale.SetInt64(0)
	if value.Zero {
		return 1, cancellationError(cancel)
	}
	digits := len(value.IntDigits) + len(value.FracDigits)
	for at := 0; at < digits; at++ {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return 0, err
		}
		digit, _ := filterterm.SignificantDigit(value, at)
		coefficient.Mul(coefficient, aggregateBigTen)
		scratch.SetInt64(int64(digit - '0'))
		coefficient.Add(coefficient, scratch)
	}
	if value.Neg {
		coefficient.Neg(coefficient)
	}
	if !value.Weight.Wide {
		scale.SetInt64(value.Weight.Compact)
	} else {
		for at, count := 0, filterterm.WeightLen(&value.Weight); at < count; at++ {
			if err := cancellationCheckpoint(cancel, at); err != nil {
				return 0, err
			}
			scale.Mul(scale, aggregateBigTen)
			scratch.SetInt64(int64(filterterm.WeightDigit(&value.Weight, at) - '0'))
			scale.Add(scale, scratch)
		}
		if value.Weight.Neg {
			scale.Neg(scale)
		}
	}
	scratch.SetInt64(int64(digits - 1))
	scale.Sub(scale, scratch)
	return digits, cancellationError(cancel)
}

func multiplyWindowPow10(
	value *big.Int,
	shift int64,
	scratch *big.Int,
	cancel *CancelFlag,
) error {
	const chunkDigits = int64(18)
	const chunk = int64(1_000_000_000_000_000_000)
	scratch.SetInt64(chunk)
	for at := int64(0); shift >= chunkDigits; at++ {
		if err := cancellationCheckpoint(cancel, int(at)); err != nil {
			return err
		}
		value.Mul(value, scratch)
		shift -= chunkDigits
	}
	if shift != 0 {
		power := int64(1)
		for range shift {
			power *= 10
		}
		scratch.SetInt64(power)
		value.Mul(value, scratch)
	}
	return cancellationError(cancel)
}

func resolveWindowFrameAt(
	frame windowRowsFrame,
	position, rows int,
	groups []int,
	group *int,
) (int, int) {
	if frame.unit == windowFrameGroups {
		advanceWindowGroup(groups, position, group)
		start := resolveWindowGroupStart(frame.start, *group, rows, groups)
		end := resolveWindowGroupEnd(frame.end, *group, rows, groups)
		if end < start {
			end = start
		}
		return start, end
	}
	start := resolveWindowStart(frame.start, position, rows)
	end := resolveWindowEnd(frame.end, position, rows)
	if end < start {
		end = start
	}
	return start, end
}

func resolveWindowGroupStart(
	bound windowFrameBound,
	group, rows int,
	groups []int,
) int {
	switch bound.kind {
	case windowUnboundedPreceding:
		return 0
	case windowPreceding:
		if bound.offset > group {
			return 0
		}
		return groups[group-bound.offset]
	case windowCurrentRow:
		return groups[group]
	case windowFollowing:
		if bound.offset >= len(groups)-1-group {
			return rows
		}
		return groups[group+bound.offset]
	default:
		return rows
	}
}

func resolveWindowGroupEnd(
	bound windowFrameBound,
	group, rows int,
	groups []int,
) int {
	switch bound.kind {
	case windowPreceding:
		if bound.offset > group {
			return 0
		}
		return groups[group-bound.offset+1]
	case windowCurrentRow:
		return groups[group+1]
	case windowFollowing:
		if bound.offset >= len(groups)-2-group {
			return rows
		}
		return groups[group+bound.offset+1]
	case windowUnboundedFollowing:
		return rows
	default:
		return 0
	}
}

func (e *windowExecutor) buildWindowGroups(
	input *relationSpool,
	order []windowOrderKey,
	start, end int,
	cancel *CancelFlag,
) error {
	e.groups = e.groups[:0]
	e.groups = append(e.groups, 0)
	for position := start + 1; position < end; position++ {
		if err := cancellationCheckpoint(cancel, position-start); err != nil {
			return err
		}
		peer, err := windowPeers(
			input, order, e.order[position-1], e.order[position], cancel,
		)
		if err != nil {
			return err
		}
		if !peer {
			e.groups = append(e.groups, position-start)
		}
	}
	e.groups = append(e.groups, end-start)
	return cancellationError(cancel)
}

func windowAggregateValue(
	input *relationSpool,
	function windowFunctionSpec,
	row int,
) (scalar, bool) {
	if function.hasFilter {
		fc := input.columns[function.filterColumn].cells[row]
		if fc.flags&spoolFlagExternal != 0 {
			f := input.colOwner(function.filterColumn).extScalars[fc.rawOff]
			if f.kind != kindBool || !f.bval {
				return scalar{}, false
			}
		} else if fc.kind() != kindBool || !fc.bval() {
			return scalar{}, false
		}
	}
	if function.kind == windowCount && function.column < 0 {
		return scalar{}, true
	}
	vc := input.columns[function.column].cells[row]
	if vc.flags&spoolFlagExternal == 0 {
		vk := vc.kind()
		if vk == kindNull {
			return scalar{}, false
		}
		if function.kind == windowMin || function.kind == windowMax {
			if !function.order.accepts(vk) {
				return scalar{}, false
			}
		} else if function.kind != windowCount && vk != kindNumber {
			return scalar{}, false
		}
		return input.colOwner(function.column).scalarOf(vc), true
	}
	value := input.colOwner(function.column).extScalars[vc.rawOff]
	if value.kind == kindNull {
		return scalar{}, false
	}
	if function.kind == windowMin || function.kind == windowMax {
		if !function.order.accepts(value.kind) {
			return scalar{}, false
		}
	} else if function.kind != windowCount && value.kind != kindNumber {
		return scalar{}, false
	}
	return value, true
}

func (e *windowExecutor) resetWindowDistinct(cancel *CancelFlag) error {
	for at := range e.distinctEntries {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return err
		}
		slot := int(e.distinctEntries[at].slot)
		e.distinctCtrl[slot] = swissCtrlEmpty
		if slot < swissGroupWidth {
			e.distinctCtrl[len(e.distinctSlots)+slot] = swissCtrlEmpty
		}
		e.distinctSlots[slot] = 0
	}
	e.distinctEntries = e.distinctEntries[:0]
	return cancellationError(cancel)
}

func (e *windowExecutor) findWindowDistinct(
	input *relationSpool,
	column, row int,
	value scalar,
	insert bool,
	cancel *CancelFlag,
) (*windowDistinctEntry, bool, error) {
	if len(e.distinctSlots) == 0 {
		return nil, false, errWindowSize
	}
	hash := hashJoinValue(e.distinctSeed, value)
	h2 := byte(hash & 0x7f)
	g := (hash >> 7) & e.distinctGroupMask
	numGroups := int(e.distinctGroupMask + 1)
	step := uint64(1)
	for probes := 0; probes < numGroups; probes++ {
		if err := cancellationCheckpoint(cancel, probes); err != nil {
			return nil, false, err
		}
		base := int(g * swissGroupWidth)
		grp := (*[16]byte)(e.distinctCtrl[base:])
		for matches := swissMatchH2(grp, h2); matches != 0; matches &= matches - 1 {
			cand := base + bits.TrailingZeros16(matches)
			entry := &e.distinctEntries[e.distinctSlots[cand]-1]
			if entry.hash == hash {
				var existing scalar
				if column >= 0 {
					existing = input.scalarAt(column, entry.row)
				}
				if compareScalar(existing, value) == 0 {
					return entry, true, nil
				}
			}
		}
		if empty := swissMatchEmpty(grp); empty != 0 {
			if !insert {
				return nil, false, nil
			}
			if len(e.distinctEntries) == cap(e.distinctEntries) ||
				uint64(len(e.distinctEntries)) >= uint64(math.MaxUint32) {
				return nil, false, errWindowSize
			}
			idx := base + bits.TrailingZeros16(empty)
			index := len(e.distinctEntries)
			e.distinctEntries = append(e.distinctEntries, windowDistinctEntry{
				hash: hash, row: row, slot: uint32(idx),
			})
			e.distinctCtrl[idx] = h2
			if idx < swissGroupWidth {
				e.distinctCtrl[len(e.distinctSlots)+idx] = h2
			}
			e.distinctSlots[idx] = uint32(index + 1)
			return &e.distinctEntries[index], false, nil
		}
		g = (g + step) & e.distinctGroupMask
		step++
	}
	return nil, false, errWindowSize
}

func (e *windowExecutor) addWindowDistinct(
	input *relationSpool,
	column, row int,
	value scalar,
	function windowFunctionKind,
	cancel *CancelFlag,
) error {
	entry, _, err := e.findWindowDistinct(input, column, row, value, true, cancel)
	if err != nil {
		return err
	}
	if entry.count == math.MaxInt {
		return errWindowSize
	}
	first := entry.count == 0
	entry.count++
	if !first {
		return nil
	}
	entry.row = row
	if e.aggregate.n == math.MaxInt {
		return errWindowSize
	}
	// The entry retains the row that entered the frame, so the display
	// scale it carries leaves exactly as it came even when equal values are
	// spelled differently (1 and 1.0).
	if function == windowSum || function == windowAvg {
		if err := e.addWindowNumber(value); err != nil {
			return err
		}
	}
	e.aggregate.n++
	return nil
}

func (e *windowExecutor) removeWindowDistinct(
	input *relationSpool,
	column int,
	value scalar,
	function windowFunctionKind,
	cancel *CancelFlag,
) error {
	entry, found, err := e.findWindowDistinct(input, column, 0, value, false, cancel)
	if err != nil {
		return err
	}
	if !found || entry.count <= 0 || e.aggregate.n <= 0 {
		return errWindowSize
	}
	entry.count--
	if entry.count != 0 {
		return nil
	}
	if function == windowSum || function == windowAvg {
		var existing scalar
		if column >= 0 {
			existing = input.scalarAt(column, entry.row)
		}
		if err := e.subtractWindowNumber(existing); err != nil {
			return err
		}
	}
	e.aggregate.n--
	if e.aggregate.n == 0 {
		e.aggregate.sum.reset()
	}
	return nil
}

func (e *windowExecutor) walkDistinct(
	input *relationSpool,
	order []windowOrderKey,
	function windowFunctionSpec,
	outputColumn, partitionStart, partitionEnd int,
	writer *windowOutputWriter,
	cancel *CancelFlag,
) error {
	e.aggregate.reset()
	e.scales.reset()
	if err := e.resetWindowDistinct(cancel); err != nil {
		return err
	}
	rows := partitionEnd - partitionStart
	lo, hi, group := 0, 0, 0
	for position := 0; position < rows; position++ {
		if err := cancellationCheckpoint(cancel, position); err != nil {
			return err
		}
		selection, err := e.resolveWindowFrameSelection(
			input, order, function.frame, partitionStart, position, rows, &group, cancel,
		)
		if err != nil {
			return err
		}
		for hi < selection.hi {
			if err := cancellationCheckpoint(cancel, hi); err != nil {
				return err
			}
			row := e.order[partitionStart+hi]
			if value, include := windowAggregateValue(input, function, row); include {
				if err := e.addWindowDistinct(input, function.column, row, value, function.kind, cancel); err != nil {
					return err
				}
			}
			hi++
		}
		for lo < selection.lo {
			if err := cancellationCheckpoint(cancel, lo); err != nil {
				return err
			}
			row := e.order[partitionStart+lo]
			if value, include := windowAggregateValue(input, function, row); include {
				if err := e.removeWindowDistinct(input, function.column, value, function.kind, cancel); err != nil {
					return err
				}
			}
			lo++
		}
		for at := selection.skipLo; at < selection.skipHi; at++ {
			if err := cancellationCheckpoint(cancel, at); err != nil {
				return err
			}
			if !selection.excluded(at) {
				continue
			}
			row := e.order[partitionStart+at]
			if value, include := windowAggregateValue(input, function, row); include {
				if err := e.removeWindowDistinct(input, function.column, value, function.kind, cancel); err != nil {
					return err
				}
			}
		}
		cell := windowIntegerCell(e.aggregate.n)
		if function.kind != windowCount {
			cell, err = e.windowExactCell(function.kind, function.float)
			if err != nil {
				return err
			}
		}
		if err := writer.put(outputColumn, e.order[partitionStart+position], cell); err != nil {
			return err
		}
		for at := selection.skipLo; at < selection.skipHi; at++ {
			if err := cancellationCheckpoint(cancel, at); err != nil {
				return err
			}
			if !selection.excluded(at) {
				continue
			}
			row := e.order[partitionStart+at]
			if value, include := windowAggregateValue(input, function, row); include {
				if err := e.addWindowDistinct(input, function.column, row, value, function.kind, cancel); err != nil {
					return err
				}
			}
		}
	}
	return cancellationError(cancel)
}

func resolveWindowStart(bound windowFrameBound, position, rows int) int {
	switch bound.kind {
	case windowUnboundedPreceding:
		return 0
	case windowPreceding:
		if bound.offset > position {
			return 0
		}
		return position - bound.offset
	case windowCurrentRow:
		return position
	case windowFollowing:
		if bound.offset >= rows-position {
			return rows
		}
		return position + bound.offset
	default:
		return rows
	}
}

func resolveWindowEnd(bound windowFrameBound, position, rows int) int {
	switch bound.kind {
	case windowPreceding:
		if bound.offset > position {
			return 0
		}
		return position - bound.offset + 1
	case windowCurrentRow:
		return position + 1
	case windowFollowing:
		if bound.offset >= rows-1-position {
			return rows
		}
		return position + bound.offset + 1
	case windowUnboundedFollowing:
		return rows
	default:
		return 0
	}
}

func (e *windowExecutor) walkCount(
	input *relationSpool,
	order []windowOrderKey,
	function windowFunctionSpec,
	outputColumn, partitionStart, partitionEnd int,
	writer *windowOutputWriter,
	cancel *CancelFlag,
) error {
	rows := partitionEnd - partitionStart
	// Sorting has finished and e.order owns the permutation. Reuse the
	// admitted sort scratch for inclusive prefix counts, rebuilding it for
	// each function/partition and on both output passes. Exclusions then cost
	// O(1) per row even when the entire partition is one peer group.
	var counts []int
	if function.column >= 0 || function.hasFilter {
		counts = e.sortScratch[:rows]
		count := 0
		for position := range counts {
			if err := cancellationCheckpoint(cancel, position); err != nil {
				return err
			}
			row := e.order[partitionStart+position]
			if _, include := windowAggregateValue(input, function, row); include {
				count++ // At most rows, which already fits in int.
			}
			counts[position] = count
		}
	}
	group := 0
	for position := 0; position < rows; position++ {
		if err := cancellationCheckpoint(cancel, position); err != nil {
			return err
		}
		selection, err := e.resolveWindowFrameSelection(
			input, order, function.frame, partitionStart, position, rows, &group, cancel,
		)
		if err != nil {
			return err
		}
		selectedCount := selection.count()
		if counts != nil {
			selectedCount = windowPrefixCount(counts, selection.lo, selection.hi) -
				windowPrefixCount(counts, selection.skipLo, selection.skipHi)
			if selection.keep >= selection.skipLo && selection.keep < selection.skipHi {
				selectedCount += windowPrefixCount(counts, selection.keep, selection.keep+1)
			}
		}
		if err := writer.put(
			outputColumn, e.order[partitionStart+position], windowIntegerCell(selectedCount),
		); err != nil {
			return err
		}
	}
	return cancellationError(cancel)
}

// windowPrefixCount counts eligible rows in the half-open interval [lo, hi).
func windowPrefixCount(counts []int, lo, hi int) int {
	if lo == hi {
		return 0
	}
	count := counts[hi-1]
	if lo > 0 {
		count -= counts[lo-1]
	}
	return count
}

func (e *windowExecutor) walkExact(
	input *relationSpool,
	order []windowOrderKey,
	function windowFunctionSpec,
	outputColumn, partitionStart, partitionEnd int,
	writer *windowOutputWriter,
	cancel *CancelFlag,
) error {
	e.aggregate.reset()
	e.scales.reset()
	rows := partitionEnd - partitionStart
	lo, hi := 0, 0
	group := 0
	for position := 0; position < rows; position++ {
		if err := cancellationCheckpoint(cancel, position); err != nil {
			return err
		}
		selection, err := e.resolveWindowFrameSelection(
			input, order, function.frame, partitionStart, position, rows, &group, cancel,
		)
		if err != nil {
			return err
		}
		wantLo, wantHi := selection.lo, selection.hi
		for hi < wantHi {
			if err := cancellationCheckpoint(cancel, hi); err != nil {
				return err
			}
			row := e.order[partitionStart+hi]
			if value, include := windowAggregateValue(input, function, row); include {
				if err := e.addWindowNumber(value); err != nil {
					return err
				}
				e.aggregate.n++
			}
			hi++
		}
		for lo < wantLo {
			if err := cancellationCheckpoint(cancel, lo); err != nil {
				return err
			}
			row := e.order[partitionStart+lo]
			if value, include := windowAggregateValue(input, function, row); include {
				if err := e.subtractWindowNumber(value); err != nil {
					return err
				}
				e.aggregate.n--
				if e.aggregate.n == 0 {
					e.aggregate.sum.reset()
				}
			}
			lo++
		}
		for at := selection.skipLo; at < selection.skipHi; at++ {
			if err := cancellationCheckpoint(cancel, at); err != nil {
				return err
			}
			if !selection.excluded(at) {
				continue
			}
			row := e.order[partitionStart+at]
			if value, include := windowAggregateValue(input, function, row); include {
				if err := e.subtractWindowNumber(value); err != nil {
					return err
				}
				e.aggregate.n--
				if e.aggregate.n == 0 {
					e.aggregate.sum.reset()
				}
			}
		}
		cell, err := e.windowExactCell(function.kind, function.float)
		if err != nil {
			return err
		}
		if err := writer.put(outputColumn, e.order[partitionStart+position], cell); err != nil {
			return err
		}
		for at := selection.skipLo; at < selection.skipHi; at++ {
			if err := cancellationCheckpoint(cancel, at); err != nil {
				return err
			}
			if !selection.excluded(at) {
				continue
			}
			row := e.order[partitionStart+at]
			if value, include := windowAggregateValue(input, function, row); include {
				if err := e.addWindowNumber(value); err != nil {
					return err
				}
				e.aggregate.n++
			}
		}
	}
	return cancellationError(cancel)
}

func (e *windowExecutor) addWindowNumber(value scalar) error {
	if err := e.scales.add(scalarDisplayScale(value)); err != nil {
		return err
	}
	return e.aggregate.sum.add(value, &e.aggregateLease, &e.aggregateBudget)
}

func (e *windowExecutor) subtractWindowNumber(value scalar) error {
	negated, err := e.negatedWindowNumber(value)
	if err != nil {
		return err
	}
	e.scales.remove(scalarDisplayScale(value))
	return e.aggregate.sum.add(negated, &e.aggregateLease, &e.aggregateBudget)
}

func (e *windowExecutor) negatedWindowNumber(value scalar) (scalar, error) {
	negated := value
	negated.isInt = false
	if value.isInt && value.ival != math.MinInt64 {
		negated.isInt = true
		negated.ival = -value.ival
	}
	if len(value.num) != 0 && value.num[0] == '-' {
		negated.num = value.num[1:]
		negated.raw = negated.num
	} else {
		e.negative = e.negative[:0]
		if cap(e.negative) < len(value.num)+1 {
			return scalar{}, errWindowSize
		}
		e.negative = append(e.negative, '-')
		e.negative = append(e.negative, value.num...)
		negated.num = e.negative
		negated.raw = e.negative
	}
	return negated, nil
}

func (e *windowExecutor) windowExactCell(kind windowFunctionKind, float bool) (Cell, error) {
	if e.aggregate.n == 0 {
		return nullCell(), nil
	}
	d := &e.numeric
	if err := d.loadAggregateSum(0, 0, &e.aggregate.sum, e.scales.max(), &e.aggregateLease, &e.aggregateBudget); err != nil {
		return Cell{}, err
	}
	if float {
		sum, err := d.float64Value(&d.a, d.leftScale)
		if err != nil {
			return Cell{}, err
		}
		if kind == windowAvg {
			sum /= float64(e.aggregate.n)
		}
		return Cell{kind: TypeNumber, word: math.Float64bits(sum)}, nil
	}
	coefficient, scale := &d.a, d.leftScale
	if kind == windowAvg {
		var err error
		if scale, err = d.average(e.aggregate.n, &e.aggregateBudget); err != nil {
			return Cell{}, err
		}
		coefficient = &d.result
	}
	width, fixed := d.aggregateNumberLen(coefficient, scale)
	if width > int64(cap(e.numberOut)) {
		return Cell{}, errWindowSize
	}
	e.numberOut = d.appendAggregateNumber(e.numberOut[:0], scale, fixed)
	cell := Cell{kind: TypeNumber, flag: cellNumberRaw, raw: e.numberOut}
	if value, ok := aggregateNumberInt64(coefficient, scale); ok {
		cell.flag |= cellInteger
		cell.word = uint64(value)
	}
	return cell, nil
}

func (e *windowExecutor) windowDecimalCell(value *decimalSum) (Cell, error) {
	negative := value.sign() < 0
	e.negative = e.negative[:0]
	if value.big {
		if value.digits+1 > cap(e.negative) {
			return Cell{}, errWindowSize
		}
		e.negative = value.coeff.Append(e.negative, 10)
		digits := e.negative
		if len(e.negative) != 0 && e.negative[0] == '-' {
			digits = e.negative[1:]
		}
		if !value.scale.IsInt64() {
			need := saturatedBytes(
				int64(len(digits)+boolInt(negative)+1),
				int64(value.scale.BitLen()+2),
			)
			if need > int64(cap(e.numberOut)) {
				return Cell{}, errWindowSize
			}
			e.numberOut = e.numberOut[:0]
			if negative {
				e.numberOut = append(e.numberOut, '-')
			}
			e.numberOut = append(e.numberOut, digits...)
			e.numberOut = append(e.numberOut, 'e')
			e.numberOut = value.scale.Append(e.numberOut, 10)
			return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: e.numberOut}, nil
		}
		scale := value.scale.Int64()
		for len(digits) > 1 && digits[len(digits)-1] == '0' {
			if scale == math.MaxInt64 {
				return Cell{}, errWindowSize
			}
			digits = digits[:len(digits)-1]
			scale++
		}
		return e.formatWindowAverage(negative, digits, scale)
	}
	e.negative = strconv.AppendUint(e.negative, absInt64(value.smallCoeff), 10)
	digits := e.negative
	scale := value.smallScale
	for len(digits) > 1 && digits[len(digits)-1] == '0' {
		if scale == math.MaxInt64 {
			return Cell{}, errWindowSize
		}
		digits = digits[:len(digits)-1]
		scale++
	}
	return e.formatWindowAverage(negative, digits, scale)
}

func (e *windowExecutor) divideWindowAverage(
	negative bool,
	numerator []byte,
	denominator uint64,
	baseScale int64,
) (Cell, bool, error) {
	if denominator == 0 {
		return Cell{}, false, errWindowSize
	}
	digits := e.negative[:0]
	remainder := uint64(0)
	weight := int64(-1)
	started := false
	tailNonZero := false
	for at, encoded := range numerator {
		digit, next, ok := windowDivideDigit(remainder, encoded-'0', denominator)
		if !ok {
			return Cell{}, false, nil
		}
		remainder = next
		if !started && digit == 0 {
			continue
		}
		if !started {
			started = true
			weight = int64(len(numerator) - 1 - at)
		}
		if len(digits) < averageDigits+1 {
			digits = append(digits, digit+'0')
		} else if digit != 0 {
			tailNonZero = true
		}
	}
	for !started || remainder != 0 && len(digits) < averageDigits+1 {
		digit, next, ok := windowDivideDigit(remainder, 0, denominator)
		if !ok {
			return Cell{}, false, nil
		}
		remainder = next
		if !started && digit == 0 {
			weight--
			continue
		}
		if !started {
			started = true
		}
		digits = append(digits, digit+'0')
	}
	tailNonZero = tailNonZero || remainder != 0
	if len(digits) == 0 {
		e.numberOut = append(e.numberOut[:0], '0')
		return Cell{
			kind: TypeNumber, flag: cellNumberRaw | cellInteger,
			raw: e.numberOut, word: 0,
		}, true, nil
	}
	if len(digits) > averageDigits {
		guard := digits[averageDigits]
		digits = digits[:averageDigits]
		round := guard > '5' || guard == '5' &&
			(tailNonZero || (digits[len(digits)-1]-'0')&1 != 0)
		if round {
			at := len(digits) - 1
			for at >= 0 && digits[at] == '9' {
				digits[at] = '0'
				at--
			}
			if at >= 0 {
				digits[at]++
			} else {
				if len(digits) == cap(digits) {
					return Cell{}, false, nil
				}
				digits = append(digits, 0)
				copy(digits[1:], digits[:len(digits)-1])
				digits[0] = '1'
				weight++
			}
		}
	}
	scale, ok := checkedAddInt64(baseScale, weight)
	if !ok {
		return Cell{}, false, nil
	}
	scale, ok = checkedAddInt64(scale, -int64(len(digits)-1))
	if !ok {
		return Cell{}, false, nil
	}
	for len(digits) > 1 && digits[len(digits)-1] == '0' {
		if scale == math.MaxInt64 {
			return Cell{}, false, nil
		}
		digits = digits[:len(digits)-1]
		scale++
	}
	cell, err := e.formatWindowAverage(negative, digits, scale)
	return cell, true, err
}

func windowDivideDigit(
	remainder uint64,
	digit byte,
	denominator uint64,
) (byte, uint64, bool) {
	high, low := bits.Mul64(remainder, 10)
	low, carry := bits.Add64(low, uint64(digit), 0)
	high += carry
	if high >= denominator {
		return 0, 0, false
	}
	quotient, next := bits.Div64(high, low, denominator)
	if quotient > 9 {
		return 0, 0, false
	}
	return byte(quotient), next, true
}

func (e *windowExecutor) formatWindowAverage(
	negative bool,
	digits []byte,
	scale int64,
) (Cell, error) {
	sign := int64(0)
	if negative {
		sign = 1
	}
	width := saturatedBytes(sign, int64(len(digits)))
	fixed := true
	switch {
	case scale >= 0:
		width = saturatedBytes(width, scale)
	case scale == math.MinInt64:
		fixed = false
	case scale > -int64(len(digits)):
		width = saturatedBytes(width, 1)
	default:
		width = saturatedBytes(width, saturatedBytes(2, -scale-int64(len(digits))))
	}
	fixed = fixed && width <= maxFixedAggregateJSON
	e.numberOut = e.numberOut[:0]
	if fixed {
		if width > int64(cap(e.numberOut)) {
			return Cell{}, errWindowSize
		}
		if negative {
			e.numberOut = append(e.numberOut, '-')
		}
		switch {
		case scale >= 0:
			e.numberOut = append(e.numberOut, digits...)
			for range scale {
				e.numberOut = append(e.numberOut, '0')
			}
		case scale > -int64(len(digits)):
			point := len(digits) + int(scale)
			e.numberOut = append(e.numberOut, digits[:point]...)
			e.numberOut = append(e.numberOut, '.')
			e.numberOut = append(e.numberOut, digits[point:]...)
		default:
			e.numberOut = append(e.numberOut, '0', '.')
			for range -scale - int64(len(digits)) {
				e.numberOut = append(e.numberOut, '0')
			}
			e.numberOut = append(e.numberOut, digits...)
		}
	} else {
		need := saturatedBytes(saturatedBytes(sign, int64(len(digits))), 32)
		if need > int64(cap(e.numberOut)) {
			return Cell{}, errWindowSize
		}
		if negative {
			e.numberOut = append(e.numberOut, '-')
		}
		e.numberOut = append(e.numberOut, digits...)
		if scale != 0 {
			e.numberOut = append(e.numberOut, 'e')
			e.numberOut = strconv.AppendInt(e.numberOut, scale, 10)
		}
	}
	cell := Cell{kind: TypeNumber, flag: cellNumberRaw, raw: e.numberOut}
	if integer, ok := windowAverageInt64(negative, digits, scale); ok {
		cell.flag |= cellInteger
		cell.word = uint64(integer)
	}
	return cell, nil
}

func windowAverageInt64(negative bool, digits []byte, scale int64) (int64, bool) {
	if scale < 0 || scale > 18 {
		return 0, false
	}
	limit := uint64(math.MaxInt64)
	if negative {
		limit++
	}
	value := uint64(0)
	for _, digit := range digits {
		if value > (limit-uint64(digit-'0'))/10 {
			return 0, false
		}
		value = value*10 + uint64(digit-'0')
	}
	for range scale {
		if value > limit/10 {
			return 0, false
		}
		value *= 10
	}
	if negative {
		if value == uint64(math.MaxInt64)+1 {
			return math.MinInt64, true
		}
		return -int64(value), true
	}
	return int64(value), true
}

func (e *windowExecutor) walkExtreme(
	input *relationSpool,
	order []windowOrderKey,
	function windowFunctionSpec,
	outputColumn, partitionStart, partitionEnd int,
	writer *windowOutputWriter,
	cancel *CancelFlag,
) error {
	if function.frame.exclusion != windowExcludeNoOthers {
		return e.walkExcludedExtreme(
			input, order, function, outputColumn,
			partitionStart, partitionEnd, writer, cancel,
		)
	}
	if handled, err := e.tryWalkInt64Extreme(
		input, function, outputColumn, partitionStart, partitionEnd, writer, cancel,
	); handled || err != nil {
		return err
	}
	e.deque = e.deque[:0]
	head := 0
	rows := partitionEnd - partitionStart
	lo, hi := 0, 0
	group := 0
	for position := 0; position < rows; position++ {
		if err := cancellationCheckpoint(cancel, position); err != nil {
			return err
		}
		selection, err := e.resolveWindowFrameSelection(
			input, order, function.frame, partitionStart, position, rows, &group, cancel,
		)
		if err != nil {
			return err
		}
		wantLo, wantHi := selection.lo, selection.hi
		for hi < wantHi {
			if err := cancellationCheckpoint(cancel, hi); err != nil {
				return err
			}
			row := e.order[partitionStart+hi]
			if value, include := windowAggregateValue(input, function, row); include {
				for len(e.deque) > head {
					lastPosition := e.deque[len(e.deque)-1]
					last := input.scalarAt(function.column, e.order[partitionStart+lastPosition])
					comparison := compareWindowExtreme(function.order, last, value)
					if function.kind == windowMax {
						comparison = -comparison
					}
					// An equal earlier value leaves too: PostgreSQL keeps
					// the later of two equal inputs. DISTINCT keeps the
					// first of each equal group, so the earlier one stays.
					if comparison < 0 || comparison == 0 && function.distinct {
						break
					}
					e.deque = e.deque[:len(e.deque)-1]
				}
				e.deque = append(e.deque, hi)
			}
			hi++
		}
		for lo < wantLo {
			if err := cancellationCheckpoint(cancel, lo); err != nil {
				return err
			}
			if head < len(e.deque) && e.deque[head] == lo {
				head++
			}
			lo++
		}
		cell := nullCell()
		for at := head; at < len(e.deque); at++ {
			position := e.deque[at]
			if selection.excluded(position) {
				continue
			}
			row := e.order[partitionStart+position]
			cell = cellFromScalar(input.scalarAt(function.column, row))
			break
		}
		if err := writer.put(outputColumn, e.order[partitionStart+position], cell); err != nil {
			return err
		}
	}
	return cancellationError(cancel)
}

func windowRowsFrameDequeCap(frame windowRowsFrame, rows int) int {
	if rows <= 0 || rows > math.MaxInt32 {
		return 0
	}
	width := rows
	switch {
	case frame.start.kind == windowCurrentRow && frame.end.kind == windowCurrentRow:
		width = 1
	case frame.start.kind == windowPreceding && frame.end.kind == windowCurrentRow:
		if frame.start.offset >= 0 && frame.start.offset < rows {
			width = frame.start.offset + 1
		}
	case frame.start.kind == windowCurrentRow && frame.end.kind == windowFollowing:
		if frame.end.offset >= 0 && frame.end.offset < rows {
			width = frame.end.offset + 1
		}
	case frame.start.kind == windowPreceding && frame.end.kind == windowFollowing:
		if frame.start.offset >= 0 && frame.end.offset >= 0 &&
			frame.start.offset < rows && frame.end.offset < rows-frame.start.offset {
			width = frame.start.offset + frame.end.offset + 1
		}
	case frame.start.kind == windowPreceding && frame.end.kind == windowPreceding:
		if frame.start.offset >= frame.end.offset {
			d := frame.start.offset - frame.end.offset
			if d < rows {
				width = d + 1
			}
		}
	case frame.start.kind == windowFollowing && frame.end.kind == windowFollowing:
		if frame.end.offset >= frame.start.offset {
			d := frame.end.offset - frame.start.offset
			if d < rows {
				width = d + 1
			}
		}
	}
	if width > rows {
		width = rows
	}
	return nextPow2Deque(width + 1)
}

func (e *windowExecutor) tryWalkInt64Extreme(
	input *relationSpool,
	function windowFunctionSpec,
	outputColumn, partitionStart, partitionEnd int,
	writer *windowOutputWriter,
	cancel *CancelFlag,
) (bool, error) {
	if writer.local != nil ||
		function.frame.unit != windowFrameRows ||
		function.frame.exclusion != windowExcludeNoOthers ||
		function.hasFilter ||
		function.distinct ||
		function.order != ExtremeJSON ||
		function.column < 0 {
		return false, nil
	}
	rows := partitionEnd - partitionStart
	if rows <= 0 || rows > math.MaxInt32 {
		return false, nil
	}
	ringCap := windowRowsFrameDequeCap(function.frame, rows)
	if ringCap == 0 || len(e.dequePos) < ringCap || len(e.dequeVals) < ringCap {
		return false, nil
	}

	cells := input.columns[function.column].cells
	orderSlice := e.order
	// Confirm every non-null cell in this partition is an inline int64 before
	// writing output or charging payload bytes.
	for i := partitionStart; i < partitionEnd; i++ {
		if err := cancellationCheckpoint(cancel, i-partitionStart); err != nil {
			return false, err
		}
		vc := cells[orderSlice[i]]
		if vc.flags&spoolFlagExternal != 0 {
			return false, nil
		}
		vk := vc.kind()
		if vk != kindNull && (vk != kindNumber || vc.flags&spoolFlagIsInt == 0) {
			return false, nil
		}
	}

	owner := input.colOwner(function.column)
	dstCol := writer.dst.columns[outputColumn].cells
	qPos := e.dequePos[:ringCap]
	qVals := e.dequeVals[:ringCap]
	mask := uint32(ringCap - 1)
	var head, tail uint32
	hi := 0
	isMax := function.kind == windowMax
	isTrailing := function.frame.start.kind == windowPreceding && function.frame.end.kind == windowCurrentRow
	prec := function.frame.start.offset
	var stackBuf [24]byte

	for position := 0; position < rows; position++ {
		if err := cancellationCheckpoint(cancel, position); err != nil {
			return true, err
		}
		var wantLo, wantHi int
		if isTrailing {
			if prec <= position {
				wantLo = position - prec
			}
			wantHi = position + 1
		} else {
			wantLo = resolveWindowStart(function.frame.start, position, rows)
			wantHi = resolveWindowEnd(function.frame.end, position, rows)
			if wantHi < wantLo {
				wantHi = wantLo
			}
		}

		if isMax {
			for hi < wantHi {
				if err := cancellationCheckpoint(cancel, hi); err != nil {
					return true, err
				}
				vc := cells[orderSlice[partitionStart+hi]]
				if vc.flags&spoolFlagIsInt != 0 {
					v := vc.ival
					for head != tail && qVals[(tail-1)&mask] <= v {
						tail--
					}
					qPos[tail&mask] = int32(hi)
					qVals[tail&mask] = v
					tail++
				}
				hi++
			}
		} else {
			for hi < wantHi {
				if err := cancellationCheckpoint(cancel, hi); err != nil {
					return true, err
				}
				vc := cells[orderSlice[partitionStart+hi]]
				if vc.flags&spoolFlagIsInt != 0 {
					v := vc.ival
					for head != tail && qVals[(tail-1)&mask] >= v {
						tail--
					}
					qPos[tail&mask] = int32(hi)
					qVals[tail&mask] = v
					tail++
				}
				hi++
			}
		}
		for head != tail && int(qPos[head&mask]) < wantLo {
			head++
		}

		outRow := orderSlice[partitionStart+position]
		if head == tail {
			if err := writer.put(outputColumn, outRow, nullCell()); err != nil {
				return true, err
			}
			continue
		}
		bestRow := orderSlice[partitionStart+int(qPos[head&mask])]
		src := cells[bestRow]
		if src.hasRaw() && src.rawLen != 0 {
			need := int(src.rawLen)
			if err := writer.reservePayload(int64(need)); err != nil {
				return true, err
			}
			slabID, off, raw := writer.allocSpan(need)
			copy(raw, owner.sliceAt(src.slabID, src.rawOff, src.rawLen))
			sc := writer.dst.makeCell(kindNumber, true, slabID, off, src.rawLen)
			sc.flags |= spoolFlagIsInt
			sc.ival = src.ival
			dstCol[outRow] = sc
			continue
		}
		formatted := strconv.AppendInt(stackBuf[:0], src.ival, 10)
		need := len(formatted)
		if err := writer.reservePayload(int64(need)); err != nil {
			return true, err
		}
		slabID, off, raw := writer.allocSpan(need)
		copy(raw, formatted)
		sc := writer.dst.makeCell(kindNumber, true, slabID, off, uint32(need))
		sc.flags |= spoolFlagIsInt
		sc.ival = src.ival
		dstCol[outRow] = sc
	}
	return true, cancellationError(cancel)
}

func (e *windowExecutor) walkExcludedExtreme(
	input *relationSpool,
	order []windowOrderKey,
	function windowFunctionSpec,
	outputColumn, partitionStart, partitionEnd int,
	writer *windowOutputWriter,
	cancel *CancelFlag,
) error {
	rows := partitionEnd - partitionStart
	entries, ok := windowExtremaEntries(rows)
	if !ok || entries > len(e.extrema) {
		return errWindowSize
	}
	tree := e.extrema[:entries]
	for at := range tree {
		if err := cancellationCheckpoint(cancel, at); err != nil {
			return err
		}
		tree[at] = -1
	}
	leaves := entries / 2
	for position := 0; position < rows; position++ {
		row := e.order[partitionStart+position]
		if _, include := windowAggregateValue(input, function, row); include {
			tree[leaves+position] = position
		}
	}
	for node := leaves - 1; node > 0; node-- {
		if err := cancellationCheckpoint(cancel, node); err != nil {
			return err
		}
		tree[node] = e.chooseWindowExtreme(
			input, function, partitionStart, tree[node*2], tree[node*2+1],
		)
	}

	group := 0
	for position := 0; position < rows; position++ {
		if err := cancellationCheckpoint(cancel, position); err != nil {
			return err
		}
		selection, err := e.resolveWindowFrameSelection(
			input, order, function.frame, partitionStart, position, rows, &group, cancel,
		)
		if err != nil {
			return err
		}
		best, err := e.queryWindowExtreme(
			input, function, partitionStart, tree, leaves,
			selection.lo, selection.skipLo, cancel,
		)
		if err != nil {
			return err
		}
		if selection.keep >= selection.skipLo && selection.keep < selection.skipHi {
			row := e.order[partitionStart+selection.keep]
			if _, include := windowAggregateValue(input, function, row); include {
				best = e.chooseWindowExtreme(
					input, function, partitionStart, best, selection.keep,
				)
			}
		}
		tail, err := e.queryWindowExtreme(
			input, function, partitionStart, tree, leaves,
			selection.skipHi, selection.hi, cancel,
		)
		if err != nil {
			return err
		}
		best = e.chooseWindowExtreme(input, function, partitionStart, best, tail)
		cell := nullCell()
		if best >= 0 {
			row := e.order[partitionStart+best]
			cell = cellFromScalar(input.scalarAt(function.column, row))
		}
		if err := writer.put(outputColumn, e.order[partitionStart+position], cell); err != nil {
			return err
		}
	}
	return cancellationError(cancel)
}

func (e *windowExecutor) queryWindowExtreme(
	input *relationSpool,
	function windowFunctionSpec,
	partitionStart int,
	tree []int,
	leaves, lo, hi int,
	cancel *CancelFlag,
) (int, error) {
	best := -1
	left, right := leaves+lo, leaves+hi
	for left < right {
		if err := cancellationCheckpoint(cancel, left); err != nil {
			return -1, err
		}
		if left&1 != 0 {
			best = e.chooseWindowExtreme(input, function, partitionStart, best, tree[left])
			left++
		}
		if right&1 != 0 {
			right--
			best = e.chooseWindowExtreme(input, function, partitionStart, best, tree[right])
		}
		left /= 2
		right /= 2
	}
	return best, cancellationError(cancel)
}

func (e *windowExecutor) chooseWindowExtreme(
	input *relationSpool,
	function windowFunctionSpec,
	partitionStart, left, right int,
) int {
	if left < 0 {
		return right
	}
	if right < 0 {
		return left
	}
	leftValue := input.scalarAt(function.column, e.order[partitionStart+left])
	rightValue := input.scalarAt(function.column, e.order[partitionStart+right])
	comparison := compareWindowExtreme(function.order, leftValue, rightValue)
	if function.kind == windowMax {
		comparison = -comparison
	}
	// Of two equal values the later frame position wins, as PostgreSQL's
	// smaller/larger transition keeps the later input; DISTINCT keeps the
	// first of each equal group.
	if comparison < 0 || comparison == 0 && (left > right) != function.distinct {
		return left
	}
	return right
}

// compareWindowExtreme compares two MIN or MAX inputs under order.
func compareWindowExtreme(order ExtremeOrder, a, b scalar) int {
	if order.Textual() {
		return CompareExtremeText(order, a.sval, b.sval)
	}
	return compareScalar(a, b)
}

// windowScales counts the display scales of the values in a window frame,
// sorted by scale, so the frame's largest scale is known after a value
// leaves it, as PostgreSQL's numeric inverse transition tracks maxScale.
type windowScales struct {
	counts []windowScaleCount
}

type windowScaleCount struct {
	scale int32
	n     int
}

func (s *windowScales) reset() { s.counts = s.counts[:0] }

func (s *windowScales) max() int32 {
	if len(s.counts) == 0 {
		return 0
	}
	return s.counts[len(s.counts)-1].scale
}

func (s *windowScales) add(scale int32) error {
	i := len(s.counts)
	for i > 0 && s.counts[i-1].scale > scale {
		i--
	}
	if i > 0 && s.counts[i-1].scale == scale {
		if s.counts[i-1].n == math.MaxInt {
			return errWindowSize
		}
		s.counts[i-1].n++
		return nil
	}
	s.counts = append(s.counts, windowScaleCount{})
	copy(s.counts[i+1:], s.counts[i:])
	s.counts[i] = windowScaleCount{scale: scale, n: 1}
	return nil
}

func (s *windowScales) remove(scale int32) {
	for i := len(s.counts) - 1; i >= 0; i-- {
		if s.counts[i].scale != scale {
			continue
		}
		if s.counts[i].n--; s.counts[i].n == 0 {
			s.counts = append(s.counts[:i], s.counts[i+1:]...)
		}
		return
	}
}
