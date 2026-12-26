package query

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/filterterm"
)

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
	intBytes := saturatedProduct(int64(shape.rows), windowIntSize)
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
			int64(shape.extremaEntries), windowIntSize,
		))
	}
	if shape.needsGroups {
		if shape.rows == math.MaxInt {
			return windowExecutionShape{}, errWindowSize
		}
		groupBytes := saturatedProduct(
			int64(shape.rows+1), windowIntSize,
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
			int64(shape.distinctSlots), windowU32Size,
		))
		work = saturatedBytes(work, saturatedProduct(
			int64(shape.distinctEntries), windowDistinctEntrySize,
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
