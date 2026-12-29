package query

import (
	"fmt"
	"math/big"
	"slices"
	"strings"
	"testing"
)

func runWindowTest(
	t testing.TB,
	input *relationSpool,
	plan *windowPlan,
) *relationSpool {
	t.Helper()
	var executor windowExecutor
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	charge, err := executor.execute(input, plan, &frame, nil)
	if err != nil {
		t.Fatal(err)
	}
	frame.intermediate.release(charge)
	return &executor.result
}

func windowTestScalar(t testing.TB, value string) scalar {
	t.Helper()
	spool := buildSetTestSpool(t, [][]string{{value}})
	return spool.scalarAt(0, 0)
}

func buildWindowRows(t testing.TB, rows int) relationSpool {
	t.Helper()
	data := make([][]string, rows)
	for row := range data {
		data[row] = []string{
			fmt.Sprintf("%d", row%7),
			fmt.Sprintf("%d.0", row%97),
			fmt.Sprintf("%d", row%31-15),
			[]string{`true`, `false`, `null`}[row%3],
		}
	}
	return buildSetTestSpool(t, data)
}

func windowStressPlan() windowPlan {
	frame := windowRowsFrame{
		start: windowFrameBound{kind: windowPreceding, offset: 8},
		end:   windowFrameBound{kind: windowFollowing, offset: 4},
	}
	groupsFrame := windowRowsFrame{
		unit:  windowFrameGroups,
		start: windowFrameBound{kind: windowPreceding, offset: 1},
		end:   windowFrameBound{kind: windowFollowing, offset: 1},
	}
	excludedFrame := frame
	excludedFrame.exclusion = windowExcludeGroup
	rangeBytes := []byte(`2.5`)
	rangeOffset := scalar{kind: kindNumber, num: rangeBytes, raw: rangeBytes}
	rangeFrame := windowRowsFrame{
		unit: windowFrameRange,
		start: windowFrameBound{
			kind: windowPreceding, rangeOffset: rangeOffset,
		},
		end: windowFrameBound{
			kind: windowFollowing, rangeOffset: rangeOffset,
		},
		exclusion: windowExcludeTies,
	}
	return windowPlan{
		partition: []int{0},
		order: []windowOrderKey{{
			column: 1, descending: true, nulls: windowNullsLast,
		}},
		functions: []windowFunctionSpec{
			{kind: windowRowNumber, column: -1},
			{kind: windowRank, column: -1},
			{kind: windowDenseRank, column: -1},
			{kind: windowNTile, column: -1, buckets: 11},
			{kind: windowPercentRank, column: -1},
			{kind: windowCumeDist, column: -1},
			{kind: windowLag, column: 2, offset: 3},
			{kind: windowLead, column: 2, offset: 2},
			{kind: windowLag, column: 2, offset: 3, nullTreatment: windowIgnoreNulls},
			{kind: windowLead, column: 2, offset: 2, nullTreatment: windowIgnoreNulls},
			{kind: windowCount, column: -1, frame: frame},
			{kind: windowCount, column: 2, frame: frame},
			{kind: windowSum, column: 2, frame: frame},
			{kind: windowCount, column: 2, frame: excludedFrame, distinct: true},
			{kind: windowSum, column: 2, frame: excludedFrame, distinct: true,
				hasFilter: true, filterColumn: 3},
			{kind: windowAvg, column: 2, frame: frame},
			{kind: windowMin, column: 2, frame: frame},
			{kind: windowMax, column: 2, frame: frame},
			{kind: windowFirstValue, column: 2, frame: frame},
			{kind: windowLastValue, column: 2, frame: frame},
			{kind: windowNthValue, column: 2, nth: 3, frame: frame},
			{kind: windowFirstValue, column: 2, frame: excludedFrame,
				nullTreatment: windowIgnoreNulls},
			{kind: windowNthValue, column: 2, nth: 3, frame: excludedFrame,
				nullTreatment: windowIgnoreNulls, fromLast: true},
			{kind: windowCount, column: -1, frame: groupsFrame},
			{kind: windowSum, column: 2, frame: groupsFrame},
			{kind: windowCount, column: -1, frame: excludedFrame},
			{kind: windowCount, column: 2, frame: excludedFrame,
				hasFilter: true, filterColumn: 3},
			{kind: windowMax, column: 2, frame: excludedFrame},
			{kind: windowSum, column: 2, frame: rangeFrame},
			{kind: windowFirstValue, column: 2, frame: rangeFrame},
		},
	}
}

func referenceWindowIntegerRows(
	t testing.TB,
	input *relationSpool,
	plan *windowPlan,
) [][]string {
	t.Helper()
	order := make([]int, input.rows)
	for row := range order {
		order[row] = row
	}
	slices.SortStableFunc(order, func(left, right int) int {
		comparison, err := input.compareWindowRows(plan, left, right, nil)
		if err != nil {
			panic(err)
		}
		return comparison
	})
	result := make([][]string, input.rows)
	for row := range result {
		result[row] = make([]string, len(plan.functions))
	}
	for partitionStart := 0; partitionStart < len(order); {
		partitionEnd := partitionStart + 1
		for partitionEnd < len(order) {
			equal, err := input.windowPartitionEqual(
				plan.partition, order[partitionStart], order[partitionEnd], nil,
			)
			if err != nil {
				t.Fatal(err)
			}
			if !equal {
				break
			}
			partitionEnd++
		}
		groups := referenceWindowGroups(t, input, plan.order, order, partitionStart, partitionEnd)
		for position := partitionStart; position < partitionEnd; position++ {
			row := order[position]
			local := position - partitionStart
			rows := partitionEnd - partitionStart
			for column, function := range plan.functions {
				switch function.kind {
				case windowRowNumber:
					result[row][column] = fmt.Sprintf("%d", local+1)
				case windowRank, windowDenseRank, windowPercentRank:
					rank, dense := 1, 1
					for at := 1; at <= local; at++ {
						peer, err := input.windowPeers(
							plan.order, order[partitionStart+at-1], order[partitionStart+at], nil,
						)
						if err != nil {
							t.Fatal(err)
						}
						if !peer {
							rank = at + 1
							dense++
						}
					}
					if function.kind == windowDenseRank {
						rank = dense
					}
					if function.kind == windowPercentRank {
						result[row][column] = referenceWindowRatio(rank-1, max(rows-1, 1))
					} else {
						result[row][column] = fmt.Sprintf("%d", rank)
					}
				case windowCumeDist:
					end := local + 1
					for end < rows {
						peer, err := input.windowPeers(
							plan.order, order[position], order[partitionStart+end], nil,
						)
						if err != nil {
							t.Fatal(err)
						}
						if !peer {
							break
						}
						end++
					}
					result[row][column] = referenceWindowRatio(end, rows)
				case windowNTile:
					result[row][column] = fmt.Sprintf(
						"%d", referenceWindowTile(local, rows, function.buckets),
					)
				case windowLag, windowLead:
					target, ok := input.referenceWindowOffsetPosition(order, partitionStart, function, local, rows)
					if !ok {
						if function.hasDefault {
							result[row][column] = windowScalarString(function.defaultVal)
						} else {
							result[row][column] = `null`
						}
					} else {
						result[row][column] = windowScalarString(
							input.scalarAt(function.column, order[partitionStart+target]),
						)
					}
				case windowCount, windowSum, windowMin, windowMax:
					group := referenceWindowGroupAt(groups, local)
					lo, hi := input.referenceWindowFrame(plan.order, order, partitionStart,
						function.frame, local, rows, groups, group,
					)
					count, sum := 0, int64(0)
					var extreme scalar
					var distinct []scalar
					for at := lo; at < hi; at++ {
						if referenceWindowExcluded(function.frame, local, at, groups, group) {
							continue
						}
						row := order[partitionStart+at]
						if function.hasFilter {
							filter := input.scalarAt(function.filterColumn, row)
							if filter.kind != kindBool || !filter.bval {
								continue
							}
						}
						if function.kind == windowCount && function.column < 0 {
							count++
							continue
						}
						value := input.scalarAt(function.column, row)
						if value.kind == kindNull {
							continue
						}
						if function.distinct {
							duplicate := false
							for _, seen := range distinct {
								if compareScalar(seen, value) == 0 {
									duplicate = true
									break
								}
							}
							if duplicate {
								continue
							}
							distinct = append(distinct, value)
						}
						if function.kind == windowCount {
							count++
							continue
						}
						if value.kind != kindNumber || !value.isInt {
							continue
						}
						if count == 0 {
							extreme = value
						} else if function.kind == windowMin && compareScalar(value, extreme) < 0 ||
							function.kind == windowMax && compareScalar(value, extreme) > 0 {
							extreme = value
						}
						count++
						sum += value.ival
					}
					switch function.kind {
					case windowCount:
						result[row][column] = fmt.Sprintf("%d", count)
					case windowSum:
						if count == 0 {
							result[row][column] = `null`
						} else {
							result[row][column] = fmt.Sprintf("%d", sum)
						}
					default:
						if count == 0 {
							result[row][column] = `null`
						} else {
							result[row][column] = windowScalarString(extreme)
						}
					}
				case windowFirstValue, windowLastValue, windowNthValue:
					group := referenceWindowGroupAt(groups, local)
					lo, hi := input.referenceWindowFrame(plan.order, order, partitionStart,
						function.frame, local, rows, groups, group,
					)
					target, seen := -1, 0
					step, at, stop := 1, lo, hi
					fromLast := function.kind == windowLastValue ||
						(function.kind == windowNthValue && function.fromLast)
					if fromLast {
						step, at, stop = -1, hi-1, lo-1
					}
					for at != stop {
						if referenceWindowExcluded(function.frame, local, at, groups, group) {
							at += step
							continue
						}
						value := input.scalarAt(function.column, order[partitionStart+at])
						if function.nullTreatment == windowIgnoreNulls && value.kind == kindNull {
							at += step
							continue
						}
						seen++
						switch function.kind {
						case windowFirstValue, windowLastValue:
							target = at
							at = stop
						case windowNthValue:
							if seen == function.nth {
								target = at
								at = stop
							}
						}
						if at != stop {
							at += step
						}
					}
					if target < 0 {
						result[row][column] = `null`
					} else {
						result[row][column] = windowScalarString(
							input.scalarAt(function.column, order[partitionStart+target]),
						)
					}
				}
			}
		}
		partitionStart = partitionEnd
	}
	return result
}

func (input *relationSpool) referenceWindowOffsetPosition(
	order []int,
	partitionStart int,
	function windowFunctionSpec,
	position, rows int,
) (int, bool) {
	lead := function.kind == windowLead
	if function.nullTreatment == windowRespectNulls || function.offset == 0 {
		return windowOffsetPosition(position, rows, function.offset, lead)
	}
	step := -1
	if lead {
		step = 1
	}
	remaining := function.offset
	for at := position + step; at >= 0 && at < rows; at += step {
		value := input.scalarAt(function.column, order[partitionStart+at])
		if value.kind == kindNull {
			continue
		}
		remaining--
		if remaining == 0 {
			return at, true
		}
	}
	return 0, false
}

func windowScalarString(value scalar) string {
	if value.kind == kindNull && value.raw == nil {
		return setTestMissing
	}
	return string(value.raw)
}

func referenceWindowGroups(
	t testing.TB,
	input *relationSpool,
	keys []windowOrderKey,
	order []int,
	start, end int,
) []int {
	t.Helper()
	groups := []int{0}
	for position := start + 1; position < end; position++ {
		peer, err := input.windowPeers(keys, order[position-1], order[position], nil)
		if err != nil {
			t.Fatal(err)
		}
		if !peer {
			groups = append(groups, position-start)
		}
	}
	return append(groups, end-start)
}

func (input *relationSpool) compareWindowRows(plan *windowPlan, left, right int, cancel *CancelFlag) (int, error) {
	if err := cancel.err(); err != nil {
		return 0, err
	}
	for _, col := range plan.partition {
		if c := compareScalar(input.scalarAt(col, left), input.scalarAt(col, right)); c != 0 {
			return c, nil
		}
	}
	for _, key := range plan.order {
		c := input.compareWindowOrderCells(input.columns[key.column].cells[left], input.columns[key.column].cells[right], key)
		if c != 0 {
			return c, nil
		}
	}
	return 0, nil
}

func (input *relationSpool) windowPartitionEqual(partition []int, left, right int, cancel *CancelFlag) (bool, error) {
	if err := cancel.err(); err != nil {
		return false, err
	}
	for _, col := range partition {
		if compareScalar(input.scalarAt(col, left), input.scalarAt(col, right)) != 0 {
			return false, nil
		}
	}
	return true, nil
}

func (input *relationSpool) windowPeers(keys []windowOrderKey, left, right int, cancel *CancelFlag) (bool, error) {
	if err := cancel.err(); err != nil {
		return false, err
	}
	for _, key := range keys {
		if input.compareWindowOrderCells(input.columns[key.column].cells[left], input.columns[key.column].cells[right], key) != 0 {
			return false, nil
		}
	}
	return true, nil
}

func windowOffsetPosition(position, rows, offset int, lead bool) (int, bool) {
	if offset < 0 {
		return 0, false
	}
	target := position - offset
	if lead {
		target = position + offset
	}
	if target < 0 || target >= rows {
		return 0, false
	}
	return target, true
}

func referenceWindowGroupAt(groups []int, position int) int {
	group := 0
	for group+1 < len(groups)-1 && position >= groups[group+1] {
		group++
	}
	return group
}

func referenceWindowTile(position, rows, buckets int) int {
	base, extra := rows/buckets, rows%buckets
	if base == 0 {
		return position + 1
	}
	largeRows := (base + 1) * extra
	if position < largeRows {
		return position/(base+1) + 1
	}
	return extra + (position-largeRows)/base + 1
}

func (input *relationSpool) referenceWindowFrame(
	keys []windowOrderKey,
	order []int,
	partitionStart int,
	frame windowRowsFrame,
	position, rows int,
	groups []int,
	group int,
) (int, int) {
	if frame.unit == windowFrameRange {
		start := input.referenceWindowRangeBound(keys, order, partitionStart, frame.start,
			true, position, rows, groups, group,
		)
		end := input.referenceWindowRangeBound(keys, order, partitionStart, frame.end,
			false, position, rows, groups, group,
		)
		if end < start {
			end = start
		}
		return start, end
	}
	if frame.unit == windowFrameGroups {
		start := 0
		switch frame.start.kind {
		case windowPreceding:
			if frame.start.offset <= group {
				start = groups[group-frame.start.offset]
			}
		case windowCurrentRow:
			start = groups[group]
		case windowFollowing:
			if frame.start.offset >= len(groups)-1-group {
				start = rows
			} else {
				start = groups[group+frame.start.offset]
			}
		}
		end := 0
		switch frame.end.kind {
		case windowPreceding:
			if frame.end.offset <= group {
				end = groups[group-frame.end.offset+1]
			}
		case windowCurrentRow:
			end = groups[group+1]
		case windowFollowing:
			if frame.end.offset >= len(groups)-2-group {
				end = rows
			} else {
				end = groups[group+frame.end.offset+1]
			}
		case windowUnboundedFollowing:
			end = rows
		}
		if end < start {
			end = start
		}
		return start, end
	}

	start := 0
	switch frame.start.kind {
	case windowPreceding:
		if frame.start.offset <= position {
			start = position - frame.start.offset
		}
	case windowCurrentRow:
		start = position
	case windowFollowing:
		if frame.start.offset >= rows-position {
			start = rows
		} else {
			start = position + frame.start.offset
		}
	}
	end := 0
	switch frame.end.kind {
	case windowPreceding:
		if frame.end.offset <= position {
			end = position - frame.end.offset + 1
		}
	case windowCurrentRow:
		end = position + 1
	case windowFollowing:
		if frame.end.offset >= rows-1-position {
			end = rows
		} else {
			end = position + frame.end.offset + 1
		}
	case windowUnboundedFollowing:
		end = rows
	}
	if end < start {
		end = start
	}
	return start, end
}

func (input *relationSpool) referenceWindowRangeBound(
	keys []windowOrderKey,
	order []int,
	partitionStart int,
	bound windowFrameBound,
	start bool,
	position, rows int,
	groups []int,
	group int,
) int {
	switch bound.kind {
	case windowUnboundedPreceding:
		return 0
	case windowCurrentRow:
		if start {
			return groups[group]
		}
		return groups[group+1]
	case windowUnboundedFollowing:
		return rows
	}
	key := keys[0]
	current := input.scalarAt(key.column, order[partitionStart+position])
	if current.kind == kindNull {
		if start {
			return groups[group]
		}
		return groups[group+1]
	}
	target := new(big.Rat).Set(ratOf(string(current.num)))
	offset := ratOf(string(bound.rangeOffset.num))
	subtract := bound.kind == windowPreceding
	if key.descending {
		subtract = !subtract
	}
	if subtract {
		target.Sub(target, offset)
	} else {
		target.Add(target, offset)
	}
	for at := 0; at < rows; at++ {
		candidate := input.scalarAt(key.column, order[partitionStart+at])
		comparison := referenceWindowRangeCompare(candidate, target, key)
		if comparison > 0 || start && comparison == 0 {
			return at
		}
	}
	return rows
}

func referenceWindowRangeCompare(value scalar, target *big.Rat, key windowOrderKey) int {
	if value.kind == kindNull {
		if key.nulls == windowNullsFirst {
			return -1
		}
		return 1
	}
	comparison := ratOf(string(value.num)).Cmp(target)
	if key.descending {
		comparison = -comparison
	}
	return comparison
}

func referenceWindowExcluded(
	frame windowRowsFrame,
	position, candidate int,
	groups []int,
	group int,
) bool {
	switch frame.exclusion {
	case windowExcludeCurrentRow:
		return candidate == position
	case windowExcludeGroup:
		return candidate >= groups[group] && candidate < groups[group+1]
	case windowExcludeTies:
		return candidate != position && candidate >= groups[group] && candidate < groups[group+1]
	default:
		return false
	}
}

func referenceWindowRatio(numerator, denominator int) string {
	if numerator == 0 {
		return "0"
	}
	if numerator == denominator {
		return "1"
	}
	remainder := numerator
	leading := 0
	digits := make([]byte, 0, averageDigits+1)
	for len(digits) < averageDigits+1 && remainder != 0 {
		remainder *= 10
		digit := remainder / denominator
		remainder %= denominator
		if len(digits) == 0 && digit == 0 {
			leading++
			continue
		}
		digits = append(digits, byte(digit)+'0')
	}
	if len(digits) > averageDigits {
		guard := digits[averageDigits]
		digits = digits[:averageDigits]
		if guard > '5' || guard == '5' &&
			(remainder != 0 || (digits[len(digits)-1]-'0')&1 != 0) {
			for at := len(digits) - 1; at >= 0; at-- {
				if digits[at] != '9' {
					digits[at]++
					break
				}
				digits[at] = '0'
			}
		}
	}
	for len(digits) > 1 && digits[len(digits)-1] == '0' {
		digits = digits[:len(digits)-1]
	}
	return "0." + strings.Repeat("0", leading) + string(digits)
}
