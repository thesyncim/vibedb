package query

import (
	"math"
	"math/bits"
	"strconv"
)

// windowDistinctEntry is 100% pointer-free (noscan, 32 B — down from 104 B
// with 3 Go pointers). row indexes the immutable input relationSpool so
// equality checks and display-scale subtraction never copy scalar headers.
type windowDistinctEntry struct {
	hash  uint64
	row   int
	count int
	slot  uint32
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
