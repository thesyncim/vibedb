package query

import (
	"math"
	"math/big"
	"strconv"

	"github.com/thesyncim/vibedb/internal/filterterm"
)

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
		if err := cancel.checkpoint(position); err != nil {
			return err
		}
		if input.kindAt(column, e.order[start+position]) != kindNull {
			e.nonNull = append(e.nonNull, position)
		}
	}
	return cancel.err()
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
	return selection, cancel.err()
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
	return lo, hi, cancel.err()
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
		if err := cancel.checkpoint(lo); err != nil {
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
	return lo, cancel.err()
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
			return e.aggregateBudget.budgetError(math.MaxInt64)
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
		return cancel.err()
	}
	if predicted > int64(math.MaxInt) {
		return errWindowSize
	}
	s.digits = int(predicted)
	return cancel.err()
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
			return 0, e.aggregateBudget.budgetError(math.MaxInt64)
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
	return result, cancel.err()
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
		return 1, cancel.err()
	}
	digits := len(value.IntDigits) + len(value.FracDigits)
	for at := 0; at < digits; at++ {
		if err := cancel.checkpoint(at); err != nil {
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
			if err := cancel.checkpoint(at); err != nil {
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
	return digits, cancel.err()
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
		if err := cancel.checkpoint(int(at)); err != nil {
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
	return cancel.err()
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
		if err := cancel.checkpoint(position - start); err != nil {
			return err
		}
		peer, err := input.windowPeers(
			order, e.order[position-1], e.order[position], cancel,
		)
		if err != nil {
			return err
		}
		if !peer {
			e.groups = append(e.groups, position-start)
		}
	}
	e.groups = append(e.groups, end-start)
	return cancel.err()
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
