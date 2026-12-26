package query

import (
	"math"
	"strconv"
)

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
