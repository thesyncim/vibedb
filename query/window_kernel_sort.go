package query

// sortRows orders e.order stably by plan.partition then plan.order.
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
	inOrder := true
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
		inOrder = !inOrder
		if width > rows/2 {
			width = rows
		} else {
			width *= 2
		}
	}
	if len(src) != 0 && !inOrder {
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
