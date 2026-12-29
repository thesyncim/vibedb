package query

func (e *windowExecutor) initOrder(cancel *CancelFlag) error {
	for row := range e.order {
		if err := cancel.checkpoint(row); err != nil {
			return err
		}
		e.order[row] = row
	}
	return nil
}

// initAndCheckOrdered populates e.order with the identity permutation and
// reports whether the input is already sorted by (plan.partition, plan.order).
func (e *windowExecutor) initAndCheckOrdered(
	input *relationSpool,
	plan *windowPlan,
	cancel *CancelFlag,
) (bool, error) {
	if err := e.initOrder(cancel); err != nil {
		return false, err
	}
	return e.isOrdered(input, plan, cancel)
}

func (e *windowExecutor) isOrdered(
	input *relationSpool,
	plan *windowPlan,
	cancel *CancelFlag,
) (bool, error) {
	rows := len(e.order)
	if rows < 2 || len(plan.partition) == 0 && len(plan.order) == 0 {
		return true, cancel.err()
	}
	for row := 1; row < rows; row++ {
		comparison, err := input.compareWindowRows(plan, row-1, row, cancel)
		if err != nil {
			return false, err
		}
		if comparison > 0 {
			return false, nil
		}
	}
	return true, cancel.err()
}

// sortRows orders e.order stably by plan.partition then plan.order.
func (e *windowExecutor) sortRows(
	input *relationSpool,
	plan *windowPlan,
	cancel *CancelFlag,
) error {
	if err := e.initOrder(cancel); err != nil {
		return err
	}
	if len(e.order) < 2 || len(plan.partition) == 0 && len(plan.order) == 0 {
		return cancel.err()
	}
	if handled, err := e.tryRadixSortRows(input, plan, cancel); handled || err != nil {
		return err
	}
	ordered, err := e.isOrdered(input, plan, cancel)
	if err != nil || ordered {
		return err
	}
	return input.mergeSortWindowRange(plan, e.order, e.sortScratch, cancel)
}

func (input *relationSpool) compareWindowRows(
	plan *windowPlan,

	left, right int,
	cancel *CancelFlag,
) (int, error) {
	for at, column := range plan.partition {
		if err := cancel.checkpoint(at); err != nil {
			return 0, err
		}
		col := input.columns[column].cells
		owner := input.colOwner(column)
		if comparison := owner.compareCells(
			col[left], owner, col[right],
		); comparison != 0 {
			return comparison, nil
		}
	}
	for at, key := range plan.order {
		if err := cancel.checkpoint(at); err != nil {
			return 0, err
		}
		col := input.columns[key.column].cells
		owner := input.colOwner(key.column)
		if comparison := owner.compareWindowOrderCells(
			col[left], col[right], key,
		); comparison != 0 {
			return comparison, nil
		}
	}
	return 0, cancel.err()
}

func compareWindowNulls(leftNull, rightNull bool, nulls windowNullOrder) (int, bool) {
	if !leftNull && !rightNull {
		return 0, false
	}
	if leftNull == rightNull {
		return 0, true
	}
	if leftNull == (nulls == windowNullsFirst) {
		return -1, true
	}
	return 1, true
}

func (owner *relationSpool) compareWindowOrderCells(left, right spoolCell, key windowOrderKey) int {
	if (left.flags|right.flags)&spoolFlagExternal != 0 {
		return compareWindowOrderValues(owner.scalarOf(left), owner.scalarOf(right), key)
	}
	if cmp, done := compareWindowNulls(left.kind() == kindNull, right.kind() == kindNull, key.nulls); done {
		return cmp
	}
	comparison := owner.compareCells(left, owner, right)
	if key.descending {
		return -comparison
	}
	return comparison
}

func compareWindowOrderValues(left, right scalar, key windowOrderKey) int {
	if cmp, done := compareWindowNulls(left.kind == kindNull, right.kind == kindNull, key.nulls); done {
		return cmp
	}
	comparison := compareScalar(left, right)
	if key.descending {
		return -comparison
	}
	return comparison
}

func (input *relationSpool) windowPartitionEqual(
	columns []int,

	left, right int,
	cancel *CancelFlag,
) (bool, error) {
	for at, column := range columns {
		if err := cancel.checkpoint(at); err != nil {
			return false, err
		}
		col := input.columns[column].cells
		owner := input.colOwner(column)
		if owner.compareCells(col[left], owner, col[right]) != 0 {
			return false, nil
		}
	}
	return true, cancel.err()
}

func (input *relationSpool) windowPeers(
	keys []windowOrderKey,

	left, right int,
	cancel *CancelFlag,
) (bool, error) {
	for at, key := range keys {
		if err := cancel.checkpoint(at); err != nil {
			return false, err
		}
		col := input.columns[key.column].cells
		owner := input.colOwner(key.column)
		if owner.compareWindowOrderCells(col[left], col[right], key) != 0 {
			return false, nil
		}
	}
	return true, cancel.err()
}
