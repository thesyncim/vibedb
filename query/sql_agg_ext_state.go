package query

import sqlast "github.com/thesyncim/vibedb-ext/sql"

// planGroupState runs after ORDER BY and HAVING have added their hidden
// columns. Each group accumulates directly in its eventual output row.
// Only SUM and AVG need separate, exact numeric state. Keep output indexes
// intact for DISTINCT, HAVING and ordering.
func (ext *statementExtAgg) planGroupState() {
	for i := range ext.specs {
		sp := &ext.specs[i]
		switch sp.agg {
		case sqlast.AggSum, sqlast.AggAvg:
			sp.slot = ext.numStride
			ext.numStride++
		case sqlast.AggMin, sqlast.AggMax:
			ext.extrema = append(ext.extrema, i)
		case sqlast.AggNone:
			// Projecting a key twice must only detach its payload once.
			sp.slot = i
			for j := 0; j < i; j++ {
				if prev := &ext.specs[j]; prev.isGroupKey && prev.groupKeyIdx == sp.groupKeyIdx {
					sp.slot = j
					break
				}
			}
		}
	}
	ext.groupBytes = saturatedBytes(
		saturatedProduct(int64(len(ext.specs)), resultCellBytes),
		saturatedProduct(int64(ext.numStride), int64(noscanAggSlotBytes)),
	)
}

// A reset clears all previously used rows, including on an aborted run.
// Allocate in whole groups so a power-of-two group count has no padding.
// Stop at the retention limit before crossing it on a later insertion.
func appendGroupSlots[T any](s []T, stride int, elemBytes int64) []T {
	n := len(s) + stride
	if n <= cap(s) {
		return s[:n]
	}
	size := max(n, 2*cap(s))
	if limit := int(maxRetainedOperatorSlabBytes / elemBytes); n <= limit && size > limit {
		size = limit
	}
	dst := make([]T, n, size)
	copy(dst, s)
	return dst
}

func (ext *statementExtAgg) appendGroup(cursor Cursor, budget *intermediateBudget, charged *int64) error {
	if err := budget.reserveExt(charged, "extended aggregate state", ext.groupBytes); err != nil {
		return err
	}
	base := len(ext.finalCells)
	ext.finalCells = appendGroupSlots(ext.finalCells, len(ext.specs), resultCellBytes)
	ext.numbers = appendGroupSlots(ext.numbers, ext.numStride, int64(noscanAggSlotBytes))
	row := ext.finalCells[base:]
	for i := range row {
		sp := &ext.specs[i]
		if !sp.isGroupKey {
			continue
		}
		if sp.groupKeyIdx < 0 || !ext.grouped {
			row[i] = NullCell()
			continue
		}
		if sp.slot != i {
			row[i] = row[sp.slot]
			continue
		}
		cell := cursor.Cell(ext.groupCols[sp.groupKeyIdx])
		if err := budget.reserveExt(charged, "extended aggregate group keys", ownCellPayloadBytes(cell)); err != nil {
			return err
		}
		row[i], ext.valArena = ownResultCellInto(ext.valArena, cell)
	}
	return nil
}

// Input cells remain valid until releaseInput. Detach just the winners,
// leaving no input borrow in a result or in the statement's idle scratch.
func (ext *statementExtAgg) detachExtrema(budget *intermediateBudget, charged *int64, cancel *CancelFlag) error {
	if len(ext.extrema) == 0 {
		return nil
	}
	for g, base := 0, 0; base < len(ext.finalCells); g, base = g+1, base+len(ext.specs) {
		if err := cancel.checkpoint(g); err != nil {
			return err
		}
		for _, col := range ext.extrema {
			dst := &ext.finalCells[base+col]
			if dst.kind == TypeAny {
				*dst = NullCell()
				continue
			}
			if err := budget.reserveExt(charged, "extended aggregate extrema", ownCellPayloadBytes(*dst)); err != nil {
				return err
			}
			*dst, ext.valArena = ownResultCellInto(ext.valArena, *dst)
		}
	}
	return nil
}

// An aggregate collection uses the output cell's word for two one-based
// node IDs until finalization. A zero word is the empty list.
func linkAggNode(dst *Cell, node uint32) (prev uint32) {
	prev = uint32(dst.word >> 32)
	head := uint32(dst.word)
	if prev == 0 {
		head = node
	}
	dst.word = uint64(node)<<32 | uint64(head)
	return prev
}

// addInteger updates an exact, scale-zero SUM or AVG without unpacking an
// aggAcc. Leave the slot unchanged for promotion or a non-integer spelling
// so the full decimal path can preserve the input's display scale.
func (sl *noscanAggSlot) addInteger(cell *Cell, budget *aggregateBudget) (bool, error) {
	if cell.kind != TypeNumber || cell.flag&cellInteger == 0 || sl.smallScale != 0 ||
		sl.flags()&aggFlagOverflow != 0 {
		return false, nil
	}
	v := int64(cell.word)
	if !isCanonicalInlineInt64(scalar{isInt: true, ival: v, num: cell.raw}) {
		return false, nil
	}
	sum, ok := checkedAddInt64(sl.smallCoeff, v)
	if !ok {
		return false, nil
	}
	if err := sl.lease.reserveSum(budget, len(cell.raw)); err != nil {
		return true, err
	}
	sl.smallCoeff = sum
	sl.numN++
	sl.flagsAndOverflow |= uint32(aggFlagInlineSum) << noscanFlagsShift
	return true, nil
}
