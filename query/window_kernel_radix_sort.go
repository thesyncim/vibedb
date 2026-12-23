package query

import "math"

// windowPlanEligibleForRadix reports whether plan has a supported single
// partition and/or single order key shape for the LSD radix sort fast path.
func windowPlanEligibleForRadix(plan *windowPlan) bool {
	if len(plan.partition) > 1 || len(plan.order) > 1 {
		return false
	}
	return len(plan.partition) == 1 || len(plan.order) == 1
}

// tryRadixSortRows sorts e.order stably by (plan.partition, plan.order) using
// skip-zero-entropy LSD radix byte passes over order-preserving uint64 keys.
// Supports inline int64 and compact decimal columns (including mixed scales
// that fit in int64 without overflow) and exact NULLS FIRST / NULLS LAST
// ordering. Falls back cleanly (returns handled=false) for any other column
// type, external scalar, or overflow.
//
// Zero heap allocations warm; zero goroutines; pure safe Go.
func (e *windowExecutor) tryRadixSortRows(
	input *relationSpool,
	plan *windowPlan,
	cancel *CancelFlag,
) (bool, error) {
	if !windowPlanEligibleForRadix(plan) {
		return false, nil
	}
	rows := len(e.order)
	hasPart := len(plan.partition) == 1
	hasOrd := len(plan.order) == 1

	var (
		partKeys   []uint64
		partNull   []byte
		partHasN   bool
		partOrDiff uint64
		ordKeys    []uint64
		ordNull    []byte
		ordHasN    bool
		ordOrDiff  uint64
		ordNullsF  bool
	)

	if hasPart {
		if len(e.radixPartKeys) < rows || len(e.radixPartNull) < rows {
			return false, nil
		}
		partKeys = e.radixPartKeys[:rows]
		partNull = e.radixPartNull[:rows]
		ok, hasN, orDiff, err := extractRadixColumnKeys(
			input.columns[plan.partition[0]].cells, rows, false, partKeys, partNull, cancel,
		)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
		partHasN = hasN
		partOrDiff = orDiff
	}

	if hasOrd {
		if len(e.radixOrdKeys) < rows || len(e.radixOrdNull) < rows {
			return false, nil
		}
		key := plan.order[0]
		ordNullsF = key.nulls == windowNullsFirst
		ordKeys = e.radixOrdKeys[:rows]
		ordNull = e.radixOrdNull[:rows]
		ok, hasN, orDiff, err := extractRadixColumnKeys(
			input.columns[key.column].cells, rows, key.descending, ordKeys, ordNull, cancel,
		)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
		ordHasN = hasN
		ordOrDiff = orDiff
	}

	// Fast O(N) ordered check over extracted integer keys.
	if radixAlreadyOrdered(rows, hasPart, partKeys, partNull, partHasN, hasOrd, ordKeys, ordNull, ordHasN, ordNullsF) {
		return true, cancellationError(cancel)
	}

	src, dst := e.order, e.sortScratch
	inOrder := true

	// Stable LSD sort: secondary key (order) first, then primary key (partition).
	if hasOrd {
		src, dst, inOrder = radixPassUint64(src, dst, inOrder, ordKeys, ordOrDiff)
		if ordHasN {
			src, dst, inOrder = radixPassNull(src, dst, inOrder, ordNull, ordNullsF)
		}
	}
	if hasPart {
		src, dst, inOrder = radixPassUint64(src, dst, inOrder, partKeys, partOrDiff)
		if partHasN {
			// compareSpoolCells orders kindNull strictly before kindNumber (NULLS FIRST).
			src, dst, inOrder = radixPassNull(src, dst, inOrder, partNull, true)
		}
	}

	if !inOrder {
		copy(e.order, src)
	}
	return true, cancellationError(cancel)
}

func extractRadixColumnKeys(
	cells []spoolCell,
	rows int,
	desc bool,
	keys []uint64,
	nulls []byte,
	cancel *CancelFlag,
) (ok bool, hasNull bool, orDiff uint64, err error) {
	var (
		hasNonNull bool
		minScale   int = 16
		maxScale   int = -1
	)
	for row := range rows {
		if err := cancellationCheckpoint(cancel, row); err != nil {
			return false, false, 0, err
		}
		vc := cells[row]
		if vc.flags&spoolFlagExternal != 0 {
			return false, false, 0, nil
		}
		vk := vc.kind()
		if vk == kindNull {
			hasNull = true
			continue
		}
		if vk != kindNumber {
			return false, false, 0, nil
		}
		var s int
		if vc.flags&spoolFlagIsInt != 0 {
			s = 0
		} else if vc.flags&spoolFlagCompactDec != 0 {
			s = int(vc.ival & 0x0f)
		} else {
			return false, false, 0, nil
		}
		hasNonNull = true
		if s < minScale {
			minScale = s
		}
		if s > maxScale {
			maxScale = s
		}
	}
	if !hasNonNull {
		clear(keys)
		if hasNull {
			for row := range rows {
				nulls[row] = 1
			}
		}
		return true, hasNull, 0, nil
	}

	if hasNull {
		clear(nulls)
	}
	uniformScale := minScale == maxScale
	var first uint64
	haveFirst := false

	for row := range rows {
		vc := cells[row]
		if vc.kind() == kindNull {
			keys[row] = 0
			nulls[row] = 1
			continue
		}
		var m int64
		if uniformScale {
			if maxScale == 0 {
				m = vc.ival
			} else {
				m = vc.ival >> 4
			}
		} else {
			var s int
			if vc.flags&spoolFlagIsInt != 0 {
				m, s = vc.ival, 0
			} else {
				m, s = vc.ival>>4, int(vc.ival&0x0f)
			}
			if diff := maxScale - s; diff > 0 {
				p := compactDecPow10[diff]
				limit := math.MaxInt64 / p
				if m > limit || m < -limit {
					return false, false, 0, nil
				}
				m *= p
			}
		}
		k := uint64(m) ^ (uint64(1) << 63)
		if desc {
			k = ^k
		}
		keys[row] = k
		if !haveFirst {
			first = k
			haveFirst = true
		} else {
			orDiff |= k ^ first
		}
	}
	return true, hasNull, orDiff, nil
}

func radixAlreadyOrdered(
	rows int,
	hasPart bool, partKeys []uint64, partNull []byte, partHasN bool,
	hasOrd bool, ordKeys []uint64, ordNull []byte, ordHasN, ordNullsF bool,
) bool {
	for row := 1; row < rows; row++ {
		if hasPart {
			if partHasN && partNull[row-1] != partNull[row] {
				if partNull[row-1] == 0 {
					return false // non-null before null violates partition order
				}
				continue
			}
			if !partHasN || partNull[row] == 0 {
				if partKeys[row-1] < partKeys[row] {
					continue
				}
				if partKeys[row-1] > partKeys[row] {
					return false
				}
			}
		}
		if hasOrd {
			if ordHasN && ordNull[row-1] != ordNull[row] {
				if (ordNull[row-1] == 1) != ordNullsF {
					return false
				}
				continue
			}
			if (!ordHasN || ordNull[row] == 0) && ordKeys[row-1] > ordKeys[row] {
				return false
			}
		}
	}
	return true
}

func radixPassUint64(src, dst []int, inOrder bool, keys []uint64, orDiff uint64) ([]int, []int, bool) {
	if orDiff == 0 {
		return src, dst, inOrder
	}
	n := len(src)
	for shift := uint(0); shift < 64; shift += 8 {
		if (orDiff>>shift)&0xff == 0 {
			continue
		}
		var counts [256]int
		for i := range n {
			b := byte(keys[src[i]] >> shift)
			counts[b]++
		}
		total := 0
		for b := range 256 {
			c := counts[b]
			counts[b] = total
			total += c
		}
		for i := range n {
			row := src[i]
			b := byte(keys[row] >> shift)
			pos := counts[b]
			counts[b] = pos + 1
			dst[pos] = row
		}
		src, dst = dst, src
		inOrder = !inOrder
	}
	return src, dst, inOrder
}

func radixPassNull(src, dst []int, inOrder bool, nulls []byte, nullsFirst bool) ([]int, []int, bool) {
	n := len(src)
	nullCount := 0
	for i := range n {
		if nulls[src[i]] != 0 {
			nullCount++
		}
	}
	if nullCount == 0 || nullCount == n {
		return src, dst, inOrder
	}
	var nullPos, valPos int
	if nullsFirst {
		nullPos = 0
		valPos = nullCount
	} else {
		valPos = 0
		nullPos = n - nullCount
	}
	for i := range n {
		row := src[i]
		if nulls[row] != 0 {
			dst[nullPos] = row
			nullPos++
		} else {
			dst[valPos] = row
			valPos++
		}
	}
	return dst, src, !inOrder
}
