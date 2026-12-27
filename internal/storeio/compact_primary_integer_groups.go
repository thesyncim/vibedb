package storeio

import "unsafe"

// IntegerGroupShapeWorkspace is caller-owned per-shape scratch for one
// compact grouped scan. Its fields intentionally remain private; the type is
// exported only so durable Snapshot can retain and reuse the bounded table.
type IntegerGroupShapeWorkspace struct {
	rows  int
	group compactStreamView
	sum   compactStreamView
}

// IntegerGroupScratchBytes reports the retained caller-owned bytes needed for
// shape-local ordinals and compact stream views. It intentionally excludes the
// page-backed byte slices those views point into: the durable cursor owns those
// frames, and clears every view before returning to avoid retaining them.
func IntegerGroupScratchBytes(shapeCount int) int64 {
	if shapeCount <= 0 {
		return 0
	}
	per := uint64(unsafe.Sizeof(int(0)) + unsafe.Sizeof(IntegerGroupShapeWorkspace{}))
	if uint64(shapeCount) > uint64(^uint64(0)>>1)/per {
		return int64(^uint64(0) >> 1)
	}
	return int64(uint64(shapeCount) * per)
}

// VisitResolvedIntegerGroups visits one compact stripe in physical row order,
// yielding the resolved integer group key and, when sum is non-nil, the
// resolved integer SUM value. shapeSeen is caller-owned reusable storage; it
// carries one ordinal per shape so a multi-shape stripe never reconstructs a
// row or performs a random rank search for every value.
//
// The operation is strict and atomic at stripe granularity. Any overflow row,
// absent/container target, non-integer compact spelling, malformed stream, or
// wrapping FOR stream returns supported=false after discarding local progress.
// The caller may then run the authoritative generic executor over the complete
// snapshot.
// IntegerGroupBatch holds caller-owned 32-row decode buffers for
// VisitResolvedIntegerGroupsBatch so slice arguments passed to the batch
// callback never force per-leaf heap allocations.
type IntegerGroupBatch struct {
	Groups [32]int64
	Sums   [32]int64
}

// SupportsIntegerGroups reports whether this compact stripe's templates and
// streams pass strict integer-group admission without requiring caller-owned
// shape workspace buffers. keyScratch is caller-owned scratch for escaped
// template key decoding (pass a >=1024-byte slice to avoid heap allocation).
func (v *CompactPrimaryStripeView) SupportsIntegerGroups(
	groupResolver, sumResolver *UnifiedHoleResolver,
	keyScratch []byte,
) bool {
	if v == nil || groupResolver == nil || len(v.overflow) != 0 || v.shapeCount < 0 {
		return false
	}
	if v.shapeCount == 0 {
		return v.rows == 0
	}
	if v.shapeCount == 1 {
		entry, ok := v.shapeEntry(0)
		if !ok || entry.rows != v.rows {
			return false
		}
		groupHole := resolveCompactProjectionTemplate(groupResolver, entry.template, keyScratch)
		if groupHole < 0 || groupHole >= entry.template.holes {
			return false
		}
		groupStream, ok := compactIntegerStreamRawAt(entry, groupHole, v.rows)
		if !ok {
			return false
		}
		var groupDec integerStreamFastDecoder
		if !prepareIntegerStreamFast(groupStream, &groupDec) {
			return false
		}
		if sumResolver != nil {
			sumHole := resolveCompactProjectionTemplate(sumResolver, entry.template, keyScratch)
			if sumHole < 0 || sumHole >= entry.template.holes {
				return false
			}
			if sumHole != groupHole {
				sumStream, ok := compactIntegerStreamRawAt(entry, sumHole, v.rows)
				if !ok {
					return false
				}
				var sumDec integerStreamFastDecoder
				if !prepareIntegerStreamFast(sumStream, &sumDec) {
					return false
				}
			}
		}
		return true
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, ok := v.shapeEntry(shape)
		if !ok || entry.rows < 0 {
			return false
		}
		groupHole := resolveCompactProjectionTemplate(groupResolver, entry.template, keyScratch)
		if groupHole < 0 || groupHole >= entry.template.holes {
			return false
		}
		if _, ok := compactIntegerStreamAt(entry, groupHole, v.rows); !ok {
			return false
		}
		if sumResolver != nil {
			sumHole := resolveCompactProjectionTemplate(sumResolver, entry.template, keyScratch)
			if sumHole < 0 || sumHole >= entry.template.holes {
				return false
			}
			if sumHole != groupHole {
				if _, ok := compactIntegerStreamAt(entry, sumHole, v.rows); !ok {
					return false
				}
			}
		}
	}
	return true
}

func (v *CompactPrimaryStripeView) VisitResolvedIntegerGroups(
	groupResolver, sumResolver *UnifiedHoleResolver,
	shapeSeen []int, shapeWork []IntegerGroupShapeWorkspace,
	visit func(row int, group, sum int64) error,
) (supported bool, err error) {
	if visit == nil {
		return false, nil
	}
	return v.visitResolvedIntegerGroups(groupResolver, sumResolver, shapeSeen, shapeWork, nil, visit, nil)
}

// VisitResolvedIntegerGroupsBatch is the batched counterpart of
// VisitResolvedIntegerGroups, delivering up to 32 physical rows per callback
// in exact physical row order. sums is nil when sumResolver is nil; otherwise
// len(sums) == len(groups). batch may be nil (allocating one per call) or
// caller-owned for zero-allocation scanning across leaves.
func (v *CompactPrimaryStripeView) VisitResolvedIntegerGroupsBatch(
	groupResolver, sumResolver *UnifiedHoleResolver,
	shapeSeen []int, shapeWork []IntegerGroupShapeWorkspace,
	batch *IntegerGroupBatch,
	visitBatch func(startRow int, groups, sums []int64) error,
) (supported bool, err error) {
	if visitBatch == nil {
		return false, nil
	}
	if batch == nil {
		batch = new(IntegerGroupBatch)
	}
	return v.visitResolvedIntegerGroups(groupResolver, sumResolver, shapeSeen, shapeWork, batch, nil, visitBatch)
}

func (v *CompactPrimaryStripeView) visitResolvedIntegerGroups(
	groupResolver, sumResolver *UnifiedHoleResolver,
	shapeSeen []int, shapeWork []IntegerGroupShapeWorkspace,
	batch *IntegerGroupBatch,
	visit func(row int, group, sum int64) error,
	visitBatch func(startRow int, groups, sums []int64) error,
) (supported bool, err error) {
	if v == nil || groupResolver == nil ||
		len(v.overflow) != 0 || len(shapeSeen) < v.shapeCount ||
		len(shapeWork) < v.shapeCount {
		return false, nil
	}
	// Admission precedes every ordinal read, so its temporary decoded keys
	// can borrow the already charged integer arena. The memory contains no
	// pointers, and the byte view stays within the supplied slice's bounds.
	keySlots := min(len(shapeSeen), 1024/int(unsafe.Sizeof(int(0))))
	keyScratch := unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(shapeSeen))),
		keySlots*int(unsafe.Sizeof(int(0))))
	usedOrdinals := shapeSeen[:max(v.shapeCount, keySlots)]
	defer func() {
		if !supported {
			clear(usedOrdinals)
		}
	}()
	// Fast path: uniform single-shape stripes (the common table layout) decode
	// dictionary spellings once into stack tables and unpack 32-row batches via
	// SIMD/reservoir kernels without per-row shape lookups or ASCII reparsing.
	if v.shapeCount == 1 {
		entry, ok := v.shapeEntry(0)
		if !ok || entry.rows != v.rows {
			return false, nil
		}
		groupHole := resolveCompactProjectionTemplate(groupResolver, entry.template, keyScratch)
		if groupHole < 0 || groupHole >= entry.template.holes {
			return false, nil
		}
		groupStream, ok := compactIntegerStreamRawAt(entry, groupHole, v.rows)
		if !ok {
			return false, nil
		}
		var groupDec integerStreamFastDecoder
		if !prepareIntegerStreamFast(groupStream, &groupDec) {
			return false, nil
		}
		var (
			sumDec  integerStreamFastDecoder
			sameCol bool
		)
		if sumResolver != nil {
			sumHole := resolveCompactProjectionTemplate(sumResolver, entry.template, keyScratch)
			if sumHole < 0 || sumHole >= entry.template.holes {
				return false, nil
			}
			if sumHole == groupHole {
				sameCol = true
			} else {
				sumStream, ok := compactIntegerStreamRawAt(entry, sumHole, v.rows)
				if !ok || !prepareIntegerStreamFast(sumStream, &sumDec) {
					return false, nil
				}
			}
		}
		clear(usedOrdinals)
		if visitBatch != nil {
			for row := 0; row < v.rows; row += 32 {
				n := min(32, v.rows-row)
				if !groupDec.decodeBatch(row, n, &batch.Groups) {
					return false, nil
				}
				var sums []int64
				if sumResolver != nil {
					if sameCol {
						sums = batch.Groups[:n]
					} else {
						if !sumDec.decodeBatch(row, n, &batch.Sums) {
							return false, nil
						}
						sums = batch.Sums[:n]
					}
				}
				if err := visitBatch(row, batch.Groups[:n], sums); err != nil {
					return false, err
				}
			}
		} else {
			var groupBuf, sumBuf [32]int64
			for row := 0; row < v.rows; row += 32 {
				n := min(32, v.rows-row)
				if !groupDec.decodeBatch(row, n, &groupBuf) {
					return false, nil
				}
				if sumResolver != nil {
					if sameCol {
						for i := range n {
							if err := visit(row+i, groupBuf[i], groupBuf[i]); err != nil {
								return false, err
							}
						}
					} else {
						if !sumDec.decodeBatch(row, n, &sumBuf) {
							return false, nil
						}
						for i := range n {
							if err := visit(row+i, groupBuf[i], sumBuf[i]); err != nil {
								return false, err
							}
						}
					}
				} else {
					for i := range n {
						if err := visit(row+i, groupBuf[i], 0); err != nil {
							return false, err
						}
					}
				}
			}
		}
		shapeSeen[0] = v.rows
		return true, nil
	}
	defer clear(shapeWork[:v.shapeCount])
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, ok := v.shapeEntry(shape)
		if !ok || entry.rows < 0 {
			return false, nil
		}
		groupHole := resolveCompactProjectionTemplate(groupResolver, entry.template, keyScratch)
		if groupHole < 0 || groupHole >= entry.template.holes {
			// UnifiedHoleAbsent and UnifiedHoleContainer are both negative;
			// neither has SQL's all-integer semantics required by this lane.
			return false, nil
		}
		groupStream, ok := compactIntegerStreamAt(entry, groupHole, v.rows)
		if !ok {
			return false, nil
		}
		var sumStream compactStreamView
		if sumResolver != nil {
			sumHole := resolveCompactProjectionTemplate(sumResolver, entry.template, keyScratch)
			if sumHole < 0 || sumHole >= entry.template.holes {
				return false, nil
			}
			if sumHole == groupHole {
				sumStream = groupStream
			} else {
				sumStream, ok = compactIntegerStreamAt(entry, sumHole, v.rows)
				if !ok {
					return false, nil
				}
			}
		}
		shapeWork[shape] = IntegerGroupShapeWorkspace{
			rows: entry.rows, group: groupStream, sum: sumStream,
		}
	}
	// Prepare every target stream before invoking the first callback. The row
	// loop then follows physical order, while shapeSeen carries each stream's
	// local ordinal. A shape-major callback order would alter first-seen group
	// ordering for unordered output whenever shapes are interleaved.
	clear(usedOrdinals)
	if visitBatch != nil {
		for base := 0; base < v.rows; base += 32 {
			n := min(32, v.rows-base)
			for i := range n {
				row := base + i
				shape := v.rowShape(row)
				if shape < 0 || shape >= v.shapeCount {
					return false, nil
				}
				ordinal := shapeSeen[shape]
				shapeSeen[shape]++
				entry := &shapeWork[shape]
				if ordinal >= entry.rows {
					return false, nil
				}
				group, ok := unifiedCompactIntegerValue(entry.group, entry.group.shapeCoordinate(row, ordinal))
				if !ok {
					return false, nil
				}
				batch.Groups[i] = group
				if sumResolver != nil {
					sum, ok := unifiedCompactIntegerValue(entry.sum, entry.sum.shapeCoordinate(row, ordinal))
					if !ok {
						return false, nil
					}
					batch.Sums[i] = sum
				}
			}
			var sums []int64
			if sumResolver != nil {
				sums = batch.Sums[:n]
			}
			if err := visitBatch(base, batch.Groups[:n], sums); err != nil {
				return false, err
			}
		}
	} else {
		for row := 0; row < v.rows; row++ {
			shape := v.rowShape(row)
			if shape < 0 || shape >= v.shapeCount {
				return false, nil
			}
			ordinal := shapeSeen[shape]
			shapeSeen[shape]++
			entry := &shapeWork[shape]
			if ordinal >= entry.rows {
				return false, nil
			}
			group, ok := unifiedCompactIntegerValue(entry.group, entry.group.shapeCoordinate(row, ordinal))
			if !ok {
				return false, nil
			}
			var sum int64
			if sumResolver != nil {
				sum, ok = unifiedCompactIntegerValue(entry.sum, entry.sum.shapeCoordinate(row, ordinal))
				if !ok {
					return false, nil
				}
			}
			if err := visit(row, group, sum); err != nil {
				return false, err
			}
		}
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		if shapeSeen[shape] != shapeWork[shape].rows {
			return false, nil
		}
	}
	return true, nil
}
