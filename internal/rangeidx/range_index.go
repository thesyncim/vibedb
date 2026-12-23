package rangeidx

import "sync"

const (
	rangeBlockSize        = 64
	deltaCompactThreshold = 1024

	locKindBase  uint8 = 0
	locKindDelta uint8 = 1
	locKindEmpty uint8 = 2

	locIdxMask uint64 = (uint64(1) << 62) - 1
)

func packLoc(kind uint8, idx int) uint64 {
	return (uint64(kind) << 62) | uint64(idx)
}

func unpackLoc(v uint64) (uint8, int) {
	return uint8(v >> 62), int(v & locIdxMask)
}

// RangeIndex is a global, unpartitioned SIMD-accelerated DATERANGE GiST index.
//
// Non-empty intervals are stored in sorted Structure-of-Arrays (SoA) blocks of
// 64 intervals augmented with per-block minLower, maxUpper, and prefixMaxUpper
// arrays. Queries binary-search block boundaries in O(log(N/64)), apply a
// two-level SIMD block-max filter, and vector-scan surviving blocks at 0 B/op,
// 0 allocs/op.
//
// Dynamic mutations land in a small SIMD-scanned delta buffer and tombstone
// bitset, automatically compacting when the delta buffer grows past threshold.
type RangeIndex struct {
	mu sync.RWMutex

	// Compacted sorted SoA base (strictly non-empty intervals sorted by lower, upper, docID).
	baseLowers          []int32
	baseUppers          []int32
	baseDocIDs          []uint64
	blockMinLower       []int32
	blockMaxUpper       []int32
	blockPrefixMaxUpper []int32
	baseDeleted         []uint64
	baseDeletedCount    int

	// Unsorted delta buffer for recent non-empty inserts/updates.
	deltaLowers   []int32
	deltaUppers   []int32
	deltaDocIDs   []uint64
	deltaMinLower int32
	deltaMaxUpper int32

	// Live empty-range document IDs (never match @> day or && range, always match <@ range).
	emptyDocIDs []uint64

	// Mutation-side lookup table: docID -> packed (kind, slotIndex).
	// Never accessed on Lookup* read paths.
	docLoc u64U64Map
}

// NewRangeIndex creates an empty global RangeIndex.
func NewRangeIndex() *RangeIndex {
	return NewRangeIndexWithCapacity(0)
}

// NewRangeIndexWithCapacity creates an empty global RangeIndex pre-sized for capHint rows.
func NewRangeIndexWithCapacity(capHint int) *RangeIndex {
	if capHint < 0 {
		capHint = 0
	}
	return &RangeIndex{
		deltaMinLower: PosInfDay,
		deltaMaxUpper: NegInfDay,
		docLoc:        newU64U64Map(capHint),
	}
}

// Len returns the number of live (non-deleted) rows in the index.
func (idx *RangeIndex) Len() int {
	idx.mu.RLock()
	n := idx.docLoc.len()
	idx.mu.RUnlock()
	return n
}

// Contains reports whether docID is currently live in the index.
func (idx *RangeIndex) Contains(docID uint64) bool {
	idx.mu.RLock()
	_, ok := idx.docLoc.get(docID)
	idx.mu.RUnlock()
	return ok
}

// Get returns the DateRange currently indexed for docID.
func (idx *RangeIndex) Get(docID uint64) (DateRange, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	loc, ok := idx.docLoc.get(docID)
	if !ok {
		return EmptyRange, false
	}
	kind, slot := unpackLoc(loc)
	switch kind {
	case locKindBase:
		return DateRange{Lower: idx.baseLowers[slot], Upper: idx.baseUppers[slot]}, true
	case locKindDelta:
		return DateRange{Lower: idx.deltaLowers[slot], Upper: idx.deltaUppers[slot]}, true
	case locKindEmpty:
		return EmptyRange, true
	default:
		return EmptyRange, false
	}
}

// Insert inserts or replaces docID with canonicalized DateRange r.
func (idx *RangeIndex) Insert(docID uint64, r DateRange) {
	r = r.Canonical()
	idx.mu.Lock()
	idx.upsertLocked(docID, r)
	idx.mu.Unlock()
}

// Update replaces an existing docID's range with r.
// Returns true if docID was found and updated, false if docID was not present.
func (idx *RangeIndex) Update(docID uint64, r DateRange) bool {
	r = r.Canonical()
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if _, ok := idx.docLoc.get(docID); !ok {
		return false
	}
	idx.upsertLocked(docID, r)
	return true
}

// Delete removes docID from the index. Returns true if docID existed.
func (idx *RangeIndex) Delete(docID uint64) bool {
	idx.mu.Lock()
	ok := idx.deleteLocked(docID)
	idx.mu.Unlock()
	return ok
}

func (idx *RangeIndex) upsertLocked(docID uint64, r DateRange) {
	if _, exists := idx.docLoc.get(docID); exists {
		idx.deleteLocked(docID)
	}
	if r.IsEmpty() {
		slot := len(idx.emptyDocIDs)
		idx.emptyDocIDs = append(idx.emptyDocIDs, docID)
		idx.docLoc.set(docID, packLoc(locKindEmpty, slot))
		return
	}
	slot := len(idx.deltaDocIDs)
	idx.deltaLowers = append(idx.deltaLowers, r.Lower)
	idx.deltaUppers = append(idx.deltaUppers, r.Upper)
	idx.deltaDocIDs = append(idx.deltaDocIDs, docID)
	if slot == 0 {
		idx.deltaMinLower = r.Lower
		idx.deltaMaxUpper = r.Upper
	} else {
		if r.Lower < idx.deltaMinLower {
			idx.deltaMinLower = r.Lower
		}
		if r.Upper > idx.deltaMaxUpper {
			idx.deltaMaxUpper = r.Upper
		}
	}
	idx.docLoc.set(docID, packLoc(locKindDelta, slot))

	if len(idx.deltaDocIDs) >= deltaCompactThreshold {
		idx.compactLocked()
	}
}

func (idx *RangeIndex) deleteLocked(docID uint64) bool {
	loc, ok := idx.docLoc.get(docID)
	if !ok {
		return false
	}
	idx.docLoc.del(docID)
	kind, slot := unpackLoc(loc)
	switch kind {
	case locKindBase:
		word := slot >> 6
		mask := uint64(1) << (uint(slot) & 63)
		if idx.baseDeleted[word]&mask == 0 {
			idx.baseDeleted[word] |= mask
			idx.baseDeletedCount++
		}
	case locKindDelta:
		last := len(idx.deltaDocIDs) - 1
		if slot != last {
			movedID := idx.deltaDocIDs[last]
			idx.deltaLowers[slot] = idx.deltaLowers[last]
			idx.deltaUppers[slot] = idx.deltaUppers[last]
			idx.deltaDocIDs[slot] = movedID
			idx.docLoc.set(movedID, packLoc(locKindDelta, slot))
		}
		idx.deltaLowers = idx.deltaLowers[:last]
		idx.deltaUppers = idx.deltaUppers[:last]
		idx.deltaDocIDs = idx.deltaDocIDs[:last]
		if last == 0 {
			idx.deltaMinLower = PosInfDay
			idx.deltaMaxUpper = NegInfDay
		}
	case locKindEmpty:
		last := len(idx.emptyDocIDs) - 1
		if slot != last {
			movedID := idx.emptyDocIDs[last]
			idx.emptyDocIDs[slot] = movedID
			idx.docLoc.set(movedID, packLoc(locKindEmpty, slot))
		}
		idx.emptyDocIDs = idx.emptyDocIDs[:last]
	}
	return true
}

// Compact merges all pending delta entries, reclaims tombstones, sorts the
// SoA base arrays, and rebuilds the block-max metadata for optimal SIMD query speed.
func (idx *RangeIndex) Compact() {
	idx.mu.Lock()
	idx.compactLocked()
	idx.mu.Unlock()
}

func (idx *RangeIndex) compactLocked() {
	if len(idx.deltaDocIDs) == 0 && idx.baseDeletedCount == 0 {
		return
	}

	liveBase := len(idx.baseDocIDs) - idx.baseDeletedCount
	deltaLen := len(idx.deltaDocIDs)
	total := liveBase + deltaLen

	if total == 0 {
		idx.baseLowers = idx.baseLowers[:0]
		idx.baseUppers = idx.baseUppers[:0]
		idx.baseDocIDs = idx.baseDocIDs[:0]
		idx.blockMinLower = idx.blockMinLower[:0]
		idx.blockMaxUpper = idx.blockMaxUpper[:0]
		idx.blockPrefixMaxUpper = idx.blockPrefixMaxUpper[:0]
		idx.baseDeleted = idx.baseDeleted[:0]
		idx.baseDeletedCount = 0
		idx.deltaLowers = idx.deltaLowers[:0]
		idx.deltaUppers = idx.deltaUppers[:0]
		idx.deltaDocIDs = idx.deltaDocIDs[:0]
		idx.deltaMinLower = PosInfDay
		idx.deltaMaxUpper = NegInfDay
		return
	}

	// Sort only the small delta slice, then linear-merge with the already sorted live base.
	if deltaLen > 1 {
		sortIntervalSoA(idx.deltaLowers, idx.deltaUppers, idx.deltaDocIDs)
	}

	newLowers := make([]int32, total)
	newUppers := make([]int32, total)
	newDocIDs := make([]uint64, total)

	bi := 0
	bLen := len(idx.baseDocIDs)
	di := 0
	out := 0
	hasDel := idx.baseDeletedCount > 0

	nextBase := func() {
		if !hasDel {
			return
		}
		for bi < bLen && isDeletedBit(idx.baseDeleted, bi) {
			bi++
		}
	}
	nextBase()

	for bi < bLen && di < deltaLen {
		if intervalLess(
			idx.baseLowers[bi], idx.baseUppers[bi], idx.baseDocIDs[bi],
			idx.deltaLowers[di], idx.deltaUppers[di], idx.deltaDocIDs[di],
		) {
			newLowers[out] = idx.baseLowers[bi]
			newUppers[out] = idx.baseUppers[bi]
			newDocIDs[out] = idx.baseDocIDs[bi]
			bi++
			nextBase()
		} else {
			newLowers[out] = idx.deltaLowers[di]
			newUppers[out] = idx.deltaUppers[di]
			newDocIDs[out] = idx.deltaDocIDs[di]
			di++
		}
		out++
	}
	for bi < bLen {
		newLowers[out] = idx.baseLowers[bi]
		newUppers[out] = idx.baseUppers[bi]
		newDocIDs[out] = idx.baseDocIDs[bi]
		bi++
		nextBase()
		out++
	}
	for di < deltaLen {
		newLowers[out] = idx.deltaLowers[di]
		newUppers[out] = idx.deltaUppers[di]
		newDocIDs[out] = idx.deltaDocIDs[di]
		di++
		out++
	}

	idx.baseLowers = newLowers
	idx.baseUppers = newUppers
	idx.baseDocIDs = newDocIDs
	idx.deltaLowers = idx.deltaLowers[:0]
	idx.deltaUppers = idx.deltaUppers[:0]
	idx.deltaDocIDs = idx.deltaDocIDs[:0]
	idx.deltaMinLower = PosInfDay
	idx.deltaMaxUpper = NegInfDay
	idx.baseDeletedCount = 0

	words := (total + 63) / 64
	if cap(idx.baseDeleted) < words {
		idx.baseDeleted = make([]uint64, words)
	} else {
		idx.baseDeleted = idx.baseDeleted[:words]
		clear(idx.baseDeleted)
	}

	idx.rebuildBlocksLocked()

	for i, docID := range idx.baseDocIDs {
		idx.docLoc.set(docID, packLoc(locKindBase, i))
	}
}

func (idx *RangeIndex) rebuildBlocksLocked() {
	n := len(idx.baseLowers)
	if n == 0 {
		idx.blockMinLower = idx.blockMinLower[:0]
		idx.blockMaxUpper = idx.blockMaxUpper[:0]
		idx.blockPrefixMaxUpper = idx.blockPrefixMaxUpper[:0]
		return
	}
	numBlocks := (n + rangeBlockSize - 1) / rangeBlockSize
	if cap(idx.blockMinLower) < numBlocks {
		idx.blockMinLower = make([]int32, numBlocks)
		idx.blockMaxUpper = make([]int32, numBlocks)
		idx.blockPrefixMaxUpper = make([]int32, numBlocks)
	} else {
		idx.blockMinLower = idx.blockMinLower[:numBlocks]
		idx.blockMaxUpper = idx.blockMaxUpper[:numBlocks]
		idx.blockPrefixMaxUpper = idx.blockPrefixMaxUpper[:numBlocks]
	}

	prefixMax := NegInfDay
	for b := 0; b < numBlocks; b++ {
		lo := b * rangeBlockSize
		hi := lo + rangeBlockSize
		if hi > n {
			hi = n
		}
		idx.blockMinLower[b] = idx.baseLowers[lo]
		maxU := idx.baseUppers[lo]
		for i := lo + 1; i < hi; i++ {
			if idx.baseUppers[i] > maxU {
				maxU = idx.baseUppers[i]
			}
		}
		idx.blockMaxUpper[b] = maxU
		if maxU > prefixMax {
			prefixMax = maxU
		}
		idx.blockPrefixMaxUpper[b] = prefixMax
	}
}

// --- Zero-Alloc Read Queries ------------------------------------------------

// LookupPointInto finds all live docIDs whose DateRange contains day (valid_range @> day),
// appending results into dst[:0]. Executes with 0 B/op, 0 allocs/op when cap(dst) fits results.
func (idx *RangeIndex) LookupPointInto(day int32, dst []uint64) []uint64 {
	idx.mu.RLock()
	dst = idx.lookupPointLocked(day, dst, false)
	idx.mu.RUnlock()
	return dst
}

// lookupPointScalarInto forces the scalar oracle kernel (used in tests/benchmarks).
func (idx *RangeIndex) lookupPointScalarInto(day int32, dst []uint64) []uint64 {
	idx.mu.RLock()
	dst = idx.lookupPointLocked(day, dst, true)
	idx.mu.RUnlock()
	return dst
}

func (idx *RangeIndex) lookupPointLocked(day int32, dst []uint64, forceScalar bool) []uint64 {
	dst = dst[:0]
	numBlocks := len(idx.blockMinLower)
	if numBlocks > 0 {
		// Right bound: first block with blockMinLower[b] > day.
		lo, hi := 0, numBlocks
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if idx.blockMinLower[mid] <= day {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		endBlock := lo

		// Left bound: first block with blockPrefixMaxUpper[b] > day.
		lo, hi = 0, endBlock
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if idx.blockPrefixMaxUpper[mid] <= day {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		startBlock := lo

		if startBlock < endBlock {
			var del []uint64
			if idx.baseDeletedCount > 0 {
				del = idx.baseDeleted
			}
			if forceScalar {
				dst = scanPointBlocksScalar(
					idx.baseLowers, idx.baseUppers, idx.baseDocIDs,
					del, idx.blockMaxUpper,
					startBlock, endBlock, rangeBlockSize,
					day, dst,
				)
			} else {
				dst = scanPointBlocksImpl(
					idx.baseLowers, idx.baseUppers, idx.baseDocIDs,
					del, idx.blockMaxUpper,
					startBlock, endBlock, rangeBlockSize,
					day, dst,
				)
			}
		}
	}

	if len(idx.deltaDocIDs) > 0 && day >= idx.deltaMinLower && day < idx.deltaMaxUpper {
		if forceScalar {
			dst = scanPointBlockScalar(idx.deltaLowers, idx.deltaUppers, idx.deltaDocIDs, nil, 0, day, dst)
		} else {
			dst = scanPointBlockImpl(idx.deltaLowers, idx.deltaUppers, idx.deltaDocIDs, nil, 0, day, dst)
		}
	}
	return dst
}

// LookupOverlapInto finds all live docIDs whose DateRange overlaps q (valid_range && q),
// appending results into dst[:0]. Executes with 0 B/op, 0 allocs/op when cap(dst) fits results.
func (idx *RangeIndex) LookupOverlapInto(q DateRange, dst []uint64) []uint64 {
	idx.mu.RLock()
	dst = idx.lookupOverlapLocked(q, dst, false)
	idx.mu.RUnlock()
	return dst
}

// lookupOverlapScalarInto forces the scalar oracle kernel (used in tests/benchmarks).
func (idx *RangeIndex) lookupOverlapScalarInto(q DateRange, dst []uint64) []uint64 {
	idx.mu.RLock()
	dst = idx.lookupOverlapLocked(q, dst, true)
	idx.mu.RUnlock()
	return dst
}

func (idx *RangeIndex) lookupOverlapLocked(q DateRange, dst []uint64, forceScalar bool) []uint64 {
	dst = dst[:0]
	if q.IsEmpty() {
		return dst
	}
	numBlocks := len(idx.blockMinLower)
	if numBlocks > 0 {
		// Right bound: first block with blockMinLower[b] >= q.Upper.
		lo, hi := 0, numBlocks
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if idx.blockMinLower[mid] < q.Upper {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		endBlock := lo

		// Left bound: first block with blockPrefixMaxUpper[b] > q.Lower.
		lo, hi = 0, endBlock
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if idx.blockPrefixMaxUpper[mid] <= q.Lower {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		startBlock := lo

		if startBlock < endBlock {
			var del []uint64
			if idx.baseDeletedCount > 0 {
				del = idx.baseDeleted
			}
			if forceScalar {
				dst = scanOverlapBlocksScalar(
					idx.baseLowers, idx.baseUppers, idx.baseDocIDs,
					del, idx.blockMaxUpper,
					startBlock, endBlock, rangeBlockSize,
					q.Lower, q.Upper, dst,
				)
			} else {
				dst = scanOverlapBlocksImpl(
					idx.baseLowers, idx.baseUppers, idx.baseDocIDs,
					del, idx.blockMaxUpper,
					startBlock, endBlock, rangeBlockSize,
					q.Lower, q.Upper, dst,
				)
			}
		}
	}

	if len(idx.deltaDocIDs) > 0 && idx.deltaMinLower < q.Upper && q.Lower < idx.deltaMaxUpper {
		if forceScalar {
			dst = scanOverlapBlockScalar(idx.deltaLowers, idx.deltaUppers, idx.deltaDocIDs, nil, 0, q.Lower, q.Upper, dst)
		} else {
			dst = scanOverlapBlockImpl(idx.deltaLowers, idx.deltaUppers, idx.deltaDocIDs, nil, 0, q.Lower, q.Upper, dst)
		}
	}
	return dst
}

// LookupContainedByInto finds all live docIDs whose DateRange is contained by q
// (valid_range <@ q), appending results into dst[:0].
// Matches PostgreSQL semantics: every empty range is contained by any q (including empty).
func (idx *RangeIndex) LookupContainedByInto(q DateRange, dst []uint64) []uint64 {
	idx.mu.RLock()
	dst = dst[:0]
	if len(idx.emptyDocIDs) > 0 {
		dst = append(dst, idx.emptyDocIDs...)
	}
	if q.IsEmpty() {
		idx.mu.RUnlock()
		return dst
	}

	total := len(idx.baseLowers)
	numBlocks := len(idx.blockMinLower)
	if numBlocks > 0 {
		// Right bound: first block with blockMinLower[b] >= q.Upper.
		lo, hi := 0, numBlocks
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if idx.blockMinLower[mid] < q.Upper {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		endBlock := lo

		// Left bound: first block whose max lower (last element) >= q.Lower.
		lo, hi = 0, endBlock
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			blkEnd := (mid + 1) * rangeBlockSize
			if blkEnd > total {
				blkEnd = total
			}
			if idx.baseLowers[blkEnd-1] < q.Lower {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		startBlock := lo

		var del []uint64
		if idx.baseDeletedCount > 0 {
			del = idx.baseDeleted
		}
		for b := startBlock; b < endBlock; b++ {
			blkLo := b * rangeBlockSize
			blkHi := blkLo + rangeBlockSize
			if blkHi > total {
				blkHi = total
			}
			if del == nil && idx.blockMinLower[b] >= q.Lower && idx.blockMaxUpper[b] <= q.Upper {
				dst = append(dst, idx.baseDocIDs[blkLo:blkHi]...)
				continue
			}
			dst = scanContainedByBlockImpl(
				idx.baseLowers[blkLo:blkHi], idx.baseUppers[blkLo:blkHi], idx.baseDocIDs[blkLo:blkHi],
				del, blkLo, q.Lower, q.Upper, dst,
			)
		}
	}

	if len(idx.deltaDocIDs) > 0 && idx.deltaMinLower < q.Upper && q.Lower < idx.deltaMaxUpper {
		dst = scanContainedByBlockImpl(idx.deltaLowers, idx.deltaUppers, idx.deltaDocIDs, nil, 0, q.Lower, q.Upper, dst)
	}
	idx.mu.RUnlock()
	return dst
}

// LookupContainsRangeInto finds all live docIDs whose DateRange contains q
// (valid_range @> q), appending results into dst[:0].
// Matches PostgreSQL semantics: every live range (including empty) contains empty.
func (idx *RangeIndex) LookupContainsRangeInto(q DateRange, dst []uint64) []uint64 {
	idx.mu.RLock()
	dst = dst[:0]
	if q.IsEmpty() {
		if idx.baseDeletedCount == 0 {
			dst = append(dst, idx.baseDocIDs...)
		} else {
			for i, docID := range idx.baseDocIDs {
				if !isDeletedBit(idx.baseDeleted, i) {
					dst = append(dst, docID)
				}
			}
		}
		dst = append(dst, idx.deltaDocIDs...)
		dst = append(dst, idx.emptyDocIDs...)
		idx.mu.RUnlock()
		return dst
	}

	numBlocks := len(idx.blockMinLower)
	if numBlocks > 0 {
		// Right bound: first block with blockMinLower[b] > q.Lower.
		lo, hi := 0, numBlocks
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if idx.blockMinLower[mid] <= q.Lower {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		endBlock := lo

		// Left bound: first block with blockPrefixMaxUpper[b] >= q.Upper.
		lo, hi = 0, endBlock
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if idx.blockPrefixMaxUpper[mid] < q.Upper {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		startBlock := lo

		if startBlock < endBlock {
			var del []uint64
			if idx.baseDeletedCount > 0 {
				del = idx.baseDeleted
			}
			dst = scanContainsRangeBlocksImpl(
				idx.baseLowers, idx.baseUppers, idx.baseDocIDs,
				del, idx.blockMaxUpper,
				startBlock, endBlock, rangeBlockSize,
				q.Lower, q.Upper, dst,
			)
		}
	}

	if len(idx.deltaDocIDs) > 0 && idx.deltaMinLower <= q.Lower && q.Upper <= idx.deltaMaxUpper {
		dst = scanContainsRangeBlockImpl(idx.deltaLowers, idx.deltaUppers, idx.deltaDocIDs, nil, 0, q.Lower, q.Upper, dst)
	}
	idx.mu.RUnlock()
	return dst
}

// LookupAdjacentInto finds all live docIDs whose DateRange is adjacent to q
// (valid_range -|- q), appending results into dst[:0].
func (idx *RangeIndex) LookupAdjacentInto(q DateRange, dst []uint64) []uint64 {
	idx.mu.RLock()
	dst = dst[:0]
	if q.IsEmpty() {
		idx.mu.RUnlock()
		return dst
	}

	numBlocks := len(idx.blockMinLower)
	var del []uint64
	if idx.baseDeletedCount > 0 {
		del = idx.baseDeleted
	}

	if numBlocks > 0 {
		// Sub-query A: stored.Upper == q.Lower (only possible when q.Lower > NegInfDay).
		if q.Lower != NegInfDay {
			lo, hi := 0, numBlocks
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if idx.blockMinLower[mid] < q.Lower {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			endBlock := lo

			lo, hi = 0, endBlock
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if idx.blockPrefixMaxUpper[mid] < q.Lower {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			startBlock := lo

			if startBlock < endBlock {
				dst = scanUpperEqBlocksImpl(
					idx.baseUppers, idx.baseDocIDs, del,
					idx.blockMaxUpper, startBlock, endBlock, rangeBlockSize,
					q.Lower, dst,
				)
			}
		}

		// Sub-query B: stored.Lower == q.Upper (binary search directly on sorted baseLowers).
		if q.Upper != PosInfDay {
			n := len(idx.baseLowers)
			lo, hi := 0, n
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if idx.baseLowers[mid] < q.Upper {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			for i := lo; i < n && idx.baseLowers[i] == q.Upper; i++ {
				if del == nil || !isDeletedBit(del, i) {
					dst = append(dst, idx.baseDocIDs[i])
				}
			}
		}
	}

	if len(idx.deltaDocIDs) > 0 && idx.deltaMinLower <= q.Upper && q.Lower <= idx.deltaMaxUpper {
		dst = scanAdjacentBlockImpl(idx.deltaLowers, idx.deltaUppers, idx.deltaDocIDs, nil, 0, q.Lower, q.Upper, dst)
	}
	idx.mu.RUnlock()
	return dst
}

// --- Zero-Alloc In-Place SoA Sorting Helpers --------------------------------

func intervalLess(l1, u1 int32, d1 uint64, l2, u2 int32, d2 uint64) bool {
	if l1 != l2 {
		return l1 < l2
	}
	if u1 != u2 {
		return u1 < u2
	}
	return d1 < d2
}

func sortIntervalSoA(lowers, uppers []int32, docIDs []uint64) {
	n := len(lowers)
	if n <= 1 {
		return
	}
	maxDepth := 0
	for k := n; k > 0; k >>= 1 {
		maxDepth++
	}
	introSortIntervalSoA(lowers, uppers, docIDs, 0, n, maxDepth*2)
}

func introSortIntervalSoA(lowers, uppers []int32, docIDs []uint64, lo, hi, depthLimit int) {
	for hi-lo > 24 {
		if depthLimit == 0 {
			heapSortIntervalSoA(lowers, uppers, docIDs, lo, hi)
			return
		}
		depthLimit--
		mid := int(uint(lo+hi) >> 1)
		// Median-of-three pivot selection.
		if intervalLess(lowers[mid], uppers[mid], docIDs[mid], lowers[lo], uppers[lo], docIDs[lo]) {
			swapSoA(lowers, uppers, docIDs, lo, mid)
		}
		if intervalLess(lowers[hi-1], uppers[hi-1], docIDs[hi-1], lowers[lo], uppers[lo], docIDs[lo]) {
			swapSoA(lowers, uppers, docIDs, lo, hi-1)
		}
		if intervalLess(lowers[hi-1], uppers[hi-1], docIDs[hi-1], lowers[mid], uppers[mid], docIDs[mid]) {
			swapSoA(lowers, uppers, docIDs, mid, hi-1)
		}
		pL, pU, pD := lowers[mid], uppers[mid], docIDs[mid]

		// Hoare-style partition.
		i, j := lo-1, hi
		for {
			for {
				i++
				if !intervalLess(lowers[i], uppers[i], docIDs[i], pL, pU, pD) {
					break
				}
			}
			for {
				j--
				if !intervalLess(pL, pU, pD, lowers[j], uppers[j], docIDs[j]) {
					break
				}
			}
			if i >= j {
				break
			}
			swapSoA(lowers, uppers, docIDs, i, j)
		}

		// Recurse on smaller half, loop on larger half (O(log N) stack).
		split := j + 1
		if split-lo < hi-split {
			introSortIntervalSoA(lowers, uppers, docIDs, lo, split, depthLimit)
			lo = split
		} else {
			introSortIntervalSoA(lowers, uppers, docIDs, split, hi, depthLimit)
			hi = split
		}
	}
	insertionSortIntervalSoA(lowers, uppers, docIDs, lo, hi)
}

func insertionSortIntervalSoA(lowers, uppers []int32, docIDs []uint64, lo, hi int) {
	for i := lo + 1; i < hi; i++ {
		l, u, d := lowers[i], uppers[i], docIDs[i]
		j := i - 1
		for j >= lo && intervalLess(l, u, d, lowers[j], uppers[j], docIDs[j]) {
			lowers[j+1] = lowers[j]
			uppers[j+1] = uppers[j]
			docIDs[j+1] = docIDs[j]
			j--
		}
		lowers[j+1] = l
		uppers[j+1] = u
		docIDs[j+1] = d
	}
}

func heapSortIntervalSoA(lowers, uppers []int32, docIDs []uint64, lo, hi int) {
	n := hi - lo
	for i := n/2 - 1; i >= 0; i-- {
		siftDownIntervalSoA(lowers, uppers, docIDs, lo, i, n)
	}
	for i := n - 1; i > 0; i-- {
		swapSoA(lowers, uppers, docIDs, lo, lo+i)
		siftDownIntervalSoA(lowers, uppers, docIDs, lo, 0, i)
	}
}

func siftDownIntervalSoA(lowers, uppers []int32, docIDs []uint64, base, root, n int) {
	for {
		child := 2*root + 1
		if child >= n {
			return
		}
		if child+1 < n && intervalLess(
			lowers[base+child], uppers[base+child], docIDs[base+child],
			lowers[base+child+1], uppers[base+child+1], docIDs[base+child+1],
		) {
			child++
		}
		if !intervalLess(
			lowers[base+root], uppers[base+root], docIDs[base+root],
			lowers[base+child], uppers[base+child], docIDs[base+child],
		) {
			return
		}
		swapSoA(lowers, uppers, docIDs, base+root, base+child)
		root = child
	}
}

func swapSoA(lowers, uppers []int32, docIDs []uint64, i, j int) {
	lowers[i], lowers[j] = lowers[j], lowers[i]
	uppers[i], uppers[j] = uppers[j], uppers[i]
	docIDs[i], docIDs[j] = docIDs[j], docIDs[i]
}
