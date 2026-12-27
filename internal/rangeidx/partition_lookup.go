package rangeidx

// --- Zero-Alloc Hot Read Paths ----------------------------------------------

// CheckExclude tests whether inserting or updating range r in partitionKey would
// overlap any existing interval whose docID != excludeDocID.
//
// Returns (conflictDocID, true) on conflict (PostgreSQL SQLSTATE 23P01), or
// (0, false) if safe. Runs at 0 B/op, 0 allocs/op.
func (idx *PartitionedRangeIndex) CheckExclude(
	partitionKey []byte,
	r DateRange,
	excludeDocID uint64,
) (conflictDocID uint64, conflict bool) {
	if r.Lower >= r.Upper {
		return 0, false
	}
	idx.mu.RLock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		idx.mu.RUnlock()
		return 0, false
	}
	s := &idx.slots[slotPos]
	if s.count == 0 || r.Upper <= s.minLower || r.Lower >= s.maxUpper {
		idx.mu.RUnlock()
		return 0, false
	}

	// Fast compacted arena path: resolves without dereferencing parts[].
	if s.flags&partFlagOverflow == 0 {
		cnt := s.count
		bOff := s.boundsOff
		lowers := idx.arenaBounds[bOff : bOff+cnt]
		uppers := idx.arenaBounds[bOff+cnt : bOff+2*cnt]
		docIDs := idx.arenaDocIDs[s.docOff : s.docOff+cnt]
		if s.flags&partFlagDisjoint != 0 {
			lo := findFirstUpperGreater(uppers, r.Lower)
			for k := lo; k < int(cnt) && lowers[k] < r.Upper; k++ {
				if docIDs[k] != excludeDocID {
					id := docIDs[k]
					idx.mu.RUnlock()
					return id, true
				}
			}
			idx.mu.RUnlock()
			return 0, false
		}
		id, _, ok := findFirstOverlapImpl(lowers, uppers, docIDs, r.Lower, r.Upper, excludeDocID, true)
		idx.mu.RUnlock()
		return id, ok
	}

	p := &idx.parts[s.pid]
	conflictID, _, ok := idx.checkExcludePartLocked(p, r, excludeDocID, true)
	idx.mu.RUnlock()
	return conflictID, ok
}

// LookupPointInto finds all live docIDs in partitionKey whose valid_range @> day,
// appending results into dst[:0].
// Executes at <30 ns/op, 0 B/op, 0 allocs/op on warm disjoint timelines.
func (idx *PartitionedRangeIndex) LookupPointInto(
	partitionKey []byte,
	day int32,
	dst []uint64,
) []uint64 {
	dst = dst[:0]
	idx.mu.RLock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		idx.mu.RUnlock()
		return dst
	}
	s := &idx.slots[slotPos]
	if s.count == 0 || day < s.minLower || day >= s.maxUpper {
		idx.mu.RUnlock()
		return dst
	}

	if s.flags&partFlagOverflow == 0 && s.flags&partFlagDisjoint != 0 && s.count == 1 {
		// s.minLower <= day < s.maxUpper already proves lowers[0] <= day < uppers[0]!
		dst = append(dst, idx.arenaDocIDs[s.docOff])
		idx.mu.RUnlock()
		return dst
	}
	lowers, uppers, docIDs := idx.slotSlicesLocked(s)

	if s.flags&partFlagDisjoint != 0 {
		n := len(lowers)
		if n == 1 {
			dst = append(dst, docIDs[0])
			idx.mu.RUnlock()
			return dst
		}
		if n <= 8 {
			for i := 0; i < n; i++ {
				if day < uppers[i] {
					if lowers[i] <= day {
						dst = append(dst, docIDs[i])
					}
					break
				}
			}
		} else {
			lo, hi := 0, n
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if uppers[mid] <= day {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			if lo < n && lowers[lo] <= day {
				dst = append(dst, docIDs[lo])
			}
		}
		idx.mu.RUnlock()
		return dst
	}

	dst = scanPointBlockImpl(lowers, uppers, docIDs, nil, 0, day, dst)
	idx.mu.RUnlock()
	return dst
}

// LookupOverlapInto finds all live docIDs in partitionKey whose valid_range && r,
// appending results into dst[:0]. Runs at 0 B/op, 0 allocs/op when cap(dst) fits results.
func (idx *PartitionedRangeIndex) LookupOverlapInto(
	partitionKey []byte,
	r DateRange,
	dst []uint64,
) []uint64 {
	dst = dst[:0]
	if r.Lower >= r.Upper {
		return dst
	}
	idx.mu.RLock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		idx.mu.RUnlock()
		return dst
	}
	s := &idx.slots[slotPos]
	if s.count == 0 || r.Upper <= s.minLower || r.Lower >= s.maxUpper {
		idx.mu.RUnlock()
		return dst
	}

	lowers, uppers, docIDs := idx.slotSlicesLocked(s)

	if s.flags&partFlagDisjoint != 0 {
		n := len(lowers)
		lo := findFirstUpperGreater(uppers, r.Lower)
		for i := lo; i < n && lowers[i] < r.Upper; i++ {
			dst = append(dst, docIDs[i])
		}
		idx.mu.RUnlock()
		return dst
	}

	dst = scanOverlapBlockImpl(lowers, uppers, docIDs, nil, 0, r.Lower, r.Upper, dst)
	idx.mu.RUnlock()
	return dst
}

// LookupContainedByInto finds all live docIDs in partitionKey whose valid_range <@ r,
// appending results into dst[:0]. Matches PostgreSQL semantics (empty ranges always match).
func (idx *PartitionedRangeIndex) LookupContainedByInto(
	partitionKey []byte,
	r DateRange,
	dst []uint64,
) []uint64 {
	dst = dst[:0]
	idx.mu.RLock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		idx.mu.RUnlock()
		return dst
	}
	s := &idx.slots[slotPos]
	p := &idx.parts[s.pid]
	lowers, uppers, docIDs, emptyDocIDs := idx.partSlicesLocked(p)
	if len(emptyDocIDs) > 0 {
		dst = append(dst, emptyDocIDs...)
	}
	if r.Lower >= r.Upper || s.count == 0 || r.Upper <= s.minLower || r.Lower >= s.maxUpper {
		idx.mu.RUnlock()
		return dst
	}

	if s.flags&partFlagDisjoint != 0 {
		n := len(lowers)
		lo := findFirstLowerGreaterEqual(lowers, r.Lower)
		for i := lo; i < n && lowers[i] < r.Upper; i++ {
			if uppers[i] <= r.Upper {
				dst = append(dst, docIDs[i])
			}
		}
		idx.mu.RUnlock()
		return dst
	}

	dst = scanContainedByBlockImpl(lowers, uppers, docIDs, nil, 0, r.Lower, r.Upper, dst)
	idx.mu.RUnlock()
	return dst
}

// LookupContainsRangeInto finds all live docIDs in partitionKey whose valid_range @> r,
// appending results into dst[:0]. Matches PostgreSQL semantics (every range contains empty).
func (idx *PartitionedRangeIndex) LookupContainsRangeInto(
	partitionKey []byte,
	r DateRange,
	dst []uint64,
) []uint64 {
	dst = dst[:0]
	idx.mu.RLock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		idx.mu.RUnlock()
		return dst
	}
	s := &idx.slots[slotPos]
	p := &idx.parts[s.pid]
	lowers, uppers, docIDs, emptyDocIDs := idx.partSlicesLocked(p)
	if r.Lower >= r.Upper {
		dst = append(dst, docIDs...)
		dst = append(dst, emptyDocIDs...)
		idx.mu.RUnlock()
		return dst
	}
	if s.count == 0 || r.Lower < s.minLower || r.Upper > s.maxUpper {
		idx.mu.RUnlock()
		return dst
	}

	if s.flags&partFlagDisjoint != 0 {
		n := len(lowers)
		lo := findFirstUpperGreaterEqual(uppers, r.Upper)
		if lo < n && lowers[lo] <= r.Lower {
			dst = append(dst, docIDs[lo])
		}
		idx.mu.RUnlock()
		return dst
	}

	dst = scanContainsRangeBlockImpl(lowers, uppers, docIDs, nil, 0, r.Lower, r.Upper, dst)
	idx.mu.RUnlock()
	return dst
}

// LookupAdjacentInto finds all live docIDs in partitionKey whose valid_range -|- r,
// appending results into dst[:0].
func (idx *PartitionedRangeIndex) LookupAdjacentInto(
	partitionKey []byte,
	r DateRange,
	dst []uint64,
) []uint64 {
	dst = dst[:0]
	if r.Lower >= r.Upper {
		return dst
	}
	idx.mu.RLock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		idx.mu.RUnlock()
		return dst
	}
	s := &idx.slots[slotPos]
	if s.count == 0 {
		idx.mu.RUnlock()
		return dst
	}
	p := &idx.parts[s.pid]
	lowers, uppers, docIDs, _ := idx.partSlicesLocked(p)
	if s.flags&partFlagDisjoint != 0 {
		n := len(lowers)
		if r.Lower != NegInfDay {
			i := findFirstUpperGreaterEqual(uppers, r.Lower)
			if i < n && uppers[i] == r.Lower {
				dst = append(dst, docIDs[i])
			}
		}
		if r.Upper != PosInfDay {
			i := findFirstLowerGreaterEqual(lowers, r.Upper)
			if i < n && lowers[i] == r.Upper {
				dst = append(dst, docIDs[i])
			}
		}
		idx.mu.RUnlock()
		return dst
	}

	dst = scanAdjacentBlockImpl(lowers, uppers, docIDs, nil, 0, r.Lower, r.Upper, dst)
	idx.mu.RUnlock()
	return dst
}

func (idx *PartitionedRangeIndex) slotSlicesLocked(s *partSlot) (lowers, uppers []int32, docIDs []uint64) {
	if s.flags&partFlagOverflow == 0 {
		cnt := s.count
		bOff := s.boundsOff
		return idx.arenaBounds[bOff : bOff+cnt], idx.arenaBounds[bOff+cnt : bOff+2*cnt], idx.arenaDocIDs[s.docOff : s.docOff+cnt]
	}
	ov := &idx.overflow[idx.parts[s.pid].overflowIdx]
	return ov.lowers, ov.uppers, ov.docIDs
}

func (idx *PartitionedRangeIndex) newExclusionErrorLocked(p *partMeta, conflictID uint64, slot int, incoming DateRange) *ExclusionViolationError {
	lowers, uppers, _, _ := idx.partSlicesLocked(p)
	return &ExclusionViolationError{
		ConflictDocID: conflictID,
		Existing:      DateRange{Lower: lowers[slot], Upper: uppers[slot]},
		Incoming:      incoming,
	}
}

// --- Small-Slice + Binary Search Helpers ------------------------------------

func findFirstUpperGreater(uppers []int32, val int32) int {
	n := len(uppers)
	if n <= 8 {
		for i := 0; i < n; i++ {
			if uppers[i] > val {
				return i
			}
		}
		return n
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if uppers[mid] <= val {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func findFirstUpperGreaterEqual(uppers []int32, val int32) int {
	n := len(uppers)
	if n <= 8 {
		for i := 0; i < n; i++ {
			if uppers[i] >= val {
				return i
			}
		}
		return n
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if uppers[mid] < val {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func findFirstLowerGreaterEqual(lowers []int32, val int32) int {
	n := len(lowers)
	if n <= 8 {
		for i := 0; i < n; i++ {
			if lowers[i] >= val {
				return i
			}
		}
		return n
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if lowers[mid] < val {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}
