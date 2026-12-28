package durable

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// VisitMasksProjectedBounds extracts only projKeys for rows selected by masks
// and inside [lower, upper) directly from each snapshot-rooted
// CompactPrimaryStripeView without rendering untouched columns or re-parsing
// JSON documents.
//
// Each non-empty projected leaf invokes onBatch(sc) once (caller reads
// sc.RowCount(), sc.Key(ri), and sc.Col(ci, ri) synchronously before return).
// Rows waiting for the next checkpoint are part of their leaf's batch, in key
// order. Any leaf with overflow rows, union shapes, escaped strings/keys, or
// duplicate top-level keys falls back transparently for just that leaf to
// onRaw(key, value). sc.Key is available when withKeys is set. Returns
// (rawScratch, nil) with capacity preserved for warm reuse.
func (s *Snapshot) VisitMasksProjectedBounds(
	masks []store.Mask,
	projKeys []string,
	lower, upper []byte,
	lowerExclusive bool,
	withKeys bool,
	sc *storeio.MaskProjectScratch,
	rawScratch []byte,
	onBatch func(sc *storeio.MaskProjectScratch) error,
	onRaw func(key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return rawScratch, ErrClosed
	}
	if len(masks) == 0 || (len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0) {
		return rawScratch, nil
	}
	if sc == nil || len(projKeys) == 0 || onBatch == nil || onRaw == nil {
		return s.RangeMasksBoundsRawBuffer(masks, lower, upper, rawScratch, lowerExclusive, onRaw)
	}
	state, router, bounds, catalogBounds, err := s.preparePrimaryMaskGroups(masks)
	if err != nil {
		return rawScratch, err
	}
	if len(s.maskGroups) == 0 {
		return rawScratch, nil
	}

	var cursor storeio.PrimaryGraphCursor
	defer cursor.Close()
	rooted := false
	newest := state.root.Generation
	if s.live != nil {
		newest = s.live.leaves
	}
	for groupAt := range s.maskGroups {
		group := &s.maskGroups[groupAt]
		if len(upper) != 0 && bytes.Compare(group.floor, upper) >= 0 {
			break
		}
		if len(lower) != 0 && groupAt+1 < len(s.maskGroups) &&
			bytes.Compare(s.maskGroups[groupAt+1].floor, lower) <= 0 {
			continue
		}
		if group.selected[0]|group.selected[1]|group.selected[2]|group.selected[3] == 0 {
			continue
		}
		stripe, header, payload, lease, err := s.acquirePrimaryMaskGroupLeaf(
			state, router, catalogBounds, bounds, group, newest, &cursor, &rooted,
		)
		if err != nil {
			return rawScratch, err
		}
		if lease.Page() != nil {
			var ok bool
			stripe, ok = lease.CompactPrimaryStripe(state.root.StoreID, group.bucket)
			if !ok {
				lease.Release()
				return rawScratch, storeio.ErrPrimaryExactIndexCorrupt
			}
		}
		leafLower, leafUpper, leafExclusive := maskGroupLeafBounds(
			s.maskGroups, groupAt, lower, upper, lowerExclusive,
		)
		waiting := s.waitingLeaf(group.bucket)
		var nRows int
		var projected bool
		if waiting {
			nRows, projected, err = s.projectWaitingLeaf(
				&stripe, group.bucket, group.selected, projKeys,
				leafLower, leafUpper, leafExclusive, false, sc,
			)
		} else {
			nRows, projected, err = stripe.ExtractMaskColumnsSkipKeys(
				group.selected, projKeys, leafLower, leafUpper, leafExclusive,
				!withKeys, sc,
			)
		}
		switch {
		case err != nil:
		case projected:
			if nRows > 0 {
				err = onBatch(sc)
			}
		case waiting:
			rawScratch, err = s.rangePrimaryOverlayMaskedLeaf(
				header, payload, group.bucket, bounds, group.selected,
				leafLower, leafUpper, leafExclusive, rawScratch,
				func(_ store.Location, key, value []byte) error {
					return onRaw(key, value)
				},
			)
		default:
			rawScratch, err = stripe.VisitSelectedPostingRows(
				group.selected, rawScratch,
				func(_ uint8, key, raw []byte, overflow bool) error {
					if !rawKeyWithinBounds(key, leafLower, leafUpper, leafExclusive) {
						return nil
					}
					value := raw
					if overflow {
						resolved, rErr := s.collection.appendPrimaryOverflowValue(
							s.overflowScanValue[:0],
							storeio.DecodePrimaryOverflowRef(raw), bounds,
						)
						if rErr != nil {
							return rErr
						}
						s.overflowScanValue = resolved
						value = resolved
					}
					return onRaw(key, value)
				},
			)
		}
		lease.Release()
		if err != nil {
			return rawScratch, err
		}
	}
	return rawScratch, nil
}

// waitingLeaf reports whether rows of bucket may wait in the overlay.
func (s *Snapshot) waitingLeaf(bucket storeio.BucketID) bool {
	if s.live != nil {
		return s.live.captured.head(bucket) != 0
	}
	root := &s.state.root
	return root.Generation > root.PrimaryRoot.Generation &&
		s.collection.overlay().pendingBucket(bucket)
}

// waitingRecords appends to dst the newest record of each slot of bucket that
// the snapshot sees. The generation bound is essential: the shared overlay may
// already hold records of a newer publication than this snapshot's cut.
func (s *Snapshot) waitingRecords(
	dst []uint32, bucket storeio.BucketID,
) (*primaryUnifiedOverlay, []uint32, error) {
	generation := s.state.root.Generation
	if s.live != nil {
		overlay := s.live.overlay
		dst, err := overlay.appendLatestBucketRecordsUnorderedFromHead(
			dst, bucket, s.live.captured.head(bucket), 0, generation,
		)
		return overlay, dst, err
	}
	overlay := s.collection.overlayAt(generation)
	dst, err := overlay.appendLatestBucketRecordsUnordered(dst, bucket, generation)
	return overlay, dst, err
}

// projectWaitingLeaf is ExtractMaskColumnsSkipKeys for a leaf that has rows
// waiting in the overlay. A waiting row owns its slot, whatever the leaf still
// holds there. With skipKeys the waiting rows come after the leaf's own.
func (s *Snapshot) projectWaitingLeaf(
	stripe *storeio.CompactPrimaryStripeView,
	bucket storeio.BucketID,
	selected [4]uint64,
	projKeys []string,
	lower, upper []byte,
	lowerExclusive, skipKeys bool,
	sc *storeio.MaskProjectScratch,
) (int, bool, error) {
	var buffer [storeio.CommonPrimaryLeafWideSlots]uint32
	overlay, records, err := s.waitingRecords(buffer[:0], bucket)
	if err != nil {
		return 0, false, err
	}
	fromLeaf, puts := selected, 0
	for _, index := range records {
		record := &overlay.records[index]
		bit := uint64(1) << (record.slot & 63)
		fromLeaf[record.slot>>6] &^= bit
		if record.kind == primaryUnifiedOverlayPut && selected[record.slot>>6]&bit != 0 {
			records[puts] = index
			puts++
		}
	}
	if fromLeaf[0]|fromLeaf[1]|fromLeaf[2]|fromLeaf[3] == 0 && puts == 0 {
		return 0, true, nil
	}
	skipKeys = skipKeys && len(lower) == 0 && len(upper) == 0
	rows, projected, err := stripe.ExtractMaskColumnsSkipKeys(
		fromLeaf, projKeys, lower, upper, lowerExclusive, skipKeys, sc,
	)
	if err != nil || !projected || puts == 0 {
		return rows, projected, err
	}
	if !skipKeys {
		if puts, err = overlay.sortLatestBucketRecordsSlice(records[:puts]); err != nil {
			return 0, false, err
		}
	}
	s.maskWaiting = s.maskWaiting[:0]
	arena := overlay.arena
	for _, index := range records[:puts] {
		record := &overlay.records[index]
		keyEnd := record.keyOffset + uint32(record.keyLen)
		valueEnd := record.valueOff + record.valueLen
		if record.valueLen == 0 || keyEnd > uint32(len(arena)) || valueEnd > uint32(len(arena)) {
			return 0, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		key := arena[record.keyOffset:keyEnd:keyEnd]
		if !rawKeyWithinBounds(key, lower, upper, lowerExclusive) {
			continue
		}
		s.maskWaiting = append(s.maskWaiting, storeio.MaskWaitingRow{
			Key: key, Value: arena[record.valueOff:valueEnd:valueEnd], Slot: record.slot,
		})
	}
	var typed storeio.TypedRowProjector
	if schema := s.TypedTupleSchema(); schema != nil {
		typed = schema
	}
	rows, projected = stripe.MergeMaskWaitingRows(s.maskWaiting, projKeys, skipKeys, typed, sc)
	return rows, projected, nil
}
