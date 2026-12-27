package durable

import (
	"bytes"
	"slices"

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
	state := s.state
	router := s.primaryRouter
	if router == nil {
		return rawScratch, store.ErrMaskChunk
	}
	bounds := s.collection.primaryLeafBounds(state)
	catalogBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                state.root.StoreID,
		SelectedRootGeneration: state.root.PrimaryRoot.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	epoch := s.epoch
	if epoch != nil && !epoch.hydrated.Load() {
		if err := epoch.ensureHydrated(s.collection); err != nil {
			return rawScratch, err
		}
	}
	enforceLive := epoch != nil
	atGen := state.root.Generation
	overlayTiles := enforceLive && epoch.tileRecordCount.Load() != 0
	s.overflowScanValue = s.overflowScanValue[:0]
	s.maskGroups = s.maskGroups[:0]
	floorsOrdered := true
	var previous uint32
	for at := 0; at < len(masks); {
		if at != 0 && masks[at].Chunk <= previous {
			return rawScratch, store.ErrMaskOrder
		}
		bucket := masks[at].Chunk >> 2
		if bucket >= storeio.PrimaryBucketIDLimit {
			return rawScratch, store.ErrMaskChunk
		}
		group := primarySnapshotMaskGroup{
			bucket: storeio.BucketID(bucket),
		}
		for at < len(masks) && masks[at].Chunk>>2 == bucket {
			mask := masks[at]
			if at != 0 && mask.Chunk <= previous {
				return rawScratch, store.ErrMaskOrder
			}
			previous = mask.Chunk
			quadrant := mask.Chunk & 3
			if mask.Bits != 0 && enforceLive &&
				mask.Bits&^epoch.resolveLiveWord(
					mask.Chunk, atGen, overlayTiles,
				) != 0 {
				return rawScratch, store.ErrMaskChunk
			}
			group.selected[quadrant] = mask.Bits
			at++
		}
		var ok bool
		group.route, group.floor, ok = router.ResolveBucketFloor(group.bucket)
		if !ok {
			return rawScratch, store.ErrMaskChunk
		}
		if len(s.maskGroups) != 0 {
			order := bytes.Compare(
				s.maskGroups[len(s.maskGroups)-1].floor, group.floor,
			)
			if order == 0 {
				return rawScratch, store.ErrMaskChunk
			}
			floorsOrdered = floorsOrdered && order < 0
		}
		s.maskGroups = append(s.maskGroups, group)
	}
	if !floorsOrdered {
		slices.SortFunc(
			s.maskGroups,
			func(a, b primarySnapshotMaskGroup) int {
				return bytes.Compare(a.floor, b.floor)
			},
		)
		for i := 1; i < len(s.maskGroups); i++ {
			if bytes.Equal(s.maskGroups[i-1].floor, s.maskGroups[i].floor) {
				return rawScratch, store.ErrMaskChunk
			}
		}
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
		var (
			stripe  storeio.CompactPrimaryStripeView
			header  storeio.PageHeader
			payload []byte
			lease   storeio.PageLease
			err     error
		)
		if group.route.Ref.Generation <= newest {
			lease, err = router.AcquireLeaf(s.collection.cache, group.route)
			if err != nil {
				return rawScratch, err
			}
			header = lease.Header()
			payload = lease.Payload()
		} else if ref, split := s.live.splitLeaf(group.bucket); split {
			lease, err = s.collection.cache.Acquire(ref)
			if err != nil {
				return rawScratch, err
			}
			header = lease.Header()
			payload = lease.Payload()
		} else {
			if !rooted {
				if err = storeio.InitPrimaryGraphCursor(
					&cursor, s.collection.cache, state.root.PrimaryRoot,
					catalogBounds, bounds, group.floor, nil,
				); err != nil {
					return rawScratch, err
				}
				rooted = true
			} else if err = cursor.NextLeaf(); err != nil {
				return rawScratch, err
			}
			for {
				bucket, rootedStripe, pageOK := cursor.CurrentUnifiedLeaf()
				if !pageOK {
					return rawScratch, store.ErrMaskChunk
				}
				if bucket == group.bucket {
					stripe = rootedStripe
					_, header, payload, _ = cursor.CurrentUnifiedLeafHeaderPayload()
					break
				}
				if err = cursor.NextLeaf(); err != nil {
					return rawScratch, err
				}
			}
		}
		if lease.Page() != nil {
			var ok bool
			stripe, ok = lease.CompactPrimaryStripe(state.root.StoreID, group.bucket)
			if !ok {
				lease.Release()
				return rawScratch, storeio.ErrPrimaryExactIndexCorrupt
			}
		}
		leafLower, leafUpper, leafExclusive := lower, upper, lowerExclusive
		if len(lower) != 0 && groupAt > 0 {
			cmpFloor := bytes.Compare(group.floor, lower)
			if cmpFloor > 0 || (cmpFloor == 0 && !lowerExclusive) {
				leafLower, leafExclusive = nil, false
			}
		}
		if len(upper) != 0 && groupAt+1 < len(s.maskGroups) &&
			bytes.Compare(s.maskGroups[groupAt+1].floor, upper) <= 0 {
			leafUpper = nil
		}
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
