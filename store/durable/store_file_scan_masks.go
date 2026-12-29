package durable

import (
	"bytes"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

type primarySnapshotMaskGroup struct {
	bucket   storeio.BucketID
	selected [4]uint64
	floor    []byte
	route    storeio.ResidentPrimaryRoute
}

// RangeMasksRaw visits only the live stable slots named by ordered masks.
// Masks must be strictly increasing by Chunk; zero and dead bits are ignored.
// The callback order is identical to filtering RangeRaw, so query execution
// can push an exact index bound into page reads without changing LIMIT,
// grouping, or stable tie semantics. Inline key/value slices borrow one cache
// lease for the callback. One overflow buffer is reused for the complete call.
func (s *Snapshot) RangeMasksRaw(masks []store.Mask, fn func(key, value []byte) error) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil {
		return nil
	}
	scratch, err := s.rangePrimaryMasks(
		masks, nil, nil, false, s.scanSpliceScratch,
		func(_ store.Location, key, value []byte) error {
			return fn(key, value)
		},
	)
	s.scanSpliceScratch = scratch
	return err
}

// RangeMasksRawBuffer is RangeMasksRaw with caller-owned overflow storage.
// The returned slice preserves capacity even when iteration stops with an
// error, allowing a retry loop to remain allocation-free.
func (s *Snapshot) RangeMasksRawBuffer(masks []store.Mask, scratch []byte, fn func(key, value []byte) error) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	if fn == nil {
		return scratch, nil
	}
	return s.rangePrimaryMasks(
		masks, nil, nil, false, scratch,
		func(_ store.Location, key, value []byte) error {
			return fn(key, value)
		},
	)
}

// RangeMasksBoundsRawBuffer intersects stable-slot masks with native ordered-
// primary bounds before handing a row to the caller. lower is inclusive unless
// lowerExclusive is true; upper is exclusive. Whole candidate leaves beyond
// upper or provably below lower are skipped, and an out-of-line value whose key
// is outside the span is never reconstructed.
func (s *Snapshot) RangeMasksBoundsRawBuffer(
	masks []store.Mask,
	lower, upper, scratch []byte,
	lowerExclusive bool,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	if fn == nil || len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return scratch, nil
	}
	return s.rangePrimaryMasks(
		masks, lower, upper, lowerExclusive, scratch,
		func(_ store.Location, key, value []byte) error { return fn(key, value) },
	)
}

// RangeMasksRawRowsBuffer is the location-aware form of
// [Snapshot.RangeMasksRawBuffer]. The callback receives the stable row
// address selected from this snapshot. It is useful when a covering index
// decides most rows and a query must preserve first-row ordering while
// rechecking only the residual candidates.
//
// Masks must be strictly increasing by Chunk. Zero and dead bits are ignored.
// key and value borrow one cache lease for the callback; overflow storage is
// returned for reuse.
func (s *Snapshot) RangeMasksRawRowsBuffer(
	masks []store.Mask,
	scratch []byte,
	fn func(row store.Location, key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	if fn == nil {
		return scratch, nil
	}
	return s.rangePrimaryMasks(masks, nil, nil, false, scratch, fn)
}

// rangePrimaryMasks materializes selected rows from the snapshot-rooted primary
// graph. Masks are grouped by bucket (four quadrant tiles per bucket), paired
// with the immutable floor retained by this snapshot's router, and sorted by
// that floor. A coherently sampled handle no newer than the snapshot visibility
// cut pins its immutable page directly; a handle advanced after capture is
// resolved by floor through state.root.PrimaryRoot. Any row-overlay suffix in
// the snapshot cut is merged at that exact generation. Thus old exact masks,
// old leaf slots, and old row images all come from one generation, and callbacks
// retain the lexical order of RangeRaw after non-contiguous bucket allocation.
// Every selected bit is rechecked against the pinned exact epoch's live-slot
// map, so a mask that names a dead or absent slot fails closed.
func (s *Snapshot) preparePrimaryMaskGroups(
	masks []store.Mask,
) (
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	bounds storeio.CommonPrimaryLeafBounds,
	catalogBounds storeio.GlobalTabletCatalogBounds,
	err error,
) {
	state = s.state
	router = s.primaryRouter
	if router == nil {
		err = store.ErrMaskChunk
		return
	}
	bounds = s.collection.primaryLeafBounds(state)
	catalogBounds = storeio.GlobalTabletCatalogBounds{
		StoreID:                state.root.StoreID,
		SelectedRootGeneration: state.root.PrimaryRoot.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	// Liveness enforcement resolves through the pinned epoch's read rule at
	// this snapshot's generation: newest tile record ≤ G, else the flat
	// table — the same fence the probe's posting recheck uses.
	epoch := s.epoch
	if epoch != nil && !epoch.hydrated.Load() {
		if err = epoch.ensureHydrated(s.collection); err != nil {
			return
		}
	}
	enforceLive := epoch != nil
	atGen := state.root.Generation
	overlayTiles := enforceLive && epoch.tileRecordCount.Load() != 0
	// The Snapshot-owned buffer reassembles each selected out-of-line value, kept
	// separate from the posting scratch that borrows the row's key and descriptor.
	// Using the field rather than a captured local keeps the per-bucket callback
	// free of a boxed-capture allocation (zero-GC scan hot path).
	s.overflowScanValue = s.overflowScanValue[:0]
	s.maskGroups = s.maskGroups[:0]
	floorsOrdered := true
	var previous uint32
	for at := 0; at < len(masks); {
		if at != 0 && masks[at].Chunk <= previous {
			err = store.ErrMaskOrder
			return
		}
		bucket := masks[at].Chunk >> 2
		if bucket >= storeio.PrimaryBucketIDLimit {
			err = store.ErrMaskChunk
			return
		}
		group := primarySnapshotMaskGroup{
			bucket: storeio.BucketID(bucket),
		}
		for at < len(masks) && masks[at].Chunk>>2 == bucket {
			mask := masks[at]
			if at != 0 && mask.Chunk <= previous {
				err = store.ErrMaskOrder
				return
			}
			previous = mask.Chunk
			quadrant := mask.Chunk & 3
			if mask.Bits != 0 && enforceLive &&
				mask.Bits&^epoch.resolveLiveWord(
					mask.Chunk, atGen, overlayTiles,
				) != 0 {
				err = store.ErrMaskChunk
				return
			}
			group.selected[quadrant] = mask.Bits
			at++
		}
		var ok bool
		group.route, group.floor, ok = router.ResolveBucketFloor(group.bucket)
		if !ok {
			err = store.ErrMaskChunk
			return
		}
		if len(s.maskGroups) != 0 {
			order := bytes.Compare(
				s.maskGroups[len(s.maskGroups)-1].floor, group.floor,
			)
			if order == 0 {
				err = store.ErrMaskChunk
				return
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
				err = store.ErrMaskChunk
				return
			}
		}
	}
	return state, router, bounds, catalogBounds, nil
}

func maskGroupLeafBounds(
	groups []primarySnapshotMaskGroup,
	groupAt int,
	lower, upper []byte,
	lowerExclusive bool,
) (leafLower, leafUpper []byte, leafExclusive bool) {
	leafLower, leafUpper, leafExclusive = lower, upper, lowerExclusive
	group := &groups[groupAt]
	if len(lower) != 0 && groupAt > 0 {
		cmpFloor := bytes.Compare(group.floor, lower)
		if cmpFloor > 0 || (cmpFloor == 0 && !lowerExclusive) {
			leafLower, leafExclusive = nil, false
		}
	}
	if len(upper) != 0 && groupAt+1 < len(groups) &&
		bytes.Compare(groups[groupAt+1].floor, upper) <= 0 {
		leafUpper = nil
	}
	return leafLower, leafUpper, leafExclusive
}

func (s *Snapshot) acquirePrimaryMaskGroupLeaf(
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	catalogBounds storeio.GlobalTabletCatalogBounds,
	bounds storeio.CommonPrimaryLeafBounds,
	group *primarySnapshotMaskGroup,
	newest uint64,
	cursor *storeio.PrimaryGraphCursor,
	rooted *bool,
) (
	stripe storeio.CompactPrimaryStripeView,
	header storeio.PageHeader,
	payload []byte,
	lease storeio.PageLease,
	err error,
) {
	if group.route.Ref.Generation <= newest {
		lease, err = router.AcquireLeaf(s.collection.cache, group.route)
		if err != nil {
			return stripe, header, nil, lease, err
		}
		return stripe, lease.Header(), lease.Payload(), lease, nil
	}
	if ref, split := s.live.splitLeaf(group.bucket); split {
		lease, err = s.collection.cache.Acquire(ref)
		if err != nil {
			return stripe, header, nil, lease, err
		}
		return stripe, lease.Header(), lease.Payload(), lease, nil
	}
	if !*rooted {
		if err = storeio.InitPrimaryGraphCursor(
			cursor, s.collection.cache, state.root.PrimaryRoot,
			catalogBounds, bounds, group.floor, nil,
		); err != nil {
			return stripe, header, nil, lease, err
		}
		*rooted = true
	} else if err = cursor.NextLeaf(); err != nil {
		return stripe, header, nil, lease, err
	}
	for {
		bucket, curStripe, pageOK := cursor.CurrentUnifiedLeaf()
		if !pageOK {
			return stripe, header, nil, lease, store.ErrMaskChunk
		}
		if bucket == group.bucket {
			_, header, payload, _ = cursor.CurrentUnifiedLeafHeaderPayload()
			return curStripe, header, payload, lease, nil
		}
		if err = cursor.NextLeaf(); err != nil {
			return stripe, header, nil, lease, err
		}
	}
}

type primaryMaskGroupIter struct {
	s              *Snapshot
	state          *fileStoreState
	router         *storeio.ResidentPrimaryRouter
	bounds         storeio.CommonPrimaryLeafBounds
	catalogBounds  storeio.GlobalTabletCatalogBounds
	lower, upper   []byte
	lowerExclusive bool
	newest         uint64
	groupAt        int
	cursor         storeio.PrimaryGraphCursor
	rooted         bool
}

func (s *Snapshot) newPrimaryMaskGroupIter(
	masks []store.Mask, lower, upper []byte, lowerExclusive bool,
) (primaryMaskGroupIter, error) {
	state, router, bounds, catalogBounds, err := s.preparePrimaryMaskGroups(masks)
	if err != nil {
		return primaryMaskGroupIter{}, err
	}
	newest := state.root.Generation
	if s.live != nil {
		newest = s.live.leaves
	}
	return primaryMaskGroupIter{
		s: s, state: state, router: router, bounds: bounds, catalogBounds: catalogBounds,
		lower: lower, upper: upper, lowerExclusive: lowerExclusive, newest: newest,
	}, nil
}

func (it *primaryMaskGroupIter) close() { it.cursor.Close() }

func (it *primaryMaskGroupIter) next() (
	group *primarySnapshotMaskGroup,
	leafLower, leafUpper []byte,
	leafExclusive bool,
	stripe storeio.CompactPrimaryStripeView,
	header storeio.PageHeader,
	payload []byte,
	lease storeio.PageLease,
	ok bool,
	err error,
) {
	groups := it.s.maskGroups
	for it.groupAt < len(groups) {
		idx := it.groupAt
		it.groupAt++
		group = &groups[idx]
		if len(it.upper) != 0 && bytes.Compare(group.floor, it.upper) >= 0 {
			return nil, nil, nil, false, stripe, header, nil, lease, false, nil
		}
		if len(it.lower) != 0 && idx+1 < len(groups) && bytes.Compare(groups[idx+1].floor, it.lower) <= 0 {
			continue
		}
		if group.selected[0]|group.selected[1]|group.selected[2]|group.selected[3] == 0 {
			continue
		}
		leafLower, leafUpper, leafExclusive = maskGroupLeafBounds(groups, idx, it.lower, it.upper, it.lowerExclusive)
		stripe, header, payload, lease, err = it.s.acquirePrimaryMaskGroupLeaf(
			it.state, it.router, it.catalogBounds, it.bounds, group, it.newest, &it.cursor, &it.rooted,
		)
		return group, leafLower, leafUpper, leafExclusive, stripe, header, payload, lease, err == nil, err
	}
	return nil, nil, nil, false, stripe, header, nil, lease, false, nil
}

func (it *primaryMaskGroupIter) visitPostingRows(
	stripe storeio.CompactPrimaryStripeView,
	selected [4]uint64,
	leafLower, leafUpper []byte,
	leafExclusive bool,
	scratch []byte,
	fn func(slot uint8, key, value []byte) error,
) ([]byte, error) {
	s, bounds := it.s, it.bounds
	return stripe.VisitSelectedPostingRows(selected, scratch, func(slot uint8, key, raw []byte, overflow bool) error {
		if !rawKeyWithinBounds(key, leafLower, leafUpper, leafExclusive) {
			return nil
		}
		value := raw
		if overflow {
			resolved, rErr := s.collection.appendPrimaryOverflowValue(
				s.overflowScanValue[:0], storeio.DecodePrimaryOverflowRef(raw), bounds,
			)
			if rErr != nil {
				return rErr
			}
			s.overflowScanValue = resolved
			value = resolved
		}
		return fn(slot, key, value)
	})
}

func (s *Snapshot) rangePrimaryMasks(
	masks []store.Mask,
	lower, upper []byte,
	lowerExclusive bool,
	scratch []byte,
	fn func(row store.Location, key, value []byte) error,
) ([]byte, error) {
	it, err := s.newPrimaryMaskGroupIter(masks, lower, upper, lowerExclusive)
	if err != nil {
		return scratch, err
	}
	defer it.close()
	for {
		group, leafLower, leafUpper, leafExclusive, stripe, header, payload, lease, ok, err := it.next()
		if err != nil || !ok {
			return scratch, err
		}
		if s.waitingLeaf(group.bucket) {
			scratch, err = s.rangePrimaryOverlayMaskedLeaf(
				header, payload, group.bucket, it.bounds, group.selected,
				leafLower, leafUpper, leafExclusive, scratch, fn,
			)
		} else {
			if lease.Page() != nil {
				var stripeOK bool
				stripe, stripeOK = lease.CompactPrimaryStripe(it.state.root.StoreID, group.bucket)
				if !stripeOK {
					lease.Release()
					return scratch, storeio.ErrPrimaryExactIndexCorrupt
				}
			}
			scratch, err = it.visitPostingRows(stripe, group.selected, leafLower, leafUpper, leafExclusive, scratch,
				func(slot uint8, key, value []byte) error {
					return fn(store.Location{
						Chunk: uint32(group.bucket)<<2 | uint32(slot>>6),
						Slot:  slot & 63,
					}, key, value)
				})
		}
		lease.Release()
		if err != nil {
			return scratch, err
		}
	}
}

// rangePrimaryOverlayMaskedLeaf visits the selected rows of one leaf that has
// rows waiting in the overlay, in key order. Only selected rows are decoded. An
// overlay record owns its slot: the leaf's row there is an older version of the
// same row, or a row deleted before the slot was reused.
func (s *Snapshot) rangePrimaryOverlayMaskedLeaf(
	header storeio.PageHeader,
	payload []byte,
	bucket storeio.BucketID,
	bounds storeio.CommonPrimaryLeafBounds,
	selected [4]uint64,
	lower, upper []byte,
	lowerExclusive bool,
	scratch []byte,
	fn func(row store.Location, key, value []byte) error,
) ([]byte, error) {
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		header, payload, s.state.root.StoreID, bucket,
	)
	if !ok || stripe.Len() > storeio.CommonPrimaryLeafWideSlots {
		return scratch, storeio.ErrCommonPrimaryLeafCorrupt
	}
	var buffer [storeio.CommonPrimaryLeafWideSlots]uint32
	overlay, records, err := s.waitingRecords(buffer[:0], bucket)
	if err != nil {
		return scratch, err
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
	if puts, err = overlay.sortLatestBucketRecordsSlice(records[:puts]); err != nil {
		return scratch, err
	}
	records = records[:puts]
	emit := func(slot uint8, key, value []byte) error {
		return fn(store.Location{
			Chunk: uint32(bucket)<<2 | uint32(slot>>6),
			Slot:  slot & 63,
		}, key, value)
	}
	// waiting visits the overlay's rows below key, or all of them when key is
	// nil.
	waiting := func(key []byte) error {
		for len(records) != 0 {
			index := records[0]
			if int(index) >= len(overlay.records) {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			record := &overlay.records[index]
			keyEnd64 := uint64(record.keyOffset) + uint64(record.keyLen)
			valueEnd64 := uint64(record.valueOff) + uint64(record.valueLen)
			if record.keyLen == 0 || record.valueLen == 0 ||
				keyEnd64 > uint64(len(overlay.arena)) ||
				record.valueOff != uint32(keyEnd64) ||
				valueEnd64 > uint64(len(overlay.arena)) {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			keyEnd := uint32(keyEnd64)
			valueEnd := uint32(valueEnd64)
			rowKey := overlay.arena[record.keyOffset:keyEnd:keyEnd]
			if key != nil && bytes.Compare(rowKey, key) >= 0 {
				return nil
			}
			records = records[1:]
			if !rawKeyWithinBounds(rowKey, lower, upper, lowerExclusive) {
				continue
			}
			if err := emit(record.slot, rowKey, overlay.arena[record.valueOff:valueEnd:valueEnd]); err != nil {
				return err
			}
		}
		return nil
	}
	if fromLeaf[0]|fromLeaf[1]|fromLeaf[2]|fromLeaf[3] == 0 {
		return scratch, waiting(nil)
	}
	scratch, err = stripe.VisitSelectedPostingRows(
		fromLeaf, scratch,
		func(slot uint8, key, value []byte, overflow bool) error {
			if len(records) != 0 {
				if err := waiting(key); err != nil {
					return err
				}
			}
			if !rawKeyWithinBounds(key, lower, upper, lowerExclusive) {
				return nil
			}
			if overflow {
				resolved, err := s.collection.appendPrimaryOverflowValue(
					s.overflowScanValue[:0],
					storeio.DecodePrimaryOverflowRef(value), bounds,
				)
				if err != nil {
					return err
				}
				s.overflowScanValue = resolved
				value = resolved
			}
			return emit(slot, key, value)
		},
	)
	if err != nil {
		return scratch, err
	}
	return scratch, waiting(nil)
}
