package durable

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// repartitionPrimaryForExactIndexOwnedLocked converts scan-oriented unindexed
// stripes into the exact index's 256-slot geometry. The caller holds writer on
// entry and return, but each slice releases it before cancellation checks and
// does at most onlineIndexRouteCheckBudget leaf checks and one structural
// partition. The pass walks forward by key, not by rank: a partition or a
// concurrent split replaces the routing vector and shifts every later rank,
// but the keys already verified stay behind the cursor, so the pass finishes
// after one visit per leaf plus one per partition at any write rate.
func (c *Table) repartitionPrimaryForExactIndexOwnedLocked(
	ctx context.Context,
	owner indexDDLOwner,
) error {
	// cursor is the lower fence of the first leaf not yet verified; nil is
	// the table floor.
	var cursor []byte
	for {
		owner.unlock(c)
		err := ctx.Err()
		owner.lock(c)
		if err != nil {
			return err
		}
		if c.closed {
			return ErrClosed
		}
		if err := owner.admit(c); err != nil {
			return err
		}
		router := c.primaryRouter.Load()
		if router == nil {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		rank := 0
		if cursor != nil {
			route, ok := router.Route(cursor)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			rank = route.Rank()
		}
		var splitKey []byte
		for checked := 0; rank < router.Len() && checked < onlineIndexRouteCheckBudget; checked++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			lease, err := router.AcquireLeaf(c.cache, route)
			if err != nil {
				return err
			}
			stripe, admitted := storeio.AdmittedCachedCompactPrimaryStripe(
				lease.Header(), lease.Payload(), c.storeID, route.Bucket,
			)
			if !admitted {
				lease.Release()
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			if stripe.Len() > storeio.CommonPrimaryLeafWideSlots {
				var keyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
				key, decoded := stripe.AppendKey(
					keyScratch[:0], stripe.Len()/2,
				)
				if !decoded {
					lease.Release()
					return storeio.ErrCommonPrimaryLeafCorrupt
				}
				splitKey = append(splitKey, key...)
				lease.Release()
				break
			}
			lease.Release()
			upper, more := router.UpperFence(route)
			if !more {
				return nil
			}
			cursor = append(cursor[:0], upper...)
			rank++
		}
		if splitKey == nil {
			if rank >= router.Len() {
				return nil
			}
			continue
		}
		// The cursor stays at the partitioned stripe's lower fence: its first
		// part keeps that fence, and a partial partition is revisited.
		if err := owner.checkpointIfDue(c); err != nil {
			return err
		}
		handled, err := c.partitionPrimaryTabletForIndex(splitKey)
		if err == nil && !handled {
			err = c.partitionPrimaryLeafForIndex(splitKey)
		}
		if err != nil {
			if err = owner.relieve(c, err); err != nil {
				return err
			}
		}
	}
}

func (c *Table) recycleUnpublishedOnlineEpochLocked(
	epoch *primaryExactEpoch,
) {
	c.returnPrimaryExactEpochLocked(epoch)
}

func onlineIndexInfo(definition store.IndexDefinition) store.IndexInfo {
	info := store.IndexInfo{
		Name: definition.Name, Kind: store.IndexExact, State: store.IndexReady,
		Unique:      definition.Unique,
		TotalChunks: 1, CoveredChunks: 1,
		ColumnCount: uint8(len(definition.Paths)),
	}
	copy(info.Columns[:], definition.Paths)
	return info
}

func exactIndexID(indexes []*store.ExactIndex, target *store.ExactIndex) int {
	for indexID, exact := range indexes {
		if exactIndexSpecsEqual(exact, target) {
			return indexID
		}
	}
	return -1
}

func exactIndexSpecsEqual(a, b *store.ExactIndex) bool {
	if a == nil || b == nil || a.N != b.N {
		return false
	}
	for i := 0; i < int(a.N); i++ {
		if a.Specs[i] != b.Specs[i] {
			return false
		}
	}
	return true
}

func (b *onlineIndexBuild) reconcileOneLocked(
	c *Table,
) (bool, error) {
	if c.closed {
		return false, ErrClosed
	}
	state := c.state.Load()
	router := c.primaryRouter.Load()
	if router == nil {
		return false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	checked := 0
	for b.nextRank < router.Len() &&
		checked < onlineIndexRouteCheckBudget {
		route, ok := router.RouteAtRank(b.nextRank)
		if !ok {
			return false, storeio.ErrSegmentedTabletRouterCorrupt
		}
		b.nextRank++
		checked++
		overlayVersion := c.overlay().bucketVersion(
			route.Bucket, state.root.Generation,
		)
		if previous, exists := b.buckets[route.Bucket]; exists &&
			previous.ref == route.Ref &&
			previous.overlayVersion == overlayVersion {
			continue
		}
		bucket, err := b.scanBucket(c, state, router, route)
		if err == errOnlineIndexWideBucket {
			// The split replaces the routing vector; the pass continues from
			// the same rank over the new vector.
			b.nextRank--
			return false, c.partitionPrimaryLeafForIndex(b.scratch.splitKey)
		}
		if err != nil {
			return false, err
		}
		b.buckets[route.Bucket] = bucket
		return false, nil
	}
	if b.nextRank < router.Len() {
		return false, nil
	}
	b.nextRank = 0
	if len(b.buckets) != router.Len() {
		present := make(map[storeio.BucketID]struct{}, router.Len())
		for rank := 0; rank < router.Len(); rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return false, storeio.ErrSegmentedTabletRouterCorrupt
			}
			present[route.Bucket] = struct{}{}
		}
		for bucketID := range b.buckets {
			if _, ok := present[bucketID]; !ok {
				delete(b.buckets, bucketID)
			}
		}
	}
	return true, nil
}

func (b *onlineIndexBuild) scanBucket(
	c *Table,
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	route storeio.ResidentPrimaryRoute,
) (onlineIndexBucket, error) {
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return onlineIndexBucket{}, err
	}
	defer lease.Release()
	return b.scanLeaf(c, state, &lease, route, c.overlay(), &b.scratch)
}

// scanLeaf derives the terms of a leaf and of its rows in overlay, which is nil
// when none wait. It then needs no writer.
func (b *onlineIndexBuild) scanLeaf(
	c *Table, state *fileStoreState, lease *storeio.PageLease, route storeio.ResidentPrimaryRoute,
	overlay *primaryUnifiedOverlay, work *onlineIndexScratch,
) (bucket onlineIndexBucket, err error) {
	bucket.ref = route.Ref
	if overlay != nil {
		bucket.overlayVersion = overlay.bucketVersion(route.Bucket, state.root.Generation)
	}
	work.reset()
	var (
		components [store.MaxIndexColumns]storeio.IndexTermComponent
		canonical  [storeio.IndexTermMaxKeyBytes]byte
		overflow   = work.overflow[:0]
		scratch    = work.value[:0]
	)
	defer func() {
		work.overflow = overflow[:0]
		work.value = scratch[:0]
	}()
	bounds := c.primaryLeafBounds(state)
	visit := func(slot uint8, raw []byte, outOfLine bool) error {
		if outOfLine {
			var resolveErr error
			overflow, resolveErr = c.appendPrimaryOverflowValue(
				overflow[:0],
				storeio.DecodePrimaryOverflowRef(raw), bounds,
			)
			if resolveErr != nil {
				return resolveErr
			}
			raw = overflow
		}
		quadrant := slot >> 6
		bit := uint64(1) << uint(slot&63)
		bucket.live[quadrant] |= bit
		key, present, termErr := appendOnlineIndexDocumentTerm(
			canonical[:0], components[:], b.exact, c.TypedTupleSchema(), raw, b.unique,
		)
		if termErr != nil || !present {
			return termErr
		}
		work.add(key, slot)
		return nil
	}
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), state.root.StoreID, route.Bucket,
	)
	if !ok {
		return onlineIndexBucket{}, storeio.ErrPrimaryExactIndexCorrupt
	}
	if stripe.Len() > storeio.CommonPrimaryLeafWideSlots {
		// Writes to a table without exact indexes may grow stripes past the
		// 256-slot geometry postings address. The caller splits this one
		// under the writer and rescans its halves.
		var keyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
		key, decoded := stripe.AppendKey(keyScratch[:0], stripe.Len()/2)
		if !decoded {
			return onlineIndexBucket{}, storeio.ErrCommonPrimaryLeafCorrupt
		}
		work.splitKey = append(work.splitKey[:0], key...)
		return onlineIndexBucket{}, errOnlineIndexWideBucket
	}
	var overlayIndexes [storeio.CommonPrimaryLeafWideSlots]uint32
	if overlay == nil {
		if done, err := b.scanColumns(&stripe, &bucket.live, work); err != nil {
			return onlineIndexBucket{}, err
		} else if done {
			bucket.postings, bucket.keys = work.postings()
			return bucket, nil
		}
		work.reset()
		bucket.live = [4]uint64{}
	}
	overlayCount := 0
	if overlay != nil {
		var overlayErr error
		overlayCount, overlayErr = overlay.latestBucketRecords(
			&overlayIndexes, route.Bucket, state.root.Generation,
		)
		if overlayErr != nil {
			return onlineIndexBucket{}, errors.Join(
				storeio.ErrPrimaryExactIndexCorrupt, overlayErr,
			)
		}
	}
	baseRank, overlayAt := 0, 0
	var keyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
	for baseRank < stripe.Len() || overlayAt < overlayCount {
		var baseKey, baseValue []byte
		baseOverflow := false
		if baseRank < stripe.Len() {
			var valueOK bool
			if overlayAt < overlayCount {
				var keyOK bool
				baseKey, keyOK = stripe.AppendKey(keyScratch[:0], baseRank)
				if !keyOK {
					return onlineIndexBucket{},
						storeio.ErrPrimaryExactIndexCorrupt
				}
			}
			baseValue, baseOverflow, valueOK = stripe.AppendRawValue(scratch[:0], baseRank)
			if !valueOK {
				return onlineIndexBucket{},
					storeio.ErrPrimaryExactIndexCorrupt
			}
			scratch = baseValue
		}
		var record *primaryUnifiedOverlayRecord
		var overlayKey []byte
		if overlayAt < overlayCount {
			record = &overlay.records[overlayIndexes[overlayAt]]
			keyEnd := record.keyOffset + uint32(record.keyLen)
			if keyEnd > uint32(len(overlay.arena)) {
				return onlineIndexBucket{},
					storeio.ErrPrimaryExactIndexCorrupt
			}
			overlayKey = overlay.arena[record.keyOffset:keyEnd:keyEnd]
		}
		order := 0
		switch {
		case baseRank >= stripe.Len():
			order = 1
		case overlayAt >= overlayCount:
			order = -1
		default:
			order = bytes.Compare(baseKey, overlayKey)
		}
		if order < 0 {
			slot, slotOK := stripe.PostingSlot(baseRank)
			if !slotOK {
				return onlineIndexBucket{}, storeio.ErrPrimaryExactIndexCorrupt
			}
			err = visit(slot, baseValue, baseOverflow)
			if err != nil {
				return onlineIndexBucket{}, err
			}
			baseRank++
			continue
		}
		if record.kind == primaryUnifiedOverlayPut {
			valueEnd := record.valueOff + record.valueLen
			if record.valueLen == 0 ||
				valueEnd > uint32(len(overlay.arena)) {
				return onlineIndexBucket{},
					storeio.ErrPrimaryExactIndexCorrupt
			}
			err = visit(
				record.slot,
				overlay.arena[record.valueOff:valueEnd:valueEnd],
				false,
			)
			if err != nil {
				return onlineIndexBucket{}, err
			}
		} else if record.kind != primaryUnifiedOverlayDelete {
			return onlineIndexBucket{}, storeio.ErrPrimaryExactIndexCorrupt
		}
		overlayAt++
		if order == 0 {
			baseRank++
		}
	}
	bucket.postings, bucket.keys = work.postings()
	return bucket, nil
}

func appendOnlineIndexDocumentTerm(
	dst []byte,
	components []storeio.IndexTermComponent,
	exact *store.ExactIndex,
	vrtSchema *TypedTupleSchema,
	raw []byte,
	unique bool,
) ([]byte, bool, error) {
	if vrtSchema != nil && IsTypedTuple(raw) {
		return appendVRT1ExactTermWithMode(dst, components, exact, vrtSchema, raw, false)
	}
	if !unique {
		return appendPrimaryExactDocumentTerm(dst, components, exact, raw)
	}
	prefixLen := 0
	stillPrefix := true
	for i := 0; i < int(exact.N); i++ {
		value, found, err := exact.Paths[i].GetRawTrusted(raw)
		if err != nil {
			return dst, false, err
		}
		if !found {
			stillPrefix = false
			continue
		}
		component, ok := primaryExactComponent(value)
		if !ok {
			return dst, false, fmt.Errorf(
				"%w: unique index path %q resolves to a container",
				store.ErrIndexScalar, exact.Specs[i],
			)
		}
		if stillPrefix {
			components[prefixLen] = component
			prefixLen++
		}
	}
	if prefixLen == 0 {
		return dst, false, nil
	}
	key, ok := storeio.AppendIndexTermKey(dst, components[:prefixLen])
	if !ok {
		return dst, false, fmt.Errorf(
			"%w: exact term exceeds ordered-primary bound",
			ErrPrimaryCutoverUnsupported,
		)
	}
	return key, true, nil
}

func (b *onlineIndexBuild) prepareResident(
	c *Table,
	currentIndexes []*store.ExactIndex,
	currentEpoch *primaryExactEpoch,
	candidate normalizedFileStoreOptions,
	targetID uint32,
	fresh *primaryExactEpoch,
) (primaryExactPrepared, error) {
	if fresh == nil {
		return primaryExactPrepared{}, storeio.ErrInvalidWrite
	}
	var live map[uint32]uint64
	if currentEpoch != nil && currentEpoch.live != nil {
		live = make(map[uint32]uint64, len(currentEpoch.live.slots))
		for at := range currentEpoch.live.slots {
			slot := &currentEpoch.live.slots[at]
			if slot.occupied && slot.word != 0 {
				live[slot.tileID] = slot.word
			}
		}
		for bucketID, bucket := range b.buckets {
			for quadrant, bits := range bucket.live {
				tileID := uint32(bucketID)<<2 | uint32(quadrant)
				if live[tileID] != bits {
					return primaryExactPrepared{},
						storeio.ErrPrimaryExactIndexCorrupt
				}
			}
		}
	} else {
		liveCount := 0
		for _, bucket := range b.buckets {
			for _, bits := range bucket.live {
				if bits != 0 {
					liveCount++
				}
			}
		}
		live = make(map[uint32]uint64, liveCount)
		for bucketID, bucket := range b.buckets {
			for quadrant, bits := range bucket.live {
				if bits == 0 {
					continue
				}
				tileID := uint32(bucketID)<<2 | uint32(quadrant)
				live[tileID] = bits
			}
		}
	}
	fresh.live = newPrimaryLiveTableWords(live)
	fresh.baseGen = 0
	for candidateID, candidateIndex := range candidate.indexes {
		if uint32(candidateID) == targetID {
			leaves, cutErr := b.cutLeaves(c, fresh, fresh.exact[candidateID].leaves[:0])
			if cutErr != nil {
				return primaryExactPrepared{}, cutErr
			}
			fresh.exact[candidateID].leaves = leaves
			continue
		}
		oldID := exactIndexID(
			currentIndexes, candidateIndex,
		)
		if oldID < 0 || currentEpoch == nil ||
			oldID >= len(currentEpoch.exact) {
			continue
		}
		old := &currentEpoch.exact[oldID]
		resident := &fresh.exact[candidateID]
		resident.leaves = resident.leaves[:0]
		for leafAt := range old.leaves {
			carried := old.leaves[leafAt]
			carried.view = carried.view.WithLive(fresh.live.lookup)
			resident.leaves = append(resident.leaves, carried)
		}
		resident.catalog = append(
			resident.catalog[:0], old.catalog...,
		)
	}
	return primaryExactPrepared{active: true, epoch: fresh}, nil
}
