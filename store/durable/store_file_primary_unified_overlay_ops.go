package durable

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// canonicalPrimaryMutationValue returns the one logical representation exposed
// by compact VCS1 reads. It is shared by the overlay and exceptional structural
// lanes so an overflow row, reader-forced COW, or async mutation cannot retain
// a different byte spelling from the ordinary inline fast path.
func (c *Table) canonicalPrimaryMutationValue(src []byte) ([]byte, error) {
	if c != nil && c.options.OpaqueValues {
		return src, nil
	}
	estimate := max(64, len(src)/8+8)
	for cap(c.primaryUnifiedIndexScratch) < estimate {
		c.primaryUnifiedIndexScratch = make([]vibejson.IndexEntry, 0, estimate)
	}
	var index vibejson.Index
	for {
		var err error
		index, err = vibejson.BuildIndexOptions(
			src, c.primaryUnifiedIndexScratch[:cap(c.primaryUnifiedIndexScratch)],
			c.options.Table.IndexOptions,
		)
		if !errors.Is(err, document.ErrIndexFull) {
			if err != nil {
				return nil, err
			}
			break
		}
		estimate = 2 * cap(c.primaryUnifiedIndexScratch)
		c.primaryUnifiedIndexScratch = make([]vibejson.IndexEntry, 0, estimate)
	}
	c.primaryUnifiedIndexScratch = index.Entries
	if storeio.IndexIsCanonical(index, &c.primaryUnifiedCanonicalWS) {
		return src, nil
	}
	if cap(c.primaryUnifiedCanonical) < len(src) {
		c.primaryUnifiedCanonical = make([]byte, 0, len(src))
	}
	canonicalScratch := c.primaryUnifiedCanonical[:0]
	out, err := storeio.AppendCanonicalIndexed(
		canonicalScratch, index,
		&c.primaryUnifiedCanonicalWS,
	)
	if err != nil {
		return nil, err
	}
	c.primaryUnifiedCanonical = out
	return out, nil
}

// canonicalPrimaryUnifiedOverlayValue applies the overlay's bounded inline
// admission. canonicalReady is the schemaless Put fast path's proof that src
// already came from canonicalPrimaryMutationValue; schema tables retain
// the old late-canonicalization path. Tape-dense or overflow values decline to
// the structural lane without repeating a parse for canonical-ready input.
func (c *Table) canonicalPrimaryUnifiedOverlayValue(
	src []byte, canonicalReady bool,
) ([]byte, bool, error) {
	if c == nil || c.primaryUnifiedOverlay == nil ||
		len(src) > c.options.InlineValueBytes {
		return nil, false, nil
	}
	if canonicalReady {
		return src, true, nil
	}
	canonical, err := c.canonicalPrimaryMutationValue(src)
	if err != nil {
		return nil, false, err
	}
	if len(canonical) > c.options.InlineValueBytes {
		return nil, false, nil
	}
	return canonical, true, nil
}

// tryPrimaryUnifiedOverlayPut publishes one inline compact-stripe insert or
// replacement as a bounded delta record.
//
// pressure asks the caller to checkpoint and retry; handled means the logical
// mutation is already published.
func (c *Table) tryPrimaryUnifiedOverlayPut(
	state *fileStoreState,
	route storeio.ResidentPrimaryRoute,
	lease *storeio.PageLease,
	key, src []byte,
	canonicalReady bool,
) (handled, created, pressure bool, err error) {
	overlay := c.primaryUnifiedOverlay
	if overlay == nil ||
		storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return false, false, false, nil
	}
	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, route.Bucket,
	)
	if !ok {
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	baseRank, baseFound := stripe.FindKey(key)
	largeUnindexed := stripe.Len() > storeio.CommonPrimaryLeafWideSlots ||
		!baseFound && stripe.Len() == storeio.CommonPrimaryLeafWideSlots &&
			!primarySlotGeometryMaintained(state.root)
	if largeUnindexed && primarySlotGeometryMaintained(state.root) {
		return false, false, false, nil
	}
	baseSlot, slotOK := uint8(0), largeUnindexed
	if !largeUnindexed {
		baseSlot, slotOK = stripe.PostingSlot(baseRank)
	}
	if baseFound && !slotOK {
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	current, disposition, overlaySlot, previousWide := overlay.lookupWithWide(
		route.Bucket, route.Hash, key, state.root.Generation,
	)
	bInfo := overlay.pendingBucketInfo(route.Bucket)
	found := baseFound
	stableSlot := baseSlot
	oldLen := 0
	var oldRaw []byte
	switch disposition {
	case primaryUnifiedOverlayValue:
		found = true
		stableSlot = overlaySlot
		oldLen = len(current)
		oldRaw = current
	case primaryUnifiedOverlayDeleted:
		found = false
		stableSlot = overlaySlot
	case primaryUnifiedOverlayMissing:
		if baseFound {
			if !largeUnindexed &&
				stripe.Len() == storeio.CommonPrimaryLeafWideSlots &&
				bInfo.active &&
				bInfo.insertSlots[baseSlot>>6]&(uint64(1)<<uint(baseSlot&63)) != 0 {
				return false, false, true, nil
			}
			if _, overflow := stripe.OverflowRef(baseRank); overflow {
				return false, false, false, nil
			}
			var decoded bool
			c.overflowValueScratch, decoded = stripe.AppendValue(
				c.overflowValueScratch[:0], baseRank,
			)
			if !decoded {
				return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			oldLen = len(c.overflowValueScratch)
			oldRaw = c.overflowValueScratch
		}
	default:
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if largeUnindexed && disposition == primaryUnifiedOverlayMissing {
		stableSlot, slotOK = overlay.chooseLargeUnindexedSlot(
			route.Bucket, route.Hash,
		)
		if !slotOK {
			return false, false, true, nil
		}
	}
	// The leaf header carries its exact no-compression envelope. Accumulating
	// each pending mutation's exact delta lets growing values and inserts stay
	// on the O(document) lane whenever an all-trivial fold remains bounded.
	canonical, eligible, err :=
		c.canonicalPrimaryUnifiedOverlayValue(src, canonicalReady)
	if err != nil || !eligible {
		return false, false, false, err
	}
	// The maximum physical extent cannot absorb an adverse change in compact
	// stream or dictionary encoding. Only a byte-identical immutable-base Put is
	// provably safe there. Route every other Put through the exact COW encoder
	// while this bucket has no pending delta; it can return the structural split
	// signal immediately instead of leaving Flush with an unsplittable overlay.
	if route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes &&
		(!baseFound || disposition != primaryUnifiedOverlayMissing ||
			!bytes.Equal(canonical, oldRaw)) {
		return false, false, false, nil
	}
	pendingRaw, pendingRows := bInfo.rawBytes, bInfo.rows
	leafWasEmpty := stripe.Len()+pendingRows == 0
	countDelta := 0
	rawDelta := len(canonical) - oldLen
	if !found {
		countDelta = 1
		rawDelta = storeio.CommonPrimaryUnifiedInsertedTrivialBytes(
			key, len(canonical),
		)
		if rawDelta == 0 {
			return false, false, false, storeio.ErrInvalidWrite
		}
		if disposition == primaryUnifiedOverlayMissing && !largeUnindexed {
			var slotOK bool
			stableSlot, slotOK = stripe.ChooseInsertSlotHashed(
				route.Hash, bInfo.insertSlots,
			)
			if !slotOK {
				return false, false, false, nil
			}
		}
	}
	rowLimit := storeio.CommonPrimaryLeafWideSlots
	if largeUnindexed {
		rowLimit = storeio.CompactPrimaryStripeMaxRows
	}
	if stripe.Len()+pendingRows+countDelta > rowLimit ||
		stripe.EncodedPayloadBytes()+pendingRaw+rawDelta >
			storeio.CommonPrimaryLeafMaxExtentBytes-storeio.PageHeaderSize-storeio.PageTrailerSize {
		return false, false, false, nil
	}
	if state.root.Generation >= fileLogicalCutGenerationMask {
		return false, false, false, storeio.ErrGenerationOrder
	}
	if err := c.validatePrimaryUniquePut(
		canonical, found, route, stableSlot,
	); err != nil {
		return false, false, false, err
	}
	generation := state.root.Generation + 1
	if !c.primaryOverlayFoldFitsLocked(1) {
		return false, false, overlay.hasPending(), nil
	}
	prepared, err := overlay.prepareWithResolvedBucket(
		route.Bucket, route.Hash, generation, key, canonical,
		rawDelta, countDelta, primaryUnifiedOverlayPut, stableSlot,
		overlay.maxLeafBytes, true,
		storeio.CommonPrimaryUnifiedScalarPatch{},
		true, previousWide,
		true, bInfo.slot, bInfo.found,
	)
	if err != nil {
		if !overlay.hasPending() {
			// Folded records may still be pinned by an old epoch reader. The
			// generation-aware lookup above makes them irrelevant to the current
			// base, so use the structural mutation lane rather than spinning on
			// an arena that cannot yet recycle.
			return false, false, false, nil
		}
		return false, false, true, nil
	}
	preparedExact, exactPressure, err :=
		c.preparePrimaryExactUnifiedMutation(
			route, oldRaw, canonical, false, found,
			stableSlot, stableSlot, generation,
		)
	if err != nil {
		return false, false, false, err
	}
	if exactPressure {
		return false, false, true, nil
	}
	// The journal-backed synchronous lane must make the canonical spelling
	// durable before the record becomes reader-visible. Buffered-visible adds
	// its grouped journal record after this function returns, exactly like the
	// existing COW publication.
	if err := c.journalBeforePublishLocked(
		false, generation, key, canonical,
	); err != nil {
		c.unwindPrimaryExactPrepared(&preparedExact)
		return false, false, false, err
	}
	nextRoot := state.root
	nextRoot.Generation = generation
	if !found {
		nextRoot.DocumentCount++
	}
	nextState, cut := c.prepareOverlayPublication(state, nextRoot)

	c.snapshotGate.Lock()
	c.beginReaderFence()
	overlay.publish(prepared)
	c.installPrimaryExactResidentLocked(preparedExact)
	router := c.primaryRouter.Load()
	router.AdvanceGeneration(generation)
	if !found && leafWasEmpty && router.ClearEmpty(route) {
		c.removePrimaryEmptyLeaf()
	}
	c.publishOverlayState(nextState, cut, generation)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	return true, !found, false, nil
}

// tryPrimaryUnifiedOverlayDelete publishes a compact-stripe tombstone as one
// bounded delta record.
func (c *Table) tryPrimaryUnifiedOverlayDelete(
	state *fileStoreState,
	route storeio.ResidentPrimaryRoute,
	lease *storeio.PageLease,
	key []byte,
) (handled, deleted, pressure bool, err error) {
	overlay := c.primaryUnifiedOverlay
	if overlay == nil ||
		storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return false, false, false, nil
	}
	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, route.Bucket,
	)
	if !ok {
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	largeUnindexed := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
	if largeUnindexed && primarySlotGeometryMaintained(state.root) {
		return false, false, false, nil
	}
	baseRank, baseFound := stripe.FindKey(key)
	baseSlot, slotOK := uint8(0), largeUnindexed
	if !largeUnindexed {
		baseSlot, slotOK = stripe.PostingSlot(baseRank)
	}
	if baseFound && !slotOK {
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	current, disposition, overlaySlot, previousWide := overlay.lookupWithWide(
		route.Bucket, route.Hash, key, state.root.Generation,
	)
	bInfo := overlay.pendingBucketInfo(route.Bucket)
	stableSlot := baseSlot
	oldLen := 0
	var oldRaw []byte
	switch disposition {
	case primaryUnifiedOverlayValue:
		stableSlot = overlaySlot
		oldLen = len(current)
		oldRaw = current
	case primaryUnifiedOverlayDeleted:
		return true, false, false, nil
	case primaryUnifiedOverlayMissing:
		if !baseFound {
			return true, false, false, nil
		}
		if !largeUnindexed &&
			stripe.Len() == storeio.CommonPrimaryLeafWideSlots &&
			bInfo.active &&
			bInfo.insertSlots[baseSlot>>6]&(uint64(1)<<uint(baseSlot&63)) != 0 {
			return false, false, true, nil
		}
		if _, overflow := stripe.OverflowRef(baseRank); overflow {
			return false, false, false, nil
		}
		var decoded bool
		c.overflowValueScratch, decoded = stripe.AppendValue(
			c.overflowValueScratch[:0], baseRank,
		)
		if !decoded {
			return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		oldLen = len(c.overflowValueScratch)
		oldRaw = c.overflowValueScratch
	default:
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if largeUnindexed && disposition == primaryUnifiedOverlayMissing {
		stableSlot, slotOK = overlay.chooseLargeUnindexedSlot(
			route.Bucket, route.Hash,
		)
		if !slotOK {
			return false, false, true, nil
		}
	}
	pendingRaw, pendingRows := bInfo.rawBytes, bInfo.rows
	rawDelta := -storeio.CommonPrimaryUnifiedInsertedTrivialBytes(key, oldLen)
	if rawDelta == 0 ||
		stripe.Len()+pendingRows-1 < 0 ||
		stripe.EncodedPayloadBytes()+pendingRaw+rawDelta < 0 {
		return false, false, false, nil
	}
	becomesEmpty := stripe.Len()+pendingRows-1 == 0
	if state.root.Generation >= fileLogicalCutGenerationMask {
		return false, false, false, storeio.ErrGenerationOrder
	}
	generation := state.root.Generation + 1
	if !c.primaryOverlayFoldFitsLocked(1) {
		return false, false, overlay.hasPending(), nil
	}
	prepared, err := overlay.prepareWithResolvedBucket(
		route.Bucket, route.Hash, generation, key, nil,
		rawDelta, -1, primaryUnifiedOverlayDelete, stableSlot,
		overlay.maxLeafBytes, true,
		storeio.CommonPrimaryUnifiedScalarPatch{},
		true, previousWide,
		true, bInfo.slot, bInfo.found,
	)
	if err != nil {
		if !overlay.hasPending() {
			return false, false, false, nil
		}
		return false, false, true, nil
	}
	preparedExact, exactPressure, err :=
		c.preparePrimaryExactUnifiedMutation(
			route, oldRaw, nil, true, true,
			stableSlot, stableSlot, generation,
		)
	if err != nil {
		return false, false, false, err
	}
	if exactPressure {
		return false, false, true, nil
	}
	if state.root.DocumentCount == 0 {
		c.unwindPrimaryExactPrepared(&preparedExact)
		return false, false, false, storeio.ErrInvalidWrite
	}
	if err := c.journalBeforePublishLocked(
		true, generation, key, nil,
	); err != nil {
		c.unwindPrimaryExactPrepared(&preparedExact)
		return false, false, false, err
	}
	nextRoot := state.root
	nextRoot.Generation = generation
	nextRoot.DocumentCount--
	nextState, cut := c.prepareOverlayPublication(state, nextRoot)

	c.snapshotGate.Lock()
	c.beginReaderFence()
	overlay.publish(prepared)
	c.installPrimaryExactResidentLocked(preparedExact)
	router := c.primaryRouter.Load()
	router.AdvanceGeneration(generation)
	if becomesEmpty && router.MarkEmpty(route) {
		c.primaryEmptyLeaves.Add(1)
	}
	c.publishOverlayState(nextState, cut, generation)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	return true, true, false, nil
}

// preparePrimaryUnifiedOverlayParentsLocked converts the overlay's dirty
// bucket set into the parent-route descriptors the existing checkpoint
// materializer already knows how to rewrite. The leaf handle remains the
// durable base; the materializer detects the dirty bucket and encodes its
// merged compact VCS1 image directly into the transaction.
func (c *Table) preparePrimaryUnifiedOverlayParentsLocked(
	state *fileStoreState,
) error {
	overlay := c.primaryUnifiedOverlay
	if overlay == nil || !overlay.hasPending() {
		return nil
	}
	var buckets [primaryUnifiedOverlayBuckets]storeio.BucketID
	var keys [primaryUnifiedOverlayBuckets][]byte
	count, err := overlay.pendingBuckets(&buckets, &keys)
	if err != nil {
		return err
	}
	router := c.primaryRouter.Load()
	if router == nil || router.Generation() != state.root.Generation {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	// With no previously staged parents the distinct bucket count is the
	// exact reservation. Mixed batches can overlap and still admit per key.
	if len(c.primaryPendingParents) == 0 && !c.reservePrimaryParents(count) {
		return storeio.ErrCheckpointRequired
	}
	for i := 0; i < count; i++ {
		if c.primaryPendingParentIndex(buckets[i]) >= 0 {
			continue
		}
		if !c.reservePrimaryParents(len(c.primaryPendingParents) + 1) {
			return storeio.ErrCheckpointRequired
		}
		resident, ok := router.Route(keys[i])
		if !ok || resident.Bucket != buckets[i] {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		var path filePrimaryMutationPath
		if err := c.acquirePrimaryRoutingPath(
			&path, state, keys[i], resident,
		); err != nil {
			return err
		}
		pending := filePrimaryPendingParentFromPath(resident, &path)
		pending.volatileRef = resident.Ref
		path.Release()
		c.primaryPendingParents = append(c.primaryPendingParents, pending)
		c.primaryPendingParentsNonEmpty.Store(true)
	}
	return nil
}

// A journal sync protects the overlay before publication. Keep the physical
// base immutable and pack the cumulative count difference with the generation.
// When either field overflows, publish the complete logical root instead.
func (c *Table) prepareOverlayPublication(state *fileStoreState, root storeio.StateRoot) (*fileStoreState, uint64) {
	if c.useSyncPointCut() {
		base := c.state.Load().root.DocumentCount
		delta := int(root.DocumentCount - base)
		if count, ok := fileLogicalDocumentCount(base, delta); ok && count == root.DocumentCount {
			if cut, ok := packFileLogicalCut(root.Generation, delta); ok {
				return nil, cut
			}
		}
	}
	return c.nextFileState(root, state.fileEnd, state.freeHead), 0
}

// Called under snapshotGate and the reader fence after the router and indexes agree.
func (c *Table) publishOverlayState(state *fileStoreState, cut, generation uint64) {
	if state == nil {
		c.pageValidator.advanceGeneration(generation)
		c.logicalCut.Store(cut)
		return
	}
	c.pageValidator.update(state)
	c.publishFileState(state)
}
