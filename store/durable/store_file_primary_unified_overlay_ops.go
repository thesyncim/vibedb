package durable

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/pkg/storeio"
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
	if c != nil && IsTypedTuple(src) {
		if schema := c.TypedTupleSchema(); schema != nil {
			if err := schema.ValidateTuple(src); err != nil {
				return nil, err
			}
			return src, nil
		}
	}
	if c != nil && len(src) > 0 && src[0] == '{' {
		maxDepth := c.options.Table.IndexOptions.MaxDepth
		if maxDepth <= 0 {
			maxDepth = asciiCanonMaxDepth
		} else if maxDepth > asciiCanonMaxDepth {
			maxDepth = asciiCanonMaxDepth
		}
		if cap(c.primaryUnifiedCanonical) < len(src) {
			c.primaryUnifiedCanonical = make([]byte, 0, len(src))
		}
		out, isCanon, ok := tryCanonicalizeASCIIObject(
			c.primaryUnifiedCanonical[:0], src, maxDepth,
		)
		if ok {
			if isCanon {
				return src, nil
			}
			c.primaryUnifiedCanonical = out
			return out, nil
		}
	}
	return c.canonicalPrimaryMutationValueSlow(src)
}

func (c *Table) canonicalPrimaryMutationValueSlow(src []byte) ([]byte, error) {
	estimate := max(64, len(src)/8+8)
	if cap(c.primaryUnifiedIndexScratch) < estimate {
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
	if c == nil || c.overlay() == nil ||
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

func (c *Table) tryPrimaryUnifiedOverlayPut(
	state *fileStoreState,
	route storeio.ResidentPrimaryRoute,
	lease *storeio.PageLease,
	key, src []byte,
	canonicalReady bool,
) (handled, created, pressure bool, err error) {
	return c.tryPrimaryUnifiedOverlayMutation(state, route, lease, key, src, canonicalReady, false)
}

func (c *Table) tryPrimaryUnifiedOverlayDelete(
	state *fileStoreState,
	route storeio.ResidentPrimaryRoute,
	lease *storeio.PageLease,
	key []byte,
) (handled, deleted, pressure bool, err error) {
	return c.tryPrimaryUnifiedOverlayMutation(state, route, lease, key, nil, false, true)
}

func (c *Table) resolvePrimaryOverlayTarget(
	overlay *primaryUnifiedOverlay,
	stripe *storeio.CompactPrimaryStripeView,
	stripeLen int,
	route storeio.ResidentPrimaryRoute,
	bInfo *primaryUnifiedOverlayBucketInfo,
	key []byte,
	isDelete, largeUnindexed bool,
	baseRank int,
	baseFound bool,
	baseSlot uint8,
) (
	disposition primaryUnifiedOverlayDisposition,
	previousWide bool,
	found bool,
	stableSlot uint8,
	oldLen int,
	oldRaw []byte,
	shortCircuit, pressure bool,
	err error,
) {
	current, disp, overlaySlot, prevWide := overlay.lookupPending(
		route.Bucket, route.Hash, key,
	)
	*bInfo = overlay.pendingBucketInfo(route.Bucket)
	disposition = disp
	previousWide = prevWide
	found = baseFound
	stableSlot = baseSlot
	switch disposition {
	case primaryUnifiedOverlayValue:
		found = true
		stableSlot = overlaySlot
		oldLen = len(current)
		oldRaw = current
	case primaryUnifiedOverlayDeleted:
		if isDelete {
			return disposition, previousWide, found, stableSlot, 0, nil, true, false, nil
		}
		found = false
		stableSlot = overlaySlot
	case primaryUnifiedOverlayMissing:
		if baseFound {
			if !largeUnindexed &&
				stripeLen == storeio.CommonPrimaryLeafWideSlots &&
				bInfo.active &&
				bInfo.insertSlots[baseSlot>>6]&(uint64(1)<<uint(baseSlot&63)) != 0 {
				return disposition, previousWide, found, stableSlot, 0, nil, false, true, nil
			}
			if _, overflow := stripe.OverflowRef(baseRank); overflow {
				return disposition, previousWide, found, stableSlot, 0, nil, false, false, nil
			}
			if c.primaryEpoch != nil ||
				(!isDelete && route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes) {
				var decoded bool
				c.overflowValueScratch, decoded = stripe.AppendValue(
					c.overflowValueScratch[:0], baseRank,
				)
				if !decoded {
					return disposition, previousWide, found, stableSlot, 0, nil, false, false, storeio.ErrCommonPrimaryLeafCorrupt
				}
				oldLen = len(c.overflowValueScratch)
				oldRaw = c.overflowValueScratch
			} else {
				var lenOK bool
				oldLen, lenOK = stripe.ValueLength(baseRank)
				if !lenOK {
					return disposition, previousWide, found, stableSlot, 0, nil, false, false, storeio.ErrCommonPrimaryLeafCorrupt
				}
			}
		} else if isDelete {
			return disposition, previousWide, found, stableSlot, 0, nil, true, false, nil
		}
	default:
		return disposition, previousWide, found, stableSlot, 0, nil, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if largeUnindexed && disposition == primaryUnifiedOverlayMissing {
		var slotOK bool
		stableSlot, slotOK = overlay.chooseLargeUnindexedSlot(route.Bucket, route.Hash)
		if !slotOK {
			return disposition, previousWide, found, stableSlot, 0, nil, false, true, nil
		}
	}
	return disposition, previousWide, found, stableSlot, oldLen, oldRaw, false, false, nil
}

func (c *Table) planPrimaryOverlayDelta(
	overlay *primaryUnifiedOverlay,
	stripe *storeio.CompactPrimaryStripeView,
	stripeLen, stripePayload int,
	route storeio.ResidentPrimaryRoute,
	bInfo *primaryUnifiedOverlayBucketInfo,
	disposition primaryUnifiedOverlayDisposition,
	key, src, oldRaw []byte,
	oldLen int,
	found, baseFound, largeUnindexed, canonicalReady, isDelete, run bool,
	stableSlot uint8,
) (
	canonical []byte,
	rawDelta, countDelta int,
	kind uint8,
	nextSlot uint8,
	leafWasEmpty, becomesEmpty, ok, pressure bool,
	err error,
) {
	pendingRaw, pendingRows := bInfo.rawBytes, bInfo.rows
	nextSlot = stableSlot
	if isDelete {
		rawDelta = -storeio.CommonPrimaryUnifiedInsertedTrivialBytes(key, oldLen)
		if rawDelta == 0 ||
			stripeLen+pendingRows-1 < 0 ||
			stripePayload+pendingRaw+rawDelta < 0 {
			return nil, 0, 0, 0, nextSlot, false, false, false, false, nil
		}
		return nil, rawDelta, -1, primaryUnifiedOverlayDelete, nextSlot, false, stripeLen+pendingRows-1 == 0, true, false, nil
	}
	var eligible bool
	canonical, eligible, err = c.canonicalPrimaryUnifiedOverlayValue(src, canonicalReady)
	if err != nil || !eligible {
		return nil, 0, 0, 0, nextSlot, false, false, false, false, err
	}
	full := route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes &&
		(!baseFound || disposition != primaryUnifiedOverlayMissing ||
			!bytes.Equal(canonical, oldRaw))
	if full && !run {
		return nil, 0, 0, 0, nextSlot, false, false, false, false, nil
	}
	leafWasEmpty = stripeLen+pendingRows == 0
	rawDelta = len(canonical) - oldLen
	if !found {
		countDelta = 1
		rawDelta = storeio.CommonPrimaryUnifiedInsertedTrivialBytes(key, len(canonical))
		if rawDelta == 0 {
			return nil, 0, 0, 0, nextSlot, false, false, false, false, storeio.ErrInvalidWrite
		}
		if disposition == primaryUnifiedOverlayMissing && !largeUnindexed {
			var slotOK bool
			nextSlot, slotOK = stripe.ChooseInsertSlotHashed(route.Hash, bInfo.insertSlots)
			if !slotOK {
				return nil, 0, 0, 0, nextSlot, false, false, false, false, nil
			}
		}
	}
	rowLimit := storeio.CommonPrimaryLeafWideSlots
	if largeUnindexed {
		rowLimit = storeio.CompactPrimaryStripeMaxRows
	}
	rows, payload := stripeLen+pendingRows+countDelta, stripePayload+pendingRaw+rawDelta
	if rows > rowLimit && !(run && largeUnindexed) {
		return nil, 0, 0, 0, nextSlot, false, false, false, false, nil
	}
	if full || rows > rowLimit || payload > runPayload {
		if !run || len(key)+len(canonical) > runPayload/2 {
			return nil, 0, 0, 0, nextSlot, false, false, false, false, nil
		}
		if !c.admitRunLocked(&overlay.runs, c.primaryRouter.Load(), route.Bucket, stripe,
			payload, pendingRows+countDelta, len(key)) {
			return nil, 0, 0, 0, nextSlot, false, false, false, overlay.hasPending(), nil
		}
	}
	return canonical, rawDelta, countDelta, primaryUnifiedOverlayPut, nextSlot, leafWasEmpty, false, true, false, nil
}

func (c *Table) tryPrimaryUnifiedOverlayMutation(
	state *fileStoreState,
	route storeio.ResidentPrimaryRoute,
	lease *storeio.PageLease,
	key, src []byte,
	canonicalReady, isDelete bool,
) (handled, changed, pressure bool, err error) {
	overlay := c.overlay()
	if overlay == nil ||
		storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return false, false, false, nil
	}
	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()
	run := !isDelete && c.canHoldRunLocked(state)
	overlay.inParts = c.waitsInPartsLocked(state)
	stripe, ok := lease.CompactPrimaryStripe(c.storeID, route.Bucket)
	if !ok {
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	stripeLen, stripePayload := stripe.Len(), stripe.EncodedPayloadBytes()
	baseRank, baseFound := stripe.FindKey(key)
	slotGeom := primarySlotGeometryMaintained(state.root)
	largeUnindexed := stripeLen > storeio.CommonPrimaryLeafWideSlots ||
		(!isDelete && !baseFound && stripeLen == storeio.CommonPrimaryLeafWideSlots && !slotGeom)
	if largeUnindexed && slotGeom {
		return false, false, false, nil
	}
	baseSlot, slotOK := uint8(0), largeUnindexed
	if !largeUnindexed {
		baseSlot, slotOK = stripe.PostingSlot(baseRank)
	}
	if baseFound && !slotOK {
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	var bInfo primaryUnifiedOverlayBucketInfo
	disposition, previousWide, found, stableSlot, oldLen, oldRaw, shortCircuit, targetPressure, err := c.resolvePrimaryOverlayTarget(
		overlay, &stripe, stripeLen, route, &bInfo, key, isDelete, largeUnindexed, baseRank, baseFound, baseSlot,
	)
	if err != nil || targetPressure || shortCircuit {
		return shortCircuit, false, targetPressure, err
	}
	canonical, rawDelta, countDelta, kind, stableSlot, leafWasEmpty, becomesEmpty, planOK, planPressure, err := c.planPrimaryOverlayDelta(
		overlay, &stripe, stripeLen, stripePayload, route, &bInfo, disposition,
		key, src, oldRaw, oldLen, found, baseFound, largeUnindexed, canonicalReady, isDelete, run, stableSlot,
	)
	if err != nil || planPressure || !planOK {
		return false, false, planPressure, err
	}
	if state.root.Generation >= fileLogicalCutGenerationMask {
		return false, false, false, storeio.ErrGenerationOrder
	}
	if !isDelete {
		if err := c.validatePrimaryUniquePut(canonical, found, route, stableSlot); err != nil {
			return false, false, false, err
		}
	}
	generation := state.root.Generation + 1
	if !c.primaryOverlayFoldFitsLocked(1) {
		return false, false, overlay.hasPending(), nil
	}
	prepared, err := overlay.prepareWithResolvedBucket(
		route.Bucket, route.Hash, generation, key, canonical,
		rawDelta, countDelta, kind, stableSlot,
		overlay.foldedLeafBytes(stripePayload, bInfo.waiting+int64(len(key)+len(canonical))),
		false, storeio.CommonPrimaryUnifiedScalarPatch{},
		true, previousWide, true, bInfo.slot, bInfo.found,
	)
	if err != nil {
		return false, false, overlay.hasPending(), nil
	}
	preparedExact, exactPressure, err := c.preparePrimaryExactUnifiedMutation(
		route, oldRaw, canonical, isDelete, found, stableSlot, stableSlot, generation,
	)
	if err != nil || exactPressure {
		return false, false, exactPressure, err
	}
	if isDelete && state.root.DocumentCount == 0 {
		c.unwindPrimaryExactPrepared(&preparedExact)
		return false, false, false, storeio.ErrInvalidWrite
	}
	nextRoot := state.root
	nextRoot.Generation = generation
	if isDelete {
		nextRoot.DocumentCount--
	} else if !found {
		nextRoot.DocumentCount++
	}
	held, err := c.journalOverlayMutationLocked(isDelete, key, canonical, nextRoot)
	if err != nil {
		c.unwindPrimaryExactPrepared(&preparedExact)
		return false, false, false, err
	}
	c.commitPrimaryUnifiedOverlayMutationLocked(
		overlay, prepared, preparedExact, route, state, nextRoot, held,
		isDelete, found, leafWasEmpty, becomesEmpty,
	)
	return true, isDelete || !found, false, nil
}

func (c *Table) commitPrimaryUnifiedOverlayMutationLocked(
	overlay *primaryUnifiedOverlay,
	prepared primaryUnifiedOverlayPrepared,
	preparedExact primaryExactPrepared,
	route storeio.ResidentPrimaryRoute,
	state *fileStoreState,
	nextRoot storeio.StateRoot,
	held heldWrite,
	isDelete, found, leafWasEmpty, becomesEmpty bool,
) {
	c.snapshotGate.Lock()
	c.beginReaderFence()
	overlay.publish(prepared)
	c.installPrimaryExactInRAMLocked(preparedExact)
	router := c.primaryRouter.Load()
	if isDelete {
		if becomesEmpty && router.MarkEmpty(route) {
			c.primaryEmptyLeaves.Add(1)
		}
	} else if !found && leafWasEmpty && router.ClearEmpty(route) {
		c.removePrimaryEmptyLeaf()
	}
	c.publishOverlayMutationLocked(held, 1, state, nextRoot)
	c.endReaderFence()
	c.snapshotGate.Unlock()
}

// preparePrimaryUnifiedOverlayParentsLocked converts the overlay's dirty
// bucket set into the parent-route descriptors the existing checkpoint
// materializer already knows how to rewrite. The leaf handle remains the
// durable base; the materializer detects the dirty bucket and encodes its
// merged compact VCS1 image directly into the transaction.
//
// A limit other than 0 stops at the bucket whose reserved bytes reach it.
func (c *Table) preparePrimaryUnifiedOverlayParentsLocked(
	state *fileStoreState, limit uint64,
) error {
	overlay := c.overlay()
	if overlay == nil || !overlay.hasPending() {
		return nil
	}
	if overlay.runs.count != 0 {
		return c.flushWaitingRunsLocked()
	}
	leaves, err := overlay.appendWaitingLeaves(c.waitingLeaves[:0])
	c.waitingLeaves = leaves
	if err != nil {
		return err
	}
	router := c.primaryRouter.Load()
	if router == nil || router.Generation() != state.root.Generation {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	// With no previously staged parents the distinct bucket count is the
	// exact reservation. Mixed batches can overlap and still admit per key.
	if limit != 0 {
		leaves = overlay.firstLeaves(leaves, limit)
	}
	if len(c.primaryPendingParents) == 0 && !c.reservePrimaryParents(len(leaves)) {
		return storeio.ErrCheckpointRequired
	}
	for _, leaf := range leaves {
		if c.primaryPendingParentIndex(leaf.bucket) >= 0 {
			continue
		}
		if !c.reservePrimaryParents(len(c.primaryPendingParents) + 1) {
			return storeio.ErrCheckpointRequired
		}
		resident, ok := router.Route(leaf.key)
		if !ok || resident.Bucket != leaf.bucket {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		var path filePrimaryMutationPath
		if err := c.acquirePrimaryRoutingPath(
			&path, state, leaf.key, resident,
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
		c.writerCut.Store(cut)
		c.logicalCut.Store(cut)
		return
	}
	c.pageValidator.update(state)
	c.publishFileState(state)
}

const asciiCanonMaxDepth = 4

// tryCanonicalizeASCIIObject delegates to storeio.AppendFastCanonicalASCII.
func tryCanonicalizeASCIIObject(dst, src []byte, maxDepth int) (out []byte, isCanon, ok bool) {
	return storeio.AppendFastCanonicalASCII(dst, src, maxDepth)
}

func validateASCIINumber(src []byte, pos int) (int, bool) {
	return storeio.ScanASCIINumber(src, pos)
}
