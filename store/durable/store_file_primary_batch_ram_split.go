package durable

import (
	"bytes"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// maxOverlayRAMSplitsPerTablet bounds the number of volatile RAM-split
	// leaves allowed in a single tablet before flushing once to disk.
	// Kept below TabletLocalIdentityLocalCount (256) so an entire 4-phase
	// multi-writer insert burst stays in RAM without mid-burst flushes.
	maxOverlayRAMSplitsPerTablet = 224
)

// overlayRAMSplitTablet records the durable anchor coordinates and replaced
// durable leaf refs for one tablet that has volatile RAM-only split leaves
// coexisting with pending primaryUnifiedOverlay buckets.
type overlayRAMSplitTablet struct {
	tabletID       uint32
	sampleKey      []byte
	sampleResident storeio.ResidentPrimaryRoute
	retiredDurable []storeio.PageRef
}

type multiBucketRAMSplitMeta struct {
	bucket      storeio.BucketID
	hadOverlay  bool
	oldRef      storeio.PageRef
	oldDurable  bool
	leftOff     int
	leftLen     int
	rightBucket storeio.BucketID
	rightFloor  []byte
	rightOff    int
	rightLen    int
	basePage    []byte
	leftRef     storeio.PageRef
	rightRef    storeio.PageRef
}

type multiBucketRAMSplitStage struct {
	nextRouter         *storeio.ResidentPrimaryRouter
	nextFileEnd        uint64
	nextLogicalID      uint64
	nextDocumentCount  uint64
	documentCountDelta int
	tabletID           uint32
	sampleKey          []byte
	sampleResident     storeio.ResidentPrimaryRoute
	hasOverlay         bool
	filledEmpty        []storeio.ResidentPrimaryRoute
	splitBuckets       []storeio.BucketID
	hadOverlayMask     uint64
	retiredDurable     []storeio.PageRef
	retireVolatile     []storeio.PageRef
}

// stageMultiBucketRAMSplitLocked handles non-conditional sync-journal batches
// where one or more leaves overflow 256 rows while primaryUnifiedOverlay holds
// multiple dirty buckets (ovB > 1). Only overflowing leaves split into volatile
// RAM pages (via SplitLeaf or atomic ReplaceTablets); non-overflowing sibling
// leaves stay on primaryUnifiedOverlay in the same atomic generation. The
// durable root stays at G_base backed by the strict VJW WAL chain, avoiding
// preparePrimaryBatchTopology(), flushPendingForStructural(), and DB-file sync.
func (c *Table) stageMultiBucketRAMSplitLocked(
	batch *WriteBatch,
) (stagedPrimaryBatch, bool, error) {
	if c == nil || batch == nil || !c.canSplitIndexedOverlay() ||
		c.journalReplaying || c.isColumnar() || c.primaryTailSplit != nil ||
		c.primaryUnifiedOverlay == nil || c.cache == nil {
		return stagedPrimaryBatch{}, false, nil
	}
	if len(c.primaryPendingParents) != 0 ||
		len(c.primaryPendingOverflowRetire) != 0 ||
		len(c.primaryMutationAdmitted) != 0 ||
		len(c.batchPrimaryAdmitted) != 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) ||
		state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf ||
		state.root.Options&storeio.StateOptionTinIndexes != 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	if state.root.Generation == 0 || state.root.Generation >= uint64(1)<<48 {
		return stagedPrimaryBatch{}, false, nil
	}
	overlay := c.primaryUnifiedOverlay
	if overlay.nearFull() || overlay.waitingBytesExceeded() {
		return stagedPrimaryBatch{}, false, nil
	}
	base := c.primaryCheckpointBaseState()
	if base == nil {
		return stagedPrimaryBatch{}, false, nil
	}
	if c.packedLogicalCutPending() {
		if err := c.expandSyncCutLocked(); err != nil {
			return stagedPrimaryBatch{}, false, nil
		}
		state = c.state.Load()
		if state == nil || state.root.Generation == 0 || state.root.Generation >= uint64(1)<<48 {
			return stagedPrimaryBatch{}, false, nil
		}
	}
	router := c.primaryRouter.Load()
	if router == nil || router.Generation() != state.root.Generation {
		return stagedPrimaryBatch{}, false, nil
	}
	if err := c.planPrimaryBatch(state, batch); err != nil {
		return stagedPrimaryBatch{}, false, nil
	}
	// Reserving journal room can checkpoint, which advances the root and
	// rebases the journal past the generation planned here. Reserve before
	// building anything and let the caller plan again from the new root.
	if c.syncJournalLane() {
		if err := c.ensurePrimaryBatchJournalRoom(); err != nil {
			return stagedPrimaryBatch{}, false, nil
		}
		if c.state.Load() != state {
			return stagedPrimaryBatch{}, false, nil
		}
	}
	if len(c.batchPrimaryLeaves) == 0 || len(c.batchPrimaryLeaves) > indexedTailLimit ||
		len(c.batchPrimaryMutations) == 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	for i := range c.batchPrimaryMutations {
		m := &c.batchPrimaryMutations[i]
		if !m.remove && !c.primaryOverflowValueIsInline(len(m.value)) {
			return stagedPrimaryBatch{}, false, nil
		}
	}

	generation := state.root.Generation + 1
	maxPayload := storeio.CommonPrimaryLeafMaxExtentBytes -
		storeio.PageHeaderSize - storeio.PageTrailerSize

	// Classify every leaf touched by batch: overflowing leaves split in RAM;
	// non-overflowing sibling leaves stage directly into primaryUnifiedOverlay.
	var leafNeedsSplit [indexedTailLimit]bool
	var splitsN int
	var tabletID uint32
	hasTablet := false

	c.batchOverlayMutations = c.batchOverlayMutations[:0]
	c.batchOldRawArena = c.batchOldRawArena[:0]
	c.batchOverlayFilledEmpty = c.batchOverlayFilledEmpty[:0]
	siblingDocDelta := 0
	var siblingMutIndices [256]int
	siblingMutSlice := siblingMutIndices[:0]

	for li := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[li]
		lease, acquireErr := router.AcquireLeaf(c.cache, leaf.resident)
		if acquireErr != nil {
			return stagedPrimaryBatch{}, false, nil
		}
		if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		stripe, stripeOK := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), lease.Payload(), c.storeID, leaf.resident.Bucket,
		)
		if !stripeOK || stripe.HasOverflowRows() {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		pendingRaw, pendingRows := overlay.pendingBucketDeltas(leaf.resident.Bucket)
		// Count net inserts and row delta for this leaf before mutating overlay scratch.
		leafInserts := 0
		leafRowDelta := 0
		rawDelta := 0
		hasDelete := false
		for mi := leaf.mutationAt; mi < leaf.mutationEnd; mi++ {
			m := &c.batchPrimaryMutations[mi]
			if m.remove {
				hasDelete = true
				leafRowDelta--
				continue
			}
			_, baseFound := stripe.FindKey(m.key)
			curVal, disp, _ := overlay.lookupPending(leaf.resident.Bucket, m.resident.Hash, m.key)
			if disp == primaryUnifiedOverlayDeleted {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			if !baseFound && disp == primaryUnifiedOverlayMissing {
				leafInserts++
				leafRowDelta++
				rawDelta += storeio.CommonPrimaryUnifiedInsertedTrivialBytes(m.key, len(m.stored.Inline))
			} else if disp == primaryUnifiedOverlayValue {
				rawDelta += len(m.stored.Inline) - len(curVal)
			}
		}
		if stripe.Len()+pendingRows+leafInserts > storeio.CommonPrimaryLeafWideSlots &&
			!hasDelete &&
			leaf.resident.Ref.Length < storeio.CommonPrimaryLeafMaxExtentBytes {
			lease.Release()
			tid, _, ok := storeio.SplitTabletLocalIdentityBucket(uint32(leaf.resident.Bucket))
			if !ok {
				return stagedPrimaryBatch{}, false, nil
			}
			if !hasTablet {
				tabletID = tid
				hasTablet = true
			} else if tid != tabletID {
				// Multiple tablets overflowing simultaneously: let flush/topology handle.
				return stagedPrimaryBatch{}, false, nil
			}
			leafNeedsSplit[li] = true
			splitsN++
			continue
		}
		// Non-overflowing sibling leaf: stage ordinary overlay mutations so we
		// never rewrite compact leaves for tiny sibling writes.
		if leafRowDelta < 0 && stripe.Len()+pendingRows+leafRowDelta <= 0 {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		if stripe.EncodedPayloadBytes()+pendingRaw+rawDelta > maxPayload ||
			stripe.Len()+pendingRows+leafInserts > storeio.CommonPrimaryLeafWideSlots {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		occupied := overlay.pendingInsertSlots(leaf.resident.Bucket)
		leafWasEmpty := stripe.Len()+pendingRows == 0
		filledEmpty := false
		insCount := 0
		for mi := leaf.mutationAt; mi < leaf.mutationEnd; mi++ {
			m := &c.batchPrimaryMutations[mi]
			rank, baseFound := stripe.FindKey(m.key)
			curVal, disp, ovSlot := overlay.lookupPending(leaf.resident.Bucket, m.resident.Hash, m.key)
			if m.remove {
				if disp == primaryUnifiedOverlayDeleted || (disp == primaryUnifiedOverlayMissing && !baseFound) {
					continue
				}
				var stableSlot uint8
				var oldRaw []byte
				switch disp {
				case primaryUnifiedOverlayValue:
					stableSlot = ovSlot
					oldRaw = curVal
				case primaryUnifiedOverlayMissing:
					var ok bool
					stableSlot, ok = stripe.PostingSlot(rank)
					if !ok || occupied[stableSlot>>6]&(uint64(1)<<uint(stableSlot&63)) != 0 {
						lease.Release()
						return stagedPrimaryBatch{}, false, nil
					}
					var dec bool
					c.overflowValueScratch, dec = stripe.AppendValue(c.overflowValueScratch[:0], rank)
					if !dec {
						lease.Release()
						return stagedPrimaryBatch{}, false, nil
					}
					oldRaw = c.overflowValueScratch
				}
				if len(oldRaw) == 0 {
					lease.Release()
					return stagedPrimaryBatch{}, false, nil
				}
				m.found = true
				m.oldSlot = stableSlot
				if state.root.IndexCount != 0 && c.primaryEpoch != nil {
					off := len(c.batchOldRawArena)
					c.batchOldRawArena = append(c.batchOldRawArena, oldRaw...)
					m.oldRawOff = off
					m.oldRawLen = len(oldRaw)
					m.capturedOldRaw = true
				}
				siblingDocDelta--
				c.batchOverlayMutations = append(c.batchOverlayMutations, primaryUnifiedOverlayBatchMutation{
					bucket: leaf.resident.Bucket, hash: m.resident.Hash, key: m.key,
					rawDelta: -len(oldRaw), countDelta: -1, kind: primaryUnifiedOverlayDelete,
					stableSlot: stableSlot, fixedLeafBytes: overlay.maxLeafBytes, reservationWide: true,
				})
				siblingMutSlice = append(siblingMutSlice, mi)
				continue
			}
			found := baseFound
			var stableSlot uint8
			var oldLen int
			var oldRaw []byte
			countDelta := 0
			switch disp {
			case primaryUnifiedOverlayValue:
				found = true
				stableSlot = ovSlot
				oldLen = len(curVal)
				oldRaw = curVal
			case primaryUnifiedOverlayMissing:
				if !baseFound {
					if leaf.resident.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes {
						lease.Release()
						return stagedPrimaryBatch{}, false, nil
					}
					insCount++
					start := uint64(stripe.Len() + pendingRows + insCount - 1)
					var ok bool
					if stableSlot, ok = stripe.ChooseInsertSlotHashed(start, occupied); !ok {
						lease.Release()
						return stagedPrimaryBatch{}, false, nil
					}
					occupied[stableSlot>>6] |= uint64(1) << uint(stableSlot&63)
					countDelta = 1
					if leafWasEmpty {
						filledEmpty = true
					}
				} else {
					var ok bool
					stableSlot, ok = stripe.PostingSlot(rank)
					if !ok || occupied[stableSlot>>6]&(uint64(1)<<uint(stableSlot&63)) != 0 {
						lease.Release()
						return stagedPrimaryBatch{}, false, nil
					}
					var dec bool
					c.overflowValueScratch, dec = stripe.AppendValue(c.overflowValueScratch[:0], rank)
					if !dec {
						lease.Release()
						return stagedPrimaryBatch{}, false, nil
					}
					oldLen = len(c.overflowValueScratch)
					oldRaw = c.overflowValueScratch
				}
			}
			value := m.stored.Inline
			if found && (oldLen <= 0 ||
				leaf.resident.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes && len(value) > oldLen) {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			m.found = found
			m.oldSlot = stableSlot
			mutDelta := len(value) - oldLen
			if !found {
				mutDelta = storeio.CommonPrimaryUnifiedInsertedTrivialBytes(m.key, len(value))
				if mutDelta == 0 {
					lease.Release()
					return stagedPrimaryBatch{}, false, nil
				}
			} else if c.primaryEpoch != nil {
				off := len(c.batchOldRawArena)
				c.batchOldRawArena = append(c.batchOldRawArena, oldRaw...)
				m.oldRawOff = off
				m.oldRawLen = len(oldRaw)
				m.capturedOldRaw = true
			}
			siblingDocDelta += countDelta
			c.batchOverlayMutations = append(c.batchOverlayMutations, primaryUnifiedOverlayBatchMutation{
				bucket: leaf.resident.Bucket, hash: m.resident.Hash, key: m.key, value: value,
				rawDelta: mutDelta, countDelta: countDelta, kind: primaryUnifiedOverlayPut,
				stableSlot: stableSlot, fixedLeafBytes: overlay.maxLeafBytes, reservationWide: true,
			})
			siblingMutSlice = append(siblingMutSlice, mi)
		}
		if filledEmpty {
			c.batchOverlayFilledEmpty = append(c.batchOverlayFilledEmpty, leaf.resident)
		}
		lease.Release()
	}

	if splitsN == 0 || !hasTablet || splitsN > indexedTailLimit {
		return stagedPrimaryBatch{}, false, nil
	}
	if len(overlay.ramSplits) > 0 && overlay.ramSplits[0].tabletID != tabletID {
		// One RAM-split tablet at a time keeps flushOverlayRAMSplitsLocked
		// minimal and guarantees deterministic anchor rewrite order.
		return stagedPrimaryBatch{}, false, nil
	}
	if err := c.validatePrimaryUniqueBatch(); err != nil {
		return stagedPrimaryBatch{}, true, err
	}

	// Verify tablet capacity and local-ID headroom before building pages.
	var allUsed [storeio.TabletLocalIdentityLocalCount / 64]uint64
	if !router.CopyTabletLocalIDs(tabletID, &allUsed) {
		return stagedPrimaryBatch{}, false, nil
	}
	usedCount := 0
	for _, word := range allUsed {
		usedCount += bits.OnesCount64(word)
	}
	if usedCount+splitsN > maxOverlayRAMSplitsPerTablet ||
		usedCount+splitsN > storeio.TabletLocalIdentityLocalCount {
		return stagedPrimaryBatch{}, false, nil
	}
	allocRightLocal := func() (uint16, bool) {
		for local := 0; local < storeio.TabletLocalIdentityLocalCount; local++ {
			if allUsed[local>>6]&(uint64(1)<<uint(local&63)) == 0 {
				allUsed[local>>6] |= uint64(1) << uint(local&63)
				usedCount++
				return uint16(local), true
			}
		}
		return 0, false
	}

	// Find the durable tablet anchor coordinates for this tablet if not yet tracked.
	var sampleKey []byte
	var sampleResident storeio.ResidentPrimaryRoute
	if len(overlay.ramSplits) == 0 {
		for li := range c.batchPrimaryLeaves {
			if !leafNeedsSplit[li] {
				continue
			}
			rt := c.batchPrimaryLeaves[li].resident
			lease, aErr := router.AcquireLeaf(c.cache, rt)
			if aErr != nil {
				return stagedPrimaryBatch{}, false, nil
			}
			st, sOK := storeio.AdmittedCachedCompactPrimaryStripe(
				lease.Header(), lease.Payload(), c.storeID, rt.Bucket,
			)
			if !sOK || st.Len() == 0 {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			sampleKey, _ = st.AppendKey(nil, 0)
			lease.Release()
			sampleResident = rt
			var path filePrimaryMutationPath
			if err := c.acquirePrimaryRoutingPath(&path, base, sampleKey, sampleResident); err != nil {
				return stagedPrimaryBatch{}, false, nil
			}
			anchorCount := path.anchor.Count()
			path.Release()
			if anchorCount <= 0 || anchorCount+splitsN >= storeio.SegmentedTabletRouterRowsPerPage {
				return stagedPrimaryBatch{}, false, nil
			}
			break
		}
	} else {
		sampleKey = overlay.ramSplits[0].sampleKey
		sampleResident = overlay.ramSplits[0].sampleResident
	}

	// Build volatile (left, right) compact leaf pairs for every splitting leaf.
	var metasBuf [indexedTailLimit]multiBucketRAMSplitMeta
	metas := metasBuf[:0]
	var origSplitLeaves [indexedTailLimit]primaryBatchLeaf
	origSplitCount := 0
	for li := range c.batchPrimaryLeaves {
		if leafNeedsSplit[li] {
			origSplitLeaves[origSplitCount] = c.batchPrimaryLeaves[li]
			origSplitCount++
		}
	}
	c.batchPrimaryLeafArena = c.batchPrimaryLeafArena[:0]
	running := state.fileEnd
	splitDocDelta := 0
	var basePages [indexedTailLimit][]byte
	if c.indexedTailScratch == nil {
		c.indexedTailScratch = new(indexedTailScratch)
	}

	for si := range origSplitCount {
		orig := &origSplitLeaves[si]
		lease, aErr := router.AcquireLeaf(c.cache, orig.resident)
		if aErr != nil {
			return stagedPrimaryBatch{}, false, nil
		}
		stripe, sOK := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), lease.Payload(), c.storeID, orig.resident.Bucket,
		)
		if !sOK || stripe.HasOverflowRows() {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		hadOverlay := overlay.pendingBucket(orig.resident.Bucket)
		var leftBasePage []byte
		if !hadOverlay {
			c.indexedTailScratch.sibBase[si] = append(c.indexedTailScratch.sibBase[si][:0], lease.Page()...)
			leftBasePage = c.indexedTailScratch.sibBase[si]
			basePages[si] = leftBasePage
		}
		bRows, rErr := stripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
		lease.Release()
		if rErr != nil {
			return stagedPrimaryBatch{}, false, nil
		}
		if hadOverlay {
			bRows = slices.Grow(bRows, storeio.CommonPrimaryLeafWideSlots)
			var oErr error
			bRows, oErr = overlay.applyBucket(bRows, orig.resident.Bucket, state.root.Generation)
			if oErr != nil {
				return stagedPrimaryBatch{}, false, nil
			}
		}
		finalRows, _, mErr := c.mergePrimaryBatchLeafRows(bRows, orig, c.structuralRows[:0])
		if mErr != nil {
			return stagedPrimaryBatch{}, false, nil
		}
		c.structuralRows = finalRows
		if len(finalRows) < 2 {
			return stagedPrimaryBatch{}, false, nil
		}
		splitDocDelta += len(finalRows) - len(bRows)
		mid := len(finalRows) / 2
		if len(finalRows)-mid > storeio.CommonPrimaryLeafWideSlots {
			mid = len(finalRows) - storeio.CommonPrimaryLeafWideSlots
		}
		if mid <= 0 || mid >= len(finalRows) || mid > storeio.CommonPrimaryLeafWideSlots {
			return stagedPrimaryBatch{}, false, nil
		}
		rightLocalID, idOK := allocRightLocal()
		if !idOK {
			return stagedPrimaryBatch{}, false, nil
		}
		rightBucketU, bOK := storeio.MakeTabletLocalIdentityBucket(tabletID, uint32(rightLocalID))
		if !bOK {
			return stagedPrimaryBatch{}, false, nil
		}
		rightBucket := storeio.BucketID(rightBucketU)
		// Ensure rightFloor is strictly between leftMax and rightMin and
		// strictly below the next leaf's floor in the current router.
		_, curFloor, fOK := router.ResolveBucketFloor(orig.resident.Bucket)
		if !fOK {
			return stagedPrimaryBatch{}, false, nil
		}
		rightFloor, fErr := storeio.ShortestPrimaryFence(make([]byte, len(finalRows[mid].Key)), finalRows[mid-1].Key, finalRows[mid].Key)
		if fErr != nil || bytes.Compare(curFloor, rightFloor) >= 0 {
			return stagedPrimaryBatch{}, false, nil
		}
		if curRank := orig.resident.Rank(); curRank+1 < router.Len() {
			if nextRt, nOK := router.RouteAtRank(curRank + 1); nOK {
				if _, nextFloor, nfOK := router.ResolveBucketFloor(nextRt.Bucket); nfOK {
					if bytes.Compare(rightFloor, nextFloor) >= 0 {
						return stagedPrimaryBatch{}, false, nil
					}
				}
			}
		}
		if !hadOverlay {
			assignStableLineageSlots(bRows, finalRows[:mid])
		} else {
			placeCompactSlots(finalRows[:mid])
		}
		placeCompactSlots(finalRows[mid:])

		leftImg, lErr := storeio.EncodeBestCompactPrimaryStripe(
			c.primaryLeafScratch,
			storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: generation, Bucket: orig.resident.Bucket},
			c.storeID, finalRows[:mid], c.primaryUnifiedBuilder,
		)
		if lErr != nil {
			return stagedPrimaryBatch{}, false, nil
		}
		leftOff := len(c.batchPrimaryLeafArena)
		c.batchPrimaryLeafArena = append(c.batchPrimaryLeafArena, leftImg...)
		leftLen := len(c.batchPrimaryLeafArena) - leftOff

		rightImg, rEncErr := storeio.EncodeBestCompactPrimaryStripe(
			c.primaryLeafScratch,
			storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: generation, Bucket: rightBucket},
			c.storeID, finalRows[mid:], c.primaryUnifiedBuilder,
		)
		if rEncErr != nil {
			return stagedPrimaryBatch{}, false, nil
		}
		rightOff := len(c.batchPrimaryLeafArena)
		c.batchPrimaryLeafArena = append(c.batchPrimaryLeafArena, rightImg...)
		rightLen := len(c.batchPrimaryLeafArena) - rightOff

		leftLogical, llOK := storeio.CommonPrimaryLeafLogicalID(orig.resident.Bucket)
		rightLogical, rlOK := storeio.CommonPrimaryLeafLogicalID(rightBucket)
		if !llOK || !rlOK ||
			running > math.MaxUint64-uint64(leftLen)-uint64(rightLen) ||
			uint64(leftLen) > uint64(storeio.CommonPrimaryLeafMaxExtentBytes) ||
			uint64(rightLen) > uint64(storeio.CommonPrimaryLeafMaxExtentBytes) {
			return stagedPrimaryBatch{}, false, nil
		}
		leftRef := storeio.PageRef{Offset: running, LogicalID: leftLogical, Generation: generation, Length: uint32(leftLen), Kind: storeio.PagePrimaryLeaf}
		running += uint64(leftLen)
		rightRef := storeio.PageRef{Offset: running, LogicalID: rightLogical, Generation: generation, Length: uint32(rightLen), Kind: storeio.PagePrimaryLeaf}
		running += uint64(rightLen)

		metas = append(metas, multiBucketRAMSplitMeta{
			bucket: orig.resident.Bucket, hadOverlay: hadOverlay,
			oldRef: orig.resident.Ref, oldDurable: orig.resident.Ref.Offset < base.fileEnd,
			leftOff: leftOff, leftLen: leftLen, leftRef: leftRef, basePage: leftBasePage,
			rightBucket: rightBucket, rightFloor: rightFloor,
			rightOff: rightOff, rightLen: rightLen, rightRef: rightRef,
		})
	}

	totalDocDelta := splitDocDelta + siblingDocDelta
	nextDocCount, docOK := fileLogicalDocumentCount(state.root.DocumentCount, totalDocDelta)
	if !docOK {
		return stagedPrimaryBatch{}, false, storeio.ErrInvalidWrite
	}

	// Journal room was reserved before planning. This check never checkpoints.
	if _, err := c.ensurePrimaryBatchCapacityWithPolicy(false, 0, false); err != nil {
		return stagedPrimaryBatch{}, false, nil
	}

	// Build nextRouter: SplitLeaf for a single split, atomic ReplaceTablets for >= 2 splits.
	var nextRouter *storeio.ResidentPrimaryRouter
	if len(metas) == 1 {
		m := &metas[0]
		sel, selOK := router.ResolveBucketID(m.bucket)
		if !selOK {
			return stagedPrimaryBatch{}, false, nil
		}
		var sErr error
		nextRouter, sErr = router.SplitLeaf(sel, m.leftRef, m.rightBucket, m.rightFloor, m.rightRef, generation)
		if sErr != nil {
			return stagedPrimaryBatch{}, false, nil
		}
	} else {
		srcRoute, srcOK := router.ResolveBucketID(metas[0].bucket)
		if !srcOK {
			return stagedPrimaryBatch{}, false, nil
		}
		startRank := srcRoute.Rank()
		for startRank > 0 {
			prev, pOK := router.RouteAtRank(startRank - 1)
			if !pOK {
				break
			}
			tid, _, tOK := storeio.SplitTabletLocalIdentityBucket(uint32(prev.Bucket))
			if !tOK || tid != tabletID {
				break
			}
			startRank--
		}
		endRank := srcRoute.Rank()
		totalLen := router.Len()
		for endRank+1 < totalLen {
			nxt, nOK := router.RouteAtRank(endRank + 1)
			if !nOK {
				break
			}
			tid, _, tOK := storeio.SplitTabletLocalIdentityBucket(uint32(nxt.Bucket))
			if !tOK || tid != tabletID {
				break
			}
			endRank++
		}
		var leafStack [maxOverlayRAMSplitsPerTablet + 8]storeio.SegmentedTabletRouterLeaf
		allLeaves := leafStack[:0]
		for r := startRank; r <= endRank; r++ {
			rt, rOK := router.RouteAtRank(r)
			if !rOK {
				return stagedPrimaryBatch{}, false, nil
			}
			_, curLocal, lOK := storeio.SplitTabletLocalIdentityBucket(uint32(rt.Bucket))
			if !lOK {
				return stagedPrimaryBatch{}, false, nil
			}
			var fence []byte
			if r > startRank {
				_, f, fOK := router.ResolveBucketFloor(rt.Bucket)
				if !fOK {
					return stagedPrimaryBatch{}, false, nil
				}
				fence = f
			}
			var matched *multiBucketRAMSplitMeta
			for i := range metas {
				if metas[i].bucket == rt.Bucket {
					matched = &metas[i]
					break
				}
			}
			if matched != nil {
				_, rightLocal, rlOK := storeio.SplitTabletLocalIdentityBucket(uint32(matched.rightBucket))
				if !rlOK {
					return stagedPrimaryBatch{}, false, nil
				}
				allLeaves = append(allLeaves, storeio.SegmentedTabletRouterLeaf{
					LocalID: uint16(curLocal), Fence: fence, Ref: matched.leftRef,
				})
				allLeaves = append(allLeaves, storeio.SegmentedTabletRouterLeaf{
					LocalID: uint16(rightLocal), Fence: matched.rightFloor, Ref: matched.rightRef,
				})
			} else {
				allLeaves = append(allLeaves, storeio.SegmentedTabletRouterLeaf{
					LocalID: uint16(curLocal), Fence: fence, Ref: rt.Ref,
				})
			}
		}
		var sErr error
		nextRouter, sErr = router.ReplaceTablets(
			tabletID,
			[]storeio.ResidentPrimaryTabletReplacement{{TabletID: tabletID, Leaves: allLeaves}},
			generation,
		)
		if sErr != nil {
			return stagedPrimaryBatch{}, false, nil
		}
	}

	// Stage exact-index records for both splitting leaves and sibling overlay deltas.
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd: running, NextLogicalID: state.root.NextLogicalID, AllocationQuantum: state.root.PageSize,
	}
	prepareExact := func() (primaryExactPrepared, bool, error) {
		epoch := c.primaryEpoch
		if epoch == nil {
			return primaryExactPrepared{}, false, nil
		}
		prep := primaryExactPrepared{
			active:         true,
			gen:            generation,
			termLinks:      c.exactTermLinkScratch[:0],
			tileLinks:      c.exactTileLinkScratch[:0],
			termRecordMark: epoch.termRecordN,
			tileRecordMark: epoch.tileRecordN,
		}
		for i := range metas {
			m := &metas[i]
			leftImg := c.batchPrimaryLeafArena[m.leftOff : m.leftOff+m.leftLen]
			rightImg := c.batchPrimaryLeafArena[m.rightOff : m.rightOff+m.rightLen]
			var ok bool
			var err error
			if !m.hadOverlay && len(m.basePage) != 0 {
				var ckpt bool
				ok, ckpt, err = c.preparePrimaryExactBucketDiff(epoch, &prep, m.basePage, leftImg, m.bucket, generation, bounds)
				if err == nil && !ok && ckpt {
					c.unwindPrimaryExactPrepared(&prep)
					return primaryExactPrepared{}, true, nil
				}
			} else {
				ok, err = c.preparePrimaryExactRebase(epoch, &prep, leftImg, m.bucket, generation, bounds)
			}
			if err != nil {
				c.unwindPrimaryExactPrepared(&prep)
				return primaryExactPrepared{}, false, err
			}
			if !ok {
				c.unwindPrimaryExactPrepared(&prep)
				return primaryExactPrepared{}, true, nil
			}
			ok, _, err = c.preparePrimaryExactNewBucket(epoch, &prep, rightImg, m.rightBucket, generation, bounds)
			if err != nil {
				c.unwindPrimaryExactPrepared(&prep)
				return primaryExactPrepared{}, false, err
			}
			if !ok {
				c.unwindPrimaryExactPrepared(&prep)
				return primaryExactPrepared{}, true, nil
			}
		}
		for _, mi := range siblingMutSlice {
			mut := &c.batchPrimaryMutations[mi]
			var oldRaw []byte
			if mut.found && mut.capturedOldRaw {
				oldRaw = c.batchOldRawArena[mut.oldRawOff : mut.oldRawOff+mut.oldRawLen]
			}
			ok, err := c.preparePrimaryExactDeltaRaw(
				epoch, &prep, mut.resident, oldRaw, mut.stored.Inline,
				mut.remove, mut.found, mut.oldSlot, mut.oldSlot, generation,
			)
			if err != nil {
				c.unwindPrimaryExactPrepared(&prep)
				return primaryExactPrepared{}, false, err
			}
			if !ok {
				c.unwindPrimaryExactPrepared(&prep)
				return primaryExactPrepared{}, true, nil
			}
		}
		return prep, false, nil
	}
	preparedExact, pressure, exErr := prepareExact()
	if exErr != nil {
		return stagedPrimaryBatch{}, true, exErr
	}
	if pressure {
		folded, foldErr := c.foldPrimaryExactEpochInRAMLocked(state.root.Generation)
		if foldErr != nil {
			return stagedPrimaryBatch{}, true, foldErr
		}
		if !folded {
			return stagedPrimaryBatch{}, false, nil
		}
		preparedExact, pressure, exErr = prepareExact()
		if exErr != nil {
			return stagedPrimaryBatch{}, true, exErr
		}
		if pressure {
			return stagedPrimaryBatch{}, false, nil
		}
	}

	var preparedOverlay primaryUnifiedOverlayBatchPrepared
	hasOverlay := len(c.batchOverlayMutations) > 0
	if hasOverlay {
		var pErr error
		preparedOverlay, pErr = overlay.prepareBatch(generation, c.batchOverlayMutations)
		if pErr != nil {
			c.unwindPrimaryExactPrepared(&preparedExact)
			return stagedPrimaryBatch{}, false, nil
		}
	}

	// Admit all new volatile (left, right) compact leaf frames into c.cache.
	c.batchPrimaryLeaves = c.batchPrimaryLeaves[:0]
	for i := range metas {
		m := &metas[i]
		c.batchPrimaryLeaves = append(c.batchPrimaryLeaves,
			primaryBatchLeaf{resident: storeio.ResidentPrimaryRoute{Ref: m.leftRef, Bucket: m.bucket}, nextLeaf: m.leftRef, imageOffset: m.leftOff, imageLength: m.leftLen},
			primaryBatchLeaf{resident: storeio.ResidentPrimaryRoute{Ref: m.rightRef, Bucket: m.rightBucket}, nextLeaf: m.rightRef, imageOffset: m.rightOff, imageLength: m.rightLen},
		)
	}
	c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
	if err := c.admitPrimaryBatchLeaves(); err != nil {
		if hasOverlay {
			overlay.abortBatch(&preparedOverlay)
		}
		c.unwindPrimaryExactPrepared(&preparedExact)
		c.unadmitPrimaryBatchLeaves()
		return stagedPrimaryBatch{}, false, nil
	}

	stage := &multiBucketRAMSplitStage{
		nextRouter:         nextRouter,
		nextFileEnd:        running,
		nextLogicalID:      state.root.NextLogicalID,
		nextDocumentCount:  nextDocCount,
		documentCountDelta: totalDocDelta,
		tabletID:           tabletID,
		sampleKey:          sampleKey,
		sampleResident:     sampleResident,
		hasOverlay:         hasOverlay,
		filledEmpty:        slices.Clone(c.batchOverlayFilledEmpty),
		splitBuckets:       make([]storeio.BucketID, len(metas)),
	}
	for i := range metas {
		m := &metas[i]
		stage.splitBuckets[i] = m.bucket
		if m.hadOverlay {
			stage.hadOverlayMask |= uint64(1) << uint(i)
		}
		if m.oldDurable {
			stage.retiredDurable = append(stage.retiredDurable, m.oldRef)
		} else {
			stage.retireVolatile = append(stage.retireVolatile, m.oldRef)
		}
	}
	return stagedPrimaryBatch{
		state:           state,
		generation:      generation,
		preparedExact:   preparedExact,
		preparedOverlay: preparedOverlay,
		ramSplit:        stage,
		live:            true,
	}, true, nil
}

// publishMultiBucketRAMSplitGateHeld atomically swaps the split router,
// sibling overlay updates, per-bucket fold markers, exact-index updates, and
// logical state under snapshotGate + reader fence.
func (c *Table) publishMultiBucketRAMSplitGateHeld(staged stagedPrimaryBatch) {
	stage := staged.ramSplit
	state := staged.state
	nextRoot := state.root
	nextRoot.Generation = staged.generation
	nextRoot.NextLogicalID = stage.nextLogicalID
	nextRoot.DocumentCount = stage.nextDocumentCount
	nextState := c.nextFileState(nextRoot, stage.nextFileEnd, state.freeHead)
	overlay := c.primaryUnifiedOverlay

	c.beginReaderFence()
	if stage.hasOverlay {
		overlay.publishBatch(&staged.preparedOverlay)
	}
	for i, b := range stage.splitBuckets {
		if stage.hadOverlayMask&(uint64(1)<<uint(i)) != 0 {
			overlay.markBucketFolded(b, staged.generation-1)
		}
	}
	for _, rt := range stage.filledEmpty {
		if cur, ok := stage.nextRouter.ResolveBucketID(rt.Bucket); ok {
			if stage.nextRouter.ClearEmpty(cur) {
				c.removePrimaryEmptyLeaf()
			}
		}
	}
	c.primaryRouter.Store(stage.nextRouter)
	c.installPrimaryExactResidentLocked(staged.preparedExact)
	if len(overlay.ramSplits) == 0 {
		overlay.ramSplits = append(overlay.ramSplits, overlayRAMSplitTablet{
			tabletID:       stage.tabletID,
			sampleKey:      stage.sampleKey,
			sampleResident: stage.sampleResident,
			retiredDurable: stage.retiredDurable,
		})
	} else {
		overlay.ramSplits[0].retiredDurable = append(overlay.ramSplits[0].retiredDurable, stage.retiredDurable...)
	}
	overlay.ramSplitActive.Store(true)
	c.pageValidator.update(nextState)
	c.publishFileState(nextState)
	for _, ref := range stage.retireVolatile {
		c.retirePrimaryVolatileRefLocked(ref)
	}
	c.endReaderFence()
	c.batchOverlayFilledEmpty = c.batchOverlayFilledEmpty[:0]
}

// flushOverlayRAMSplitsLocked commits every volatile RAM-split leaf image to
// durable storage via restampPrimaryLeaf (content-equivalent, zero slot
// changes, zero changes to pending overlay buckets), clears ramSplits, and
// then folds any remaining pending overlay buckets cleanly to disk.
func (c *Table) flushOverlayRAMSplitsLocked() error {
	overlay := c.primaryUnifiedOverlay
	if overlay == nil || !overlay.ramSplitActive.Load() || len(overlay.ramSplits) == 0 {
		return nil
	}
	if c.packedLogicalCutPending() {
		if err := c.expandSyncCutLocked(); err != nil {
			return err
		}
	}
	base := c.primaryCheckpointBaseState()
	curState := c.state.Load()
	if base == nil || curState == nil {
		return ErrClosed
	}
	rs := overlay.ramSplits[0]
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(&path, base, rs.sampleKey, rs.sampleResident); err != nil {
		return err
	}
	defer path.Release()

	deferRecycle := c.syncJournalLane() && c.checkpointGroup.Load() == nil &&
		!c.journalReplaying && !c.journalBypass && c.journalEnabled()
	c.deferTopologyRecycle = deferRecycle
	defer func() { c.deferTopologyRecycle = false }()

	router := c.primaryRouter.Load()
	if router == nil {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	generation := curState.root.Generation + 1
	var retireVolatile []storeio.PageRef
	c.structuralExactOldReady = c.primaryExactActive()
	commitErr := c.commitPrimaryStructural(
		curState, &path, structuralSplit,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			srcRoute, srcOK := router.ResolveBucketID(rs.sampleResident.Bucket)
			if !srcOK {
				return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
			}
			startRank := srcRoute.Rank()
			for startRank > 0 {
				prev, pOK := router.RouteAtRank(startRank - 1)
				if !pOK {
					break
				}
				tid, _, tOK := storeio.SplitTabletLocalIdentityBucket(uint32(prev.Bucket))
				if !tOK || tid != rs.tabletID {
					break
				}
				startRank--
			}
			endRank := srcRoute.Rank()
			totalLen := router.Len()
			for endRank+1 < totalLen {
				nxt, nOK := router.RouteAtRank(endRank + 1)
				if !nOK {
					break
				}
				tid, _, tOK := storeio.SplitTabletLocalIdentityBucket(uint32(nxt.Bucket))
				if !tOK || tid != rs.tabletID {
					break
				}
				endRank++
			}
			layout, err := storeio.MutableStoreLayout(uint32(c.options.PageSize))
			if err != nil {
				return nil, nil, nil, err
			}
			finalLeaves := make([]storeio.SegmentedTabletRouterLeaf, 0, endRank-startRank+1)
			retired := slices.Clone(rs.retiredDurable)
			for r := startRank; r <= endRank; r++ {
				rt, rOK := router.RouteAtRank(r)
				if !rOK {
					return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
				}
				_, curLocal, lOK := storeio.SplitTabletLocalIdentityBucket(uint32(rt.Bucket))
				if !lOK {
					return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
				}
				var fence []byte
				if r > startRank {
					_, f, fOK := router.ResolveBucketFloor(rt.Bucket)
					if !fOK {
						return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
					}
					fence = slices.Clone(f)
				}
				leafRef := rt.Ref
				if leafRef.Offset >= base.fileEnd {
					lease, aErr := c.cache.Acquire(leafRef)
					if aErr != nil {
						return nil, nil, nil, aErr
					}
					img, cErr := restampPrimaryLeaf(
						c.primaryLeafScratch, lease.Page(), lease.Header().Generation, generation,
					)
					lease.Release()
					if cErr != nil {
						return nil, nil, nil, cErr
					}
					page, allocErr := tx.AllocateNear(
						storeio.PagePrimaryLeaf, uint32(len(img)), leafRef.LogicalID,
						primaryLeafPlacementHint(rt.Bucket, layout.DataStart),
					)
					if allocErr != nil {
						return nil, nil, nil, allocErr
					}
					copy(page.Bytes(), img)
					if stErr := page.Stage(); stErr != nil {
						return nil, nil, nil, stErr
					}
					retireVolatile = append(retireVolatile, leafRef)
					leafRef = page.Ref()
				}
				finalLeaves = append(finalLeaves, storeio.SegmentedTabletRouterLeaf{
					LocalID: uint16(curLocal), Fence: fence, Ref: leafRef,
				})
			}
			return finalLeaves, retired, nil, nil
		},
	)
	if commitErr != nil {
		return commitErr
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	for _, ref := range retireVolatile {
		c.retirePrimaryVolatileRefLocked(ref)
	}
	overlay.ramSplits = overlay.ramSplits[:0]
	overlay.ramSplitActive.Store(false)
	c.endReaderFence()
	c.snapshotGate.Unlock()

	if overlay.bucketCount.Load() > 0 {
		// commitPrimaryStructural advanced both base and state to G+1. Advance
		// only the unpublished logical view to G+2 so materializePrimaryParents
		// satisfies visible > base while folding the remaining overlay buckets
		// (deferTopologyRecycle keeps the recovery journal intact until G+2).
		after := c.state.Load()
		nextGen := after.root.Generation + 1
		if nextGen == 0 || nextGen >= uint64(1)<<48 {
			return storeio.ErrGenerationOrder
		}
		nextRoot := after.root
		nextRoot.Generation = nextGen
		nextState := c.nextFileState(nextRoot, after.fileEnd, after.freeHead)
		c.snapshotGate.Lock()
		c.beginReaderFence()
		if curRouter := c.primaryRouter.Load(); curRouter != nil {
			curRouter.AdvanceGeneration(nextGen)
		}
		c.pageValidator.update(nextState)
		c.publishFileState(nextState)
		c.endReaderFence()
		c.snapshotGate.Unlock()
		if err := c.flushPendingForStructural(); err != nil {
			return err
		}
	}
	c.deferTopologyRecycle = false
	if deferRecycle {
		durableGen := c.committer.DurableGeneration()
		if durableGen > c.journal.BaseGeneration() {
			if err := c.completePhysicalDurabilityLocked(durableGen); err != nil && !errors.Is(err, storeio.ErrGenerationOrder) {
				return err
			}
		}
	}
	return nil
}
