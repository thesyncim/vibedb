package durable

import (
	"bytes"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// overlayRAMSplitTablet records the durable anchor coordinates and replaced
// durable leaf refs for one tablet that has volatile RAM-only split leaves
// coexisting with pending primaryUnifiedOverlay buckets.
type overlayRAMSplitTablet struct {
	tabletID       uint32
	sampleKey      []byte
	sampleResident storeio.ResidentPrimaryRoute
	retiredDurable []storeio.PageRef
	// volatileLeaves counts the leaves the flush has to write.
	volatileLeaves int
	// fences proves the tablet's routing still fits its anchor pages.
	fences storeio.TabletFenceBudget
}

// ramSplitTablet returns the pending entry for tabletID, or -1.
func (o *primaryUnifiedOverlay) ramSplitTablet(tabletID uint32) int {
	for i := range o.ramSplits {
		if o.ramSplits[i].tabletID == tabletID {
			return i
		}
	}
	return -1
}

// ramSplitDraft is one tablet's share of a batch that splits leaves in RAM.
// entry starts as a copy of the pending record and replaces it on publish.
type ramSplitDraft struct {
	at    int
	entry overlayRAMSplitTablet
	used  [storeio.TabletLocalIdentityLocalCount / 64]uint64
}

// allocLocal claims the lowest free local ID in the tablet.
func (d *ramSplitDraft) allocLocal() (uint32, bool) {
	for i, word := range d.used {
		if word != ^uint64(0) {
			bit := bits.TrailingZeros64(^word)
			d.used[i] |= uint64(1) << bit
			return uint32(i*64 + bit), true
		}
	}
	return 0, false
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
	leftRef     storeio.PageRef
	rightRef    storeio.PageRef
	exact       ramSplitExact
}

// ramSplitExact is what one split does to the exact index: the bucket's
// published postings, overlay rows included, and those of the two halves.
type ramSplitExact struct {
	oldLive, leftLive, rightLive [4]uint64
	old, left, right             []exactBucketIndexContribution
}

type multiBucketRAMSplitStage struct {
	nextRouter         *storeio.ResidentPrimaryRouter
	nextFileEnd        uint64
	nextLogicalID      uint64
	nextDocumentCount  uint64
	documentCountDelta int
	tablets            []ramSplitDraft
	volatileStart      uint64
	hasOverlay         bool
	filledEmpty        []storeio.ResidentPrimaryRoute
	splitBuckets       []storeio.BucketID
	hadOverlayMask     uint64
	retireVolatile     []storeio.PageRef
	leaves             []ramSplitLeaf
}

// stageMultiBucketRAMSplitLocked handles non-conditional sync-journal batches
// where one or more leaves overflow 256 rows while primaryUnifiedOverlay holds
// multiple dirty buckets (ovB > 1). Only overflowing leaves split into volatile
// RAM pages, in any number of tablets; non-overflowing sibling
// leaves stay on primaryUnifiedOverlay in the same atomic generation. The
// durable root stays at G_base backed by the strict VJW WAL chain, avoiding
// preparePrimaryBatchTopology(), flushPendingForStructural(), and DB-file sync.
func (c *Table) stageMultiBucketRAMSplitLocked(
	batch *WriteBatch,
) (stagedPrimaryBatch, bool, error) {
	if c == nil || batch == nil || !c.canSplitIndexedOverlay() ||
		c.journalReplaying || c.isColumnar() || c.primaryTailSplit != nil ||
		c.overlay() == nil || c.cache == nil {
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
	overlay := c.overlay()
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
		stripe, stripeOK := lease.CompactPrimaryStripe(c.storeID, leaf.resident.Bucket)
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
				leaf.resident.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes &&
					(disp != primaryUnifiedOverlayMissing || !bytes.Equal(value, oldRaw))) {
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

	if splitsN == 0 || splitsN > indexedTailLimit {
		return stagedPrimaryBatch{}, false, nil
	}
	if err := c.validatePrimaryUniqueBatch(); err != nil {
		return stagedPrimaryBatch{}, true, err
	}

	var drafts []ramSplitDraft
	draftOf := func(route storeio.ResidentPrimaryRoute) (int, bool) {
		tabletID, _, ok := storeio.SplitTabletLocalIdentityBucket(uint32(route.Bucket))
		if !ok {
			return 0, false
		}
		for i := range drafts {
			if drafts[i].entry.tabletID == tabletID {
				return i, true
			}
		}
		draft := ramSplitDraft{at: overlay.ramSplitTablet(tabletID)}
		if !router.CopyTabletLocalIDs(tabletID, &draft.used) {
			return 0, false
		}
		if draft.at >= 0 {
			draft.entry = overlay.ramSplits[draft.at]
		} else if draft.entry, ok = c.newRAMSplitTablet(router, tabletID, route); !ok {
			return 0, false
		}
		drafts = append(drafts, draft)
		return len(drafts) - 1, true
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
	volatileStart := base.fileEnd
	if len(overlay.ramSplits) != 0 {
		volatileStart = overlay.ramSplitStart
	}
	splitDocDelta := 0
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID, AllocationQuantum: state.root.PageSize,
	}
	for si := range origSplitCount {
		orig := &origSplitLeaves[si]
		lease, aErr := router.AcquireLeaf(c.cache, orig.resident)
		if aErr != nil {
			return stagedPrimaryBatch{}, false, nil
		}
		stripe, sOK := lease.CompactPrimaryStripe(c.storeID, orig.resident.Bucket)
		if !sOK || stripe.HasOverflowRows() {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		hadOverlay := overlay.pendingBucket(orig.resident.Bucket)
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
		draftAt, draftOK := draftOf(orig.resident)
		if !draftOK {
			return stagedPrimaryBatch{}, false, nil
		}
		draft := &drafts[draftAt]
		rightLocalID, idOK := draft.allocLocal()
		if !idOK {
			return stagedPrimaryBatch{}, false, nil
		}
		rightBucketU, bOK := storeio.MakeTabletLocalIdentityBucket(draft.entry.tabletID, rightLocalID)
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

		// Old rows still sit at their published slots. Diffing them against
		// the halves names every posting that changes. A bucket rebase would
		// say less and make the next fold rebuild the whole index.
		var exact ramSplitExact
		if c.primaryEpoch != nil {
			var err error
			if exact.oldLive, exact.old, err = c.derivePublishedContribution(
				nil, orig.resident.Bucket, bounds, bRows, nil,
			); err == nil {
				exact.leftLive, exact.left, err = c.derivePublishedContribution(
					nil, orig.resident.Bucket, bounds, finalRows[:mid], nil,
				)
			}
			if err == nil {
				exact.rightLive, exact.right, err = c.derivePublishedContribution(
					nil, rightBucket, bounds, finalRows[mid:], nil,
				)
			}
			if err != nil {
				return stagedPrimaryBatch{}, true, err
			}
		}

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

		oldDurable := orig.resident.Ref.Offset < volatileStart
		draft.entry.volatileLeaves++
		if oldDurable {
			draft.entry.volatileLeaves++
			draft.entry.retiredDurable = append(draft.entry.retiredDurable, orig.resident.Ref)
		}
		draft.entry.fences.Add(rightFloor)
		metas = append(metas, multiBucketRAMSplitMeta{
			bucket: orig.resident.Bucket, hadOverlay: hadOverlay,
			oldRef: orig.resident.Ref, oldDurable: oldDurable,
			leftOff: leftOff, leftLen: leftLen, leftRef: leftRef,
			rightBucket: rightBucket, rightFloor: rightFloor,
			rightOff: rightOff, rightLen: rightLen, rightRef: rightRef,
			exact: exact,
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

	// The flush writes one tablet per transaction. Drain before a tablet
	// outgrows one, and let the caller plan again from the new root.
	for i := range drafts {
		entry := &drafts[i].entry
		if c.structuralTxExceedsBudget(
			entry.volatileLeaves, len(entry.retiredDurable), storeio.SegmentedTabletRouterMaxPages,
		) {
			if len(overlay.ramSplits) != 0 {
				if err := c.checkpointBufferedLocked(); err != nil {
					return stagedPrimaryBatch{}, true, err
				}
				c.automaticCheckpoints.Add(1)
			}
			return stagedPrimaryBatch{}, false, nil
		}
	}

	var splitsBuf [indexedTailLimit]storeio.ResidentPrimaryLeafSplit
	splits := splitsBuf[:0]
	for i := range metas {
		m := &metas[i]
		splits = append(splits, storeio.ResidentPrimaryLeafSplit{
			Bucket: m.bucket, LeftRef: m.leftRef,
			RightBucket: m.rightBucket, RightFence: m.rightFloor, RightRef: m.rightRef,
		})
	}
	nextRouter, routerErr := router.SplitLeaves(splits, generation)
	if routerErr != nil {
		return stagedPrimaryBatch{}, false, nil
	}
	for i := range drafts {
		if drafts[i].entry.fences.Fits() {
			continue
		}
		leaves, ok := c.ramSplitTabletLeaves(nextRouter, drafts[i].entry.sampleResident.Bucket)
		if !ok {
			return stagedPrimaryBatch{}, false, nil
		}
		if _, _, err := storeio.PlanSegmentedTabletRouterAnchors(leaves); err != nil {
			// The tablet is full. The structural lane moves leaves out of it.
			return stagedPrimaryBatch{}, false, nil
		}
	}

	// Stage exact-index records for both splitting leaves and sibling overlay deltas.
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
			if !c.prepareExactContributionDiff(
				epoch, &prep, m.exact.oldLive, m.exact.old, m.exact.leftLive, m.exact.left, m.bucket, generation,
			) || !c.prepareExactContributionDiff(
				epoch, &prep, [4]uint64{}, nil, m.exact.rightLive, m.exact.right, m.rightBucket, generation,
			) {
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
		tablets:            drafts,
		volatileStart:      volatileStart,
		hasOverlay:         hasOverlay,
		filledEmpty:        slices.Clone(c.batchOverlayFilledEmpty),
		splitBuckets:       make([]storeio.BucketID, len(metas)),
		leaves:             make([]ramSplitLeaf, 0, 2*len(metas)),
	}
	for i := range metas {
		m := &metas[i]
		stage.leaves = append(stage.leaves, ramSplitLeaf{m.bucket, m.leftRef}, ramSplitLeaf{m.rightBucket, m.rightRef})
		stage.splitBuckets[i] = m.bucket
		if m.hadOverlay {
			stage.hadOverlayMask |= uint64(1) << uint(i)
		}
		if !m.oldDurable {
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
	overlay := c.overlay()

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
	c.installPrimaryExactInRAMLocked(staged.preparedExact)
	overlay.ramSplitStart = stage.volatileStart
	for i := range stage.tablets {
		if draft := &stage.tablets[i]; draft.at >= 0 {
			overlay.ramSplits[draft.at] = draft.entry
		} else {
			overlay.ramSplits = append(overlay.ramSplits, draft.entry)
		}
	}
	overlay.ramSplitLeaves = append(overlay.ramSplitLeaves, stage.leaves...)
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
// ramSplitTabletFlushedHook lets a test copy the files between two tablets.
var ramSplitTabletFlushedHook func()

func (c *Table) flushOverlayRAMSplitsLocked() error {
	overlay := c.overlay()
	if overlay == nil || overlay.runCount == 0 && len(overlay.ramSplits) == 0 {
		return nil
	}
	if c.packedLogicalCutPending() {
		if err := c.expandSyncCutLocked(); err != nil {
			return err
		}
	}
	deferRecycle := c.syncJournalLane() && c.checkpointGroup.Load() == nil &&
		!c.journalReplaying && !c.journalBypass && c.journalEnabled()
	c.deferTopologyRecycle = deferRecycle
	defer func() { c.deferTopologyRecycle = false }()

	// Each tablet is one structural generation, whose root misses the rows of
	// other leaves that still wait in the overlay, while the index pages have
	// them. So only the root after the last fold reaches the file.
	c.ramSplitFlushing = deferRecycle
	defer func() { c.ramSplitFlushing = false }()
	for len(overlay.ramSplits) != 0 {
		last := len(overlay.ramSplits) - 1
		if err := c.flushRAMSplitTabletLocked(&overlay.ramSplits[last]); err != nil {
			return err
		}
		overlay.ramSplits[last] = overlayRAMSplitTablet{}
		overlay.ramSplits = overlay.ramSplits[:last]
		if ramSplitTabletFlushedHook != nil {
			ramSplitTabletFlushedHook()
		}
	}
	overlay.ramSplitActive.Store(false)
	overlay.ramSplitLeaves = nil
	if err := c.cutWaitingRunsLocked(); err != nil {
		return err
	}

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
		c.declareSameRows(nextGen)
		c.publishFileState(nextState)
		c.endReaderFence()
		c.snapshotGate.Unlock()
		if err := c.flushPendingForStructural(); err != nil {
			return err
		}
	} else if deferRecycle {
		if err := c.flushPublishedPhysicalLocked(); err != nil {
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

// flushRAMSplitTabletLocked writes one tablet's memory-only leaves and commits
// the routing that names them.
func (c *Table) flushRAMSplitTabletLocked(rs *overlayRAMSplitTablet) error {
	base := c.primaryCheckpointBaseState()
	curState := c.state.Load()
	router := c.primaryRouter.Load()
	if base == nil || curState == nil {
		return ErrClosed
	}
	if router == nil {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(&path, base, rs.sampleKey, rs.sampleResident); err != nil {
		return err
	}
	defer path.Release()

	volatileStart := c.overlay().ramSplitStart
	generation := curState.root.Generation + 1
	var retireVolatile []storeio.PageRef
	if err := c.commitPrimaryStructural(
		curState, &path, structuralSplit,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			// The splits published their index changes, so this commit has
			// none of its own and folds only what is waiting.
			c.structuralExactOldReady = c.primaryExactActive()
			layout, err := storeio.MutableStoreLayout(uint32(c.options.PageSize))
			if err != nil {
				return nil, nil, nil, err
			}
			borrowed, ok := c.ramSplitTabletLeaves(router, rs.sampleResident.Bucket)
			if !ok {
				return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
			}
			leaves := slices.Clone(borrowed)
			retireVolatile = make([]storeio.PageRef, 0, rs.volatileLeaves)
			for i := range leaves {
				leaf := &leaves[i]
				if leaf.Ref.Offset < volatileStart {
					continue
				}
				lease, err := c.cache.Acquire(leaf.Ref)
				if err != nil {
					return nil, nil, nil, err
				}
				img, err := restampPrimaryLeaf(
					c.primaryLeafScratch, lease.Page(), lease.Header().Generation, generation,
				)
				lease.Release()
				if err != nil {
					return nil, nil, nil, err
				}
				bucket, ok := storeio.MakeTabletLocalIdentityBucket(rs.tabletID, uint32(leaf.LocalID))
				if !ok {
					return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
				}
				page, err := tx.AllocateNear(
					storeio.PagePrimaryLeaf, uint32(len(img)), leaf.Ref.LogicalID,
					primaryLeafPlacementHint(storeio.BucketID(bucket), layout.DataStart),
				)
				if err != nil {
					return nil, nil, nil, err
				}
				copy(page.Bytes(), img)
				if err := page.Stage(); err != nil {
					return nil, nil, nil, err
				}
				retireVolatile = append(retireVolatile, leaf.Ref)
				leaf.Ref = page.Ref()
			}
			return leaves, rs.retiredDurable, nil, nil
		},
	); err != nil {
		return err
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	for _, ref := range retireVolatile {
		c.retirePrimaryVolatileRefLocked(ref)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	return nil
}

// newRAMSplitTablet starts the pending record of a tablet that is about to
// split its first leaf in RAM. route is a leaf the durable root still names.
func (c *Table) newRAMSplitTablet(
	router *storeio.ResidentPrimaryRouter, tabletID uint32, route storeio.ResidentPrimaryRoute,
) (overlayRAMSplitTablet, bool) {
	entry := overlayRAMSplitTablet{tabletID: tabletID, sampleResident: route}
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return entry, false
	}
	defer lease.Release()
	stripe, ok := lease.CompactPrimaryStripe(c.storeID, route.Bucket)
	if !ok || stripe.Len() == 0 {
		return entry, false
	}
	if entry.sampleKey, ok = stripe.AppendKey(nil, 0); !ok {
		return entry, false
	}
	leaves, ok := c.ramSplitTabletLeaves(router, route.Bucket)
	if !ok {
		return entry, false
	}
	for i := range leaves {
		entry.fences.Add(leaves[i].Fence)
	}
	return entry, true
}

// ramSplitTabletLeaves lists, in key order, the leaves of the tablet that owns
// bucket. The slice is scratch and its fences belong to router.
func (c *Table) ramSplitTabletLeaves(
	router *storeio.ResidentPrimaryRouter, bucket storeio.BucketID,
) ([]storeio.SegmentedTabletRouterLeaf, bool) {
	c.ramSplitLeafScratch = c.ramSplitLeafScratch[:0]
	tabletID, _, ok := storeio.SplitTabletLocalIdentityBucket(uint32(bucket))
	source, found := router.ResolveBucketID(bucket)
	if !ok || !found {
		return nil, false
	}
	inTablet := func(rank int) bool {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return false
		}
		id, _, ok := storeio.SplitTabletLocalIdentityBucket(uint32(route.Bucket))
		return ok && id == tabletID
	}
	first := source.Rank()
	for first > 0 && inTablet(first-1) {
		first--
	}
	for rank := first; rank < router.Len() && inTablet(rank); rank++ {
		route, _ := router.RouteAtRank(rank)
		_, local, _ := storeio.SplitTabletLocalIdentityBucket(uint32(route.Bucket))
		leaf := storeio.SegmentedTabletRouterLeaf{LocalID: uint16(local), Ref: route.Ref}
		if rank > first {
			if _, leaf.Fence, ok = router.ResolveBucketFloor(route.Bucket); !ok {
				return nil, false
			}
		}
		c.ramSplitLeafScratch = append(c.ramSplitLeafScratch, leaf)
	}
	return c.ramSplitLeafScratch, true
}
