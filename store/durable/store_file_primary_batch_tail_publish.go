package durable

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// publishPrimaryTailBatchGateHeld publishes the complete staged tail-lineage
// state after its batch marker has committed. The new router, representative
// physical parent, and file root move together under the reader fence; no
// failure is possible after entering this method.
func (c *Table) publishPrimaryTailBatchGateHeld(staged stagedPrimaryBatch) {
	stage := staged.tailSplit
	state := staged.state
	if stage == nil || stage.nextLineage == nil || state == nil {
		panic("vibedb: invalid staged primary tail publication")
	}
	nextRoot := state.root
	nextRoot.Generation = staged.generation
	nextRoot.NextLogicalID = stage.nextLogicalID
	nextRoot.DocumentCount = stage.nextDocumentCount
	if wm := c.effectiveTxnWatermark(staged.txnWatermark); wm != (storeio.TxnWatermark{}) {
		c.txnWatermark = wm
		nextRoot.TxnWatermark = advanceTxnWatermark(nextRoot.TxnWatermark, wm)
	}
	nextState := c.nextFileState(nextRoot, stage.nextFileEnd, state.freeHead)
	lineage := stage.nextLineage
	lineage.source.volatileRef = storeio.PageRef{}

	c.beginReaderFence()
	hadReaders := c.anyActiveReaders()
	currentRouter := c.primaryRouter.Load()
	if currentRouter == nil {
		panic("vibedb: missing resident router during primary tail publication")
	}
	c.primaryPendingParentsNonEmpty.Store(true)
	if stage.nextRouter != nil {
		if hadReaders {
			c.primaryTailRetiredRouterBytes.Store(
				stage.routerRetiredNextBytes,
			)
		} else {
			c.primaryTailRetiredRouterBytes.Store(0)
		}
		for _, u := range stage.updatedLeaves {
			if sibRoute, rOK := stage.nextRouter.ResolveBucketID(u.route.Bucket); rOK {
				stage.nextRouter.UpdateLeaf(sibRoute, u.ref, staged.generation)
			}
		}
		c.primaryRouter.Store(stage.nextRouter)
	} else if len(stage.updatedLeaves) > 0 {
		for _, u := range stage.updatedLeaves {
			currentRouter.UpdateLeaf(u.route, u.ref, staged.generation)
		}
		if !hadReaders {
			c.primaryTailRetiredRouterBytes.Store(0)
		}
	} else {
		currentRouter.UpdateLeaf(
			stage.updatedRoute, stage.updatedRef, staged.generation,
		)
		if !hadReaders {
			c.primaryTailRetiredRouterBytes.Store(0)
		}
	}
	if len(c.primaryPendingParents) == 0 {
		c.primaryPendingParents = append(
			c.primaryPendingParents, lineage.source,
		)
	} else {
		c.primaryPendingParents[0] = lineage.source
		clear(c.primaryPendingParents[1:])
		c.primaryPendingParents = c.primaryPendingParents[:1]
	}
	if c.primaryExactActive() && c.absorbOverlayOnCOW {
		c.overlay().markFolded(staged.generation-1, false)
		c.absorbOverlayOnCOW = false
	}
	c.primaryTailSplit = lineage
	c.installPrimaryExactInRAMLocked(staged.preparedExact)
	c.pageValidator.update(nextState)
	c.publishFileState(nextState)
	for _, ref := range stage.retireAtPublish {
		c.retirePrimaryVolatileRefLocked(ref)
	}
	c.refreshPrimaryTailSplitChargeLocked()
	c.primaryTailFallbackOnce = false
	if c.indexedTailScratch != nil && stage == &c.indexedTailScratch.stage {
		if stage.nextExtraFenceUsed > c.indexedTailScratch.extraFenceUsed {
			c.indexedTailScratch.extraFenceUsed = stage.nextExtraFenceUsed
		}
		*stage = primaryTailSplitStage{}
	}
	c.endReaderFence()
}

func (c *Table) primaryTailSplitLeafIndex(bucket storeio.BucketID) int {
	if c == nil || c.primaryTailSplit == nil {
		return -1
	}
	for index := range c.primaryTailSplit.leaves {
		local := uint32(c.primaryTailSplit.leaves[index].localID)
		identity, ok := storeio.MakeTabletLocalIdentityBucket(
			c.primaryTailSplit.tabletID, local,
		)
		if ok && storeio.BucketID(identity) == bucket {
			return index
		}
	}
	return -1
}

// primaryTailBatchCandidate performs the cheap, read-only part of the narrow
// append lane qualification after planPrimaryBatch has grouped mutations.
// Whether each key is strictly beyond the source image's maximum is checked
// while its source lease is held in buildPrimaryBatchLeaf/prepare helpers.
func (c *Table) primaryTailBatchCandidate(
	state *fileStoreState, conditional bool,
) bool {
	indexed := !conditional && c != nil && state != nil && c.canSplitIndexedOverlay()
	if c == nil || state == nil || (!conditional && !indexed) || c.journalReplaying ||
		state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf ||
		!indexed && (c.checkpointGroup.Load() == nil || state.root.IndexCount != 0) ||
		state.root.Options&storeio.StateOptionTinIndexes != 0 ||
		!indexed && c.options.OpaqueValues || c.overlay() == nil ||
		c.overlay().hasPending() && (!indexed || !c.absorbOverlayOnCOW || c.overlay().bucketCount.Load() != 1) ||
		len(c.primaryPendingOverflowRetire) != 0 ||
		len(c.primaryMutationAdmitted) != 0 ||
		len(c.batchPrimaryAdmitted) != 0 ||
		len(c.batchPrimaryLeaves) != 1 ||
		len(c.batchPrimaryMutations) == 0 {
		return false
	}
	leaf := &c.batchPrimaryLeaves[0]
	if len(c.batchPrimaryMutations) != leaf.mutationEnd-leaf.mutationAt {
		return false
	}
	for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
		mutation := &c.batchPrimaryMutations[mutationAt]
		if mutation.remove || !c.primaryOverflowValueIsInline(len(mutation.value)) ||
			mutation.resident.Bucket != leaf.resident.Bucket {
			return false
		}
	}
	router := c.primaryRouter.Load()
	if router == nil || router.Generation() != state.root.Generation ||
		router.Len() == 0 {
		return false
	}
	last, ok := router.RouteAtRank(router.Len() - 1)
	if !ok || last.Bucket != leaf.resident.Bucket ||
		last.Ref != leaf.resident.Ref {
		return false
	}
	if c.primaryTailSplit != nil {
		lineage := c.primaryTailSplit
		if len(lineage.leaves) == 0 ||
			leaf.tailLineageIndex != len(lineage.leaves)-1 ||
			len(c.primaryPendingParents) != 1 ||
			c.primaryPendingParents[0].leafRoute.Bucket !=
				lineage.source.leafRoute.Bucket {
			return false
		}
		lastLeaf := lineage.leaves[len(lineage.leaves)-1]
		bucket, bucketOK := storeio.MakeTabletLocalIdentityBucket(
			lineage.tabletID, uint32(lastLeaf.localID),
		)
		return bucketOK && storeio.BucketID(bucket) == leaf.resident.Bucket &&
			lastLeaf.volatile == leaf.resident.Ref
	}
	if len(c.primaryPendingParents) > 1 ||
		len(c.primaryPendingParents) == 1 &&
			c.primaryPendingParents[0].leafRoute.Bucket != leaf.resident.Bucket {
		return false
	}
	return true
}

// Keep the published lineage untouched until the record is durable.
// Readers own router snapshots and page leases, never these writer buffers.
const indexedTailLimit = 64

type indexedTailScratch struct {
	fences         [2 * storeio.CommonPrimaryLeafMaxKeyBytes]byte
	extraFences    [indexedTailLimit * 32]byte
	extraFenceUsed int
	lineage        [2]primaryTailSplitLineage
	leaves         [2][indexedTailLimit]primaryTailSplitLeaf
	stage          primaryTailSplitStage
	retired        [indexedTailLimit]storeio.PageRef
	updated        [indexedTailLimit]primaryTailUpdatedLeaf
	origLeaves     [indexedTailLimit]primaryBatchLeaf
	sibBase        [indexedTailLimit][]byte
}

// A split keeps all prior floors and adds one on the right. Both lineage
// slots share this append-only prefix. Derive the unused suffix from the
// published leaves so a failed attempt consumes nothing. The reader router
// owns its own copy, so checkpointing releases the whole prefix.
type tailFenceSpace []byte

func (s *indexedTailScratch) unusedFences(current *primaryTailSplitLineage) tailFenceSpace {
	free := s.fences[:]
	if current != nil {
		for _, leaf := range current.leaves {
			if cap(leaf.localFloor) >= len(free) {
				return nil
			}
			free = free[cap(leaf.localFloor):]
		}
	}
	return free
}

func (space *tailFenceSpace) take(n int) []byte {
	free := *space
	if len(free) < n {
		return make([]byte, n)
	}
	*space = free[n:]
	return free[:n:n]
}

func (c *Table) nextIndexedTail() *primaryTailSplitLineage {
	if c.indexedTailScratch == nil {
		c.indexedTailScratch = new(indexedTailScratch)
	}
	s := c.indexedTailScratch
	i := 0
	if c.primaryTailSplit == &s.lineage[0] {
		i = 1
	}
	clear(s.lineage[i].leaves)
	s.lineage[i] = primaryTailSplitLineage{leaves: s.leaves[i][:0]}
	return &s.lineage[i]
}

func (c *Table) tailStage(retire storeio.PageRef) *primaryTailSplitStage {
	var stage *primaryTailSplitStage
	if c.primaryExactActive() {
		s := c.indexedTailScratch
		stage = &s.stage
		*stage = primaryTailSplitStage{}
		s.retired[0] = retire
		if retire != (storeio.PageRef{}) {
			stage.retireAtPublish = s.retired[:1]
		}
	} else {
		stage = new(primaryTailSplitStage)
		if retire != (storeio.PageRef{}) {
			stage.retireAtPublish = []storeio.PageRef{retire}
		}
	}
	return stage
}

var errIndexedTailRetry = errors.New("retry indexed append with physical split")

// stageIndexedTail only accepts strictly increasing inserts after a
// densely slotted prefix. A split must leave every old slot in place.
// Thus only the incoming rows need posting deltas. The normal kind-3 WAL
// fence precedes publication, and checkpoint writes the descendants and
// their matching exact root together before journal recycling.
func (c *Table) stageIndexedTail(state *fileStoreState, split bool) (stagedPrimaryBatch, error) {
	leaf := &c.batchPrimaryLeaves[0]
	if !leaf.tailAppendOnly || leaf.applied != len(c.batchPrimaryMutations) ||
		leaf.docDelta != leaf.applied || leaf.applied > storeio.CommonPrimaryLeafWideSlots ||
		(split && c.primaryTailSplit != nil && len(c.primaryTailSplit.leaves) >= indexedTailLimit) {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	var err error
	generation := state.root.Generation + 1
	var stage stagedPrimaryBatch
	if split {
		stage, err = c.preparePrimaryTailBatchSplitLocked(state, generation)
	} else {
		stage, err = c.preparePrimaryTailBatchUpdateLocked(state, generation)
	}
	if errors.Is(err, ErrCheckpointGroupPressure) {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	if err != nil {
		return stagedPrimaryBatch{}, err
	}
	// planPrimaryBatch sorted the mutations by key, and the splitter
	// proved that the new range starts at exactly the first new key.
	tail := &c.batchPrimaryLeaves[len(c.batchPrimaryLeaves)-1]
	for i := range c.batchPrimaryMutations {
		m := &c.batchPrimaryMutations[i]
		m.resident = tail.resident
		m.oldSlot = uint8(tail.finalLen - len(c.batchPrimaryMutations) + i)
		m.capturedOldRaw = false
	}
	var pressure bool
	stage.preparedExact, pressure, err = c.preparePrimaryBatchExactOverlayDeltas(generation)
	if pressure || err != nil {
		c.unwindStagedPrimaryBatch(&stage)
		if err != nil {
			return stagedPrimaryBatch{}, err
		}
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	return stage, nil
}
