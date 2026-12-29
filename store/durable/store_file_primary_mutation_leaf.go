package durable

import (
	"bytes"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// primarySplitFullLeafRows is how many rows a leaf of the largest extent needs
// to be split by its next change. Such a leaf cannot take changes that wait in
// RAM, because it has no room for an image that compresses worse, so without
// the split every change until it is full would rewrite it.
const primarySplitFullLeafRows = 32

// leafExtent is the size of the leaf's stored image.
func (path *filePrimaryMutationPath) leafExtent() int {
	if len(path.compactSource) != 0 {
		return len(path.compactSource)
	}
	return len(path.leafLease.Page())
}

// preparePrimaryLeafMutation applies the exceptional copy-on-write mutation
// path and re-encodes the complete row set into the sole VCS1 grammar. The
// ordinary VCS1 path publishes into the resident overlay; this rewrite is
// reserved for an empty leaf, overlay pressure, overflow values, and batch
// folding. Re-placement is allowed here because indexed callers rebuild the
// affected bucket's posting contribution in the same publication.
func (c *Table) preparePrimaryLeafMutation(
	path *filePrimaryMutationPath,
	generation uint64,
	key []byte,
	value storeio.CommonPrimaryLeafValue,
	deleting, found bool,
	slot uint8,
	bounds storeio.CommonPrimaryLeafBounds,
	largeUnindexed bool,
) ([]byte, int, uint8, error) {
	if path == nil {
		return nil, 0, 0, storeio.ErrInvalidWrite
	}
	if !c.options.OpaqueValues && !deleting && found && !value.IsOverflow() &&
		(len(path.compactSource) != 0 || len(path.leafLease.Page()) != 0) {
		source := path.compactSource
		bucket := path.leafRoute.Bucket
		var (
			stripe storeio.CompactPrimaryStripeView
			ok     bool
		)
		if len(source) == 0 {
			source = path.leafLease.Page()
			stripe, ok = storeio.AdmittedCachedCompactPrimaryStripePage(
				path.leafLease.Header(), source, c.storeID, bucket,
			)
		} else {
			bucket = path.leaf.Header().Bucket
			stripe, ok = storeio.AdmittedCompactPrimaryStripe(
				source, c.storeID, bucket,
			)
		}
		if !ok {
			return nil, 0, 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		rank, exists := stripe.FindKey(key)
		if !exists {
			return nil, 0, 0, storeio.ErrCommonPrimaryLeafNotFound
		}
		if _, overflow := stripe.OverflowRef(rank); overflow {
			goto rebuild
		}
		var decoded bool
		c.overflowValueScratch, decoded = stripe.AppendValue(
			c.overflowValueScratch[:0], rank,
		)
		if !decoded {
			return nil, 0, 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if bytes.Equal(c.overflowValueScratch, value.Inline) {
			image, err := storeio.CloneCompactPrimaryStripeGeneration(
				c.primaryLeafScratch, source, generation,
			)
			return image, len(image), slot, err
		}
		if stripe.Len() >= primarySplitFullLeafRows && len(source) == storeio.CommonPrimaryLeafMaxExtentBytes {
			c.primaryLeafSplitRequired.Add(1)
			return nil, 0, 0, errPrimaryLeafCapacity
		}
		patchSlot := slot
		if admittedSlot, slotOK := stripe.PostingSlot(rank); slotOK {
			// The temporary raw mutation envelope is re-placed and may assign a
			// different hash slot. A compact column patch preserves the compact
			// source's posting identity, which is the slot the exact-index delta
			// must continue to name.
			patchSlot = admittedSlot
		}
		var replacement [1]storeio.CommonPrimaryUnifiedReplacement
		replacement[0] = storeio.CommonPrimaryUnifiedReplacement{
			Key: key, Value: value.Inline, Slot: patchSlot,
		}
		image, patched, patchErr :=
			stripe.PatchCompactPrimaryStripeReplacements(
				c.primaryLeafScratch, generation, replacement[:],
				c.primaryUnifiedBuilder,
			)
		c.primaryCompactColumnPatchAttempts.Add(1)
		if patchErr != nil {
			return nil, 0, 0, patchErr
		}
		if patched {
			c.primaryCompactColumnPatches.Add(1)
			return image, len(image), patchSlot, nil
		}
	}

rebuild:
	// A new key cannot fit a full leaf. Avoid copying all its borrowed
	// records before sending the writer through structural split planning.
	count := path.leaf.Len()
	if !found && !deleting {
		rowLimit := storeio.CommonPrimaryLeafWideSlots
		if largeUnindexed {
			rowLimit = storeio.CompactPrimaryStripeMaxRows
		}
		if count >= rowLimit || count >= primarySplitFullLeafRows && path.leafExtent() == storeio.CommonPrimaryLeafMaxExtentBytes {
			c.primaryLeafSplitRequired.Add(1)
			return nil, 0, 0, errPrimaryLeafCapacity
		}
		count++
	}
	rows := appendLeafRecords(slices.Grow(c.structuralRows[:0], count), &path.leaf)
	at := len(rows)
	for rank := range rows {
		order := bytes.Compare(rows[rank].Key, key)
		if order >= 0 {
			at = rank
			break
		}
	}
	newSlot := slot
	switch {
	case deleting:
		if at >= len(rows) || !bytes.Equal(rows[at].Key, key) {
			return nil, 0, 0, storeio.ErrCommonPrimaryLeafNotFound
		}
		copy(rows[at:], rows[at+1:])
		rows[len(rows)-1] = storeio.CommonPrimaryLeafRecord{}
		rows = rows[:len(rows)-1]
	case found:
		if at >= len(rows) || !bytes.Equal(rows[at].Key, key) {
			return nil, 0, 0, storeio.ErrCommonPrimaryLeafNotFound
		}
		rows[at].Value = value
	default:
		rows = append(rows, storeio.CommonPrimaryLeafRecord{})
		copy(rows[at+1:], rows[at:])
		rows[at] = storeio.CommonPrimaryLeafRecord{Key: key, Value: value}
	}
	c.structuralRows = rows
	if len(rows) <= storeio.CommonPrimaryLeafWideSlots {
		placeCompactSlots(rows)
	}
	if !deleting {
		newSlot = rows[at].Slot
	}
	page, err := storeio.EncodeBestCompactPrimaryStripe(
		c.primaryLeafScratch,
		storeio.CommonPrimaryLeafHeader{
			StoreID: c.storeID, Generation: generation,
			Bucket: path.leaf.Header().Bucket,
		},
		c.storeID, rows, c.primaryUnifiedBuilder,
	)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		c.primaryLeafSplitRequired.Add(1)
		return nil, 0, 0, errPrimaryLeafCapacity
	}
	if err != nil {
		return nil, 0, 0, err
	}
	return page, len(page), newSlot, nil
}

func documentCountAfterMutation(current uint64, deleting, found bool) uint64 {
	if deleting {
		return current - 1
	}
	if !found {
		return current + 1
	}
	return current
}

func (c *Table) primaryWriteTxOptions(
	state *fileStoreState,
	generation uint64,
) storeio.WriteTransactionOptions {
	return storeio.WriteTransactionOptions{
		StoreID:          c.storeID,
		Generation:       generation,
		PageSize:         uint32(c.options.PageSize),
		FileEnd:          state.fileEnd,
		NextLogicalID:    state.root.NextLogicalID,
		Reusable:         c.reusable,
		ReuseJournal:     c.reuseJournal,
		ReusableIndex:    &c.freeExtentIndex,
		ReusablePromoter: c.reusableExtentPromoter(),
	}
}

func (c *Table) primaryMutationBounds(
	tx *storeio.WriteTransaction,
) storeio.GlobalTabletCatalogBounds {
	return storeio.GlobalTabletCatalogBounds{
		StoreID: c.storeID, SelectedRootGeneration: tx.Generation(),
		FileEnd: tx.FileEnd(), NextLogicalID: tx.NextLogicalID(),
	}
}

// primaryLeafBounds are the leaf-admission bounds for the published state.
func (c *Table) primaryLeafBounds(
	state *fileStoreState,
) storeio.CommonPrimaryLeafBounds {
	return storeio.CommonPrimaryLeafBounds{
		FileEnd:           state.fileEnd,
		NextLogicalID:     state.root.NextLogicalID,
		AllocationQuantum: state.root.PageSize,
	}
}

// primaryMutationLeafBounds are the leaf-admission bounds for a leaf encoded
// mid-transaction: a value's overflow chain minted in tx advances FileEnd and
// NextLogicalID, so the leaf that embeds the fresh head reference must validate
// against the transaction's advanced ceilings, not the published state's.
func (c *Table) primaryMutationLeafBounds(
	tx *storeio.WriteTransaction,
) storeio.CommonPrimaryLeafBounds {
	return storeio.CommonPrimaryLeafBounds{
		FileEnd:           tx.FileEnd(),
		NextLogicalID:     tx.NextLogicalID(),
		AllocationQuantum: uint32(c.options.PageSize),
	}
}

func (c *Table) appendPrimaryRetirement(
	state *fileStoreState,
	ref storeio.PageRef,
) error {
	if ref == (storeio.PageRef{}) {
		return nil
	}
	if len(c.retireScratch) == cap(c.retireScratch) {
		return storeio.ErrRetiredExtentCapacity
	}
	c.retireScratch = append(c.retireScratch, storeio.FreeExtent{
		Offset: ref.Offset, Length: uint64(ref.Length),
		RetiredGeneration: state.root.Generation,
	})
	c.rememberRetiredRef(ref)
	return nil
}

// extractNeverDurableRetirements completes the one-publication-late handoff.
// PublishInlineRetiring appended only records whose exact older pending writes
// it transitioned to superseded under the committer checkpoint mutex. The
// caller has since made those refs unreachable in PageCache while the
// snapshot gate and direct-reader fence still exclude every old reader.
//
// The extents move into retirementAbsorbed rather than directly into the
// allocator. refreshReusableFor merges that bounded batch before the next
// transaction, so ordinary ReuseEdits record the mandatory free-log delete or
// shortened-set if the next generation consumes one.
func (c *Table) extractNeverDurableRetirements(start int) {
	if c == nil || c.reclaimer == nil ||
		start < 0 || start > len(c.retirementAbsorbed) {
		return
	}
	c.retirementAbsorbed = c.reclaimer.ExtractRetiredExact(
		c.retirementAbsorbed[:start],
		c.retirementAbsorbed[start:],
	)
	var reclaimed uint64
	for _, extent := range c.retirementAbsorbed[start:] {
		reclaimed += extent.Length
	}
	c.neverDurableReclaimedBytes.Add(reclaimed)
}

// neverDurableRetirementOutput caps the optimization by both its fixed scratch
// and the allocator's remaining authoritative free-set room. The transaction
// may already have consumed whole reusable entries whose zero lengths are not
// removed until finalizeReusable; counting those entries as still live is a
// conservative O(1) bound. It can delay a candidate by one publication, while
// scanning the entire free set here would tax every mutation merely to recover
// room that finalize creates immediately afterward. Candidates beyond the
// bound stay in the reclaimer and take the ordinary fallback-generation path.
func (c *Table) neverDurableRetirementOutput() []storeio.FreeExtent {
	if c == nil {
		return nil
	}
	used := len(c.retirementAbsorbed)
	// An exact-root bank may still select an older complete graph while this
	// process has already published a newer in-memory root. Keep the
	// never-durable fast path disabled across that interval: the ordinary
	// generation fence must see every candidate until both banks advance.
	//
	// A WAL-backed group member is the exception. Its banks name only roots
	// the member flushed before the root vector was written, and a candidate
	// is extracted only when the committer proves its write was never handed
	// to the worker (see PublishInlineRetiring). No bank can reference such an
	// extent, so it is reusable as soon as readers allow, without waiting for
	// the next checkpoint to advance the floor.
	if exactFloor := c.exactRootRecoveryFloor.Load(); exactFloor != 0 && !c.HasWALBackedCheckpointGroup() {
		current := c.visibleLogicalViewNoError().generation
		if exactFloor <= current {
			return c.retirementAbsorbed[:used:used]
		}
	}
	room := min(
		cap(c.retirementAbsorbed)-used,
		c.freeSetLimit-len(c.reusable)-used,
	)
	if room < 0 {
		room = 0
	}
	return c.retirementAbsorbed[: used : used+room]
}

func (c *Table) removePrimaryEmptyLeaf() {
	for {
		current := c.primaryEmptyLeaves.Load()
		if current == 0 ||
			c.primaryEmptyLeaves.CompareAndSwap(current, current-1) {
			return
		}
	}
}

func (c *Table) stagePrimaryState(
	tx *storeio.WriteTransaction,
	old *fileStoreState,
	generation uint64,
	primaryRoot, freeHead storeio.PageRef,
	inlineFree *storeio.InlineFreeDelta,
	documentCount uint64,
) (*fileStoreState, storeio.InlineFreeDelta, error) {
	value, err := c.primaryStateValue(tx, old, generation, primaryRoot, freeHead, inlineFree, documentCount)
	if err != nil {
		return nil, storeio.InlineFreeDelta{}, err
	}
	return c.nextFileState(value.root, value.fileEnd, value.freeHead), *inlineFree, nil
}

func (c *Table) primaryStateValue(
	tx *storeio.WriteTransaction,
	old *fileStoreState,
	generation uint64,
	primaryRoot, freeHead storeio.PageRef,
	inlineFree *storeio.InlineFreeDelta,
	documentCount uint64,
) (fileStoreState, error) {
	if inlineFree == nil || inlineFree.ExternalPrev() != freeHead {
		return fileStoreState{},
			storeio.ErrFreeLogCorrupt
	}
	root := old.root
	root.Generation = generation
	root.DocumentCount = documentCount
	root.NextLogicalID = tx.NextLogicalID()
	root.PrimaryRoot = primaryRoot
	if c.journalID != ([16]byte{}) {
		root.JournalID = c.journalID
	}
	if wm := c.effectiveTxnWatermark(storeio.TxnWatermark{}); wm != (storeio.TxnWatermark{}) {
		root.TxnWatermark = advanceTxnWatermark(root.TxnWatermark, wm)
	}
	return fileStoreState{root: root, fileEnd: tx.FileEnd(), freeHead: freeHead}, nil
}

func (c *Table) publishPrimaryMutationInline(
	tx *storeio.WriteTransaction,
	root storeio.StateRoot,
	nextInline storeio.InlineFreeDelta,
	retiring bool,
) error {
	if retiring {
		absorbed := c.retirementAbsorbed
		extracted, err := tx.PublishInlineRetiring(
			root, nextInline,
			c.retireRefScratch, c.retireScratch,
			c.neverDurableRetirementOutput(),
		)
		c.retirementAbsorbed = absorbed[:len(extracted)]
		if err != nil {
			clear(c.retirementAbsorbed[len(absorbed):])
			c.retirementAbsorbed = absorbed
		}
		return err
	}
	return tx.PublishInline(root, nextInline)
}

func (c *Table) publishPrimaryLeafStateLocked(
	route storeio.ResidentPrimaryRoute,
	nextLeaf storeio.PageRef,
	nextState *fileStoreState,
	preparedExact primaryExactPrepared,
) {
	c.primaryRouter.Load().UpdateLeaf(
		route, nextLeaf, nextState.root.Generation,
	)
	c.installPrimaryExactResidentLocked(preparedExact)
	c.pageValidator.update(nextState)
	c.publishFileState(nextState)
}

func (c *Table) publishStagedPrimaryMutation(
	tx *storeio.WriteTransaction,
	nextState *fileStoreState,
	nextInline storeio.InlineFreeDelta,
	freeLog freeLogCommit,
	route storeio.ResidentPrimaryRoute,
	nextLeaf storeio.PageRef,
	preparedExact primaryExactPrepared,
) error {
	absorbedStart := len(c.retirementAbsorbed)
	if !c.buffered() {
		if err := c.publishPrimaryMutationInline(tx, nextState.root, nextInline, false); err != nil {
			return err
		}
		c.finalizeReusable()
		c.commitFreeLog(freeLog)
		c.inlineFree = nextInline
		c.snapshotGate.Lock()
		c.publishPrimaryLeafStateLocked(route, nextLeaf, nextState, preparedExact)
		c.snapshotGate.Unlock()
		return nil
	}

	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	if err := c.publishPrimaryMutationInline(tx, nextState.root, nextInline, retiring); err != nil {
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return err
	}
	c.publishPrimaryLeafStateLocked(route, nextLeaf, nextState, preparedExact)
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.extractNeverDurableRetirements(absorbedStart)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	// A snapshot-contended buffered mutation publishes a fresh primary root with no
	// flush, exactly like a materialize. Record it as the checkpoint base so the
	// next materialize allocates past this cut's FileEnd and retires its root, not
	// a stale durableState's. See primaryCheckpointBase.
	c.primaryCheckpointBase = nextState
	return nil
}
