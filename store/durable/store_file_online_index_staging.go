package durable

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibekit/cores"
	"github.com/thesyncim/vibekit/pageio"
)

// Off-writer staging of a new index's pages.
//
// Publishing an index used to allocate, encode and stage every leaf pack of
// the new index inside the publication transaction, under the writer. The
// hold grew with the index, and the transaction's fixed page arena bounded
// how large an index could be built at all.
//
// The build now compresses the packs of its prepared base off the writer, on
// all cores, reserves exactly their bytes and logical IDs at the file end in one
// short commit, and writes the packs into the reserved region without the
// writer. The root names the region (StateRoot.StagingRegion) for as long as
// it exists. The region is neither reachable nor free: no allocator, free-log
// fold, hole punch or tail trim ever sees it, so those paths need no
// exception for it. The publication stages only the leaves the closing fold
// re-cut, clears the root's region and retires, in the same commit, the
// region pages the published index does not reference. A store reopened with
// a region still named releases it whole, because nothing durable can
// reference it. Pages carry the reservation's generation, which is at or
// below every root that can name them.

// onlineIndexStagingBatchBytes is how much one positional write covers.
const onlineIndexStagingBatchBytes = 256 << 10

// onlineIndexAfterStageHook runs, in tests, after a build wrote its packs into
// the staging region and before it takes the writer to close. An error
// abandons the build.
var onlineIndexAfterStageHook func() error

// onlineIndexStaging is one build's reservation and the packs written into it.
type onlineIndexStaging struct {
	region     storeio.FreeExtent
	generation uint64
	firstID    uint64
	ids        uint64
	// written lists every pack in the region, in offset order.
	written []storeio.PageRef
}

// onlineIndexPack is one pack of the leaves [first, end).
type onlineIndexPack struct {
	first, end int
	wire       []byte
	offset     uint64 // in the region
	extent     uint32
}

// encodeOnlineIndexPacks compresses the leaves into packs and places them one
// after another. It returns them and the bytes they take.
func (c *Table) encodeOnlineIndexPacks(indexID uint32, leaves []primaryExactLeaf) ([]onlineIndexPack, uint64, error) {
	pageSize, maxPageSize := uint32(c.options.PageSize), uint32(c.options.MaxPageSize)
	limit := storeio.IndexTermLeafPackCutBudget(maxPageSize)
	var packs []onlineIndexPack
	used := 0
	for i := range leaves {
		size := len(leaves[i].encoded)
		if len(leaves[i].firstKey) == 0 || !storeio.PrimaryExactPackHasRoom(0, 0, size, limit) {
			return nil, 0, storeio.ErrInvalidWrite
		}
		last := len(packs) - 1
		if last < 0 || !storeio.PrimaryExactPackHasRoom(i-packs[last].first, used, size, limit) {
			packs = append(packs, onlineIndexPack{first: i})
			last, used = last+1, 0
		}
		packs[last].end = i + 1
		used += size
	}
	workers := cores.Count()
	encoders := make([]struct {
		storeio.PrimaryExactPackEncoder
		wire  []byte
		chunk []byte
	}, workers)
	err := eachInParallel(workers, len(packs), func(worker, i int) (err error) {
		encoder, pack := &encoders[worker], &packs[i]
		if encoder.wire == nil {
			if err := encoder.Prepare(storeio.PrimaryExactPackMaxMembers, limit); err != nil {
				return err
			}
			encoder.wire = make([]byte, 0, storeio.PrimaryExactPackMaxPayloadBytes)
		}
		encoder.Reset()
		for at := pack.first; at < pack.end; at++ {
			if err := encoder.Append(indexID, leaves[at].encoded); err != nil {
				return err
			}
		}
		if encoder.wire, err = encoder.Encode(encoder.wire[:0], int(pageSize)); err != nil {
			return err
		}
		var ok bool
		if pack.extent, ok = primaryExactPackExtent(len(encoder.wire), pageSize, maxPageSize); !ok {
			return fmt.Errorf("%w: exact pack extent", storeio.ErrPrimaryExactIndexCorrupt)
		}
		if cap(encoder.chunk)-len(encoder.chunk) < len(encoder.wire) {
			encoder.chunk = make([]byte, 0, max(onlineIndexStagingBatchBytes, len(encoder.wire)))
		}
		start := len(encoder.chunk)
		encoder.chunk = append(encoder.chunk, encoder.wire...)
		pack.wire = encoder.chunk[start:len(encoder.chunk):len(encoder.chunk)]
		return nil
	})
	total := uint64(0)
	for i := range packs {
		packs[i].offset = total
		total += uint64(packs[i].extent)
	}
	return packs, total, err
}

// writeOnlineIndexPacks writes the packs into their region and returns their
// references.
func (c *Table) writeOnlineIndexPacks(
	staging *onlineIndexStaging, packs []onlineIndexPack, leaves []primaryExactLeaf,
) ([]storeio.PageRef, error) {
	var writes []int // the first pack of each
	for i := range packs {
		if len(writes) == 0 || packs[i].offset+uint64(packs[i].extent)-packs[writes[len(writes)-1]].offset > onlineIndexStagingBatchBytes {
			writes = append(writes, i)
		}
	}
	workers := cores.Count()
	buffers := make([][]byte, workers)
	refs := make([]storeio.PageRef, len(packs))
	return refs, eachInParallel(workers, len(writes), func(worker, w int) error {
		first, end := writes[w], len(packs)
		if w+1 < len(writes) {
			end = writes[w+1]
		}
		buffer := buffers[worker][:0]
		for i := first; i < end; i++ {
			pack := &packs[i]
			at := len(buffer)
			buffer = slices.Grow(buffer, int(pack.extent))[:at+int(pack.extent)]
			page := buffer[at:]
			clear(page)
			refs[i] = storeio.PageRef{
				Offset: staging.region.Offset + pack.offset, LogicalID: staging.firstID + uint64(i),
				Generation: staging.generation, Length: pack.extent, Kind: storeio.PagePrimaryExactPack,
			}
			if _, err := storeio.EncodePrimaryExactPackPage(
				page, c.storeID, staging.generation, refs[i].LogicalID, pack.wire,
			); err != nil {
				return err
			}
			pack.wire = nil
			for at := pack.first; at < pack.end; at++ {
				leaves[at].ref, leaves[at].member = refs[i], uint16(at-pack.first)
			}
		}
		buffers[worker] = buffer
		_, err := c.file.WriteAt(buffer, int64(refs[first].Offset))
		return err
	})
}

// stageOnlineIndexOffWriter encodes, reserves and writes the target index's
// packs of a prepared base. Only the reservation commit holds the writer.
// The returned staging is owned by the caller, which must hand it to the
// publication or release it.
func (c *Table) stageOnlineIndexOffWriter(
	owner indexDDLOwner, epoch *primaryExactEpoch, targetID uint32,
) (*onlineIndexStaging, error) {
	if epoch == nil || int(targetID) >= len(epoch.exact) {
		return nil, storeio.ErrInvalidWrite
	}
	leaves := epoch.exact[targetID].leaves
	if len(leaves) == 0 {
		return nil, nil
	}
	for i := range leaves {
		if leaves[i].ref != (storeio.PageRef{}) {
			return nil, storeio.ErrInvalidWrite
		}
	}
	packs, size, err := c.encodeOnlineIndexPacks(targetID, leaves)
	if err != nil {
		return nil, err
	}

	owner.lock(c)
	staging, err := c.reserveOnlineIndexStagingLocked(owner, size, uint64(len(packs)))
	if err != nil {
		if err = owner.relieve(c, err); err == nil {
			staging, err = c.reserveOnlineIndexStagingLocked(owner, size, uint64(len(packs)))
		}
	}
	owner.unlock(c)
	if err != nil {
		return nil, err
	}

	staging.written, err = c.writeOnlineIndexPacks(staging, packs, leaves)
	if err == nil {
		// The publication's own checkpoint barrier covers these writes on
		// every device backend today, but a per-write data-sync backend would
		// not. One barrier per build, off the writer, keeps the region's
		// durability independent of how the committer syncs its own pages.
		err = pageio.DataSync(c.file)
	}
	if err != nil {
		for i := range leaves {
			leaves[i].ref, leaves[i].member = storeio.PageRef{}, 0
		}
		return nil, errors.Join(err, c.abandonOnlineIndexStaging(owner, staging))
	}
	return staging, nil
}

// abandonOnlineIndexStaging releases a staging region that will not be
// published. Failing to release it leaves the root naming it, and the next
// publication or open releases it.
func (c *Table) abandonOnlineIndexStaging(
	owner indexDDLOwner, staging *onlineIndexStaging,
) error {
	if staging == nil {
		return nil
	}
	owner.lock(c)
	defer owner.unlock(c)
	if c.closed {
		return nil
	}
	state := c.state.Load()
	if state == nil || state.root.StagingRegion != staging.region {
		return nil
	}
	_, err := c.commitStagingRegionLocked(owner, 0, 0)
	if err != nil {
		if err = owner.relieve(c, err); err == nil {
			_, err = c.commitStagingRegionLocked(owner, 0, 0)
		}
	}
	return err
}

// releaseStagingRegionLocked releases a region the root still names but no
// build owns, such as one left by a crash. The caller holds the writer.
func (c *Table) releaseStagingRegionLocked(owner indexDDLOwner) error {
	state := c.state.Load()
	if state == nil || state.root.StagingRegion == (storeio.FreeExtent{}) {
		return nil
	}
	_, err := c.commitStagingRegionLocked(owner, 0, 0)
	return err
}

// releaseStagingRegionAtOpen releases, at open, a region a crash left named.
// owner is the WAL-backed group that owns c, or the zero owner.
func (c *Table) releaseStagingRegionAtOpen(owner indexDDLOwner) error {
	if c == nil {
		return nil
	}
	if state := c.state.Load(); state == nil ||
		state.root.StagingRegion == (storeio.FreeExtent{}) {
		return nil
	}
	owner.lock(c)
	defer owner.unlock(c)
	return c.releaseStagingRegionLocked(owner)
}

// reserveOnlineIndexStagingLocked reserves bytes and logical IDs at the file
// end and names the region in the root. Any region the root already names
// belongs to no live build (builds are serialized) and is released in the
// same commit.
func (c *Table) reserveOnlineIndexStagingLocked(
	owner indexDDLOwner, bytes, ids uint64,
) (*onlineIndexStaging, error) {
	if bytes == 0 || ids == 0 {
		return nil, storeio.ErrInvalidWrite
	}
	return c.commitStagingRegionLocked(owner, bytes, ids)
}

// commitStagingRegionLocked publishes one generation that retires the
// region the root names, if any, and, when bytes is non-zero, reserves and
// commitInlineRootLocked publishes nextState under the reader fence and commits
// the matching free log. Callers that already reserved retirements call
// publishInlineFencedLocked directly.
func (c *Table) commitInlineRootLocked(
	tx *storeio.WriteTransaction,
	generation uint64,
	nextState *fileStoreState,
	nextInline storeio.InlineFreeDelta,
	freeLog freeLogCommit,
	onPublish func(),
) (published bool, err error) {
	if err := c.reserveFileRetirements(); err != nil {
		return false, err
	}
	return true, c.publishInlineFencedLocked(tx, nextState, nextInline, freeLog, true, func() {
		if onPublish != nil {
			onPublish()
		}
		c.primaryRouter.Load().AdvanceGeneration(generation)
		c.pageValidator.update(nextState)
		c.publishFileState(nextState)
	})
}

func (c *Table) publishInlineFencedLocked(
	tx *storeio.WriteTransaction,
	nextState *fileStoreState,
	nextInline storeio.InlineFreeDelta,
	freeLog freeLogCommit,
	allowRetire bool,
	onPublish func(),
) error {
	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := allowRetire && !c.anyActiveReaders()
	absorbedStart := len(c.retirementAbsorbed)
	if err := c.publishPrimaryMutationInline(tx, nextState.root, nextInline, retiring); err != nil {
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return err
	}
	onPublish()
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.extractNeverDurableRetirements(absorbedStart)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	return nil
}

// names a new one. It changes nothing else.
func (c *Table) commitStagingRegionLocked(
	owner indexDDLOwner, bytes, ids uint64,
) (staging *onlineIndexStaging, err error) {
	if owner.group != nil {
		if err := owner.admitLocked(c); err != nil {
			return nil, err
		}
	}
	if c.closed {
		return nil, ErrClosed
	}
	if err := owner.flushPendingForStructural(c); err != nil {
		return nil, err
	}
	state := c.state.Load()
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return nil, storeio.ErrGenerationOrder
	}
	if err := c.refreshReusableFor(
		state, c.options.maxTransactionPages, c.options.freeFoldLimit,
	); err != nil {
		return nil, err
	}
	tx, err := c.beginWriteTransaction(
		c.options.maxTransactionPages, c.primaryWriteTxOptions(state, generation),
	)
	if err != nil {
		return nil, err
	}
	abort := true
	retirementReserved := false
	defer func() {
		if abort {
			if retirementReserved {
				_ = c.reclaimer.CancelRetiredGeneration(state.root.Generation)
			}
			err = errors.Join(err, tx.Abort())
		}
	}()
	c.retireScratch = c.retireScratch[:0]
	c.retireRefScratch = c.retireRefScratch[:0]
	if stale := state.root.StagingRegion; stale != (storeio.FreeExtent{}) {
		if err := c.appendExtentRetirement(state, stale); err != nil {
			return nil, err
		}
	}
	var region storeio.FreeExtent
	var reservation storeio.UnrootedGenerationReservation
	if bytes != 0 {
		if capacity := c.options.PhysicalCapacityBytes; capacity != 0 &&
			(state.fileEnd > capacity || bytes > capacity-state.fileEnd) {
			return nil, storeio.ErrPhysicalCapacity
		}
		reservation, err = tx.ReserveUnrootedGeneration(bytes, ids)
		if err != nil {
			return nil, err
		}
		region = storeio.FreeExtent{Offset: reservation.Offset, Length: reservation.Length}
	}
	freeLog, err := c.syncFreeLogFor(tx, state, c.options.freeFoldLimit)
	if err != nil {
		return nil, err
	}
	nextState, nextInline, err := c.stagePrimaryState(
		tx, state, generation, state.root.PrimaryRoot,
		freeLog.head, freeLog.inline, state.root.DocumentCount,
	)
	if err != nil {
		return nil, err
	}
	nextState.root.StagingRegion = region
	if bytes != 0 {
		// Recovery rejects a root whose file end exceeds the apparent file
		// size, and this root may become durable before the region is
		// written. The region stays sparse until written.
		if err := c.extendFileToLocked(nextState.fileEnd); err != nil {
			return nil, err
		}
	}
	retirementReserved, err = c.commitInlineRootLocked(tx, generation, nextState, nextInline, freeLog, nil)
	if err != nil {
		return nil, err
	}
	abort = false
	if bytes != 0 {
		staging = &onlineIndexStaging{
			region: region, generation: generation,
			firstID: reservation.FirstLogicalID, ids: reservation.LogicalIDCount,
		}
	}
	return staging, c.finishStructuralPublicationLocked(owner, nextState)
}

// finishStructuralPublicationLocked makes a DDL publication durable the way
// its lane requires: a WAL-backed member's generation is device-silent and
// the next group checkpoint names it; a deferred-canonical store flushes.
func (c *Table) finishStructuralPublicationLocked(
	owner indexDDLOwner, nextState *fileStoreState,
) error {
	if owner.group != nil {
		c.primaryCheckpointBase = nextState
		return nil
	}
	if c.deferredCanonicalLane() {
		return c.flushPublishedPhysicalLocked()
	}
	return nil
}

// extendFileToLocked grows the file to at least end without ever shrinking
// it: other writers' pages may already lie beyond end.
func (c *Table) extendFileToLocked(end uint64) error {
	if c.file == nil {
		return ErrClosed
	}
	if end <= c.observedFileSize {
		return nil
	}
	info, err := c.file.Stat()
	if err != nil {
		return err
	}
	if uint64(info.Size()) < end {
		if err := c.file.Truncate(int64(end)); err != nil {
			return err
		}
	}
	c.observedFileSize = max(c.observedFileSize, end, uint64(info.Size()))
	return nil
}

// appendExtentRetirement retires one never-referenced extent of a staging
// region at the outgoing generation.
func (c *Table) appendExtentRetirement(
	state *fileStoreState, extent storeio.FreeExtent,
) error {
	if extent.Length == 0 {
		return nil
	}
	if len(c.retireScratch) == cap(c.retireScratch) {
		return storeio.ErrRetiredExtentCapacity
	}
	c.retireScratch = append(c.retireScratch, storeio.FreeExtent{
		Offset: extent.Offset, Length: extent.Length,
		RetiredGeneration: state.root.Generation,
	})
	return nil
}

// retireStagingLeftoversLocked retires every part of the region the root
// names that the published index does not reference. Packs the closing fold
// re-cut, and every pack of a region no build owns, become free; adjacent
// leftovers coalesce into one extent. leaves are the published target
// index's leaves.
func (c *Table) retireStagingLeftoversLocked(
	state *fileStoreState, staging *onlineIndexStaging, leaves []primaryExactLeaf,
) error {
	region := state.root.StagingRegion
	if region == (storeio.FreeExtent{}) {
		if staging != nil {
			return storeio.ErrInvalidWrite
		}
		return nil
	}
	if staging == nil || staging.region != region {
		return c.appendExtentRetirement(state, region)
	}
	// A pack's members are consecutive leaves, but a re-cut member leaves
	// its siblings on either side, so a pack can recur after other packs.
	// Collect the distinct referenced region packs in offset order.
	live := make([]storeio.PageRef, 0, len(staging.written))
	for i := range leaves {
		ref := leaves[i].ref
		if ref.Offset < region.Offset || ref.Offset-region.Offset >= region.Length {
			continue
		}
		live = append(live, ref)
	}
	live = sortCompactPageRefs(live)
	var hole storeio.FreeExtent
	at := 0
	for _, dead := range staging.written {
		if at < len(live) && live[at] == dead {
			at++
			continue
		}
		if at < len(live) && live[at].Offset <= dead.Offset {
			// A referenced region page that the build did not write.
			return storeio.ErrPrimaryExactIndexCorrupt
		}
		var err error
		if hole, err = c.retireRefCoalesced(state, hole, dead); err != nil {
			return err
		}
	}
	if at != len(live) {
		return storeio.ErrPrimaryExactIndexCorrupt
	}
	return c.appendExtentRetirement(state, hole)
}

func sortCompactPageRefs(refs []storeio.PageRef) []storeio.PageRef {
	slices.SortFunc(refs, func(a, b storeio.PageRef) int { return cmp.Compare(a.Offset, b.Offset) })
	return slices.Compact(refs)
}

func (c *Table) retireRefCoalesced(
	state *fileStoreState, run storeio.FreeExtent, ref storeio.PageRef,
) (storeio.FreeExtent, error) {
	c.rememberRetiredRef(ref)
	if run.Length != 0 && run.Offset+run.Length == ref.Offset {
		run.Length += uint64(ref.Length)
		return run, nil
	}
	if err := c.appendExtentRetirement(state, run); err != nil {
		return run, err
	}
	return storeio.FreeExtent{Offset: ref.Offset, Length: uint64(ref.Length)}, nil
}
