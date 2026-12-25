package durable

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// Off-writer staging of a new index's pages.
//
// Publishing an index used to allocate, encode and stage every leaf pack of
// the new index inside the publication transaction, under the writer. The
// hold grew with the index, and the transaction's fixed page arena bounded
// how large an index could be built at all.
//
// The build now measures the packs of its prepared base off the writer,
// reserves exactly that many bytes and logical IDs at the file end in one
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

// onlineIndexStagingBatchBytes bounds the off-writer write buffer. Packs are
// written in offset order, so one positional write covers many of them.
const onlineIndexStagingBatchBytes = 1 << 20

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

// onlineIndexStagingSink places packs contiguously from a base offset. With
// no file it only measures, so the reservation can be exact; the second pass
// over the same leaves produces byte-identical extents.
type onlineIndexStagingSink struct {
	c          *Table
	measure    bool
	base       uint64
	limit      uint64
	generation uint64
	nextID     uint64
	idLimit    uint64
	used       uint64
	pages      uint64
	buffer     []byte
	bufferAt   uint64
	page       onlineIndexStagingPage
	written    []storeio.PageRef
}

type onlineIndexStagingPage struct {
	sink  *onlineIndexStagingSink
	ref   storeio.PageRef
	bytes []byte
}

func (p *onlineIndexStagingPage) Bytes() []byte        { return p.bytes }
func (p *onlineIndexStagingPage) Ref() storeio.PageRef { return p.ref }
func (p *onlineIndexStagingPage) Stage() error {
	s := p.sink
	if s.measure {
		return nil
	}
	header, _, err := storeio.OpenPage(p.bytes)
	if err != nil {
		return err
	}
	if header.StoreID != s.c.storeID || header.Generation != s.generation ||
		header.LogicalID != p.ref.LogicalID || header.Kind != p.ref.Kind ||
		header.PageSize != p.ref.Length {
		return fmt.Errorf("%w: staged index page identity", storeio.ErrInvalidWrite)
	}
	s.written = append(s.written, p.ref)
	return nil
}

func (s *onlineIndexStagingSink) AllocatePage(
	kind storeio.PageKind, length uint32, logicalID uint64,
) (storeio.PrimaryGraphBuildPage, error) {
	if length == 0 || logicalID != 0 {
		return nil, storeio.ErrInvalidWrite
	}
	if !s.measure {
		if uint64(length) > s.limit-s.used || s.nextID >= s.idLimit {
			return nil, fmt.Errorf("%w: staged index exceeds its reservation", storeio.ErrInvalidWrite)
		}
		if len(s.buffer)+int(length) > cap(s.buffer) {
			if err := s.flush(); err != nil {
				return nil, err
			}
		}
	}
	at := len(s.buffer)
	if s.measure {
		at = 0
		s.buffer = s.buffer[:0]
	}
	if cap(s.buffer)-at < int(length) {
		s.buffer = slices.Grow(s.buffer[:at], int(length))
	}
	s.buffer = s.buffer[:at+int(length)]
	bytes := s.buffer[at : at+int(length)]
	clear(bytes)
	s.page = onlineIndexStagingPage{
		sink: s,
		ref: storeio.PageRef{
			Offset: s.base + s.used, LogicalID: s.nextID,
			Generation: s.generation, Length: length, Kind: kind,
		},
		bytes: bytes,
	}
	s.used += uint64(length)
	s.nextID++
	s.pages++
	return &s.page, nil
}

// flush writes the buffered packs at their region offsets.
func (s *onlineIndexStagingSink) flush() error {
	for at := 0; at < len(s.buffer); {
		n, err := s.c.file.WriteAt(s.buffer[at:], int64(s.bufferAt)+int64(at))
		if err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("%w: zero-length staging write", storeio.ErrInvalidWrite)
		}
		at += n
	}
	s.bufferAt += uint64(len(s.buffer))
	s.buffer = s.buffer[:0]
	return nil
}

func (s *onlineIndexStagingSink) StoreIdentity() [16]byte    { return s.c.storeID }
func (s *onlineIndexStagingSink) BuildGeneration() uint64    { return s.generation }
func (s *onlineIndexStagingSink) BuildFileEnd() uint64       { return s.base + s.limit }
func (s *onlineIndexStagingSink) BuildNextLogicalID() uint64 { return s.nextID }
func (s *onlineIndexStagingSink) MaxBuildPageBytes() int     { return int(s.c.options.MaxPageSize) }

// stageOnlineIndexLeaves packs leaves through sink. It assigns region refs to
// every leaf when sink writes, and restores unassigned refs after measuring.
func (c *Table) stageOnlineIndexLeaves(
	sink *onlineIndexStagingSink, indexID uint32, leaves []primaryExactLeaf,
	encoder *storeio.PrimaryExactPackEncoder, wire *[]byte,
) error {
	_, err := stagePackedExactLeaves(
		sink, uint32(c.options.PageSize), uint32(c.options.MaxPageSize),
		indexID, leaves, nil, encoder, wire,
	)
	if sink.measure || err != nil {
		for i := range leaves {
			leaves[i].ref, leaves[i].member = storeio.PageRef{}, 0
		}
	}
	return err
}

// stageOnlineIndexOffWriter measures, reserves and writes the target index's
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
	var encoder storeio.PrimaryExactPackEncoder
	var wire []byte
	measure := onlineIndexStagingSink{c: c, measure: true, generation: 1, nextID: 1}
	if err := c.stageOnlineIndexLeaves(&measure, targetID, leaves, &encoder, &wire); err != nil {
		return nil, err
	}
	if measure.used == 0 {
		return nil, nil
	}

	owner.lock(c)
	staging, err := c.reserveOnlineIndexStagingLocked(owner, measure.used, measure.pages)
	if err != nil {
		if err = owner.relieve(c, err); err == nil {
			staging, err = c.reserveOnlineIndexStagingLocked(owner, measure.used, measure.pages)
		}
	}
	owner.unlock(c)
	if err != nil {
		return nil, err
	}

	sink := onlineIndexStagingSink{
		c: c, base: staging.region.Offset, limit: staging.region.Length,
		generation: staging.generation,
		nextID:     staging.firstID, idLimit: staging.firstID + staging.ids,
		buffer:   make([]byte, 0, max(onlineIndexStagingBatchBytes, int(c.options.MaxPageSize))),
		bufferAt: staging.region.Offset,
		written:  make([]storeio.PageRef, 0, measure.pages),
	}
	err = c.stageOnlineIndexLeaves(&sink, targetID, leaves, &encoder, &wire)
	if err == nil {
		err = sink.flush()
	}
	if err == nil {
		// The publication's own checkpoint barrier covers these writes on
		// every device backend today, but a per-write data-sync backend would
		// not. One barrier per build, off the writer, keeps the region's
		// durability independent of how the committer syncs its own pages.
		err = pageio.DataSync(c.file)
	}
	if err == nil && (sink.used != staging.region.Length || sink.pages != staging.ids) {
		err = fmt.Errorf("%w: staged index pages differ from their measurement", storeio.ErrInvalidWrite)
	}
	staging.written = sink.written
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
		c.options.maxTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize: uint32(c.options.PageSize),
			FileEnd:  state.fileEnd, NextLogicalID: state.root.NextLogicalID,
			Reusable: c.reusable, ReuseJournal: c.reuseJournal,
			ReusableIndex:    &c.freeExtentIndex,
			ReusablePromoter: c.reusableExtentPromoter(),
		},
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
	if err := c.reserveFileRetirements(); err != nil {
		return nil, err
	}
	retirementReserved = true
	if bytes != 0 {
		// Recovery rejects a root whose file end exceeds the apparent file
		// size, and this root may become durable before the region is
		// written. The region stays sparse until written.
		if err := c.extendFileToLocked(nextState.fileEnd); err != nil {
			return nil, err
		}
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	absorbedStart := len(c.retirementAbsorbed)
	if retiring {
		absorbed := c.retirementAbsorbed
		var extracted []storeio.FreeExtent
		extracted, err = tx.PublishInlineRetiring(
			nextState.root, nextInline,
			c.retireRefScratch, c.retireScratch,
			c.neverDurableRetirementOutput(),
		)
		c.retirementAbsorbed = absorbed[:len(extracted)]
	} else {
		err = tx.PublishInline(nextState.root, nextInline)
	}
	if err != nil {
		clear(c.retirementAbsorbed[absorbedStart:])
		c.retirementAbsorbed = c.retirementAbsorbed[:absorbedStart]
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return nil, err
	}
	abort = false
	c.primaryRouter.Load().AdvanceGeneration(generation)
	c.pageValidator.update(nextState)
	c.declareSameRows(nextState.root.Generation)
	c.publishFileState(nextState)
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.extractNeverDurableRetirements(absorbedStart)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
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
	slices.SortFunc(live, func(a, b storeio.PageRef) int { return cmp.Compare(a.Offset, b.Offset) })
	live = slices.Compact(live)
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
		c.rememberRetiredRef(dead)
		if hole.Length != 0 && hole.Offset+hole.Length == dead.Offset {
			hole.Length += uint64(dead.Length)
			continue
		}
		if err := c.appendExtentRetirement(state, hole); err != nil {
			return err
		}
		hole = storeio.FreeExtent{Offset: dead.Offset, Length: uint64(dead.Length)}
	}
	if at != len(live) {
		return storeio.ErrPrimaryExactIndexCorrupt
	}
	return c.appendExtentRetirement(state, hole)
}
