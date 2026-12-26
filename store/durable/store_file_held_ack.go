package durable

import (
	"github.com/thesyncim/vibedb/internal/storeio"
)

// Held acknowledgements let a caller that already serializes its writers, such
// as a SQL database holding its lock, end that serialization before the journal
// sync. The writer appends its record and publishes the rows to later writers
// only: their view is writerCut. Readers keep the last synced cut, logicalCut,
// until a sync covers the record, so nothing a crash could take back is ever
// read. Writers that arrive during one sync share the next one.
//
// Only rows waiting in the overlay can be held, because a new physical root
// has no older cut for readers to stay on. Everything that publishes a root
// first settles, that is, syncs what is held.

// WriteAck is the outcome of the held writes of one table. Each must be waited
// for once.
type WriteAck struct {
	table  *Table
	ticket uint64
}

// Pending reports whether Wait may have to sync.
func (a WriteAck) Pending() bool {
	return a.table != nil && a.table.journalGroup.syncedAtomic.Load() < a.ticket
}

// SameTable reports whether one sync can cover both acknowledgements.
func (a WriteAck) SameTable(b WriteAck) bool { return a.table == b.table }

// Wait returns once the writes are durable and visible to readers.
func (a WriteAck) Wait() error {
	if a.table == nil {
		return nil
	}
	defer a.table.durabilityWait.Done()
	return a.table.journalGroupAwait(a.ticket)
}

// HoldAcks makes writes return before they are durable, until TakeAck. The
// caller excludes every other writer in between and does not report success
// before the acknowledgement's Wait returns nil. Table methods that read
// without a snapshot do not see held rows; SnapshotLatestInto does.
func (c *Table) HoldAcks() {
	c.writer.Lock()
	c.holdAcks = true
	c.writer.Unlock()
}

// TakeAck ends HoldAcks. The acknowledgement also covers the held writes of
// earlier callers, whose rows this one may have read.
func (c *Table) TakeAck() WriteAck {
	c.writer.Lock()
	defer c.writer.Unlock()
	c.holdAcks = false
	ticket := c.heldTicket
	if ticket == 0 || c.closed || c.journalGroup.syncedAtomic.Load() >= ticket {
		return WriteAck{}
	}
	c.durabilityWait.Add(1)
	return WriteAck{table: c, ticket: ticket}
}

// heldCut returns the cut to publish generation at when the staged write may
// be held.
func (c *Table) heldCut(base *fileStoreState, generation, documents uint64) (uint64, bool) {
	if !c.holdAcks || c.pendingSplitFence != 0 || !c.useSyncPointCut() {
		return 0, false
	}
	delta := int(documents - base.root.DocumentCount)
	if count, ok := fileLogicalDocumentCount(base.root.DocumentCount, delta); !ok || count != documents {
		return 0, false
	}
	return packFileLogicalCut(generation, delta)
}

// heldWrite is where the journal record of a held write begins and the cut that
// shows it. It is zero for a write that is durable already.
type heldWrite struct{ before, cut uint64 }

// journalOverlayMutationLocked makes one row mutation of the overlay durable, or
// only appends its record when the write may be held. root describes the table
// after the mutation.
func (c *Table) journalOverlayMutationLocked(
	deleting bool, key, value []byte, root storeio.StateRoot,
) (heldWrite, error) {
	cut, held := c.heldCut(c.state.Load(), root.Generation, root.DocumentCount)
	if !held {
		return heldWrite{}, c.journalBeforePublishLocked(deleting, root.Generation, key, value)
	}
	kind := uint16(storeio.RecoveryRecordKindPut)
	if deleting {
		kind = storeio.RecoveryRecordKindDelete
	}
	c.logRowChange(deleting, root.Generation, key, value)
	return c.journalHeldLocked(cut, kind, root.Generation, key, value)
}

// journalHeldLocked appends the record of a write to publish at a held cut.
func (c *Table) journalHeldLocked(
	cut uint64, kind uint16, generation uint64, key, value []byte,
) (heldWrite, error) {
	before := c.journal.Cursor()
	if _, err := c.journal.Append(kind, generation, key, value); err != nil {
		return heldWrite{}, c.poisonJournalCommitOutcomeUnknown(err)
	}
	return heldWrite{before: before, cut: cut}, nil
}

// journalHeldBatchLocked appends the planned batch's record to publish at a
// held cut.
func (c *Table) journalHeldBatchLocked(cut, generation uint64) (heldWrite, error) {
	before := c.journal.Cursor()
	if err := c.appendJournalBatchLocked(generation); err != nil {
		return heldWrite{}, c.poisonJournalCommitOutcomeUnknown(err)
	}
	return heldWrite{before: before, cut: cut}, nil
}

// publishOverlayMutationLocked shows the overlay's next generation, which root
// describes: to everyone, or to writers only when it is held. It runs under
// snapshotGate and the reader fence.
func (c *Table) publishOverlayMutationLocked(held heldWrite, mutations uint64, state *fileStoreState, root storeio.StateRoot) {
	if held.cut != 0 {
		c.holdPublished(held, mutations)
		return
	}
	c.primaryRouter.Load().AdvanceGeneration(root.Generation)
	next, cut := c.prepareOverlayPublication(state, root)
	c.publishOverlayState(next, cut, root.Generation)
}

// holdPublished shows a held write, whose record is in the journal, to writers.
func (c *Table) holdPublished(held heldWrite, mutations uint64) {
	c.writerCut.Store(held.cut)
	c.heldGeneration = fileLogicalCutGeneration(held.cut)
	c.checkRowChanges(c.heldGeneration)
	c.pageValidator.advanceGeneration(c.heldGeneration)
	g := &c.journalGroup
	g.mu.Lock()
	g.deposited++
	g.depositedBytes += c.journal.Cursor() - held.before
	g.depositedMutations += mutations
	g.depositedCut = held.cut
	c.heldTicket = g.deposited
	g.mu.Unlock()
	c.journalAcks.Add(1)
}

// showHeldCut lets readers see everything up to a synced cut. The caller holds
// journalGroup.mu and has checked that no later sync did so already.
func (c *Table) showHeldCut(cut uint64) {
	if cut == 0 {
		return
	}
	c.primaryRouter.Load().AdvanceGeneration(fileLogicalCutGeneration(cut))
	c.logicalCut.Store(cut)
}

// settleHeldLocked syncs what is held, before a new root replaces the cut that
// readers stay on. The caller holds writer.
func (c *Table) settleHeldLocked() error {
	if c.heldGeneration == 0 {
		return nil
	}
	if err := c.journalGroupAwait(c.heldTicket); err != nil {
		return err
	}
	c.heldGeneration = 0
	return nil
}

// settleUnheldLocked settles for a caller about to report on rows it found, or
// did not find, without a write of its own.
func (c *Table) settleUnheldLocked() error {
	if c.holdAcks {
		return nil
	}
	return c.settleHeldLocked()
}

// heldSyncedLocked shows held rows after a sync by the writer itself. The
// caller holds writer.
func (c *Table) heldSyncedLocked() {
	if c.heldGeneration == 0 {
		return
	}
	c.heldGeneration = 0
	c.journalGroup.recycleAdvance(c)
}

// routerAt reports whether the router serves the writer's state. Readers' cut
// and with it the router's generation trail while rows are held.
func (c *Table) routerAt(router *storeio.ResidentPrimaryRouter, state *fileStoreState) bool {
	return router.Generation() == state.root.Generation ||
		c.heldGeneration != 0 && c.heldGeneration == state.root.Generation
}

// Settle makes every held write durable and visible to readers.
func (c *Table) Settle() error {
	if c.writerCut.Load() == c.logicalCut.Load() {
		return nil
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	return c.settleHeldLocked()
}

// LatestGeneration is Generation for a writer among held writes.
func (c *Table) LatestGeneration() uint64 {
	if c.writerCut.Load() == c.logicalCut.Load() {
		return c.Generation()
	}
	c.writer.RLock()
	defer c.writer.RUnlock()
	view, _ := c.writerLogicalView()
	return view.generation
}

// LatestContainsKey is ContainsKey for a writer among held writes.
// LatestContainsKey reports whether key exists at writerCut.
func (c *Table) LatestContainsKey(key []byte) (bool, error) {
	_, found, handled, err := c.latestRow(nil, key, false)
	if !handled {
		return c.ContainsKey(key)
	}
	return found, err
}

// LatestContainsKeys checks existence of every key in keys at a single
// consistent writerCut, acquiring c.writer.RLock() once and reusing the pinned
// leaf lease across consecutive keys landing in the same bucket.
func (c *Table) LatestContainsKeys(keys [][]byte, found []bool) error {
	n := len(keys)
	if n == 0 {
		return nil
	}
	if n == 1 {
		f, err := c.LatestContainsKey(keys[0])
		found[0] = f
		return err
	}
	if c.writerCut.Load() == c.logicalCut.Load() {
		for i, k := range keys {
			f, err := c.ContainsKey(k)
			if err != nil {
				return err
			}
			found[i] = f
		}
		return nil
	}
	c.writer.RLock()
	defer c.writer.RUnlock()
	view, ok := c.writerLogicalView()
	if !ok || view.state == nil || c.closed {
		c.writer.RUnlock()
		var firstErr error
		for i, k := range keys {
			f, err := c.ContainsKey(k)
			if err != nil {
				firstErr = err
				break
			}
			found[i] = f
		}
		c.writer.RLock()
		return firstErr
	}
	router := c.primaryRouter.Load()
	overlay := c.overlay()
	storeID, bounds := view.state.root.StoreID, c.primaryLeafBounds(view.state)
	var (
		hasLease    bool
		leaseBucket storeio.BucketID
		lease       storeio.PageLease
	)
	releaseLease := func() {
		if hasLease {
			lease.Release()
			hasLease = false
		}
	}
	defer releaseLease()
	for i, key := range keys {
		if len(key) == 0 || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
			releaseLease()
			c.writer.RUnlock()
			f, err := c.ContainsKey(key)
			c.writer.RLock()
			if err != nil {
				return err
			}
			found[i] = f
			continue
		}
		route, ok := router.Route(key)
		if !ok {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		_, disposition, _ := overlay.lookup(route.Bucket, route.Hash, key, view.generation)
		switch disposition {
		case primaryUnifiedOverlayDeleted:
			found[i] = false
			continue
		case primaryUnifiedOverlayValue:
			found[i] = true
			continue
		}
		if !hasLease || leaseBucket != route.Bucket {
			releaseLease()
			var err error
			lease, err = router.AcquireLeaf(c.cache, route)
			if err != nil {
				return err
			}
			leaseBucket = route.Bucket
			hasLease = true
		}
		f, err := primaryLeafContains(&lease, storeID, route.Bucket, route.Hash, key, bounds)
		if err != nil {
			return err
		}
		found[i] = f
	}
	return nil
}

// LatestAppendDocument is AppendDocument for a writer among held writes.
func (c *Table) LatestAppendDocument(dst, key []byte) ([]byte, bool, error) {
	out, found, handled, err := c.latestRow(dst, key, true)
	if !handled {
		return c.AppendDocument(dst, key)
	}
	return c.decodeAppended(out, len(dst), found, err)
}

// WarmKey loads the leaf that key belongs to, unless it is cached. A statement
// calls it before it takes the lock that the lookups of other writers wait for.
func (c *Table) WarmKey(key []byte) {
	if !c.packedLogicalCutEnabled() || len(key) == 0 || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return
	}
	c.warming.RLock()
	defer c.warming.RUnlock()
	view, epoch, ok := c.enterPackedReadEpoch()
	if !ok {
		return
	}
	defer epoch.Exit()
	router := c.primaryRouter.Load()
	if view.state == nil || router == nil {
		return
	}
	route, ok := router.Route(key)
	if !ok {
		return
	}
	// The page may be gone already. The statement then loads the leaf itself.
	if lease, err := router.AcquireLeaf(c.cache, route); err == nil {
		lease.Release()
	}
}

// latestRow looks key up at writerCut. It leaves the lookup to the readers'
// path when nothing is held.
func (c *Table) latestRow(dst, key []byte, value bool) (out []byte, found, handled bool, err error) {
	if c.writerCut.Load() == c.logicalCut.Load() {
		return dst, false, false, nil
	}
	c.writer.RLock()
	defer c.writer.RUnlock()
	view, ok := c.writerLogicalView()
	if !ok || view.state == nil || c.closed || len(key) == 0 || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return dst, false, false, nil
	}
	router := c.primaryRouter.Load()
	route, ok := router.Route(key)
	if !ok {
		return dst, false, true, storeio.ErrSegmentedTabletRouterCorrupt
	}
	row, disposition, _ := c.overlay().lookup(route.Bucket, route.Hash, key, view.generation)
	switch {
	case disposition == primaryUnifiedOverlayDeleted:
		return dst, false, true, nil
	case disposition == primaryUnifiedOverlayValue && value:
		return append(dst, row...), true, true, nil
	case disposition == primaryUnifiedOverlayValue:
		return dst, true, true, nil
	}
	// The shared writer lock keeps the leaf's page from being replaced.
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return dst, false, true, err
	}
	defer lease.Release()
	storeID, bounds := view.state.root.StoreID, c.primaryLeafBounds(view.state)
	if value {
		out, found, err = c.appendPrimaryLeafValue(dst, &lease, storeID, route.Bucket, route.Hash, key, bounds, nil)
		return out, found, true, err
	}
	found, err = primaryLeafContains(&lease, storeID, route.Bucket, route.Hash, key, bounds)
	return dst, found, true, err
}
