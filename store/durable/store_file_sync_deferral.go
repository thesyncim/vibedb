package durable

// DeferSyncs suspends the durability barriers the table's Device and
// recovery journal issue on the mutation and checkpoint paths — per-mutation
// journal syncs, checkpoint data barriers, root syncs, and journal header
// syncs — until ResumeSyncs. In-place materialization commits (enabled only by
// MaterializationDamageGranule) and database transaction decision logs keep
// their barriers. Writes
// still reach the operating system in their ordinary order and readers are
// unaffected, but an acknowledged mutation is no longer durable: after a crash
// while deferred the file set may hold any mixture of old and new pages, and it
// must not be trusted. Close does not fence a deferred table.
//
// Because nothing written while deferred is ever recovered, a journal-backed
// synchronous table also stops writing what exists only for recovery: it
// appends no recovery-journal record, so the journal neither grows nor forces
// a checkpoint to make room (journalBypassed), and no checkpoint punches holes
// for the extents it frees (punchDurableFreeExtentsBatchLocked). Checkpoints
// still run, driven by page-cache and pending-parent pressure, and still
// recycle the empty journal to the durable generation. Close folds every
// acknowledged mutation into a root as it always does.
//
// It exists for bulk loads whose owner makes an interrupted load detectable
// before calling it (for example with a durable in-progress marker) and calls
// ResumeSyncs before reporting the load complete. The mode is runtime-only and
// never persisted.
func (c *Table) DeferSyncs() error {
	if c == nil || c.committer == nil {
		return ErrClosed
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	if c.redoOwned {
		return ErrRedoOwnedConflict
	}
	if c.overlay().hasPending() && c.canFoldInPartsLocked() {
		// These rows may need the journal for their checkpoint.
		if err := c.checkpointBufferedLocked(); err != nil {
			return err
		}
	}
	c.syncDeferral.SetDeferred(true)
	c.journalBypass = true
	if c.primaryUnifiedBuilder != nil {
		c.primaryUnifiedBuilder.SetBulkFSSTHints(true)
	}
	return nil
}

// ResumeSyncs restores the table's durability barriers and then makes
// every mutation acknowledged so far durable at power-safe strength: it folds
// the deferred window into a checkpoint and fences the store and journal files
// (F_FULLFSYNC on Darwin) regardless of whether that checkpoint had pages to
// write. After it returns nil the table is exactly as durable as one that
// never deferred.
func (c *Table) ResumeSyncs() error {
	if c == nil || c.committer == nil {
		return ErrClosed
	}
	if err := c.endJournalBypass(); err != nil {
		return err
	}
	c.syncDeferral.SetDeferred(false)
	if c.primaryUnifiedBuilder != nil {
		c.primaryUnifiedBuilder.SetBulkFSSTHints(false)
	}
	if err := c.Flush(); err != nil {
		return err
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	if c.journal != nil {
		if err := c.journal.Sync(true); err != nil {
			return err
		}
	}
	return c.syncDeferral.Fence(c.file)
}

// endJournalBypass ends the journal bypass inside one writer hold: the
// checkpoint folds every mutation published without a recovery record into a
// root and recycles the journal to that root's generation, so the first record
// any later mutation appends starts a valid chain over a root that already
// holds the bypassed mutations. Clearing the flag before that fold would let a
// concurrent mutation journal a record whose replay, after a crash, skips
// them. A failure leaves the bypass in place.
func (c *Table) endJournalBypass() error {
	c.writer.Lock()
	defer c.writer.Unlock()
	if !c.journalBypass || c.redoOwned {
		return nil
	}
	if c.closed {
		return ErrClosed
	}
	if c.syncJournalLane() {
		if err := c.checkpointBufferedLocked(); err != nil {
			return err
		}
	}
	c.journalBypass = false
	return nil
}

// bypassedFoldWindowShare bounds a bypassed lane's buffered window to one
// quarter of the page cache; see ensureBypassedFoldHeadroomLocked.
const bypassedFoldWindowShare = 4

// ensureBypassedFoldHeadroomLocked is the checkpoint cadence of a bypassed
// lane. With records, the journal-backed lane folds whenever a record does not
// fit its journal, which keeps the buffered window to about one batch. Without
// them nothing else folds the window before the page cache is full, and the
// fold that publishes it stages a durable copy of every buffered extent while
// the originals stay dirty: it needs about as much free cache again as the
// window holds, and a full cache refuses it (a structural split's fold is the
// first to meet that). So fold first when the dirty window plus need, the
// cache the caller is about to reserve, would pass a quarter of the cache. The
// fold's copy then fits in another quarter, and half the cache is left for its
// parent pages, the free log and the placement slack between extents. When
// nothing is buffered or awaiting a flush the write alone is the smallest
// window there is and is admitted. It reports whether it checkpointed, which
// leaves the caller's plan stale. The caller holds writer.
func (c *Table) ensureBypassedFoldHeadroomLocked(
	need uint64, checkpointOnPressure bool,
) (bool, error) {
	if !c.journalBypassed() || c.cache == nil {
		return false, nil
	}
	dirty, capacity := c.cache.DirtyWindow()
	if dirty <= capacity && need <= capacity-dirty &&
		dirty+need <= capacity/bypassedFoldWindowShare {
		return false, nil
	}
	if len(c.primaryPendingParents) == 0 && c.primaryTailSplit == nil &&
		!c.overlay().hasPending() &&
		c.committer.PublishedGeneration() <= c.committer.DurableGeneration() {
		return false, nil
	}
	if !checkpointOnPressure {
		return false, ErrCheckpointGroupPressure
	}
	if err := c.checkpointBufferedLocked(); err != nil {
		return false, err
	}
	c.automaticCheckpoints.Add(1)
	return true, nil
}

// SyncsDeferred reports whether DeferSyncs is in effect.
func (c *Table) SyncsDeferred() bool {
	return c != nil && c.syncDeferral.Deferred()
}

// ResumeFences reports how many final store-file fences ResumeSyncs has
// issued since the table was opened.
func (c *Table) ResumeFences() uint64 {
	if c == nil {
		return 0
	}
	return c.syncDeferral.Fences()
}

// DeferredSyncsSkipped reports how many barriers the table omitted while
// deferred since it was opened.
func (c *Table) DeferredSyncsSkipped() uint64 {
	if c == nil {
		return 0
	}
	return c.syncDeferral.Skipped()
}
