package durable

func (c *Table) checkpointBufferedLocked() error {
	if err := c.checkpointGroupPhysicalFence(); err != nil {
		return err
	}
	if failure := c.PersistenceError(); failure != nil {
		return failure
	}
	if err := c.materializePrimaryParentsLocked(primaryMaterializationCheckpoint); err != nil {
		return err
	}
	if err := c.flushBufferedPublishedLocked(); err != nil {
		return err
	}
	if !c.closed && !c.primaryStructuralActive && !c.journalReplaying && c.checkpointGroup.Load() == nil {
		if c.primaryEmptyCount > 0 {
			c.reclaimEmptyPrimaryLeavesLocked()
		}
		if c.primaryUnderfilledCount > 0 {
			c.mergeUnderfilledPrimaryLeavesLocked()
		}
		c.reclaimTrailingSpaceLocked()
	}
	return nil
}

// flushBufferedPublishedLocked advances an already-published deferred cut to
// the device and releases the bounded committer/journal staging it occupied.
// It deliberately does not materialize the current overlay: materialization
// uses this helper when the committer reports pressure, after its failed
// transaction has unwound, then retries the still-intact overlay against the
// newly durable base.
func (c *Table) flushBufferedPublishedLocked() error {
	return c.flushPublishedPhysicalLocked()
}

// flushPublishedPhysicalLocked is the common foreground physical boundary for
// a caller that already holds writer. Buffered and journal-backed synchronous
// lanes reach it after materialization; Close uses it directly for
// async-visible and chain-fence synchronous stores after publications have
// been drained.
func (c *Table) flushPublishedPhysicalLocked() error {
	if err := c.checkpointGroupPhysicalFence(); err != nil {
		return err
	}
	if err := c.committer.Flush(); err != nil {
		return err
	}
	return c.completePhysicalDurabilityLocked(
		c.committer.DurableGeneration(),
	)
}

// completePhysicalDurabilityLocked performs the post-fence ordering shared by
// all foreground durability lanes. The caller holds writer, and generation has
// completed its committer callback before entry.
func (c *Table) completePhysicalDurabilityLocked(generation uint64) error {
	c.cache.MarkDurable(generation)
	// A pending tin build this root now covers may be written; the kick only
	// starts the off-path saver and never waits on it.
	c.kickTinSidecarSaver()
	// A batch split immediately publishes a second, content-equivalent
	// root. Keep the old redo intact across that interval. Both root
	// fences still run. The split owns the recycle and all deallocation,
	// including the abort path before the writer lock can be released.
	if c.deferTopologyRecycle {
		return nil
	}
	// The store root is now durable through this generation. Recycling the
	// journal head past it is the journal half of the same publication: a crash
	// between the root fence and this recycle leaves the old header, whose records
	// recovery re-applies idempotently onto the newer root.
	if err := c.recycleRecoveryJournalLocked(
		generation,
	); err != nil {
		return err
	}
	if c.pendingSplitFence != 0 {
		return nil
	}
	// Only now are both authorities stable: the physical root makes the current
	// free set durable, and the recycled redo header proves recovery cannot need
	// an older logical suffix. Filesystem deallocation is optional and never
	// mutates allocator metadata, but it must not run before either fence.
	if err := c.punchNewPhysicalGenerationLocked(generation); err != nil {
		return err
	}
	return c.truncateTailIfSafeLocked()
}
