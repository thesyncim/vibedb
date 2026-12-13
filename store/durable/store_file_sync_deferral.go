package durable

// DeferSyncs suspends the durability barriers the collection's Device and
// recovery journal issue on the mutation and checkpoint paths — per-mutation
// journal syncs, checkpoint data barriers, root syncs, and journal header
// syncs — until ResumeSyncs. In-place materialization commits (enabled only by
// MaterializationDamageGranule) and database transaction decision logs keep
// their barriers. Writes
// still reach the operating system in their ordinary order and readers are
// unaffected, but an acknowledged mutation is no longer durable: after a crash
// while deferred the file set may hold any mixture of old and new pages, and it
// must not be trusted. Close does not fence a deferred collection.
//
// It exists for bulk loads whose owner makes an interrupted load detectable
// before calling it (for example with a durable in-progress marker) and calls
// ResumeSyncs before reporting the load complete. The mode is runtime-only and
// never persisted.
func (c *Collection) DeferSyncs() error {
	if c == nil || c.committer == nil {
		return ErrClosed
	}
	c.syncDeferral.SetDeferred(true)
	return nil
}

// ResumeSyncs restores the collection's durability barriers and then makes
// every mutation acknowledged so far durable at power-safe strength: it folds
// the deferred window into a checkpoint and fences the store and journal files
// (F_FULLFSYNC on Darwin) regardless of whether that checkpoint had pages to
// write. After it returns nil the collection is exactly as durable as one that
// never deferred.
func (c *Collection) ResumeSyncs() error {
	if c == nil || c.committer == nil {
		return ErrClosed
	}
	c.syncDeferral.SetDeferred(false)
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

// SyncsDeferred reports whether DeferSyncs is in effect.
func (c *Collection) SyncsDeferred() bool {
	return c != nil && c.syncDeferral.Deferred()
}

// ResumeFences reports how many final store-file fences ResumeSyncs has
// issued since the collection was opened.
func (c *Collection) ResumeFences() uint64 {
	if c == nil {
		return 0
	}
	return c.syncDeferral.Fences()
}

// DeferredSyncsSkipped reports how many barriers the collection omitted while
// deferred since it was opened.
func (c *Collection) DeferredSyncsSkipped() uint64 {
	if c == nil {
		return 0
	}
	return c.syncDeferral.Skipped()
}
