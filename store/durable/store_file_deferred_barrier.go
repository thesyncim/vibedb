package durable

// UpdateDeferredBarrier applies fn exactly like Update, as one logical atomic
// publication, but on the synchronous journal lane it appends the batch's
// redo record without the per-record durability barrier. The batch is visible
// on return and is not durable until SyncDeferredUpdates returns nil.
//
// After a crash before that barrier the table recovers to the state after
// some prefix of its deferred batches, each whole or absent, never a part of
// one: the journal replays only its contiguous valid records. It exists for a
// caller that owns its own durable redo of every deferred batch, such as a
// staged SQL transaction that rolls forward from its decided write set, and
// that issues SyncDeferredUpdates before it discards that redo.
//
// On every other lane it is Update.
func (c *Table) UpdateDeferredBarrier(fn func(*WriteBatch) error) error {
	if c == nil {
		return ErrClosed
	}
	c.writer.Lock()
	c.journalBarrierDeferred = true
	c.writer.Unlock()
	defer func() {
		c.writer.Lock()
		c.journalBarrierDeferred = false
		c.writer.Unlock()
	}()
	return c.Update(fn)
}

// SyncDeferredUpdates issues the durability barrier every earlier
// UpdateDeferredBarrier batch still owes. It returns nil when none is owed.
func (c *Table) SyncDeferredUpdates() error {
	if c == nil {
		return ErrClosed
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return failure
	}
	if !c.journalBarrierOwed {
		return nil
	}
	if err := c.journal.Sync(c.journalPowerSafe); err != nil {
		return c.poisonJournalCommitOutcomeUnknown(err)
	}
	c.journalBarrierOwed = false
	return nil
}
