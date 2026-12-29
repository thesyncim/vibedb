package durable

import "errors"

// PutWithTypedColumns inserts or replaces key with canonical JSON document src
// while feeding pre-extracted typed SQL columns directly into ExactIndexPlan's
// shared-prefix DAG encoder, bypassing JSON re-parsing on eligible flat-only
// indexed tables. Falls back cleanly to Put on columnar, unindexed, queued,
// nested-JSONB, >64-column, or leaf-split paths.
func (c *Table) PutWithTypedColumns(
	key, src []byte,
	cols []ExactTypedColumn,
) (created bool, err error) {
	if c == nil {
		return false, ErrClosed
	}
	if len(cols) == 0 || !c.primaryExactReady.Load() || c.isColumnar() ||
		(len(src) > 0 && c.shouldQueuePrimaryMutation(key, src)) {
		return c.Put(key, src)
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return false, err
	}
	return c.putPrimaryInRAM(key, src, cols)
}

// putPrimaryInRAM stores one row, using the batch lane when the row needs
// overlay space or a leaf split, so that one full leaf doesn't write every
// pending leaf to the file. cols may be empty.
func (c *Table) putPrimaryInRAM(key, src []byte, cols []ExactTypedColumn) (created bool, err error) {
	created, err = c.putPrimaryTyped(key, src, cols, false)
	if err == nil || err != errPrimaryPutPressure && !errors.Is(err, ErrPrimaryLeafSplitRequired) {
		return created, err
	}
	c.writer.Lock()
	created, handled, batchErr := c.putPrimaryViaBatchLocked(key, src)
	c.writer.Unlock()
	if handled {
		return created, batchErr
	}
	return c.putPrimaryWithSplit(key, src)
}

// putPrimaryViaBatchLocked runs one Put through the batch lane, which keeps
// folds and leaf splits in RAM. handled is false when nothing was published
// and the ordinary lane must still decide the outcome, as it does on tables
// without an index, whose leaves the batch lane splits in the file.
func (c *Table) putPrimaryViaBatchLocked(key, src []byte) (created, handled bool, err error) {
	if c.closed || c.PersistenceError() != nil || !c.splitsLeavesInMemory() {
		return false, false, nil
	}
	present, err := c.primaryKeyPresentLocked(key)
	if err != nil {
		return false, true, err
	}
	batch := c.filePrivateWriteBatch()
	defer c.releasePrivateFileWriteBatch(batch)
	if err := batch.appendRecovery(key, src, false); err != nil {
		return false, true, err
	}
	published, _, err := c.applyPrimaryBatch(batch)
	if err != nil && !published && c.PersistenceError() == nil {
		return false, false, nil
	}
	return !present, true, err
}
