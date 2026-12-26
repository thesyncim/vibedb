package durable

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// putPrimaryWithSplit is the primary Put entry point. It attempts the ordinary
// mutation and, when the routed leaf is full, performs the bounded split
// structural transaction and retries. A lexical-median split makes room, so the
// retry succeeds; the small bound guards against a pathological placement loop.
func (c *Table) putPrimaryWithSplit(
	key []byte, src []byte,
) (created bool, err error) {
	var pendingSplitFence bool
	var retrySynced bool
	defer func() {
		if !pendingSplitFence {
			return
		}
		if fenceErr := c.finishPendingSplitFence(retrySynced); fenceErr != nil {
			err = errors.Join(err, fenceErr)
		}
	}()
	for attempt := 0; ; attempt++ {
		syncsBefore := uint64(0)
		if pendingSplitFence {
			syncsBefore = c.journalStrictSyncs.Load()
		}
		created, err = c.putPrimary(key, src)
		if pendingSplitFence && err == nil && c.journalStrictSyncs.Load() > syncsBefore {
			retrySynced = true
		}
		if !errors.Is(err, ErrPrimaryLeafSplitRequired) {
			if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
				return created, fmt.Errorf(
					"put primary attempt %d without split signal: %w", attempt, err,
				)
			}
			return created, err
		}
		if attempt >= primaryStructuralRetryLimit {
			return false, err
		}
		if pendingSplitFence {
			if fenceErr := c.finishPendingSplitFence(false); fenceErr != nil {
				return false, errors.Join(err, fenceErr)
			}
			pendingSplitFence = false
			retrySynced = false
		}
		orderHeader := c.syncJournalLane() && !c.journalBypass && c.journalPowerSafe
		ordered, splitErr := c.splitPrimaryLeafForKeyOrderHeader(key, orderHeader)
		if ordered {
			pendingSplitFence = true
		}
		if splitErr != nil {
			return false, errors.Join(
				err, fmt.Errorf("split primary after attempt %d: %w", attempt, splitErr),
			)
		}
	}
}

func (c *Table) finishPendingSplitFence(synced bool) error {
	c.writer.Lock()
	defer c.writer.Unlock()
	generation := c.pendingSplitFence
	if generation == 0 {
		return nil
	}
	c.pendingSplitFence = 0
	if c.PersistenceError() != nil {
		return nil
	}
	if !synced && c.journal != nil {
		if err := c.journal.Sync(true); err != nil {
			return c.poisonJournal(err)
		}
	}
	if err := c.punchNewPhysicalGenerationLocked(generation); err != nil {
		return err
	}
	return c.truncateTailIfSafeLocked()
}

// splitPrimaryLeafForKey runs one split structural transaction for the leaf
// routed by key under the single-writer lock, waiting for durability when
// synchronous.
func (c *Table) splitPrimaryLeafForKey(key []byte) (err error) {
	_, err = c.splitPrimaryLeafForKeyOrderHeader(key, false)
	return err
}

func (c *Table) splitPrimaryLeafForKeyOrderHeader(key []byte, orderHeader bool) (ordered bool, err error) {
	c.writer.Lock()
	var generation uint64
	defer func() {
		// The journal-backed sync lane makes no chain-fence acknowledgement: a
		// structural rewrite changes no logical key/value, so recovery
		// reconstructs it by replaying the triggering Put/Delete through the
		// ordinary mutation path. A synchronous store without an open journal
		// still waits on the root fence.
		wait := generation != 0 && c.chainFenceSync()
		if wait {
			c.durabilityWait.Add(1)
		}
		c.writer.Unlock()
		if wait {
			err = errors.Join(err, c.waitPublished(generation))
			c.durabilityWait.Done()
		}
	}()
	if c.closed {
		return false, ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return false, failure
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, ErrClosed
	}
	before := state.root.Generation
	prevOrder := c.orderSplitHeader
	if orderHeader {
		c.orderSplitHeader = true
	}
	// key is borrowed for the call; structuralSplitPrimaryLeaf copies it where
	// it persists, so pass it directly with no scratch round-trip.
	splitErr := c.structuralSplitPrimaryLeaf(key)
	c.orderSplitHeader = prevOrder
	ordered = c.pendingSplitFence != 0
	if splitErr != nil {
		return ordered, splitErr
	}
	if after := c.state.Load(); after != nil && after.root.Generation > before {
		generation = after.root.Generation
	}
	return ordered, nil
}

// deletePrimaryWithEmptyReclaim is the primary Delete entry point. When the
// routed compact stripe exceeds the raw mutation envelope (e.g. > 256 rows on
// an unindexed direct or routed leaf), it performs the bounded split structural
// transaction and retries. After a successful delete empties a leaf, it
// best-effort removes that leaf without affecting the already-published delete
// if structural cleanup fails.
func (c *Table) deletePrimaryWithEmptyReclaim(
	key []byte,
) (deleted bool, err error) {
	for attempt := 0; ; attempt++ {
		deleted, err = c.deletePrimary(key)
		if !errors.Is(err, ErrPrimaryLeafSplitRequired) {
			if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
				return deleted, fmt.Errorf(
					"delete primary attempt %d without split signal: %w", attempt, err,
				)
			}
			break
		}
		if attempt >= primaryStructuralRetryLimit {
			return false, err
		}
		if splitErr := c.splitPrimaryLeafForKey(key); splitErr != nil {
			return false, errors.Join(
				err, fmt.Errorf("split primary before delete after attempt %d: %w", attempt, splitErr),
			)
		}
	}
	if err != nil || !deleted {
		return deleted, err
	}
	// VCS1 Delete marks the resident route before returning when its pending
	// row count reaches zero. Healthy fixed-live-set churn therefore avoids a
	// second writer-lock acquisition, route lookup, and leaf admission entirely;
	// only eager empty-leaf removal pays post-delete structural hygiene.
	if c.primaryEmptyLeaves.Load() == 0 {
		return true, nil
	}
	_ = c.removeEmptyPrimaryLeafForKey(key)
	return deleted, nil
}

// removeEmptyPrimaryLeafForKey removes the leaf routed by key under the
// single-writer lock, waiting for durability when synchronous.
func (c *Table) removeEmptyPrimaryLeafForKey(key []byte) (err error) {
	c.writer.Lock()
	var generation uint64
	defer func() {
		// The journal-backed sync lane makes no chain-fence acknowledgement: a
		// structural rewrite changes no logical key/value, so recovery
		// reconstructs it by replaying the triggering Put/Delete through the
		// ordinary mutation path. A synchronous store without an open journal
		// still waits on the root fence.
		wait := generation != 0 && c.chainFenceSync()
		if wait {
			c.durabilityWait.Add(1)
		}
		c.writer.Unlock()
		if wait {
			err = errors.Join(err, c.waitPublished(generation))
			c.durabilityWait.Done()
		}
	}()
	if c.closed {
		return ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return failure
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return ErrClosed
	}
	before := state.root.Generation
	// key is borrowed for the call; structuralRemoveEmptyPrimaryLeaf copies it
	// where it persists, so pass it directly.
	if err := c.structuralRemoveEmptyPrimaryLeaf(key); err != nil {
		return err
	}
	if after := c.state.Load(); after != nil && after.root.Generation > before {
		generation = after.root.Generation
	}
	return nil
}
