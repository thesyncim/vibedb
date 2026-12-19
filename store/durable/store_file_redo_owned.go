package durable

import (
	"errors"
	"fmt"
)

// Redo-owned mutation windows.
//
// A caller that already holds a durable, idempotent redo log for a run of
// mutations (the SQL staged commit applies a committed transaction from its
// staging file) does not need the table's recovery journal to make each one
// durable: a crash can always be repaired by replaying the caller's log from a
// point the table is known to have reached. BeginRedoOwned opens such a
// window. Inside it the journal-backed synchronous lane appends no recovery
// record and issues no per-mutation journal sync, exactly as DeferSyncs's
// journal bypass does, but every checkpoint keeps all of its barriers: data
// barrier, root write, final power-safe sync, journal header recycle. Each
// checkpoint is therefore a crash-consistent root, and extents it retires stay
// fenced from reuse until a later durable root no longer references them, as
// on the ordinary path. A crash inside the window leaves the table exactly at
// its newest durable checkpoint, never a mixture, and the mutations published
// after it are simply absent until the caller replays them.
//
// CheckpointRedoOwned makes every mutation published so far durable; the
// caller records its own redo position only after it returns. EndRedoOwned
// does the same and closes the window. Checkpoints between them still run on
// page-cache and pending-parent pressure (ensureBypassedFoldHeadroomLocked),
// which is what bounds the window's dirty memory; with no journal sync per
// mutation, those checkpoints are the only syncs the window pays.

// ErrRedoOwnedConflict reports a redo-owned window requested on a table
// whose syncs are deferred, or a sync deferral requested inside one.
var ErrRedoOwnedConflict = errors.New("vibedb: redo-owned window and deferred syncs cannot overlap")

// BeginRedoOwned opens a redo-owned window. It first folds any journaled
// mutation into a durable root, so the window starts over an empty journal.
// It is a no-op on a table without a journal-backed synchronous lane, whose
// mutations are not journaled per call anyway.
func (c *Table) BeginRedoOwned() error {
	if c == nil || c.committer == nil {
		return ErrClosed
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	if !c.syncJournalLane() || c.redoOwned {
		return nil
	}
	if c.syncDeferral.Deferred() || c.journalBypass {
		return ErrRedoOwnedConflict
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return err
	}
	if err := c.checkpointBufferedLocked(); err != nil {
		return err
	}
	c.journalBypass, c.redoOwned = true, true
	return nil
}

// CheckpointRedoOwned makes every mutation published so far durable at
// power-safe strength without closing the window.
func (c *Table) CheckpointRedoOwned() error {
	if c == nil || c.committer == nil {
		return ErrClosed
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	if !c.redoOwned {
		return nil
	}
	if err := c.checkpointBufferedLocked(); err != nil {
		return fmt.Errorf("redo-owned checkpoint: %w", err)
	}
	return nil
}

// EndRedoOwned makes every mutation published so far durable and closes the
// window. A failure leaves the window open.
func (c *Table) EndRedoOwned() error {
	if c == nil || c.committer == nil {
		return ErrClosed
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return ErrClosed
	}
	if !c.redoOwned {
		return nil
	}
	if err := c.checkpointBufferedLocked(); err != nil {
		return fmt.Errorf("redo-owned checkpoint: %w", err)
	}
	c.journalBypass, c.redoOwned = false, false
	return nil
}

// RedoOwned reports whether a redo-owned window is open.
func (c *Table) RedoOwned() bool {
	if c == nil {
		return false
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	return c.redoOwned
}

// ValueGeometry reports how the table stores a value: inline in its leaf up
// to inline bytes, otherwise in an overflow chain of pages of at most maxPage
// bytes, each rounded up to a multiple of page. Callers use it to predict the
// space a run of mutations will take.
func (c *Table) ValueGeometry() (inline, page, maxPage int) {
	if c == nil {
		return 0, 0, 0
	}
	return c.options.InlineValueBytes, c.options.PageSize, c.options.MaxPageSize
}
