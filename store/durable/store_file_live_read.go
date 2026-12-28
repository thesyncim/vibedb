package durable

import (
	"github.com/thesyncim/vibedb/internal/storeio"
)

// liveReadSupersededRetries bounds how many times a live point read restarts
// after a concurrent publication advanced the resident router past its pinned
// state mid-read. Each restart re-pins the newest visible state, so a retry
// fails again only if another publication lands inside the next entry's
// nanosecond-scale pin-to-route window; the bound exists so an adversarial
// publish cadence still cannot livelock a reader — the terminal gate-held
// resolve in appendRawLeased always completes.
const liveReadSupersededRetries = 4

// liveReadLeasedPinnedHook is a package-test seam invoked after each slow-path
// logical cut is pinned and once more immediately before the terminal writer
// fence. Production leaves it nil.
var liveReadLeasedPinnedHook func(int)

// AppendRaw is the current-snapshot convenience form. It protects the read
// with one epoch slot — no lock, no per-call generation lease — and falls back
// to the gated lease path only when the epoch table declines the entry (full
// table, an active writer fence, Close, or a persistence failure that needs
// the slow path's exact error).
//
// A read whose pinned state is superseded mid-read (the resident router moved
// ahead of it) restarts against the newer publication instead of resolving:
// the live state's rooted graph is the last checkpoint's cut, so falling back
// to it would un-see acknowledged mutations that are visible only through the
// router (see resolvePrimaryGraphLive).
func (c *Table) AppendRaw(dst []byte, key []byte) ([]byte, bool, error) {
	return c.appendRaw(dst, key, nil)
}

// AppendDocument is AppendRaw for readers of JSON: a binary row is appended in
// its JSON form. It does not allocate once dst is large enough.
func (c *Table) AppendDocument(dst []byte, key []byte) ([]byte, bool, error) {
	out, found, err := c.appendRaw(dst, key, nil)
	return c.decodeAppended(out, len(dst), found, err)
}

// decodeAppended finishes a lookup that appended a stored row at out[start:].
func (c *Table) decodeAppended(out []byte, start int, found bool, err error) ([]byte, bool, error) {
	if err != nil || !found || c.options.OpaqueValues {
		return out, found, err
	}
	out, err = decodeRowTail(out, start, c.TypedTupleSchema())
	return out, err == nil, err
}

// AppendRawAdmitted is AppendRaw with a response-memory admission step. Once
// the key is located and the exact length of its value is known, and before
// any value byte is appended, admission.AdmitRead receives that length. A
// refusal returns ErrReadNotAdmitted with nothing appended to dst. A missing
// key never consults admission. A nil admission makes this AppendRaw.
func (c *Table) AppendRawAdmitted(
	dst []byte, key []byte, admission ReadAdmission,
) ([]byte, bool, error) {
	return c.appendRaw(dst, key, admission)
}

// AppendDocumentAdmitted is AppendRawAdmitted for the row's JSON form. A
// binary row is admitted at its stored length and, once decoded, again at the
// length of its JSON. A refusal leaves nothing appended to dst.
func (c *Table) AppendDocumentAdmitted(
	dst []byte, key []byte, admission ReadAdmission,
) ([]byte, bool, error) {
	start := len(dst)
	out, found, err := c.appendRaw(dst, key, admission)
	if err != nil || !found || c.options.OpaqueValues || !IsTypedTuple(out[start:]) {
		return out, found, err
	}
	if out, err = decodeRowTail(out, start, c.TypedTupleSchema()); err != nil {
		return out, false, err
	}
	if admission != nil && !admission.AdmitRead(len(out)-start) {
		return out[:start], false, ErrReadNotAdmitted
	}
	return out, true, nil
}

func (c *Table) appendRaw(
	dst []byte, key []byte, admission ReadAdmission,
) ([]byte, bool, error) {
	if c == nil {
		return dst, false, ErrClosed
	}
	if !c.packedLogicalCutEnabled() {
		for range liveReadSupersededRetries {
			state, epoch, ok := c.enterPhysicalReadEpoch()
			if !ok {
				break
			}
			out, found, superseded, err := c.resolvePrimaryGraphLive(
				dst, state, state.root.Generation, key, admission,
			)
			epoch.Exit()
			if !superseded {
				return out, found, err
			}
		}
		return c.appendRawLeased(dst, key, admission)
	}
	for range liveReadSupersededRetries {
		view, epoch, ok := c.enterPackedReadEpoch()
		if !ok {
			break
		}
		out, found, superseded, err := c.resolvePrimaryGraphLive(
			dst, view.state, view.generation, key, admission,
		)
		epoch.Exit()
		if !superseded {
			return out, found, err
		}
	}
	return c.appendRawLeased(dst, key, admission)
}

// ContainsKey reports whether key exists at the current reader-visible cut
// without materializing the document. It has the same publication/snapshot
// linearization as AppendRaw, including bounded router-supersession retries.
func (c *Table) ContainsKey(key []byte) (bool, error) {
	if c == nil {
		return false, ErrClosed
	}
	if !c.packedLogicalCutEnabled() {
		for range liveReadSupersededRetries {
			state, epoch, ok := c.enterPhysicalReadEpoch()
			if !ok {
				break
			}
			found, superseded, err := c.containsPrimaryGraphLive(
				state, state.root.Generation, key,
			)
			epoch.Exit()
			if !superseded {
				return found, err
			}
		}
		return c.containsKeyLeased(key)
	}
	for range liveReadSupersededRetries {
		view, epoch, ok := c.enterPackedReadEpoch()
		if !ok {
			break
		}
		found, superseded, err := c.containsPrimaryGraphLive(
			view.state, view.generation, key,
		)
		epoch.Exit()
		if !superseded {
			return found, err
		}
	}
	return c.containsKeyLeased(key)
}

// appendRawLeased is the pre-epoch read entry, retained as the slow path every
// declined or diverted epoch entry falls back to. A writer fence points new
// readers here exactly because this path blocks on the snapshot gate until the
// writer's decision window closes.
func (c *Table) appendRawLeased(
	dst []byte, key []byte, admission ReadAdmission,
) ([]byte, bool, error) {
	for attempt := range liveReadSupersededRetries {
		c.snapshotGate.RLock()
		view, stateErr := c.visibleLogicalView()
		if stateErr != nil {
			c.snapshotGate.RUnlock()
			if c.leases.Closing() {
				return dst, false, ErrClosed
			}
			return dst, false, stateErr
		}
		lease, err := c.leases.Acquire(view.retentionGeneration())
		c.snapshotGate.RUnlock()
		if err != nil {
			return dst, false, publicReaderLeaseError(err)
		}
		if liveReadLeasedPinnedHook != nil {
			liveReadLeasedPinnedHook(attempt)
		}
		out, ok, superseded, err := c.resolvePrimaryGraphLive(
			dst, view.state, view.generation, key, admission,
		)
		lease.Release()
		if !superseded {
			return out, ok, err
		}
	}
	// Terminal, guaranteed-progress resolve: take writer exclusively, the one
	// fence every publication obeys. Packed overlay publishers intentionally do
	// not take snapshotGate, so that gate alone cannot close a fifth router-ahead
	// race after the bounded optimistic retries. The writer hold makes the view
	// and routed resolve one stable cut; snapshotGate still protects failure-state
	// selection and lease acquisition from the persistence callback.
	if liveReadLeasedPinnedHook != nil {
		liveReadLeasedPinnedHook(liveReadSupersededRetries)
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	// The sync of held writes shows them without writer.
	c.journalGroup.mu.Lock()
	defer c.journalGroup.mu.Unlock()
	c.snapshotGate.RLock()
	view, stateErr := c.visibleLogicalView()
	if stateErr != nil {
		c.snapshotGate.RUnlock()
		if c.leases.Closing() {
			return dst, false, ErrClosed
		}
		return dst, false, stateErr
	}
	lease, err := c.leases.Acquire(view.retentionGeneration())
	if err != nil {
		c.snapshotGate.RUnlock()
		return dst, false, publicReaderLeaseError(err)
	}
	out, ok, superseded, err := c.resolvePrimaryGraphLive(
		dst, view.state, view.generation, key, admission,
	)
	c.snapshotGate.RUnlock()
	lease.Release()
	if superseded && err == nil {
		err = storeio.ErrSegmentedTabletRouterCorrupt
	}
	return out, ok, err
}

func (c *Table) containsKeyLeased(key []byte) (bool, error) {
	for attempt := range liveReadSupersededRetries {
		c.snapshotGate.RLock()
		view, stateErr := c.visibleLogicalView()
		if stateErr != nil {
			c.snapshotGate.RUnlock()
			if c.leases.Closing() {
				return false, ErrClosed
			}
			return false, stateErr
		}
		lease, err := c.leases.Acquire(view.retentionGeneration())
		c.snapshotGate.RUnlock()
		if err != nil {
			return false, publicReaderLeaseError(err)
		}
		if liveReadLeasedPinnedHook != nil {
			liveReadLeasedPinnedHook(attempt)
		}
		found, superseded, err := c.containsPrimaryGraphLive(
			view.state, view.generation, key,
		)
		lease.Release()
		if !superseded {
			return found, err
		}
	}
	if liveReadLeasedPinnedHook != nil {
		liveReadLeasedPinnedHook(liveReadSupersededRetries)
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	// The sync of held writes shows them without writer.
	c.journalGroup.mu.Lock()
	defer c.journalGroup.mu.Unlock()
	c.snapshotGate.RLock()
	view, stateErr := c.visibleLogicalView()
	if stateErr != nil {
		c.snapshotGate.RUnlock()
		if c.leases.Closing() {
			return false, ErrClosed
		}
		return false, stateErr
	}
	lease, err := c.leases.Acquire(view.retentionGeneration())
	if err != nil {
		c.snapshotGate.RUnlock()
		return false, publicReaderLeaseError(err)
	}
	found, superseded, err := c.containsPrimaryGraphLive(
		view.state, view.generation, key,
	)
	c.snapshotGate.RUnlock()
	lease.Release()
	if superseded && err == nil {
		err = storeio.ErrSegmentedTabletRouterCorrupt
	}
	return found, err
}

// PrefetchKeys submits current-snapshot document reads to the bounded
// asynchronous prefetch queue.
func (c *Table) PrefetchKeys(keys [][]byte) (int, error) {
	snapshot, err := c.Snapshot()
	if err != nil {
		return 0, err
	}
	defer snapshot.Close()
	return snapshot.PrefetchKeys(keys)
}

// Len returns the current reader-visible key count.
func (c *Table) Len() uint64 {
	if c == nil {
		return 0
	}
	return c.observeLogicalView(true).documentCount
}

// Generation returns the current reader-visible generation.
func (c *Table) Generation() uint64 {
	if c == nil {
		return 0
	}
	return c.observeLogicalView(true).generation
}
