package durable

import (
	"bytes"
	"errors"
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// ErrLiveSnapshot reports a read that needs folded leaves, asked of a snapshot
// taken by [Table.SnapshotLiveInto].
var ErrLiveSnapshot = errors.New("vibedb: a live snapshot has no folded leaves to read")

// errCurrentScanStop ends a scan of a captured cut without an error.
var errCurrentScanStop = errors.New("vibedb: current scan stopped")

// liveSnapshotCut is what a live snapshot holds in place of a fold: a root and
// the newest unfolded record of each leaf at the time of the cut. The
// snapshot's lease keeps the root's pages from reuse and the records from
// being recycled, and its generation filters records published later.
type liveSnapshotCut struct {
	state    fileStoreState
	view     fileLogicalView
	captured *primaryCurrentScanOverlayCapture

	liveScan
	visit func(key, value []byte) error // row, bound once so a scan allocates nothing
}

// liveScan is the running scan of a live snapshot.
type liveScan struct {
	lower, upper, prefix []byte
	fn                   func(key, value []byte) error
	accumulate           *[]byte
	keysOnly             bool
	err                  error // what fn returned
}

var liveSnapshotCutPool = sync.Pool{New: func() any {
	cut := new(liveSnapshotCut)
	cut.visit = cut.row
	return cut
}}

func (cut *liveSnapshotCut) release() {
	releasePrimaryCurrentScanOverlayCapture(cut.captured)
	*cut = liveSnapshotCut{visit: cut.visit}
	liveSnapshotCutPool.Put(cut)
}

// SnapshotLiveInto is SnapshotInto for a writer that looks up a few rows
// before it changes the table. It does not fold rows still waiting in memory
// into their leaves, so taking it costs no page writes, however many rows the
// table's last writes left there.
//
// The snapshot serves point reads, ordered ranges, index probes and mask scans
// at one generation, like any other. Reads that work on whole leaves (column
// blocks, late materialization, projections, full-text search) decline or
// return [ErrLiveSnapshot]. When the rows in memory cannot be read in place,
// this is SnapshotInto.
func (c *Table) SnapshotLiveInto(dst *Snapshot) error {
	if c == nil || dst == nil || c.isColumnar() ||
		!c.primaryUnifiedOverlay.hasPending() {
		return c.SnapshotInto(dst)
	}
	if err := dst.Close(); err != nil {
		return err
	}
	if c.SnapshotLagExceeded() {
		return ErrSnapshotLagExceeded
	}
	live, err := c.captureLiveSnapshot(dst)
	if err != nil {
		return err
	}
	if !live {
		return c.SnapshotInto(dst)
	}
	return nil
}

// captureLiveSnapshot binds dst to the current cut. The shared writer lock
// keeps a fold from landing between the root, the records and the index epoch.
// It reports false when some rows are reachable neither from the root nor from
// the overlay.
func (c *Table) captureLiveSnapshot(dst *Snapshot) (bool, error) {
	c.writer.RLock()
	defer c.writer.RUnlock()
	if c.closed {
		return false, ErrClosed
	}
	overlay := c.primaryUnifiedOverlay
	if c.leavesOutsideRoot() || !overlay.directoryReady.Load() {
		return false, nil
	}
	c.snapshotGate.RLock()
	defer c.snapshotGate.RUnlock()
	view, err := c.visibleLogicalView()
	if err != nil {
		if c.leases.Closing() {
			return false, ErrClosed
		}
		return false, err
	}
	if view.state == nil || view.state != c.state.Load() || // a fold waits to be visible
		view.state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, nil
	}
	lease, err := c.leases.Acquire(view.retentionGeneration())
	if err != nil {
		return false, publicReaderLeaseError(err)
	}
	cut := liveSnapshotCutPool.Get().(*liveSnapshotCut)
	cut.captured, err = capturePrimaryCurrentScanOverlay(cut.captured, overlay)
	if err != nil {
		lease.Release()
		cut.release()
		return false, err
	}
	// Everything downstream reads its cut from the state, so the state carries
	// the logical generation and row count over the older physical root.
	cut.state = *view.state
	cut.state.root.Generation = view.generation
	cut.state.root.DocumentCount = view.documentCount
	cut.view = view
	cut.view.state = &cut.state

	dst.once = sync.Once{}
	dst.exclusiveTin = nil
	dst.tinClosed.Store(false)
	dst.collection = c
	dst.state = &cut.state
	dst.live = cut
	dst.primaryRouter = c.primaryRouter.Load()
	dst.indexes = c.options.indexes
	dst.indexNameIDs = c.options.indexNameIDs
	dst.indexDefinitions = c.snapshotIndexDefinitions()
	dst.epoch = c.primaryEpoch
	dst.lease = lease
	return true, nil
}

// appendLive reads one key at the cut. The table's router serves it while the
// cut is the newest; afterwards the cut's own root names the leaf and the
// record chains, which its lease keeps, name the row's newest visible version.
func (s *Snapshot) appendLive(dst, key []byte) ([]byte, bool, error) {
	c, state := s.collection, s.state
	if len(key) == 0 || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return dst, false, nil
	}
	if router := c.primaryRouter.Load(); router != nil && router.Generation() == state.root.Generation {
		out, found, superseded, err := c.resolvePrimaryGraphRouted(
			dst, state, state.root.Generation, key, router, nil,
		)
		if !superseded {
			return out, found, err
		}
	}
	lookup, ok, err := c.acquirePrimaryLeafPageWalk(state, key)
	if err != nil || !ok {
		return dst, false, err
	}
	defer lookup.lease.Release()
	value, disposition, _ := c.primaryUnifiedOverlay.lookup(
		lookup.bucket, lookup.hash, key, state.root.Generation,
	)
	switch disposition {
	case primaryUnifiedOverlayValue:
		return append(dst, value...), true, nil
	case primaryUnifiedOverlayDeleted:
		return dst, false, nil
	}
	return c.appendPrimaryLeafValue(
		dst, &lookup.lease, lookup.storeID, lookup.bucket,
		lookup.hash, key, lookup.bounds, nil,
	)
}

// containsLive is appendLive without the row.
func (s *Snapshot) containsLive(key []byte) (bool, error) {
	c, state := s.collection, s.state
	if len(key) == 0 || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return false, nil
	}
	if router := c.primaryRouter.Load(); router != nil && router.Generation() == state.root.Generation {
		found, superseded, err := c.containsPrimaryGraphRouted(
			state, state.root.Generation, key, router,
		)
		if !superseded {
			return found, err
		}
	}
	lookup, ok, err := c.acquirePrimaryLeafPageWalk(state, key)
	if err != nil || !ok {
		return false, err
	}
	defer lookup.lease.Release()
	_, disposition, _ := c.primaryUnifiedOverlay.lookup(
		lookup.bucket, lookup.hash, key, state.root.Generation,
	)
	switch disposition {
	case primaryUnifiedOverlayValue:
		return true, nil
	case primaryUnifiedOverlayDeleted:
		return false, nil
	}
	return primaryLeafContains(
		&lookup.lease, lookup.storeID, lookup.bucket,
		lookup.hash, key, lookup.bounds,
	)
}

// rangeLive visits the cut's rows in [lower, upper), or those that start with
// prefix, in key order.
func (s *Snapshot) rangeLive(
	lower, upper, prefix, scratch []byte,
	keysOnly bool,
	fn func(key, value []byte) error,
) ([]byte, error) {
	cut := s.live
	seek := lower
	if len(prefix) != 0 {
		seek = prefix
	}
	outer := cut.liveScan // a visitor may scan the same snapshot again
	cut.liveScan = liveScan{
		lower: lower, upper: upper, prefix: prefix, fn: fn,
		keysOnly: keysOnly, accumulate: s.scanAccumulate,
	}
	scratch, err := s.collection.rangeRawCurrentAt(cut.view, cut.captured, seek, scratch, cut.visit)
	if err == errCurrentScanStop {
		err = cut.err
	}
	cut.liveScan = outer
	return scratch, err
}

// row passes one row of the running scan to its visitor.
func (cut *liveSnapshotCut) row(key, value []byte) error {
	if len(cut.lower) != 0 && bytes.Compare(key, cut.lower) < 0 {
		return nil
	}
	if len(cut.upper) != 0 && bytes.Compare(key, cut.upper) >= 0 ||
		len(cut.prefix) != 0 && !bytes.HasPrefix(key, cut.prefix) {
		return errCurrentScanStop
	}
	if cut.keysOnly {
		value = nil
	} else if rows := cut.accumulate; rows != nil {
		start := len(*rows)
		*rows = append(append(*rows, key...), value...)
		end := start + len(key)
		key, value = (*rows)[start:end:end], (*rows)[end:]
	}
	if err := cut.fn(key, value); err != nil {
		cut.err = err
		return errCurrentScanStop
	}
	return nil
}
