package durable

import (
	"bytes"
	"errors"
	"sync"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// ErrLiveSnapshot reports a read that needs folded leaves, asked of a snapshot
// taken by [Table.SnapshotLiveInto].
var ErrLiveSnapshot = errors.New("vibedb: a live snapshot has no folded leaves to read")

// errCurrentScanStop ends a scan of a captured cut without an error.
var errCurrentScanStop = errors.New("vibedb: current scan stopped")

// liveSnapshotCut is what a live snapshot holds in place of a fold: the leaves
// and the newest unfolded record of each at the time of the cut. The
// snapshot's lease keeps the leaves from reuse and the records from being
// recycled, and its generation filters records published later.
type liveSnapshotCut struct {
	table    *Table
	state    fileStoreState
	view     fileLogicalView
	captured *primaryCurrentScanOverlayCapture
	overlay  *primaryUnifiedOverlay         // the window with the cut's records
	router   *storeio.ResidentPrimaryRouter // orders the leaves
	leaves   uint64                         // the newest generation of its leaves
	splits   []ramSplitLeaf                 // leaves that no root names yet
}

var liveSnapshotCutPool = memlife.NewPool[liveSnapshotCut](nil, func(cut *liveSnapshotCut) bool { *cut = liveSnapshotCut{}; return true })

func (cut *liveSnapshotCut) release() {
	cut.captured.release()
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
	return c.snapshotLiveInto(dst, false)
}

// SnapshotLatestInto is SnapshotLiveInto for a writer among held writes: it
// also shows the rows that wait for a sync. What it reads may be reported only
// after an acknowledgement taken later; see HoldAcks.
func (c *Table) SnapshotLatestInto(dst *Snapshot) error {
	return c.snapshotLiveInto(dst, true)
}

func (c *Table) snapshotLiveInto(dst *Snapshot, held bool) error {
	if c == nil || dst == nil || c.isColumnar() ||
		!c.overlay().hasPending() {
		return c.SnapshotInto(dst)
	}
	if err := dst.Close(); err != nil {
		return err
	}
	if c.SnapshotLagExceeded() {
		return ErrSnapshotLagExceeded
	}
	live, err := c.captureLiveSnapshot(dst, held)
	if err != nil {
		return err
	}
	if !live {
		return c.SnapshotInto(dst)
	}
	return nil
}

// Live reports whether the snapshot was taken without a fold, so that reads of
// whole leaves decline it.
func (s *Snapshot) Live() bool { return s != nil && s.live != nil }

// captureLiveSnapshot binds dst to the current cut. The shared writer lock
// keeps a fold from landing between the leaves, the records and the index
// epoch. It reports false when folded rows still wait for their parents.
func (c *Table) captureLiveSnapshot(dst *Snapshot, held bool) (bool, error) {
	c.writer.RLock()
	defer c.writer.RUnlock()
	if c.closed {
		return false, ErrClosed
	}
	overlay := c.overlay()
	if c.primaryPendingParentsNonEmpty.Load() || !overlay.directoryReady.Load() {
		return false, nil
	}
	c.snapshotGate.RLock()
	defer c.snapshotGate.RUnlock()
	view, err := c.visibleLogicalView()
	if held && err == nil {
		var ok bool
		if view, ok = c.writerLogicalView(); !ok {
			err = storeio.ErrGenerationOrder
		}
	}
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
	cut := liveSnapshotCutPool.Get()
	cut.captured, err = overlay.captureForScan(cut.captured)
	if err != nil {
		lease.Release()
		cut.release()
		return false, err
	}
	// Everything downstream reads its cut from the state, so the state carries
	// the logical generation and row count over the older physical root.
	cut.state = *view.state
	// A fold publishes at the generation of the last row it folds. So a leaf of
	// the cut's own generation is a later one, unless the root is as new.
	cut.leaves = view.generation - 1
	if view.state.root.Generation == view.generation {
		cut.leaves = view.generation
	}
	cut.state.root.Generation = view.generation
	cut.state.root.DocumentCount = view.documentCount
	cut.view = view
	cut.view.state = &cut.state
	cut.table, cut.overlay = c, overlay
	cut.router, cut.splits = c.primaryRouter.Load(), overlay.ramSplitLeaves

	dst.once = sync.Once{}
	dst.exclusiveTin = nil
	dst.tinClosed.Store(false)
	dst.collection = c
	dst.state = &cut.state
	dst.live = cut
	dst.primaryRouter = cut.router
	dst.indexes = c.options.indexes
	dst.indexNameIDs = c.options.indexNameIDs
	dst.indexDefinitions = c.snapshotIndexDefinitions()
	dst.epoch = c.primaryEpoch
	dst.lease = lease
	return true, nil
}

// splitLeaf returns the page of a leaf split in memory, as of the cut.
func (cut *liveSnapshotCut) splitLeaf(bucket storeio.BucketID) (storeio.PageRef, bool) {
	if cut != nil {
		for at := len(cut.splits) - 1; at >= 0; at-- {
			if leaf := &cut.splits[at]; leaf.bucket == bucket {
				return leaf.ref, true
			}
		}
	}
	return storeio.PageRef{}, false
}

// acquireLeaf pins the page a route of the cut's router named at the cut. The
// router's keys and buckets never change, but a fold since moved the leaf's
// page, and then the old one is among the splits or under the root.
func (cut *liveSnapshotCut) acquireLeaf(route storeio.ResidentPrimaryRoute) (storeio.PageLease, error) {
	c := cut.table
	if route.Ref.Generation <= cut.leaves {
		return cut.router.AcquireLeaf(c.cache, route)
	}
	if ref, ok := cut.splitLeaf(route.Bucket); ok {
		return c.cache.Acquire(ref)
	}
	return c.acquireRootedLeaf(&cut.state, cut.router, route)
}

// acquireRootedLeaf follows the immutable floor back to the snapshot's root
// when a later publication has replaced a resident leaf handle.
func (c *Table) acquireRootedLeaf(state *fileStoreState, router *storeio.ResidentPrimaryRouter, route storeio.ResidentPrimaryRoute) (storeio.PageLease, error) {
	root := &state.root
	var cursor storeio.PrimaryGraphCursor
	defer cursor.Close()
	if err := storeio.InitPrimaryGraphCursorFrom(
		&cursor, c.cache, root.PrimaryRoot,
		storeio.GlobalTabletCatalogBounds{
			StoreID:                root.StoreID,
			SelectedRootGeneration: root.PrimaryRoot.Generation,
			FileEnd:                state.fileEnd,
			NextLogicalID:          root.NextLogicalID,
		},
		c.primaryLeafBounds(state), router.Floor(route),
	); err != nil {
		return storeio.PageLease{}, err
	}
	if bucket, _, ok := cursor.CurrentUnifiedLeaf(); !ok || bucket != route.Bucket {
		return storeio.PageLease{}, storeio.ErrSegmentedTabletRouterCorrupt
	}
	return cursor.TakeLeaf(), nil
}

// PrimaryLeaf implements [storeio.PrimaryLeafSource].
func (cut *liveSnapshotCut) PrimaryLeaf(rank int) (storeio.PageLease, storeio.BucketID, error) {
	if rank >= cut.router.Len() {
		return storeio.PageLease{}, 0, nil
	}
	route, ok := cut.router.RouteAtRank(rank)
	if !ok {
		return storeio.PageLease{}, 0, storeio.ErrSegmentedTabletRouterCorrupt
	}
	lease, err := cut.acquireLeaf(route)
	return lease, route.Bucket, err
}

// openCursor starts dst at the first row at or above seek.
func (cut *liveSnapshotCut) openCursor(dst *storeio.PrimaryGraphCursor, seek []byte) error {
	rank := 0
	if len(seek) != 0 {
		route, ok := cut.router.Route(seek)
		if !ok {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		rank = route.Rank()
	}
	return storeio.InitPrimaryGraphCursorOver(dst, cut, rank, cut.state.root.StoreID, seek)
}

// locate resolves key to its leaf and, when a record waits for it there, to
// the record.
func (cut *liveSnapshotCut) locate(key []byte) (
	route storeio.ResidentPrimaryRoute, value []byte, disposition primaryUnifiedOverlayDisposition, err error,
) {
	route, ok := cut.router.Route(key)
	if !ok {
		return route, nil, disposition, storeio.ErrSegmentedTabletRouterCorrupt
	}
	value, disposition, _ = cut.overlay.lookup(
		route.Bucket, route.Hash, key, cut.state.root.Generation,
	)
	return route, value, disposition, nil
}

// appendLive reads one key at the cut.
func (s *Snapshot) appendLive(dst, key []byte) ([]byte, bool, error) {
	c, cut := s.collection, s.live
	if len(key) == 0 || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return dst, false, nil
	}
	route, value, disposition, err := cut.locate(key)
	switch {
	case err != nil || disposition == primaryUnifiedOverlayDeleted:
		return dst, false, err
	case disposition == primaryUnifiedOverlayValue:
		return append(dst, value...), true, nil
	}
	lease, err := cut.acquireLeaf(route)
	if err != nil {
		return dst, false, err
	}
	defer lease.Release()
	return c.appendPrimaryLeafValue(
		dst, &lease, s.state.root.StoreID, route.Bucket,
		route.Hash, key, c.primaryLeafBounds(s.state), nil,
	)
}

// containsLive is appendLive without the row.
func (s *Snapshot) containsLive(key []byte) (bool, error) {
	cut := s.live
	if len(key) == 0 || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return false, nil
	}
	route, _, disposition, err := cut.locate(key)
	switch {
	case err != nil || disposition == primaryUnifiedOverlayDeleted:
		return false, err
	case disposition == primaryUnifiedOverlayValue:
		return true, nil
	}
	lease, err := cut.acquireLeaf(route)
	if err != nil {
		return false, err
	}
	defer lease.Release()
	return primaryLeafContains(
		&lease, s.state.root.StoreID, route.Bucket,
		route.Hash, key, s.collection.primaryLeafBounds(s.state),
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
	accumulate := s.scanAccumulate
	var stop error // what fn returned
	scratch, err := s.collection.rangeRawCurrentAt(
		cut.view, cut.captured, cut, seek, scratch,
		func(key, value []byte) error {
			if len(lower) != 0 && bytes.Compare(key, lower) < 0 {
				return nil
			}
			if len(upper) != 0 && bytes.Compare(key, upper) >= 0 ||
				len(prefix) != 0 && !bytes.HasPrefix(key, prefix) {
				return errCurrentScanStop
			}
			if keysOnly {
				value = nil
			} else if accumulate != nil {
				start := len(*accumulate)
				*accumulate = append(append(*accumulate, key...), value...)
				end := start + len(key)
				key, value = (*accumulate)[start:end:end], (*accumulate)[end:]
			}
			if stop = fn(key, value); stop != nil {
				return errCurrentScanStop
			}
			return nil
		},
	)
	if err == errCurrentScanStop {
		err = stop
	}
	return scratch, err
}
