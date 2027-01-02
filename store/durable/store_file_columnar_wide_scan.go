package durable

import (
	"encoding/binary"
	"math"
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// ColumnarRawScanScratch owns reusable buffers for zero-alloc-warm scanning
// over wide (and standard) "VCLF" columnar blocks.
type ColumnarRawScanScratch struct {
	blockView ColumnarRawBlockView
}

// ColumnarRawBlockView is a zero-copy view over a validated "VCLF" primary
// leaf in a pinned Snapshot. Callers inspect SkipMeta() FIRST and skip
// disjoint blocks without touching a single PageOverflow extent.
type ColumnarRawBlockView struct {
	table      *Table
	state      *fileStoreState
	readWin    *storeio.MmapReadWindow
	durableGen uint64
	wide       storeio.ColumnarWideLeafView
}

// Rows returns the number of rows in the block.
func (v *ColumnarRawBlockView) Rows() int { return v.wide.Rows() }

// Cols returns the number of columns in the block.
func (v *ColumnarRawBlockView) Cols() int { return v.wide.Cols() }

// IsWide reports whether this block carries inline WSK1/VTT1 skip metadata.
func (v *ColumnarRawBlockView) IsWide() bool { return v.wide.IsWide() }

// HasStripeOverflow reports whether the raw VCSD stripe resides in PageOverflow extents.
func (v *ColumnarRawBlockView) HasStripeOverflow() bool { return v.wide.HasStripeOverflow() }

// HasKeysOverflow reports whether the front-coded keyBlock resides in PageOverflow extents.
func (v *ColumnarRawBlockView) HasKeysOverflow() bool { return v.wide.HasKeysOverflow() }

// SkipMeta returns the zero-copy WideBlockSkipView (Valid() == false for standard leaves).
func (v *ColumnarRawBlockView) SkipMeta() storeio.WideBlockSkipView { return v.wide.SkipMeta() }

// StripeTotalBytes returns the exact raw VCSD stripe byte length.
func (v *ColumnarRawBlockView) StripeTotalBytes() uint32 { return v.wide.StripeTotalBytes() }

// FirstKey returns the block's minimum primary key (zero-copy).
func (v *ColumnarRawBlockView) FirstKey() ([]byte, bool) { return v.wide.FirstKey() }

// LastKey appends the block's maximum primary key to dst.
func (v *ColumnarRawBlockView) LastKey(dst []byte) ([]byte, bool) { return v.wide.LastKey(dst) }

// MaterializeStripeInto returns the raw VCSD stripe bytes ready for
// columnbatch zero-decompress operators. For inline blocks it returns the
// zero-copy page slice directly (0 copies, 0 allocs); for overflow blocks it
// gathers up to 4 MiB from the overflow chain into reusable dst.
func (v *ColumnarRawBlockView) MaterializeStripeInto(dst []byte) ([]byte, error) {
	if !v.wide.HasStripeOverflow() {
		return v.wide.InlineStripe(), nil
	}
	return v.table.appendColumnarOverflowChainWithWindow(
		dst[:0], v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(), v.state, v.readWin, v.durableGen,
	)
}

// MaterializeProjectedStripeInto gathers the VCSD stripe bytes needed to open
// and read only the columns selected by colMask via
// columnbatch.OpenProjectedStripeMask. For inline blocks it returns the
// zero-copy page slice directly (0 copies, 0 allocs). For overflow blocks it
// validates framing, page CRC32C/identity, next links, and total byte length
// across the entire overflow chain, but skips LZ4 decompression and payload
// memcpy for overflow pages that do not overlap the directory header or any
// selected column. When the durable file fits comfortably within the active
// PageCache budget, overflow pages are served through PageCache so CRC32C is
// verified once on admission into private RAM instead of re-hashed over mmap
// pages on every scan; larger out-of-RAM tables stay on MmapReadWindow with
// per-read CRC32C validation to avoid cache thrashing. Skipped byte ranges
// retain unspecified contents and must only be passed to
// columnbatch.OpenProjectedStripeMask(stripe, colMask, ...), which fails closed
// with columnbatch.ErrColUnverified on any unprojected column access.
//
// When colMask is 0, covers all columns, selects a column out of range, or the
// stripe has >64 columns or an invalid header/directory, this falls back cleanly
// to full decompression into dst (matching MaterializeStripeInto).
func (v *ColumnarRawBlockView) MaterializeProjectedStripeInto(dst []byte, colMask uint64) ([]byte, error) {
	if !v.wide.HasStripeOverflow() {
		return v.wide.InlineStripe(), nil
	}
	numCols := v.wide.Cols()
	if colMask == 0 || numCols <= 0 || numCols > 64 {
		return v.MaterializeStripeInto(dst)
	}
	var allMask uint64
	if numCols == 64 {
		allMask = ^uint64(0)
	} else {
		allMask = (uint64(1) << uint(numCols)) - 1
	}
	if colMask&^allMask != 0 || colMask == allMask {
		return v.MaterializeStripeInto(dst)
	}
	readWin := v.readWin
	if v.table.preferPageCacheForProjectedOverflow(v.state) {
		readWin = nil
	}
	out, _, _, err := v.table.appendColumnarProjectedOverflowChainWithWindow(
		dst, v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(), colMask, v.state, readWin, v.durableGen,
	)
	return out, err
}

// preferPageCacheForProjectedOverflow reports whether projected overflow chain
// reads should serve CRC-verified frames from PageCache instead of re-hashing
// immutable MmapReadWindow pages on every scan. Only enabled when the durable
// prefix fits inside half the active PageCache budget so out-of-RAM tables
// keep using zero-copy MmapReadWindow without thrashing the cache.
func (c *Table) preferPageCacheForProjectedOverflow(state *fileStoreState) bool {
	if c == nil || c.cache == nil || state == nil || state.fileEnd == 0 {
		return false
	}
	budget := c.cache.ActiveBudgetBytes()
	if budget <= 0 {
		budget = c.options.ResidentBytes
	}
	return budget > 0 && state.fileEnd <= uint64(budget)/2
}

// AppendStripeInto appends the raw VCSD stripe bytes onto dst without an
// intermediate staging buffer (0 allocs warm when dst has capacity).
func (v *ColumnarRawBlockView) AppendStripeInto(dst []byte) ([]byte, error) {
	if !v.wide.HasStripeOverflow() {
		return append(dst, v.wide.InlineStripe()...), nil
	}
	return v.table.appendColumnarOverflowChainWithWindow(
		dst, v.wide.StripeOverflowHead(), v.wide.StripeTotalBytes(), v.state, v.readWin, v.durableGen,
	)
}

// ScanColumnarRawStripesInto iterates over every non-empty "VCLF" columnar
// primary leaf in this Snapshot's pinned generation in sorted primary-key
// order, yielding a zero-copy ColumnarRawBlockView. SkipMeta() can be checked
// BEFORE MaterializeStripeInto so skipped blocks never read overflow extents.
// The caller lends sc exclusively for the scan. The view and any inline
// bytes or skip metadata borrowed from it expire when fn returns.
func (s *Snapshot) ScanColumnarRawStripesInto(
	sc *ColumnarRawScanScratch,
	fn func(*ColumnarRawBlockView) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil {
		return nil
	}
	if s.state.root.PrimaryRoot == (storeio.PageRef{}) {
		return nil
	}
	if sc == nil {
		var tmp ColumnarRawScanScratch
		return s.ScanColumnarRawStripesInto(&tmp, fn)
	}
	c := s.collection
	state := s.state
	catBounds := c.primaryCatalogBounds(state)
	readWin, durableGen := c.pinDurableReadWindow()
	defer readWin.Release()
	blockView := &sc.blockView
	blockView.setScanContext(c, state, readWin, durableGen)
	defer func() { *blockView = ColumnarRawBlockView{} }()

	if state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		return c.visitColumnarRawRef(
			state.root.PrimaryRoot, storeio.BucketID(bucketU),
			nil, storeio.ResidentPrimaryRoute{}, false,
			readWin, durableGen, blockView, fn,
		)
	}
	router := c.primaryRouter.Load()
	return c.scanColumnarRawSequential(state, router, catBounds, readWin, durableGen, blockView, fn)
}

func (v *ColumnarRawBlockView) setScanContext(
	c *Table, state *fileStoreState, readWin *storeio.MmapReadWindow, durableGen uint64,
) {
	v.table = c
	v.state = state
	v.readWin = readWin
	v.durableGen = durableGen
}

func (c *Table) scanColumnarRawSequential(
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	catBounds storeio.GlobalTabletCatalogBounds,
	readWin *storeio.MmapReadWindow,
	durableGen uint64,
	blockView *ColumnarRawBlockView,
	fn func(*ColumnarRawBlockView) error,
) error {
	if router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
		n := router.Len()
		for rank := 0; rank < n; rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			if route.Ref.Generation <= state.root.Generation {
				if err := c.visitColumnarRawRef(
					route.Ref, route.Bucket, router, route, true,
					readWin, durableGen, blockView, fn,
				); err != nil {
					return err
				}
				continue
			}
			_, floor, floorOK := router.ResolveBucketFloor(route.Bucket)
			if !floorOK {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			rootedRoute, err := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, floor)
			if err != nil {
				return err
			}
			if err := c.visitColumnarRawRef(
				rootedRoute.Ref, rootedRoute.Bucket, nil, storeio.ResidentPrimaryRoute{}, false,
				readWin, durableGen, blockView, fn,
			); err != nil {
				return err
			}
		}
		return nil
	}
	return c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		return c.visitColumnarRawRef(
			route.Ref, route.Bucket, nil, storeio.ResidentPrimaryRoute{}, false,
			readWin, durableGen, blockView, fn,
		)
	})
}

func (c *Table) scanColumnarRawSequentialCtx(
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	catBounds storeio.GlobalTabletCatalogBounds,
	readWin *storeio.MmapReadWindow,
	durableGen uint64,
	blockView *ColumnarRawBlockView,
	ctx any,
	fn func(ctx any, worker int, v *ColumnarRawBlockView) error,
) error {
	if router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
		n := router.Len()
		for rank := 0; rank < n; rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			if route.Ref.Generation <= state.root.Generation {
				if err := c.visitColumnarRawRefCtx(
					route.Ref, route.Bucket, router, route, true,
					readWin, durableGen, blockView, ctx, 0, fn,
				); err != nil {
					return err
				}
				continue
			}
			_, floor, floorOK := router.ResolveBucketFloor(route.Bucket)
			if !floorOK {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			rootedRoute, err := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, floor)
			if err != nil {
				return err
			}
			if err := c.visitColumnarRawRefCtx(
				rootedRoute.Ref, rootedRoute.Bucket, nil, storeio.ResidentPrimaryRoute{}, false,
				readWin, durableGen, blockView, ctx, 0, fn,
			); err != nil {
				return err
			}
		}
		return nil
	}
	return c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		return c.visitColumnarRawRefCtx(
			route.Ref, route.Bucket, nil, storeio.ResidentPrimaryRoute{}, false,
			readWin, durableGen, blockView, ctx, 0, fn,
		)
	})
}

// openColumnarRawRef validates and admits a primary leaf via the durable mmap
// window when immutable and in-bounds, otherwise via PageCache. When hasLease
// is true, the caller owns lease and must call lease.Release().
func (c *Table) openColumnarRawRef(
	ref storeio.PageRef,
	bucket storeio.BucketID,
	router *storeio.ResidentPrimaryRouter,
	residentRoute storeio.ResidentPrimaryRoute,
	useRouter bool,
	readWin *storeio.MmapReadWindow,
	durableGen uint64,
) (wv storeio.ColumnarWideLeafView, lease storeio.PageLease, hasLease bool, empty bool, err error) {
	if rawPage, ok := c.sliceDurableMmapPage(readWin, durableGen, ref); ok {
		header, payload, openErr := c.openMmapPageHeader(rawPage, ref)
		if openErr != nil {
			return storeio.ColumnarWideLeafView{}, storeio.PageLease{}, false, false, openErr
		}
		wv, empty, err = admitColumnarWideLeaf(header, payload, c.storeID, bucket)
		return wv, storeio.PageLease{}, false, empty, err
	}
	if useRouter {
		lease, err = router.AcquireLeaf(c.cache, residentRoute)
	} else {
		lease, err = c.cache.Acquire(ref)
	}
	if err != nil {
		return storeio.ColumnarWideLeafView{}, storeio.PageLease{}, false, false, err
	}
	wv, empty, err = admitColumnarWideLeaf(lease.Header(), lease.Payload(), c.storeID, bucket)
	if err != nil || empty {
		lease.Release()
		return storeio.ColumnarWideLeafView{}, storeio.PageLease{}, false, empty, err
	}
	return wv, lease, true, false, nil
}

func (c *Table) visitColumnarRawRef(
	ref storeio.PageRef,
	bucket storeio.BucketID,
	router *storeio.ResidentPrimaryRouter,
	residentRoute storeio.ResidentPrimaryRoute,
	useRouter bool,
	readWin *storeio.MmapReadWindow,
	durableGen uint64,
	blockView *ColumnarRawBlockView,
	fn func(*ColumnarRawBlockView) error,
) error {
	wv, lease, hasLease, empty, err := c.openColumnarRawRef(
		ref, bucket, router, residentRoute, useRouter, readWin, durableGen,
	)
	if err != nil || empty {
		return err
	}
	if hasLease {
		defer lease.Release()
	}
	blockView.wide = wv
	err = fn(blockView)
	blockView.wide = storeio.ColumnarWideLeafView{}
	return err
}

func (c *Table) visitColumnarRawRefCtx(
	ref storeio.PageRef,
	bucket storeio.BucketID,
	router *storeio.ResidentPrimaryRouter,
	residentRoute storeio.ResidentPrimaryRoute,
	useRouter bool,
	readWin *storeio.MmapReadWindow,
	durableGen uint64,
	blockView *ColumnarRawBlockView,
	ctx any,
	worker int,
	fn func(ctx any, worker int, v *ColumnarRawBlockView) error,
) error {
	wv, lease, hasLease, empty, err := c.openColumnarRawRef(
		ref, bucket, router, residentRoute, useRouter, readWin, durableGen,
	)
	if err != nil || empty {
		return err
	}
	if hasLease {
		defer lease.Release()
	}
	blockView.wide = wv
	err = fn(ctx, worker, blockView)
	blockView.wide = storeio.ColumnarWideLeafView{}
	return err
}

const columnarRawScanPoolSpinIters = 1024

type columnarRawScanWorkerState struct {
	epoch  atomic.Uint64
	parked atomic.Bool
	wake   chan struct{}
	_      [40]byte
}

type columnarRawScanJob struct {
	c              *Table
	state          *fileStoreState
	readWin        *storeio.MmapReadWindow
	durableGen     uint64
	router         *storeio.ResidentPrimaryRouter
	useRouter      bool
	prime          bool
	residentRoutes []storeio.ResidentPrimaryRoute
	catalogRoutes  []storeio.SegmentedTabletRouterRoute
	totalRoutes    int
	ctx            any
	fn             func(ctx any, worker int, v *ColumnarRawBlockView) error
	nextIdx        atomic.Int64
	stopFlag       atomic.Bool
	errs           []error
}

// columnarRawScanPool is a scratch-owned parked worker pool with bounded-spin
// epoch dispatch, stopped on Release() and via runtime.AddCleanup. p.job is
// cleared after each run so parked goroutines never pin scan state.
type columnarRawScanPool struct {
	closed      atomic.Bool
	done        atomic.Int32
	coordParked atomic.Bool
	doneCh      chan struct{}
	job         *columnarRawScanJob
	views       []ColumnarRawBlockView
	states      []*columnarRawScanWorkerState
	exitWG      sync.WaitGroup
}

func (p *columnarRawScanPool) ensureWorkers(n int) {
	for len(p.states) < n {
		id := len(p.states) + 1
		st := &columnarRawScanWorkerState{wake: make(chan struct{}, 1)}
		p.states = append(p.states, st)
		p.views = append(p.views, ColumnarRawBlockView{})
		p.exitWG.Add(1)
		go p.serve(id, st)
	}
}

func (p *columnarRawScanPool) serve(workerID int, st *columnarRawScanWorkerState) {
	defer p.exitWG.Done()
	var seen uint64
	for {
		cur := st.epoch.Load()
		if cur == seen {
			for range columnarRawScanPoolSpinIters {
				cur = st.epoch.Load()
				if cur != seen {
					break
				}
			}
		}
		if cur == seen {
			st.parked.Store(true)
			cur = st.epoch.Load()
			if cur != seen {
				if !st.parked.Swap(false) {
					if _, ok := <-st.wake; !ok {
						return
					}
				}
			} else {
				if _, ok := <-st.wake; !ok {
					return
				}
				cur = st.epoch.Load()
			}
		}
		if p.closed.Load() {
			return
		}
		if cur == seen {
			continue
		}
		seen = cur
		runColumnarRawScanWorker(p.job, workerID, &p.views[workerID-1])
		if p.done.Add(-1) == 0 && p.coordParked.Swap(false) {
			p.doneCh <- struct{}{}
		}
	}
}

func (p *columnarRawScanPool) stop() {
	p.closed.Store(true)
	for _, st := range p.states {
		st.epoch.Add(1)
		close(st.wake)
	}
	p.exitWG.Wait()
	p.states = nil
	p.views = nil
	p.job = nil
}

func runColumnarRawScanWorker(job *columnarRawScanJob, workerID int, blockView *ColumnarRawBlockView) {
	c := job.c
	readWin := job.readWin
	durableGen := job.durableGen
	router := job.router
	useRouter := job.useRouter
	totalRoutes := job.totalRoutes
	ctx := job.ctx
	fn := job.fn
	blockView.setScanContext(c, job.state, readWin, durableGen)
	defer func() { *blockView = ColumnarRawBlockView{} }()
	// Warm each worker with consecutive routes. A fixed stride can give
	// a worker the same subset of a repeating dictionary on every stripe.
	// Subsequent scans claim individual routes to balance uneven work.
	idx, end := 0, totalRoutes
	if job.prime {
		workers := len(job.errs)
		size, extra := totalRoutes/workers, totalRoutes%workers
		idx = workerID*size + min(workerID, extra)
		end = idx + size
		if workerID < extra {
			end++
		}
	}
	for ; !job.stopFlag.Load(); idx++ {
		if !job.prime {
			idx = int(job.nextIdx.Add(1) - 1)
		}
		if idx >= end {
			return
		}
		var (
			ref           storeio.PageRef
			bucket        storeio.BucketID
			residentRoute storeio.ResidentPrimaryRoute
		)
		if useRouter {
			residentRoute = job.residentRoutes[idx]
			ref = residentRoute.Ref
			bucket = residentRoute.Bucket
		} else {
			route := job.catalogRoutes[idx]
			ref = route.Ref
			bucket = route.Bucket
		}
		if err := c.visitColumnarRawRefCtx(
			ref, bucket, router, residentRoute, useRouter,
			readWin, durableGen, blockView, ctx, workerID, fn,
		); err != nil {
			job.errs[workerID] = err
			job.stopFlag.Store(true)
			return
		}
	}
}

// ColumnarRawParallelScanScratch owns reusable route slices, worker state, and
// a parked worker pool for ScanColumnarRawStripesParallelCtxInto so warm
// zero-copy parallel raw scans allocate 0 B/op. Not safe for concurrent use by
// multiple goroutines.
type ColumnarRawParallelScanScratch struct {
	residentRoutes []storeio.ResidentPrimaryRoute
	catalogRoutes  []storeio.SegmentedTabletRouterRoute
	blockView0     ColumnarRawBlockView
	job            columnarRawScanJob
	pool           *columnarRawScanPool
	cleanup        runtime.Cleanup
	hasCleanup     bool
}

// Release stops parked workers and clears retained route buffers.
func (s *ColumnarRawParallelScanScratch) Release() {
	if s == nil {
		return
	}
	if s.hasCleanup {
		s.cleanup.Stop()
		s.hasCleanup = false
	}
	if s.pool != nil {
		s.pool.stop()
		s.pool = nil
	}
	s.residentRoutes = nil
	s.catalogRoutes = nil
	s.blockView0 = ColumnarRawBlockView{}
	s.job = columnarRawScanJob{}
}

func (s *ColumnarRawParallelScanScratch) ensurePool() *columnarRawScanPool {
	if s.pool == nil {
		p := &columnarRawScanPool{doneCh: make(chan struct{}, 1)}
		s.pool = p
		s.cleanup = runtime.AddCleanup(s, (*columnarRawScanPool).stop, p)
		s.hasCleanup = true
	}
	return s.pool
}

// ScanColumnarRawStripesParallelCtxInto visits every non-empty "VCLF" columnar
// primary leaf in this Snapshot's pinned generation in parallel across up to
// workers goroutines, yielding zero-copy ColumnarRawBlockView handles directly
// over pinned cache leases (no staging memcpy). Reuses scratch and its parked
// worker pool for 0-alloc warm scans. The view and any borrowed inline bytes
// expire when fn returns. Order across workers is unspecified.
func (s *Snapshot) ScanColumnarRawStripesParallelCtxInto(
	scratch *ColumnarRawParallelScanScratch,
	workers int,
	ctx any,
	fn func(ctx any, worker int, v *ColumnarRawBlockView) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil {
		return nil
	}
	if s.state.root.PrimaryRoot == (storeio.PageRef{}) {
		return nil
	}
	if gen := s.state.root.Generation; gen != 0 && s.collection.nonColumnarGen.Load() == gen {
		return ErrColumnarLeafMismatch
	}
	if scratch == nil {
		var tmp ColumnarRawParallelScanScratch
		defer tmp.Release()
		return s.ScanColumnarRawStripesParallelCtxInto(&tmp, workers, ctx, fn)
	}
	c := s.collection
	state := s.state
	catBounds := c.primaryCatalogBounds(state)
	readWin, durableGen := c.pinDurableReadWindow()
	defer readWin.Release()

	// Direct single-leaf fast path (0 goroutines, 0 closures, 0 allocs warm).
	if state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		blockView := &scratch.blockView0
		blockView.setScanContext(c, state, readWin, durableGen)
		defer func() { *blockView = ColumnarRawBlockView{} }()
		return c.visitColumnarRawRefCtx(
			state.root.PrimaryRoot, storeio.BucketID(bucketU),
			nil, storeio.ResidentPrimaryRoute{}, false,
			readWin, durableGen, blockView, ctx, 0, fn,
		)
	}

	router := c.primaryRouter.Load()
	if workers <= 1 {
		blockView := &scratch.blockView0
		blockView.setScanContext(c, state, readWin, durableGen)
		defer func() { *blockView = ColumnarRawBlockView{} }()
		return c.scanColumnarRawSequentialCtx(state, router, catBounds, readWin, durableGen, blockView, ctx, fn)
	}

	useRouter, totalRoutes, err := c.collectColumnarRawRoutes(scratch, state, router, catBounds)
	if err != nil || totalRoutes == 0 {
		return err
	}
	if totalRoutes == 1 {
		blockView := &scratch.blockView0
		blockView.setScanContext(c, state, readWin, durableGen)
		defer func() { *blockView = ColumnarRawBlockView{} }()
		return c.visitColumnarRawSingleRoute(scratch, router, useRouter, readWin, durableGen, blockView, ctx, fn)
	}
	if workers > totalRoutes {
		workers = totalRoutes
	}
	return c.dispatchColumnarRawWorkers(scratch, state, router, useRouter, totalRoutes, workers, readWin, durableGen, ctx, fn)
}

func (c *Table) collectColumnarRawRoutes(
	scratch *ColumnarRawParallelScanScratch,
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	catBounds storeio.GlobalTabletCatalogBounds,
) (useRouter bool, totalRoutes int, err error) {
	scratch.residentRoutes = scratch.residentRoutes[:0]
	scratch.catalogRoutes = scratch.catalogRoutes[:0]
	if router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
		n := router.Len()
		if cap(scratch.residentRoutes) < n {
			scratch.residentRoutes = make([]storeio.ResidentPrimaryRoute, 0, n)
		}
		allCurrent := true
		for rank := 0; rank < n; rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return false, 0, storeio.ErrSegmentedTabletRouterCorrupt
			}
			if route.Ref.Generation > state.root.Generation {
				allCurrent = false
				break
			}
			scratch.residentRoutes = append(scratch.residentRoutes, route)
		}
		if allCurrent && router.Generation() == state.root.Generation {
			return true, len(scratch.residentRoutes), nil
		}
		scratch.residentRoutes = scratch.residentRoutes[:0]
	}
	if err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		scratch.catalogRoutes = append(scratch.catalogRoutes, route)
		return nil
	}); err != nil {
		return false, 0, err
	}
	return false, len(scratch.catalogRoutes), nil
}

func (c *Table) visitColumnarRawSingleRoute(
	scratch *ColumnarRawParallelScanScratch,
	router *storeio.ResidentPrimaryRouter,
	useRouter bool,
	readWin *storeio.MmapReadWindow,
	durableGen uint64,
	blockView *ColumnarRawBlockView,
	ctx any,
	fn func(ctx any, worker int, v *ColumnarRawBlockView) error,
) error {
	if useRouter {
		route := scratch.residentRoutes[0]
		return c.visitColumnarRawRefCtx(
			route.Ref, route.Bucket, router, route, true,
			readWin, durableGen, blockView, ctx, 0, fn,
		)
	}
	route := scratch.catalogRoutes[0]
	return c.visitColumnarRawRefCtx(
		route.Ref, route.Bucket, nil, storeio.ResidentPrimaryRoute{}, false,
		readWin, durableGen, blockView, ctx, 0, fn,
	)
}

func (c *Table) dispatchColumnarRawWorkers(
	scratch *ColumnarRawParallelScanScratch,
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	useRouter bool,
	totalRoutes int,
	workers int,
	readWin *storeio.MmapReadWindow,
	durableGen uint64,
	ctx any,
	fn func(ctx any, worker int, v *ColumnarRawBlockView) error,
) error {
	job := &scratch.job
	job.prime = len(job.errs) != workers || job.totalRoutes != totalRoutes
	if cap(job.errs) < workers {
		job.errs = make([]error, workers)
	}
	errs := job.errs[:workers]
	clear(errs)
	job.c = c
	job.state = state
	job.readWin = readWin
	job.durableGen = durableGen
	job.router = router
	job.useRouter = useRouter
	job.residentRoutes = scratch.residentRoutes
	job.catalogRoutes = scratch.catalogRoutes
	job.totalRoutes = totalRoutes
	job.ctx = ctx
	job.fn = fn
	job.nextIdx.Store(0)
	job.stopFlag.Store(false)
	job.errs = errs

	pool := scratch.ensurePool()
	pool.ensureWorkers(workers - 1)
	pool.job = job
	pool.done.Store(int32(workers - 1))
	pool.coordParked.Store(false)
	for w := 1; w < workers; w++ {
		st := pool.states[w-1]
		st.epoch.Add(1)
		if st.parked.Swap(false) {
			st.wake <- struct{}{}
		}
	}
	runColumnarRawScanWorker(job, 0, &scratch.blockView0)
	waitColumnarRawScanPool(pool)
	pool.job = nil

	var firstErr error
	for w := 0; w < workers; w++ {
		if firstErr == nil && errs[w] != nil {
			firstErr = errs[w]
		}
	}
	clear(errs)
	if firstErr != nil {
		// A stopped scan may have skipped some workers.
		job.totalRoutes = 0
	}
	job.c = nil
	job.state = nil
	job.readWin = nil
	job.durableGen = 0
	job.router = nil
	job.residentRoutes = nil
	job.catalogRoutes = nil
	job.ctx = nil
	job.fn = nil
	return firstErr
}

func waitColumnarRawScanPool(p *columnarRawScanPool) {
	for range columnarRawScanPoolSpinIters {
		if p.done.Load() == 0 {
			return
		}
	}
	p.coordParked.Store(true)
	if p.done.Load() == 0 {
		if !p.coordParked.Swap(false) {
			<-p.doneCh
		}
		return
	}
	<-p.doneCh
}

type columnarOverflowBuf struct {
	data   []byte
	reader *overflowChainReader
}

func (b *columnarOverflowBuf) release() {
	b.data = nil
	if b.reader != nil {
		b.reader.release()
		b.reader = nil
	}
}

// Bound a gather by its declared rows before reserving any external memory.
// Each key contributes at most two varints and one full key, plus the
// restart table. KeyBlock validation still checks the decoded bytes.
func validOverflowKeySize(rows int, total uint32) bool {
	if rows <= 0 || rows > columnbatch.MaxWideStripeRows || total == 0 {
		return false
	}
	blocks := (rows + columnarOverflowKeyRestartInt - 1) / columnarOverflowKeyRestartInt
	return uint64(total) <= uint64(rows)*(2*binary.MaxVarintLen64+columnarOverflowMaxKeyBytes)+uint64(blocks)*4
}

func (c *Table) readColumnarOverflowKeys(head storeio.PageRef, total uint32, rows int, state *fileStoreState) (columnarOverflowBuf, error) {
	if !validOverflowKeySize(rows, total) {
		return columnarOverflowBuf{}, ErrOverflowChainCorrupt
	}
	return c.gatherOverflow(head, total, state)
}

func (c *Table) readColumnarOverflowStripe(head storeio.PageRef, total uint32, state *fileStoreState) (columnarOverflowBuf, error) {
	if total == 0 || total > storeio.ColumnarWideMaxStripeBytes {
		return columnarOverflowBuf{}, ErrOverflowChainCorrupt
	}
	return c.gatherOverflow(head, total, state)
}

// Both callers bound the length against the leaf before reserving bytes.
// Only the returned buffer owns the reader, through the final decode or End.
func (c *Table) gatherOverflow(head storeio.PageRef, expectTotal uint32, state *fileStoreState) (columnarOverflowBuf, error) {
	r := c.overflowStorage().reader()
	buf, err := r.mem.reserve(&r.column, int(expectTotal))
	if err == nil {
		buf, err = c.appendColumnarOverflowChain(buf[:0], head, expectTotal, state)
	}
	if err != nil {
		r.release()
		return columnarOverflowBuf{}, err
	}
	return columnarOverflowBuf{data: buf, reader: r}, nil
}

func (c *Table) appendColumnarOverflowChain(
	dst []byte,
	head storeio.PageRef,
	expectTotal uint32,
	state *fileStoreState,
) ([]byte, error) {
	readWin, durableGen := c.pinDurableReadWindow()
	defer readWin.Release()
	return c.appendColumnarOverflowChainWithWindow(dst, head, expectTotal, state, readWin, durableGen)
}

func (c *Table) appendColumnarOverflowChainWithWindow(
	dst []byte,
	head storeio.PageRef,
	expectTotal uint32,
	state *fileStoreState,
	readWin *storeio.MmapReadWindow,
	durableGen uint64,
) ([]byte, error) {
	if head == (storeio.PageRef{}) || head.Kind != storeio.PageOverflow || expectTotal == 0 {
		return dst, ErrOverflowChainCorrupt
	}
	base := len(dst)
	if uint64(expectTotal) > uint64(math.MaxInt-base) {
		return dst, ErrOverflowChainCorrupt
	}
	if cap(dst)-base < int(expectTotal) {
		newCap := max(cap(dst)*2, base+int(expectTotal))
		grown := make([]byte, base, newCap)
		copy(grown, dst)
		dst = grown
	}
	quantum := uint32(c.options.PageSize)
	fileEnd := state.fileEnd
	nextLogicalID := state.root.NextLogicalID
	ref := head
	var have uint64
	want := uint64(expectTotal)
	for pages := 0; ref != (storeio.PageRef{}); pages++ {
		if pages > 0 && uint64(pages) > want {
			return dst[:base], ErrOverflowChainCorrupt
		}
		var (
			piece storeio.OverflowPageView
			lease storeio.PageLease
			err   error
		)
		if rawPage, ok := c.sliceDurableMmapPage(readWin, durableGen, ref); ok {
			header, payload, openErr := c.openMmapPageHeader(rawPage, ref)
			if openErr != nil {
				return dst[:base], openErr
			}
			// Reject mismatched framing before decompression can grow beyond
			// this chain's reserved destination.
			piece, err = storeio.PeekAdmittedCachedOverflowPage(header, payload, fileEnd, nextLogicalID, quantum)
			if err != nil {
				return dst[:base], err
			}
		} else {
			lease, err = c.cache.Acquire(ref)
			if err != nil {
				return dst[:base], err
			}
			// Reject mismatched framing before decompression can grow beyond
			// this chain's reserved destination.
			piece, err = storeio.PeekAdmittedCachedOverflowPage(lease.Header(), lease.Payload(), fileEnd, nextLogicalID, quantum)
			if err != nil {
				lease.Release()
				return dst[:base], err
			}
		}
		hdr := piece.Header()
		if hdr.Total != want || hdr.Offset != have {
			lease.Release()
			return dst[:base], ErrOverflowChainCorrupt
		}
		nextDst, err := piece.AppendData(dst)
		lease.Release()
		if err != nil {
			return dst[:base], err
		}
		dst = nextDst
		have = uint64(len(dst) - base)
		if have > want {
			return dst[:base], ErrOverflowChainCorrupt
		}
		ref = hdr.Next
	}
	if have != want {
		return dst[:base], ErrOverflowChainCorrupt
	}
	return dst, nil
}

type projectedByteSpan struct {
	lo uint64
	hi uint64
}

func parseProjectedStripeIntervals(
	prefix []byte,
	total uint64,
	colMask uint64,
	intervals *[65]projectedByteSpan,
) (n int, ok bool) {
	dir, err := columnbatch.OpenStripeDirectory(prefix, int(total))
	if err != nil {
		return 0, false
	}
	cols := dir.NumCols()
	if cols <= 0 || cols > 64 {
		return 0, false
	}
	var allMask uint64
	if cols == 64 {
		allMask = ^uint64(0)
	} else {
		allMask = (uint64(1) << uint(cols)) - 1
	}
	if colMask == 0 || colMask&^allMask != 0 || colMask == allMask {
		return 0, false
	}
	dirSize := uint64(len(prefix))
	intervals[0] = projectedByteSpan{lo: 0, hi: dirSize}
	n = 1
	for m := colMask; m != 0; m &= m - 1 {
		col := bits.TrailingZeros64(m)
		pos := columnbatch.StripeHeaderSize + col*columnbatch.StripeEntrySize
		var start uint64
		if col == 0 {
			start = dirSize
		} else {
			start = uint64(binary.LittleEndian.Uint32(prefix[pos-columnbatch.StripeEntrySize : pos-columnbatch.StripeEntrySize+4]))
		}
		end := uint64(binary.LittleEndian.Uint32(prefix[pos : pos+4]))
		if start == end {
			continue
		}
		if start <= intervals[n-1].hi {
			if end > intervals[n-1].hi {
				intervals[n-1].hi = end
			}
		} else {
			intervals[n] = projectedByteSpan{lo: start, hi: end}
			n++
		}
	}
	return n, true
}

func (c *Table) appendColumnarProjectedOverflowChainWithWindow(
	dst []byte,
	head storeio.PageRef,
	expectTotal uint32,
	colMask uint64,
	state *fileStoreState,
	readWin *storeio.MmapReadWindow,
	durableGen uint64,
) ([]byte, int, int, error) {
	if head == (storeio.PageRef{}) || head.Kind != storeio.PageOverflow || expectTotal == 0 {
		return dst[:0], 0, 0, ErrOverflowChainCorrupt
	}
	dst = dst[:0]
	if uint64(expectTotal) > uint64(math.MaxInt) {
		return dst, 0, 0, ErrOverflowChainCorrupt
	}
	if cap(dst) < int(expectTotal) {
		newCap := max(cap(dst)*2, int(expectTotal))
		dst = make([]byte, 0, newCap)
	}
	quantum := uint32(c.options.PageSize)
	fileEnd := state.fileEnd
	nextLogicalID := state.root.NextLogicalID
	ref := head
	want := uint64(expectTotal)
	var (
		have        uint64
		ivIdx       int
		nIntervals  int
		intervals   [65]projectedByteSpan
		dirSized    bool
		hdrReady    bool
		hdrFallback        = colMask == 0
		wantPrefix  uint64 = columnbatch.StripeHeaderSize
		pages       int
		skipped     int
	)
	for ref != (storeio.PageRef{}) {
		if pages > 0 && uint64(pages) > want {
			return dst[:0], pages, skipped, ErrOverflowChainCorrupt
		}
		pages++
		var (
			piece storeio.OverflowPageView
			lease storeio.PageLease
			err   error
		)
		if rawPage, ok := c.sliceDurableMmapPage(readWin, durableGen, ref); ok {
			header, payload, openErr := c.openMmapPageHeader(rawPage, ref)
			if openErr != nil {
				return dst[:0], pages, skipped, openErr
			}
			piece, err = storeio.PeekAdmittedCachedOverflowPage(header, payload, fileEnd, nextLogicalID, quantum)
			if err != nil {
				return dst[:0], pages, skipped, err
			}
		} else {
			lease, err = c.cache.Acquire(ref)
			if err != nil {
				return dst[:0], pages, skipped, err
			}
			piece, err = storeio.PeekAdmittedCachedOverflowPage(lease.Header(), lease.Payload(), fileEnd, nextLogicalID, quantum)
			if err != nil {
				lease.Release()
				return dst[:0], pages, skipped, err
			}
		}
		hdr := piece.Header()
		uncompLen := uint64(piece.UncompressedLen())
		if hdr.Total != want || hdr.Offset != have || uncompLen == 0 || uncompLen > want-have {
			lease.Release()
			return dst[:0], pages, skipped, ErrOverflowChainCorrupt
		}
		pageLo := have
		pageHi := have + uncompLen
		needed := true
		if hdrReady {
			for ivIdx < nIntervals && intervals[ivIdx].hi <= pageLo {
				ivIdx++
			}
			needed = ivIdx < nIntervals && intervals[ivIdx].lo < pageHi
		}
		if needed {
			nextDst, err := piece.AppendData(dst[:have])
			lease.Release()
			if err != nil {
				return dst[:0], pages, skipped, err
			}
			if uint64(len(nextDst)) != pageHi {
				return dst[:0], pages, skipped, ErrOverflowChainCorrupt
			}
			dst = nextDst
		} else {
			lease.Release()
			skipped++
		}
		have = pageHi
		if !hdrReady && !hdrFallback {
			if !dirSized && have >= columnbatch.StripeHeaderSize {
				dirSize, dErr := columnbatch.StripeDirectorySize(dst[:columnbatch.StripeHeaderSize])
				if dErr != nil || dirSize < columnbatch.StripeHeaderSize || uint64(dirSize) > want {
					hdrFallback = true
				} else {
					wantPrefix = uint64(dirSize)
					dirSized = true
				}
			}
			if !hdrFallback && dirSized && have >= wantPrefix {
				var ok bool
				nIntervals, ok = parseProjectedStripeIntervals(dst[:wantPrefix], want, colMask, &intervals)
				if ok {
					hdrReady = true
				} else {
					hdrFallback = true
				}
			}
		}
		ref = hdr.Next
	}
	if have != want {
		return dst[:0], pages, skipped, ErrOverflowChainCorrupt
	}
	return dst[:want], pages, skipped, nil
}

func (c *Table) streamWideColumnarLeafChunks(
	lease *storeio.PageLease,
	view *storeio.ColumnarPrimaryLeafView,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	state *fileStoreState,
	fn func(*columnbatch.Batch) error,
) error {
	total := view.Len()
	base, ordinal := view.OrdinalBase()
	numCols := view.NumCols()
	hasStripeOv := view.HasStripeOverflow()
	sHead := view.StripeOverflowHead()
	sTotal := view.StripeTotalBytes()
	var stripe []byte
	if !hasStripeOv {
		stripe = view.InlineStripe()
	}
	hasKeysOv := view.HasKeysOverflow()
	kHead := view.KeyOverflowHead()
	kTotal := view.KeyBlockTotalBytes()
	var fullKeys [][]byte
	if keys != nil && !hasKeysOv && !ordinal {
		var ok bool
		fullKeys, keys.arena, ok = view.DecodeKeysInto(keys.Keys, keys.arena)
		if !ok {
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	var inlineStripeBuf *[]byte
	if hasStripeOv || hasKeysOv {
		if !hasStripeOv {
			inlineStripeBuf = columnarInlineStripePool.Get(len(stripe))
			defer columnarInlineStripePool.Put(inlineStripeBuf)
			stripe = append((*inlineStripeBuf)[:0], stripe...)
			*inlineStripeBuf = stripe
		}
		lease.Release()
	} else {
		defer lease.Release()
	}

	if keys != nil && hasKeysOv {
		ov, err := c.readColumnarOverflowKeys(kHead, kTotal, total, state)
		if err != nil {
			return err
		}
		var ok bool
		fullKeys, keys.arena, ok = columnbatch.DecodeKeyBlockInto(ov.data, total, keys.Keys, keys.arena)
		// The key arena now owns every decoded key. Return the reader
		// before gathering the stripe so both can reuse a single lease.
		ov.release()
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	if keys != nil && !ordinal {
		defer func() { keys.Keys = fullKeys }()
	}
	// One chunk needs each column at most once in a full scan. Stream it
	// through the same bounded span reader as a sparse projection. A full
	// multi-chunk scan revisits every column, so gather the stripe just once.
	var entry *columnarOverflowDirEntry
	var dir *columnbatch.StripeDirectory
	var r *overflowChainReader
	if hasStripeOv && total > columnbatch.MaxBatchRows && (cols == nil || len(cols) >= numCols) {
		ov, err := c.readColumnarOverflowStripe(sHead, sTotal, state)
		if err != nil {
			return err
		}
		defer ov.release()
		stripe = ov.data
	} else if hasStripeOv {
		var err error
		entry, err = c.getOrBuildOverflowDir(sHead, sTotal, state, numCols)
		if err != nil {
			return err
		}
		defer entry.release()
		r = entry.mem.reader()
		defer r.release()
		dir, err = c.overflowDirectory(state, entry, r)
		if err != nil {
			return err
		}
		if dir.Rows() != total || dir.NumCols() != numCols {
			return columnbatch.ErrCorruptStream
		}
	}
	var sc *columnbatch.CompressedOpScratch
	if dir == nil {
		sc = columnarWidePointScratch.Get()
		defer columnarWidePointScratch.Put(sc)
	}
	for start := 0; start < total; start += columnbatch.MaxBatchRows {
		chunkRows := min(columnbatch.MaxBatchRows, total-start)
		var err error
		if dir != nil {
			err = c.decodeOverflowColumns(state, entry, r, dir, start, chunkRows, cols, dst)
		} else {
			err = columnbatch.DecodeWideStripeChunkWithScratchInto(dst, stripe, start, chunkRows, cols, sc)
		}
		if err != nil {
			return err
		}
		keys.selectChunk(fullKeys, base, start, chunkRows)
		if err := fn(dst); err != nil {
			return err
		}
	}
	return nil
}
