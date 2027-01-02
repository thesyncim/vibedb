package durable

import (
	"encoding/binary"
	"math"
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
	c := s.collection
	state := s.state
	catBounds := c.primaryCatalogBounds(state)
	if sc == nil {
		var tmp ColumnarRawScanScratch
		return s.ScanColumnarRawStripesInto(&tmp, fn)
	}
	readWin, durableGen := c.pinDurableReadWindow()
	defer readWin.Release()
	blockView := &sc.blockView
	blockView.table = c
	blockView.state = state
	blockView.readWin = readWin
	blockView.durableGen = durableGen
	defer func() { *blockView = ColumnarRawBlockView{} }()

	// Direct single-leaf fast path (0 closures, 0 allocs warm).
	if state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		bucket := storeio.BucketID(bucketU)
		if rawPage, ok := c.sliceDurableMmapPage(readWin, durableGen, state.root.PrimaryRoot); ok {
			return c.visitColumnarRawMmap(rawPage, state.root.PrimaryRoot, bucket, blockView, fn)
		}
		lease, err := c.cache.Acquire(state.root.PrimaryRoot)
		if err != nil {
			return err
		}
		return c.visitColumnarRawLease(&lease, bucket, blockView, fn)
	}

	visitRoute := func(route storeio.SegmentedTabletRouterRoute) error {
		if rawPage, ok := c.sliceDurableMmapPage(readWin, durableGen, route.Ref); ok {
			return c.visitColumnarRawMmap(rawPage, route.Ref, route.Bucket, blockView, fn)
		}
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		return c.visitColumnarRawLease(&lease, route.Bucket, blockView, fn)
	}

	if router := c.primaryRouter.Load(); router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
		n := router.Len()
		for rank := 0; rank < n; rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			if route.Ref.Generation <= state.root.Generation {
				if rawPage, ok := c.sliceDurableMmapPage(readWin, durableGen, route.Ref); ok {
					if err := c.visitColumnarRawMmap(rawPage, route.Ref, route.Bucket, blockView, fn); err != nil {
						return err
					}
					continue
				}
				lease, err := router.AcquireLeaf(c.cache, route)
				if err != nil {
					return err
				}
				if err := c.visitColumnarRawLease(&lease, route.Bucket, blockView, fn); err != nil {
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
			if err := visitRoute(rootedRoute); err != nil {
				return err
			}
		}
		return nil
	}
	return c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, visitRoute)
}

func (c *Table) visitColumnarRawMmap(
	rawPage []byte, ref storeio.PageRef, bucket storeio.BucketID,
	blockView *ColumnarRawBlockView, fn func(*ColumnarRawBlockView) error,
) error {
	header, payload, err := c.openMmapPageHeader(rawPage, ref)
	if err != nil {
		return err
	}
	wv, empty, err := admitColumnarWideLeaf(header, payload, c.storeID, bucket)
	if err != nil || empty {
		return err
	}
	blockView.wide = wv
	defer func() { blockView.wide = storeio.ColumnarWideLeafView{} }()
	return fn(blockView)
}

func (c *Table) visitColumnarRawMmapCtx(
	rawPage []byte, ref storeio.PageRef, bucket storeio.BucketID,
	blockView *ColumnarRawBlockView,
	ctx any, worker int,
	fn func(ctx any, worker int, v *ColumnarRawBlockView) error,
) error {
	header, payload, err := c.openMmapPageHeader(rawPage, ref)
	if err != nil {
		return err
	}
	wv, empty, err := admitColumnarWideLeaf(header, payload, c.storeID, bucket)
	if err != nil || empty {
		return err
	}
	blockView.wide = wv
	defer func() { blockView.wide = storeio.ColumnarWideLeafView{} }()
	return fn(ctx, worker, blockView)
}

// visitColumnarRawLease owns the lease through the callback. A compact
// leaf is valid here only when it represents the empty primary graph.
func (c *Table) visitColumnarRawLease(
	lease *storeio.PageLease, bucket storeio.BucketID,
	blockView *ColumnarRawBlockView, fn func(*ColumnarRawBlockView) error,
) error {
	defer lease.Release()
	wv, empty, err := admitColumnarWideLeaf(lease.Header(), lease.Payload(), c.storeID, bucket)
	if err != nil || empty {
		return err
	}
	blockView.wide = wv
	defer func() { blockView.wide = storeio.ColumnarWideLeafView{} }()
	return fn(blockView)
}

func (c *Table) visitColumnarRawLeaseCtx(
	lease *storeio.PageLease, bucket storeio.BucketID,
	blockView *ColumnarRawBlockView,
	ctx any, worker int,
	fn func(ctx any, worker int, v *ColumnarRawBlockView) error,
) error {
	defer lease.Release()
	wv, empty, err := admitColumnarWideLeaf(lease.Header(), lease.Payload(), c.storeID, bucket)
	if err != nil || empty {
		return err
	}
	blockView.wide = wv
	defer func() { blockView.wide = storeio.ColumnarWideLeafView{} }()
	return fn(ctx, worker, blockView)
}

type columnarRawScanJob struct {
	c              *Table
	state          *fileStoreState
	readWin        *storeio.MmapReadWindow
	durableGen     uint64
	router         *storeio.ResidentPrimaryRouter
	useRouter      bool
	residentRoutes []storeio.ResidentPrimaryRoute
	catalogRoutes  []storeio.SegmentedTabletRouterRoute
	totalRoutes    int
	ctx            any
	fn             func(ctx any, worker int, v *ColumnarRawBlockView) error
	nextIdx        atomic.Int64
	stopFlag       atomic.Bool
	errs           []error
}

type columnarRawScanPool struct {
	job    *columnarRawScanJob
	views  []ColumnarRawBlockView
	wake   []chan struct{}
	runWG  sync.WaitGroup
	exitWG sync.WaitGroup
}

func (p *columnarRawScanPool) ensureWorkers(n int) {
	for len(p.wake) < n {
		id := len(p.wake) + 1
		wake := make(chan struct{}, 1)
		p.wake = append(p.wake, wake)
		p.views = append(p.views, ColumnarRawBlockView{})
		p.exitWG.Add(1)
		go p.serve(id, wake)
	}
}

func (p *columnarRawScanPool) serve(workerID int, wake chan struct{}) {
	defer p.exitWG.Done()
	for range wake {
		job := p.job
		runColumnarRawScanWorker(job, workerID, &p.views[workerID-1])
		p.runWG.Done()
	}
}

func (p *columnarRawScanPool) stop() {
	for _, ch := range p.wake {
		close(ch)
	}
	p.exitWG.Wait()
	p.wake = nil
	p.views = nil
	p.job = nil
}

func runColumnarRawScanWorker(job *columnarRawScanJob, workerID int, blockView *ColumnarRawBlockView) {
	const chunkLeaves = 4
	c := job.c
	state := job.state
	readWin := job.readWin
	durableGen := job.durableGen
	router := job.router
	useRouter := job.useRouter
	ctx := job.ctx
	fn := job.fn
	totalRoutes := job.totalRoutes
	blockView.table = c
	blockView.state = state
	blockView.readWin = readWin
	blockView.durableGen = durableGen
	defer func() { *blockView = ColumnarRawBlockView{} }()
	for !job.stopFlag.Load() {
		start := int(job.nextIdx.Add(chunkLeaves) - chunkLeaves)
		if start >= totalRoutes {
			return
		}
		end := min(start+chunkLeaves, totalRoutes)
		for i := start; i < end; i++ {
			if job.stopFlag.Load() {
				return
			}
			var (
				ref    storeio.PageRef
				bucket storeio.BucketID
			)
			if useRouter {
				route := job.residentRoutes[i]
				ref = route.Ref
				bucket = route.Bucket
			} else {
				route := job.catalogRoutes[i]
				ref = route.Ref
				bucket = route.Bucket
			}
			var err error
			if rawPage, ok := c.sliceDurableMmapPage(readWin, durableGen, ref); ok {
				err = c.visitColumnarRawMmapCtx(rawPage, ref, bucket, blockView, ctx, workerID, fn)
			} else {
				var lease storeio.PageLease
				if useRouter {
					lease, err = router.AcquireLeaf(c.cache, job.residentRoutes[i])
				} else {
					lease, err = c.cache.Acquire(ref)
				}
				if err == nil {
					err = c.visitColumnarRawLeaseCtx(&lease, bucket, blockView, ctx, workerID, fn)
				}
			}
			if err != nil {
				job.errs[workerID] = err
				job.stopFlag.Store(true)
				return
			}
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
		p := new(columnarRawScanPool)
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
		bucket := storeio.BucketID(bucketU)
		blockView := &scratch.blockView0
		blockView.table = c
		blockView.state = state
		blockView.readWin = readWin
		blockView.durableGen = durableGen
		defer func() { *blockView = ColumnarRawBlockView{} }()
		if rawPage, ok := c.sliceDurableMmapPage(readWin, durableGen, state.root.PrimaryRoot); ok {
			return c.visitColumnarRawMmapCtx(rawPage, state.root.PrimaryRoot, bucket, blockView, ctx, 0, fn)
		}
		lease, err := c.cache.Acquire(state.root.PrimaryRoot)
		if err != nil {
			return err
		}
		return c.visitColumnarRawLeaseCtx(&lease, bucket, blockView, ctx, 0, fn)
	}

	router := c.primaryRouter.Load()
	if workers <= 1 {
		blockView := &scratch.blockView0
		blockView.table = c
		blockView.state = state
		blockView.readWin = readWin
		blockView.durableGen = durableGen
		defer func() { *blockView = ColumnarRawBlockView{} }()
		if router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
			n := router.Len()
			for rank := 0; rank < n; rank++ {
				route, ok := router.RouteAtRank(rank)
				if !ok {
					return storeio.ErrSegmentedTabletRouterCorrupt
				}
				if route.Ref.Generation <= state.root.Generation {
					if rawPage, ok := c.sliceDurableMmapPage(readWin, durableGen, route.Ref); ok {
						if err := c.visitColumnarRawMmapCtx(rawPage, route.Ref, route.Bucket, blockView, ctx, 0, fn); err != nil {
							return err
						}
						continue
					}
					lease, err := router.AcquireLeaf(c.cache, route)
					if err != nil {
						return err
					}
					if err := c.visitColumnarRawLeaseCtx(&lease, route.Bucket, blockView, ctx, 0, fn); err != nil {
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
				if rawPage, ok := c.sliceDurableMmapPage(readWin, durableGen, rootedRoute.Ref); ok {
					if err := c.visitColumnarRawMmapCtx(rawPage, rootedRoute.Ref, rootedRoute.Bucket, blockView, ctx, 0, fn); err != nil {
						return err
					}
					continue
				}
				lease, err := c.cache.Acquire(rootedRoute.Ref)
				if err != nil {
					return err
				}
				if err := c.visitColumnarRawLeaseCtx(&lease, rootedRoute.Bucket, blockView, ctx, 0, fn); err != nil {
					return err
				}
			}
			return nil
		}
		return c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
			if rawPage, ok := c.sliceDurableMmapPage(readWin, durableGen, route.Ref); ok {
				return c.visitColumnarRawMmapCtx(rawPage, route.Ref, route.Bucket, blockView, ctx, 0, fn)
			}
			lease, err := c.cache.Acquire(route.Ref)
			if err != nil {
				return err
			}
			return c.visitColumnarRawLeaseCtx(&lease, route.Bucket, blockView, ctx, 0, fn)
		})
	}

	useRouter := false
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
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			if route.Ref.Generation > state.root.Generation {
				allCurrent = false
				break
			}
			scratch.residentRoutes = append(scratch.residentRoutes, route)
		}
		if allCurrent && router.Generation() == state.root.Generation {
			useRouter = true
		} else {
			scratch.residentRoutes = scratch.residentRoutes[:0]
		}
	}
	if !useRouter {
		if err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
			scratch.catalogRoutes = append(scratch.catalogRoutes, route)
			return nil
		}); err != nil {
			return err
		}
	}
	totalRoutes := len(scratch.catalogRoutes)
	if useRouter {
		totalRoutes = len(scratch.residentRoutes)
	}
	if totalRoutes == 0 {
		return nil
	}
	if totalRoutes == 1 {
		blockView := &scratch.blockView0
		blockView.table = c
		blockView.state = state
		blockView.readWin = readWin
		blockView.durableGen = durableGen
		defer func() { *blockView = ColumnarRawBlockView{} }()
		var (
			ref    storeio.PageRef
			bucket storeio.BucketID
		)
		if useRouter {
			route := scratch.residentRoutes[0]
			ref = route.Ref
			bucket = route.Bucket
		} else {
			route := scratch.catalogRoutes[0]
			ref = route.Ref
			bucket = route.Bucket
		}
		if rawPage, ok := c.sliceDurableMmapPage(readWin, durableGen, ref); ok {
			return c.visitColumnarRawMmapCtx(rawPage, ref, bucket, blockView, ctx, 0, fn)
		}
		var (
			lease storeio.PageLease
			err   error
		)
		if useRouter {
			lease, err = router.AcquireLeaf(c.cache, scratch.residentRoutes[0])
		} else {
			lease, err = c.cache.Acquire(ref)
		}
		if err != nil {
			return err
		}
		return c.visitColumnarRawLeaseCtx(&lease, bucket, blockView, ctx, 0, fn)
	}
	if workers > totalRoutes {
		workers = totalRoutes
	}
	job := &scratch.job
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
	pool.runWG.Add(workers - 1)
	for w := 1; w < workers; w++ {
		pool.wake[w-1] <- struct{}{}
	}
	runColumnarRawScanWorker(job, 0, &scratch.blockView0)
	pool.runWG.Wait()
	pool.job = nil

	var firstErr error
	for w := 0; w < workers; w++ {
		if firstErr == nil && errs[w] != nil {
			firstErr = errs[w]
		}
	}
	clear(errs)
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
