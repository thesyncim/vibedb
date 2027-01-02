package durable

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibemem/memlife"
)

// ErrColumnarLeafMismatch reports an attempt to run a direct "VCLF" columnar
// operation against a table containing non-empty "VCS1" document leaves.
var ErrColumnarLeafMismatch = errors.New("vibedb: table contains non-columnar primary leaves")

// ErrColumnarSchemaMismatch reports an attempt to upsert rows whose column
// count or column types disagree with existing "VCLF" leaves in the table.
var ErrColumnarSchemaMismatch = errors.New("vibedb: columnar batch schema mismatch")

// errColumnarChunkTooLarge signals PutColumnarBatch to halve its current
// per-tablet key chunk rather than macro-splitting an under-filled tablet.
var errColumnarChunkTooLarge = errors.New("vibedb: columnar chunk too large for single tablet transaction")

var errColumnarDetected = errors.New("columnar detected")

var errColumnarRouteSuperseded = errors.New("vibedb: columnar route superseded")

// enterColumnarPhysicalReadEpoch pins a physical state only when no pending
// parent overlay updates exist. Callers fall back to SnapshotInto otherwise.
func (c *Table) enterColumnarPhysicalReadEpoch() (*fileStoreState, primaryRCUEpoch, bool) {
	if c.primaryPendingParentsNonEmpty.Load() {
		return nil, primaryRCUEpoch{}, false
	}
	state, epoch, ok := c.enterPhysicalReadEpoch()
	if !ok {
		return nil, primaryRCUEpoch{}, false
	}
	if c.primaryPendingParentsNonEmpty.Load() {
		epoch.Exit()
		return nil, primaryRCUEpoch{}, false
	}
	return state, epoch, true
}

func (c *Table) primaryCatalogBounds(state *fileStoreState) storeio.GlobalTabletCatalogBounds {
	return storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
}

func columnarLeafLastKey(view *storeio.ColumnarPrimaryLeafView, dst []byte) ([]byte, bool) {
	if view.HasKeysOverflow() {
		return view.ExtLastKey()
	}
	return view.AppendKey(dst, view.Len()-1)
}

func checkColumnarLeafClass(
	header storeio.PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket storeio.BucketID,
) (empty bool, err error) {
	switch storeio.PrimaryLeafClassPayload(payload) {
	case storeio.CommonPrimaryLeafCompact:
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(header, payload, storeID, bucket)
		if !ok {
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if stripe.Len() == 0 {
			return true, nil
		}
		return false, ErrColumnarLeafMismatch
	case storeio.CommonPrimaryLeafColumnar:
		return false, nil
	default:
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
}

// admitColumnarPrimaryLeaf validates and admits a cached primary leaf payload
// for columnar operations. Empty compact ("VCS1") and empty columnar ("VCLF")
// leaves both return empty == true with a nil error; non-empty compact leaves
// fail closed with ErrColumnarLeafMismatch.
func admitColumnarPrimaryLeaf(
	header storeio.PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket storeio.BucketID,
) (view storeio.ColumnarPrimaryLeafView, empty bool, err error) {
	if empty, err = checkColumnarLeafClass(header, payload, storeID, bucket); empty || err != nil {
		return storeio.ColumnarPrimaryLeafView{}, empty, err
	}
	v, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(header, payload, storeID, bucket)
	if !ok {
		return storeio.ColumnarPrimaryLeafView{}, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return v, v.Len() == 0, nil
}

func admitColumnarWideLeaf(
	header storeio.PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket storeio.BucketID,
) (view storeio.ColumnarWideLeafView, empty bool, err error) {
	if empty, err = checkColumnarLeafClass(header, payload, storeID, bucket); empty || err != nil {
		return storeio.ColumnarWideLeafView{}, empty, err
	}
	wv, ok := storeio.AdmittedCachedColumnarWideLeaf(header, payload, storeID, bucket)
	if !ok {
		return storeio.ColumnarWideLeafView{}, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return wv, wv.Rows() == 0, nil
}

// ScanColumnarInto streams every non-empty "VCLF" columnar primary leaf in
// sorted primary-key order, decoding ONLY the requested column indices
// (cols == nil for all columns; non-nil empty []int{} for row-count-only)
// directly into the reusable dst batch (0 allocs/op warm!), and invokes fn(dst)
// for each leaf.
//
// Reads observe an immutable generation pinned for the duration of the call
// (snapshot isolation). Zero JSON encoding or decoding is performed.
func (c *Table) ScanColumnarInto(
	cols []int,
	dst *columnbatch.Batch,
	fn func(*columnbatch.Batch) error,
) error {
	if c == nil {
		return ErrClosed
	}
	if dst == nil {
		return columnbatch.ErrInvalidBatch
	}
	if fn == nil {
		return nil
	}
	if c.overlay().hasPending() {
		return ErrColumnarLeafMismatch
	}
	if state, epoch, ok := c.enterColumnarPhysicalReadEpoch(); ok {
		defer epoch.Exit()
		if state.root.PrimaryRoot == (storeio.PageRef{}) {
			return nil
		}
		return c.scanColumnarAtState(state, cols, dst, nil, fn)
	}
	var snap Snapshot
	if err := c.SnapshotInto(&snap); err != nil {
		return err
	}
	defer snap.Close()
	return snap.ScanColumnarInto(cols, dst, fn)
}

// ScanColumnarInto streams every non-empty "VCLF" columnar primary leaf in
// this Snapshot's pinned generation in sorted primary-key order, decoding ONLY
// the requested column indices directly into dst and invoking fn(dst).
func (s *Snapshot) ScanColumnarInto(
	cols []int,
	dst *columnbatch.Batch,
	fn func(*columnbatch.Batch) error,
) error {
	return s.ScanColumnarKeysInto(cols, dst, nil, fn)
}

// ColumnarKeys holds the physical primary keys of one decoded leaf. Keys
// correspond to dst rows and are borrowed only during the scan callback.
type ColumnarKeys struct {
	Keys  [][]byte
	arena []byte
}

// Reset drops large key storage between scans.
func (k *ColumnarKeys) Reset() {
	if cap(k.arena) > 64<<10 || cap(k.Keys) > 2048 {
		*k = ColumnarKeys{}
		return
	}
	clear(k.Keys[:cap(k.Keys)])
	k.Keys = k.Keys[:0]
	k.arena = k.arena[:0]
}

// ScanColumnarKeysInto also decodes the physical primary keys when keys is
// non-nil. This lets transaction scans test visibility before encoding a row.
func (s *Snapshot) ScanColumnarKeysInto(
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(*columnbatch.Batch) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if dst == nil {
		return columnbatch.ErrInvalidBatch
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
	return s.collection.scanColumnarAtState(s.state, cols, dst, keys, fn)
}

type columnarScanJob struct {
	c              *Table
	state          *fileStoreState
	router         *storeio.ResidentPrimaryRouter
	useRouter      bool
	residentRoutes []storeio.ResidentPrimaryRoute
	catalogRoutes  []storeio.SegmentedTabletRouterRoute
	totalRoutes    int
	cols           []int
	ctx            any
	fn             func(ctx any, worker int, batch *columnbatch.Batch) error
	nextIdx        atomic.Int64
	stopFlag       atomic.Bool
	errs           []error
}

type columnarScanPool struct {
	job     *columnarScanJob
	batches []*columnbatch.Batch
	wake    []chan struct{}
	runWG   sync.WaitGroup
	exitWG  sync.WaitGroup
}

func (p *columnarScanPool) ensureWorkers(n int) {
	for len(p.wake) < n {
		id := len(p.wake) + 1
		wake := make(chan struct{}, 1)
		p.wake = append(p.wake, wake)
		p.batches = append(p.batches, columnbatch.GetBatch())
		p.exitWG.Add(1)
		go p.serve(id, wake)
	}
}

func (p *columnarScanPool) serve(workerID int, wake chan struct{}) {
	defer p.exitWG.Done()
	for range wake {
		job := p.job
		dst := p.batches[workerID-1]
		runColumnarScanWorker(job, workerID, dst)
		p.runWG.Done()
	}
}

func (p *columnarScanPool) stop() {
	for _, ch := range p.wake {
		close(ch)
	}
	p.exitWG.Wait()
	for i, b := range p.batches {
		if b != nil {
			columnbatch.PutBatch(b)
			p.batches[i] = nil
		}
	}
	p.wake = nil
	p.batches = nil
	p.job = nil
}

func runColumnarScanWorker(job *columnarScanJob, workerID int, dst *columnbatch.Batch) {
	const chunkLeaves = 4
	c := job.c
	state := job.state
	router := job.router
	useRouter := job.useRouter
	cols := job.cols
	ctx := job.ctx
	fn := job.fn
	totalRoutes := job.totalRoutes
	cb := func(b *columnbatch.Batch) error {
		return fn(ctx, workerID, b)
	}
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
			var err error
			if useRouter {
				_, err = c.decodeColumnarResidentRoute(state, router, job.residentRoutes[i], cols, dst, nil, cb)
			} else {
				_, err = c.decodeColumnarLeafRoute(state, job.catalogRoutes[i], cols, dst, nil, cb)
			}
			if err != nil {
				job.errs[workerID] = err
				job.stopFlag.Store(true)
				return
			}
		}
	}
}

// ColumnarParallelScanScratch owns reusable route slices, worker state, and a
// parked worker pool for ScanColumnarParallelCtxInto so warm parallel scans
// allocate 0 B/op. Not safe for concurrent use by multiple goroutines.
type ColumnarParallelScanScratch struct {
	residentRoutes []storeio.ResidentPrimaryRoute
	catalogRoutes  []storeio.SegmentedTabletRouterRoute
	batch0         *columnbatch.Batch
	job            columnarScanJob
	pool           *columnarScanPool
	cleanup        runtime.Cleanup
	hasCleanup     bool
}

// Release stops parked workers and returns pooled batches.
func (s *ColumnarParallelScanScratch) Release() {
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
	if s.batch0 != nil {
		columnbatch.PutBatch(s.batch0)
		s.batch0 = nil
	}
	s.residentRoutes = nil
	s.catalogRoutes = nil
	s.job = columnarScanJob{}
}

func (s *ColumnarParallelScanScratch) ensurePool() *columnarScanPool {
	if s.pool == nil {
		p := new(columnarScanPool)
		s.pool = p
		s.cleanup = runtime.AddCleanup(s, (*columnarScanPool).stop, p)
		s.hasCleanup = true
	}
	return s.pool
}

// ScanColumnarParallel streams every non-empty "VCLF" columnar primary leaf in
// this Snapshot's pinned generation across up to workers concurrent goroutines,
// decoding ONLY the requested column indices into per-worker pooled batches and
// invoking fn(workerID, batch). Leaves are dynamically load-balanced in small
// chunks; order across workers is unspecified. When workers <= 1 or the
// table has at most 1 leaf, it executes inline on the caller's goroutine
// with zero goroutine spawn overhead.
func (s *Snapshot) ScanColumnarParallel(
	workers int,
	cols []int,
	fn func(worker int, batch *columnbatch.Batch) error,
) error {
	if fn == nil {
		return nil
	}
	return s.ScanColumnarParallelCtxInto(nil, workers, cols, fn, callParallelScanFn)
}

func callParallelScanFn(ctx any, worker int, batch *columnbatch.Batch) error {
	return ctx.(func(int, *columnbatch.Batch) error)(worker, batch)
}

// ScanColumnarParallelCtxInto executes a parallel columnar leaf scan reusing
// scratch (and its parked workers when scratch != nil) for 0-alloc warm scans.
// ctx is passed through verbatim to fn without closure allocation.
func (s *Snapshot) ScanColumnarParallelCtxInto(
	scratch *ColumnarParallelScanScratch,
	workers int,
	cols []int,
	ctx any,
	fn func(ctx any, worker int, batch *columnbatch.Batch) error,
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
	ownScratch := scratch == nil
	if ownScratch {
		scratch = &ColumnarParallelScanScratch{}
		defer scratch.Release()
	}
	if workers <= 1 {
		if scratch.batch0 == nil {
			scratch.batch0 = columnbatch.GetBatch()
		}
		return s.collection.scanColumnarAtState(s.state, cols, scratch.batch0, nil, func(b *columnbatch.Batch) error {
			return fn(ctx, 0, b)
		})
	}
	c := s.collection
	state := s.state
	catBounds := c.primaryCatalogBounds(state)
	router := c.primaryRouter.Load()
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
	if scratch.batch0 == nil {
		scratch.batch0 = columnbatch.GetBatch()
	}
	if totalRoutes == 1 {
		cb := func(b *columnbatch.Batch) error {
			return fn(ctx, 0, b)
		}
		if useRouter {
			_, err := c.decodeColumnarResidentRoute(state, router, scratch.residentRoutes[0], cols, scratch.batch0, nil, cb)
			return err
		}
		_, err := c.decodeColumnarLeafRoute(state, scratch.catalogRoutes[0], cols, scratch.batch0, nil, cb)
		return err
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
	job.router = router
	job.useRouter = useRouter
	job.residentRoutes = scratch.residentRoutes
	job.catalogRoutes = scratch.catalogRoutes
	job.totalRoutes = totalRoutes
	job.cols = cols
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
	runColumnarScanWorker(job, 0, scratch.batch0)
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
	job.router = nil
	job.residentRoutes = nil
	job.catalogRoutes = nil
	job.cols = nil
	job.ctx = nil
	job.fn = nil
	return firstErr
}

func (c *Table) decodeColumnarResidentRoute(
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	route storeio.ResidentPrimaryRoute,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(*columnbatch.Batch) error,
) (bool, error) {
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return false, err
	}
	return c.decodeColumnarLeafLease(state, &lease, route.Bucket, cols, dst, keys, fn)
}

func (c *Table) decodeColumnarLeafRoute(
	state *fileStoreState,
	route storeio.SegmentedTabletRouterRoute,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(*columnbatch.Batch) error,
) (bool, error) {
	lease, err := c.cache.Acquire(route.Ref)
	if err != nil {
		return false, err
	}
	return c.decodeColumnarLeafLease(state, &lease, route.Bucket, cols, dst, keys, fn)
}

func (c *Table) decodeColumnarLeafLease(
	state *fileStoreState,
	lease *storeio.PageLease,
	bucket storeio.BucketID,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(*columnbatch.Batch) error,
) (bool, error) {
	view, empty, err := admitColumnarPrimaryLeaf(lease.Header(), lease.Payload(), c.storeID, bucket)
	if err != nil {
		lease.Release()
		return false, err
	}
	if empty {
		lease.Release()
		return false, nil
	}
	if view.HasStripeOverflow() || view.HasKeysOverflow() || view.Len() > columnbatch.MaxBatchRows {
		if err := c.streamWideColumnarLeafChunks(lease, &view, cols, dst, keys, state, fn); err != nil {
			return false, err
		}
		return true, nil
	}
	if keys != nil {
		var ok bool
		keys.Keys, keys.arena, ok = view.DecodeKeysInto(keys.Keys, keys.arena)
		if !ok {
			lease.Release()
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	err = view.DecodeProjectedInto(dst, cols)
	lease.Release()
	if err != nil {
		return false, err
	}
	return true, fn(dst)
}

func (c *Table) scanColumnarAtState(
	state *fileStoreState,
	cols []int,
	dst *columnbatch.Batch,
	keys *ColumnarKeys,
	fn func(*columnbatch.Batch) error,
) error {
	if gen := state.root.Generation; gen != 0 && c.nonColumnarGen.Load() == gen {
		return ErrColumnarLeafMismatch
	}
	catBounds := c.primaryCatalogBounds(state)
	sawColumnar := false
	if router := c.primaryRouter.Load(); router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
		n := router.Len()
		for rank := 0; rank < n; rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			var (
				emitted bool
				err     error
			)
			if route.Ref.Generation <= state.root.Generation {
				emitted, err = c.decodeColumnarResidentRoute(state, router, route, cols, dst, keys, fn)
			} else {
				// A concurrent writer updated this shared cell after our snapshot
				// cut; resolve this rank's exact immutable leaf from state's root
				// using the router's immutable floor key.
				_, floor, floorOK := router.ResolveBucketFloor(route.Bucket)
				if !floorOK {
					return storeio.ErrSegmentedTabletRouterCorrupt
				}
				rootedRoute, rErr := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, floor)
				if rErr != nil {
					return rErr
				}
				emitted, err = c.decodeColumnarLeafRoute(state, rootedRoute, cols, dst, keys, fn)
			}
			if emitted {
				sawColumnar = true
			}
			if err != nil {
				if !sawColumnar && errors.Is(err, ErrColumnarLeafMismatch) && state.root.Generation != 0 {
					c.nonColumnarGen.Store(state.root.Generation)
				}
				return err
			}
		}
		return nil
	}
	err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		emitted, err := c.decodeColumnarLeafRoute(state, route, cols, dst, keys, fn)
		if emitted {
			sawColumnar = true
		}
		return err
	})
	if !sawColumnar && errors.Is(err, ErrColumnarLeafMismatch) && state.root.Generation != 0 {
		c.nonColumnarGen.Store(state.root.Generation)
	}
	return err
}

// GetColumnarInto performs a point lookup for key in a "VCLF" columnar
// table using O(log N) routing + O(log N) zero-alloc restart-anchor
// FindKey, then decodes ONLY the requested column indices (cols == nil for all
// columns) for the matched row into dst (dst.Rows == 1 on hit).
func (c *Table) GetColumnarInto(
	key []byte,
	cols []int,
	dst *columnbatch.Batch,
) (bool, error) {
	if c == nil {
		return false, ErrClosed
	}
	if dst == nil {
		return false, columnbatch.ErrInvalidBatch
	}
	if len(key) == 0 || len(key) > c.options.MaxKeyBytes {
		return false, nil
	}
	const maxSupersessionRetries = 4
	for range maxSupersessionRetries {
		if c.overlay().hasPending() {
			return false, ErrColumnarLeafMismatch
		}
		state, epoch, ok := c.enterColumnarPhysicalReadEpoch()
		if !ok {
			break
		}
		if state.root.PrimaryRoot == (storeio.PageRef{}) {
			epoch.Exit()
			return false, nil
		}
		found, err := c.getColumnarAtState(state, key, cols, dst, false)
		epoch.Exit()
		if !errors.Is(err, errColumnarRouteSuperseded) {
			return found, err
		}
	}
	var snap Snapshot
	if err := c.SnapshotInto(&snap); err != nil {
		return false, err
	}
	defer snap.Close()
	return snap.GetColumnarInto(key, cols, dst)
}

// GetColumnarStatusInto performs a projected single-row columnar lookup and
// classifies the outcome using the shared four-state PointStatus contract.
func (c *Table) GetColumnarStatusInto(
	key []byte,
	cols []int,
	dst *columnbatch.Batch,
) (PointStatus, error) {
	found, err := c.GetColumnarInto(key, cols, dst)
	if errors.Is(err, ErrColumnarLeafMismatch) {
		return PointUnsupported, nil
	}
	if err != nil {
		return PointError, err
	}
	if !found || dst.Rows == 0 {
		return PointAbsent, nil
	}
	return PointHit, nil
}

// GetColumnarInto performs a snapshot-isolated point lookup for key in this
// Snapshot's pinned generation, decoding ONLY the requested columns for the
// matched row into dst.
func (s *Snapshot) GetColumnarInto(
	key []byte,
	cols []int,
	dst *columnbatch.Batch,
) (bool, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return false, ErrClosed
	}
	if dst == nil {
		return false, columnbatch.ErrInvalidBatch
	}
	if len(key) == 0 || len(key) > s.collection.options.MaxKeyBytes {
		return false, nil
	}
	if s.state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, nil
	}
	return s.collection.getColumnarAtState(s.state, key, cols, dst, true)
}

var (
	columnarInlineStripePool = memlife.NewBytePool(0, storeio.CommonPrimaryLeafMaxExtentBytes)
	columnarWidePointScratch = memlife.NewPool(
		func() *columnbatch.CompressedOpScratch { return &columnbatch.CompressedOpScratch{} },
		nil,
	)
)

func (c *Table) getColumnarAtState(
	state *fileStoreState,
	key []byte,
	cols []int,
	dst *columnbatch.Batch,
	fromSnapshot bool,
) (bool, error) {
	var (
		lease  storeio.PageLease
		bucket storeio.BucketID
		routed bool
		err    error
	)
	if router := c.primaryRouter.Load(); router != nil && router.Generation() == state.root.Generation {
		resRoute, ok := router.Route(key)
		if !ok {
			return false, fmt.Errorf("%w: resident primary route", storeio.ErrSegmentedTabletRouterCorrupt)
		}
		if router.Generation() == state.root.Generation && resRoute.Ref.Generation <= state.root.Generation {
			lease, err = router.AcquireLeaf(c.cache, resRoute)
			if err != nil {
				return false, err
			}
			bucket = resRoute.Bucket
			routed = true
		} else if !fromSnapshot && c.primaryPendingParentsNonEmpty.Load() {
			return false, errColumnarRouteSuperseded
		}
	}
	if !routed {
		if !fromSnapshot && c.primaryPendingParentsNonEmpty.Load() {
			return false, errColumnarRouteSuperseded
		}
		catBounds := c.primaryCatalogBounds(state)
		route, err := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, key)
		if err != nil {
			return false, err
		}
		lease, err = c.cache.Acquire(route.Ref)
		if err != nil {
			return false, err
		}
		bucket = route.Bucket
	}
	defer lease.Release()

	view, empty, err := admitColumnarPrimaryLeaf(lease.Header(), lease.Payload(), c.storeID, bucket)
	if err != nil {
		return false, err
	}
	if empty {
		return false, nil
	}
	if view.HasStripeOverflow() || view.HasKeysOverflow() || view.Len() > columnbatch.MaxBatchRows {
		hasStripeOv := view.HasStripeOverflow()
		external := stripeRef(&view)
		hasKeysOv := view.HasKeysOverflow()
		kHead := view.KeyOverflowHead()
		kTotal := view.KeyBlockTotalBytes()
		rows := view.Len()
		var (
			rowIdx int
			found  bool
		)
		if !hasKeysOv {
			rowIdx, found = view.FindKey(key)
		} else {
			if fk, ok := view.FirstKey(); ok && bytes.Compare(key, fk) < 0 {
				return false, nil
			}
			if lk, ok := view.ExtLastKey(); ok && bytes.Compare(key, lk) > 0 {
				return false, nil
			}
		}
		var (
			inlineStripe    []byte
			inlineStripeBuf *[]byte
		)
		if !hasStripeOv {
			src := view.InlineStripe()
			if hasKeysOv {
				inlineStripeBuf = columnarInlineStripePool.Get(len(src))
				defer columnarInlineStripePool.Put(inlineStripeBuf)
				inlineStripe = append((*inlineStripeBuf)[:0], src...)
				*inlineStripeBuf = inlineStripe
			} else {
				inlineStripe = src
			}
		}
		if hasKeysOv || hasStripeOv {
			lease.Release()
		}
		if hasKeysOv {
			var err error
			rowIdx, found, err = c.findKeyInOverflowKeyChain(state, kHead, kTotal, rows, key)
			if err != nil {
				return false, err
			}
		}
		if !found {
			return false, nil
		}
		if hasStripeOv {
			return c.readOverflowRow(state, external, rowIdx, cols, dst)
		}
		stripe := inlineStripe
		if rows <= columnbatch.MaxBatchRows {
			if err := columnbatch.DecodeRowProjectedInto(dst, stripe, rowIdx, cols); err != nil {
				return false, err
			}
		} else {
			sc := columnarWidePointScratch.Get()
			defer columnarWidePointScratch.Put(sc)
			if err := columnbatch.DecodeWideStripeChunkWithScratchInto(dst, stripe, rowIdx, 1, cols, sc); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	rowIdx, found := view.FindKey(key)
	if !found {
		return false, nil
	}
	if err := view.DecodeRowProjectedInto(dst, rowIdx, cols); err != nil {
		return false, err
	}
	return true, nil
}

// ContainsAnyColumnarKey reports whether any key in keys already exists in this
// "VCLF" columnar table, returning the first matching key found.
// For sorted append-only batches where all keys exceed the table's current
// maximum key, this completes in O(log N) by inspecting only the rightmost leaf.
func (c *Table) ContainsAnyColumnarKey(keys [][]byte) ([]byte, bool, error) {
	if c == nil {
		return nil, false, ErrClosed
	}
	if len(keys) == 0 {
		return nil, false, nil
	}
	if c.overlay().hasPending() {
		return nil, false, ErrColumnarLeafMismatch
	}
	if state, epoch, ok := c.enterColumnarPhysicalReadEpoch(); ok {
		defer epoch.Exit()
		if state.root.PrimaryRoot == (storeio.PageRef{}) || state.root.DocumentCount == 0 {
			return nil, false, nil
		}
		return c.containsAnyColumnarKeyAtState(state, keys)
	}
	var snap Snapshot
	if err := c.SnapshotInto(&snap); err != nil {
		return nil, false, err
	}
	defer snap.Close()
	if snap.state.root.PrimaryRoot == (storeio.PageRef{}) || snap.state.root.DocumentCount == 0 {
		return nil, false, nil
	}
	return c.containsAnyColumnarKeyAtState(snap.state, keys)
}

func (c *Table) containsAnyColumnarKeyAtState(
	state *fileStoreState,
	keys [][]byte,
) ([]byte, bool, error) {
	catBounds := c.primaryCatalogBounds(state)
	router := c.primaryRouter.Load()
	minKey := keys[0]
	for i := 1; i < len(keys); i++ {
		if bytes.Compare(keys[i], minKey) < 0 {
			minKey = keys[i]
		}
	}
	if allAfterTail, err := c.columnarTailBeforeKey(state, router, catBounds, minKey); err != nil {
		return nil, false, err
	} else if allAfterTail {
		return nil, false, nil
	}

	var stackOrder [64]int
	keyOrder := columnarKeySearchOrder(keys, &stackOrder)

	var cursor columnarKeyProbeCursor
	defer cursor.release()

	for idx := range len(keys) {
		keyIdx := idx
		if keyOrder != nil {
			keyIdx = keyOrder[idx]
		}
		key := keys[keyIdx]
		if len(key) == 0 || len(key) > c.options.MaxKeyBytes {
			continue
		}
		found, err := cursor.probe(c, state, router, catBounds, key)
		if err != nil {
			return nil, false, err
		}
		if found {
			return key, true, nil
		}
	}
	return nil, false, nil
}

// columnarTailBeforeKey probes the rightmost leaf's maximum key so append-only
// batches exceeding the table tail return in O(1) via the resident router (or
// O(log N) via the catalog root).
func (c *Table) columnarTailBeforeKey(
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	catBounds storeio.GlobalTabletCatalogBounds,
	minKey []byte,
) (bool, error) {
	var (
		tailLease  storeio.PageLease
		tailBucket storeio.BucketID
		tailRouted bool
		err        error
	)
	if router != nil && router.Generation() == state.root.Generation && router.Len() > 0 {
		resTail, ok := router.RouteAtRank(router.Len() - 1)
		if !ok {
			return false, fmt.Errorf("%w: resident primary tail route", storeio.ErrSegmentedTabletRouterCorrupt)
		}
		if router.Generation() == state.root.Generation && resTail.Ref.Generation <= state.root.Generation {
			tailLease, err = router.AcquireLeaf(c.cache, resTail)
			if err != nil {
				return false, err
			}
			tailBucket = resTail.Bucket
			tailRouted = true
		}
	}
	if !tailRouted {
		var maxProbe [storeio.CommonPrimaryLeafMaxKeyBytes]byte
		for i := range maxProbe {
			maxProbe[i] = 0xff
		}
		tailRoute, err := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, maxProbe[:])
		if err != nil {
			return false, err
		}
		tailLease, err = c.cache.Acquire(tailRoute.Ref)
		if err != nil {
			return false, err
		}
		tailBucket = tailRoute.Bucket
	}
	defer tailLease.Release()

	tailPayload := tailLease.Payload()
	if storeio.PrimaryLeafClassPayload(tailPayload) != storeio.CommonPrimaryLeafColumnar {
		return false, nil
	}
	tailView, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
		tailLease.Header(), tailPayload, c.storeID, tailBucket,
	)
	if !ok {
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if tailView.Len() == 0 {
		return false, nil
	}
	var lastBuf [storeio.CommonPrimaryLeafMaxKeyBytes]byte
	lastKey, kOK := columnarLeafLastKey(&tailView, lastBuf[:0])
	return kOK && bytes.Compare(lastKey, minKey) < 0, nil
}

// columnarKeySearchOrder returns an index permutation sorted by key when keys
// is unsorted so each leaf and overflow keyBlock is acquired at most once.
func columnarKeySearchOrder(keys [][]byte, stackOrder *[64]int) []int {
	iterKeys := len(keys)
	if iterKeys <= 1 {
		return nil
	}
	sorted := true
	for i := 1; i < iterKeys; i++ {
		if bytes.Compare(keys[i-1], keys[i]) > 0 {
			sorted = false
			break
		}
	}
	if sorted {
		return nil
	}
	var keyOrder []int
	if iterKeys <= len(stackOrder) {
		keyOrder = stackOrder[:iterKeys]
	} else {
		keyOrder = make([]int, iterKeys)
	}
	for i := range iterKeys {
		keyOrder[i] = i
	}
	slices.SortFunc(keyOrder, func(i, j int) int {
		return bytes.Compare(keys[i], keys[j])
	})
	return keyOrder
}

type columnarKeyProbeCursor struct {
	curRef     storeio.PageRef
	hasRoute   bool
	hasLease   bool
	lease      storeio.PageLease
	view       storeio.ColumnarPrimaryLeafView
	keyOv      columnarOverflowBuf
	keyOvReady bool
	keyOvRows  int
	keyOvFirst []byte
	keyOvLast  []byte
	firstBuf   [storeio.CommonPrimaryLeafMaxKeyBytes]byte
	lastBuf    [storeio.CommonPrimaryLeafMaxKeyBytes]byte
}

func (cur *columnarKeyProbeCursor) release() {
	if cur.keyOvReady {
		cur.keyOv.release()
		cur.keyOv = columnarOverflowBuf{}
		cur.keyOvReady = false
	}
	if cur.hasLease {
		cur.lease.Release()
		cur.lease = storeio.PageLease{}
		cur.hasLease = false
	}
	cur.keyOvRows = 0
	cur.keyOvFirst = nil
	cur.keyOvLast = nil
	cur.hasRoute = false
}

func (cur *columnarKeyProbeCursor) loadLeaf(
	c *Table,
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	catBounds storeio.GlobalTabletCatalogBounds,
	key []byte,
) (skip bool, err error) {
	var (
		nextRef    storeio.PageRef
		nextBucket storeio.BucketID
		resRoute   storeio.ResidentPrimaryRoute
		fromRouter bool
	)
	if router != nil && router.Generation() == state.root.Generation {
		r, ok := router.Route(key)
		if !ok {
			return false, fmt.Errorf("%w: resident primary route", storeio.ErrSegmentedTabletRouterCorrupt)
		}
		if router.Generation() == state.root.Generation && r.Ref.Generation <= state.root.Generation {
			resRoute = r
			nextRef = r.Ref
			nextBucket = r.Bucket
			fromRouter = true
		}
	}
	if !fromRouter {
		route, rErr := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, key)
		if rErr != nil {
			return false, rErr
		}
		nextRef = route.Ref
		nextBucket = route.Bucket
	}
	if cur.hasRoute && nextRef == cur.curRef {
		return false, nil
	}
	cur.release()
	var l storeio.PageLease
	if fromRouter {
		l, err = router.AcquireLeaf(c.cache, resRoute)
	} else {
		l, err = c.cache.Acquire(nextRef)
	}
	if err != nil {
		return false, err
	}
	v, empty, admitErr := admitColumnarPrimaryLeaf(l.Header(), l.Payload(), c.storeID, nextBucket)
	if admitErr != nil {
		l.Release()
		return false, admitErr
	}
	if empty {
		l.Release()
		return true, nil
	}
	cur.curRef = nextRef
	cur.hasRoute = true
	if !v.HasKeysOverflow() {
		cur.lease = l
		cur.hasLease = true
		cur.view = v
		return false, nil
	}
	// Copy bounds and overflow metadata and release the leaf PageLease BEFORE
	// acquiring overflow pages (prevents pin exhaustion/deadlock).
	kHead := v.KeyOverflowHead()
	kTotal := v.KeyBlockTotalBytes()
	rows := v.Len()
	var hasFirst, hasLast bool
	if fk, ok := v.FirstKey(); ok {
		cur.keyOvFirst = append(cur.firstBuf[:0], fk...)
		hasFirst = true
	}
	if lk, ok := v.ExtLastKey(); ok {
		cur.keyOvLast = append(cur.lastBuf[:0], lk...)
		hasLast = true
	}
	l.Release()
	if (hasFirst && bytes.Compare(key, cur.keyOvFirst) < 0) ||
		(hasLast && bytes.Compare(key, cur.keyOvLast) > 0) {
		cur.release()
		return true, nil
	}
	ov, ovErr := c.readColumnarOverflowKeys(kHead, kTotal, rows, state)
	if ovErr != nil {
		return false, ovErr
	}
	if columnbatch.ValidateKeyBlock(ov.data, rows) != nil {
		ov.release()
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	cur.keyOv = ov
	cur.keyOvReady = true
	cur.keyOvRows = rows
	return false, nil
}

func (cur *columnarKeyProbeCursor) probe(
	c *Table,
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	catBounds storeio.GlobalTabletCatalogBounds,
	key []byte,
) (bool, error) {
	skip, err := cur.loadLeaf(c, state, router, catBounds, key)
	if err != nil || skip {
		return false, err
	}
	if cur.keyOvReady {
		if (len(cur.keyOvFirst) > 0 && bytes.Compare(key, cur.keyOvFirst) < 0) ||
			(len(cur.keyOvLast) > 0 && bytes.Compare(key, cur.keyOvLast) > 0) {
			return false, nil
		}
		_, found, ok := columnbatch.SeekKeyBlock(cur.keyOv.data, cur.keyOvRows, key)
		if !ok {
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		return found, nil
	}
	_, found := cur.view.FindKey(key)
	return found, nil
}
