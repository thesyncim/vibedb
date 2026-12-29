package storeio

import (
	"context"
	"errors"
	"sync"

	"github.com/thesyncim/vibemem/memlife"
)

const (
	defaultPrefetchRingDepth   = 16
	defaultPrefetchRingWorkers = 2
	prefetchRingMaxPooledSlots = 256
)

var (
	// ErrPrefetchRingClosed reports Submit or WaitNext after Close.
	ErrPrefetchRingClosed = errors.New("vibedb: async stripe prefetch ring is closed")
	// ErrPrefetchRingCanceled reports Submit or WaitNext stopped by Cancel.
	ErrPrefetchRingCanceled = errors.New("vibedb: async stripe prefetch ring is canceled")
)

// PrefetchFetchFunc loads one PageRef for an AsyncStripePrefetchRing.
type PrefetchFetchFunc func(ctx context.Context, ref PageRef) (PageLease, error)

// AsyncStripePrefetchOptions configures an AsyncStripePrefetchRing.
type AsyncStripePrefetchOptions struct {
	// Depth bounds total queued/prefetched slots split evenly across two
	// alternating banks. Odd values are rounded up to the next even integer.
	// Zero selects defaultPrefetchRingDepth.
	Depth int
	// Workers sets the number of background prefetch goroutines. Zero selects
	// defaultPrefetchRingWorkers.
	Workers int
	// Fetch overrides the default PageCache.Acquire loader when non-nil.
	Fetch PrefetchFetchFunc
}

// PrefetchResult carries the completed outcome of one submitted PageRef in
// strict FIFO submission order. Callers must call Lease.Release when Err is nil
// and Lease is non-zero.
type PrefetchResult struct {
	Ref   PageRef
	Lease PageLease
	Err   error
}

type prefetchSlotState uint8

const (
	prefetchSlotEmpty prefetchSlotState = iota
	prefetchSlotQueued
	prefetchSlotInFlight
	prefetchSlotReady
)

type prefetchSlot struct {
	ref   PageRef
	lease PageLease
	err   error
	state prefetchSlotState
	gen   uint64
}

type prefetchBank struct {
	slots []prefetchSlot
}

var prefetchBankPool = memlife.NewPool(
	func() *prefetchBank { return &prefetchBank{} },
	func(b *prefetchBank) bool {
		if b == nil || cap(b.slots) > prefetchRingMaxPooledSlots {
			return false
		}
		clear(b.slots)
		b.slots = b.slots[:0]
		return true
	},
)

func acquirePrefetchBank(bankCap int) *prefetchBank {
	b := prefetchBankPool.Get()
	if cap(b.slots) < bankCap {
		b.slots = make([]prefetchSlot, bankCap)
	} else {
		b.slots = b.slots[:bankCap]
		clear(b.slots)
	}
	return b
}

// AsyncStripePrefetchRing is a bounded double-buffered ring that overlaps
// asynchronous page/stripe prefetching ahead of sequential scan consumers
// while preserving strict FIFO delivery order.
//
// Two fixed banks alternate roles (banks[(seq/bankCap)&1]) so consumers
// draining one bank do not share slots with workers populating the other.
// Backpressure blocks Submit when both banks are full until WaitNext, Cancel,
// or Close makes progress.
type AsyncStripePrefetchRing struct {
	cache    *PageCache
	fetch    PrefetchFetchFunc
	bankCap  uint64
	totalCap uint64
	ctx      context.Context
	cancelFn context.CancelFunc

	mu         sync.Mutex
	workerCond *sync.Cond
	spaceCond  *sync.Cond
	readyCond  *sync.Cond

	banks    [2]*prefetchBank
	head     uint64
	fetchSeq uint64
	tail     uint64
	gen      uint64
	canceled bool
	closed   bool

	wg sync.WaitGroup
}

// NewAsyncStripePrefetchRing creates and starts a bounded double-buffered
// prefetch ring. Either cache or opts.Fetch must be non-nil.
func NewAsyncStripePrefetchRing(
	cache *PageCache,
	opts AsyncStripePrefetchOptions,
) (*AsyncStripePrefetchRing, error) {
	if cache == nil && opts.Fetch == nil {
		return nil, ErrPageCacheReference
	}
	if opts.Depth < 0 || opts.Workers < 0 {
		return nil, ErrPageCacheReference
	}
	depth := opts.Depth
	if depth == 0 {
		depth = defaultPrefetchRingDepth
	}
	if depth&1 != 0 {
		depth++
	}
	workers := opts.Workers
	if workers == 0 {
		workers = defaultPrefetchRingWorkers
	}
	fetch := opts.Fetch
	if fetch == nil {
		fetch = func(ctx context.Context, ref PageRef) (PageLease, error) {
			if err := ctx.Err(); err != nil {
				return PageLease{}, err
			}
			return cache.Acquire(ref)
		}
	}
	ctx, cancelFn := context.WithCancel(context.Background())
	bankCap := depth / 2
	r := &AsyncStripePrefetchRing{
		cache:    cache,
		fetch:    fetch,
		bankCap:  uint64(bankCap),
		totalCap: uint64(depth),
		ctx:      ctx,
		cancelFn: cancelFn,
	}
	r.banks[0] = acquirePrefetchBank(bankCap)
	r.banks[1] = acquirePrefetchBank(bankCap)
	r.workerCond = sync.NewCond(&r.mu)
	r.spaceCond = sync.NewCond(&r.mu)
	r.readyCond = sync.NewCond(&r.mu)
	r.wg.Add(workers)
	for range workers {
		go r.worker()
	}
	return r, nil
}

func (r *AsyncStripePrefetchRing) slotAt(seq uint64) *prefetchSlot {
	bank := r.banks[(seq/r.bankCap)&1]
	return &bank.slots[seq%r.bankCap]
}

// Len reports the number of submitted items not yet returned by WaitNext.
func (r *AsyncStripePrefetchRing) Len() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	n := int(r.tail - r.head)
	r.mu.Unlock()
	return n
}

// Submit enqueues ref for asynchronous prefetching in FIFO order. If both
// banks are full, Submit blocks until a slot is consumed by WaitNext or the
// ring is canceled or closed.
func (r *AsyncStripePrefetchRing) Submit(ref PageRef) error {
	if r == nil {
		return ErrPrefetchRingClosed
	}
	r.mu.Lock()
	for r.tail-r.head >= r.totalCap && !r.closed && !r.canceled {
		r.spaceCond.Wait()
	}
	if r.closed {
		r.mu.Unlock()
		return ErrPrefetchRingClosed
	}
	if r.canceled {
		r.mu.Unlock()
		return ErrPrefetchRingCanceled
	}
	slot := r.slotAt(r.tail)
	slot.ref = ref
	slot.lease = PageLease{}
	slot.err = nil
	slot.state = prefetchSlotQueued
	slot.gen = r.gen
	r.tail++
	r.workerCond.Signal()
	r.mu.Unlock()
	return nil
}

// WaitNext blocks until the next submitted PageRef in FIFO order completes,
// or until the ring is canceled or closed.
func (r *AsyncStripePrefetchRing) WaitNext() (PrefetchResult, error) {
	if r == nil {
		return PrefetchResult{}, ErrPrefetchRingClosed
	}
	r.mu.Lock()
	for !r.closed && !r.canceled {
		if r.head < r.tail && r.slotAt(r.head).state == prefetchSlotReady {
			slot := r.slotAt(r.head)
			res := PrefetchResult{Ref: slot.ref, Lease: slot.lease, Err: slot.err}
			*slot = prefetchSlot{}
			r.head++
			r.spaceCond.Signal()
			if r.head < r.tail && r.slotAt(r.head).state == prefetchSlotReady {
				r.readyCond.Signal()
			}
			r.mu.Unlock()
			return res, nil
		}
		r.readyCond.Wait()
	}
	if r.closed {
		r.mu.Unlock()
		return PrefetchResult{}, ErrPrefetchRingClosed
	}
	r.mu.Unlock()
	return PrefetchResult{}, ErrPrefetchRingCanceled
}

// Cancel aborts queued and in-flight prefetches, releases any unread ready
// leases, and wakes all blocked Submit and WaitNext callers. It is safe to
// call concurrently and multiple times.
func (r *AsyncStripePrefetchRing) Cancel() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.canceled {
		r.mu.Unlock()
		return
	}
	r.canceled = true
	r.cancelFn()
	toRelease := r.drainReadyLocked()
	r.gen++
	r.head = r.tail
	r.fetchSeq = r.tail
	r.workerCond.Broadcast()
	r.spaceCond.Broadcast()
	r.readyCond.Broadcast()
	r.mu.Unlock()
	releasePrefetchLeases(toRelease)
}

// Close cancels pending work, waits for every background worker to exit,
// releases any unread leases, and returns both banks to the memlife pool.
func (r *AsyncStripePrefetchRing) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.canceled = true
	r.cancelFn()
	toRelease := r.drainReadyLocked()
	r.gen++
	r.head = r.tail
	r.fetchSeq = r.tail
	r.workerCond.Broadcast()
	r.spaceCond.Broadcast()
	r.readyCond.Broadcast()
	r.mu.Unlock()

	releasePrefetchLeases(toRelease)
	r.wg.Wait()

	r.mu.Lock()
	for i := range r.banks {
		if r.banks[i] != nil {
			prefetchBankPool.Put(r.banks[i])
			r.banks[i] = nil
		}
	}
	r.mu.Unlock()
	return nil
}

func (r *AsyncStripePrefetchRing) drainReadyLocked() []PageLease {
	var toRelease []PageLease
	for seq := r.head; seq < r.tail; seq++ {
		slot := r.slotAt(seq)
		if slot.state == prefetchSlotReady && slot.lease.cache != nil {
			toRelease = append(toRelease, slot.lease)
		}
		*slot = prefetchSlot{}
	}
	return toRelease
}

func releasePrefetchLeases(leases []PageLease) {
	for i := range leases {
		leases[i].Release()
	}
}

func (r *AsyncStripePrefetchRing) worker() {
	defer r.wg.Done()
	for {
		r.mu.Lock()
		for r.fetchSeq == r.tail && !r.closed && !r.canceled {
			r.workerCond.Wait()
		}
		if r.closed || r.canceled {
			r.mu.Unlock()
			return
		}
		seq := r.fetchSeq
		r.fetchSeq++
		slot := r.slotAt(seq)
		ref := slot.ref
		gen := slot.gen
		slot.state = prefetchSlotInFlight
		r.mu.Unlock()

		lease, err := r.fetch(r.ctx, ref)
		if err != nil && lease.cache != nil {
			lease.Release()
			lease = PageLease{}
		}

		r.mu.Lock()
		if r.closed || r.canceled || slot.gen != gen {
			r.mu.Unlock()
			lease.Release()
			return
		}
		slot.lease = lease
		slot.err = err
		slot.state = prefetchSlotReady
		if seq == r.head {
			r.readyCond.Broadcast()
		}
		r.mu.Unlock()
	}
}
