package storeio

import (
	"fmt"
	"io"
	"runtime"

	"github.com/thesyncim/vibedb/internal/coremesh"
)

func (c *PageCache) load(ref PageRef, pin, prefetch bool) (PageLease, error) {
	key, err := c.validateRef(ref)
	if err != nil {
		return PageLease{}, err
	}
	hash := cacheKeyHash(key)
	if pin {
		var lease PageLease
		if c.tryPinReady(hash, key, &lease) {
			return lease, nil
		}
	}

	c.mu.Lock()
	logicalSpan := int(ref.Length) / c.options.PageSize
	reservedSpan := pageCacheReservedSpan(logicalSpan)
	triedGrow := false
	for {
		if c.closing.Load() || c.closed {
			c.mu.Unlock()
			return PageLease{}, ErrPageCacheClosed
		}
		if index, ok := c.lookupLocked(hash, key); ok {
			frame := c.frameAt(index)
			frame.lock.Lock()
			switch frame.state.Load() {
			case pageCacheLoading:
				frame.lock.Unlock()
				if !pin {
					c.mu.Unlock()
					return PageLease{}, nil
				}
				c.coalesced++
				c.cond.Wait()
				continue
			case pageCacheReady:
				if !pin {
					frame.lock.Unlock()
					c.mu.Unlock()
					return PageLease{}, nil
				}
				if frame.pins.Load() == ^uint32(0) {
					frame.lock.Unlock()
					c.mu.Unlock()
					return PageLease{}, ErrPageCachePinned
				}
				frame.pins.Add(1)
				frame.referenced.Store(true)
				frame.recordS3Hit()
				c.recordFrameHit(frame)
				if frame.flags.Load()&pageCacheFramePrefetched != 0 {
					frame.flags.And(^uint32(pageCacheFramePrefetched))
					c.prefetchHits.Add(1)
				}
				page := c.extentBytes(index, key.length)
				payloadLength := frame.payloadLength
				lease := PageLease{cache: c, frame: index, key: key, payloadLength: payloadLength,
					page: page, epoch: frame.epoch.Load()}
				frame.lock.Unlock()
				c.mu.Unlock()
				return lease, nil
			default:
				frame.lock.Unlock()
			}
		}

		if !prefetch && !triedGrow && c.tryGrowActiveBudgetLocked(reservedSpan, false) {
			triedGrow = true
			continue
		}
		index, ok := c.reserveLocked(reservedSpan)
		if !ok {
			if prefetch {
				c.prefetchDropped++
				c.mu.Unlock()
				return PageLease{}, nil
			}
			if c.activeLoads != 0 {
				c.cond.Wait()
				continue
			}
			c.mu.Unlock()
			return PageLease{}, ErrPageCachePinned
		}
		c.cacheMisses++
		frame := c.frameAt(index)
		frame.lock.Lock()
		c.beginExtentLocked(index, reservedSpan, key, hash)
		frame.referenced.Store(pin)
		if prefetch {
			frame.flags.Or(pageCacheFramePrefetched)
		}
		c.activeLoads++
		data := c.extentBytes(index, ref.Length)
		frame.lock.Unlock()
		c.mu.Unlock()

		page := data[:int(ref.Length):int(ref.Length)]
		n, readErr := c.file.ReadAt(page, int64(ref.Offset))
		if readErr == nil && n != len(page) {
			readErr = io.ErrUnexpectedEOF
		}
		if readErr == nil {
			var header PageHeader
			header, readErr = c.validateLoadedPage(page, ref)
			c.mu.Lock()
			c.pageReads++
			c.readBytes += uint64(n)
			c.activeLoads--
			frame = c.frameAt(index)
			frame.lock.Lock()
			if readErr == nil {
				frame.payloadLength = header.PayloadLength
				frame.state.Store(pageCacheReady)
				if pin {
					// Add, not Store: a transient fast pin can be
					// validating concurrently (it aborts on the loading
					// state, but its announcement is balanced only if
					// every increment here merges with it).
					frame.pins.Add(1)
				}
				c.cond.Broadcast()
				if !pin {
					frame.lock.Unlock()
					c.mu.Unlock()
					return PageLease{}, nil
				}
				lease := PageLease{cache: c, frame: index, key: key, payloadLength: header.PayloadLength,
					page: data, epoch: frame.epoch.Load()}
				frame.lock.Unlock()
				c.mu.Unlock()
				return lease, nil
			}
			c.readErrors++
			// Loading frames are invisible to the slow path and writers, so
			// only transient lock-free validations can race here; each retry
			// re-bumps the epoch and their aborts balance within nanoseconds.
			for !c.resetExtentLocked(index) {
			}
			frame.lock.Unlock()
			c.cond.Broadcast()
			c.mu.Unlock()
			return PageLease{}, readErr
		}

		c.mu.Lock()
		c.pageReads++
		c.readBytes += uint64(n)
		c.activeLoads--
		frame = c.frameAt(index)
		c.readErrors++
		frame.lock.Lock()
		for !c.resetExtentLocked(index) {
		}
		frame.lock.Unlock()
		c.cond.Broadcast()
		c.mu.Unlock()
		return PageLease{}, readErr
	}
}

func (c *PageCache) validateLoadedPage(page []byte, ref PageRef) (PageHeader, error) {
	header, payload, err := OpenPage(page)
	if err == nil && !header.matches(c.options.StoreID, ref) {
		err = fmt.Errorf("%w: physical page identity does not match reference", ErrPageCacheReference)
	}
	if err == nil {
		if c.options.ValidateLoaded != nil {
			err = c.options.ValidateLoaded(header, payload, ref)
		} else if c.options.Validate != nil {
			err = c.options.Validate(page, ref)
		}
	}
	return header, err
}

// Prefetch enqueues physically ordered refs without blocking on I/O. The input
// must be monotonically ordered by non-overlapping physical offset so query
// planning, rather than the cache, owns sorting scratch. Invalid order queues
// nothing. Queue exhaustion drops the remaining refs and is observable in
// Stats.
func (c *PageCache) Prefetch(refs []PageRef) (int, error) {
	var previousEnd uint64
	for i, ref := range refs {
		if _, err := c.validateRef(ref); err != nil {
			return 0, err
		}
		if i != 0 && ref.Offset < previousEnd {
			return 0, fmt.Errorf("%w: prefetch references are not physically ordered", ErrPageCacheReference)
		}
		previousEnd = ref.Offset + uint64(ref.Length)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0, ErrPageCacheClosed
	}
	if len(refs) != 0 && c.prefetch == nil {
		// The close barrier shares mu. Every Add completes before Close
		// can close the queue and wait, even if the first request races it.
		c.initPrefetch()
		c.workers.Add(c.options.ReadConcurrency)
		for range c.options.ReadConcurrency {
			go c.runPrefetch()
		}
	}
	queued := 0
	for _, ref := range refs {
		if c.prefetch.Len() >= c.options.PrefetchQueue || !c.prefetch.TryPush(ref) {
			c.prefetchDropped += uint64(len(refs) - queued)
			if queued > 0 {
				c.signalPrefetchWake()
			}
			return queued, nil
		}
		queued++
		c.prefetchQueued++
	}
	if queued > 0 {
		c.signalPrefetchWake()
	}
	return queued, nil
}

func (c *PageCache) initPrefetch() {
	c.prefetch = coremesh.NewMPSC[PageRef](c.options.PrefetchQueue)
	c.prefetchWake = make(chan struct{}, 1)
	c.prefetchStop = make(chan struct{})
}

func (c *PageCache) signalPrefetchWake() {
	if c.prefetchWake == nil {
		return
	}
	select {
	case c.prefetchWake <- struct{}{}:
	default:
	}
}

func (c *PageCache) tryPopPrefetch(multiConsumer bool) (PageRef, bool) {
	if c.prefetch == nil {
		return PageRef{}, false
	}
	if multiConsumer {
		c.prefetchPopMu.Lock()
		ref, ok := c.prefetch.TryPop()
		c.prefetchPopMu.Unlock()
		return ref, ok
	}
	return c.prefetch.TryPop()
}

func (c *PageCache) popPrefetch(multiConsumer bool) (PageRef, bool) {
	for {
		if ref, ok := c.tryPopPrefetch(multiConsumer); ok {
			if multiConsumer && !c.prefetch.Empty() {
				c.signalPrefetchWake()
			}
			return ref, true
		}
		if c.prefetchClosed.Load() {
			return c.tryPopPrefetch(multiConsumer)
		}
		select {
		case <-c.prefetchWake:
		case <-c.prefetchStop:
		}
	}
}

func (c *PageCache) runPrefetch() {
	defer c.workers.Done()
	c.runPortablePrefetch(c.options.ReadConcurrency > 1)
}

func (c *PageCache) runPortablePrefetch(multiConsumer bool) {
	for {
		ref, ok := c.popPrefetch(multiConsumer)
		if !ok {
			return
		}
		_, _ = c.load(ref, false, true)
	}
}

// runRingPrefetch owns one ring and one OS thread for its complete lifetime.
// It drains the bounded reference channel into ReadQueueDepth-sized batches
// and submits non-fixed reads directly into reserved page-cache mmap spans.
// Demand readers that reach the same page coalesce on the ordinary loading
// state. A ring accounting or submission failure resets every affected frame
// before this worker continues on the portable correctness path.
func (c *PageCache) runRingPrefetch(initialized chan<- error) {
	defer c.workers.Done()
	runtime.LockOSThread()
	ring, err := Open(Config{
		Entries: uint32(c.options.ReadQueueDepth), SingleIssuer: true,
	})
	if err == nil {
		if registerErr := ring.RegisterFiles([]int{int(c.file.Fd())}); registerErr != nil {
			err = classifyRingSetupError("register read file", registerErr)
		}
	}
	if err == nil && !ring.Features().AsyncRead {
		err = ErrUnsupported
	}
	if err == nil {
		err = ring.useReadArena(c.arena)
	}
	if err != nil {
		if ring != nil {
			_ = ring.Close()
		}
		runtime.UnlockOSThread()
		initialized <- err
		return
	}
	c.initPrefetch()
	c.readBackend.Store(uint32(BackendIOUring))
	initialized <- nil

	loads := make([]pageCacheRingLoad, c.options.ReadQueueDepth)
	for {
		ref, ok := c.popPrefetch(false)
		if !ok {
			_ = ring.Close()
			runtime.UnlockOSThread()
			return
		}
		count, prepareErr := c.prepareRingPrefetch(ring, loads, 0, ref)
	drain:
		for prepareErr == nil && count < len(loads) {
			next, open := c.tryPopPrefetch(false)
			if !open {
				break drain
			}
			count, prepareErr = c.prepareRingPrefetch(ring, loads, count, next)
		}
		if count == 0 {
			continue
		}
		if prepareErr == nil {
			prepareErr = ring.SubmitAndWait(uint32(count))
		}
		if prepareErr == nil {
			c.recordAsyncReadBatch(count)
			prepareErr = c.completeRingPrefetch(ring, loads[:count])
		}
		if prepareErr != nil {
			// Close drains any SQEs that were prepared or submitted before the
			// failure, so the kernel no longer owns arena bytes when frames are
			// reset and demand reads retry them.
			_ = ring.Close()
			for i := range count {
				if !loads[i].done {
					c.completePrefetch(loads[i], 0, prepareErr)
				}
				loads[i] = pageCacheRingLoad{}
			}
			c.readBackend.Store(uint32(BackendPortable))
			runtime.UnlockOSThread()
			c.runPortablePrefetch(false)
			return
		}
		clear(loads[:count])
	}
}

func (c *PageCache) prepareRingPrefetch(
	ring *Ring,
	loads []pageCacheRingLoad,
	count int,
	ref PageRef,
) (int, error) {
	load, ok := c.beginPrefetch(ref)
	if !ok {
		return count, nil
	}
	loads[count] = load
	arenaOffset := load.frame * c.options.PageSize
	if err := ring.prepareReadArena(
		0, arenaOffset, int(ref.Length), int64(ref.Offset), uint64(count),
	); err != nil {
		return count + 1, err
	}
	return count + 1, nil
}

func (c *PageCache) beginPrefetch(ref PageRef) (pageCacheRingLoad, bool) {
	key, err := c.validateRef(ref)
	if err != nil {
		return pageCacheRingLoad{}, false
	}
	hash := cacheKeyHash(key)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return pageCacheRingLoad{}, false
	}
	if _, ok := c.lookupLocked(hash, key); ok {
		return pageCacheRingLoad{}, false
	}
	logicalSpan := int(ref.Length) / c.options.PageSize
	reservedSpan := pageCacheReservedSpan(logicalSpan)
	index, ok := c.reserveLocked(reservedSpan)
	if !ok {
		c.prefetchDropped++
		return pageCacheRingLoad{}, false
	}
	c.cacheMisses++
	frame := c.frameAt(index)
	frame.lock.Lock()
	c.beginExtentLocked(index, reservedSpan, key, hash)
	frame.flags.Or(pageCacheFramePrefetched)
	c.activeLoads++
	frame.lock.Unlock()
	return pageCacheRingLoad{ref: ref, key: key, frame: index}, true
}

func (c *PageCache) completeRingPrefetch(ring *Ring, loads []pageCacheRingLoad) error {
	completions, err := ring.PopBatch(uint32(len(loads)))
	if err != nil {
		return err
	}
	if len(completions) != len(loads) {
		return ErrOverflow
	}
	for _, completion := range completions {
		if completion.UserData >= uint64(len(loads)) {
			return ErrOverflow
		}
		index := int(completion.UserData)
		load := &loads[index]
		if load.done {
			return ErrOverflow
		}
		load.done = true
		readErr := completion.Err()
		n := 0
		if readErr == nil {
			n = int(completion.Result)
			if n != int(load.ref.Length) {
				readErr = io.ErrUnexpectedEOF
			}
		}
		c.completePrefetch(*load, n, readErr)
	}
	return nil
}

func (c *PageCache) completePrefetch(load pageCacheRingLoad, n int, readErr error) {
	var header PageHeader
	if readErr == nil {
		header, readErr = c.validateLoadedPage(c.extentBytes(load.frame, load.ref.Length), load.ref)
	}
	c.mu.Lock()
	c.pageReads++
	if n > 0 {
		c.readBytes += uint64(n)
	}
	c.activeLoads--
	frame := c.frameAt(int(load.frame))
	frame.lock.Lock()
	if frame.state.Load() != uint32(pageCacheLoading) || frame.loadKey() != load.key {
		c.readErrors++
		frame.lock.Unlock()
		c.cond.Broadcast()
		c.mu.Unlock()
		return
	}
	if readErr == nil {
		frame.payloadLength = header.PayloadLength
		frame.state.Store(pageCacheReady)
	} else {
		c.readErrors++
		for !c.resetExtentLocked(load.frame) {
		}
	}
	frame.lock.Unlock()
	c.cond.Broadcast()
	c.mu.Unlock()
}

func (c *PageCache) recordAsyncReadBatch(count int) {
	c.mu.Lock()
	c.asyncReadBatches++
	if uint32(count) > c.largestReadBatch {
		c.largestReadBatch = uint32(count)
	}
	c.mu.Unlock()
}

// ReadBackend reports the active speculative-read engine without locking or
// performing I/O.
func (c *PageCache) ReadBackend() Backend {
	if c == nil {
		return BackendPortable
	}
	return Backend(c.readBackend.Load())
}
