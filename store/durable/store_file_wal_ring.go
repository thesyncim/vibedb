package durable

import (
	"bytes"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	walRingSize      = 64
	walRingKeyCap    = 64
	walRingDocCap    = 512
	walRingTypedCap  = 16
	walRingMaxBatch  = 64
	walRingHoldFsync = 60 * time.Microsecond
	walRingWaitFsync = 40 * time.Microsecond
	walRingHoldFull  = 500 * time.Microsecond
	walRingWaitFull  = 450 * time.Microsecond
)

// walRingSlot holds one caller-encoded typed insert payload. Encoding runs
// completely lock-free on the calling core before the slot is enqueued on
// walRing.queue under ring.mu; the wave leader drains strictly in FIFO enqueue
// order, eliminating out-of-order ticket skips and lost wakeups.
//
// Zero unsafe operations and zero steady-state allocations for keys <= 64 B,
// docs <= 512 B, and <= 16 typed columns.
type walRingBatchWaiter struct {
	rem   atomic.Int32
	done  chan struct{}
	slots []*walRingSlot
}

var walRingBatchWaiterPool = sync.Pool{
	New: func() any {
		return &walRingBatchWaiter{
			done:  make(chan struct{}, 1),
			slots: make([]*walRingSlot, 0, 16),
		}
	},
}

// TypedInsertEntry describes one caller-encoded typed insert executed inside
// Table.SubmitTypedInsertBatch.
type TypedInsertEntry struct {
	Key       []byte
	Doc       []byte
	TypedCols []ExactTypedColumn
	Before    uint64
}

type walRingSlot struct {
	keyBuf      [walRingKeyCap]byte
	docBuf      [walRingDocCap]byte
	key         []byte
	doc         []byte
	typedBuf    [walRingTypedCap]ExactTypedColumn
	typedCols   []ExactTypedColumn
	before      uint64
	published   bool
	err         error
	done        chan struct{}
	batchWaiter *walRingBatchWaiter
	promoted    bool
	poolIdx     int8 // >=0 belongs to walRing.slots[poolIdx], -1 came from walRingSlotPool
}

var walRingSlotPool = sync.Pool{
	New: func() any {
		return &walRingSlot{
			done:    make(chan struct{}, 1),
			poolIdx: -1,
		}
	},
}

type walRing struct {
	slots         [walRingSize]walRingSlot
	free          [walRingSize]uint8
	freeLen       int
	leaderState   atomic.Int64 // 0=idle, -1=running, >0=hold deadline ns
	queueLen      atomic.Int32
	lastBatchSize atomic.Int32
	mu            sync.Mutex
	running       bool
	queue         []*walRingSlot
	group         [walRingMaxBatch]*walRingSlot
	sortOrder     [walRingMaxBatch]int
}

var (
	walRings     sync.Map // map[*Table]*walRing
	walRingCount atomic.Int32
)

func getWALRing(c *Table) *walRing {
	if v, ok := walRings.Load(c); ok {
		return v.(*walRing)
	}
	fresh := &walRing{
		freeLen: walRingSize,
		queue:   make([]*walRingSlot, 0, walRingSize),
	}
	for i := range fresh.slots {
		fresh.slots[i].done = make(chan struct{}, 1)
		fresh.slots[i].poolIdx = int8(i)
		fresh.free[i] = uint8(walRingSize - 1 - i)
	}
	actual, loaded := walRings.LoadOrStore(c, fresh)
	if !loaded {
		walRingCount.Add(1)
	}
	return actual.(*walRing)
}

func (r *walRing) acquireSlot() *walRingSlot {
	r.mu.Lock()
	if r.freeLen > 0 {
		r.freeLen--
		idx := r.free[r.freeLen]
		r.mu.Unlock()
		return &r.slots[idx]
	}
	r.mu.Unlock()
	return walRingSlotPool.Get().(*walRingSlot)
}

func (r *walRing) releaseSlot(s *walRingSlot) {
	s.key = nil
	s.doc = nil
	s.typedCols = nil
	s.err = nil
	s.published = false
	s.batchWaiter = nil
	s.promoted = false
	if s.poolIdx >= 0 {
		r.mu.Lock()
		r.free[r.freeLen] = uint8(s.poolIdx)
		r.freeLen++
		r.mu.Unlock()
		return
	}
	walRingSlotPool.Put(s)
}

func walRingTimings() (hold, wait time.Duration) {
	return groupCommitBurstHoldForSync(), groupCommitBurstWaitForSync()
}

// SubmitTypedInsert encodes key, canonical JSON doc, and optional pre-derived
// typed columns in parallel on the calling core into a pre-allocated slot
// outside Table.writer. Uncontended single-writer calls execute
// PutWithTypedColumns directly; concurrent writers coalesce into one sorted
// RecoveryJournal PrepareBatch, one DataSync, and one exact-index batch update.
func (c *Table) SubmitTypedInsert(
	key, doc []byte,
	typedCols []ExactTypedColumn,
	before uint64,
) (published bool, err error) {
	if c == nil {
		return false, ErrClosed
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return false, err
	}
	// Oversized payloads bypass the inline ring buffers cleanly.
	if len(key) > walRingKeyCap || len(doc) > walRingDocCap || len(typedCols) > walRingTypedCap || c.isColumnar() {
		_, putErr := c.PutWithTypedColumns(key, doc, typedCols)
		return putErr == nil || c.Generation() != before, putErr
	}
	ring := getWALRing(c)
	// Fast uncontended single-writer check: avoid waiting when idle.
	if st := ring.leaderState.Load(); st == 0 && ring.queueLen.Load() == 0 {
		if c.writer.TryLock() {
			c.writer.Unlock()
			_, putErr := c.PutWithTypedColumns(key, doc, typedCols)
			return putErr == nil || c.Generation() != before, putErr
		}
	} else if st > 0 && time.Now().UnixNano() >= st {
		ring.leaderState.CompareAndSwap(st, 0)
		ring.lastBatchSize.Store(0)
	}

	// Acquire a free slot (~10ns), then encode key/doc/typedCols completely
	// lock-free in parallel on the calling core.
	slot := ring.acquireSlot()
	slot.key = slot.keyBuf[:copy(slot.keyBuf[:], key)]
	slot.doc = slot.docBuf[:copy(slot.docBuf[:], doc)]
	nTyped := copy(slot.typedBuf[:], typedCols)
	slot.typedCols = slot.typedBuf[:nTyped]
	slot.before = before
	slot.published = false
	slot.err = nil
	slot.batchWaiter = nil
	slot.promoted = false

	ring.mu.Lock()
	if !ring.running {
		ring.running = true
		ring.leaderState.Store(-1)
		ring.mu.Unlock()
		c.runWALRingLeader(ring, slot)
	} else {
		ring.queue = append(ring.queue, slot)
		ring.queueLen.Store(int32(len(ring.queue)))
		ring.mu.Unlock()
		<-slot.done
		if slot.promoted {
			slot.promoted = false
			c.runWALRingLeader(ring, slot)
		}
	}
	published, err = slot.published, slot.err
	ring.releaseSlot(slot)
	return published, err
}

// SubmitTypedInsertBatch commits K pre-encoded typed inserts in one walRing
// wave (one sorted RecoveryJournal PrepareBatch and one DataSync), coalescing
// seamlessly with concurrent writers up to walRingMaxBatch. Each entry's
// publication outcome and error are written independently to outPublished and
// outErr.
func (c *Table) SubmitTypedInsertBatch(entries []TypedInsertEntry, outPublished []bool, outErr []error) {
	n := len(entries)
	if n == 0 {
		return
	}
	if n == 1 {
		outPublished[0], outErr[0] = c.SubmitTypedInsert(entries[0].Key, entries[0].Doc, entries[0].TypedCols, entries[0].Before)
		return
	}
	if n > walRingMaxBatch {
		for start := 0; start < n; start += walRingMaxBatch {
			end := min(start+walRingMaxBatch, n)
			c.SubmitTypedInsertBatch(entries[start:end], outPublished[start:end], outErr[start:end])
		}
		return
	}
	if c == nil {
		for i := range n {
			outPublished[i] = false
			outErr[i] = ErrClosed
		}
		return
	}
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		for i := range n {
			outPublished[i] = false
			outErr[i] = err
		}
		return
	}
	if c.isColumnar() {
		for i := range n {
			outPublished[i], outErr[i] = c.SubmitTypedInsert(entries[i].Key, entries[i].Doc, entries[i].TypedCols, entries[i].Before)
		}
		return
	}
	for i := range n {
		if len(entries[i].Key) > walRingKeyCap || len(entries[i].Doc) > walRingDocCap || len(entries[i].TypedCols) > walRingTypedCap {
			for j := range n {
				outPublished[j], outErr[j] = c.SubmitTypedInsert(entries[j].Key, entries[j].Doc, entries[j].TypedCols, entries[j].Before)
			}
			return
		}
	}

	ring := getWALRing(c)
	// Fast uncontended 1-client path: avoid sync.Pool and channel round-trip.
	if st := ring.leaderState.Load(); st == 0 && ring.queueLen.Load() == 0 {
		if c.writer.TryLock() {
			fallback := c.applyTypedInsertBatchDirectLocked(entries, outPublished, outErr)
			c.writer.Unlock()
			if fallback {
				// Pre-publish failure without poison: isolate per-row outside writer.Lock.
				for i := range n {
					if outErr[i] != nil || outPublished[i] {
						continue
					}
					e := &entries[i]
					_, rErr := c.PutWithTypedColumns(e.Key, e.Doc, e.TypedCols)
					outPublished[i] = rErr == nil || c.Generation() != e.Before
					outErr[i] = rErr
				}
			}
			return
		}
	} else if st > 0 && time.Now().UnixNano() >= st {
		ring.leaderState.CompareAndSwap(st, 0)
		ring.lastBatchSize.Store(0)
	}

	bw := walRingBatchWaiterPool.Get().(*walRingBatchWaiter)
	slots := bw.slots[:0]
	if cap(slots) < n {
		slots = make([]*walRingSlot, 0, n)
	}
	for i := range n {
		e := &entries[i]
		slot := ring.acquireSlot()
		slot.key = slot.keyBuf[:copy(slot.keyBuf[:], e.Key)]
		slot.doc = slot.docBuf[:copy(slot.docBuf[:], e.Doc)]
		nTyped := copy(slot.typedBuf[:], e.TypedCols)
		slot.typedCols = slot.typedBuf[:nTyped]
		slot.before = e.Before
		slot.published = false
		slot.err = nil
		slot.batchWaiter = bw
		slot.promoted = false
		slots = append(slots, slot)
	}
	bw.slots = slots
	bw.rem.Store(int32(n))

	ring.mu.Lock()
	if !ring.running {
		ring.running = true
		ring.leaderState.Store(-1)
		ring.queue = append(ring.queue, slots[1:]...)
		ring.queueLen.Store(int32(len(ring.queue)))
		ring.mu.Unlock()
		c.runWALRingLeader(ring, slots[0])
	} else {
		ring.queue = append(ring.queue, slots...)
		ring.queueLen.Store(int32(len(ring.queue)))
		ring.mu.Unlock()
	}
	<-bw.done

	for i := range n {
		s := slots[i]
		outPublished[i] = s.published
		outErr[i] = s.err
		ring.releaseSlot(s)
	}
	clear(slots)
	if cap(slots) <= walRingMaxBatch {
		bw.slots = slots[:0]
	} else {
		bw.slots = nil
	}
	walRingBatchWaiterPool.Put(bw)
}

func (c *Table) applyTypedInsertBatchDirectLocked(entries []TypedInsertEntry, outPublished []bool, outErr []error) (needsFallback bool) {
	n := len(entries)
	if c.closed {
		for i := range n {
			outPublished[i] = false
			outErr[i] = ErrClosed
		}
		return false
	}
	if failure := c.PersistenceError(); failure != nil {
		for i := range n {
			outPublished[i] = false
			outErr[i] = failure
		}
		return false
	}
	var order [walRingMaxBatch]int
	for i := range n {
		order[i] = i
		outPublished[i] = false
		outErr[i] = nil
	}
	slices.SortFunc(order[:n], func(a, b int) int {
		return bytes.Compare(entries[a].Key, entries[b].Key)
	})
	batch := c.filePrivateWriteBatch()
	staged := 0
	for _, idx := range order[:n] {
		e := &entries[idx]
		if err := batch.Put(e.Key, e.Doc); err != nil {
			outErr[idx] = err
			continue
		}
		staged++
	}
	var batchErr error
	var published bool
	if staged > 0 {
		published, _, batchErr = c.applyPrimaryBatch(batch)
	}
	c.releasePrivateFileWriteBatch(batch)
	if batchErr == nil {
		for _, idx := range order[:n] {
			if outErr[idx] == nil {
				outPublished[idx] = true
			}
		}
		return false
	}
	if published || c.PersistenceError() != nil {
		for _, idx := range order[:n] {
			if outErr[idx] == nil {
				outPublished[idx] = published || c.Generation() != entries[idx].Before
				outErr[idx] = batchErr
			}
		}
		return false
	}
	return true
}

func (c *Table) runWALRingLeader(ring *walRing, self *walRingSlot) {
	for {
		if prev := int(ring.lastBatchSize.Load()); prev >= 2 {
			target := prev - 1
			_, wait := walRingTimings()
			deadline := time.Now().Add(wait)
			for spin := 0; ; spin++ {
				if int(ring.queueLen.Load()) >= target {
					break
				}
				remaining := time.Until(deadline)
				if remaining <= 0 {
					break
				}
				if spin < 32 || remaining <= 20*time.Microsecond {
					runtime.Gosched()
				} else {
					time.Sleep(20 * time.Microsecond)
				}
			}
		}

		ring.mu.Lock()
		ring.group[0] = self
		ring.sortOrder[0] = 0
		take := min(len(ring.queue), walRingMaxBatch-1)
		for i := range take {
			ring.group[1+i] = ring.queue[i]
			ring.sortOrder[1+i] = 1 + i
		}
		n := 1 + take
		rem := len(ring.queue) - take
		if rem > 0 {
			copy(ring.queue, ring.queue[take:])
		}
		clear(ring.queue[rem:])
		ring.queue = ring.queue[:rem]
		ring.queueLen.Store(int32(rem))
		ring.mu.Unlock()

		if n == 1 {
			_, putErr := c.PutWithTypedColumns(self.key, self.doc, self.typedCols)
			self.published = putErr == nil || c.Generation() != self.before
			self.err = putErr
		} else {
			c.flushWALRingBatch(ring.group[:n], ring.sortOrder[:n])
		}

		var nextSlot *walRingSlot
		ring.mu.Lock()
		for i := range n {
			s := ring.group[i]
			ring.group[i] = nil
			if bw := s.batchWaiter; bw != nil {
				if bw.rem.Add(-1) == 0 {
					bw.done <- struct{}{}
				}
			} else if i >= 1 {
				s.done <- struct{}{}
			}
		}
		if len(ring.queue) > 0 {
			if n >= 2 {
				ring.lastBatchSize.Store(int32(n))
			} else {
				ring.lastBatchSize.Store(0)
			}
			nextSlot = ring.queue[0]
			rem = len(ring.queue) - 1
			if rem > 0 {
				copy(ring.queue, ring.queue[1:])
			}
			ring.queue[rem] = nil
			ring.queue = ring.queue[:rem]
			ring.queueLen.Store(int32(rem))
			if nextSlot.batchWaiter != nil {
				// Batch waiters block on bw.done rather than individual s.done.
				ring.mu.Unlock()
				self = nextSlot
				continue
			}
			nextSlot.promoted = true
			ring.mu.Unlock()
			nextSlot.done <- struct{}{}
			return
		}
		ring.running = false
		if n >= 2 {
			hold, _ := walRingTimings()
			ring.lastBatchSize.Store(int32(n))
			ring.leaderState.Store(time.Now().Add(hold).UnixNano())
		} else {
			ring.lastBatchSize.Store(0)
			ring.leaderState.Store(0)
		}
		ring.mu.Unlock()
		return
	}
}

func (c *Table) flushWALRingBatch(group []*walRingSlot, order []int) {
	// Sort indices by key ascending for optimal VJW front-coding and leaf locality.
	slices.SortFunc(order, func(a, b int) int {
		return bytes.Compare(group[a].key, group[b].key)
	})

	c.writer.Lock()
	if c.closed {
		c.writer.Unlock()
		for _, s := range group {
			s.published = false
			s.err = ErrClosed
		}
		return
	}
	if failure := c.PersistenceError(); failure != nil {
		c.writer.Unlock()
		for _, s := range group {
			s.published = false
			s.err = failure
		}
		return
	}

	batch := c.filePrivateWriteBatch()
	staged := 0
	for _, idx := range order {
		s := group[idx]
		if err := batch.Put(s.key, s.doc); err != nil {
			s.err = err
			s.published = false
			continue
		}
		staged++
	}
	var batchErr error
	var published bool
	if staged > 0 {
		published, _, batchErr = c.applyPrimaryBatch(batch)
	}
	c.releasePrivateFileWriteBatch(batch)
	c.writer.Unlock()

	if batchErr == nil {
		for _, idx := range order {
			s := group[idx]
			if s.err == nil {
				s.published = true
			}
		}
		return
	}
	// Poisoned durability error applies to all staged rows cleanly.
	if published || c.PersistenceError() != nil {
		for _, idx := range order {
			s := group[idx]
			if s.err == nil {
				s.published = published || c.Generation() != s.before
				s.err = batchErr
			}
		}
		return
	}
	// Pre-publish failure without poison: isolate per-row so valid siblings commit.
	for _, idx := range order {
		s := group[idx]
		if s.err != nil {
			continue
		}
		_, rErr := c.PutWithTypedColumns(s.key, s.doc, s.typedCols)
		s.published = rErr == nil || c.Generation() != s.before
		s.err = rErr
	}
}
