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
	walRingMask      = walRingSize - 1
	walRingKeyCap    = 64
	walRingDocCap    = 512
	walRingTypedCap  = 16
	walRingMaxBatch  = 64
	walRingHoldFsync = 60 * time.Microsecond
	walRingWaitFsync = 40 * time.Microsecond
	walRingHoldFull  = 500 * time.Microsecond
	walRingWaitFull  = 450 * time.Microsecond
)

// walRingSlot holds one caller-encoded typed insert payload. Slot ownership
// moves strictly by monotonic atomic ticket:
//   - Writer claims ticket, encodes key/doc/typedCols on its own core outside
//     Table.writer, and stores ready = ticket + 1.
//   - Wave leader consumes the contiguous ready window starting at tail, runs
//     one sorted applyPrimaryBatch (one PrepareBatch + one DataSync + one
//     exact-index batch update), signals waiters, and advances tail.
//
// Zero unsafe operations and zero steady-state allocations for keys <= 64 B,
// docs <= 512 B, and <= 16 typed columns.
type walRingSlot struct {
	ready     atomic.Uint64
	inUse     atomic.Bool
	keyBuf    [walRingKeyCap]byte
	docBuf    [walRingDocCap]byte
	key       []byte
	doc       []byte
	typedBuf  [walRingTypedCap]ExactTypedColumn
	typedCols []ExactTypedColumn
	before    uint64
	published bool
	err       error
	done      chan struct{}
	promoted  bool
}

type walRing struct {
	slots         [walRingSize]walRingSlot
	head          atomic.Uint64
	tail          uint64
	leaderState   atomic.Int64 // 0=idle, -1=running, >0=hold deadline ns
	queueLen      atomic.Int32
	lastBatchSize atomic.Int32
	mu            sync.Mutex
	running       bool
	group         [walRingMaxBatch]*walRingSlot
	groupLen      int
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
	fresh := new(walRing)
	for i := range fresh.slots {
		fresh.slots[i].done = make(chan struct{}, 1)
	}
	actual, loaded := walRings.LoadOrStore(c, fresh)
	if !loaded {
		walRingCount.Add(1)
	}
	return actual.(*walRing)
}

func walRingTimings() (hold, wait time.Duration) {
	return groupCommitBurstHoldForSync(), groupCommitBurstWaitForSync()
}

// SubmitTypedInsert encodes key, canonical JSON doc, and optional pre-derived
// typed columns in parallel on the calling core into a pre-allocated ring slot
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

	// Claim a monotonic ticket under ring.mu (~10ns), wait only if this slot
	// is still being read by a returning writer, then encode outside locks in
	// parallel on the calling core.
	ring.mu.Lock()
	for ring.head.Load()-ring.tail >= walRingSize {
		ring.mu.Unlock()
		runtime.Gosched()
		ring.mu.Lock()
	}
	ticket := ring.head.Add(1) - 1
	slot := &ring.slots[ticket&walRingMask]
	ring.mu.Unlock()

	for slot.inUse.Load() {
		runtime.Gosched()
	}
	slot.inUse.Store(true)
	slot.key = slot.keyBuf[:copy(slot.keyBuf[:], key)]
	slot.doc = slot.docBuf[:copy(slot.docBuf[:], doc)]
	nTyped := copy(slot.typedBuf[:], typedCols)
	slot.typedCols = slot.typedBuf[:nTyped]
	slot.before = before
	slot.published = false
	slot.err = nil
	slot.promoted = false

	ring.mu.Lock()
	slot.ready.Store(ticket + 1)
	ring.queueLen.Add(1)
	if !ring.running {
		ring.running = true
		ring.leaderState.Store(-1)
		ring.mu.Unlock()
		c.runWALRingLeader(ring, ticket)
		published, err = slot.published, slot.err
		slot.key = nil
		slot.doc = nil
		slot.typedCols = nil
		slot.err = nil
		slot.inUse.Store(false)
		return published, err
	}
	ring.mu.Unlock()

	<-slot.done
	if slot.promoted {
		slot.promoted = false
		c.runWALRingLeader(ring, ticket)
	}
	published, err = slot.published, slot.err
	slot.key = nil
	slot.doc = nil
	slot.typedCols = nil
	slot.err = nil
	slot.inUse.Store(false)
	return published, err
}

func (c *Table) runWALRingLeader(ring *walRing, startTicket uint64) {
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

	// Drain the contiguous ready window starting at startTicket.
	ring.mu.Lock()
	head := ring.head.Load()
	n := 0
	t := startTicket
	for n < walRingMaxBatch && t < head {
		s := &ring.slots[t&walRingMask]
		if s.ready.Load() != t+1 {
			break
		}
		ring.group[n] = s
		ring.sortOrder[n] = n
		n++
		t++
	}
	ring.groupLen = n
	ring.queueLen.Add(-int32(n))
	ring.tail = t
	ring.mu.Unlock()

	if n == 1 {
		s := ring.group[0]
		_, putErr := c.PutWithTypedColumns(s.key, s.doc, s.typedCols)
		s.published = putErr == nil || c.Generation() != s.before
		s.err = putErr
	} else if n >= 2 {
		c.flushWALRingBatch(ring.group[:n], ring.sortOrder[:n])
	}

	var nextSlot *walRingSlot
	ring.mu.Lock()
	for i := 1; i < n; i++ {
		s := ring.group[i]
		ring.group[i] = nil
		s.ready.Store(0)
		s.done <- struct{}{}
	}
	if n > 0 {
		ring.group[0].ready.Store(0)
		ring.group[0] = nil
	}
	ring.groupLen = 0
	if ring.tail < ring.head.Load() {
		if n >= 2 {
			ring.lastBatchSize.Store(int32(n))
		} else {
			ring.lastBatchSize.Store(0)
		}
		nextSlot = &ring.slots[ring.tail&walRingMask]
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
