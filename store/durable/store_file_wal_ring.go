package durable

import (
	"bytes"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	walRingSize     = 64
	walRingKeyCap   = 64
	walRingDocCap   = 512
	walRingTypedCap = 16
	walRingMaxBatch = 256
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
	// nextWake links the waiters one leader is about to wake.
	nextWake *walRingBatchWaiter
}

var walRingBatchWaiterPool = memlife.NewPool[walRingBatchWaiter](func() *walRingBatchWaiter {
	return &walRingBatchWaiter{
		done:  make(chan struct{}, 1),
		slots: make([]*walRingSlot, 0, 16),
	}
}, func(w *walRingBatchWaiter) bool {
	w.slots = memlife.ResetSlice(w.slots, walRingMaxBatch)
	w.nextWake = nil
	return true
})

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
	nextWake    *walRingSlot // links the slots one leader is about to wake
	promoted    bool
	poolIdx     int8 // >=0 belongs to walRing.slots[poolIdx], -1 came from walRingSlotPool
}

var walRingSlotPool = memlife.NewPool[walRingSlot](func() *walRingSlot {
	return &walRingSlot{
		done:    make(chan struct{}, 1),
		poolIdx: -1,
	}
}, nil)

type walRing struct {
	slots [walRingSize]walRingSlot

	_ [combinerCacheLineBytes]byte

	freeMask atomic.Uint64 // bit i = 1 means slots[i] is free

	_ [combinerCacheLineBytes]byte

	leaderState   atomic.Int64 // 0=idle, -1=running, >0=hold deadline ns
	lastBatchSize atomic.Int32

	_ [combinerCacheLineBytes]byte

	queueLen atomic.Int32
	syncEWMA syncDurationEWMA

	_ [combinerCacheLineBytes]byte

	mu        sync.Mutex
	running   bool
	ringBuf   []*walRingSlot
	ringMask  uint32
	ringHead  uint32
	ringTail  uint32
	ringLen   int
	group     [walRingMaxBatch]*walRingSlot
	sortOrder [walRingMaxBatch]int
}

var (
	walRings     sync.Map // map[*Table]*walRing
	walRingCount atomic.Int32
)

func (c *Table) getOrCreateWALRing() *walRing {
	if v, ok := walRings.Load(c); ok {
		return v.(*walRing)
	}
	fresh := &walRing{
		ringBuf:  make([]*walRingSlot, walRingSize),
		ringMask: walRingSize - 1,
	}
	fresh.freeMask.Store(^uint64(0))
	for i := range fresh.slots {
		fresh.slots[i].done = make(chan struct{}, 1)
		fresh.slots[i].poolIdx = int8(i)
	}
	actual, loaded := walRings.LoadOrStore(c, fresh)
	if !loaded {
		walRingCount.Add(1)
	}
	return actual.(*walRing)
}

func (r *walRing) ensureQueueCap(add int) {
	need := r.ringLen + add
	if need <= len(r.ringBuf) {
		return
	}
	newCap := len(r.ringBuf)
	if newCap == 0 {
		newCap = walRingSize
	}
	for newCap < need {
		newCap <<= 1
	}
	next := make([]*walRingSlot, newCap)
	for i := range r.ringLen {
		next[i] = r.ringBuf[(r.ringHead+uint32(i))&r.ringMask]
	}
	clear(r.ringBuf)
	r.ringBuf = next
	r.ringMask = uint32(newCap - 1)
	r.ringHead = 0
	r.ringTail = uint32(r.ringLen)
}

func (r *walRing) pushSlot(s *walRingSlot) {
	r.ensureQueueCap(1)
	r.ringBuf[r.ringTail&r.ringMask] = s
	r.ringTail++
	r.ringLen++
}

func (r *walRing) pushSlots(slots []*walRingSlot) {
	r.ensureQueueCap(len(slots))
	for _, s := range slots {
		r.ringBuf[r.ringTail&r.ringMask] = s
		r.ringTail++
	}
	r.ringLen += len(slots)
}

func (r *walRing) popSlot() *walRingSlot {
	idx := r.ringHead & r.ringMask
	s := r.ringBuf[idx]
	r.ringBuf[idx] = nil
	r.ringHead++
	r.ringLen--
	return s
}

func (r *walRing) acquireSlot() *walRingSlot {
	for {
		m := r.freeMask.Load()
		if m == 0 {
			return walRingSlotPool.Get()
		}
		idx := bits.TrailingZeros64(m)
		if r.freeMask.CompareAndSwap(m, m&^(uint64(1)<<idx)) {
			return &r.slots[idx]
		}
	}
}

// reset disconnects caller state before either the ring or the shared
// pool can hand this fixed-size slot to another writer.
func (s *walRingSlot) reset() {
	if len(s.typedCols) > 0 {
		clear(s.typedBuf[:len(s.typedCols)])
	}
	s.key = nil
	s.doc = nil
	s.typedCols = nil
	s.err = nil
	s.published = false
	s.batchWaiter = nil
	s.promoted = false
	s.nextWake = nil
}

func (r *walRing) releaseSlot(s *walRingSlot) {
	poolIdx := s.poolIdx
	s.reset()
	if poolIdx >= 0 {
		r.freeMask.Or(uint64(1) << poolIdx)
		return
	}
	walRingSlotPool.Put(s)
}

func (r *walRing) acquireSlots(dst []*walRingSlot, n int) []*walRingSlot {
	got := 0
	for got < n {
		m := r.freeMask.Load()
		if m == 0 {
			break
		}
		claim := m
		take := 0
		rem := n - got
		var picked uint64
		for take < rem && claim != 0 {
			idx := bits.TrailingZeros64(claim)
			bit := uint64(1) << idx
			claim &^= bit
			picked |= bit
			take++
		}
		if r.freeMask.CompareAndSwap(m, m&^picked) {
			for picked != 0 {
				idx := bits.TrailingZeros64(picked)
				picked &^= uint64(1) << idx
				dst = append(dst, &r.slots[idx])
			}
			got += take
		}
	}
	for got < n {
		dst = append(dst, walRingSlotPool.Get())
		got++
	}
	return dst
}

func (r *walRing) releaseSlots(slots []*walRingSlot) {
	var mask uint64
	for _, s := range slots {
		poolIdx := s.poolIdx
		s.reset()
		if poolIdx >= 0 {
			mask |= uint64(1) << poolIdx
		} else {
			walRingSlotPool.Put(s)
		}
	}
	if mask != 0 {
		r.freeMask.Or(mask)
	}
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
	ring := c.getOrCreateWALRing()
	// Fast uncontended single-writer check: avoid waiting when idle or once the
	// post-wave burst hold has expired.
	if st := ring.leaderState.Load(); st == 0 {
		if ring.queueLen.Load() == 0 && c.writer.TryLock() {
			c.writer.Unlock()
			_, putErr := c.PutWithTypedColumns(key, doc, typedCols)
			return putErr == nil || c.Generation() != before, putErr
		}
	} else if st > 0 && time.Now().UnixNano() >= st {
		if ring.leaderState.CompareAndSwap(st, 0) {
			ring.lastBatchSize.Store(0)
			if ring.queueLen.Load() == 0 && c.writer.TryLock() {
				c.writer.Unlock()
				_, putErr := c.PutWithTypedColumns(key, doc, typedCols)
				return putErr == nil || c.Generation() != before, putErr
			}
		}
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
		ring.pushSlot(slot)
		ring.queueLen.Store(int32(ring.ringLen))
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

	ring := c.getOrCreateWALRing()
	// Fast uncontended 1-client path: avoid sync.Pool and channel round-trip
	// when idle or once the post-wave burst hold has expired.
	tryDirectBatch := func() bool {
		if ring.queueLen.Load() != 0 || !c.writer.TryLock() {
			return false
		}
		ticket, fallback := c.applyTypedInsertBatchDirectLocked(entries, outPublished, outErr)
		if ticket != 0 {
			c.durabilityWait.Add(1)
		}
		c.writer.Unlock()
		if ticket != 0 {
			syncErr := c.journalGroupAwait(ticket)
			c.durabilityWait.Done()
			if syncErr != nil {
				for i := range n {
					if outErr[i] == nil {
						outErr[i] = syncErr
					}
				}
				return true
			}
		}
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
		return true
	}
	if st := ring.leaderState.Load(); st == 0 {
		if tryDirectBatch() {
			return
		}
	} else if st > 0 && time.Now().UnixNano() >= st {
		if ring.leaderState.CompareAndSwap(st, 0) {
			ring.lastBatchSize.Store(0)
			if tryDirectBatch() {
				return
			}
		}
	}

	bw := walRingBatchWaiterPool.Get()
	slots := bw.slots[:0]
	if cap(slots) < n {
		slots = make([]*walRingSlot, 0, n)
	}
	slots = ring.acquireSlots(slots, n)
	for i := range n {
		e := &entries[i]
		slot := slots[i]
		slot.key = slot.keyBuf[:copy(slot.keyBuf[:], e.Key)]
		slot.doc = slot.docBuf[:copy(slot.docBuf[:], e.Doc)]
		nTyped := copy(slot.typedBuf[:], e.TypedCols)
		slot.typedCols = slot.typedBuf[:nTyped]
		slot.before = e.Before
		slot.published = false
		slot.err = nil
		slot.batchWaiter = bw
		slot.promoted = false
	}
	bw.slots = slots
	bw.rem.Store(int32(n))

	ring.mu.Lock()
	if !ring.running {
		ring.running = true
		ring.leaderState.Store(-1)
		ring.pushSlots(slots[1:])
		ring.queueLen.Store(int32(ring.ringLen))
		ring.mu.Unlock()
		c.runWALRingLeader(ring, slots[0])
	} else {
		ring.pushSlots(slots)
		ring.queueLen.Store(int32(ring.ringLen))
		ring.mu.Unlock()
	}
	<-bw.done

	for i := range n {
		s := slots[i]
		outPublished[i] = s.published
		outErr[i] = s.err
	}
	ring.releaseSlots(slots)
	bw.slots = slots
	walRingBatchWaiterPool.Put(bw)
}

func (c *Table) applyTypedInsertBatchDirectLocked(entries []TypedInsertEntry, outPublished []bool, outErr []error) (ticket uint64, needsFallback bool) {
	n := len(entries)
	if c.closed {
		for i := range n {
			outPublished[i] = false
			outErr[i] = ErrClosed
		}
		return 0, false
	}
	if failure := c.PersistenceError(); failure != nil {
		for i := range n {
			outPublished[i] = false
			outErr[i] = failure
		}
		return 0, false
	}
	var order [walRingMaxBatch]int
	sorted := true
	for i := range n {
		order[i] = i
		outPublished[i] = false
		outErr[i] = nil
		if sorted && i > 0 && bytes.Compare(entries[i-1].Key, entries[i].Key) > 0 {
			sorted = false
		}
	}
	if !sorted {
		slices.SortFunc(order[:n], func(a, b int) int {
			if cmp := bytes.Compare(entries[a].Key, entries[b].Key); cmp != 0 {
				return cmp
			}
			return a - b
		})
	}
	batch := c.filePrivateWriteBatch()
	staged := 0
	deferred := 0
	var prevKey []byte
	hasPrev := false
	for _, idx := range order[:n] {
		e := &entries[idx]
		if len(e.Key) == 0 || len(e.Key) > c.options.MaxKeyBytes {
			outErr[idx] = ErrKeyTooLarge
			continue
		}
		if len(e.Doc) > c.options.MaxDocumentBytes {
			outErr[idx] = ErrDocumentTooLarge
			continue
		}
		if hasPrev && bytes.Equal(e.Key, prevKey) {
			deferred++
			continue
		}
		if err := batch.appendRecovery(e.Key, e.Doc, false); err != nil {
			outErr[idx] = err
			continue
		}
		prevKey = e.Key
		hasPrev = true
		staged++
	}
	var batchErr error
	var published bool
	if staged > 0 {
		published, ticket, batchErr = c.applyPrimaryBatch(batch)
	}
	c.releasePrivateFileWriteBatch(batch)
	if batchErr == nil {
		prevKey = nil
		hasPrev = false
		for _, idx := range order[:n] {
			if outErr[idx] != nil {
				continue
			}
			if hasPrev && bytes.Equal(entries[idx].Key, prevKey) {
				continue
			}
			prevKey = entries[idx].Key
			hasPrev = true
			outPublished[idx] = true
		}
		return ticket, deferred > 0
	}
	if published || c.PersistenceError() != nil {
		for _, idx := range order[:n] {
			if outErr[idx] == nil {
				outPublished[idx] = published || c.Generation() != entries[idx].Before
				outErr[idx] = batchErr
			}
		}
		return ticket, false
	}
	return ticket, true
}

// walRingBeforeWakeHook lets a test hold a leader between giving up leadership
// and waking its batch.
var walRingBeforeWakeHook func()

func (c *Table) runWALRingLeader(ring *walRing, self *walRingSlot) {
	for {
		if prev := int(ring.lastBatchSize.Load()); prev >= 2 {
			target := min(prev-1, walRingMaxBatch-1)
			awaitCombinerWaveAdaptive(&ring.queueLen, target, nil, false, ring.syncEWMA.load())
		}

		ring.mu.Lock()
		ring.group[0] = self
		ring.sortOrder[0] = 0
		take := min(ring.ringLen, walRingMaxBatch-1)
		for i := range take {
			ring.group[1+i] = ring.popSlot()
			ring.sortOrder[1+i] = 1 + i
		}
		n := 1 + take
		ring.queueLen.Store(int32(ring.ringLen))
		ring.mu.Unlock()

		syncStart := time.Now()
		if n == 1 && !c.primaryPendingParentsNonEmpty.Load() {
			_, putErr := c.PutWithTypedColumns(self.key, self.doc, self.typedCols)
			self.published = putErr == nil || c.Generation() != self.before
			self.err = putErr
			if putErr == nil {
				ring.syncEWMA.record(time.Since(syncStart))
			}
		} else {
			if c.flushWALRingBatch(ring.group[:n], ring.sortOrder[:n]) {
				ring.syncEWMA.record(time.Since(syncStart))
			}
		}

		// Collect wake targets under ring.mu, then signal outside the lock
		// so goready never holds ring.mu. The lists are linked through their
		// members, not stored on ring: once running is false, another leader
		// can finish a whole batch before this one has signalled its own.
		var wakeWaiters *walRingBatchWaiter
		var wakeSlots *walRingSlot
		var nextSlot *walRingSlot
		var promotedSlot *walRingSlot
		ring.mu.Lock()
		for i := range n {
			s := ring.group[i]
			ring.group[i] = nil
			if bw := s.batchWaiter; bw != nil {
				if bw.rem.Add(-1) == 0 {
					bw.nextWake, wakeWaiters = wakeWaiters, bw
				}
			} else if i >= 1 {
				s.nextWake, wakeSlots = wakeSlots, s
			}
		}
		if ring.ringLen > 0 {
			if n >= 2 {
				ring.lastBatchSize.Store(int32(n))
			} else {
				ring.lastBatchSize.Store(0)
			}
			nextSlot = ring.popSlot()
			ring.queueLen.Store(int32(ring.ringLen))
			if nextSlot.batchWaiter == nil {
				nextSlot.promoted = true
				promotedSlot = nextSlot
			}
		} else {
			ring.running = false
			if n >= 2 {
				hold := adaptiveFastSyncHold(ring.syncEWMA.load(), false)
				ring.lastBatchSize.Store(int32(n))
				ring.leaderState.Store(time.Now().Add(hold).UnixNano())
			} else {
				ring.lastBatchSize.Store(0)
				ring.leaderState.Store(0)
			}
		}
		ring.mu.Unlock()
		if hook := walRingBeforeWakeHook; hook != nil {
			hook()
		}
		// A woken member can be reused at once, so unlink it before signalling.
		for bw := wakeWaiters; bw != nil; {
			next := bw.nextWake
			bw.nextWake = nil
			bw.done <- struct{}{}
			bw = next
		}
		for s := wakeSlots; s != nil; {
			next := s.nextWake
			s.nextWake = nil
			s.done <- struct{}{}
			s = next
		}
		if promotedSlot != nil {
			promotedSlot.done <- struct{}{}
			return
		}
		if nextSlot != nil {
			self = nextSlot
			continue
		}
		return
	}
}

func (c *Table) flushWALRingBatch(group []*walRingSlot, order []int) (syncedOK bool) {
	// Sort indices by key ascending for optimal VJW front-coding and leaf
	// locality, breaking ties by FIFO enqueue index so duplicate keys keep
	// their exact submission order. Skip sorting when already ordered.
	sorted := true
	for i := 1; i < len(order); i++ {
		cmp := bytes.Compare(group[order[i-1]].key, group[order[i]].key)
		if cmp > 0 || (cmp == 0 && order[i-1] > order[i]) {
			sorted = false
			break
		}
	}
	if !sorted {
		slices.SortFunc(order, func(a, b int) int {
			if cmp := bytes.Compare(group[a].key, group[b].key); cmp != 0 {
				return cmp
			}
			return a - b
		})
	}

	c.writer.Lock()
	if c.closed {
		c.writer.Unlock()
		for _, s := range group {
			s.published = false
			s.err = ErrClosed
		}
		return false
	}
	if failure := c.PersistenceError(); failure != nil {
		c.writer.Unlock()
		for _, s := range group {
			s.published = false
			s.err = failure
		}
		return false
	}

	batch := c.filePrivateWriteBatch()
	staged := 0
	deferred := 0
	var prevKey []byte
	hasPrev := false
	for _, idx := range order {
		s := group[idx]
		if len(s.key) == 0 || len(s.key) > c.options.MaxKeyBytes {
			s.err = ErrKeyTooLarge
			s.published = false
			continue
		}
		if len(s.doc) > c.options.MaxDocumentBytes {
			s.err = ErrDocumentTooLarge
			s.published = false
			continue
		}
		if hasPrev && bytes.Equal(s.key, prevKey) {
			// Defer duplicate keys in the same wave so appendRecovery stays
			// strictly duplicate-free while preserving per-slot semantics.
			deferred++
			s.published = false
			continue
		}
		if err := batch.appendRecovery(s.key, s.doc, false); err != nil {
			s.err = err
			s.published = false
			continue
		}
		prevKey = s.key
		hasPrev = true
		staged++
	}
	var batchErr error
	var published bool
	var ticket uint64
	if staged > 0 {
		published, ticket, batchErr = c.applyPrimaryBatch(batch)
	}
	c.releasePrivateFileWriteBatch(batch)
	if ticket != 0 {
		c.durabilityWait.Add(1)
	}
	c.writer.Unlock()
	if ticket != 0 {
		syncErr := c.journalGroupAwait(ticket)
		c.durabilityWait.Done()
		if syncErr != nil {
			for _, idx := range order {
				s := group[idx]
				if s.err == nil {
					s.published = published || c.Generation() != s.before
					s.err = syncErr
				}
			}
			return false
		}
	}

	if batchErr == nil {
		prevKey = nil
		hasPrev = false
		for _, idx := range order {
			s := group[idx]
			if s.err != nil {
				continue
			}
			if hasPrev && bytes.Equal(s.key, prevKey) {
				if deferred > 0 {
					_, rErr := c.PutWithTypedColumns(s.key, s.doc, s.typedCols)
					s.published = rErr == nil || c.Generation() != s.before
					s.err = rErr
				}
				continue
			}
			prevKey = s.key
			hasPrev = true
			s.published = true
		}
		return staged > 0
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
		return false
	}
	// Pre-publish failure without poison: isolate per-row so valid siblings commit.
	allOK := true
	for _, idx := range order {
		s := group[idx]
		if s.err != nil {
			continue
		}
		_, rErr := c.PutWithTypedColumns(s.key, s.doc, s.typedCols)
		s.published = rErr == nil || c.Generation() != s.before
		s.err = rErr
		if rErr != nil {
			allOK = false
		}
	}
	return allOK
}
