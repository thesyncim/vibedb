package durable

import (
	"bytes"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibemem/memlife"
	"github.com/thesyncim/vibemem/scratchlease"
)

// One caller owns the requests and wake channel until it has copied every
// result. The combiner borrows request addresses from admission through the
// last completion. A non-nil wake transfers leadership, nil returns ownership.
type fieldDeltaSubmission struct {
	wake      chan *fieldDeltaReq
	reqs      []fieldDeltaReq
	remaining int // decremented only by the leader under fc.mu
}

func (fc *fieldDeltaCombiner) takeSubmission(n int) *fieldDeltaSubmission {
	s := fc.idle.Get()
	if s == nil {
		s = &fieldDeltaSubmission{wake: make(chan *fieldDeltaReq, 1)}
	}
	// A queued call is bounded by groupCommitMaxBatch. Never grow the
	// array after publishing any of its elements to the queue.
	if cap(s.reqs) < n {
		size := n
		if n > 1 {
			size = min(groupCommitMaxBatch, max(16, n, 2*cap(s.reqs)))
		}
		s.reqs = make([]fieldDeltaReq, size)
	}
	s.reqs = s.reqs[:n]
	s.remaining = n
	return s
}

func (fc *fieldDeltaCombiner) releaseSubmission(s *fieldDeltaSubmission) {
	// No sender remains after the final wake or a rejected admission.
	// Detach references without wiping the private inline key storage.
	for i := range s.reqs {
		r := &s.reqs[i]
		r.err, r.owner = nil, nil
		r.keyLen, r.fieldKeyLen = 0, 0
	}
	s.reqs = s.reqs[:0]
	s.remaining = 0
	fc.idle.Put(s)
}

type fieldDeltaReq struct {
	keyBuf      [fieldDeltaInlineKeyCap]byte
	fieldKeyBuf [fieldDeltaInlineFieldKeyCap]byte
	keyLen      uint8
	fieldKeyLen uint8
	op          FieldDeltaOp
	operand     int64
	handled     bool
	updated     bool
	err         error
	owner       *fieldDeltaSubmission
}

func (r *fieldDeltaReq) key() []byte      { return r.keyBuf[:r.keyLen] }
func (r *fieldDeltaReq) fieldKey() []byte { return r.fieldKeyBuf[:r.fieldKeyLen] }

type fieldDeltaStaged struct {
	key        []byte
	fieldKey   []byte
	finalVal   int64
	hash       uint64
	baseRawLen int
	docOff     int
	docLen     int
	bucketIdx  int
	bucket     storeio.BucketID
	stableSlot uint8
	deltaOK    bool
	sharedSlot bool
}

type fieldDeltaBucketState struct {
	bucket storeio.BucketID
	delta  int
}

// fieldDeltaCombiner coalesces concurrent UpdateJSONIntFieldDirect calls into
// one overlay batch, one sorted VJW batch journal record (PrepareBatch), and
// one DataSync. Same-key updates within one wave fold in FIFO order before
// emitting a single overlay record and a single redo entry.
type fieldDeltaCombiner struct {
	leaderState   atomic.Int64 // 0=idle, -1=leader running, >0=hold deadline ns
	queueLen      atomic.Int32
	lastBatchSize atomic.Int32
	lastWaveBatch atomic.Bool
	mu            sync.Mutex
	idle          scratchlease.Elastic[fieldDeltaSubmission]
	queue         []*fieldDeltaReq
	group         [groupCommitMaxBatch]*fieldDeltaReq
	arena         []byte
	deltaArena    []byte
	mutations     []primaryUnifiedOverlayBatchMutation
	entries       []storeio.RecoveryBatchEntry
	// The leader owns these buffers under Table.writer through journal
	// append and overlay publication (or abort), including all retries.
	arenaBuf    [ordinaryValueBytes * 4]byte
	deltaBuf    [80 * 4]byte
	mutationBuf [4]primaryUnifiedOverlayBatchMutation
	entryBuf    [4]storeio.RecoveryBatchEntry
	bucketBuf   [4]fieldDeltaBucketState
	stagedBuf   [4]fieldDeltaStaged
	staged      []fieldDeltaStaged
	refused     [][]byte
	buckets     []fieldDeltaBucketState
	seenTable   [groupCommitSeenBuckets]int16
	seenKeys    [groupCommitMaxBatch]uint16
	seenUsed    int
	seenReady   bool
	bTable      [groupCommitSeenBuckets]int16
	bKeys       [groupCommitMaxBatch]uint16
	bUsed       int
	running     bool
	stopped     bool
}

// This terminal marker prevents a late caller from installing a combiner
// after Close has started draining writers.
var stoppedFieldDeltas = &fieldDeltaCombiner{stopped: true}

// Only nil and an active combiner can escape this lookup. The terminal
// marker never participates in admission or scratch ownership.
func (c *Table) getOrCreateFieldDeltaCombiner() *fieldDeltaCombiner {
	fc := c.fieldDeltas.Load()
	if fc == nil {
		// Direct batches need no queue. The bounded group and the first
		// four staged keys live with the combiner for the table lifetime.
		fc = new(fieldDeltaCombiner)
		if !c.fieldDeltas.CompareAndSwap(nil, fc) {
			fc = c.fieldDeltas.Load()
		}
	}
	if fc == stoppedFieldDeltas {
		return nil
	}
	return fc
}

// Stop admission before mutationWait.Wait. A submitter already holding mu
// has registered its leader by the time we acquire it. Queued requests stay
// owned by that leader until the final handoff.
func (c *Table) stopFieldDeltas() {
	if fc := c.fieldDeltas.Swap(stoppedFieldDeltas); fc != nil && fc != stoppedFieldDeltas {
		fc.mu.Lock()
		fc.stopped = true
		fc.mu.Unlock()
	}
}

func (fc *fieldDeltaCombiner) shouldQueue(c *Table) bool {
	if st := fc.leaderState.Load(); st != 0 {
		if st < 0 || time.Now().UnixNano() < st {
			return true
		}
		fc.leaderState.CompareAndSwap(st, 0)
		fc.lastBatchSize.Store(0)
		fc.lastWaveBatch.Store(false)
	}
	if fc.queueLen.Load() > 0 {
		return true
	}
	if c.writer.TryLock() {
		c.writer.Unlock()
		return false
	}
	return true
}

func (fc *fieldDeltaCombiner) initScratch(requests int) {
	// Reserve before borrowing any key. Growing a partially filled inline
	// slice would leave request pointers behind in its inactive tail.
	if fc.staged == nil {
		fc.staged = fc.stagedBuf[:0]
	}
	if cap(fc.staged) < requests {
		fc.staged = make([]fieldDeltaStaged, 0, max(requests, min(groupCommitMaxBatch, 2*cap(fc.staged))))
	}
	if !fc.seenReady {
		for i := range fc.seenTable {
			fc.seenTable[i] = -1
			fc.bTable[i] = -1
		}
		fc.seenReady = true
	}
	if fc.arena == nil {
		fc.arena = fc.arenaBuf[:0]
	}
	if fc.deltaArena == nil {
		fc.deltaArena = fc.deltaBuf[:0]
	}
	if fc.buckets == nil {
		fc.buckets = fc.bucketBuf[:0]
	}
	if fc.mutations == nil {
		fc.mutations = fc.mutationBuf[:0]
	}
	if fc.entries == nil {
		fc.entries = fc.entryBuf[:0]
	}
}

func (fc *fieldDeltaCombiner) resetScratch() {
	for i := 0; i < fc.seenUsed; i++ {
		fc.seenTable[fc.seenKeys[i]] = -1
	}
	fc.seenUsed = 0
	for i := 0; i < fc.bUsed; i++ {
		fc.bTable[fc.bKeys[i]] = -1
	}
	fc.bUsed = 0
	// Do not retain caller-owned keys or views of queued requests.
	// Keep only a normal combiner wave's worth of reusable storage.
	fc.staged = memlife.ResetSlice(fc.staged, groupCommitMaxBatch)
	fc.refused = memlife.ResetSlice(fc.refused, groupCommitMaxBatch)
	fc.mutations = memlife.ResetSlice(fc.mutations, groupCommitMaxBatch)
	fc.entries = memlife.ResetSlice(fc.entries, groupCommitMaxBatch)
	fc.buckets = memlife.ReuseCap(fc.buckets, groupCommitMaxBatch)
	fc.arena = memlife.ReuseBytes(fc.arena, groupCommitMaxBatch*ordinaryValueBytes)
	fc.deltaArena = memlife.ReuseBytes(fc.deltaArena, groupCommitMaxBatch*512)
}

func (fc *fieldDeltaCombiner) findStaged(key []byte) (idx int, slot uint32, found bool) {
	mask := uint32(len(fc.seenTable) - 1)
	slot = groupCommitHashKey(key) & mask
	for {
		entry := fc.seenTable[slot]
		if entry < 0 {
			return -1, slot, false
		}
		if bytes.Equal(fc.staged[entry].key, key) {
			return int(entry), slot, true
		}
		slot = (slot + 1) & mask
	}
}

func (fc *fieldDeltaCombiner) recordStaged(slot uint32, idx int) {
	if fc.seenUsed < len(fc.seenKeys) {
		fc.seenTable[slot] = int16(idx)
		fc.seenKeys[fc.seenUsed] = uint16(slot)
		fc.seenUsed++
	}
}

func (fc *fieldDeltaCombiner) bucketState(bucket storeio.BucketID) int {
	mask := uint32(len(fc.bTable) - 1)
	h := uint32(bucket) * 2654435761
	slot := (h >> (32 - 9)) & mask
	for {
		entry := fc.bTable[slot]
		if entry < 0 {
			idx := len(fc.buckets)
			fc.buckets = append(fc.buckets, fieldDeltaBucketState{bucket: bucket})
			if fc.bUsed < len(fc.bKeys) {
				fc.bTable[slot] = int16(idx)
				fc.bKeys[fc.bUsed] = uint16(slot)
				fc.bUsed++
			}
			return idx
		}
		if fc.buckets[entry].bucket == bucket {
			return int(entry)
		}
		slot = (slot + 1) & mask
	}
}

func (s *fieldDeltaSubmission) initRequest(i int, key, fieldKey []byte, op FieldDeltaOp, operand int64) {
	req := &s.reqs[i]
	req.keyLen = uint8(copy(req.keyBuf[:], key))
	req.fieldKeyLen = uint8(copy(req.fieldKeyBuf[:], fieldKey))
	req.op = op
	req.operand = operand
	req.handled = false
	req.updated = false
	req.err = nil
	req.owner = s
}

func (c *Table) validFieldDeltaOp(key, fieldKey []byte) bool {
	return len(key) > 0 && len(fieldKey) >= 3 &&
		fieldKey[0] == '"' && fieldKey[len(fieldKey)-1] == ':' &&
		len(key) <= c.options.MaxKeyBytes && len(key) <= storeio.CommonPrimaryLeafMaxKeyBytes
}

func (c *Table) submitFieldDeltaGroup(
	key, fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
) (handled, updated bool, err error) {
	fc := c.getOrCreateFieldDeltaCombiner()
	if fc == nil {
		return false, false, nil
	}
	s := fc.takeSubmission(1)
	defer fc.releaseSubmission(s)
	s.initRequest(0, key, fieldKey, op, operand)
	c.submitFieldDeltas(fc, s)
	req := &s.reqs[0]
	return req.handled, req.updated, req.err
}

func (c *Table) submitFieldDeltaBatchGroup(fc *fieldDeltaCombiner, ops []FieldDeltaBatchOp, eligible int) error {
	s := fc.takeSubmission(eligible)
	defer fc.releaseSubmission(s)
	n := 0
	for i := range ops {
		op := &ops[i]
		if c.validFieldDeltaOp(op.Key, op.FieldKey) {
			s.initRequest(n, op.Key, op.FieldKey, op.Op, op.Operand)
			n++
		}
	}
	c.submitFieldDeltas(fc, s)

	var firstErr error
	n = 0
	for i := range ops {
		op := &ops[i]
		if !c.validFieldDeltaOp(op.Key, op.FieldKey) {
			continue
		}
		req := &s.reqs[n]
		n++
		op.Handled, op.Updated, op.Err = req.handled, req.updated, req.err
		if firstErr == nil {
			firstErr = req.err
		}
	}
	return firstErr
}

// A group boundary can split a submission. Its caller stays available
// for promotion until the last group has finished using its requests.
func (c *Table) submitFieldDeltas(fc *fieldDeltaCombiner, s *fieldDeltaSubmission) {
	fc.mu.Lock()
	if fc.stopped {
		fc.mu.Unlock()
		return
	}
	var leader *fieldDeltaReq
	pending := s.reqs
	if !fc.running {
		fc.running = true
		fc.leaderState.Store(-1)
		c.mutationWait.Add(1)
		leader, pending = &pending[0], pending[1:]
	}
	if len(pending) > 0 {
		if fc.queue == nil {
			fc.queue = make([]*fieldDeltaReq, 0, groupCommitMaxBatch)
		}
		for i := range pending {
			fc.queue = append(fc.queue, &pending[i])
		}
		fc.queueLen.Store(int32(len(fc.queue)))
	}
	fc.mu.Unlock()

	if leader == nil {
		leader = <-s.wake
	}
	for leader != nil {
		c.runFieldDeltaLeader(fc, leader)
		leader = <-s.wake
	}
}

func (c *Table) runFieldDeltaLeader(fc *fieldDeltaCombiner, self *fieldDeltaReq) {
	isBatch := len(self.owner.reqs) > 1
	prev := int(fc.lastBatchSize.Load())
	if isBatch || fc.lastWaveBatch.Load() {
		if prev >= 2 || isBatch {
			awaitCombinerWaveMode(&fc.queueLen, groupCommitMaxBatch-1, nil, true)
		}
	} else if prev >= 2 {
		awaitCombinerWaveMode(&fc.queueLen, prev-1, nil, false)
	}

	c.writer.Lock()
	fc.mu.Lock()
	group := fc.group[:0]
	group = append(group, self)
	take := min(len(fc.queue), groupCommitMaxBatch-1)
	group = append(group, fc.queue[:take]...)
	rem := len(fc.queue) - take
	if rem > 0 {
		copy(fc.queue, fc.queue[take:])
	}
	clear(fc.queue[rem:])
	fc.queue = fc.queue[:rem]
	fc.queueLen.Store(int32(rem))
	fc.mu.Unlock()

	batchSize := len(group)
	if batchSize == 1 {
		self.handled, self.updated, self.err = c.updateJSONIntFieldDirectLocked(
			self.key(), self.fieldKey(), self.op, self.operand,
		)
	} else {
		c.applyFieldDeltaUnifiedLocked(fc, group, nil)
	}
	c.writer.Unlock()

	c.finishFieldDeltaLeader(fc, group, batchSize)
}

func (c *Table) finishFieldDeltaLeader(
	fc *fieldDeltaCombiner,
	group []*fieldDeltaReq,
	batchSize int,
) {
	hadBatch := false
	fc.mu.Lock()
	for i := range group {
		req := group[i]
		group[i] = nil
		s := req.owner
		hadBatch = hadBatch || len(s.reqs) > 1
		s.remaining--
		if s.remaining == 0 {
			s.wake <- nil
		}
	}
	if len(fc.queue) > 0 {
		if batchSize >= 2 {
			fc.lastBatchSize.Store(int32(batchSize))
			fc.lastWaveBatch.Store(hadBatch)
		} else {
			fc.lastBatchSize.Store(0)
			fc.lastWaveBatch.Store(false)
		}
		nextLeader := fc.queue[0]
		rem := len(fc.queue) - 1
		if rem > 0 {
			copy(fc.queue, fc.queue[1:])
		}
		fc.queue[rem] = nil
		fc.queue = fc.queue[:rem]
		fc.queueLen.Store(int32(rem))
		fc.mu.Unlock()
		nextLeader.owner.wake <- nextLeader
		return
	}
	fc.queue = memlife.ResetSlice(fc.queue, 2*groupCommitMaxBatch)
	fc.running = false
	if batchSize >= 2 {
		fc.lastBatchSize.Store(int32(batchSize))
		fc.lastWaveBatch.Store(hadBatch)
		fc.leaderState.Store(time.Now().Add(groupCommitBurstHoldForSyncMode(hadBatch)).UnixNano())
	} else {
		fc.lastBatchSize.Store(0)
		fc.lastWaveBatch.Store(false)
		fc.leaderState.Store(0)
	}
	fc.mu.Unlock()
	c.mutationWait.Done()
}
