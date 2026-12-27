package durable

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	vibejson "github.com/thesyncim/vibejson"
)

const primaryMutationCombinerMaxGroup = groupCommitMaxBatch

// primaryMutationPoolMaxBufBytes caps the per-request key/value buffer capacity
// retained in primaryMutationRequestPool so occasional oversized writes never
// pin giant buffers across pooled requests.
const primaryMutationPoolMaxBufBytes = 64 << 10

// combinerCacheLineBytes separates contended atomics, mutexes, and leader
// scratch across cache lines on both 64-byte (x86) and 128-byte (ARM64 M-series).
const combinerCacheLineBytes = 128

type primaryMutationKind uint8

const (
	primaryMutationPut primaryMutationKind = iota + 1
	primaryMutationPutIfAbsent
	primaryMutationDelete
)

type primaryMutationRequest struct {
	kind        primaryMutationKind
	borrowed    bool // caller retains key/value until done fires; skip copy & clear
	promoted    bool // outgoing leader transferred leadership to this waiter
	needsDirect bool // fallback outside c.writer after pre-publish isolation
	key         []byte
	value       []byte

	created  bool
	deleted  bool
	err      error
	done     chan struct{}
	nextWake *primaryMutationRequest
}

func (r *primaryMutationRequest) signal() {
	r.done <- struct{}{}
}

var primaryMutationRequestPool = sync.Pool{
	New: func() any {
		return &primaryMutationRequest{
			done: make(chan struct{}, 1),
		}
	},
}

func acquirePrimaryMutationRequest(
	kind primaryMutationKind, key, value []byte,
) *primaryMutationRequest {
	req := primaryMutationRequestPool.Get().(*primaryMutationRequest)
	req.kind = kind
	req.key = append(req.key[:0], key...)
	if len(value) != 0 {
		req.value = append(req.value[:0], value...)
	} else {
		req.value = req.value[:0]
	}
	req.created = false
	req.deleted = false
	req.promoted = false
	req.needsDirect = false
	req.err = nil
	req.nextWake = nil
	return req
}

func acquirePrimaryMutationRequestBorrowed(
	kind primaryMutationKind, key, value []byte,
) *primaryMutationRequest {
	req := primaryMutationRequestPool.Get().(*primaryMutationRequest)
	req.kind = kind
	req.borrowed = true
	req.promoted = false
	req.needsDirect = false
	req.key = key
	req.value = value
	req.created = false
	req.deleted = false
	req.err = nil
	req.nextWake = nil
	return req
}

func releasePrimaryMutationRequest(req *primaryMutationRequest) {
	req.kind = 0
	req.created = false
	req.deleted = false
	req.promoted = false
	req.needsDirect = false
	req.err = nil
	req.nextWake = nil
	if req.borrowed {
		req.borrowed = false
		req.key = nil
		req.value = nil
		primaryMutationRequestPool.Put(req)
		return
	}
	if cap(req.key) > primaryMutationPoolMaxBufBytes {
		req.key = nil
	} else {
		clear(req.key)
		req.key = req.key[:0]
	}
	if cap(req.value) > primaryMutationPoolMaxBufBytes {
		req.value = nil
	} else {
		clear(req.value)
		req.value = req.value[:0]
	}
	primaryMutationRequestPool.Put(req)
}

// primaryMutationCombiner is a bounded arrival queue for synchronous
// leader-follower WAL group commit. Zero background goroutines are spawned: the
// first contending caller becomes the leader on its own goroutine, drains all
// waiters that arrived while the previous F_FULLFSYNC was in flight, commits
// them in one coalesced journal batch and one F_FULLFSYNC, signals followers,
// and hands leadership directly to the next queued waiter if any.
type primaryMutationCombiner struct {
	// Immutable configuration (read-only after init).
	ringMask uint32
	capacity int
	groupMax int
	byteMax  int
	cond     *sync.Cond

	_ [combinerCacheLineBytes]byte

	// Hot writer probe atomics.
	// leaderState encodes: 0 = idle, -1 = leader active, >0 = unix nanos
	// deadline for post-wave burst affinity (prevents newly woken writers from
	// stealing a solo F_FULLFSYNC right after a contended batch).
	closedFlag    atomic.Bool
	leaderState   atomic.Int64
	lastBatchSize atomic.Int32

	_ [combinerCacheLineBytes]byte

	// Leader spin target and adaptive barrier duration EWMA.
	queueLen atomic.Int32
	syncEWMA syncDurationEWMA

	_ [combinerCacheLineBytes]byte

	// Contended arrival mutex and FIFO ring buffer.
	mu       sync.Mutex
	ring     []*primaryMutationRequest
	ringHead uint32
	ringTail uint32
	ringLen  int
	queue    []*primaryMutationRequest // nil-element length mirror for len(combiner.queue)
	waiters  int
	running  bool
	closed   bool

	_ [combinerCacheLineBytes]byte

	// Leader-exclusive batch staging scratch.
	group     []*primaryMutationRequest
	seen      []primaryMutationPresence
	seenTable [groupCommitSeenBuckets]int16
	seenKeys  [groupCommitMaxBatch]uint16
	seenUsed  int
}

func combinerNextPow2(n int) int {
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

func (c *primaryMutationCombiner) syncQueueLen() {
	c.queue = c.queue[:c.ringLen]
	c.queueLen.Store(int32(c.ringLen))
}

func (c *primaryMutationCombiner) push(req *primaryMutationRequest) {
	c.ring[c.ringTail&c.ringMask] = req
	c.ringTail++
	c.ringLen++
}

func (c *primaryMutationCombiner) peekFront() *primaryMutationRequest {
	return c.ring[c.ringHead&c.ringMask]
}

func (c *primaryMutationCombiner) popFront() *primaryMutationRequest {
	idx := c.ringHead & c.ringMask
	req := c.ring[idx]
	c.ring[idx] = nil
	c.ringHead++
	c.ringLen--
	return req
}

func (c *primaryMutationCombiner) drainAll() []*primaryMutationRequest {
	n := c.ringLen
	if n == 0 {
		return nil
	}
	out := make([]*primaryMutationRequest, n)
	for i := range n {
		out[i] = c.popFront()
	}
	c.syncQueueLen()
	return out
}

func newPrimaryMutationCombiner(
	queueSlots, groupMax, byteMax int,
) *primaryMutationCombiner {
	capacity := max(fileVisibilitySlots(queueSlots), min(groupMax, primaryMutationCombinerMaxGroup))
	groupMax = min(groupMax, capacity, primaryMutationCombinerMaxGroup)
	if groupMax < 1 {
		groupMax = 1
	}
	ringCap := combinerNextPow2(capacity)
	combiner := &primaryMutationCombiner{
		ring:     make([]*primaryMutationRequest, ringCap),
		ringMask: uint32(ringCap - 1),
		queue:    make([]*primaryMutationRequest, 0, ringCap),
		group:    make([]*primaryMutationRequest, 0, groupMax),
		seen:     make([]primaryMutationPresence, 0, groupMax),
		capacity: capacity,
		groupMax: groupMax,
		byteMax:  byteMax,
	}
	for i := range combiner.seenTable {
		combiner.seenTable[i] = -1
	}
	combiner.cond = sync.NewCond(&combiner.mu)
	return combiner
}

func (c *Table) primaryMutationCombinerEligible() bool {
	if c == nil || c.mutationCombiner == nil ||
		c.mutationCombiner.closedFlag.Load() ||
		!c.synchronous() ||
		c.onlineIndexBuild.Load() {
		return false
	}
	// Exact-indexed requests stay on their direct publication path. Checking
	// the atomic visibleState avoids both snapshotGate.RLock cache-line
	// contention and racing closeRecoveryJournalLocked on c.journal;
	// primaryMutationCombinerEligibleLocked still checks c.journal and
	// c.primaryEpoch == nil authoritatively under c.writer.
	state := c.visibleState.Load()
	return state != nil &&
		state.root.JournalID != ([16]byte{}) &&
		state.root.ExactIndexRoot == (storeio.PageRef{}) &&
		state.root.IndexCount == 0
}

// shouldQueuePrimaryMutation keeps the uncontended single-writer path at its
// original cost. A caller joins the combiner only when another operation is
// currently holding the writer; a later caller may still race past the probe,
// which is valid because the queued operation has not completed and the two
// calls overlap.
func (c *Table) shouldQueuePrimaryMutation(key, value []byte) bool {
	if !c.primaryMutationCombinerEligible() ||
		len(key) == 0 ||
		len(key) > c.options.MaxKeyBytes ||
		len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return false
	}
	if value != nil && (len(value) == 0 ||
		len(value) > c.options.InlineValueBytes) {
		return false
	}
	if st := c.mutationCombiner.leaderState.Load(); st != 0 {
		if st < 0 || time.Now().UnixNano() < st {
			return true
		}
		if c.mutationCombiner.leaderState.CompareAndSwap(st, 0) {
			c.mutationCombiner.lastBatchSize.Store(0)
		}
	}
	if c.writer.TryLock() {
		c.writer.Unlock()
		return false
	}
	// Reserve the active-leader hint before returning so another writer cannot
	// sneak past the combiner while this caller enters submitPrimaryMutation.
	c.mutationCombiner.leaderState.CompareAndSwap(0, -1)
	return true
}

func (c *Table) submitPrimaryMutation(
	kind primaryMutationKind,
	key, value []byte,
) (created, deleted bool, err error) {
	// Caller blocks until completion (or runs as leader itself), so borrowing
	// key/value eliminates 2x memcpy, 2x clear, and pinned payload buffers.
	request := acquirePrimaryMutationRequestBorrowed(kind, key, value)

	combiner := c.mutationCombiner
	combiner.mu.Lock()
	for combiner.running && combiner.ringLen >= combiner.capacity && !combiner.closed {
		combiner.waiters++
		combiner.cond.Wait()
		combiner.waiters--
	}
	if combiner.closed {
		combiner.mu.Unlock()
		releasePrimaryMutationRequest(request)
		return false, false, ErrClosed
	}
	if !combiner.running {
		combiner.running = true
		combiner.leaderState.Store(-1)
		c.mutationWait.Add(1)
		combiner.mu.Unlock()
		c.runGroupCommitLeader(request)
		created, deleted, err = request.created, request.deleted, request.err
		releasePrimaryMutationRequest(request)
		return created, deleted, err
	}
	combiner.push(request)
	combiner.syncQueueLen()
	combiner.mu.Unlock()

	<-request.done
	if request.promoted {
		request.promoted = false
		c.runGroupCommitLeader(request)
	}
	created, deleted, err = request.created, request.deleted, request.err
	releasePrimaryMutationRequest(request)
	return created, deleted, err
}

func (c *Table) takePrimaryMutationGroup() []*primaryMutationRequest {
	combiner := c.mutationCombiner
	combiner.mu.Lock()
	defer combiner.mu.Unlock()
	if combiner.ringLen == 0 {
		combiner.running = false
		combiner.leaderState.Store(0)
		combiner.syncQueueLen()
		if combiner.waiters > 0 {
			combiner.cond.Broadcast()
		}
		return nil
	}
	group := combiner.group[:0]
	bytesUsed := 0
	for len(group) < combiner.groupMax && combiner.ringLen > 0 {
		request := combiner.peekFront()
		requestBytes := len(request.key) + len(request.value)
		if len(group) != 0 &&
			bytesUsed > combiner.byteMax-requestBytes {
			break
		}
		combiner.popFront()
		group = append(group, request)
		bytesUsed += requestBytes
	}
	combiner.syncQueueLen()
	combiner.group = group
	if combiner.waiters > 0 {
		combiner.cond.Broadcast()
	}
	return group
}

func (c *Table) validatePrimaryMutationPayload(
	request *primaryMutationRequest,
) error {
	if len(request.key) == 0 ||
		len(request.key) > c.options.MaxKeyBytes ||
		len(request.key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return ErrKeyTooLarge
	}
	if request.kind == primaryMutationDelete {
		return nil
	}
	if len(request.value) == 0 ||
		len(request.value) > c.options.MaxDocumentBytes ||
		len(request.value) > c.options.InlineValueBytes {
		return ErrDocumentTooLarge
	}
	if c.options.OpaqueValues {
		return nil
	}
	// The same row formats as canonicalPrimaryMutationValue, which a mutation
	// outside a group goes through.
	if IsTypedTuple(request.value) {
		if schema := c.TypedTupleSchema(); schema != nil {
			return ValidateTypedTuple(schema, request.value)
		}
	}
	return vibejson.Validate(request.value)
}

// primaryKeyPresentLocked reads logical presence from the writer's newest
// state. It is deliberately narrower than AppendRaw: the combiner only needs
// Put/Delete result semantics, and this avoids taking a reader lease while the
// Update callback already owns c.writer.
func (c *Table) primaryKeyPresentLocked(key []byte) (bool, error) {
	view, valid := c.writerLogicalView()
	if !valid {
		return false, storeio.ErrGenerationOrder
	}
	if view.state == nil || view.state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, ErrClosed
	}
	state := view.planningState()
	route, err := c.currentPrimaryResidentRoute(&state, key)
	if err != nil {
		return false, err
	}
	lease, err := c.primaryRouter.Load().AcquireLeaf(c.cache, route)
	if err != nil {
		return false, err
	}
	defer lease.Release()
	page := lease.Page()
	if storeio.PrimaryLeafClassPayload(lease.Payload()) == storeio.CommonPrimaryLeafCompact {
		leaf, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), lease.Payload(), c.storeID, route.Bucket,
		)
		if !ok {
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		_, found := leaf.FindKey(key)
		if c.overlay() != nil {
			_, disposition, _ := c.overlay().lookupPending(
				route.Bucket, route.Hash, key,
			)
			switch disposition {
			case primaryUnifiedOverlayValue:
				return true, nil
			case primaryUnifiedOverlayDeleted:
				return false, nil
			}
		}
		return found, nil
	}
	leaf, err := storeio.AdmittedPrimaryLeafForMutationWithScratch(
		page, c.storeID, route.Bucket,
		storeio.CommonPrimaryLeafBounds{
			FileEnd:           state.fileEnd,
			NextLogicalID:     state.root.NextLogicalID,
			AllocationQuantum: state.root.PageSize,
		}, c.primaryLeafMutationScratch,
	)
	if err != nil {
		return false, err
	}
	_, _, _, found := leaf.LookupRawHashed(route.Hash, key)
	return found, nil
}

func (c *Table) applyPrimaryMutationDirect(
	request *primaryMutationRequest,
) {
	if request.kind == primaryMutationPutIfAbsent {
		request.created, request.err = c.putIfAbsentPrimaryDirect(
			request.key, request.value,
		)
		return
	}
	switch request.kind {
	case primaryMutationPut:
		request.created, request.err = c.putPrimaryWithSplit(
			request.key, request.value,
		)
	case primaryMutationDelete:
		request.deleted, request.err = c.deletePrimaryWithEmptyReclaim(request.key)
	default:
		request.err = errors.New("vibedb: invalid primary mutation kind")
	}
}

type primaryMutationPresence struct {
	key     []byte
	present bool
}

func (c *primaryMutationCombiner) stop() []*primaryMutationRequest {
	c.mu.Lock()
	c.closed = true
	c.closedFlag.Store(true)
	c.leaderState.Store(0)
	c.lastBatchSize.Store(0)
	var pending []*primaryMutationRequest
	if combiner := c; combiner.ringLen != 0 {
		pending = combiner.drainAll()
	}
	c.cond.Broadcast()
	c.mu.Unlock()
	return pending
}
