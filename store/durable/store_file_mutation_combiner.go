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

	created bool
	deleted bool
	err     error
	done    chan struct{}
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
	return req
}

func releasePrimaryMutationRequest(req *primaryMutationRequest) {
	req.kind = 0
	req.created = false
	req.deleted = false
	req.promoted = false
	req.needsDirect = false
	req.err = nil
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
	// leaderState encodes: 0 = idle, -1 = leader active, >0 = unix nanos
	// deadline for post-wave burst affinity (prevents newly woken writers from
	// stealing a solo F_FULLFSYNC right after a contended batch).
	leaderState   atomic.Int64
	queueLen      atomic.Int32
	lastBatchSize atomic.Int32
	closedFlag    atomic.Bool
	mu            sync.Mutex
	cond          *sync.Cond
	queue         []*primaryMutationRequest
	group         []*primaryMutationRequest
	seen          []primaryMutationPresence
	seenTable     [groupCommitSeenBuckets]int16
	seenKeys      [groupCommitMaxBatch]uint16
	seenUsed      int
	seenReady     bool
	capacity      int
	groupMax      int
	byteMax       int
	waiters       int
	running       bool
	closed        bool
}

func newPrimaryMutationCombiner(
	queueSlots, groupMax, byteMax int,
) *primaryMutationCombiner {
	capacity := max(fileVisibilitySlots(queueSlots), min(groupMax, primaryMutationCombinerMaxGroup))
	groupMax = min(groupMax, capacity, primaryMutationCombinerMaxGroup)
	if groupMax < 1 {
		groupMax = 1
	}
	combiner := &primaryMutationCombiner{
		queue:    make([]*primaryMutationRequest, 0, capacity),
		group:    make([]*primaryMutationRequest, 0, groupMax),
		seen:     make([]primaryMutationPresence, 0, groupMax),
		capacity: capacity,
		groupMax: groupMax,
		byteMax:  byteMax,
	}
	combiner.cond = sync.NewCond(&combiner.mu)
	return combiner
}

func (c *Table) primaryMutationCombinerEligible() bool {
	if c == nil || c.mutationCombiner == nil || !c.syncJournalLane() ||
		c.onlineIndexBuild.Load() {
		return false
	}
	// Keep exact-indexed requests on their qualified direct publication path for
	// now: the concurrent combiner's admission/latency envelope has not yet been
	// certified for posting pressure. Read the epoch under the same gate
	// CreateIndex uses; a race simply falls back to the ordinary path.
	c.snapshotGate.RLock()
	indexed := c.primaryEpoch != nil
	c.snapshotGate.RUnlock()
	return !indexed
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
		c.mutationCombiner.leaderState.CompareAndSwap(st, 0)
		c.mutationCombiner.lastBatchSize.Store(0)
	}
	if c.writer.TryLock() {
		c.writer.Unlock()
		return false
	}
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
	for len(combiner.queue) >= combiner.capacity && !combiner.closed {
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
	combiner.queue = append(combiner.queue, request)
	combiner.queueLen.Store(int32(len(combiner.queue)))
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
	if len(combiner.queue) == 0 {
		combiner.running = false
		combiner.leaderState.Store(0)
		combiner.queueLen.Store(0)
		if combiner.waiters > 0 {
			combiner.cond.Broadcast()
		}
		return nil
	}
	group := combiner.group[:0]
	bytesUsed := 0
	taken := 0
	for len(group) < combiner.groupMax && taken < len(combiner.queue) {
		request := combiner.queue[taken]
		requestBytes := len(request.key) + len(request.value)
		if len(group) != 0 &&
			bytesUsed > combiner.byteMax-requestBytes {
			break
		}
		group = append(group, request)
		bytesUsed += requestBytes
		taken++
	}
	remaining := len(combiner.queue) - taken
	if remaining > 0 {
		copy(combiner.queue, combiner.queue[taken:])
	}
	clear(combiner.queue[remaining:])
	combiner.queue = combiner.queue[:remaining]
	combiner.queueLen.Store(int32(remaining))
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
		if c.primaryUnifiedOverlay != nil {
			_, disposition, _ := c.primaryUnifiedOverlay.lookupPending(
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
	if len(c.queue) != 0 {
		pending = make([]*primaryMutationRequest, len(c.queue))
		copy(pending, c.queue)
		clear(c.queue)
		c.queue = c.queue[:0]
		c.queueLen.Store(0)
	}
	c.cond.Broadcast()
	c.mu.Unlock()
	return pending
}
