package raftmember

import (
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	pipelinedMessageCapacity = 512
	pipelinedAppendCapacity  = 128
	pipelinedResultCapacity  = 8
)

// fixedRing helpers operate on owner-thread-only fixed inline arrays so
// Pipelined Ready admission never allocates or grows on the hot path.
func ringPush[T any](items []T, head, count *uint16, value T) bool {
	if int(*count) == len(items) {
		return false
	}
	items[(int(*head)+int(*count))%len(items)] = value
	*count++
	return true
}

func ringFront[T any](items []T, head, count uint16) (*T, bool) {
	if count == 0 {
		return nil, false
	}
	return &items[head], true
}

func ringPop[T any](items []T, head, count *uint16) (T, bool) {
	if *count == 0 {
		var zero T
		return zero, false
	}
	value := items[*head]
	var zero T
	items[*head] = zero
	*head = uint16((int(*head) + 1) % len(items))
	*count--
	return value, true
}

type pipelinedMessageQueue struct {
	items [pipelinedMessageCapacity]*pb.Message
	head  uint16
	count uint16
}

func (q *pipelinedMessageQueue) push(message *pb.Message) bool {
	return message != nil && ringPush(q.items[:], &q.head, &q.count, message)
}

func (q *pipelinedMessageQueue) front() (*pb.Message, bool) {
	if p, ok := ringFront(q.items[:], q.head, q.count); ok {
		return *p, true
	}
	return nil, false
}

func (q *pipelinedMessageQueue) pop() *pb.Message {
	m, _ := ringPop(q.items[:], &q.head, &q.count)
	return m
}

func (q *pipelinedMessageQueue) len() int       { return int(q.count) }
func (q *pipelinedMessageQueue) remaining() int { return len(q.items) - int(q.count) }

type pipelinedAppendWork struct {
	message        *pb.Message
	batch          raftmodel.PersistBatch
	reservation    raftstore.ReadyReservation
	earlyResponses uint16
}

type pipelinedAppendCompletion struct {
	message       *pb.Message
	responseIndex uint16
}

type pipelinedAppendCompletionQueue struct {
	items [pipelinedAppendCapacity]pipelinedAppendCompletion
	head  uint16
	count uint16
}

func (q *pipelinedAppendCompletionQueue) push(completion pipelinedAppendCompletion) bool {
	return completion.message != nil && ringPush(q.items[:], &q.head, &q.count, completion)
}

func (q *pipelinedAppendCompletionQueue) front() (*pipelinedAppendCompletion, bool) {
	return ringFront(q.items[:], q.head, q.count)
}

func (q *pipelinedAppendCompletionQueue) pop()     { _, _ = ringPop(q.items[:], &q.head, &q.count) }
func (q *pipelinedAppendCompletionQueue) len() int { return int(q.count) }

type pipelinedApplyTask struct {
	message               *pb.Message
	requiredAppendReadyID uint64
}

type pipelinedApplyQueue struct {
	items [pipelinedAppendCapacity]pipelinedApplyTask
	head  uint16
	count uint16
}

func (q *pipelinedApplyQueue) push(task pipelinedApplyTask) bool {
	return task.message != nil && ringPush(q.items[:], &q.head, &q.count, task)
}

func (q *pipelinedApplyQueue) front() (pipelinedApplyTask, bool) {
	if p, ok := ringFront(q.items[:], q.head, q.count); ok {
		return *p, true
	}
	return pipelinedApplyTask{}, false
}

func (q *pipelinedApplyQueue) pop() pipelinedApplyTask {
	t, _ := ringPop(q.items[:], &q.head, &q.count)
	return t
}

func (q *pipelinedApplyQueue) len() int       { return int(q.count) }
func (q *pipelinedApplyQueue) remaining() int { return len(q.items) - int(q.count) }

// Separate cache lines prevent the producer's tail publication from sharing a
// line with the consumer's head publication under sustained WAL traffic.
type pipelinedRingIndex struct {
	value atomic.Uint64
	_     [56]byte
}

func spscPush[T any](head, tail *pipelinedRingIndex, items []T, value T) bool {
	t := tail.value.Load()
	if t-head.value.Load() >= uint64(len(items)) {
		return false
	}
	items[t%uint64(len(items))] = value
	tail.value.Store(t + 1)
	return true
}

func spscPop[T any](head, tail *pipelinedRingIndex, items []T) (T, bool) {
	h := head.value.Load()
	if h == tail.value.Load() {
		var zero T
		return zero, false
	}
	pos := h % uint64(len(items))
	value := items[pos]
	var zero T
	items[pos] = zero
	head.value.Store(h + 1)
	return value, true
}

// pipelinedAppendRing is the single-owner-to-single-worker scheduling lane.
// Publication of tail happens after the slot write; publication of head
// happens after the slot has been copied and cleared.
type pipelinedAppendRing struct {
	head  pipelinedRingIndex
	tail  pipelinedRingIndex
	items [pipelinedAppendCapacity]pipelinedAppendWork
}

func (q *pipelinedAppendRing) push(work pipelinedAppendWork) bool {
	return spscPush(&q.head, &q.tail, q.items[:], work)
}

func (q *pipelinedAppendRing) front() (pipelinedAppendWork, bool) {
	h := q.head.value.Load()
	if h == q.tail.value.Load() {
		return pipelinedAppendWork{}, false
	}
	return q.items[h%uint64(len(q.items))], true
}

// copyPrefix copies the bounded contiguous prefix currently available in the
// ring without retiring any slot. Node-wide persistence must first accept the
// complete series; only then may popN release the copied entries. The caller
// owns dst and must pass a capacity no larger than MaxPersistGroupBatches.
func (q *pipelinedAppendRing) copyPrefix(dst *[raftstore.MaxPersistGroupBatches]pipelinedAppendWork) int {
	if q == nil || dst == nil {
		return 0
	}
	head := q.head.value.Load()
	available := min(q.tail.value.Load()-head, uint64(len(dst)))
	for index := uint64(0); index < available; index++ {
		dst[index] = q.items[(head+index)%uint64(len(q.items))]
	}
	return int(available)
}

// popN retires exactly count entries after the corresponding copied series
// has been accepted by the node submission lane. It deliberately performs no
// copy or allocation and clears each released slot before publishing head.
func (q *pipelinedAppendRing) popN(count int) bool {
	if q == nil || count <= 0 || count > len(q.items) {
		return false
	}
	head := q.head.value.Load()
	if uint64(count) > q.tail.value.Load()-head {
		return false
	}
	for index := 0; index < count; index++ {
		q.items[(head+uint64(index))%uint64(len(q.items))] = pipelinedAppendWork{}
	}
	q.head.value.Store(head + uint64(count))
	return true
}

func (q *pipelinedAppendRing) pop() (pipelinedAppendWork, bool) {
	return spscPop(&q.head, &q.tail, q.items[:])
}

func (q *pipelinedAppendRing) len() int { return int(q.tail.value.Load() - q.head.value.Load()) }

type pipelinedAppendResult struct {
	works [raftstore.MaxPersistGroupBatches]pipelinedAppendWork
	count uint8
	err   error
}

// pipelinedResultRing is the inverse single-worker-to-single-owner lane.
type pipelinedResultRing struct {
	head  pipelinedRingIndex
	tail  pipelinedRingIndex
	items [pipelinedResultCapacity]pipelinedAppendResult
}

func (q *pipelinedResultRing) push(result pipelinedAppendResult) bool {
	return spscPush(&q.head, &q.tail, q.items[:], result)
}

func (q *pipelinedResultRing) pop() (pipelinedAppendResult, bool) {
	return spscPop(&q.head, &q.tail, q.items[:])
}

func (q *pipelinedResultRing) len() int { return int(q.tail.value.Load() - q.head.value.Load()) }
