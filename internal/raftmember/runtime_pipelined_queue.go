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

// pipelinedMessageQueue is an owner-thread-only fixed ring. Pipelined Ready
// admission proves capacity before RawNode transfers ownership, so overflow is
// always an invariant failure rather than a reason to grow on the hot path.
type pipelinedMessageQueue struct {
	items [pipelinedMessageCapacity]*pb.Message
	head  uint16
	count uint16
}

func (q *pipelinedMessageQueue) push(message *pb.Message) bool {
	if message == nil || int(q.count) == len(q.items) {
		return false
	}
	position := (int(q.head) + int(q.count)) % len(q.items)
	q.items[position] = message
	q.count++
	return true
}

func (q *pipelinedMessageQueue) front() (*pb.Message, bool) {
	if q.count == 0 {
		return nil, false
	}
	return q.items[q.head], true
}

func (q *pipelinedMessageQueue) pop() *pb.Message {
	message, ok := q.front()
	if !ok {
		return nil
	}
	q.items[q.head] = nil
	q.head = uint16((int(q.head) + 1) % len(q.items))
	q.count--
	return message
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
	if completion.message == nil || int(q.count) == len(q.items) {
		return false
	}
	position := (int(q.head) + int(q.count)) % len(q.items)
	q.items[position] = completion
	q.count++
	return true
}

func (q *pipelinedAppendCompletionQueue) front() (*pipelinedAppendCompletion, bool) {
	if q.count == 0 {
		return nil, false
	}
	return &q.items[q.head], true
}

func (q *pipelinedAppendCompletionQueue) pop() {
	if q.count == 0 {
		return
	}
	q.items[q.head] = pipelinedAppendCompletion{}
	q.head = uint16((int(q.head) + 1) % len(q.items))
	q.count--
}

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
	if task.message == nil || int(q.count) == len(q.items) {
		return false
	}
	position := (int(q.head) + int(q.count)) % len(q.items)
	q.items[position] = task
	q.count++
	return true
}

func (q *pipelinedApplyQueue) front() (pipelinedApplyTask, bool) {
	if q.count == 0 {
		return pipelinedApplyTask{}, false
	}
	return q.items[q.head], true
}

func (q *pipelinedApplyQueue) pop() pipelinedApplyTask {
	task, ok := q.front()
	if !ok {
		return pipelinedApplyTask{}
	}
	q.items[q.head] = pipelinedApplyTask{}
	q.head = uint16((int(q.head) + 1) % len(q.items))
	q.count--
	return task
}

func (q *pipelinedApplyQueue) len() int       { return int(q.count) }
func (q *pipelinedApplyQueue) remaining() int { return len(q.items) - int(q.count) }

// Separate cache lines prevent the producer's tail publication from sharing a
// line with the consumer's head publication under sustained WAL traffic.
type pipelinedRingIndex struct {
	value atomic.Uint64
	_     [56]byte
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
	tail := q.tail.value.Load()
	if tail-q.head.value.Load() >= uint64(len(q.items)) {
		return false
	}
	q.items[tail%uint64(len(q.items))] = work
	q.tail.value.Store(tail + 1)
	return true
}

func (q *pipelinedAppendRing) front() (pipelinedAppendWork, bool) {
	head := q.head.value.Load()
	if head == q.tail.value.Load() {
		return pipelinedAppendWork{}, false
	}
	return q.items[head%uint64(len(q.items))], true
}

// copyPrefix copies the bounded contiguous prefix currently available in the
// ring without retiring any slot. Node-wide persistence must first accept the
// complete series; only then may popN release the copied entries. The caller
// owns dst and must pass a capacity no larger than MaxPersistGroupBatches.
func (q *pipelinedAppendRing) copyPrefix(
	dst *[raftstore.MaxPersistGroupBatches]pipelinedAppendWork,
) int {
	if q == nil || dst == nil {
		return 0
	}
	head := q.head.value.Load()
	available := q.tail.value.Load() - head
	if available == 0 {
		return 0
	}
	if available > uint64(len(dst)) {
		available = uint64(len(dst))
	}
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
	head := q.head.value.Load()
	work, ok := q.front()
	if !ok {
		return pipelinedAppendWork{}, false
	}
	position := head % uint64(len(q.items))
	q.items[position] = pipelinedAppendWork{}
	q.head.value.Store(head + 1)
	return work, true
}

func (q *pipelinedAppendRing) len() int {
	return int(q.tail.value.Load() - q.head.value.Load())
}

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
	tail := q.tail.value.Load()
	if tail-q.head.value.Load() >= uint64(len(q.items)) {
		return false
	}
	q.items[tail%uint64(len(q.items))] = result
	q.tail.value.Store(tail + 1)
	return true
}

func (q *pipelinedResultRing) pop() (pipelinedAppendResult, bool) {
	head := q.head.value.Load()
	if head == q.tail.value.Load() {
		return pipelinedAppendResult{}, false
	}
	position := head % uint64(len(q.items))
	result := q.items[position]
	q.items[position] = pipelinedAppendResult{}
	q.head.value.Store(head + 1)
	return result, true
}

func (q *pipelinedResultRing) len() int {
	return int(q.tail.value.Load() - q.head.value.Load())
}
