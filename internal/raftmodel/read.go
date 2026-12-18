package raftmodel

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"

	"go.etcd.io/raft/v3"
)

const (
	// MaxReadContextBytes bounds each opaque correlation value retained by the
	// driver. The bytes are never transformed or interpreted.
	MaxReadContextBytes = 256
	// MaxPendingReads bounds issued plus quorum-confirmed barriers per member.
	MaxPendingReads = 1024
	// MaxPendingReadBytes independently bounds aggregate retained contexts.
	MaxPendingReadBytes = MaxPendingReads * MaxReadContextBytes
	// MaxCancelledReadContexts bounds withdrawn-read tombstones retained
	// for late core responses. Withdrawal happens only on leadership
	// change, so this cap is reached only under sustained flapping.
	MaxCancelledReadContexts = MaxPendingReads
	// MaxProposalBytes bounds one normal entry's data: the independently
	// versioned 16 MiB command-envelope ceiling plus the leader's entry stamp.
	// MaxSizePerMsg is a batching target; Raft still sends one entry larger
	// than that target as a single message.
	MaxProposalBytes = 16<<20 + MaxEntryStampBytes
	// MaxInboundMessageBytes includes one maximum command plus bounded Raft
	// protobuf framing. Transport admission must enforce the same or a smaller
	// complete-frame limit before allocating a decoded message.
	MaxInboundMessageBytes = MaxProposalBytes + 1<<20
	// MaxSnapshotBytes bounds one logical snapshot carried by the Phase-0
	// integration port. Production snapshot streaming uses a separate format.
	MaxSnapshotBytes = 16 << 20
	// MaxMessageEntries prevents pointer-heavy empty-entry batches from
	// bypassing the encoded-byte bound.
	MaxMessageEntries = 4096
	// MaxPendingInputUnits bounds weighted protocol input accumulated into one
	// uncaptured Ready. A call costs at least one unit and one unit per Entry, so
	// the same bound also caps accumulated unstable entries.
	MaxPendingInputUnits = MaxMessageEntries
	// MaxPendingInputCalls independently bounds message/read/control work that
	// carries no unstable entries but can still grow an uncaptured Ready.
	MaxPendingInputCalls = MaxInflightMsgs
	// MaxPipelinedReadyMessages is the fixed scheduling envelope for one
	// asynchronous Ready: bounded peer traffic, local append/apply work, and
	// pending read responses. Runtime rings are sized from this protocol limit.
	MaxPipelinedReadyMessages = 256
	// MaxPendingInputBytes bounds the Entry/Snapshot payload bytes accumulated
	// into one uncaptured Ready. Followers do not apply the leader proposal
	// watermark, so the integration boundary enforces it independently.
	MaxPendingInputBytes int64 = MaxUncommittedEntriesSize
	// MaxProposalBatchEntries and MaxProposalBatchBytes bound one scheduler
	// coalescing turn. The byte target is intentionally smaller than the hard
	// uncaptured-Ready safety ceiling: one proposal above the target remains
	// valid up to MaxProposalBytes, but must occupy the turn alone. A scheduler
	// must not hold the window open waiting for more work.
	MaxProposalBatchEntries       = MaxPendingInputCalls
	MaxProposalBatchBytes   int64 = MaxSizePerMsg
	// MaxConfStateMembers bounds the total incoming/outgoing voter and learner
	// references reconstructed by upstream Changer. Joint configurations count
	// both voter sets because both are retained and safety-critical.
	MaxConfStateMembers = 64
)

type readIssue struct {
	term        uint64
	incarnation uint64
	context     []byte
	sequence    uint64
}

// cancelledRead is a tombstone for a ReadIndex issue withdrawn on
// leadership loss. The etcd core keeps quorum-confirmed ReadStates across
// reset and buffers late MsgReadIndexResp even as follower, so a withdrawn
// read's response can still arrive in a later Ready. The tombstone lets the
// driver drop that stale response instead of failing the node. Contexts are
// never reused within an incarnation, so a tombstone hit unambiguously
// identifies a stale response.
type cancelledRead struct {
	term        uint64
	incarnation uint64
	sequence    uint64
}

// readContextKey keeps Raft correlation byte-native. The fixed array is
// directly comparable, so duplicate detection and returned ReadState lookup
// never allocate or convert attacker-controlled bytes to strings.
type readContextKey struct {
	bytes [MaxReadContextBytes]byte
	len   uint16
}

func makeReadContextKey(context []byte) (readContextKey, bool) {
	if len(context) == 0 || len(context) > MaxReadContextBytes {
		return readContextKey{}, false
	}
	var key readContextKey
	key.len = uint16(len(context))
	copy(key.bytes[:], context)
	return key, true
}

// ReadBarrier is a quorum-confirmed read cut bound to one leadership term and
// process incarnation. Context is an exact defensive copy of the opaque value
// supplied to ReadIndex.
type ReadBarrier struct {
	Context     []byte
	Index       uint64
	Term        uint64
	Incarnation uint64
}

// ReadOutcome completes one ReadIndex request. A nil Err certifies that the
// local reader publication reached Barrier.Index while the issuing leadership
// was still current. ErrReadLeadershipLost requires the caller to retry.
type ReadOutcome struct {
	slot    *readSlot
	Barrier ReadBarrier
	Err     error
}

// ReadIndex starts a quorum-confirmed linearizable read. Empty and duplicate
// contexts are rejected because the core returns contexts as exact opaque
// correlation keys.
func (n *Node) ReadIndex(context []byte) error {
	if err := n.admitProtocolInput("ReadIndex", 1, 0); err != nil {
		return err
	}
	if len(context) == 0 {
		return errors.New("raftmodel: empty ReadIndex context")
	}
	if len(context) > MaxReadContextBytes {
		return fmt.Errorf("%w: ReadIndex context bytes %d exceed %d", ErrAdmissionBound, len(context), MaxReadContextBytes)
	}
	if n.PendingReads() >= MaxPendingReads || n.readBytes+len(context) > MaxPendingReadBytes {
		return fmt.Errorf("%w: pending ReadIndex limit reached", ErrAdmissionBound)
	}
	if n.readSeq == math.MaxUint64 {
		return fmt.Errorf("%w: ReadIndex sequence exhausted", ErrAdmissionBound)
	}
	status := n.raw.BasicStatus()
	if status.RaftState != raft.StateLeader || status.Lead != n.id {
		return ErrNotLeader
	}
	if n.issueSingle(context, status.GetTerm()) {
		n.observeCommitAdvancement()
		n.recordProtocolInput(1, 0)
		return nil
	}
	n.expandSingle()
	key, _ := makeReadContextKey(context)
	if _, exists := n.issuedReads[key]; exists {
		return ErrDuplicateReadContext
	}
	for _, barrier := range n.pendingReads {
		barrierKey, ok := makeReadContextKey(barrier.Context)
		if ok && barrierKey == key {
			return ErrDuplicateReadContext
		}
	}
	copyOfContext := append([]byte(nil), context...)
	n.readSeq++
	n.issuedReads[key] = readIssue{
		term:        status.GetTerm(),
		incarnation: n.incarnation,
		context:     copyOfContext,
		sequence:    n.readSeq,
	}
	n.readBytes += len(copyOfContext)
	n.raw.ReadIndex(copyOfContext)
	n.observeCommitAdvancement()
	n.recordProtocolInput(1, 0)
	return nil
}

// PendingReads is the number of issued or quorum-confirmed barriers awaiting
// a terminal outcome.
func (n *Node) PendingReads() int {
	if n.single != nil && n.single.issue.context != nil {
		return 1
	}
	return len(n.issuedReads) + len(n.pendingReads)
}

// PendingReadBytes is the aggregate number of opaque context bytes retained.
func (n *Node) PendingReadBytes() int { return n.readBytes }

// DroppedStaleReadStates counts core responses to reads withdrawn on
// leadership loss. A nonzero count proves late responses arrived after
// cancellation and were safely discarded instead of failing the node.
func (n *Node) DroppedStaleReadStates() uint64 { return n.staleReadsDropped }

// DroppedDuplicateReadStates counts re-delivered responses to barriers
// that were already pending. A nonzero count proves one Ready's ReadStates
// were observed again before storage completions advanced past them.
func (n *Node) DroppedDuplicateReadStates() uint64 { return n.duplicateReadsDropped }

func (n *Node) cancelStaleIssuedReads() []ReadOutcome {
	if len(n.issuedReads) == 0 {
		return nil
	}
	status := n.raw.BasicStatus()
	type staleRead struct {
		key   readContextKey
		issue readIssue
	}
	var stale []staleRead
	for key, issue := range n.issuedReads {
		currentLeadership := issue.incarnation == n.incarnation &&
			issue.term == status.GetTerm() &&
			status.RaftState == raft.StateLeader &&
			status.Lead == n.id
		if currentLeadership {
			continue
		}
		stale = append(stale, staleRead{key: key, issue: issue})
	}
	slices.SortFunc(stale, func(left, right staleRead) int {
		return cmp.Compare(left.issue.sequence, right.issue.sequence)
	})
	outcomes := make([]ReadOutcome, 0, len(stale))
	for _, item := range stale {
		issue := item.issue
		barrier := ReadBarrier{
			Context:     append([]byte(nil), issue.context...),
			Term:        issue.term,
			Incarnation: issue.incarnation,
		}
		outcomes = append(outcomes, ReadOutcome{Barrier: barrier, Err: ErrReadLeadershipLost})
		n.readBytes -= len(issue.context)
		delete(n.issuedReads, item.key)
		n.tombstoneCancelledRead(item.key, issue)
	}
	return outcomes
}

// tombstoneCancelledRead records a withdrawn issue so its late response is
// dropped instead of failing the node. The set is bounded by evicting the
// oldest sequence first; a response arriving after eviction still fails
// closed as an unknown context.
func (n *Node) tombstoneCancelledRead(key readContextKey, issue readIssue) {
	if n.cancelledReads == nil {
		n.cancelledReads = make(map[readContextKey]cancelledRead)
	}
	for len(n.cancelledReads) >= MaxCancelledReadContexts {
		oldest := key
		oldestSeq := issue.sequence
		first := true
		for candidate, record := range n.cancelledReads {
			if first || record.sequence < oldestSeq {
				oldest, oldestSeq, first = candidate, record.sequence, false
			}
		}
		if first {
			break
		}
		delete(n.cancelledReads, oldest)
	}
	n.cancelledReads[key] = cancelledRead{
		term:        issue.term,
		incarnation: issue.incarnation,
		sequence:    issue.sequence,
	}
}

// dropStaleReadState consumes one core-delivered response to a withdrawn
// read. It reports whether the context was a known tombstone; each
// tombstone is one-shot because the core delivers every ReadState once.
func (n *Node) dropStaleReadState(key readContextKey) bool {
	if _, ok := n.cancelledReads[key]; !ok {
		return false
	}
	delete(n.cancelledReads, key)
	n.staleReadsDropped++
	return true
}

// dropDuplicateReadState consumes a re-delivered response to a barrier that
// is already pending. The asynchronous capture path may observe one Ready's
// ReadStates again before the storage completions advance the core past
// them; the barrier is already tracked exactly once, so recording it again
// would corrupt the pending set. Only a byte-identical already-pending
// context is dropped; anything else still fails closed.
func (n *Node) dropDuplicateReadState(key readContextKey) bool {
	for _, barrier := range n.pendingReads {
		barrierKey, ok := makeReadContextKey(barrier.Context)
		if ok && barrierKey == key {
			n.duplicateReadsDropped++
			return true
		}
	}
	return false
}

func (n *Node) releaseReads() []ReadOutcome {
	if len(n.pendingReads) == 0 {
		return nil
	}
	status := n.raw.BasicStatus()
	outcomes := make([]ReadOutcome, 0, len(n.pendingReads))
	retained := n.pendingReads[:0]
	for _, barrier := range n.pendingReads {
		currentLeadership := barrier.Incarnation == n.incarnation &&
			barrier.Term == status.GetTerm() &&
			status.RaftState == raft.StateLeader &&
			status.Lead == n.id
		if !currentLeadership {
			outcomes = append(outcomes, ReadOutcome{Barrier: cloneReadBarrier(barrier), Err: ErrReadLeadershipLost})
			n.readBytes -= len(barrier.Context)
			continue
		}
		if n.published.Applied >= barrier.Index {
			outcomes = append(outcomes, ReadOutcome{Barrier: cloneReadBarrier(barrier)})
			n.readBytes -= len(barrier.Context)
			continue
		}
		retained = append(retained, barrier)
	}
	for i := len(retained); i < len(n.pendingReads); i++ {
		n.pendingReads[i] = ReadBarrier{}
	}
	n.pendingReads = retained
	return outcomes
}

func cloneReadBarrier(barrier ReadBarrier) ReadBarrier {
	barrier.Context = append([]byte(nil), barrier.Context...)
	return barrier
}
