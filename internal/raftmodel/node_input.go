package raftmodel

import (
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/hlc"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

// Step applies one received Raft message within the bounded uncaptured-Ready
// input window, detaching message before handing it to RawNode.
func (n *Node) Step(message *pb.Message) error {
	return n.stepMessage(message, true)
}

// StepOwned applies one already-detached received Raft message without cloning
// it. The caller must not retain or mutate message after calling StepOwned.
func (n *Node) StepOwned(message *pb.Message) error {
	return n.stepMessage(message, false)
}

func (n *Node) stepMessage(message *pb.Message, clone bool) error {
	units := 1
	if message != nil && len(message.GetEntries()) > units {
		units = len(message.GetEntries())
	}
	inputBytes := inboundReadyBytes(message)
	if err := n.admitProtocolInput("Step", units, inputBytes); err != nil {
		return err
	}
	if message == nil {
		return errors.New("raftmodel: nil Raft message")
	}
	if err := n.validateInboundMessage(message); err != nil {
		return err
	}
	switch message.GetType() {
	case pb.MsgVote, pb.MsgPreVote, pb.MsgTimeoutNow:
		if err := n.gateElection(ElectionMessage); err != nil {
			return err
		}
	}
	stepped := message
	if clone {
		// RawNode may retain entry, snapshot, or ReadIndex protobuf backing beyond
		// Step. The transport owns its message and is free to recycle it as soon as
		// this call returns, so the integration boundary must detach the full graph.
		stepped = CloneMessage(message)
	}
	err := n.raw.Step(stepped)
	n.observeCommitAdvancement()
	if err == nil {
		n.recordProtocolInput(units, inputBytes)
	}
	return err
}

func (n *Node) validateInboundMessage(message *pb.Message) error {
	from := message.GetFrom()
	if from == raft.None || raft.IsLocalMsgTarget(from) ||
		from == n.id || message.GetTo() != n.id {
		return errors.New("raftmodel: invalid remote message identity")
	}
	if len(message.ProtoReflect().GetUnknown()) != 0 {
		return errors.New("raftmodel: remote message has unknown protobuf fields")
	}
	mt := message.GetType()
	switch mt {
	case pb.MsgApp, pb.MsgAppResp, pb.MsgVote, pb.MsgVoteResp, pb.MsgSnap,
		pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgPreVote, pb.MsgPreVoteResp,
		pb.MsgTimeoutNow:
	default:
		return &UnsupportedError{Feature: "remote message type " + mt.String()}
	}
	term := message.GetTerm()
	if term == 0 || term == math.MaxUint64 || message.GetIndex() == math.MaxUint64 ||
		message.GetLogTerm() == math.MaxUint64 || message.GetCommit() == math.MaxUint64 {
		return errors.New("raftmodel: remote message has invalid Raft term or terminal index")
	}
	if len(message.GetResponses()) != 0 || message.Vote != nil {
		return errors.New("raftmodel: remote message carries local-storage fields")
	}
	if mt == pb.MsgTimeoutNow {
		if err := n.validateTimeoutNow(message); err != nil {
			return err
		}
	}
	contextBytes := len(message.GetContext())
	switch mt {
	case pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgVote, pb.MsgPreVote:
		if contextBytes > MaxReadContextBytes {
			return fmt.Errorf("%w: inbound Raft context bytes %d exceed %d", ErrAdmissionBound, contextBytes, MaxReadContextBytes)
		}
	default:
		if contextBytes != 0 {
			return errors.New("raftmodel: remote message has unexpected context")
		}
	}
	entries := message.GetEntries()
	if len(entries) != 0 && mt != pb.MsgApp {
		return errors.New("raftmodel: remote non-append message carries entries")
	}
	if mt == pb.MsgSnap {
		if err := validateSnapshotEnvelope(message.GetSnapshot()); err != nil {
			return fmt.Errorf("raftmodel: invalid inbound snapshot: %w", err)
		}
	}
	if len(entries) > MaxMessageEntries || proto.Size(message) > MaxInboundMessageBytes {
		return fmt.Errorf("%w: inbound Raft message exceeds bound", ErrAdmissionBound)
	}
	previous := message.GetIndex()
	previousTerm := message.GetLogTerm()
	for _, entry := range entries {
		if entry == nil || entry.GetIndex() == 0 || entry.GetIndex() == math.MaxUint64 ||
			entry.GetTerm() == 0 || entry.GetTerm() == math.MaxUint64 ||
			len(entry.ProtoReflect().GetUnknown()) != 0 ||
			entry.GetType() < pb.EntryNormal || entry.GetType() > pb.EntryConfChangeV2 ||
			len(entry.GetData()) > MaxProposalBytes ||
			previous == math.MaxUint64 || entry.GetIndex() != previous+1 ||
			entry.GetTerm() < previousTerm || entry.GetTerm() > term {
			return errors.New("raftmodel: malformed inbound Raft entries")
		}
		previous = entry.GetIndex()
		previousTerm = entry.GetTerm()
	}
	return nil
}

// validateTimeoutNow admits only the exact leader-transfer signal emitted by
// the current Raft core. The term and live tracker checks prevent a stale or
// removed replica from inducing an election after a topology or term change.
func (n *Node) validateTimeoutNow(message *pb.Message) error {
	if message.Type == nil || message.From == nil || message.To == nil || message.Term == nil ||
		message.LogTerm != nil || message.Index != nil || len(message.Entries) != 0 ||
		message.Commit != nil || message.Snapshot != nil || message.Reject != nil ||
		message.RejectHint != nil || len(message.Context) != 0 || message.Vote != nil ||
		len(message.Responses) != 0 {
		return errors.New("raftmodel: malformed leader-transfer message")
	}
	status := n.raw.ScalarStatus()
	if status.Term == 0 || message.GetTerm() != status.Term || status.Lead != message.GetFrom() {
		return errors.New("raftmodel: leader-transfer message is not from the current-term leader")
	}
	fromVoter := false
	toVoter := false
	n.raw.WithProgress(func(id uint64, kind raft.ProgressType, _ tracker.Progress) {
		if kind != raft.ProgressTypePeer {
			return
		}
		fromVoter = fromVoter || id == message.GetFrom()
		toVoter = toVoter || id == message.GetTo()
	})
	if !fromVoter || !toVoter {
		return errors.New("raftmodel: leader-transfer endpoints are not current voters")
	}
	return nil
}

// Tick advances the logical election clock within the bounded uncaptured-Ready
// input window.
func (n *Node) Tick() error {
	if err := n.gateElection(ElectionTickInput); err != nil {
		return err
	}
	if err := n.admitProtocolInput("Tick", 1, 0); err != nil {
		return err
	}
	n.raw.Tick()
	n.observeCommitAdvancement()
	n.recordProtocolInput(1, 0)
	return nil
}

// Campaign starts an election within the bounded uncaptured-Ready input window.
func (n *Node) Campaign() error {
	if err := n.gateElection(ElectionCampaign); err != nil {
		return err
	}
	if err := n.admitProtocolInput("Campaign", 1, 0); err != nil {
		return err
	}
	err := n.raw.Campaign()
	n.observeCommitAdvancement()
	if err == nil {
		n.recordProtocolInput(1, 0)
	}
	return err
}

// ValidateLeaderTransferTarget checks the current leader role, pending handoff,
// and replication tracker for one configured voter. It deliberately performs no
// protocol mutation, so callers can validate an authorized control before
// revoking any higher-level serving capability.
func (n *Node) ValidateLeaderTransferTarget(transferee uint64) error {
	if n == nil || n.raw == nil || transferee == raft.None || transferee == n.id ||
		raft.IsLocalMsgTarget(transferee) {
		return ErrInvalidTransferee
	}
	status := n.raw.ScalarStatus()
	if status.RaftState != raft.StateLeader {
		return ErrNotLeader
	}
	if status.LeadTransferee != raft.None && status.LeadTransferee != transferee {
		return ErrLeaderTransferPending
	}
	progress, found := n.Progress(transferee)
	if !found || progress.Learner {
		return ErrInvalidTransferee
	}
	return nil
}

// CheckLeaderTransferReady performs the read-only final readiness check used
// immediately before a transfer admission. It includes the election gate but
// does not reserve input or call RawNode.
func (n *Node) CheckLeaderTransferReady(transferee uint64) error {
	if err := n.ValidateLeaderTransferTarget(transferee); err != nil {
		return err
	}
	if n.phase != PhaseIdle || n.readyID != 0 || n.pendingInputCalls != 0 ||
		n.pendingInputUnits != 0 || n.pendingInputBytes != 0 || n.raw.HasReady() {
		return ErrReadyPending
	}
	return n.gateElection(ElectionTransfer)
}

// TransferLeader starts an explicit handoff to one configured voter. Nil means
// the request entered RawNode's bounded input window, not that the transferee
// has already become leader; callers must observe Status after draining Ready.
func (n *Node) TransferLeader(transferee uint64) error {
	if err := n.ValidateLeaderTransferTarget(transferee); err != nil {
		return err
	}
	if err := n.gateElection(ElectionTransfer); err != nil {
		return err
	}
	if err := n.admitProtocolInput("TransferLeader", 1, 0); err != nil {
		return err
	}
	n.raw.TransferLeader(transferee)
	n.observeCommitAdvancement()
	n.recordProtocolInput(1, 0)
	return nil
}

// AbortLeaderTransfer ends this leader's pending handoff so it proposes
// again. RawNode drops every proposal while a transfer is pending and aborts
// one on its own only after a full election timeout; the caller bounds the
// wait instead. A MsgTransferLeader naming the leader itself aborts the
// pending transfer and is then ignored as a transfer to self. It returns false,
// without input, when this Node is not a leader with a pending transfer.
func (n *Node) AbortLeaderTransfer() (bool, error) {
	if n == nil || n.raw == nil {
		return false, ErrNotLeader
	}
	status := n.raw.ScalarStatus()
	if status.RaftState != raft.StateLeader || status.LeadTransferee == raft.None {
		return false, nil
	}
	if err := n.admitProtocolInput("AbortLeaderTransfer", 1, 0); err != nil {
		return false, err
	}
	n.raw.TransferLeader(n.id)
	n.observeCommitAdvancement()
	n.recordProtocolInput(1, 0)
	if n.raw.ScalarStatus().LeadTransferee != raft.None {
		return false, ErrLeaderTransferPending
	}
	return true, nil
}

// Propose submits a normal entry. The payload is copied, behind the leader's
// entry stamp, before the core can retain it. An empty payload stays an empty,
// unstamped entry.
func (n *Node) Propose(data []byte) error {
	if err := n.admitProtocolInput("Propose", 1, int64(stampedEntryBound(len(data)))); err != nil {
		return err
	}
	if err := admitProposalBytes(len(data)); err != nil {
		return err
	}
	var framed []byte
	var stamp hlc.Timestamp
	if len(data) != 0 {
		var encoded EntryStamp
		stamp, encoded = n.stampNext()
		need := EntryStampSize(encoded) + len(data)
		if n.raw.RaftState() == raft.StateLeader && need <= len(n.proposeBuf) {
			framed = AppendEntryData(n.proposeBuf[:0], encoded, data)
		} else {
			framed = AppendEntryData(make([]byte, 0, need), encoded, data)
		}
	} else {
		// An unstamped append still counts toward the projection of the
		// current term, so the term must be observed first.
		n.stampPrepare()
		framed = append([]byte(nil), data...)
	}
	err := n.raw.Propose(framed)
	n.observeCommitAdvancement()
	if err == nil {
		n.stamps.appended(stamp, len(data) != 0)
		n.recordProtocolInput(1, int64(len(framed)))
	}
	return err
}

// ProposeBatch submits multiple independent normal entries through one local
// MsgProp. Each payload remains its own Raft log entry and settlement identity,
// while the leader emits one bounded AppendEntries batch instead of one append
// message per caller. Every payload is copied before the core can retain it.
func (n *Node) ProposeBatch(commands [][]byte) error {
	if len(commands) < 2 || len(commands) > MaxProposalBatchEntries {
		return fmt.Errorf("%w: proposal batch entries %d exceed bound", ErrAdmissionBound, len(commands))
	}
	total, bound := int64(0), int64(0)
	for _, data := range commands {
		if err := admitProposalBytes(len(data)); err != nil {
			return err
		}
		if int64(len(data)) > MaxProposalBatchBytes-total {
			return fmt.Errorf("%w: proposal batch bytes exceed %d", ErrAdmissionBound, MaxProposalBatchBytes)
		}
		total += int64(len(data))
		bound += int64(stampedEntryBound(len(data)))
	}
	if err := n.admitProtocolInput("ProposeBatch", len(commands), bound); err != nil {
		return err
	}
	// The batch is appended all-or-none at consecutive indexes, so each
	// entry is stamped over the projection its predecessor leaves.
	const maxProposeBatchBufCap = 64 << 10
	useScratch := n.raw.RaftState() == raft.StateLeader
	var (
		entries   []*pb.Entry
		entryVals []pb.Entry
		framedBuf []byte
	)
	if useScratch {
		if cap(n.proposeBatchEnts) < len(commands) {
			n.proposeBatchEnts = make([]pb.Entry, len(commands))
		} else {
			n.proposeBatchEnts = n.proposeBatchEnts[:len(commands)]
		}
		if cap(n.proposeBatchPtrs) < len(commands) {
			n.proposeBatchPtrs = make([]*pb.Entry, len(commands))
		} else {
			n.proposeBatchPtrs = n.proposeBatchPtrs[:len(commands)]
		}
		entryVals = n.proposeBatchEnts
		entries = n.proposeBatchPtrs
		needBuf := int(bound)
		if cap(n.proposeBatchBuf) < needBuf {
			n.proposeBatchBuf = make([]byte, 0, needBuf)
		}
		framedBuf = n.proposeBatchBuf[:0]
	} else {
		entryVals = make([]pb.Entry, len(commands))
		entries = make([]*pb.Entry, len(commands))
	}
	saved := n.stamps
	framedTotal := int64(0)
	for index, data := range commands {
		if len(data) == 0 {
			n.stampPrepare()
			entryVals[index] = pb.Entry{}
			entries[index] = &entryVals[index]
			n.stamps.appended(hlc.Timestamp{}, false)
			continue
		}
		stamp, encoded := n.stampNext()
		var framed []byte
		if useScratch {
			start := len(framedBuf)
			framedBuf = AppendEntryData(framedBuf, encoded, data)
			end := len(framedBuf)
			framed = framedBuf[start:end:end]
		} else {
			framed = AppendEntryData(make([]byte, 0, EntryStampSize(encoded)+len(data)), encoded, data)
		}
		entryVals[index] = pb.Entry{Data: framed}
		entries[index] = &entryVals[index]
		framedTotal += int64(len(framed))
		n.stamps.appended(stamp, true)
	}
	var err error
	if useScratch {
		n.proposeBatchBuf = framedBuf
		n.proposeBatchMsgType = pb.MsgProp
		n.proposeBatchFrom = n.id
		n.proposeBatchMsg = pb.Message{
			Type: &n.proposeBatchMsgType, From: &n.proposeBatchFrom, Entries: entries,
		}
		err = n.raw.Step(&n.proposeBatchMsg)
		n.proposeBatchMsg = pb.Message{}
		clear(entryVals)
		clear(entries)
		n.proposeBatchEnts = entryVals[:0]
		n.proposeBatchPtrs = entries[:0]
		if cap(n.proposeBatchBuf) > maxProposeBatchBufCap {
			n.proposeBatchBuf = nil
		} else {
			n.proposeBatchBuf = n.proposeBatchBuf[:0]
		}
	} else {
		err = n.raw.Step(&pb.Message{
			Type: pb.MsgProp.Enum(), From: new(n.id), Entries: entries,
		})
	}
	n.observeCommitAdvancement()
	if err == nil {
		n.recordProtocolInput(len(entries), framedTotal)
	} else {
		n.stamps = saved
	}
	return err
}

// ProposeConfChange submits one of the two supported Raft configuration entry
// forms. Automatic/implicit joint exit is rejected so every joint transition
// remains an explicit, model-visible command. This protocol adapter is not a
// membership authority: the topology layer must durably reject member-ID reuse
// and authorize every proposed identity before calling this method.
func (n *Node) ProposeConfChange(change pb.ConfChangeI) error {
	if err := n.requirePhase("ProposeConfChange", PhaseIdle); err != nil {
		return err
	}
	if err := n.validateConfChange(change); err != nil {
		return err
	}
	// Upstream silently rewrites a second/premature configuration proposal to
	// EntryNormal. Refuse unless the local Ready stream and durable log are
	// exactly caught up to the published predecessor, so nil always means that
	// the proposal was admitted as a configuration entry.
	if n.raw.HasReady() {
		return errors.Join(ErrReadyPending, ErrConfChangePending)
	}
	lastIndex, err := n.storageLastIndex()
	if err != nil {
		return fmt.Errorf("raftmodel: read last index before configuration proposal: %w", err)
	}
	if lastIndex != n.published.Applied || n.raw.ScalarStatus().Applied != n.published.Applied {
		return ErrConfChangePending
	}
	if _, err := n.preflightConfChange(change, n.published.Applied); err != nil {
		return err
	}
	_, encoded, err := pb.MarshalConfChange(change)
	if err != nil {
		return fmt.Errorf("raftmodel: encode configuration proposal: %w", err)
	}
	if err := admitProposalBytes(len(encoded)); err != nil {
		return fmt.Errorf("raftmodel: configuration proposal: %w", err)
	}
	if err := n.admitProtocolInput("ProposeConfChange", 1, int64(len(encoded))); err != nil {
		return err
	}
	n.stampPrepare()
	err = n.raw.ProposeConfChange(change)
	n.observeCommitAdvancement()
	if err == nil {
		n.stamps.appended(hlc.Timestamp{}, false)
		n.pendingConfChange = true
		n.recordProtocolInput(1, int64(len(encoded)))
	}
	return err
}

// stampedEntryBound is the largest entry a command of size bytes can become.
func stampedEntryBound(size int) int {
	if size == 0 {
		return 0
	}
	return size + MaxEntryStampBytes
}

func admitProposalBytes(size int) error {
	if size > MaxProposalCommandBytes {
		return fmt.Errorf("%w: proposal bytes %d exceed %d", ErrAdmissionBound, size, MaxProposalCommandBytes)
	}
	return nil
}

func (n *Node) admitProtocolInput(operation string, units int, inputBytes int64) error {
	if err := n.requirePhase(operation, PhaseIdle); err != nil {
		return err
	}
	if units <= 0 || units > MaxPendingInputUnits {
		return fmt.Errorf("%w: protocol input units %d exceed %d", ErrAdmissionBound, units, MaxPendingInputUnits)
	}
	if inputBytes < 0 || inputBytes > MaxPendingInputBytes {
		return fmt.Errorf("%w: protocol input bytes %d exceed %d", ErrAdmissionBound, inputBytes, MaxPendingInputBytes)
	}
	if n.raw.HasReady() && (!n.readyFromInput || n.pendingInputCalls >= MaxPendingInputCalls ||
		n.pendingInputUnits > MaxPendingInputUnits-units || n.pendingInputBytes > MaxPendingInputBytes-inputBytes) {
		return errors.Join(ErrReadyPending, ErrAdmissionBound)
	}
	// Close the construction-era proof before any caller-owned input reaches
	// RawNode. This remains monotone even when recordProtocolInput later clears
	// the bounded counters after a quiet input produces no Ready.
	n.closeElectionGatePristine()
	return nil
}

func (n *Node) recordProtocolInput(units int, inputBytes int64) {
	if !n.raw.HasReady() {
		n.readyFromInput = false
		n.pendingInputCalls = 0
		n.pendingInputUnits = 0
		n.pendingInputBytes = 0
		return
	}
	if n.readyFromInput {
		n.pendingInputCalls++
		n.pendingInputUnits += units
		n.pendingInputBytes += inputBytes
		return
	}
	n.readyFromInput = true
	n.pendingInputCalls = 1
	n.pendingInputUnits = units
	n.pendingInputBytes = inputBytes
}

func inboundReadyBytes(message *pb.Message) int64 {
	if message == nil {
		return 0
	}
	entries := message.GetEntries()
	snapshotBytes := len(message.GetSnapshot().GetData())
	if len(entries) > MaxMessageEntries || snapshotBytes > MaxSnapshotBytes {
		return MaxPendingInputBytes + 1
	}
	total := int64(snapshotBytes)
	for _, entry := range entries {
		size := int64(len(entry.GetData()))
		if size > MaxProposalBytes || total > MaxPendingInputBytes-size {
			return MaxPendingInputBytes + 1
		}
		total += size
	}
	return total
}
