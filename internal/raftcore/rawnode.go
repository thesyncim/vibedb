// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Adapted for VibeDB from etcd/raft v3.7.0. See docs/provenance.md.
package raft

import (
	upstream "go.etcd.io/raft/v3"

	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

// ErrStepLocalMsg is returned when try to step a local raft message
var ErrStepLocalMsg = upstream.ErrStepLocalMsg

// ErrStepPeerNotFound is returned when try to step a response message
// but there is no peer found in raft.trk for that node.
var ErrStepPeerNotFound = upstream.ErrStepPeerNotFound

// RawNode is a thread-unsafe Node.
// The methods of this struct correspond to the methods of Node and are described
// more fully there.
type RawNode struct {
	raft               *raft
	asyncStorageWrites bool

	// Mutable fields.
	prevSoftSt     *SoftState
	prevTerm       uint64
	prevVote       uint64
	prevCommit     uint64
	hardStateSlots [2]hardStateSlab
	hardStateIdx   uint8
	lastReadyMsgs  []*pb.Message
	stepsOnAdvance []*pb.Message
	proposeBox     proposeSlot
	appendRespBox  msgSlab
	applyRespBox   msgSlab
}

// NewRawNode instantiates a RawNode from the given configuration.
//
// See Bootstrap() for bootstrapping an initial state; this replaces the former
// 'peers' argument to this method (with identical behavior). However, It is
// recommended that instead of calling Bootstrap, applications bootstrap their
// state manually by setting up a Storage that has a first index > 1 and which
// stores the desired ConfState as its InitialState.
func NewRawNode(config *Config) (*RawNode, error) {
	r := newRaft(config)
	r.recycle = config.AsyncStorageWrites
	r.raftLog.unstable.syncReuse = !config.AsyncStorageWrites && !r.tracing()
	rn := &RawNode{
		raft: r,
	}
	rn.asyncStorageWrites = config.AsyncStorageWrites
	ss := r.softState()
	rn.prevSoftSt = &ss
	rn.prevTerm = r.Term
	rn.prevVote = r.Vote
	rn.prevCommit = r.raftLog.committed
	return rn, nil
}

func (rn *RawNode) nextHardState(r *raft) *pb.HardState {
	var slot *hardStateSlab
	if rn.asyncStorageWrites || r.tracing() {
		slot = new(hardStateSlab)
	} else {
		slot = &rn.hardStateSlots[rn.hardStateIdx&1]
	}
	return r.hardStateInto(slot)
}

// Tick advances the internal logical clock by a single tick.
func (rn *RawNode) Tick() {
	rn.raft.tick()
}

// Campaign causes this RawNode to transition to candidate state.
func (rn *RawNode) Campaign() error {
	return rn.raft.Step(&pb.Message{
		Type: pb.MsgHup.Enum(),
	})
}

// Propose proposes data be appended to the raft log.
func (rn *RawNode) Propose(data []byte) error {
	p := &rn.proposeBox
	p.from = rn.raft.id
	p.entry = pb.Entry{Data: data}
	p.entries[0] = &p.entry
	p.msg = pb.Message{
		Type:    &ptrMsgProp,
		From:    &p.from,
		Entries: p.entries[:],
	}
	return rn.raft.Step(&p.msg)
}

// ProposeConfChange proposes a config change. See (Node).ProposeConfChange for
// details.
func (rn *RawNode) ProposeConfChange(cc pb.ConfChangeI) error {
	m, err := confChangeToMsg(cc)
	if err != nil {
		return err
	}
	return rn.raft.Step(m)
}

// ApplyConfChange applies a config change to the local node. The app must call
// this when it applies a configuration change, except when it decides to reject
// the configuration change, in which case no call must take place.
func (rn *RawNode) ApplyConfChange(cc pb.ConfChangeI) *pb.ConfState {
	return rn.raft.applyConfChange(cc.AsV2())
}

// Step advances the state machine using the given message.
func (rn *RawNode) Step(m *pb.Message) error {
	// Ignore unexpected local messages receiving over network.
	if IsLocalMsg(m.GetType()) && !IsLocalMsgTarget(m.GetFrom()) {
		return ErrStepLocalMsg
	}
	if IsResponseMsg(m.GetType()) && !IsLocalMsgTarget(m.GetFrom()) && rn.raft.lookupProgress(m.GetFrom()) == nil {
		return ErrStepPeerNotFound
	}
	return rn.raft.Step(m)
}

// Ready returns the outstanding work that the application needs to handle. This
// includes appending and applying entries or a snapshot, updating the HardState,
// and sending messages. The returned Ready() *must* be handled and subsequently
// passed back via Advance().
func (rn *RawNode) Ready() Ready {
	rd := rn.readyWithoutAccept()
	rn.acceptReady(rd)
	return rd
}

// readyWithoutAccept returns a Ready. This is a read-only operation, i.e. there
// is no obligation that the Ready must be handled.
func (rn *RawNode) readyWithoutAccept() Ready {
	r := rn.raft

	rd := Ready{
		Entries:          r.raftLog.nextUnstableEnts(),
		CommittedEntries: r.raftLog.nextCommittedEnts(rn.applyUnstableEntries()),
		Messages:         r.msgs,
	}
	if softSt := r.softState(); softSt != *rn.prevSoftSt {
		// Allocate only when SoftState changes.
		escapingSoftSt := softSt
		rd.SoftState = &escapingSoftSt
	}
	if r.Term != rn.prevTerm || r.Vote != rn.prevVote || r.raftLog.committed != rn.prevCommit {
		rd.HardState = rn.nextHardState(r)
	}
	if r.raftLog.hasNextUnstableSnapshot() {
		rd.Snapshot = r.raftLog.nextUnstableSnapshot()
	}
	if len(r.readStates) != 0 {
		rd.ReadStates = r.readStates
	}
	rd.MustSync = len(rd.Entries) != 0 || r.Vote != rn.prevVote || r.Term != rn.prevTerm

	if rn.asyncStorageWrites {
		// If async storage writes are enabled, enqueue messages to
		// local storage threads, where applicable.
		if r.needStorageAppendMsg(rd) {
			m := r.newStorageAppendMsg(rd)
			rd.Messages = append(rd.Messages, m)
		}
		if needStorageApplyMsg(rd) {
			m := r.newStorageApplyMsg(rd)
			rd.Messages = append(rd.Messages, m)
		}
	} else {
		// If async storage writes are disabled, immediately enqueue
		// msgsAfterAppend to be sent out. The Ready struct contract
		// mandates that Messages cannot be sent until after Entries
		// are written to stable storage.
		for _, m := range r.msgsAfterAppend {
			if m.GetTo() != r.id {
				rd.Messages = append(rd.Messages, m)
			}
		}
	}

	return rd
}

// MustSync returns true if the hard state and count of Raft entries indicate
// that a synchronous write to persistent storage is required.
func MustSync(st, prevst *pb.HardState, entsnum int) bool {
	// Persistent state on all servers:
	// (Updated on stable storage before responding to RPCs)
	// currentTerm
	// votedFor
	// log entries[]
	return entsnum != 0 || st.GetVote() != prevst.GetVote() || st.GetTerm() != prevst.GetTerm()
}

func (r *raft) needStorageAppendMsg(rd Ready) bool {
	// Return true if log entries, hard state, or a snapshot need to be written
	// to stable storage. Also return true if any messages are contingent on all
	// prior MsgStorageAppend being processed.
	return len(rd.Entries) > 0 ||
		!IsEmptyHardState(rd.HardState) ||
		!IsEmptySnap(rd.Snapshot) ||
		len(r.msgsAfterAppend) > 0
}

func (r *raft) needStorageAppendRespMsg(rd Ready) bool {
	// Return true if raft needs to hear about stabilized entries or an applied
	// snapshot. See the comment in newStorageAppendRespMsg, which explains why
	// we check hasNextOrInProgressUnstableEnts instead of len(rd.Entries) > 0.
	return r.raftLog.hasNextOrInProgressUnstableEnts() ||
		!IsEmptySnap(rd.Snapshot)
}

// newStorageAppendMsg creates the message that should be sent to the local
// append thread to instruct it to append log entries, write an updated hard
// state, and apply a snapshot. The message also carries a set of responses
// that should be delivered after the rest of the message is processed. Used
// with AsyncStorageWrites.
func (r *raft) newStorageAppendMsg(rd Ready) *pb.Message {
	needResp := r.needStorageAppendRespMsg(rd)
	afterLen := len(r.msgsAfterAppend)
	r.msgsAfterAppendDetached = false
	if !needResp && afterLen == 0 {
		s := new(msgSlab)
		s.from = r.id
		s.msg = pb.Message{
			Type:    &ptrMsgStorageAppend,
			To:      &ptrLocalAppend,
			From:    &s.from,
			Entries: rd.Entries,
		}
		if !IsEmptyHardState(rd.HardState) {
			s.term = rd.GetTerm()
			s.vote = rd.GetVote()
			s.commit = rd.GetCommit()
			s.msg.Term = &s.term
			s.msg.Vote = &s.vote
			s.msg.Commit = &s.commit
		}
		if !IsEmptySnap(rd.Snapshot) {
			s.msg.Snapshot = rd.Snapshot
		}
		return &s.msg
	}
	slab := new(storageAppendSlab)
	s := &slab.append
	s.from = r.id
	s.msg = pb.Message{
		Type:    &ptrMsgStorageAppend,
		To:      &ptrLocalAppend,
		From:    &s.from,
		Entries: rd.Entries,
	}
	if !IsEmptyHardState(rd.HardState) {
		s.term = rd.GetTerm()
		s.vote = rd.GetVote()
		s.commit = rd.GetCommit()
		s.msg.Term = &s.term
		s.msg.Vote = &s.vote
		s.msg.Commit = &s.commit
	}
	if !IsEmptySnap(rd.Snapshot) {
		s.msg.Snapshot = rd.Snapshot
	}
	totalResps := afterLen
	if needResp {
		totalResps++
	}
	if totalResps <= len(slab.resps) {
		copy(slab.resps[:afterLen], r.msgsAfterAppend)
		if needResp {
			slab.resps[afterLen] = slab.resp.storageAppendResponse(r, rd)
		}
		s.msg.Responses = slab.resps[:totalResps:totalResps]
		if afterLen > 0 {
			r.msgsAfterAppendDetached = true
		}
	} else if needResp {
		resps := make([]*pb.Message, totalResps)
		copy(resps[:afterLen], r.msgsAfterAppend)
		resps[afterLen] = slab.resp.storageAppendResponse(r, rd)
		s.msg.Responses = resps
		r.msgsAfterAppendDetached = true
	} else {
		s.msg.Responses = r.msgsAfterAppend
	}
	return &s.msg
}

func (s *msgSlab) storageAppendResponse(r *raft, rd Ready) *pb.Message {
	s.to = r.id
	s.term = r.Term
	s.msg = pb.Message{
		Type: &ptrMsgStorageAppendResp,
		To:   &s.to,
		From: &ptrLocalAppend,
		Term: &s.term,
	}
	if r.raftLog.hasNextOrInProgressUnstableEnts() {
		last := r.raftLog.lastEntryID()
		s.index = last.index
		s.logTerm = last.term
		s.msg.Index = &s.index
		s.msg.LogTerm = &s.logTerm
	}
	if !IsEmptySnap(rd.Snapshot) {
		s.msg.Snapshot = rd.Snapshot
	}
	return &s.msg
}

func needStorageApplyMsg(rd Ready) bool     { return len(rd.CommittedEntries) > 0 }
func needStorageApplyRespMsg(rd Ready) bool { return needStorageApplyMsg(rd) }

func (r *raft) newStorageApplyMsg(rd Ready) *pb.Message {
	ents := rd.CommittedEntries
	slab := new(storageApplySlab)
	s := &slab.apply
	s.from = r.id
	slab.resps[0] = slab.resp.storageApplyResponse(r, ents)
	s.msg = pb.Message{
		Type:      &ptrMsgStorageApply,
		To:        &ptrLocalApply,
		From:      &s.from,
		Term:      &ptrZeroU64,
		Entries:   ents,
		Responses: slab.resps[:1:1],
	}
	return &s.msg
}

func (s *msgSlab) storageApplyResponse(r *raft, ents []*pb.Entry) *pb.Message {
	s.to = r.id
	s.msg = pb.Message{
		Type:    &ptrMsgStorageApplyResp,
		To:      &s.to,
		From:    &ptrLocalApply,
		Term:    &ptrZeroU64,
		Entries: ents,
	}
	return &s.msg
}

// acceptReady is called when the consumer of the RawNode has decided to go
// ahead and handle a Ready. Nothing must alter the state of the RawNode between
// this call and the prior call to Ready().
func (rn *RawNode) acceptReady(rd Ready) {
	if rd.SoftState != nil {
		rn.prevSoftSt = rd.SoftState
	}
	if !IsEmptyHardState(rd.HardState) {
		rn.prevTerm = rd.GetTerm()
		rn.prevVote = rd.GetVote()
		rn.prevCommit = rd.GetCommit()
		rn.hardStateIdx ^= 1
	}
	if len(rd.ReadStates) != 0 {
		rn.raft.readStates = nil
	}
	if !rn.asyncStorageWrites {
		if len(rn.stepsOnAdvance) != 0 {
			rn.raft.logger.Panicf("two accepted Ready structs without call to Advance")
		}
		for _, m := range rn.raft.msgsAfterAppend {
			if m.GetTo() == rn.raft.id {
				rn.stepsOnAdvance = append(rn.stepsOnAdvance, m)
			}
		}
		if rn.raft.needStorageAppendRespMsg(rd) {
			m := rn.appendRespBox.storageAppendResponse(rn.raft, rd)
			rn.stepsOnAdvance = append(rn.stepsOnAdvance, m)
		}
		if needStorageApplyRespMsg(rd) {
			m := rn.applyRespBox.storageApplyResponse(rn.raft, rd.CommittedEntries)
			rn.stepsOnAdvance = append(rn.stepsOnAdvance, m)
		}
	}
	rn.raft.msgs = nil
	if !rn.asyncStorageWrites {
		rn.lastReadyMsgs = rd.Messages
		clear(rn.raft.msgsAfterAppend)
		rn.raft.msgsAfterAppend = rn.raft.msgsAfterAppend[:0]
	} else if (rn.raft.msgsAfterAppendDetached || len(rn.raft.msgsAfterAppend) == 0) && cap(rn.raft.msgsAfterAppend) <= 8 {
		clear(rn.raft.msgsAfterAppend)
		rn.raft.msgsAfterAppend = rn.raft.msgsAfterAppend[:0]
		rn.raft.msgsAfterAppendDetached = false
	} else {
		rn.raft.msgsAfterAppend = nil
		rn.raft.msgsAfterAppendDetached = false
	}
	rn.raft.raftLog.acceptUnstable()
	if len(rd.CommittedEntries) > 0 {
		ents := rd.CommittedEntries
		index := ents[len(ents)-1].GetIndex()
		rn.raft.raftLog.acceptApplying(index, entsSize(ents), rn.applyUnstableEntries())
	}

	rn.raft.traceReady()
}

// applyUnstableEntries returns whether entries are allowed to be applied once
// they are known to be committed but before they have been written locally to
// stable storage.
func (rn *RawNode) applyUnstableEntries() bool {
	return !rn.asyncStorageWrites
}

// HasReady called when RawNode user need to check if any Ready pending.
func (rn *RawNode) HasReady() bool {
	// TODO(nvanbenschoten): order these cases in terms of cost and frequency.
	r := rn.raft
	if softSt := r.softState(); softSt != *rn.prevSoftSt {
		return true
	}
	if r.Term != rn.prevTerm || r.Vote != rn.prevVote || r.raftLog.committed != rn.prevCommit {
		return true
	}
	if r.raftLog.hasNextUnstableSnapshot() {
		return true
	}
	if len(r.msgs) > 0 || len(r.msgsAfterAppend) > 0 {
		return true
	}
	if r.raftLog.hasNextUnstableEnts() || r.raftLog.hasNextCommittedEnts(rn.applyUnstableEntries()) {
		return true
	}
	if len(r.readStates) != 0 {
		return true
	}
	return false
}

// Advance notifies the RawNode that the application has applied and saved progress in the
// last Ready results.
//
// NOTE: Advance must not be called when using AsyncStorageWrites. Response messages from
// the local append and apply threads take its place.
func (rn *RawNode) Advance(_ Ready) {
	// The actions performed by this function are encoded into stepsOnAdvance in
	// acceptReady. In earlier versions of this library, they were computed from
	// the provided Ready struct. Retain the unused parameter for compatibility.
	if rn.asyncStorageWrites {
		rn.raft.logger.Panicf("Advance must not be called when using AsyncStorageWrites")
	}
	for i, m := range rn.stepsOnAdvance {
		_ = rn.raft.Step(m)
		for j := range rn.raft.selfAckSlots {
			if m == &rn.raft.selfAckSlots[j].msg {
				rn.raft.selfAckSlots[j].msg = pb.Message{}
				rn.raft.selfAckSlots[j].busy = false
				break
			}
		}
		rn.stepsOnAdvance[i] = nil
	}
	rn.stepsOnAdvance = rn.stepsOnAdvance[:0]
	if msgs := rn.lastReadyMsgs; msgs != nil {
		if rn.raft.syncMsgBusy != 0 {
			for _, m := range msgs {
				rn.raft.releaseSyncMsg(m)
			}
		}
		if rn.raft.msgs == nil && cap(msgs) <= 8 {
			clear(msgs)
			rn.raft.msgs = msgs[:0]
		}
		rn.lastReadyMsgs = nil
	}
	if rn.raft.raftLog.unstable.syncReuse {
		rn.raft.raftLog.unstable.releaseSyncBase()
	}
}

// Status returns the current status of the given group. This allocates, see
// BasicStatus and WithProgress for allocation-friendlier choices.
func (rn *RawNode) Status() Status {
	status := rn.raft.status()
	return status
}

// BasicStatus returns a BasicStatus. Notably this does not contain the
// Progress map; see WithProgress for an allocation-free way to inspect it.
func (rn *RawNode) BasicStatus() BasicStatus {
	return rn.raft.basicStatus()
}

// ScalarStatus holds the fixed-width fields of BasicStatus without allocating
// a pb.HardState on the heap.
type ScalarStatus struct {
	Term           uint64
	Commit         uint64
	Lead           uint64
	Applied        uint64
	LeadTransferee uint64
	RaftState      StateType
}

// ScalarStatus returns the fixed-width fields of BasicStatus without allocating.
func (rn *RawNode) ScalarStatus() ScalarStatus {
	r := rn.raft
	return ScalarStatus{
		Term:           r.Term,
		Commit:         r.raftLog.committed,
		Lead:           r.lead,
		Applied:        r.raftLog.applied,
		LeadTransferee: r.leadTransferee,
		RaftState:      r.state,
	}
}

// TermAndState returns the current term and Raft role without allocating.
func (rn *RawNode) TermAndState() (uint64, StateType) {
	return rn.raft.Term, rn.raft.state
}

// Term returns the current Raft term without allocating.
func (rn *RawNode) Term() uint64 { return rn.raft.Term }

// RaftState returns the current Raft role without allocating.
func (rn *RawNode) RaftState() StateType { return rn.raft.state }

// CommitIndex returns the current Raft commit index without allocating.
func (rn *RawNode) CommitIndex() uint64 { return rn.raft.raftLog.committed }

// ProgressType indicates the type of replica a Progress corresponds to.
type ProgressType = upstream.ProgressType

const (
	// ProgressTypePeer accompanies a Progress for a regular peer replica.
	ProgressTypePeer ProgressType = iota
	// ProgressTypeLearner accompanies a Progress for a learner replica.
	ProgressTypeLearner
)

// WithProgress is a helper to introspect the Progress for this node and its
// peers.
func (rn *RawNode) WithProgress(visitor func(id uint64, typ ProgressType, pr tracker.Progress)) {
	rn.raft.trk.Visit(func(id uint64, pr *tracker.Progress) {
		typ := ProgressTypePeer
		if pr.IsLearner {
			typ = ProgressTypeLearner
		}
		p := *pr
		p.Inflights = nil
		visitor(id, typ, p)
	})
}

// ReportUnreachable reports the given node is not reachable for the last send.
func (rn *RawNode) ReportUnreachable(id uint64) {
	_ = rn.raft.Step(&pb.Message{Type: pb.MsgUnreachable.Enum(), From: new(id)})
}

// ReportSnapshot reports the status of the sent snapshot.
func (rn *RawNode) ReportSnapshot(id uint64, status SnapshotStatus) {
	rej := status == SnapshotFailure

	_ = rn.raft.Step(&pb.Message{Type: pb.MsgSnapStatus.Enum(), From: new(id), Reject: new(rej)})
}

// TransferLeader tries to transfer leadership to the given transferee.
func (rn *RawNode) TransferLeader(transferee uint64) {
	_ = rn.raft.Step(&pb.Message{Type: pb.MsgTransferLeader.Enum(), From: new(transferee)})
}

// ForgetLeader forgets a follower's current leader, changing it to None.
// See (Node).ForgetLeader for details.
func (rn *RawNode) ForgetLeader() error {
	return rn.raft.Step(&pb.Message{Type: pb.MsgForgetLeader.Enum()})
}

// ReadIndex requests a read state. The read state will be set in ready.
// Read State has a read index. Once the application advances further than the read
// index, any linearizable read requests issued before the read request can be
// processed safely. The read state will have the same rctx attached.
func (rn *RawNode) ReadIndex(rctx []byte) {
	if rn.startLocalRead(rctx) {
		return
	}
	_ = rn.raft.Step(&pb.Message{Type: pb.MsgReadIndex.Enum(), Entries: []*pb.Entry{{Data: rctx}}})
}
