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
	"google.golang.org/protobuf/proto"

	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

// send schedules persisting state to a stable storage and AFTER that
// sending the message (as part of next Ready message processing).
func (r *raft) send(m *pb.Message) {
	if m.GetFrom() == None {
		m.From = new(r.id)
	}
	mt := m.GetType()
	if mt == pb.MsgVote || mt == pb.MsgVoteResp || mt == pb.MsgPreVote || mt == pb.MsgPreVoteResp {
		if m.GetTerm() == 0 {
			// All {pre-,}campaign messages need to have the term set when
			// sending.
			// - MsgVote: m.Term is the term the node is campaigning for,
			//   non-zero as we increment the term when campaigning.
			// - MsgVoteResp: m.Term is the new r.Term if the MsgVote was
			//   granted, non-zero for the same reason MsgVote is
			// - MsgPreVote: m.Term is the term the node will campaign,
			//   non-zero as we use m.Term to indicate the next term we'll be
			//   campaigning for
			// - MsgPreVoteResp: m.Term is the term received in the original
			//   MsgPreVote if the pre-vote was granted, non-zero for the
			//   same reasons MsgPreVote is
			r.logger.Panicf("term should be set when sending %s", mt)
		}
	} else {
		if m.GetTerm() != 0 {
			r.logger.Panicf("term should not be set when sending %s (was %d)", mt, m.GetTerm())
		}
		// do not attach term to MsgProp, MsgReadIndex
		// proposals are a way to forward to the leader and
		// should be treated as local message.
		// MsgReadIndex is also forwarded to leader.
		if mt != pb.MsgProp && mt != pb.MsgReadIndex {
			m.Term = new(r.Term)
		}
	}
	if mt == pb.MsgAppResp || mt == pb.MsgVoteResp || mt == pb.MsgPreVoteResp {
		// If async storage writes are enabled, messages added to the msgs slice
		// are allowed to be sent out before unstable state (e.g. log entry
		// writes and election votes) have been durably synced to the local
		// disk.
		//
		// For most message types, this is not an issue. However, response
		// messages that relate to "voting" on either leader election or log
		// appends require durability before they can be sent. It would be
		// incorrect to publish a vote in an election before that vote has been
		// synced to stable storage locally. Similarly, it would be incorrect to
		// acknowledge a log append to the leader before that entry has been
		// synced to stable storage locally.
		//
		// Per the Raft thesis, section 3.8 Persisted state and server restarts:
		//
		// > Raft servers must persist enough information to stable storage to
		// > survive server restarts safely. In particular, each server persists
		// > its current term and vote; this is necessary to prevent the server
		// > from voting twice in the same term or replacing log entries from a
		// > newer leader with those from a deposed leader. Each server also
		// > persists new log entries before they are counted towards the entries’
		// > commitment; this prevents committed entries from being lost or
		// > “uncommitted” when servers restart
		//
		// To enforce this durability requirement, these response messages are
		// queued to be sent out as soon as the current collection of unstable
		// state (the state that the response message was predicated upon) has
		// been durably persisted. This unstable state may have already been
		// passed to a Ready struct whose persistence is in progress or may be
		// waiting for the next Ready struct to begin being written to Storage.
		// These messages must wait for all of this state to be durable before
		// being published.
		//
		// Rejected responses (m.Reject == true) present an interesting case
		// where the durability requirement is less unambiguous. A rejection may
		// be predicated upon unstable state. For instance, a node may reject a
		// vote for one peer because it has already begun syncing its vote for
		// another peer. Or it may reject a vote from one peer because it has
		// unstable log entries that indicate that the peer is behind on its
		// log. In these cases, it is likely safe to send out the rejection
		// response immediately without compromising safety in the presence of a
		// server restart. However, because these rejections are rare and
		// because the safety of such behavior has not been formally verified,
		// we err on the side of safety and omit a `&& !m.Reject` condition
		// above.
		r.msgsAfterAppend = append(r.msgsAfterAppend, m)
		traceSendMessage(r, m)
	} else {
		if m.GetTo() == r.id {
			r.logger.Panicf("message should not be self-addressed when sending %s", mt)
		}
		r.msgs = append(r.msgs, m)
		traceSendMessage(r, m)
	}
}

// sendAppend sends an append RPC with new entries (if any) and the
// current commit index to the given peer.
func (r *raft) sendAppend(to uint64) {
	r.maybeSendAppend(to, true)
}

func (r *raft) sendAppendWithProgress(to uint64, pr *tracker.Progress) {
	r.maybeSendAppendWithProgress(to, pr, true)
}

// maybeSendAppend sends an append RPC with new entries to the given peer,
// if necessary. Returns true if a message was sent. The sendIfEmpty
// argument controls whether messages with no entries will be sent
// ("empty" messages are useful to convey updated Commit indexes, but
// are undesirable when we're sending multiple messages in a batch).
//
// TODO(pav-kv): make invocation of maybeSendAppend stateless. The Progress
// struct contains all the state necessary for deciding whether to send a
// message.
func (r *raft) maybeSendAppend(to uint64, sendIfEmpty bool) bool {
	return r.maybeSendAppendWithProgress(to, r.lookupProgress(to), sendIfEmpty)
}

func (r *raft) maybeSendAppendWithProgress(to uint64, pr *tracker.Progress, sendIfEmpty bool) bool {
	if pr == nil || pr.IsPaused() {
		return false
	}

	prevIndex := pr.Next - 1
	prevTerm, err := r.raftLog.term(prevIndex)
	if err != nil {
		// The log probably got truncated at >= pr.Next, so we can't catch up the
		// follower log anymore. Send a snapshot instead.
		return r.maybeSendSnapshot(to, pr)
	}

	var ents []*pb.Entry
	// In a throttled StateReplicate only send empty MsgApp, to ensure progress.
	// Otherwise, if we had a full Inflights and all inflight messages were in
	// fact dropped, replication to that follower would stall. Instead, an empty
	// MsgApp will eventually reach the follower (heartbeats responses prompt the
	// leader to send an append), allowing it to be acked or rejected, both of
	// which will clear out Inflights.
	if pr.State != tracker.StateReplicate || !pr.Inflights.Full() {
		ents, err = r.raftLog.entries(pr.Next, r.maxMsgSize)
	}
	if len(ents) == 0 && !sendIfEmpty {
		return false
	}
	// TODO(pav-kv): move this check up to where err is returned.
	if err != nil { // send a snapshot if we failed to get the entries
		return r.maybeSendSnapshot(to, pr)
	}

	// Send the actual MsgApp otherwise, and update the progress accordingly.
	s := r.allocSyncMsgSlab()
	s.from = r.id
	s.to = to
	s.term = r.Term
	s.index = prevIndex
	s.logTerm = prevTerm
	s.commit = r.raftLog.committed
	s.msg = pb.Message{
		From:    &s.from,
		To:      &s.to,
		Term:    &s.term,
		Type:    &ptrMsgApp,
		Index:   &s.index,
		LogTerm: &s.logTerm,
		Entries: ents,
		Commit:  &s.commit,
	}
	if to == r.id {
		r.logger.Panicf("message to self")
	}
	r.msgs = append(r.msgs, &s.msg)
	traceSendMessage(r, &s.msg)
	pr.SentEntries(len(ents), uint64(payloadsSize(ents)))
	pr.SentCommit(r.raftLog.committed)
	return true
}

// maybeSendSnapshot fetches a snapshot from Storage, and sends it to the given
// node. Returns true iff the snapshot message has been emitted successfully.
func (r *raft) maybeSendSnapshot(to uint64, pr *tracker.Progress) bool {
	if !pr.RecentActive {
		r.logger.Debugf("ignore sending snapshot to %x since it is not recently active", to)
		return false
	}

	snapshot, err := r.raftLog.snapshot()
	if err != nil {
		if err == ErrSnapshotTemporarilyUnavailable {
			r.logger.Debugf("%x failed to send snapshot to %x because snapshot is temporarily unavailable", r.id, to)
			return false
		}
		panic(err) // TODO(bdarnell)
	}
	if IsEmptySnap(snapshot) {
		panic("need non-empty snapshot")
	}
	sindex, sterm := snapshot.GetMetadata().GetIndex(), snapshot.GetMetadata().GetTerm()
	r.logger.Debugf("%x [firstindex: %d, commit: %d] sent snapshot[index: %d, term: %d] to %x [%s]",
		r.id, r.raftLog.firstIndex(), r.raftLog.committed, sindex, sterm, to, pr)
	pr.BecomeSnapshot(sindex)
	r.logger.Debugf("%x paused sending replication messages to %x [%s]", r.id, to, pr)

	r.send(&pb.Message{To: new(to), Type: pb.MsgSnap.Enum(), Snapshot: snapshot})
	return true
}

// sendHeartbeat sends a heartbeat RPC to the given peer.
func (r *raft) sendHeartbeat(to uint64, ctx []byte) {
	r.sendHeartbeatWithProgress(to, r.lookupProgress(to), ctx)
}

func (r *raft) sendHeartbeatWithProgress(to uint64, pr *tracker.Progress, ctx []byte) {
	if pr == nil {
		return
	}
	// Attach the commit as min(to.matched, r.committed).
	// When the leader sends out heartbeat message,
	// the receiver(follower) might not be matched with the leader
	// or it might not have all the committed entries.
	// The leader MUST NOT forward the follower's commit to
	// an unmatched index.
	commit := min(pr.Match, r.raftLog.committed)
	r.emitHeartbeat(pb.MsgHeartbeat, to, commit, ctx)
	pr.SentCommit(commit)
}

// bcastAppend sends RPC, with entries to all peers that are not up-to-date
// according to the progress recorded in r.trk.
func (r *raft) bcastAppend() {
	if r.fastPeerCount != 0 {
		for i := range r.fastPeerCount {
			if s := r.fastPeers[i]; s.id != r.id {
				r.maybeSendAppendWithProgress(s.id, s.pr, true)
			}
		}
		return
	}
	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		if id == r.id {
			return
		}
		r.maybeSendAppendWithProgress(id, pr, true)
	})
}

// bcastHeartbeat sends RPC, without entries to all the peers.
func (r *raft) bcastHeartbeat() {
	r.bcastHeartbeatWithCtx(r.readOnly.position())
}

func (r *raft) bcastHeartbeatWithCtx(ctx []byte) {
	if r.fastPeerCount != 0 {
		for i := range r.fastPeerCount {
			if s := r.fastPeers[i]; s.id != r.id {
				r.sendHeartbeatWithProgress(s.id, s.pr, ctx)
			}
		}
		return
	}
	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		if id == r.id {
			return
		}
		r.sendHeartbeatWithProgress(id, pr, ctx)
	})
}

func (r *raft) appendSelfAck(li uint64) {
	var s *msgSlab
	if !r.recycle && !StateTraceDeployed {
		for i := range r.selfAckSlots {
			if !r.selfAckSlots[i].busy {
				s = &r.selfAckSlots[i]
				s.busy = true
				break
			}
		}
	}
	if s == nil {
		s = new(msgSlab)
	}
	s.from = r.id
	s.to = r.id
	s.index = li
	s.term = r.Term
	s.msg = pb.Message{From: &s.from, To: &s.to, Type: &ptrMsgAppResp, Index: &s.index, Term: &s.term}
	r.msgsAfterAppend = append(r.msgsAfterAppend, &s.msg)
	traceSendMessage(r, &s.msg)
}

func (r *raft) appendEntry(es ...*pb.Entry) (accepted bool) {
	if len(es) == 0 {
		return true
	}
	li := r.raftLog.lastIndex()
	if len(es) == 1 {
		if !r.increaseUncommittedSizeOne(es[0]) {
			r.logger.Warningf(
				"%x appending new entries to log would exceed uncommitted entry size limit; dropping proposal",
				r.id,
			)
			return false
		}
		c := cloneEntryDirect(es[0], r.Term, li+1)
		if c == nil {
			c = proto.Clone(es[0]).(*pb.Entry)
			c.Term = new(r.Term)
			c.Index = new(li + 1)
		}
		if StateTraceDeployed {
			traceReplicate(r, c)
		}
		li = r.raftLog.appendOne(c)
		r.appendSelfAck(li)
		return true
	}
	// Track the size of this uncommitted proposal before allocating/cloning.
	if !r.increaseUncommittedSize(es) {
		r.logger.Warningf(
			"%x appending new entries to log would exceed uncommitted entry size limit; dropping proposal",
			r.id,
		)
		// Drop the proposal.
		return false
	}
	cloned := make([]*pb.Entry, len(es))
	for i := range es {
		if c := cloneEntryDirect(es[i], r.Term, li+1+uint64(i)); c != nil {
			cloned[i] = c
			continue
		}
		cloned[i] = proto.Clone(es[i]).(*pb.Entry)
		cloned[i].Term = new(r.Term)
		cloned[i].Index = new(li + 1 + uint64(i))
	}

	traceReplicate(r, cloned...)

	// use latest "last" index after truncate/append
	li = r.raftLog.append(cloned...)
	// The leader needs to self-ack the entries just appended once they have
	// been durably persisted (since it doesn't send an MsgApp to itself). This
	// response message will be added to msgsAfterAppend and delivered back to
	// this node after these entries have been written to stable storage.
	r.appendSelfAck(li)
	return true
}

func (r *raft) sendTimeoutNow(to uint64) {
	r.send(&pb.Message{To: new(to), Type: pb.MsgTimeoutNow.Enum()})
}

func (r *raft) abortLeaderTransfer() {
	r.leadTransferee = None
}

// increaseUncommittedSizeOne computes the size of the proposed entry and
// determines whether it would push leader over its maxUncommittedSize limit.
// Empty payloads are never refused.
func (r *raft) increaseUncommittedSizeOne(e *pb.Entry) bool {
	s := payloadSize(e)
	if r.uncommittedSize > 0 && s > 0 && (s > r.maxUncommittedSize || r.uncommittedSize > r.maxUncommittedSize-s) {
		return false
	}
	r.uncommittedSize += s
	return true
}

func (r *raft) increaseUncommittedSize(ents []*pb.Entry) bool {
	s := payloadsSize(ents)
	if r.uncommittedSize > 0 && s > 0 && (s > r.maxUncommittedSize || r.uncommittedSize > r.maxUncommittedSize-s) {
		// If the uncommitted tail of the Raft log is empty, allow any size
		// proposal. Otherwise, limit the size of the uncommitted tail of the
		// log and drop any proposal that would push the size over the limit.
		// Note the added requirement s>0 which is used to make sure that
		// appending single empty entries to the log always succeeds, used both
		// for replicating a new leader's initial empty entry, and for
		// auto-leaving joint configurations.
		return false
	}
	r.uncommittedSize += s
	return true
}

// reduceUncommittedSize accounts for the newly committed entries by decreasing
// the uncommitted entry size limit.
func (r *raft) reduceUncommittedSize(s entryPayloadSize) {
	if s > r.uncommittedSize {
		// uncommittedSize may underestimate the size of the uncommitted Raft
		// log tail but will never overestimate it. Saturate at 0 instead of
		// allowing overflow.
		r.uncommittedSize = 0
	} else {
		r.uncommittedSize -= s
	}
}
