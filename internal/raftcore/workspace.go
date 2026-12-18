package raft

import (
	"encoding/binary"
	pb "go.etcd.io/raft/v3/raftpb"
)

// One local request per readOnly epoch. Extra concurrent requests and
// forwarded reads follow the ordinary upstream path.
type localRead struct {
	msg     pb.Message
	kind    pb.MessageType
	entry   pb.Entry
	entries [1]*pb.Entry
	request readIndexRequest
	queue   [1]*readIndexRequest
}

func (rn *RawNode) startLocalRead(ctx []byte) bool {
	r := rn.raft
	ro := r.readOnly
	if r.state != StateLeader || ro.option != ReadOnlySafe || len(ro.unconfirmedReads) != 0 || len(r.pendingReadIndexMessages) != 0 {
		return false
	}
	if ro.local == nil {
		ro.local = new(localRead)
	}
	l := ro.local
	l.kind = pb.MsgReadIndex
	l.entry = pb.Entry{Data: ctx}
	l.entries[0] = &l.entry
	l.msg = pb.Message{Type: &l.kind, Entries: l.entries[:]}
	_ = r.Step(&l.msg)
	return true
}

// Heartbeats are borrowed by the pipelined runtime until their contents
// have been detached into the host outbox. Never overwrite a pending slot.
type heartbeat struct {
	msg                    pb.Message
	kind                   pb.MessageType
	from, to, term, commit uint64
	ctx                    [8]byte
	busy                   bool
}

func (r *raft) emitHeartbeat(kind pb.MessageType, to, commit uint64, ctx []byte) {
	var slot *heartbeat
	if r.recycle && !StateTraceDeployed {
		for i, h := range r.beats {
			if h == nil {
				h = new(heartbeat)
				r.beats[i] = h
			}
			if !h.busy {
				slot = h
				break
			}
		}
	}
	if slot == nil {
		slot = new(heartbeat)
	}
	h := slot
	h.busy = true
	h.from, h.to, h.term, h.kind = r.id, to, r.Term, kind
	h.msg = pb.Message{From: &h.from, To: &h.to, Term: &h.term, Type: &h.kind}
	if kind == pb.MsgHeartbeat {
		h.commit = commit
		h.msg.Commit = &h.commit
	}
	if len(ctx) == 8 {
		copy(h.ctx[:], ctx)
		h.msg.Context = h.ctx[:]
	} else {
		h.msg.Context = ctx
	}
	// Same immediate queue as send. Heartbeats never wait for persistence.
	if to == r.id {
		r.logger.Panicf("heartbeat to self")
	}
	r.msgs = append(r.msgs, &h.msg)
	traceSendMessage(r, &h.msg)
}

func (rn *RawNode) ReleaseHeartbeat(msg *pb.Message) {
	for _, h := range rn.raft.beats {
		if h != nil && &h.msg == msg {
			h.msg = pb.Message{}
			h.busy = false
			return
		}
	}
}

// ReleaseSlices releases only the Ready slice headers and element storage.
// The caller has transferred individual messages and read contexts.
func (rn *RawNode) ReleaseSlices(msgs []*pb.Message, reads []ReadState) {
	r := rn.raft
	if r.msgs == nil && cap(msgs) <= 8 {
		clear(msgs)
		r.msgs = msgs[:0]
	}
	if r.readStates == nil && cap(reads) <= 8 {
		clear(reads)
		r.readStates = reads[:0]
	}
}

func (ro *readOnly) position() []byte {
	if len(ro.unconfirmedReads) == 0 {
		return nil
	}
	binary.LittleEndian.PutUint64(ro.ctx[:], ro.confirmedReads+uint64(len(ro.unconfirmedReads)))
	return ro.ctx[:]
}
