package raft

import (
	"encoding/binary"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Immutable enum pointers shared across messages to avoid per-message .Enum()
// heap allocations. Callers must never mutate the pointees.
var (
	ptrMsgProp              = pb.MsgProp
	ptrMsgApp               = pb.MsgApp
	ptrMsgAppResp           = pb.MsgAppResp
	ptrMsgStorageAppend     = pb.MsgStorageAppend
	ptrMsgStorageAppendResp = pb.MsgStorageAppendResp
	ptrMsgStorageApply      = pb.MsgStorageApply
	ptrMsgStorageApplyResp  = pb.MsgStorageApplyResp

	ptrEntryNormal = pb.EntryNormal
	ptrZeroU64     = uint64(0)
	ptrLocalAppend = LocalAppendThread
	ptrLocalApply  = LocalApplyThread
)

// msgSlab co-locates a pb.Message with its scalar pointer targets so building
// a Raft message performs at most one heap allocation (or zero when recycled).
type msgSlab struct {
	msg        pb.Message
	from       uint64
	to         uint64
	term       uint64
	index      uint64
	logTerm    uint64
	commit     uint64
	vote       uint64
	rejectHint uint64
	reject     bool
	busy       bool
}

type entrySlab struct {
	entry pb.Entry
	term  uint64
	index uint64
	typ   pb.EntryType
}

// entryInlineSlab co-locates entry metadata and small payloads (<= 64 bytes)
// in one allocation. Pointer-free fields sit after entry so GC scanning stops
// at the end of pb.Entry's pointer fields.
type entryInlineSlab struct {
	entrySlab
	data [64]byte
}

type entryBatchSlab4 struct {
	ptrs  [4]*pb.Entry
	slabs [4]entrySlab
}

type entryBatchSlab8 struct {
	ptrs  [8]*pb.Entry
	slabs [8]entrySlab
}

type storageAppendSlab struct {
	append msgSlab
	resp   msgSlab
	resps  [2]*pb.Message
}

type storageApplySlab struct {
	apply msgSlab
	resp  msgSlab
	resps [1]*pb.Message
}

type hardStateSlab struct {
	hs     pb.HardState
	term   uint64
	vote   uint64
	commit uint64
}

type proposeSlot struct {
	msg     pb.Message
	from    uint64
	entry   pb.Entry
	entries [1]*pb.Entry
}

func cloneEntryDirect(src *pb.Entry, term, index uint64) *pb.Entry {
	if src == nil || len(src.ProtoReflect().GetUnknown()) != 0 {
		return nil
	}
	var s *entrySlab
	if n := len(src.Data); n > 0 && n <= len(entryInlineSlab{}.data) {
		inline := new(entryInlineSlab)
		s = &inline.entrySlab
		copy(inline.data[:n], src.Data)
		s.entry.Data = inline.data[:n:n]
	} else {
		s = new(entrySlab)
		if src.Data != nil {
			data := make([]byte, n)
			copy(data, src.Data)
			s.entry.Data = data
		}
	}
	s.term = term
	s.index = index
	s.entry.Term = &s.term
	s.entry.Index = &s.index
	if src.Type != nil {
		if *src.Type == pb.EntryNormal {
			s.entry.Type = &ptrEntryNormal
		} else {
			s.typ = *src.Type
			s.entry.Type = &s.typ
		}
	}
	return &s.entry
}

func cloneEntriesDirect(es []*pb.Entry, term, firstIndex uint64) ([]*pb.Entry, bool) {
	totalData := 0
	for _, src := range es {
		if src == nil || len(src.ProtoReflect().GetUnknown()) != 0 {
			return nil, false
		}
		totalData += len(src.Data)
	}
	var dataArena []byte
	if totalData > 0 {
		dataArena = make([]byte, totalData)
	}
	n := len(es)
	var (
		cloned []*pb.Entry
		slabs  []entrySlab
	)
	switch {
	case n <= 4:
		var batch entryBatchSlab4
		cloned = batch.ptrs[:n:n]
		slabs = batch.slabs[:n]
	case n <= 8:
		var batch entryBatchSlab8
		cloned = batch.ptrs[:n:n]
		slabs = batch.slabs[:n]
	default:
		cloned = make([]*pb.Entry, n)
		slabs = make([]entrySlab, n)
	}
	off := 0
	for i, src := range es {
		s := &slabs[i]
		if src.Data != nil {
			if len(src.Data) == 0 {
				s.entry.Data = []byte{}
			} else {
				m := copy(dataArena[off:off+len(src.Data)], src.Data)
				s.entry.Data = dataArena[off : off+m : off+m]
				off += m
			}
		}
		s.term = term
		s.index = firstIndex + uint64(i)
		s.entry.Term = &s.term
		s.entry.Index = &s.index
		if src.Type != nil {
			if *src.Type == pb.EntryNormal {
				s.entry.Type = &ptrEntryNormal
			} else {
				s.typ = *src.Type
				s.entry.Type = &s.typ
			}
		}
		cloned[i] = &s.entry
	}
	return cloned, true
}

// Tracing can retain messages beyond Ready. With no logger installed the
// normal workspace lifetime also applies in a tracing-enabled build.
func (r *raft) tracing() bool {
	return StateTraceDeployed && r.traceLogger != nil
}

func (r *raft) allocSyncMsgSlab() *msgSlab {
	if !r.recycle && !r.tracing() && r.syncMsgBusy != (1<<len(r.syncMsgSlots))-1 {
		for i := range r.syncMsgSlots {
			bit := uint8(1) << i
			if r.syncMsgBusy&bit == 0 {
				r.syncMsgBusy |= bit
				return &r.syncMsgSlots[i]
			}
		}
	}
	return new(msgSlab)
}

func (r *raft) releaseSyncMsg(m *pb.Message) {
	if r.syncMsgBusy == 0 {
		return
	}
	for i := range r.syncMsgSlots {
		bit := uint8(1) << i
		if r.syncMsgBusy&bit != 0 && m == &r.syncMsgSlots[i].msg {
			// Clear only external reference fields; writers overwrite all scalar
			// pointers they expose on next allocation, avoiding a ~184B memclr.
			sm := &r.syncMsgSlots[i].msg
			sm.Entries = nil
			sm.Context = nil
			sm.Responses = nil
			sm.Snapshot = nil
			r.syncMsgBusy &^= bit
			return
		}
	}
}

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
	if r.recycle && !r.tracing() {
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
	h.msg.From = &h.from
	h.msg.To = &h.to
	h.msg.Term = &h.term
	h.msg.Type = &h.kind
	if kind == pb.MsgHeartbeat {
		h.commit = commit
		h.msg.Commit = &h.commit
	} else {
		h.msg.Commit = nil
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
	r.traceSendMessage(&h.msg)
}

func (rn *RawNode) ReleaseHeartbeat(msg *pb.Message) {
	for _, h := range rn.raft.beats {
		if h != nil && &h.msg == msg {
			h.msg.Context = nil
			h.busy = false
			return
		}
	}
}

// ReleaseSlices releases only the Ready slice headers and element storage.
// The caller has transferred individual messages and read contexts.
func (rn *RawNode) ReleaseSlices(msgs []*pb.Message, reads []ReadState) {
	r := rn.raft
	if msgs != nil && r.msgs == nil && cap(msgs) <= 8 {
		for i := range msgs {
			msgs[i] = nil
		}
		r.msgs = msgs[:0]
	}
	if reads != nil && r.readStates == nil && cap(reads) <= 8 {
		for i := range reads {
			reads[i] = ReadState{}
		}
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
