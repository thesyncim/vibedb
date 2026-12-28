package raftmodel

import (
	"slices"
	"sync/atomic"

	pb "go.etcd.io/raft/v3/raftpb"
)

type clonedMessageSlab struct {
	msg        pb.Message
	msgType    pb.MessageType
	to         uint64
	from       uint64
	term       uint64
	logTerm    uint64
	index      uint64
	commit     uint64
	vote       uint64
	reject     bool
	rejectHint uint64
	readIndex  [8]byte
}

type clonedEntrySlab struct {
	entry     pb.Entry
	term      uint64
	index     uint64
	entryType pb.EntryType
}

// CloneMessage returns a deep, detached copy of src without protobuf reflection.
// Scalar pointer fields are co-located in a single slab allocation, and entry
// headers/slices are co-located for common batch sizes.
func CloneMessage(src *pb.Message) *pb.Message {
	if src == nil {
		return nil
	}
	n := len(src.Entries)
	if n == 0 {
		return cloneInto(new(clonedMessageSlab), src, nil, nil, nil)
	}
	totalData := 0
	for _, e := range src.Entries {
		if e != nil {
			totalData += len(e.Data)
		}
	}
	switch {
	case n == 1:
		if totalData > 0 && totalData <= 64 {
			var slab struct {
				msg     clonedMessageSlab
				entries [1]*pb.Entry
				slabs   [1]clonedEntrySlab
				data    [64]byte
			}
			return cloneInto(&slab.msg, src, slab.entries[:], slab.slabs[:], slab.data[:totalData])
		}
		var slab struct {
			msg     clonedMessageSlab
			entries [1]*pb.Entry
			slabs   [1]clonedEntrySlab
		}
		return cloneInto(&slab.msg, src, slab.entries[:], slab.slabs[:], nil)
	case n <= 4:
		var slab struct {
			msg     clonedMessageSlab
			entries [4]*pb.Entry
			slabs   [4]clonedEntrySlab
		}
		return cloneInto(&slab.msg, src, slab.entries[:n], slab.slabs[:n], nil)
	case n <= 8:
		var slab struct {
			msg     clonedMessageSlab
			entries [8]*pb.Entry
			slabs   [8]clonedEntrySlab
		}
		return cloneInto(&slab.msg, src, slab.entries[:n], slab.slabs[:n], nil)
	default:
		return cloneInto(new(clonedMessageSlab), src, nil, nil, nil)
	}
}

// HeartbeatSlot holds one detached message between the host and the
// transport. Only the sender may release it, once Send has copied the data.
type HeartbeatSlot struct {
	busy atomic.Bool
	slab clonedMessageSlab
}

func (s *HeartbeatSlot) TryClone(src *pb.Message) *pb.Message {
	if !s.busy.CompareAndSwap(false, true) {
		return nil
	}
	return cloneInto(&s.slab, src, nil, nil, nil)
}
func (s *HeartbeatSlot) Release() {
	s.slab.msg = pb.Message{}
	s.busy.Store(false)
}

func cloneInto(slab *clonedMessageSlab, src *pb.Message, entries []*pb.Entry, entrySlabs []clonedEntrySlab, dataArena []byte) *pb.Message {
	dst := &slab.msg
	if src.Type != nil {
		slab.msgType = *src.Type
		dst.Type = &slab.msgType
	}
	if src.To != nil {
		slab.to = *src.To
		dst.To = &slab.to
	}
	if src.From != nil {
		slab.from = *src.From
		dst.From = &slab.from
	}
	if src.Term != nil {
		slab.term = *src.Term
		dst.Term = &slab.term
	}
	if src.LogTerm != nil {
		slab.logTerm = *src.LogTerm
		dst.LogTerm = &slab.logTerm
	}
	if src.Index != nil {
		slab.index = *src.Index
		dst.Index = &slab.index
	}
	if src.Commit != nil {
		slab.commit = *src.Commit
		dst.Commit = &slab.commit
	}
	if src.Vote != nil {
		slab.vote = *src.Vote
		dst.Vote = &slab.vote
	}
	if src.Reject != nil {
		slab.reject = *src.Reject
		dst.Reject = &slab.reject
	}
	if src.RejectHint != nil {
		slab.rejectHint = *src.RejectHint
		dst.RejectHint = &slab.rejectHint
	}
	// etcd/raft v3.7 sends the ReadIndex position as a uint64.
	if len(src.Context) == len(slab.readIndex) {
		copy(slab.readIndex[:], src.Context)
		dst.Context = slab.readIndex[:]
	} else if src.Context != nil {
		dst.Context = slices.Clone(src.Context)
	}
	if len(src.Entries) > 0 {
		if dataArena == nil {
			totalData := 0
			for _, e := range src.Entries {
				if e != nil {
					totalData += len(e.Data)
				}
			}
			if totalData > 0 {
				dataArena = make([]byte, totalData)
			}
		}
		if entrySlabs == nil {
			entrySlabs = make([]clonedEntrySlab, len(src.Entries))
		}
		if entries == nil {
			entries = make([]*pb.Entry, len(src.Entries))
		}
		off := 0
		for i, e := range src.Entries {
			if e == nil {
				continue
			}
			es := &entrySlabs[i]
			if e.Term != nil {
				es.term = *e.Term
				es.entry.Term = &es.term
			}
			if e.Index != nil {
				es.index = *e.Index
				es.entry.Index = &es.index
			}
			if e.Type != nil {
				es.entryType = *e.Type
				es.entry.Type = &es.entryType
			}
			if e.Data != nil {
				if len(e.Data) == 0 {
					es.entry.Data = []byte{}
				} else {
					n := copy(dataArena[off:off+len(e.Data)], e.Data)
					es.entry.Data = dataArena[off : off+n : off+n]
					off += n
				}
			}
			entries[i] = &es.entry
		}
		dst.Entries = entries
	}
	if src.Snapshot != nil {
		dst.Snapshot = CloneSnapshot(src.Snapshot)
	}
	if len(src.Responses) > 0 {
		dst.Responses = make([]*pb.Message, len(src.Responses))
		for i, r := range src.Responses {
			dst.Responses[i] = CloneMessage(r)
		}
	}
	return dst
}

// CloneSnapshot returns a deep, detached copy of src without protobuf reflection.
func CloneSnapshot(src *pb.Snapshot) *pb.Snapshot {
	if src == nil {
		return nil
	}
	dst := &pb.Snapshot{Data: slices.Clone(src.Data)}
	if src.Metadata != nil {
		var metaSlab struct {
			meta  pb.SnapshotMetadata
			index uint64
			term  uint64
		}
		if src.Metadata.Index != nil {
			metaSlab.index = *src.Metadata.Index
			metaSlab.meta.Index = &metaSlab.index
		}
		if src.Metadata.Term != nil {
			metaSlab.term = *src.Metadata.Term
			metaSlab.meta.Term = &metaSlab.term
		}
		metaSlab.meta.ConfState = CloneConfState(src.Metadata.ConfState)
		dst.Metadata = &metaSlab.meta
	}
	return dst
}

// CloneConfState returns a deep, detached copy of src without protobuf reflection.
func CloneConfState(src *pb.ConfState) *pb.ConfState {
	if src == nil {
		return nil
	}
	var slab struct {
		cs        pb.ConfState
		autoLeave bool
	}
	slab.cs.Voters = slices.Clone(src.Voters)
	slab.cs.Learners = slices.Clone(src.Learners)
	slab.cs.VotersOutgoing = slices.Clone(src.VotersOutgoing)
	slab.cs.LearnersNext = slices.Clone(src.LearnersNext)
	if src.AutoLeave != nil {
		slab.autoLeave = *src.AutoLeave
		slab.cs.AutoLeave = &slab.autoLeave
	}
	return &slab.cs
}

// EqualConfState reports whether two ConfStates are equal without reflection.
func EqualConfState(a, b *pb.ConfState) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if (a.AutoLeave == nil) != (b.AutoLeave == nil) {
		return false
	}
	if a.AutoLeave != nil && *a.AutoLeave != *b.AutoLeave {
		return false
	}
	return slices.Equal(a.Voters, b.Voters) &&
		slices.Equal(a.Learners, b.Learners) &&
		slices.Equal(a.VotersOutgoing, b.VotersOutgoing) &&
		slices.Equal(a.LearnersNext, b.LearnersNext)
}
