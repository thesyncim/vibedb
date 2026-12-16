package raftstore

import pb "go.etcd.io/raft/v3/raftpb"

func uint64Pointer(value uint64) *uint64 { return &value }

func entryTypePointer(value pb.EntryType) *pb.EntryType { return &value }

func boolPointer(value bool) *bool { return &value }

// Keep protobuf scalars with their owner instead of allocating three pointers.
func newHardState(term, vote, commit uint64) *pb.HardState {
	h := &struct {
		state              pb.HardState
		term, vote, commit uint64
	}{term: term, vote: vote, commit: commit}
	h.state.Term, h.state.Vote, h.state.Commit = &h.term, &h.vote, &h.commit
	return &h.state
}

func cloneHardState(state *pb.HardState) *pb.HardState {
	if state == nil {
		return nil
	}
	return newHardState(state.GetTerm(), state.GetVote(), state.GetCommit())
}

func cloneConfState(state *pb.ConfState) *pb.ConfState {
	if state == nil {
		return nil
	}
	result := &pb.ConfState{
		Voters:         append([]uint64(nil), state.GetVoters()...),
		Learners:       append([]uint64(nil), state.GetLearners()...),
		VotersOutgoing: append([]uint64(nil), state.GetVotersOutgoing()...),
		LearnersNext:   append([]uint64(nil), state.GetLearnersNext()...),
	}
	if state.AutoLeave != nil {
		result.AutoLeave = boolPointer(state.GetAutoLeave())
	}
	return result
}

type entrySlab struct {
	entry     pb.Entry
	term      uint64
	index     uint64
	entryType pb.EntryType
}

func newEntrySlab(term, index uint64, entryType pb.EntryType, data []byte) *pb.Entry {
	slab := &entrySlab{
		term:      term,
		index:     index,
		entryType: entryType,
	}
	slab.entry.Term = &slab.term
	slab.entry.Index = &slab.index
	slab.entry.Type = &slab.entryType
	slab.entry.Data = data
	return &slab.entry
}

func cloneEntry(entry *pb.Entry) *pb.Entry {
	if entry == nil {
		return nil
	}
	var data []byte
	if raw := entry.GetData(); len(raw) > 0 {
		data = append([]byte(nil), raw...)
	}
	return newEntrySlab(entry.GetTerm(), entry.GetIndex(), entry.GetType(), data)
}

func cloneEntries(entries []*pb.Entry) []*pb.Entry {
	if entries == nil {
		return nil
	}
	if len(entries) == 0 {
		return []*pb.Entry{}
	}
	totalData := 0
	for _, entry := range entries {
		if entry != nil {
			totalData += len(entry.GetData())
		}
	}
	var dataArena []byte
	if totalData > 0 {
		dataArena = make([]byte, totalData)
	}
	slabs := make([]entrySlab, len(entries))
	result := make([]*pb.Entry, len(entries))
	off := 0
	for index, entry := range entries {
		if entry == nil {
			continue
		}
		slab := &slabs[index]
		slab.term = entry.GetTerm()
		slab.index = entry.GetIndex()
		slab.entryType = entry.GetType()
		slab.entry.Term = &slab.term
		slab.entry.Index = &slab.index
		slab.entry.Type = &slab.entryType
		if raw := entry.GetData(); len(raw) > 0 {
			n := copy(dataArena[off:off+len(raw)], raw)
			slab.entry.Data = dataArena[off : off+n : off+n]
			off += n
		}
		result[index] = &slab.entry
	}
	return result
}

func cloneSnapshot(snapshot *pb.Snapshot) *pb.Snapshot {
	if snapshot == nil {
		return nil
	}
	metadata := snapshot.GetMetadata()
	var clonedMetadata *pb.SnapshotMetadata
	if metadata != nil {
		clonedMetadata = &pb.SnapshotMetadata{
			ConfState: cloneConfState(metadata.GetConfState()),
			Index:     uint64Pointer(metadata.GetIndex()),
			Term:      uint64Pointer(metadata.GetTerm()),
		}
	}
	return &pb.Snapshot{Data: append([]byte(nil), snapshot.GetData()...), Metadata: clonedMetadata}
}
