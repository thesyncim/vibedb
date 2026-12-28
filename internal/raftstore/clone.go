package raftstore

import (
	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

func uint64Pointer(value uint64) *uint64 { return &value }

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

// The store represents absent membership lists as nil, including zero-length
// lists decoded from a checkpoint. Only normalize a detached copy.
func normalizeStoredConfState(state *pb.ConfState) {
	if state == nil {
		return
	}
	if len(state.Voters) == 0 {
		state.Voters = nil
	}
	if len(state.Learners) == 0 {
		state.Learners = nil
	}
	if len(state.VotersOutgoing) == 0 {
		state.VotersOutgoing = nil
	}
	if len(state.LearnersNext) == 0 {
		state.LearnersNext = nil
	}
}

type entrySlab struct {
	entry     pb.Entry
	term      uint64
	index     uint64
	entryType pb.EntryType
}

// bind initializes one fresh slot at its final address. The protobuf and
// its scalar pointer targets share the slot's lifetime.
func (slab *entrySlab) bind(term, index uint64, entryType pb.EntryType) *pb.Entry {
	slab.term, slab.index, slab.entryType = term, index, entryType
	slab.entry.Term = &slab.term
	slab.entry.Index = &slab.index
	slab.entry.Type = &slab.entryType
	return &slab.entry
}

func newEntrySlab(term, index uint64, entryType pb.EntryType, data []byte) *pb.Entry {
	entry := new(entrySlab).bind(term, index, entryType)
	entry.Data = data
	return entry
}

// copyEntryPayload consumes an exact span of the pre-sized arena. Clip
// capacity so an append to this entry cannot overwrite the next payload.
func copyEntryPayload(arena []byte, off *int, raw []byte) []byte {
	end := *off + len(raw)
	dst := arena[*off:end:end]
	copy(dst, raw)
	*off = end
	return dst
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
	var (
		dataArena []byte
		slabs     []entrySlab
		result    []*pb.Entry
	)
	n := len(entries)
	switch {
	case n == 1:
		if totalData > 0 && totalData <= 64 {
			var batch struct {
				ptrs  [1]*pb.Entry
				slabs [1]entrySlab
				data  [64]byte
			}
			result = batch.ptrs[:1:1]
			slabs = batch.slabs[:1]
			dataArena = batch.data[:totalData]
		} else {
			var batch struct {
				ptrs  [1]*pb.Entry
				slabs [1]entrySlab
			}
			result = batch.ptrs[:1:1]
			slabs = batch.slabs[:1]
		}
	case n <= 4:
		var batch struct {
			ptrs  [4]*pb.Entry
			slabs [4]entrySlab
		}
		result = batch.ptrs[:n:n]
		slabs = batch.slabs[:n]
	case n <= 8:
		var batch struct {
			ptrs  [8]*pb.Entry
			slabs [8]entrySlab
		}
		result = batch.ptrs[:n:n]
		slabs = batch.slabs[:n]
	default:
		slabs = make([]entrySlab, n)
		result = make([]*pb.Entry, n)
	}
	if dataArena == nil && totalData > 0 {
		dataArena = make([]byte, totalData)
	}
	off := 0
	for index, entry := range entries {
		if entry == nil {
			continue
		}
		dst := slabs[index].bind(entry.GetTerm(), entry.GetIndex(), entry.GetType())
		if raw := entry.GetData(); len(raw) > 0 {
			dst.Data = copyEntryPayload(dataArena, &off, raw)
		}
		result[index] = dst
	}
	return result
}

func cloneSnapshot(snapshot *pb.Snapshot) *pb.Snapshot {
	dst := raftmodel.CloneSnapshot(snapshot)
	if dst == nil {
		return nil
	}
	if len(dst.Data) == 0 {
		dst.Data = nil
	}
	if meta := dst.Metadata; meta != nil {
		normalizeStoredConfState(meta.ConfState)
		// Store snapshots always carry both scalar fields.
		if meta.Index == nil {
			meta.Index = new(uint64)
		}
		if meta.Term == nil {
			meta.Term = new(uint64)
		}
	}
	return dst
}
