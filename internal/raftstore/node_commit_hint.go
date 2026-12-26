package raftstore

import (
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore/seglog"
)

// nodeCommitHint contains no borrowed protobuf fields or log bytes. Like the
// legacy Store's volatile commit path, it records only knowledge about entries
// which are already durable. The next durable batch folds the Ready cursor and
// commit into its authenticated frame. A crash may lose this knowledge; Raft or
// the state machine's durable publication reestablishes the committed prefix.
// At most MaximumReadySpan-1 logical Readies can remain pending per real group.
type nodeCommitHint struct {
	incarnation, readyID uint64
	digest               [16]byte
	hard                 seglog.HardState
}

func (s *NodeStore) liveNodeMetadata(group uint64, state seglog.GroupMetadata) seglog.GroupMetadata {
	if hint, ok := s.commitHints[group]; ok {
		state.Hard, state.ReadyID, state.ReadyDigest = hint.hard, hint.readyID, hint.digest
	}
	return state
}

func nodeHintEligible(batch raftmodel.PersistBatch, hard seglog.HardState) bool {
	return !batch.MustSync && len(batch.Entries) == 0 && canonicalEmptySnapshot(batch.Snapshot) &&
		(isEmptyHardState(batch.HardState) || batch.HardState.GetTerm() == hard.Term && batch.HardState.GetVote() == hard.Vote)
}

func (s *NodeStore) publishCommitHintLocked(group uint64, hint nodeCommitHint) {
	if s.commitHints == nil {
		s.commitHints = make(map[uint64]nodeCommitHint)
	}
	s.commitHints[group] = hint
	s.coordinateMu.Lock()
	if cut, ok := s.coordinates[group]; ok {
		cut.liveCommit = hint.hard.Commit
		s.coordinates[group] = cut
	}
	s.coordinateMu.Unlock()
}
