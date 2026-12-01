package raftstore

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore/seglog"
	pb "go.etcd.io/raft/v3/raftpb"
)

// TestNodeWaveAdmitsMaximumStampedEntry pins that the default node-log wave
// holds one maximum Raft entry: a 16 MiB command behind its largest stamp,
// with its HardState and worst-case framing.
func TestNodeWaveAdmitsMaximumStampedEntry(t *testing.T) {
	store := &NodeStore{bounds: nodeStoreBounds{
		maxWaveBytes: DefaultNodeMaxWaveBytes, maxSegmentEvents: DefaultNodeMaxSegmentEvents,
		maxEntriesPerGroup: DefaultNodeMaxEntriesPerGroup,
	}}
	if DefaultNodeMaxWaveBytes > seglog.MaximumWaveBytes || DefaultNodeMaxWaveBytes > DefaultNodeSegmentBytes {
		t.Fatalf("wave bound %d exceeds record %d or segment %d",
			DefaultNodeMaxWaveBytes, seglog.MaximumWaveBytes, DefaultNodeSegmentBytes)
	}
	index, term, commit := uint64(2), uint64(3), uint64(2)
	entry := &pb.Entry{Index: &index, Term: &term, Type: pb.EntryNormal.Enum(),
		Data: make([]byte, raftmodel.MaxProposalBytes)}
	ready := NodeReady{GroupID: 1, Batch: raftmodel.PersistBatch{
		NodeIncarnation: 1, ReadyID: 1, MustSync: true,
		HardState: &pb.HardState{Term: &term, Commit: &commit},
		Entries:   []*pb.Entry{entry},
	}}
	if _, err := store.readyWaveAdmission(ready); err != nil {
		t.Fatalf("maximum stamped entry refused: %v", err)
	}
	entry.Data = make([]byte, DefaultNodeMaxWaveBytes)
	if _, err := store.readyWaveAdmission(ready); !errors.Is(err, ErrBounds) {
		t.Fatalf("entry above the wave bound = %v, want ErrBounds", err)
	}
}
