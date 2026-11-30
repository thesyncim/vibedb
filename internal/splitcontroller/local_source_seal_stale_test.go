package splitcontroller

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestSealWitnessBehindTheSourceIsStale(t *testing.T) {
	plan, _, _, _ := testPlan(t)
	source := newFlowSource(t, plan)
	if _, err := source.machine.InstallSnapshot(source.bootstrap); err != nil {
		t.Fatal(err)
	}
	store, err := OpenDurableRuntimeStore(t.TempDir(), plan.OperationID(), testManifestDigest("stale-seal"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	actions, err := NewLocalSourceActions(store, source.machine, source.capture)
	if err != nil {
		t.Fatal(err)
	}
	capture, err := actions.ExecuteStartCapture(plan)
	if err != nil {
		t.Fatal(err)
	}
	artifacts, err := actions.ExecuteBuildArtifacts(plan, capture, rangesplit.MinChildArtifactChunkBytes)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = source.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 2, Term: 2, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatal(err)
	}
	none := func(rangesplit.TailBatch) error { return nil }
	tail, _, err := actions.ExecuteCatchUpTail(plan, capture, artifacts, []rangesplit.TailSink{none, none})
	if err != nil {
		t.Fatal(err)
	}
	witness := flowSourceState(t, source.machine)
	serving := sourceServingState(t, source.machine, witness)
	// The source applies past the witness before the seal is proposed.
	if _, err = source.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 3, Term: 2, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatal(err)
	}
	proposer := new(capturingSealProposer)
	err = actions.ExecuteSealSource(context.Background(), plan, witness, tail, serving, proposer)
	if !errors.Is(err, ErrActionWitnessStale) || proposer.calls != 0 {
		t.Fatalf("stale witness calls=%d err=%v", proposer.calls, err)
	}
	// A witness ahead of a lagging member is not stale: the member may catch up.
	ahead := witness
	ahead.Applied += 5
	err = actions.ExecuteSealSource(context.Background(), plan, ahead, tail, serving, proposer)
	if err == nil || errors.Is(err, ErrActionWitnessStale) || proposer.calls != 0 {
		t.Fatalf("lagging member calls=%d err=%v", proposer.calls, err)
	}
}
