package driver

import (
	"errors"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Compile-time check matching internal/splitcontroller.splitSourceCaptureReclaimer
// and internal/splitcontroller.splitSourceRuntime.
var _ interface {
	RangeSplitSnapshot() (*replicatedstate.ReadSnapshot, error)
	BeginRangeSplitCapture(*rangesplit.Partitioner) (*rangesplit.SourceCapture, error)
	RangeSplitRelationManifestDigest() ([32]byte, error)
	RangeSplitCaptureCount() (uint64, error)
	ActiveRangeSplitCapture(*rangesplit.Partitioner) (*rangesplit.SourceCapture, error)
	FinishRangeSplitCapture(*rangesplit.SourceCapture) error
	ReclaimRetiredSplitCapture([32]byte, uint64, int) (bool, error)
	RangeSplitCaptureHeaderDigest(*rangesplit.Partitioner) ([32]byte, bool, error)
} = (*ReplicatedApply)(nil)

func TestReplicatedApplySplitCaptureReclaimerForwarding(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "split-capture-reclaim")
	defer database.Close()

	options := testReplicatedApplyOptions()
	bootstrap := testReplicatedApplyBootstrap()
	claim, _, err := database.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}

	partitioner := replicatedApplyCapturePartitioner(t, base)
	otherPartitioner := replicatedApplyCapturePartitionerAtBoundary(t, base, distribution.KeyspacePoint{0x40})

	// Nil and zero-value receivers fail closed on all 4 methods.
	for _, uninit := range []*ReplicatedApply{nil, {}} {
		if _, err := uninit.ActiveRangeSplitCapture(partitioner); !errors.Is(err, ErrReplicatedApplyClosed) {
			t.Fatalf("uninit ActiveRangeSplitCapture err=%v, want %v", err, ErrReplicatedApplyClosed)
		}
		if err := uninit.FinishRangeSplitCapture(nil); !errors.Is(err, ErrReplicatedApplyClosed) {
			t.Fatalf("uninit FinishRangeSplitCapture err=%v, want %v", err, ErrReplicatedApplyClosed)
		}
		if _, err := uninit.ReclaimRetiredSplitCapture([32]byte{1}, 1, 1); !errors.Is(err, ErrReplicatedApplyClosed) {
			t.Fatalf("uninit ReclaimRetiredSplitCapture err=%v, want %v", err, ErrReplicatedApplyClosed)
		}
		if _, _, err := uninit.RangeSplitCaptureHeaderDigest(partitioner); !errors.Is(err, ErrReplicatedApplyClosed) {
			t.Fatalf("uninit RangeSplitCaptureHeaderDigest err=%v, want %v", err, ErrReplicatedApplyClosed)
		}
	}

	// Nil arguments fail cleanly on a live handle.
	if _, err := claim.ActiveRangeSplitCapture(nil); !errors.Is(err, ErrReplicatedApplyMismatch) {
		t.Fatalf("nil partitioner ActiveRangeSplitCapture err=%v, want %v", err, ErrReplicatedApplyMismatch)
	}
	if err := claim.FinishRangeSplitCapture(nil); !errors.Is(err, replicatedstate.ErrTransitionCapture) {
		t.Fatalf("nil capture FinishRangeSplitCapture err=%v, want %v", err, replicatedstate.ErrTransitionCapture)
	}
	if _, _, err := claim.RangeSplitCaptureHeaderDigest(nil); !errors.Is(err, ErrReplicatedApplyMismatch) {
		t.Fatalf("nil partitioner RangeSplitCaptureHeaderDigest err=%v, want %v", err, ErrReplicatedApplyMismatch)
	}

	// Before capture starts: no active capture and no persisted header.
	if active, err := claim.ActiveRangeSplitCapture(partitioner); err != nil || active != nil {
		t.Fatalf("pre-capture ActiveRangeSplitCapture=(%v, %v), want (nil, nil)", active, err)
	}
	if digest, found, err := claim.RangeSplitCaptureHeaderDigest(partitioner); err != nil || found || digest != ([32]byte{}) {
		t.Fatalf("pre-capture RangeSplitCaptureHeaderDigest=(%x, %v, %v), want (0, false, nil)", digest, found, err)
	}

	// Open a session, start capture, apply a mutation, then advance ownership epoch.
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
	capture, err := claim.BeginRangeSplitCapture(partitioner)
	if err != nil {
		t.Fatal(err)
	}

	// ActiveRangeSplitCapture returns the exact active handle for the matching partitioner
	// and rejects a mismatched partitioner.
	active, err := claim.ActiveRangeSplitCapture(partitioner)
	if err != nil || active != capture {
		t.Fatalf("ActiveRangeSplitCapture=(%p, %v), want (%p, nil)", active, err, capture)
	}
	if _, err := claim.ActiveRangeSplitCapture(otherPartitioner); !errors.Is(err, replicatedstate.ErrSplitCaptureActivation) {
		t.Fatalf("mismatched partitioner ActiveRangeSplitCapture err=%v, want %v", err, replicatedstate.ErrSplitCaptureActivation)
	}

	// RangeSplitCaptureHeaderDigest matches capture.HeaderDigest().
	wantDigest, hasHeader := capture.HeaderDigest()
	if !hasHeader {
		t.Fatal("capture.HeaderDigest() returned !hasHeader")
	}
	gotDigest, found, err := claim.RangeSplitCaptureHeaderDigest(partitioner)
	if err != nil || !found || gotDigest != wantDigest {
		t.Fatalf("RangeSplitCaptureHeaderDigest=(%x, %v, %v), want (%x, true, nil)", gotDigest, found, err, wantDigest)
	}
	if _, _, err := claim.RangeSplitCaptureHeaderDigest(otherPartitioner); err == nil {
		t.Fatal("mismatched partitioner RangeSplitCaptureHeaderDigest succeeded, want error")
	}

	// Apply one captured mutation.
	doc := []byte(`{"id":"reclaim-1","value":42}`)
	key := testReplicatedApplyKey(t, database, doc)
	cmd := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
		Kind: replication.MutationPut, Key: key, Value: doc,
	})
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), cmd); err != nil {
		t.Fatal(err)
	}

	// Apply a conf change and ownership transition advancing OwnershipEpoch so
	// the retired split capture becomes eligible for reclamation after Finish.
	conf := &pb.ConfState{Voters: []uint64{1, 2}}
	if _, err := claim.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 4, Term: 2, Type: pb.EntryConfChange,
	}, conf); err != nil {
		t.Fatal(err)
	}
	binding := replicatedStateBindingAt(base, options.Placement.Range)
	retainedRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: distribution.KeyspacePoint{0x80}}}
	transition, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
		From: binding, ExpectedReplicaSetVersion: 4,
		SourceMember: 1, TargetMember: 2,
		ToOwnershipEpoch:  binding.OwnershipEpoch + 1,
		ToRoutingVersion:  binding.RoutingVersion + 1,
		ToRouteGeneration: binding.RouteGeneration + 1,
		ToOwnedRange:      retainedRange,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(5), transition); err != nil {
		t.Fatal(err)
	}

	// Reclamation must be rejected while the capture is still attached.
	if _, err := claim.ReclaimRetiredSplitCapture(gotDigest, binding.OwnershipEpoch, 8); !errors.Is(err, replicatedstate.ErrTransitionCapture) {
		t.Fatalf("reclaim while active err=%v, want %v", err, replicatedstate.ErrTransitionCapture)
	}

	// FinishRangeSplitCapture detaches and stops the capture.
	if err := claim.FinishRangeSplitCapture(capture); err != nil {
		t.Fatalf("FinishRangeSplitCapture: %v", err)
	}
	if !capture.CaptureStopped() {
		t.Fatal("capture was not stopped after FinishRangeSplitCapture")
	}
	if active, err := claim.ActiveRangeSplitCapture(partitioner); err != nil || active != nil {
		t.Fatalf("post-finish ActiveRangeSplitCapture=(%v, %v), want (nil, nil)", active, err)
	}

	// Header digest is still verifiable until reclaimed.
	postFinishDigest, found, err := claim.RangeSplitCaptureHeaderDigest(partitioner)
	if err != nil || !found || postFinishDigest != wantDigest {
		t.Fatalf("post-finish RangeSplitCaptureHeaderDigest=(%x, %v, %v), want (%x, true, nil)", postFinishDigest, found, err, wantDigest)
	}

	// Reclaim in bounded batches (limit=1) until done.
	batches := 0
	for {
		done, err := claim.ReclaimRetiredSplitCapture(postFinishDigest, binding.OwnershipEpoch, 1)
		if err != nil {
			t.Fatalf("ReclaimRetiredSplitCapture batch %d: %v", batches, err)
		}
		batches++
		if done {
			break
		}
		if batches > 64 {
			t.Fatalf("reclamation did not converge in %d batches", batches)
		}
	}
	if count, err := claim.RangeSplitCaptureCount(); err != nil || count != 0 {
		t.Fatalf("post-reclaim RangeSplitCaptureCount=(%d, %v), want (0, nil)", count, err)
	}
	if digest, found, err := claim.RangeSplitCaptureHeaderDigest(partitioner); err != nil || found || digest != ([32]byte{}) {
		t.Fatalf("post-reclaim RangeSplitCaptureHeaderDigest=(%x, %v, %v), want (0, false, nil)", digest, found, err)
	}

	// Verify a subsequent descendant split capture can attach cleanly on the same
	// live *ReplicatedApply (confirming a.rangeSplitCapture was cleared).
	descendant := replicatedApplyDescendantPartitioner(t, base, retainedRange, binding.OwnershipEpoch+1, binding.RoutingVersion+1)
	nextCapture, err := claim.BeginRangeSplitCapture(descendant)
	if err != nil {
		t.Fatalf("descendant BeginRangeSplitCapture after reclaim: %v", err)
	}
	if active, err := claim.ActiveRangeSplitCapture(descendant); err != nil || active != nextCapture {
		t.Fatalf("descendant ActiveRangeSplitCapture=(%p, %v), want (%p, nil)", active, err, nextCapture)
	}

	// Closed handle fails closed on all 4 methods.
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ActiveRangeSplitCapture(descendant); !errors.Is(err, ErrReplicatedApplyClosed) {
		t.Fatalf("closed ActiveRangeSplitCapture err=%v, want %v", err, ErrReplicatedApplyClosed)
	}
	if err := claim.FinishRangeSplitCapture(nextCapture); !errors.Is(err, ErrReplicatedApplyClosed) {
		t.Fatalf("closed FinishRangeSplitCapture err=%v, want %v", err, ErrReplicatedApplyClosed)
	}
	if _, err := claim.ReclaimRetiredSplitCapture(postFinishDigest, binding.OwnershipEpoch, 1); !errors.Is(err, ErrReplicatedApplyClosed) {
		t.Fatalf("closed ReclaimRetiredSplitCapture err=%v, want %v", err, ErrReplicatedApplyClosed)
	}
	if _, _, err := claim.RangeSplitCaptureHeaderDigest(descendant); !errors.Is(err, ErrReplicatedApplyClosed) {
		t.Fatalf("closed RangeSplitCaptureHeaderDigest err=%v, want %v", err, ErrReplicatedApplyClosed)
	}
}

func TestReplicatedApplySplitCaptureReclaimerReopenAndRace(t *testing.T) {
	path, database, base := bindReplicatedApplyTestRoot(t, "split-capture-reclaim-reopen")

	options := testReplicatedApplyOptions()
	bootstrap := testReplicatedApplyBootstrap()
	claim, identity, err := database.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		database.Close()
		t.Fatal(err)
	}
	if _, err = claim.InstallSnapshot(bootstrap); err != nil {
		claim.Close()
		database.Close()
		t.Fatal(err)
	}

	partitioner := replicatedApplyCapturePartitioner(t, base)
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)
	capture, err := claim.BeginRangeSplitCapture(partitioner)
	if err != nil {
		claim.Close()
		database.Close()
		t.Fatal(err)
	}
	wantDigest, hasHeader := capture.HeaderDigest()
	if !hasHeader {
		claim.Close()
		database.Close()
		t.Fatal("capture.HeaderDigest() returned !hasHeader")
	}

	doc := []byte(`{"id":"reclaim-reopen-1","value":7}`)
	key := testReplicatedApplyKey(t, database, doc)
	cmd := testReplicatedApplyCommand(base, epoch, 2, replication.Mutation{
		Kind: replication.MutationPut, Key: key, Value: doc,
	})
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(3), cmd); err != nil {
		claim.Close()
		database.Close()
		t.Fatal(err)
	}
	conf := &pb.ConfState{Voters: []uint64{1, 2}}
	if _, err := claim.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 4, Term: 2, Type: pb.EntryConfChange,
	}, conf); err != nil {
		claim.Close()
		database.Close()
		t.Fatal(err)
	}
	binding := replicatedStateBindingAt(base, options.Placement.Range)
	retainedRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: distribution.KeyspacePoint{0x80}}}
	transition, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
		From: binding, ExpectedReplicaSetVersion: 4,
		SourceMember: 1, TargetMember: 2,
		ToOwnershipEpoch:  binding.OwnershipEpoch + 1,
		ToRoutingVersion:  binding.RoutingVersion + 1,
		ToRouteGeneration: binding.RouteGeneration + 1,
		ToOwnedRange:      retainedRange,
	})
	if err != nil {
		claim.Close()
		database.Close()
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(5), transition); err != nil {
		claim.Close()
		database.Close()
		t.Fatal(err)
	}

	// Race read-only capture observers concurrently with FinishRangeSplitCapture.
	stopReaders := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopReaders:
				return
			default:
				_, _ = claim.ActiveRangeSplitCapture(partitioner)
				_, _, _ = claim.RangeSplitCaptureHeaderDigest(partitioner)
				_, _ = claim.RangeSplitCaptureCount()
			}
		}
	}()
	if err := claim.FinishRangeSplitCapture(capture); err != nil {
		close(stopReaders)
		wg.Wait()
		claim.Close()
		database.Close()
		t.Fatalf("FinishRangeSplitCapture: %v", err)
	}
	close(stopReaders)
	wg.Wait()

	// Duplicate FinishRangeSplitCapture on an already-finished capture must fail.
	if err := claim.FinishRangeSplitCapture(capture); !errors.Is(err, replicatedstate.ErrTransitionCapture) {
		claim.Close()
		database.Close()
		t.Fatalf("duplicate FinishRangeSplitCapture err=%v, want %v", err, replicatedstate.ErrTransitionCapture)
	}

	// Simulate crash/restart between FinishRangeSplitCapture and ReclaimRetiredSplitCapture.
	if err := claim.Close(); err != nil {
		database.Close()
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopenedClaim, _, err := reopened.OpenReplicatedApply(base, bootstrap, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedClaim.Close()

	// Reopen must not resurrect the finished capture.
	if active, err := reopenedClaim.ActiveRangeSplitCapture(partitioner); err != nil || active != nil {
		t.Fatalf("reopened ActiveRangeSplitCapture=(%v, %v), want (nil, nil)", active, err)
	}
	reopenedDigest, found, err := reopenedClaim.RangeSplitCaptureHeaderDigest(partitioner)
	if err != nil || !found || reopenedDigest != wantDigest {
		t.Fatalf("reopened RangeSplitCaptureHeaderDigest=(%x, %v, %v), want (%x, true, nil)", reopenedDigest, found, err, wantDigest)
	}

	// Race concurrent observers against bounded-batch reclamation on the reopened handle.
	stopReclaimReaders := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopReclaimReaders:
				return
			default:
				_, _ = reopenedClaim.ActiveRangeSplitCapture(partitioner)
				_, _, _ = reopenedClaim.RangeSplitCaptureHeaderDigest(partitioner)
				_, _ = reopenedClaim.RangeSplitCaptureCount()
			}
		}
	}()
	for batches := 0; ; batches++ {
		done, err := reopenedClaim.ReclaimRetiredSplitCapture(reopenedDigest, binding.OwnershipEpoch, 1)
		if err != nil {
			close(stopReclaimReaders)
			wg.Wait()
			t.Fatalf("reopened ReclaimRetiredSplitCapture batch %d: %v", batches, err)
		}
		if done {
			break
		}
		if batches > 64 {
			close(stopReclaimReaders)
			wg.Wait()
			t.Fatalf("reopened reclamation did not converge in %d batches", batches)
		}
	}
	close(stopReclaimReaders)
	wg.Wait()

	if count, err := reopenedClaim.RangeSplitCaptureCount(); err != nil || count != 0 {
		t.Fatalf("post-reopen reclaim RangeSplitCaptureCount=(%d, %v), want (0, nil)", count, err)
	}

	// Descendant split capture attaches cleanly on the reopened handle.
	descendant := replicatedApplyDescendantPartitioner(t, base, retainedRange, binding.OwnershipEpoch+1, binding.RoutingVersion+1)
	nextCapture, err := reopenedClaim.BeginRangeSplitCapture(descendant)
	if err != nil {
		t.Fatalf("reopened descendant BeginRangeSplitCapture: %v", err)
	}
	if active, err := reopenedClaim.ActiveRangeSplitCapture(descendant); err != nil || active != nextCapture {
		t.Fatalf("reopened descendant ActiveRangeSplitCapture=(%p, %v), want (%p, nil)", active, err, nextCapture)
	}
}

func replicatedApplyCapturePartitionerAtBoundary(
	t testing.TB, base ReplicatedShardStoreIdentity, boundary distribution.KeyspacePoint,
) *rangesplit.Partitioner {
	t.Helper()
	full := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	manifest, err := distribution.NewManifest(
		distribution.DistributionName(base.Binding.Distribution),
		distribution.RoutingVersion(base.Binding.Authority.RoutingVersion),
		[]distribution.Shard{{
			ID:                   distribution.ShardID(base.Binding.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration),
			Range:                full, Leaders: []distribution.EndpointID{"source"},
			Epoch: distribution.OwnershipEpoch(base.Binding.Authority.OwnershipEpoch),
		}},
	)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := autosplit.PlanSplit(manifest, autosplit.SplitRequest{
		Recommendation: autosplit.Recommendation{
			Source: autosplit.SourceIdentity{
				Distribution:         distribution.DistributionName(base.Binding.Distribution),
				Shard:                distribution.ShardID(base.Binding.Shard),
				AllocationGeneration: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration),
				Range:                full, BucketBits: distribution.DefaultVirtualBucketBits,
				RoutingVersion: distribution.RoutingVersion(base.Binding.Authority.RoutingVersion),
				OwnershipEpoch: distribution.OwnershipEpoch(base.Binding.Authority.OwnershipEpoch),
			},
			Kind:       autosplit.RecommendationBinarySplit,
			Boundaries: [2]distribution.KeyspacePoint{boundary}, BoundaryCount: 1,
			CandidateBin: 16, BenefitPPM: 1,
		},
		RetainChild:         0,
		NextRoutingVersion:  distribution.RoutingVersion(base.Binding.Authority.RoutingVersion + 1),
		AllocationHighWater: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration),
		Destinations: []autosplit.Destination{{
			Shard:                "capture-right-alt",
			AllocationGeneration: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration + 1),
			Leaders:              []distribution.EndpointID{"destination"},
			OwnershipEpoch:       distribution.OwnershipEpoch(base.Binding.Authority.OwnershipEpoch + 1),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	partitioner, err := rangesplit.NewPartitioner(
		plan, base.UserTable, []string{"/id"}, distribution.DefaultVirtualBucketBits,
	)
	if err != nil {
		t.Fatal(err)
	}
	return partitioner
}

func replicatedApplyDescendantPartitioner(
	t testing.TB,
	base ReplicatedShardStoreIdentity,
	retainedRange distribution.KeyRange,
	ownershipEpoch uint64,
	routingVersion uint64,
) *rangesplit.Partitioner {
	t.Helper()
	rightRange := distribution.KeyRange{
		Start: retainedRange.End.Point,
		End:   distribution.KeyspaceEnd{Max: true},
	}
	manifest, err := distribution.NewManifest(
		distribution.DistributionName(base.Binding.Distribution),
		distribution.RoutingVersion(routingVersion),
		[]distribution.Shard{
			{
				ID:                   distribution.ShardID(base.Binding.Shard),
				AllocationGeneration: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration),
				Range:                retainedRange, Leaders: []distribution.EndpointID{"source"},
				Epoch: distribution.OwnershipEpoch(ownershipEpoch),
			},
			{
				ID:                   "capture-right",
				AllocationGeneration: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration + 1),
				Range:                rightRange, Leaders: []distribution.EndpointID{"destination"},
				Epoch: distribution.OwnershipEpoch(ownershipEpoch),
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := autosplit.PlanSplit(manifest, autosplit.SplitRequest{
		Recommendation: autosplit.Recommendation{
			Source: autosplit.SourceIdentity{
				Distribution:         distribution.DistributionName(base.Binding.Distribution),
				Shard:                distribution.ShardID(base.Binding.Shard),
				AllocationGeneration: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration),
				Range:                retainedRange, BucketBits: distribution.DefaultVirtualBucketBits,
				RoutingVersion: distribution.RoutingVersion(routingVersion),
				OwnershipEpoch: distribution.OwnershipEpoch(ownershipEpoch),
			},
			Kind:       autosplit.RecommendationBinarySplit,
			Boundaries: [2]distribution.KeyspacePoint{{0x40}}, BoundaryCount: 1,
			CandidateBin: 32, BenefitPPM: 1,
		},
		RetainChild:         0,
		NextRoutingVersion:  distribution.RoutingVersion(routingVersion + 1),
		AllocationHighWater: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration + 1),
		Destinations: []autosplit.Destination{{
			Shard:                "capture-right-2",
			AllocationGeneration: distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration + 2),
			Leaders:              []distribution.EndpointID{"destination-2"},
			OwnershipEpoch:       distribution.OwnershipEpoch(ownershipEpoch + 1),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	partitioner, err := rangesplit.NewPartitioner(
		plan, base.UserTable, []string{"/id"}, distribution.DefaultVirtualBucketBits,
	)
	if err != nil {
		t.Fatal(err)
	}
	return partitioner
}
