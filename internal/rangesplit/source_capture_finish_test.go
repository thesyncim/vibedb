package rangesplit

import (
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

func TestSourceCaptureFinishRecoveryFencing(t *testing.T) {
	const bucketBits = distribution.DefaultVirtualBucketBits
	var mid distribution.KeyspacePoint
	mid[0] = 0x80
	rootRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid}}

	manifest, err := distribution.NewManifest("orders", 1, []distribution.Shard{{
		ID: "shard-root", Range: rootRange, AllocationGeneration: 1, Epoch: 1,
		Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	plan := qualPlanBinarySplit(t, manifest, "shard-root", 1, rootRange, 1, 1, mid, "shard-b", 2, "node-b", 1)
	part, err := NewPartitioner(plan, "docs", []string{"/id"}, bucketBits)
	if err != nil {
		t.Fatal(err)
	}
	binding := replicatedstate.Binding{
		ClusterID: sourceCaptureID(61), ClusterIncarnation: sourceCaptureID(62),
		TopologyRecoveryEpoch: 3, ShardIncarnation: sourceCaptureID(63), GroupID: sourceCaptureID(64),
		ActivePolicyGeneration: 6, ProtectionEpoch: 7,
		Distribution: "orders", Shard: "shard-root",
		AllocationGeneration: 1, OwnershipEpoch: 1, SchemaGeneration: 1,
		RoutingVersion: 1, RouteGeneration: 1, OwnedRange: rootRange,
	}
	shard := newQualSingleShard(t, binding)
	shard.openClientSessions(t, []byte("tenant"))

	cap1, err := NewSourceCapture(part, replicatedstate.TransitionCaptureTableName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := shard.machine.BeginTransitionCapture(cap1); err != nil {
		t.Fatal(err)
	}
	shard.applyConfAndSeal(t, leftRange)
	sealedState := shard.currentState(t)

	// TargetGeneration mismatch must block Finish.
	wrongGenPart := *part
	wrongGenPart.targetGeneration = sealedState.Binding.RouteGeneration + 1
	capWrongGen, err := NewSourceCapture(&wrongGenPart, replicatedstate.TransitionCaptureTableName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := capWrongGen.Begin(sealedState, nil); err != nil {
		t.Fatalf("recover before finish: %v", err)
	}
	if err := capWrongGen.Finish(sealedState, func(_, _ []byte) error { return nil }); err == nil {
		t.Fatal("Finish succeeded despite mismatched targetGeneration")
	}

	if err := shard.machine.FinishTransitionCapture(cap1, sealedState.Applied); err != nil {
		t.Fatalf("FinishTransitionCapture: %v", err)
	}

	// Recovering a finished capture at the exact same Applied index with a forged digest must fail.
	forgedSameApplied := sealedState
	forgedSameApplied.LastEntryDigest[0] ^= 0xff
	capCheck1, err := NewSourceCapture(part, replicatedstate.TransitionCaptureTableName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := capCheck1.Begin(forgedSameApplied, nil); err == nil {
		t.Fatal("recovered finished capture with mismatched LastEntryDigest at same Applied")
	}

	// Recovering at higher Applied with regressed OwnershipEpoch must fail.
	regressedEpoch := sealedState
	regressedEpoch.Applied++
	regressedEpoch.Binding.OwnershipEpoch--
	capCheck2, err := NewSourceCapture(part, replicatedstate.TransitionCaptureTableName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := capCheck2.Begin(regressedEpoch, nil); err == nil {
		t.Fatal("recovered finished capture with regressed OwnershipEpoch")
	}

	// Recovering at higher Applied with regressed RoutingVersion must fail.
	regressedRouting := sealedState
	regressedRouting.Applied++
	regressedRouting.Binding.RoutingVersion--
	capCheck3, err := NewSourceCapture(part, replicatedstate.TransitionCaptureTableName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := capCheck3.Begin(regressedRouting, nil); err == nil {
		t.Fatal("recovered finished capture with regressed RoutingVersion")
	}

	// Recovering on a different shard identity must fail.
	wrongShard := sealedState
	wrongShard.Applied++
	wrongShard.Binding.Shard = "shard-other"
	capCheck4, err := NewSourceCapture(part, replicatedstate.TransitionCaptureTableName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := capCheck4.Begin(wrongShard, nil); err == nil {
		t.Fatal("recovered finished capture on different shard")
	}

	// Legitimate post-finish recovery at higher Applied succeeds and remains stopped.
	validAdvanced := sealedState
	validAdvanced.Applied++
	capOK, err := NewSourceCapture(part, replicatedstate.TransitionCaptureTableName, shard.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err := capOK.Begin(validAdvanced, nil); err != nil {
		t.Fatalf("legitimate finished recovery failed: %v", err)
	}
	if !capOK.CaptureStopped() {
		t.Fatal("recovered finished capture not stopped")
	}
}
