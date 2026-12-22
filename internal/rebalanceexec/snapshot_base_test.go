package rebalanceexec

import (
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rebalance"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// installTestSnapshotBase makes cut serve what a target serves right after
// its snapshot bootstrap: the learner state it installed and the certificate
// of that base, exported from the learner publication in cut.
func installTestSnapshotBase(t testing.TB, cut *rebalance.ReplicatedMoveCut, plan *rebalance.Plan, catalog *gateway.Snapshot) {
	t.Helper()
	request := plan.Request()
	manifest, ok := catalog.Manifest(request.Distribution)
	if !ok {
		t.Fatal("snapshot base fixture: distribution missing")
	}
	ordinal := -1
	for i := 0; i < manifest.ShardCount(); i++ {
		if metadata, _ := manifest.ShardMetadataAt(i); metadata.ID == request.Shard {
			ordinal = i
		}
	}
	if ordinal < 0 {
		t.Fatal("snapshot base fixture: shard missing")
	}
	metadata, _ := manifest.ShardMetadataAt(ordinal)
	if cut.Publication.Applied == cut.Publication.ReplicaSetVersion {
		// The export's read fence commits one entry after AddLearner.
		cut.Publication.Applied++
		cut.LeaderStatus.Applied, cut.LeaderStatus.Commit = cut.Publication.Applied, cut.Publication.Applied
	}
	group := request.Group
	state := replicatedstate.State{
		Binding: replicatedstate.Binding{
			ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
			TopologyRecoveryEpoch: group.TopologyRecoveryEpoch, ShardIncarnation: group.ShardIncarnation,
			GroupID: group.GroupID, Distribution: string(request.Distribution), Shard: string(request.Shard),
			AllocationGeneration: uint64(metadata.AllocationGeneration), OwnershipEpoch: uint64(metadata.Epoch),
			RoutingVersion: uint64(manifest.Version()), RouteGeneration: plan.CatalogGeneration(),
			OwnedRange: metadata.Range, ActivePolicyGeneration: 2, ProtectionEpoch: 3, SchemaGeneration: 4,
		},
		Applied: cut.Publication.Applied, LastTerm: cut.LeaderStatus.Term, ConfState: cut.Publication.ConfState,
		ReplicaSetVersion: cut.Publication.ReplicaSetVersion,
		LastKind:          replicatedstate.RecordNormal, DataChainDigest: [32]byte{0x92},
		ApplyContractDigest: [32]byte{0x93}, CommitClock: hlc.Timestamp{WallTime: 1},
		// The exported state carries the source's own base digest.
		SnapshotBaseDigest: [32]byte{0x90}, ContentApplied: 1,
	}
	digest := [32]byte{0x91}
	cut.SnapshotBase = &replicatedstate.SnapshotBaseCertificate{
		Manifest: replicatedstate.SnapshotArtifactManifest{State: state}, Digest: digest,
	}
	cut.TargetState = state
	cut.TargetState.SnapshotBaseDigest = digest
	if _, err := rebalance.OpenReplicaMoveIntent(mustTestIntent(t, catalog, plan), catalog, cut.Publication, cut.SnapshotBase); err != nil {
		t.Fatalf("snapshot base fixture does not bind the move: %v", err)
	}
}

func mustTestIntent(t testing.TB, catalog *gateway.Snapshot, plan *rebalance.Plan) []byte {
	t.Helper()
	intent, err := rebalance.AppendReplicaMoveIntent(nil, catalog, plan)
	if err != nil {
		t.Fatal(err)
	}
	return intent
}
