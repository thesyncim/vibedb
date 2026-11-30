package rebalance

import (
	"testing"

	"github.com/thesyncim/vibedb/distribution"
)

// A published split child's manifest names its replicas by native endpoint.
var nativeNamedMoveLeaders = []distribution.EndpointID{"source-native", "donor-native", "other-native"}

func TestPlanReplicaMoveResolvesEitherManifestAliasOfTheRetiringReplica(t *testing.T) {
	for _, test := range []struct {
		name    string
		leaders []distribution.EndpointID
		source  distribution.EndpointID
		want    distribution.EndpointID
	}{
		{name: "data-named shard by data alias", leaders: []distribution.EndpointID{"source", "donor", "other"},
			source: "source", want: "source"},
		{name: "native-named shard by its manifest leader", leaders: nativeNamedMoveLeaders,
			source: "source-native", want: "source-native"},
		{name: "native-named shard by data alias", leaders: nativeNamedMoveLeaders,
			source: "source", want: "source-native"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cut := failedReplicaTestCutWithLeaders(t, 1, test.leaders)
			target := cut.Candidates[0]
			plan, err := PlanReplicaMove(cut.Catalog, cut.Publication, MoveRequest{
				Distribution: "data", Shard: "all", Group: cut.Certificate.Group,
				RetiringMember: 1, SnapshotSourceMember: 2, TargetMember: target.Member,
				Source: test.source, Target: target.Endpoint,
			})
			if err != nil {
				t.Fatalf("PlanReplicaMove: %v", err)
			}
			if got := plan.Request().Source; got != test.want {
				t.Fatalf("plan source = %q, want manifest leader %q", got, test.want)
			}
			leader, ok := plan.TargetManifest().ShardLeaderAt(0, 0)
			if !ok || leader != target.Endpoint {
				t.Fatalf("target manifest leader 0 = %q, want %q", leader, target.Endpoint)
			}
		})
	}
	cut := failedReplicaTestCutWithLeaders(t, 1, nativeNamedMoveLeaders)
	for _, source := range []distribution.EndpointID{"source-control", "donor-native"} {
		if _, err := PlanReplicaMove(cut.Catalog, cut.Publication, MoveRequest{
			Distribution: "data", Shard: "all", Group: cut.Certificate.Group,
			RetiringMember: 1, SnapshotSourceMember: 2, TargetMember: cut.Candidates[0].Member,
			Source: source, Target: cut.Candidates[0].Endpoint,
		}); err == nil {
			t.Fatalf("source %q that does not name the retiring replica was accepted", source)
		}
	}
}

func TestFailedReplicaReplacementPlansNativeNamedShard(t *testing.T) {
	cut := failedReplicaTestCutWithLeaders(t, 1, nativeNamedMoveLeaders)
	planned, err := PlanFailedReplicaReplacement(cut)
	if err != nil {
		t.Fatalf("PlanFailedReplicaReplacement: %v", err)
	}
	if got := planned.Plan.Request().Source; got != "source-native" {
		t.Fatalf("plan source = %q, want manifest leader source-native", got)
	}
}
