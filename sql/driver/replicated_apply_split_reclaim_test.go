//go:build !norepl

package driver

import (
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// Compile-time check matching internal/splitcontroller.splitSourceCaptureReclaimer
// and internal/splitcontroller.splitSourceRuntime.
var _ interface {
	RangeSplitSnapshot() (*replicatedstate.ReadSnapshot, error)
	BeginRangeSplitCapture(*rangesplit.Partitioner) (*rangesplit.SourceCapture, error)
	RangeSplitRelationManifestDigest() ([32]byte, error)
	RangeSplitCaptureCount() (uint64, error)
	ActiveRangeSplitCapture(*rangesplit.Partitioner) (*rangesplit.SourceCapture, error)
	ReclaimRetiredSplitCapture([32]byte, uint64, int) (bool, error)
	RangeSplitCaptureHeaderDigest(*rangesplit.Partitioner) ([32]byte, bool, error)
} = (*ReplicatedApply)(nil)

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
