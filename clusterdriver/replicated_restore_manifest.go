package clusterdriver

import (
	"io"

	"github.com/thesyncim/vibedb/internal/repldriver"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// ReplicatedRelationManifestForBinding computes the exact state-machine schema
// digest from opened SQL/index definitions at an explicitly supplied binding.
// It does not acquire serving authority, prepare apply storage, or mutate rows.
func (d *Database) ReplicatedRelationManifestForBinding(identity ReplicatedShardStoreIdentity, placement ReplicatedPlacementProfile, binding ReplicatedShardStoreBinding) ([32]byte, error) {
	connector := d.ConnectorHost()
	if connector == nil {
		return [32]byte{}, sqldriver.ErrDatabaseClosed
	}
	connector.Lock()
	defer connector.Unlock()
	if connector.Closed() || connector.Driver() == nil {
		return [32]byte{}, sqldriver.ErrDatabaseClosed
	}
	core, ok := sqldriver.AsDriverStoreOps(connector.Driver())
	if !ok {
		return [32]byte{}, sqldriver.ErrDatabaseClosed
	}
	core.RLock()
	defer core.RUnlock()
	if core.Closed() || core.Catalog().getReplicatedShardStore() == nil || !core.Catalog().getReplicatedShardStore().Equal(identity) {
		return [32]byte{}, ErrReplicatedShardStoreIdentityMismatch
	}
	return replicatedRestoreManifestAt(core, identity, placement, binding)
}

func replicatedRestoreManifestAt(core sqldriver.DriverStoreOps, identity ReplicatedShardStoreIdentity, placement ReplicatedPlacementProfile, binding ReplicatedShardStoreBinding) ([32]byte, error) {
	projected := ownedReplicatedShardStoreIdentity(identity)
	projected.Binding = binding
	if projected.RelationSchemaGeneration != binding.Authority.SchemaGeneration {
		return [32]byte{}, ErrReplicatedRestoreStageProof
	}
	apply := ReplicatedApplyIdentity{ValidationProfile: uint8(repldriver.ValidationDeterministicMutation), ValidationDigest: replicatedApplyProfileDigest(projected, placement), Placement: placement}
	relations, err := replicatedApplyRelations(projected, apply, core, &ReplicatedApply{})
	if err != nil {
		return [32]byte{}, err
	}
	return repldriver.RestoreRelationManifest(replicatedStateBindingAt(projected, placement.Range), relations)
}

func restoreSourceSchemaBinding(target ReplicatedShardStoreBinding, source repldriver.Binding) ReplicatedShardStoreBinding {
	target.ClusterID = [16]byte(source.ClusterID)
	target.ClusterIncarnation = [16]byte(source.ClusterIncarnation)
	target.TopologyRecoveryEpoch = source.TopologyRecoveryEpoch
	target.Distribution = source.Distribution
	target.Shard = source.Shard
	target.AllocationGeneration = source.AllocationGeneration
	target.ShardIncarnation = [16]byte(source.ShardIncarnation)
	target.GroupID = [16]byte(source.GroupID)
	target.Authority = ReplicatedAuthorityProfile{ActivePolicyGeneration: source.ActivePolicyGeneration, ProtectionEpoch: source.ProtectionEpoch, OwnershipEpoch: source.OwnershipEpoch, SchemaGeneration: source.SchemaGeneration, RoutingVersion: source.RoutingVersion, RouteGeneration: source.RouteGeneration}
	return target
}

// VerifyReplicatedRestoreImage authenticates source bytes and computes the
// unchanged relation image under the destination validation domain. This can
// verify sealed receipts without opening live SQL/WAL files.
func VerifyReplicatedRestoreImage(identity ReplicatedShardStoreIdentity, apply ReplicatedApplyIdentity, reader io.Reader) (repldriver.SnapshotArtifactManifest, [32]byte, error) {
	if err := validateReplicatedShardStoreIdentity(identity); err != nil {
		return repldriver.SnapshotArtifactManifest{}, [32]byte{}, err
	}
	if apply.ValidationDigest != replicatedApplyProfileDigest(identity, apply.Placement) {
		return repldriver.SnapshotArtifactManifest{}, [32]byte{}, ErrReplicatedRestoreStageProof
	}
	profiles := make([]repldriver.RestoreImageProfile, len(identity.Relations))
	logical := replicatedRelationApplyManifestDigest(identity)
	for i, r := range identity.Relations {
		profiles[i].Name = r.Table
		profiles[i].ValidationDigest = apply.ValidationDigest
		if r.Kind == ReplicatedShardRelationGlobalIndex {
			profiles[i].ValidationDigest = replicatedGlobalIndexValidationDigest(identity, r, logical)
		}
	}
	return repldriver.RehashRestoreImage(reader, profiles)
}
