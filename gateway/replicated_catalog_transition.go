package gateway

import (
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replication"
)

func (current *Snapshot) validateReplicatedCatalogTransition(next *Snapshot) error {
	if err := current.validateReplicatedTableTransition(next); err != nil {
		return err
	}
	if err := current.validateDurableRequestLedgerCatalogTransition(next); err != nil {
		return err
	}
	if current == nil || len(current.replicatedShards) == 0 {
		return nil
	}
	for _, old := range current.replicatedShards {
		oldManifest := current.config.Manifests[old.manifest]
		oldMetadata, _ := oldManifest.ShardMetadataAt(int(old.shard))
		_, nextManifest := next.manifestOrdinal(oldManifest.Distribution())
		nextShardOrdinal, nextMetadata := manifestShardOrdinal(nextManifest, oldMetadata.ID)
		if nextShardOrdinal < 0 {
			continue
		}
		if nextMetadata.AllocationGeneration != oldMetadata.AllocationGeneration {
			continue
		}
		candidate, found := next.replicatedShardAt(oldManifest.Distribution(), oldMetadata.ID)
		if !found {
			return &CatalogError{Reason: fmt.Sprintf(
				"replicated shard %q/%q lost serving coordinates without an allocation transition",
				oldManifest.Distribution(), oldMetadata.ID,
			)}
		}
		if candidate.group != old.group {
			return &CatalogError{Reason: fmt.Sprintf(
				"replicated shard %q/%q changed Raft group within one allocation",
				oldManifest.Distribution(), oldMetadata.ID,
			)}
		}
		if !candidate.splitOrigin.equal(old.splitOrigin) || candidate.rangeIdentity != old.rangeIdentity ||
			candidate.lineageDigest != old.lineageDigest ||
			candidate.forwardingDigest != old.forwardingDigest {
			return &CatalogError{Reason: fmt.Sprintf(
				"replicated shard %q/%q changed logical range authority within one allocation",
				oldManifest.Distribution(), oldMetadata.ID,
			)}
		}
		if replicatedCommandFenceRegresses(old.command, candidate.command) {
			return &CatalogError{Reason: fmt.Sprintf(
				"replicated shard %q/%q regressed a serving generation",
				oldManifest.Distribution(), oldMetadata.ID,
			)}
		}
		if old.command.SchemaGeneration == candidate.command.SchemaGeneration && old.logicalSchema != candidate.logicalSchema ||
			old.command.SchemaGeneration != candidate.command.SchemaGeneration && old.logicalSchema != (replication.Digest{}) && old.logicalSchema == candidate.logicalSchema {
			return &CatalogError{Reason: "replicated shard changed or reused its logical schema without an exact schema transition"}
		}
		// Enrolling a non-serving target does not authorize a serving-roster
		// change. Do not let a catalog reload imply that membership completed:
		// an installed ReplicaSetVersion transition must certify that cut.
		if candidate.command.ReplicaSetVersion != old.command.ReplicaSetVersion ||
			!current.sameReplicaRoster(old, next, candidate) ||
			!current.sameRetiringSource(old, next, candidate) {
			return &CatalogError{Reason: fmt.Sprintf(
				"replicated shard %q/%q changed its roster without a membership transition",
				oldManifest.Distribution(), oldMetadata.ID,
			)}
		}
	}
	return nil
}

func (current *Snapshot) sameRetiringSource(old replicatedCatalogShard, next *Snapshot, candidate replicatedCatalogShard) bool {
	if old.hasRetiringSource != candidate.hasRetiringSource {
		return false
	}
	if !old.hasRetiringSource {
		return true
	}
	oldIndex := int(old.replicaBase) + int(old.replicaCount)
	newIndex := int(candidate.replicaBase) + int(candidate.replicaCount)
	return oldIndex < len(current.replicatedReplicas) && newIndex < len(next.replicatedReplicas) &&
		current.replicatedReplicas[oldIndex] == next.replicatedReplicas[newIndex]
}

func (current *Snapshot) advanceCatalogStateReplicaReplacement(
	next *Snapshot, grant membershipgrant.Grant,
) (*Snapshot, error) {
	if current == nil || next == nil || !grant.Valid() ||
		grant.CatalogGeneration != current.Generation() ||
		next.Generation() != current.Generation()+1 {
		return nil, &CatalogError{Reason: "invalid certified replica replacement cut"}
	}
	if err := current.validateRoutingTransition(next); err != nil {
		return nil, err
	}
	if err := current.validateCertifiedReplicaReplacement(next, grant); err != nil {
		return nil, err
	}
	return current.finishCatalogTransition(next)
}

func (current *Snapshot) validateCertifiedReplicaReplacement(
	next *Snapshot, grant membershipgrant.Grant,
) error {
	if err := current.validateReplicatedTableTransition(next); err != nil {
		return err
	}
	if current == nil || next == nil || !grant.Valid() ||
		len(current.replicatedShards) != len(next.replicatedShards) ||
		!current.replicatedCatalogCertifiesInitialGrant(grant) {
		return &CatalogError{Reason: "membership grant does not certify the current RF3 catalog"}
	}
	replaced := false
	for _, old := range current.replicatedShards {
		oldManifest := current.config.Manifests[old.manifest]
		oldMetadata, _ := oldManifest.ShardMetadataAt(int(old.shard))
		candidate, found := next.replicatedShardAt(oldManifest.Distribution(), oldMetadata.ID)
		if !found || candidate.group != old.group || candidate.allocation != old.allocation || candidate.logicalSchema != old.logicalSchema || !candidate.splitOrigin.equal(old.splitOrigin) {
			return &CatalogError{Reason: "replica replacement changed allocation identity"}
		}
		if old.group != grant.Group {
			if candidate.command != old.command ||
				!current.sameReplicaRoster(old, next, candidate) ||
				!current.sameRetiringSource(old, next, candidate) {
				return &CatalogError{Reason: "replica replacement changed an unrelated RF3 group"}
			}
			continue
		}
		if replaced {
			return &CatalogError{Reason: "replica replacement contains more than one certified group"}
		}
		if err := current.exactCertifiedReplicaReplacement(old, next, candidate, grant); err != nil {
			return err
		}
		replaced = true
	}
	if !replaced {
		return &CatalogError{Reason: "replica replacement group is absent"}
	}
	return nil
}

func (current *Snapshot) exactCertifiedReplicaReplacement(
	old replicatedCatalogShard,
	next *Snapshot,
	candidate replicatedCatalogShard,
	grant membershipgrant.Grant,
) error {
	if old.replicaCount != ServingReplicaCount || candidate.replicaCount != ServingReplicaCount ||
		old.hasRetiringSource || candidate.hasEnrolledTarget || !candidate.hasRetiringSource {
		return &CatalogError{Reason: "replica replacement transition slots are invalid"}
	}
	if old.command.ReplicaSetVersion != grant.InitialReplicaSetVersion ||
		candidate.command.ReplicaSetVersion <= old.command.ReplicaSetVersion ||
		candidate.command.ActivePolicyGeneration != old.command.ActivePolicyGeneration ||
		candidate.command.ProtectionEpoch != old.command.ProtectionEpoch ||
		candidate.command.OwnershipEpoch != old.command.OwnershipEpoch+1 ||
		candidate.command.SchemaGeneration != old.command.SchemaGeneration ||
		candidate.command.RelationManifestDigest != old.command.RelationManifestDigest ||
		candidate.command.RoutingVersion != old.command.RoutingVersion+1 ||
		candidate.command.RouteGeneration != old.command.RouteGeneration+1 {
		return &CatalogError{Reason: "replica replacement command is not the exact certified successor"}
	}
	if int(old.replicaBase)+ServingReplicaCount > len(current.replicatedReplicas) ||
		int(candidate.replicaBase)+ServingReplicaCount > len(next.replicatedReplicas) {
		return &CatalogError{Reason: "replica replacement roster is outside its certified catalog cut"}
	}
	changes := 0
	changedOrdinal := -1
	for ordinal := 0; ordinal < ServingReplicaCount; ordinal++ {
		before := current.replicatedReplicas[int(old.replicaBase)+ordinal]
		after := next.replicatedReplicas[int(candidate.replicaBase)+ordinal]
		if before == after {
			continue
		}
		if before.Member != grant.SourceMember || after.Member != grant.TargetMember ||
			[16]byte(after.Node) != grant.TargetNode {
			return &CatalogError{Reason: "replica replacement changes an uncertified roster ordinal"}
		}
		changes++
		changedOrdinal = ordinal
	}
	if changes != 1 {
		return &CatalogError{Reason: "replica replacement does not change exactly one source ordinal"}
	}
	retiringIndex := int(candidate.replicaBase) + int(candidate.replicaCount)
	if retiringIndex >= len(next.replicatedReplicas) {
		return &CatalogError{Reason: "replica replacement retiring-source identity is absent"}
	}
	retiring := next.replicatedReplicas[retiringIndex]
	if retiring != current.replicatedReplicas[int(old.replicaBase)+changedOrdinal] {
		return &CatalogError{Reason: "replica replacement retiring-source identity does not match the displaced voter"}
	}
	oldManifest := current.config.Manifests[old.manifest]
	nextManifest := next.config.Manifests[candidate.manifest]
	oldMetadata, ok := oldManifest.ShardMetadataAt(int(old.shard))
	if !ok || oldMetadata.Epoch == ^distribution.OwnershipEpoch(0) ||
		oldManifest.Version() == ^distribution.RoutingVersion(0) {
		return &CatalogError{Reason: "replica replacement source manifest cannot advance"}
	}
	targetEndpoint, ok := nextManifest.ShardLeaderAt(int(candidate.shard), changedOrdinal)
	if !ok {
		return &CatalogError{Reason: "replica replacement target manifest has no certified leader ordinal"}
	}
	expectedManifest, err := oldManifest.ReplaceShardLeader(
		int(old.shard), oldManifest.Version()+1, changedOrdinal,
		targetEndpoint, oldMetadata.Epoch+1,
	)
	if err != nil || !nextManifest.Equal(expectedManifest) {
		return &CatalogError{Reason: "replica replacement target manifest is not the exact source-to-target successor"}
	}
	return nil
}

func replicatedCommandFenceRegresses(old, next raftservice.CommandFence) bool {
	return next.ReplicaSetVersion < old.ReplicaSetVersion ||
		next.ActivePolicyGeneration < old.ActivePolicyGeneration ||
		next.ProtectionEpoch < old.ProtectionEpoch ||
		next.OwnershipEpoch < old.OwnershipEpoch ||
		next.SchemaGeneration < old.SchemaGeneration ||
		(next.SchemaGeneration == old.SchemaGeneration &&
			next.RelationManifestDigest != old.RelationManifestDigest) ||
		(next.SchemaGeneration != old.SchemaGeneration &&
			next.RelationManifestDigest == old.RelationManifestDigest) ||
		next.RoutingVersion < old.RoutingVersion ||
		next.RouteGeneration < old.RouteGeneration
}

func (oldSnapshot *Snapshot) sameReplicaRoster(
	old replicatedCatalogShard,
	nextSnapshot *Snapshot,
	next replicatedCatalogShard,
) bool {
	if old.replicaCount != next.replicaCount ||
		int(old.replicaBase)+int(old.replicaCount) > len(oldSnapshot.replicatedReplicas) ||
		int(next.replicaBase)+int(next.replicaCount) > len(nextSnapshot.replicatedReplicas) {
		return false
	}
	for ordinal := 0; ordinal < int(old.replicaCount); ordinal++ {
		oldReplica := oldSnapshot.replicatedReplicas[int(old.replicaBase)+ordinal]
		nextReplica := nextSnapshot.replicatedReplicas[int(next.replicaBase)+ordinal]
		// Reachability may change without replacing the member identity.
		// Endpoint IDs remain fenced; their resolved addresses are not roster fields.
		oldReplica.DataAddress, nextReplica.DataAddress = "", ""
		oldReplica.Address, nextReplica.Address = "", ""
		oldReplica.ControlAddress, nextReplica.ControlAddress = "", ""
		if oldReplica != nextReplica {
			return false
		}
	}
	return true
}
