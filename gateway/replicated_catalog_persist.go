package gateway

import (
	"encoding/hex"
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
)

type persistedReplicatedShard struct {
	Distribution           string                          `json:"distribution"`
	Shard                  string                          `json:"shard"`
	AllocationGeneration   uint64                          `json:"allocation_generation"`
	ClusterID              string                          `json:"cluster_id"`
	ClusterIncarnation     string                          `json:"cluster_incarnation"`
	TopologyRecoveryEpoch  uint64                          `json:"topology_recovery_epoch"`
	ShardIncarnation       string                          `json:"shard_incarnation"`
	GroupID                string                          `json:"group_id"`
	ReplicaSetVersion      uint64                          `json:"replica_set_version"`
	ActivePolicyGeneration uint64                          `json:"active_policy_generation"`
	ProtectionEpoch        uint64                          `json:"protection_epoch"`
	OwnershipEpoch         uint64                          `json:"ownership_epoch"`
	SchemaGeneration       uint64                          `json:"schema_generation"`
	RelationManifestDigest string                          `json:"relation_manifest_digest"`
	LogicalSchemaDigest    string                          `json:"logical_schema_digest"`
	RangeIdentity          string                          `json:"range_identity"`
	LineageDigest          string                          `json:"lineage_digest"`
	ForwardingRuleDigest   string                          `json:"forwarding_rule_digest"`
	RoutingVersion         uint64                          `json:"routing_version"`
	RouteGeneration        uint64                          `json:"route_generation"`
	Replicas               []persistedReplicatedReplica    `json:"replicas"`
	EnrolledTarget         *persistedReplicatedReplica     `json:"enrolled_target,omitempty"`
	RetiringSource         *persistedReplicatedReplica     `json:"retiring_source,omitempty"`
	SplitOrigin            *persistedReplicatedSplitOrigin `json:"split_origin,omitempty"`
}

type persistedReplicatedReplica struct {
	Member          uint64 `json:"member"`
	Node            string `json:"node"`
	StoreID         string `json:"store_id"`
	NodeIncarnation uint64 `json:"node_incarnation"`
	Endpoint        string `json:"endpoint"`
	NativeEndpoint  string `json:"native_endpoint"`
	ControlEndpoint string `json:"control_endpoint"`
}

func persistedReplicatedDescriptors(
	descriptors []ReplicatedShardDescriptor,
) []persistedReplicatedShard {
	if len(descriptors) == 0 {
		return nil
	}
	persisted := make([]persistedReplicatedShard, len(descriptors))
	for ordinal, descriptor := range descriptors {
		entry := persistedReplicatedShard{
			Distribution: string(descriptor.Distribution), Shard: string(descriptor.Shard),
			AllocationGeneration:   uint64(descriptor.AllocationGeneration),
			ClusterID:              hex.EncodeToString(descriptor.Group.ClusterID[:]),
			ClusterIncarnation:     hex.EncodeToString(descriptor.Group.ClusterIncarnation[:]),
			TopologyRecoveryEpoch:  descriptor.Group.TopologyRecoveryEpoch,
			ShardIncarnation:       hex.EncodeToString(descriptor.Group.ShardIncarnation[:]),
			GroupID:                hex.EncodeToString(descriptor.Group.GroupID[:]),
			ReplicaSetVersion:      descriptor.Command.ReplicaSetVersion,
			ActivePolicyGeneration: descriptor.Command.ActivePolicyGeneration,
			ProtectionEpoch:        descriptor.Command.ProtectionEpoch,
			OwnershipEpoch:         descriptor.Command.OwnershipEpoch,
			SchemaGeneration:       descriptor.Command.SchemaGeneration,
			RelationManifestDigest: hex.EncodeToString(
				descriptor.Command.RelationManifestDigest[:],
			),
			LogicalSchemaDigest:  hex.EncodeToString(descriptor.LogicalSchemaDigest[:]),
			RangeIdentity:        hex.EncodeToString(descriptor.RangeIdentity[:]),
			LineageDigest:        hex.EncodeToString(descriptor.LineageDigest[:]),
			ForwardingRuleDigest: hex.EncodeToString(descriptor.ForwardingRuleDigest[:]),
			RoutingVersion:       descriptor.Command.RoutingVersion,
			RouteGeneration:      descriptor.Command.RouteGeneration,
			Replicas:             make([]persistedReplicatedReplica, len(descriptor.Replicas)),
			SplitOrigin:          descriptor.SplitOrigin.persist(),
		}
		for replicaOrdinal, replica := range descriptor.Replicas {
			entry.Replicas[replicaOrdinal] = persistReplicatedReplica(replica)
		}
		if descriptor.EnrolledTarget != nil {
			target := persistReplicatedReplica(*descriptor.EnrolledTarget)
			entry.EnrolledTarget = &target
		}
		if descriptor.RetiringSource != nil {
			source := persistReplicatedReplica(*descriptor.RetiringSource)
			entry.RetiringSource = &source
		}
		persisted[ordinal] = entry
	}
	return persisted
}

func persistReplicatedReplica(replica ReplicatedReplicaDescriptor) persistedReplicatedReplica {
	return persistedReplicatedReplica{
		Member: replica.Member, Node: hex.EncodeToString(replica.Node[:]),
		StoreID: hex.EncodeToString(replica.StoreID[:]), NodeIncarnation: replica.NodeIncarnation,
		Endpoint: string(replica.Endpoint), NativeEndpoint: string(replica.NativeEndpoint),
		ControlEndpoint: string(replica.ControlEndpoint),
	}
}

func (pc persistedCatalog) replicatedDescriptors() ([]ReplicatedShardDescriptor, error) {
	if len(pc.ReplicatedShards) == 0 {
		return nil, nil
	}
	descriptors := make([]ReplicatedShardDescriptor, len(pc.ReplicatedShards))
	for ordinal, persisted := range pc.ReplicatedShards {
		group := raftmember.GroupKey{TopologyRecoveryEpoch: persisted.TopologyRecoveryEpoch}
		if err := decodeFixed16Hex(persisted.ClusterID, &group.ClusterID); err != nil {
			return nil, &CatalogError{Reason: "replicated shard cluster id: " + err.Error()}
		}
		if err := decodeFixed16Hex(persisted.ClusterIncarnation, &group.ClusterIncarnation); err != nil {
			return nil, &CatalogError{Reason: "replicated shard cluster incarnation: " + err.Error()}
		}
		if err := decodeFixed16Hex(persisted.ShardIncarnation, &group.ShardIncarnation); err != nil {
			return nil, &CatalogError{Reason: "replicated shard incarnation: " + err.Error()}
		}
		if err := decodeFixed16Hex(persisted.GroupID, &group.GroupID); err != nil {
			return nil, &CatalogError{Reason: "replicated shard group id: " + err.Error()}
		}
		var relationManifestDigest [32]byte
		if err := decodeFixed32Hex(
			persisted.RelationManifestDigest,
			&relationManifestDigest,
		); err != nil {
			return nil, &CatalogError{
				Reason: "replicated shard relation manifest digest: " + err.Error(),
			}
		}
		var rangeIdentity, lineageDigest, forwardingRuleDigest, logicalSchemaDigest [32]byte
		for _, item := range []struct {
			name string
			raw  string
			dst  *[32]byte
		}{
			{"range identity", persisted.RangeIdentity, &rangeIdentity},
			{"logical schema digest", persisted.LogicalSchemaDigest, &logicalSchemaDigest},
			{"lineage digest", persisted.LineageDigest, &lineageDigest},
			{"forwarding rule digest", persisted.ForwardingRuleDigest, &forwardingRuleDigest},
		} {
			if err := decodeFixed32Hex(item.raw, item.dst); err != nil {
				return nil, &CatalogError{Reason: "replicated shard " + item.name + ": " + err.Error()}
			}
		}
		descriptor := ReplicatedShardDescriptor{
			Distribution: distribution.DistributionName(persisted.Distribution),
			Shard:        distribution.ShardID(persisted.Shard), Group: group,
			AllocationGeneration: distribution.ShardAllocationGeneration(persisted.AllocationGeneration),
			RangeIdentity:        replication.Digest(rangeIdentity),
			LogicalSchemaDigest:  replication.Digest(logicalSchemaDigest),
			LineageDigest:        replication.Digest(lineageDigest),
			ForwardingRuleDigest: replication.Digest(forwardingRuleDigest),
			Command: raftservice.CommandFence{
				ReplicaSetVersion:      persisted.ReplicaSetVersion,
				ActivePolicyGeneration: persisted.ActivePolicyGeneration,
				ProtectionEpoch:        persisted.ProtectionEpoch,
				OwnershipEpoch:         persisted.OwnershipEpoch,
				SchemaGeneration:       persisted.SchemaGeneration,
				RelationManifestDigest: relationManifestDigest,
				RoutingVersion:         persisted.RoutingVersion,
				RouteGeneration:        persisted.RouteGeneration,
			},
			Replicas:    make([]ReplicatedReplicaDescriptor, len(persisted.Replicas)),
			SplitOrigin: persisted.SplitOrigin.open(),
		}
		for replicaOrdinal, replica := range persisted.Replicas {
			decoded, err := openPersistedReplicatedReplica(replica)
			if err != nil {
				return nil, err
			}
			descriptor.Replicas[replicaOrdinal] = decoded
		}
		if persisted.EnrolledTarget != nil {
			target, err := openPersistedReplicatedReplica(*persisted.EnrolledTarget)
			if err != nil {
				return nil, err
			}
			descriptor.EnrolledTarget = &target
		}
		if persisted.RetiringSource != nil {
			source, err := openPersistedReplicatedReplica(*persisted.RetiringSource)
			if err != nil {
				return nil, err
			}
			descriptor.RetiringSource = &source
		}
		descriptors[ordinal] = descriptor
	}
	return descriptors, nil
}

func openPersistedReplicatedReplica(
	replica persistedReplicatedReplica,
) (ReplicatedReplicaDescriptor, error) {
	var node rafttransport.NodeID
	var storeID [16]byte
	if err := decodeFixed16Hex(replica.Node, (*[16]byte)(&node)); err != nil {
		return ReplicatedReplicaDescriptor{}, &CatalogError{Reason: "replicated replica node: " + err.Error()}
	}
	if err := decodeFixed16Hex(replica.StoreID, &storeID); err != nil {
		return ReplicatedReplicaDescriptor{}, &CatalogError{Reason: "replicated replica store: " + err.Error()}
	}
	return ReplicatedReplicaDescriptor{
		Member: replica.Member, Node: node, StoreID: storeID,
		NodeIncarnation: replica.NodeIncarnation,
		Endpoint:        distribution.EndpointID(replica.Endpoint),
		NativeEndpoint:  distribution.EndpointID(replica.NativeEndpoint),
		ControlEndpoint: distribution.EndpointID(replica.ControlEndpoint),
	}, nil
}

func decodeFixed16Hex(encoded string, destination *[16]byte) error {
	if destination == nil || len(encoded) != hex.EncodedLen(len(destination)) {
		return fmt.Errorf("must contain exactly %d hexadecimal bytes", len(destination))
	}
	decoded, err := hex.Decode(destination[:], []byte(encoded))
	if err != nil || decoded != len(destination) {
		return fmt.Errorf("must contain exactly %d hexadecimal bytes", len(destination))
	}
	return nil
}

func decodeFixed32Hex(encoded string, destination *[32]byte) error {
	if destination == nil || len(encoded) != hex.EncodedLen(len(destination)) {
		return fmt.Errorf("must contain exactly %d hexadecimal bytes", len(destination))
	}
	decoded, err := hex.Decode(destination[:], []byte(encoded))
	if err != nil || decoded != len(destination) {
		return fmt.Errorf("must contain exactly %d hexadecimal bytes", len(destination))
	}
	return nil
}
