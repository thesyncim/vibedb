package gateway

import (
	"bytes"
	"crypto/sha256"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replication"
)

// ReplicatedSplitOrigin is a compact live-allocation checkpoint, not an
// operation history. It survives terminal operation GC and identifies the
// original provisioned template without walking an ancestry chain.
type ReplicatedSplitOrigin struct {
	RootGroup, ParentGroup               raftmember.GroupKey
	Operation, PlanDigest, CutoverDigest [32]byte
	SchemaGeneration                     uint64
	RelationManifestDigest               [32]byte
	Child                                uint8
	Creation                             ReplicatedSplitCreation
	receipts                             *splitReceiptPath
}

// ReplicatedSplitCreation is the child's state as published by the same
// catalog CAS that created it: its initial range, its Command at that CAS, and
// the replica-0 member its SQL binding was planned with. Later re-splits,
// moves and schema changes advance the live descriptor, so only this record
// lets a gateway recompute the child's immutable split-source preimage. Every
// split origin carries one, immutable for the life of the allocation.
type ReplicatedSplitCreation struct {
	Range  distribution.KeyRange
	Fence  raftservice.CommandFence
	Member uint64
}

type persistedReplicatedSplitCreation struct {
	RangeStart             [8]byte  `json:"range_start"`
	RangeEnd               [8]byte  `json:"range_end"`
	RangeEndMax            bool     `json:"range_end_max"`
	ReplicaSetVersion      uint64   `json:"replica_set_version"`
	ActivePolicyGeneration uint64   `json:"active_policy_generation"`
	ProtectionEpoch        uint64   `json:"protection_epoch"`
	OwnershipEpoch         uint64   `json:"ownership_epoch"`
	SchemaGeneration       uint64   `json:"schema_generation"`
	RelationManifestDigest [32]byte `json:"relation_manifest_digest"`
	RoutingVersion         uint64   `json:"routing_version"`
	RouteGeneration        uint64   `json:"route_generation"`
	Member                 uint64   `json:"member"`
}

func persistReplicatedSplitCreation(creation ReplicatedSplitCreation) persistedReplicatedSplitCreation {
	fence := creation.Fence
	return persistedReplicatedSplitCreation{RangeStart: creation.Range.Start, RangeEnd: creation.Range.End.Point,
		RangeEndMax: creation.Range.End.Max, ReplicaSetVersion: fence.ReplicaSetVersion,
		ActivePolicyGeneration: fence.ActivePolicyGeneration, ProtectionEpoch: fence.ProtectionEpoch,
		OwnershipEpoch: fence.OwnershipEpoch, SchemaGeneration: fence.SchemaGeneration,
		RelationManifestDigest: fence.RelationManifestDigest, RoutingVersion: fence.RoutingVersion,
		RouteGeneration: fence.RouteGeneration, Member: creation.Member}
}

func openReplicatedSplitCreation(creation persistedReplicatedSplitCreation) ReplicatedSplitCreation {
	return ReplicatedSplitCreation{
		Range: distribution.KeyRange{Start: creation.RangeStart,
			End: distribution.KeyspaceEnd{Point: creation.RangeEnd, Max: creation.RangeEndMax}},
		Fence: raftservice.CommandFence{ReplicaSetVersion: creation.ReplicaSetVersion,
			ActivePolicyGeneration: creation.ActivePolicyGeneration, ProtectionEpoch: creation.ProtectionEpoch,
			OwnershipEpoch: creation.OwnershipEpoch, SchemaGeneration: creation.SchemaGeneration,
			RelationManifestDigest: creation.RelationManifestDigest, RoutingVersion: creation.RoutingVersion,
			RouteGeneration: creation.RouteGeneration},
		Member: creation.Member,
	}
}

type persistedReplicatedSplitGroup struct {
	ClusterID             [16]byte `json:"cluster_id"`
	ClusterIncarnation    [16]byte `json:"cluster_incarnation"`
	TopologyRecoveryEpoch uint64   `json:"topology_recovery_epoch"`
	ShardIncarnation      [16]byte `json:"shard_incarnation"`
	GroupID               [16]byte `json:"group_id"`
}

type persistedReplicatedSplitOrigin struct {
	RootGroup              persistedReplicatedSplitGroup    `json:"root_group"`
	ParentGroup            persistedReplicatedSplitGroup    `json:"parent_group"`
	Operation              [32]byte                         `json:"operation"`
	PlanDigest             [32]byte                         `json:"plan_digest"`
	CutoverDigest          [32]byte                         `json:"cutover_digest"`
	SchemaGeneration       uint64                           `json:"schema_generation"`
	RelationManifestDigest [32]byte                         `json:"relation_manifest_digest"`
	Child                  uint8                            `json:"child"`
	Creation               persistedReplicatedSplitCreation `json:"creation"`
	Receipts               []byte                           `json:"receipt_path,omitempty"`
}

func persistReplicatedSplitOrigin(origin *ReplicatedSplitOrigin) *persistedReplicatedSplitOrigin {
	if origin == nil {
		return nil
	}
	return &persistedReplicatedSplitOrigin{RootGroup: persistedReplicatedSplitGroup(origin.RootGroup), ParentGroup: persistedReplicatedSplitGroup(origin.ParentGroup),
		Operation: origin.Operation, PlanDigest: origin.PlanDigest, CutoverDigest: origin.CutoverDigest, SchemaGeneration: origin.SchemaGeneration,
		RelationManifestDigest: origin.RelationManifestDigest, Child: origin.Child,
		Creation: persistReplicatedSplitCreation(origin.Creation), Receipts: origin.receipts.bytes()}
}

func openReplicatedSplitOrigin(origin *persistedReplicatedSplitOrigin) *ReplicatedSplitOrigin {
	if origin == nil {
		return nil
	}
	var receipts *splitReceiptPath
	if len(origin.Receipts) != 0 {
		receipts = &splitReceiptPath{raw: origin.Receipts}
	}
	return &ReplicatedSplitOrigin{RootGroup: raftmember.GroupKey(origin.RootGroup), ParentGroup: raftmember.GroupKey(origin.ParentGroup),
		Operation: origin.Operation, PlanDigest: origin.PlanDigest, CutoverDigest: origin.CutoverDigest, SchemaGeneration: origin.SchemaGeneration,
		RelationManifestDigest: origin.RelationManifestDigest, Child: origin.Child,
		Creation: openReplicatedSplitCreation(origin.Creation), receipts: receipts}
}

func cloneReplicatedSplitOrigin(origin *ReplicatedSplitOrigin) *ReplicatedSplitOrigin {
	if origin == nil {
		return nil
	}
	copy := *origin
	return &copy
}

func validReplicatedSplitOrigin(origin *ReplicatedSplitOrigin, descriptor ReplicatedShardDescriptor) bool {
	if origin == nil {
		return true
	}
	return validReplicatedCatalogGroup(origin.RootGroup) && validReplicatedCatalogGroup(origin.ParentGroup) &&
		origin.RootGroup.ClusterID == descriptor.Group.ClusterID && origin.RootGroup.ClusterIncarnation == descriptor.Group.ClusterIncarnation &&
		origin.RootGroup.TopologyRecoveryEpoch == descriptor.Group.TopologyRecoveryEpoch &&
		origin.ParentGroup.ClusterID == descriptor.Group.ClusterID && origin.ParentGroup.ClusterIncarnation == descriptor.Group.ClusterIncarnation &&
		origin.ParentGroup.TopologyRecoveryEpoch == descriptor.Group.TopologyRecoveryEpoch &&
		origin.RootGroup != descriptor.Group && origin.ParentGroup != descriptor.Group &&
		origin.Operation != ([32]byte{}) && origin.PlanDigest != ([32]byte{}) && origin.CutoverDigest != ([32]byte{}) &&
		origin.SchemaGeneration != 0 && origin.SchemaGeneration <= descriptor.Command.SchemaGeneration &&
		origin.RelationManifestDigest != ([32]byte{}) && origin.Child < 3 &&
		validReplicatedSplitCreation(origin, descriptor) && origin.receipts.valid()
}

// A creation checkpoint is the child's own first Command, so it carries the
// origin's schema generation and can only lag, never lead, the live fence.
func validReplicatedSplitCreation(origin *ReplicatedSplitOrigin, descriptor ReplicatedShardDescriptor) bool {
	creation := origin.Creation
	return creation.Range.Valid() && creation.Member != 0 && creation.Fence.Valid() &&
		creation.Fence.SchemaGeneration == origin.SchemaGeneration &&
		!replicatedCommandFenceRegresses(creation.Fence, descriptor.Command)
}

func sameReplicatedSplitOrigin(left, right *ReplicatedSplitOrigin) bool {
	if left == nil || right == nil {
		return left == right
	}
	// Creation is a comparable value, so the allocation-immutability checks
	// that compare origins also forbid rewriting it.
	if left.receipts == right.receipts {
		return *left == *right
	}
	a, b := *left, *right
	a.receipts, b.receipts = nil, nil
	return a == b && bytes.Equal(left.receipts.bytes(), right.receipts.bytes())
}

// ChildAuthority derives all three immutable child identities from the
// certified parent, using the same domain separation for creation and replay.
func (o *ReplicatedSplitOrigin) ChildAuthority(parentRange, lineage, forwarding replication.Digest) (replication.Digest, replication.Digest, replication.Digest) {
	return o.childDigest("range", parentRange), o.childDigest("lineage", lineage), o.childDigest("forwarding", forwarding)
}

func (o *ReplicatedSplitOrigin) childDigest(domain string, parent replication.Digest) replication.Digest {
	hash := sha256.New()
	_, _ = hash.Write([]byte("vibedb/certified-split-child/"))
	_, _ = hash.Write([]byte(domain))
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write(parent[:])
	_, _ = hash.Write(o.Operation[:])
	_, _ = hash.Write(o.CutoverDigest[:])
	_, _ = hash.Write([]byte{o.Child})
	var result replication.Digest
	_ = hash.Sum(result[:0])
	return result
}
