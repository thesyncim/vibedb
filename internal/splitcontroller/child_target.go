package splitcontroller

import (
	"crypto/sha256"
	"net"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/store"
)

// ChildTarget freezes the prepared first-leader destination for one
// non-retained child. SQL must already be bound to the exact final WAL identity
// derived by BindingForNewWAL. None of these fields grants serving authority.
type ChildTarget struct {
	Child             uint8
	Endpoint          distribution.EndpointID
	Replicas          []ChildReplicaTarget
	ReplicaSetVersion uint64
	// RelationManifestDigest is the portable validated schema-image digest
	// shared by every replica. Replica.SQL.RelationManifestDigest remains the
	// exact replica-local storage/catalog digest and is allowed to differ.
	RelationManifestDigest [sha256.Size]byte
	WAL                    raftstore.Identity
	TopologyRecoveryEpoch  uint64
	Authority              clusterdriver.ReplicatedAuthorityProfile
	SQL                    clusterdriver.ReplicatedShardStoreIdentity
	LocalIndexes           []store.IndexDefinition
}

func (target *ChildTarget) replicaIndex(member uint64) int {
	for index := range target.Replicas {
		if target.Replicas[index].Member == member {
			return index
		}
	}
	return -1
}

func groupFromChildTarget(target ChildTarget) raftmember.GroupKey {
	return raftmember.GroupKey{
		ClusterID: target.WAL.ClusterID, ClusterIncarnation: target.WAL.ClusterIncarnation,
		TopologyRecoveryEpoch: target.TopologyRecoveryEpoch,
		ShardIncarnation:      target.WAL.ShardIncarnation, GroupID: target.WAL.GroupID,
	}
}

func commandFenceFromChildTarget(target ChildTarget) raftservice.CommandFence {
	return raftservice.CommandFence{
		ReplicaSetVersion:      target.ReplicaSetVersion,
		ActivePolicyGeneration: target.Authority.ActivePolicyGeneration,
		ProtectionEpoch:        target.Authority.ProtectionEpoch,
		OwnershipEpoch:         target.Authority.OwnershipEpoch,
		SchemaGeneration:       target.Authority.SchemaGeneration,
		RelationManifestDigest: target.RelationManifestDigest,
		RoutingVersion:         target.Authority.RoutingVersion,
		RouteGeneration:        target.Authority.RouteGeneration,
	}
}

func trustDomainFromChildTarget(target ChildTarget) rafttransport.TrustDomain {
	return rafttransport.TrustDomain{
		ClusterID: target.WAL.ClusterID, ClusterIncarnation: target.WAL.ClusterIncarnation,
	}
}

// ChildReplicaTarget is one exact pre-published RF3 member route. A split plan
// carries the complete voter set because DNS and an uncommitted catalog cannot
// establish member, node, store, or certificate identity.
type ChildReplicaTarget struct {
	Member          uint64
	Node            rafttransport.NodeID
	StoreID         [16]byte
	NodeIncarnation uint64
	Endpoint        distribution.EndpointID
	NativeEndpoint  distribution.EndpointID
	ControlEndpoint distribution.EndpointID
	// Endpoints are logical catalog names. These addresses freeze their exact
	// transport destinations into the preparation and receipt. All three may
	// be absent only for the older literal-endpoint representation.
	PeerAddress    string
	NativeAddress  string
	ControlAddress string
	// SnapshotAddress is the exact authenticated TrafficSnapshot listener for
	// artifact staging. It is provisioned by the gateway inventory and verified
	// by the destination before the preparation receipt is issued.
	SnapshotAddress string

	// The remaining fields are the replica-local prepared runtime authority.
	// WAL member/store identity, physical roots, SQL storage/log identity, and
	// the apply target are deliberately distinct on every RF3 member.
	WAL               raftstore.Identity
	WALPath           string
	SQLPath           string
	RuntimeRoot       string
	SQL               clusterdriver.ReplicatedShardStoreIdentity
	Apply             clusterdriver.ReplicatedApplyIdentity
	CertificateDigest [sha256.Size]byte
}

// Target returns a detached child target.
func (p *Plan) Target(child uint8) (ChildTarget, bool) {
	if p == nil || int(child) >= int(p.childCount) {
		return ChildTarget{}, false
	}
	target := p.targets[child]
	if target.Endpoint == "" {
		return ChildTarget{}, false
	}
	return cloneChildTarget(target), true
}

func cloneChildTarget(target ChildTarget) ChildTarget {
	target.LocalIndexes = cloneSplitLocalIndexes(target.LocalIndexes)
	target.Endpoint = distribution.EndpointID(strings.Clone(string(target.Endpoint)))
	target.Replicas = append([]ChildReplicaTarget(nil), target.Replicas...)
	for index := range target.Replicas {
		replica := &target.Replicas[index]
		replica.Endpoint = distribution.EndpointID(strings.Clone(string(replica.Endpoint)))
		replica.NativeEndpoint = distribution.EndpointID(strings.Clone(string(replica.NativeEndpoint)))
		replica.ControlEndpoint = distribution.EndpointID(strings.Clone(string(replica.ControlEndpoint)))
		replica.PeerAddress = strings.Clone(replica.PeerAddress)
		replica.NativeAddress = strings.Clone(replica.NativeAddress)
		replica.ControlAddress = strings.Clone(replica.ControlAddress)
		replica.SnapshotAddress = strings.Clone(replica.SnapshotAddress)
		replica.WAL.Distribution = strings.Clone(replica.WAL.Distribution)
		replica.WAL.Shard = strings.Clone(replica.WAL.Shard)
		replica.WALPath = strings.Clone(replica.WALPath)
		replica.SQLPath = strings.Clone(replica.SQLPath)
		replica.RuntimeRoot = strings.Clone(replica.RuntimeRoot)
		replica.SQL = replica.SQL.Clone()
		replica.Apply.Storage = strings.Clone(replica.Apply.Storage)
		replica.Apply.CaptureStorage = strings.Clone(replica.Apply.CaptureStorage)
		replica.Apply.Placement = replica.Apply.Placement.Clone()
	}
	target.WAL.Distribution = strings.Clone(target.WAL.Distribution)
	target.WAL.Shard = strings.Clone(target.WAL.Shard)
	target.SQL = target.SQL.Clone()
	return target
}

const maxPreparedChildPathBytes = 4096

func validPreparedChildReplicas(
	descriptor autosplit.SplitChildIdentity,
	collection string,
	target ChildTarget,
) bool {
	if len(target.Replicas) == 0 {
		return false
	}
	for index := range target.Replicas {
		replica := target.Replicas[index]
		if !canonicalPreparedChildPath(replica.RuntimeRoot) ||
			!canonicalPreparedChildPath(replica.WALPath) ||
			!canonicalPreparedChildPath(replica.SQLPath) ||
			replica.WALPath == replica.SQLPath || replica.WALPath == replica.RuntimeRoot ||
			replica.SQLPath == replica.RuntimeRoot ||
			!pathWithinPreparedRoot(replica.RuntimeRoot, replica.WALPath) ||
			!pathWithinPreparedRoot(replica.RuntimeRoot, replica.SQLPath) ||
			replica.CertificateDigest == ([sha256.Size]byte{}) ||
			replica.WAL.MemberID != replica.Member || replica.WAL.StoreID != replica.StoreID ||
			replica.WAL.Distribution != target.WAL.Distribution ||
			replica.WAL.Shard != target.WAL.Shard ||
			replica.WAL.AllocationGeneration != uint64(descriptor.AllocationGeneration) ||
			replica.WAL.ClusterID != target.WAL.ClusterID ||
			replica.WAL.ClusterIncarnation != target.WAL.ClusterIncarnation ||
			replica.WAL.ShardIncarnation != target.WAL.ShardIncarnation ||
			replica.WAL.GroupID != target.WAL.GroupID || replica.SQL.UserTable != collection ||
			replica.SQL.LogID == ([16]byte{}) ||
			!sameSplitRelationPlacement(replica.SQL.Relations, target.SQL.Relations) ||
			replica.Apply.Storage == "" || replica.Apply.CaptureStorage == "" ||
			replica.Apply.Storage == replica.Apply.CaptureStorage ||
			replica.Apply.ValidationDigest == ([sha256.Size]byte{}) ||
			replica.Apply.MaxSessions == 0 || replica.Apply.RetryWindow == 0 ||
			replica.Apply.Placement.Range != descriptor.Range ||
			preparedChildReplicaDigest(replica) == ([sha256.Size]byte{}) {
			return false
		}
		binding, err := raftmember.BindingForNewWAL(
			replica.WAL, target.TopologyRecoveryEpoch, target.Authority,
		)
		if err != nil || replica.SQL.Binding != binding {
			return false
		}
	}
	return target.WAL == target.Replicas[0].WAL &&
		target.SQL.Binding == target.Replicas[0].SQL.Binding &&
		target.SQL.LogID == target.Replicas[0].SQL.LogID
}

func canonicalPreparedChildPath(path string) bool {
	return path != "" && len(path) <= maxPreparedChildPathBytes && filepath.IsAbs(path) &&
		filepath.Clean(path) == path && path != string(filepath.Separator)
}

func pathWithinPreparedRoot(root, path string) bool {
	relative, err := filepath.Rel(root, path)
	return err == nil && relative != "." && relative != ".." &&
		!strings.HasPrefix(relative, ".."+string(filepath.Separator)) && !filepath.IsAbs(relative)
}

func validChildReplicaTargets(split *autosplit.SplitPlan, child int, target ChildTarget) bool {
	if split == nil || child < 0 || len(target.Replicas) == 0 {
		return false
	}
	descriptor, ok := split.Child(child)
	if !ok || len(target.Replicas) != len(descriptor.Leaders) {
		return false
	}
	for index, replica := range target.Replicas {
		if replica.Member == 0 || replica.Node == (rafttransport.NodeID{}) ||
			replica.StoreID == ([16]byte{}) || replica.NodeIncarnation == 0 ||
			replica.Endpoint == "" || replica.NativeEndpoint == "" || replica.ControlEndpoint == "" ||
			replica.Endpoint == replica.NativeEndpoint || replica.Endpoint == replica.ControlEndpoint ||
			replica.NativeEndpoint == replica.ControlEndpoint ||
			replica.NativeEndpoint != descriptor.Leaders[index] || !validChildReplicaAddresses(replica) {
			return false
		}
		for prior := 0; prior < index; prior++ {
			other := target.Replicas[prior]
			if other.Member == replica.Member || other.Node == replica.Node ||
				other.StoreID == replica.StoreID || other.Endpoint == replica.Endpoint ||
				other.NativeEndpoint == replica.NativeEndpoint || other.ControlEndpoint == replica.ControlEndpoint ||
				other.SnapshotAddress == replica.SnapshotAddress {
				return false
			}
		}
	}
	first := target.Replicas[0]
	return target.Endpoint == first.NativeEndpoint && target.WAL.MemberID == first.Member &&
		target.WAL.StoreID == first.StoreID
}

func validChildReplicaAddresses(replica ChildReplicaTarget) bool {
	if !validPreparedChildAddress(replica.SnapshotAddress) {
		return false
	}
	if replica.PeerAddress == "" && replica.NativeAddress == "" && replica.ControlAddress == "" {
		return true
	}
	return validPreparedChildAddress(replica.PeerAddress) &&
		validPreparedChildAddress(replica.NativeAddress) &&
		validPreparedChildAddress(replica.ControlAddress) &&
		replica.PeerAddress != replica.NativeAddress && replica.PeerAddress != replica.ControlAddress &&
		replica.NativeAddress != replica.ControlAddress && replica.PeerAddress != replica.SnapshotAddress &&
		replica.NativeAddress != replica.SnapshotAddress && replica.ControlAddress != replica.SnapshotAddress
}

func validPreparedChildAddress(address string) bool {
	if len(address) > 512 || strings.ContainsAny(address, " \t\r\n") {
		return false
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return false
	}
	number, err := strconv.ParseUint(port, 10, 16)
	return err == nil && number != 0
}
