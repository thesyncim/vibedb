package main

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"io"
	"net"
	"os"
	"strconv"
)

func loadRF3RetainedIdentities(manifest rf3Manifest) (
	sqldriver.ReplicatedShardStoreIdentity,
	sqldriver.ReplicatedApplyIdentity,
	error,
) {
	var base sqldriver.ReplicatedShardStoreIdentity
	if err := loadRF3IdentityFile(manifest.SQL.IdentityPath, &base); err != nil {
		return base, sqldriver.ReplicatedApplyIdentity{}, fmt.Errorf(
			"%w: SQL identity: %v", errRF3Serving, err,
		)
	}
	var apply sqldriver.ReplicatedApplyIdentity
	if err := loadRF3IdentityFile(manifest.SQL.ApplyIdentityPath, &apply); err != nil {
		return base, apply, fmt.Errorf("%w: apply identity: %v", errRF3Serving, err)
	}
	lineageBase, lineageApply, retained, err := sqldriver.RetainedReplicatedSchemaLineageIdentity(manifest.SQL.Path, base, apply)
	if err != nil {
		return base, apply, fmt.Errorf("%w: retained schema lineage: %v", errRF3Serving, err)
	}
	if retained {
		base, apply = lineageBase, lineageApply
	}
	publishedBase, publishedApply, published, err :=
		sqldriver.PublishedReplicatedSchemaActivationIdentity(manifest.SQL.Path)
	if err != nil {
		return base, apply, fmt.Errorf("%w: published schema identity: %v", errRF3Serving, err)
	}
	if published {
		if !rf3SchemaSuccessorMatchesRetained(base, apply, publishedBase, publishedApply) {
			return base, apply, fmt.Errorf("%w: published schema identity diverges from retained source", errRF3Serving)
		}
		base, apply = publishedBase, publishedApply
	}
	return base, apply, nil
}

// loadRF3OriginManifestDigest returns the immutable member-local authority
// used to bind split runtime state. Schema generations replace relation
// bundles, but they do not replace the prepared member root; using the current
// relation digest here would strand authenticated split state after every DDL.
func loadRF3OriginManifestDigest(manifest rf3Manifest) ([32]byte, error) {
	var base sqldriver.ReplicatedShardStoreIdentity
	if err := loadRF3IdentityFile(manifest.SQL.IdentityPath, &base); err != nil {
		return [32]byte{}, fmt.Errorf("%w: split runtime origin identity: %v", errRF3Serving, err)
	}
	if base.RelationManifestDigest == ([32]byte{}) {
		return [32]byte{}, fmt.Errorf("%w: split runtime origin manifest is empty", errRF3Serving)
	}
	return base.RelationManifestDigest, nil
}

func rf3SchemaSuccessorMatchesRetained(
	retained sqldriver.ReplicatedShardStoreIdentity,
	retainedApply sqldriver.ReplicatedApplyIdentity,
	published sqldriver.ReplicatedShardStoreIdentity,
	publishedApply sqldriver.ReplicatedApplyIdentity,
) bool {
	return rf3SchemaSuccessorMismatch(retained, retainedApply, published, publishedApply) == nil
}

func rf3SchemaSuccessorMismatch(
	retained sqldriver.ReplicatedShardStoreIdentity,
	retainedApply sqldriver.ReplicatedApplyIdentity,
	published sqldriver.ReplicatedShardStoreIdentity,
	publishedApply sqldriver.ReplicatedApplyIdentity,
) error {
	if retained.Equal(published) && retainedApply.Equal(publishedApply) {
		return nil
	}
	if retained.Binding.Authority.SchemaGeneration == ^uint64(0) ||
		published.Binding.Authority.SchemaGeneration !=
			retained.Binding.Authority.SchemaGeneration+1 {
		return fmt.Errorf("schema successor generation mismatch: retained=%d published=%d",
			retained.Binding.Authority.SchemaGeneration, published.Binding.Authority.SchemaGeneration)
	}
	wantBinding := retained.Binding
	wantBinding.Authority.SchemaGeneration++
	wantApply := retainedApply
	wantApply.ValidationDigest = publishedApply.ValidationDigest
	if published.Binding != wantBinding {
		return fmt.Errorf("schema successor binding mismatch: retained member=%d store=%x published member=%d store=%x",
			retained.Binding.MemberID, retained.Binding.StoreID, published.Binding.MemberID, published.Binding.StoreID)
	}
	tableValid := published.UserTable != "" &&
		(retained.UserTable != gateway.ReplicatedCatalogTable || published.UserTable == retained.UserTable) &&
		(retained.UserTable == gateway.ReplicatedCatalogTable || published.UserTable != gateway.ReplicatedCatalogTable)
	if published.LogID != retained.LogID || !tableValid {
		return fmt.Errorf("schema successor store mismatch: log=%t table=%t",
			published.LogID == retained.LogID, tableValid)
	}
	if !publishedApply.Equal(wantApply) {
		return fmt.Errorf("schema successor apply mismatch: storage=%t capture=%t profile=%t limits=%t placement=%t digest=%t",
			publishedApply.Storage == wantApply.Storage,
			publishedApply.CaptureStorage == wantApply.CaptureStorage,
			publishedApply.ValidationProfile == wantApply.ValidationProfile,
			publishedApply.SystemLimits == wantApply.SystemLimits && publishedApply.CaptureLimits == wantApply.CaptureLimits,
			publishedApply.Placement.Equal(wantApply.Placement),
			publishedApply.ValidationDigest == wantApply.ValidationDigest)
	}
	return nil
}

type rf3IdentityDecoder interface{ UnmarshalJSON([]byte) error }

func loadRF3IdentityFile(path string, target rf3IdentityDecoder) error {
	data, err := readRF3BoundedFile(path, rf3IdentityFileBytes)
	if err != nil {
		return err
	}
	return target.UnmarshalJSON(data)
}

func loadRF3WALKey(id, path string) (raftstore.Key, error) {
	if id == "" || len(id) > raftstore.MaxKeyIDBytes {
		return raftstore.Key{}, fmt.Errorf("%w: invalid WAL key ID", errRF3Serving)
	}
	material, err := readRF3BoundedFile(path, 32)
	if err != nil || len(material) != 32 {
		clear(material)
		return raftstore.Key{}, fmt.Errorf(
			"%w: WAL key material must be exactly 32 bytes", errRF3Serving,
		)
	}
	key := raftstore.Key{ID: id}
	copy(key.Material[:], material)
	clear(material)
	return key, nil
}

func readRF3BoundedFile(path string, maximum int) ([]byte, error) {
	if path == "" || maximum <= 0 {
		return nil, errRF3Serving
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > int64(maximum) {
		return nil, errors.Join(errRF3Serving, err)
	}
	data := make([]byte, int(info.Size()))
	if _, err := io.ReadFull(file, data); err != nil {
		return nil, err
	}
	var trailing [1]byte
	if count, readErr := file.Read(trailing[:]); count != 0 || !errors.Is(readErr, io.EOF) {
		return nil, errRF3Serving
	}
	return data, nil
}

func validateRF3Addresses(manifest rf3Manifest) error {
	if manifest.Listeners.Peer == manifest.Listeners.Native ||
		manifest.Listeners.Peer == manifest.Listeners.Snapshot ||
		manifest.Listeners.Peer == manifest.Listeners.Control ||
		manifest.Listeners.Native == manifest.Listeners.Snapshot ||
		manifest.Listeners.Native == manifest.Listeners.Control ||
		manifest.Listeners.Snapshot == manifest.Listeners.Control {
		return fmt.Errorf("%w: peer, native, snapshot, and control listeners must differ", errRF3Serving)
	}
	if err := validateRF3Address(manifest.Listeners.Peer, true); err != nil {
		return err
	}
	if err := validateRF3Address(manifest.Listeners.Native, true); err != nil {
		return err
	}
	if err := validateRF3Address(manifest.Listeners.Snapshot, true); err != nil {
		return err
	}
	if err := validateRF3Address(manifest.Listeners.Control, true); err != nil {
		return err
	}
	for _, bundle := range manifest.groupBundles() {
		for _, member := range bundle.Members[:bundle.MemberCount] {
			if err := validateRF3Address(member.PeerAddress, false); err != nil {
				return err
			}
			if member.NativeAddress != "" {
				if err := validateRF3Address(member.NativeAddress, false); err != nil {
					return err
				}
			}
		}
		if target := bundle.EnrolledTarget; target != nil {
			for _, address := range [...]string{target.PeerAddress, target.NativeAddress, target.SnapshotAddress, target.ControlAddress} {
				if err := validateRF3Address(address, false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func validateRF3Address(address string, listener bool) error {
	host, port, err := net.SplitHostPort(address)
	value, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || portErr != nil || value == 0 || !listener && host == "" {
		return fmt.Errorf("%w: invalid network address %q", errRF3Serving, address)
	}
	return nil
}

func groupFromBinding(binding sqldriver.ReplicatedShardStoreBinding) raftmember.GroupKey {
	return raftmember.GroupKey{
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		ShardIncarnation:      binding.ShardIncarnation, GroupID: binding.GroupID,
	}
}

func walIdentityFromBinding(binding sqldriver.ReplicatedShardStoreBinding) raftstore.Identity {
	return raftstore.Identity{
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		Distribution: binding.Distribution, Shard: binding.Shard,
		AllocationGeneration: binding.AllocationGeneration,
		ShardIncarnation:     binding.ShardIncarnation, GroupID: binding.GroupID,
		MemberID: binding.MemberID, StoreID: binding.StoreID,
	}
}

func rf3NativeServingAuthority(
	registry *rafttransport.StaticRegistry,
	manifest rf3Manifest,
	group raftmember.GroupKey,
	base sqldriver.ReplicatedShardStoreIdentity,
) func(raftservice.ServingState) bool {
	return func(state raftservice.ServingState) bool {
		if registry == nil || state.Identity.Group != group ||
			state.Identity.MemberID != base.Binding.MemberID ||
			state.Identity.StoreID != base.Binding.StoreID || !state.Command.Valid() {
			return false
		}
		version, voters, found := registry.ReplicaSetVoterCount(group)
		if !found || version != state.Command.ReplicaSetVersion {
			return false
		}
		role, err := registry.Role(group, base.Binding.MemberID)
		if err != nil || role != rafttransport.MemberVoter {
			return false
		}
		if target := manifest.EnrolledTarget; target != nil &&
			base.Binding.MemberID == target.MemberID {
			initial := base.Binding.Authority
			if state.Command.OwnershipEpoch <= initial.OwnershipEpoch ||
				state.Command.RoutingVersion <= initial.RoutingVersion ||
				state.Command.RouteGeneration <= initial.RouteGeneration {
				return false
			}
			if voters == rf3ManifestMembers {
				return true
			}
			// After its original handoff, this replica is an ordinary voter
			// during later replacements. The new grant's certified initial
			// RF3 proves admission before that replacement's RF4 transition.
			grant, installed, err := registry.CurrentTransitionGrant(group)
			if voters == rf3ManifestMembers+1 && err == nil && installed && grant.Valid() &&
				grant.TargetMember != target.MemberID && version > grant.InitialReplicaSetVersion {
				for _, member := range grant.InitialVoters {
					if member == target.MemberID {
						return true
					}
				}
			}
			return false
		}
		return true
	}
}

// A promoted target can lead RF4 before it is allowed to serve public data.
// The exact installed move grant must nevertheless remain discoverable, and a
// catalog target must be able to journal its own move to reach the final RF3.
// The native listener authenticates and authorizes these capabilities first;
// owner admission still enforces the current complete serving fence.
func rf3NativeMoveAuthority(
	registry *rafttransport.StaticRegistry,
	manifest rf3Manifest,
	group raftmember.GroupKey,
	base sqldriver.ReplicatedShardStoreIdentity,
) func(raftservice.ServingState, *shardservice.ReplicatedRequest) bool {
	return func(state raftservice.ServingState, request *shardservice.ReplicatedRequest) bool {
		target := manifest.EnrolledTarget
		if registry == nil || target == nil || request == nil ||
			state.Identity.Group != group || state.Identity.MemberID != target.MemberID ||
			state.Identity.MemberID != base.Binding.MemberID ||
			state.Identity.StoreID != target.StoreID || state.Identity.StoreID != base.Binding.StoreID ||
			state.Identity.Distribution != base.Binding.Distribution || state.Identity.Shard != base.Binding.Shard ||
			state.Identity.AllocationGeneration != base.Binding.AllocationGeneration || !state.Command.Valid() ||
			request.Fence.Group != group ||
			request.Fence.AllocationGeneration != state.Identity.AllocationGeneration {
			return false
		}
		version, voters, found := registry.ReplicaSetVoterCount(group)
		if !found || version != state.Command.ReplicaSetVersion {
			return false
		}
		role, err := registry.Role(group, target.MemberID)
		if err != nil || role != rafttransport.MemberVoter {
			return false
		}
		if voters != rf3ManifestMembers+1 {
			return false
		}
		grant, found, err := registry.CurrentTransitionGrant(group)
		if err != nil || !found || !grant.Valid() || grant.Group != group ||
			grant.TargetMember != target.MemberID || grant.TargetNode != [16]byte(target.NodeID) {
			return false
		}
		if request.Capability == serviceauthz.CapabilityTopology {
			return rf3CatalogMoveRequest(base, request)
		}
		if request.Capability != serviceauthz.CapabilityMembership {
			return false
		}
		if request.Operation == shardservice.ReplicatedProbe {
			return request.Membership == (shardservice.ReplicatedMembershipRequest{})
		}
		membership := request.Membership
		return request.Operation == shardservice.ReplicatedMembership &&
			membership.ExpectedReplicaSetVersion == state.Command.ReplicaSetVersion &&
			membership.TransitionID == grant.TransitionID &&
			membership.MetadataEpoch == grant.MetadataEpoch &&
			membership.CatalogGeneration == grant.CatalogGeneration &&
			membership.SourceMember == grant.SourceMember &&
			membership.TargetMember == grant.TargetMember
	}
}

func rf3CatalogMoveRequest(base sqldriver.ReplicatedShardStoreIdentity, request *shardservice.ReplicatedRequest) bool {
	if base.Binding.Distribution != string(gateway.ReplicatedCatalogDistribution) ||
		base.Binding.Shard != string(gateway.ReplicatedCatalogShard) || base.UserTable != gateway.ReplicatedCatalogTable {
		return false
	}
	switch request.Operation {
	case shardservice.ReplicatedProbe:
		return true
	case shardservice.ReplicatedReadLeader:
		return request.Relation == 1
	case shardservice.ReplicatedPropose:
		command, err := replication.OpenCommand(request.Command)
		if err != nil || command.AuthorityClass != replication.CommandAuthorityTopology ||
			!bytes.Equal(command.Distribution, []byte(gateway.ReplicatedCatalogDistribution)) ||
			!bytes.Equal(command.Shard, []byte(gateway.ReplicatedCatalogShard)) {
			return false
		}
		switch command.Kind() {
		case replication.CommandSessionOpen, replication.CommandSessionRenew, replication.CommandSessionRevoke,
			replication.CommandSessionRetire, replication.CommandSessionRelease:
			return true
		case replication.CommandMutationBatch:
			batches := command.RelationBatches()
			return batches.Next() && batches.Batch().Relation == 1 && !batches.Next()
		}
	}
	return false
}
