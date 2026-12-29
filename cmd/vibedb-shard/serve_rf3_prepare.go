package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicaaction"
	"github.com/thesyncim/vibedb/pkg/dbimage"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"net"
	"path/filepath"
	"slices"
)

type rf3ListenFunc func(network, address string) (net.Listener, error)

type preparedRF3Group struct {
	manifest           rf3Manifest
	base               clusterdriver.ReplicatedShardStoreIdentity
	applyIdentity      clusterdriver.ReplicatedApplyIdentity
	key                raftstore.Key
	wal                *raftstore.Store
	nodeLog            *raftstore.GroupView
	nodeOwner          *rf3NodeOwner
	database           *sqldriver.Database
	apply              *clusterdriver.ReplicatedApply
	publication        raftmodel.Publication
	restoreOperation   [32]byte
	splitRuntimeDigest [32]byte
	// adoptedChild is set only for a group reconstructed from the validated
	// durable adopted-group inventory. Such a child was prepared with the
	// parent split template, whose member StoreIDs are not the child's exact
	// receipt-bound identities. It therefore retains its pre-restart
	// ReadIndex-only status.
	adoptedChild bool
	// readAuthorityDynamicMember is set only after preparation reconstructs a
	// dynamic member from an authenticated durable enrollment receipt. A
	// changed stable voter cut must not restore the static read-authority
	// policy: the receipt proves the new transport roster, while the marker is
	// still bound to the old policy. The Runtime remains prepared so retired
	// control replay can drain.
	readAuthorityDynamicMember uint64
}

type preparedRF3Set struct {
	groups           []preparedRF3Group
	members          []rafttransport.Member
	remoteNodes      []rafttransport.NodeID
	peerEndpoints    map[rafttransport.NodeID]string
	enrolledPeers    []rafttransport.PhysicalPeer
	nativeConfigured bool
}

// Only groups present in the immutable serving manifest use the shared node
// log. Entries appended from the adopted inventory retain their own child WAL;
// their provenance must remain explicit through runtime adoption.
func (nodeOwner *rf3NodeOwner) forInitialGroup(index, initialCount int) *rf3NodeOwner {
	if nodeOwner == nil || index < 0 || index >= initialCount {
		return nil
	}
	return nodeOwner
}

func (group *preparedRF3Group) close(cause error) error {
	if group == nil {
		return cause
	}
	clear(group.key.Material[:])
	return errors.Join(cause, group.apply.Close(), group.database.Close(), group.wal.Close())
}

// Validate the full private inventory before allowing user groups to campaign.
func rf3PromotionInventory(manifest rf3Manifest) (rf3Manifest, error) {
	job, err := dbimage.ReadJob(filepath.Dir(filepath.Dir(manifest.promotionManifest)))
	if err != nil || job.ID != manifest.promotionJobID || job.Online == "" {
		return manifest, errors.Join(errRF3Serving, err)
	}
	if job.Phase == "active" {
		return manifest, nil
	}
	groups := manifest.Groups
	n := len(groups) - len(job.Schemas)
	if job.Phase != "prepared" || !job.RaftTail || n <= 0 || len(job.Images) != len(job.Schemas) {
		return manifest, errRF3Serving
	}
	for i, b := range groups {
		base, _, err := loadRF3RetainedIdentities(manifest.withGroup(b))
		if err != nil {
			return manifest, err
		}
		_, user := job.Images[base.UserTable]
		if user != (i >= n) {
			return manifest, fmt.Errorf("%w: unexpected promotion group %d %q", errRF3Serving, i, base.UserTable)
		}
		if user {
			delete(job.Images, base.UserTable)
		}
	}

	manifest.promotionBase = job.Online
	return manifest, nil
}

func checkRF3Activation(manifest rf3Manifest) error {
	active, err := dbimage.ReadJob(filepath.Dir(filepath.Dir(manifest.promotionManifest)))
	if err != nil || active.ID != manifest.promotionJobID || active.Online == "" || (manifest.promotionBase != "" && active.Online != manifest.promotionBase) || active.Pending != "" || active.Phase != "active" {
		return errors.Join(errors.New("online promotion is not active"), err)
	}
	// The voters now open before activation. Recheck the exact serving
	// manifest here instead of relying on a post-cutover group reload.
	raw, err := readRF3ManifestFile(manifest.promotionManifest)
	if err != nil || sha256.Sum256(raw) != manifest.Digest {
		return errors.Join(errInvalidRF3Manifest, err)
	}
	return dbimage.CheckManifest(manifest.promotionManifest)
}

func closePreparedRF3Groups(groups []preparedRF3Group, cause error) error {
	for index := range groups {
		cause = groups[index].close(cause)
	}
	return cause
}

func prepareRF3GroupSetOnNode(manifest rf3Manifest, profile *rafttransport.PeerTLS, opening clusterdriver.ReplicatedOpenOptions, nodeOwner *rf3NodeOwner, inventory ...*rf3AdoptedGroupInventory) (preparedRF3Set, error) {
	return prepareRF3GroupSetOnNodeWithRetirements(manifest, profile, opening, nodeOwner, nil, inventory...)
}

func prepareRF3GroupSetOnNodeWithRetirements(manifest rf3Manifest, profile *rafttransport.PeerTLS, opening clusterdriver.ReplicatedOpenOptions, nodeOwner *rf3NodeOwner, retirements []replicaaction.Record, inventory ...*rf3AdoptedGroupInventory) (preparedRF3Set, error) {
	return prepareRF3GroupSetOnNodeWithRetirementsAndPeers(manifest, profile, opening, nodeOwner, retirements, nil, inventory...)
}

func prepareRF3GroupSetOnNodeWithRetirementsAndPeers(manifest rf3Manifest, profile *rafttransport.PeerTLS, opening clusterdriver.ReplicatedOpenOptions, nodeOwner *rf3NodeOwner, retirements []replicaaction.Record, enrollmentPeers []rf3EnrollmentPeerReceipt, inventory ...*rf3AdoptedGroupInventory) (preparedRF3Set, error) {
	var result preparedRF3Set
	if (manifest.NodeLog != nil) != (nodeOwner != nil) {
		return result, errInvalidRF3Manifest
	}
	bundles := manifest.groupBundles()
	initialCount := len(bundles)
	var recovered []rf3AdoptedGroupRecovery
	if len(inventory) > 1 {
		return result, errRF3Serving
	}
	if len(inventory) == 1 {
		var err error
		recovered, err = inventory[0].recoveryGroups(profile.LocalIdentity().Node)
		if err != nil {
			return result, err
		}
		bundles = slices.Clone(bundles)
		for _, group := range recovered {
			bundles = append(bundles, group.bundle)
			result.enrolledPeers, err = appendRF3EnrolledPeers(result.enrolledPeers, group.peers, profile.LocalIdentity().TrustDomain)
			if err != nil {
				return result, err
			}
		}
	}
	result.groups = make([]preparedRF3Group, 0, len(bundles))
	result.members = make([]rafttransport.Member, 0, len(bundles)*(rf3ManifestMembers+1))
	seen := make(map[raftmember.GroupKey]struct{}, len(bundles))
	addresses := make(map[rafttransport.NodeID]string, rf3ManifestMembers)
	for index, bundle := range bundles {
		single := manifest.withGroup(bundle)
		adoptedChild := index >= initialCount
		var base clusterdriver.ReplicatedShardStoreIdentity
		var applyIdentity clusterdriver.ReplicatedApplyIdentity
		var err error
		var runtimeDigest [32]byte
		if index < initialCount {
			runtimeDigest, err = loadRF3OriginManifestDigest(single)
			if err != nil {
				return result, closePreparedRF3Groups(result.groups, err)
			}
			base, applyIdentity, err = loadRF3RetainedIdentities(single)
		} else {
			entry := recovered[index-initialCount]
			base, applyIdentity, runtimeDigest = entry.base, entry.apply, entry.runtimeDigest
		}
		if err != nil {
			return result, closePreparedRF3Groups(result.groups, err)
		}
		if rf3ReplicaSourceRetired(retirements, groupFromBinding(base.Binding),
			base.Binding.MemberID, base.Binding.StoreID, base.Binding.AllocationGeneration) {
			continue
		}
		single, err = rf3HostedGroupManifest(manifest, bundle, base, applyIdentity)
		if err != nil {
			return result, closePreparedRF3Groups(result.groups,
				errors.Join(fmt.Errorf("retained group %d: %w", index, err), rf3PreparingMarkerReadError(bundle.SQL.Path)))
		}
		group := groupFromBinding(base.Binding)
		if !rf3RouteMatchesBinding(bundle.Route, base.Binding) {
			return result, closePreparedRF3Groups(result.groups,
				fmt.Errorf("%w: group %d route differs from retained identity", errRF3Serving, index))
		}
		if _, duplicate := seen[group]; duplicate {
			return result, closePreparedRF3Groups(result.groups, fmt.Errorf("%w: duplicate retained group", errRF3Serving))
		}
		seen[group] = struct{}{}
		want := rafttransport.TrustDomain{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation}
		if profile.LocalIdentity().TrustDomain != want {
			return result, closePreparedRF3Groups(result.groups, fmt.Errorf("%w: group %d trust domain differs from retained identity", errRF3Serving, index))
		}
		var key raftstore.Key
		var wal *raftstore.Store
		var nodeLog *raftstore.GroupView
		var selectedOwner *rf3NodeOwner
		var log rf3RecoveryLog
		// Manifest groups are retained in the shared node log and verified via
		// ensurePreparedGroup. Adopted split children created on a node-log host
		// are registered directly in the shared NodeStore WAL (no node-bootstrap.pb
		// and no standalone 256 MiB child.wal); legacy file-backed children fall
		// back to opening their standalone child.wal.
		selectedOwner = nodeOwner.forInitialGroup(index, initialCount)
		if selectedOwner != nil {
			nodeLog, err = selectedOwner.ensurePreparedGroup(single, base, applyIdentity, opening)
			log = nodeLog
		} else if nodeOwner != nil && nodeOwner.store != nil {
			if _, found := nodeOwner.store.GroupByID(base.Binding.GroupID); found {
				selectedOwner = nodeOwner
				nodeLog, err = nodeOwner.group(base.Binding)
				log = nodeLog
			} else {
				key, err = loadRF3WALKey(bundle.WAL.KeyID, bundle.WAL.KeyMaterialPath)
				if err == nil {
					wal, err = raftstore.Open(bundle.WAL.Path, walIdentityFromBinding(base.Binding), base.Binding.TopologyRecoveryEpoch, key, bundle.WAL.Options)
				}
				log = wal
			}
		} else {
			if nodeOwner != nil && nodeOwner.store == nil {
				return result, closePreparedRF3Groups(result.groups,
					fmt.Errorf("%w: adopted child has no shared node store to check", errRF3Serving))
			}
			key, err = loadRF3WALKey(bundle.WAL.KeyID, bundle.WAL.KeyMaterialPath)
			if err == nil {
				wal, err = raftstore.Open(bundle.WAL.Path, walIdentityFromBinding(base.Binding), base.Binding.TopologyRecoveryEpoch, key, bundle.WAL.Options)
			}
			log = wal
		}
		if err != nil {
			clear(key.Material[:])
			return result, closePreparedRF3Groups(result.groups, fmt.Errorf("open RF3 log group %d: %w", index, err))
		}
		base, applyIdentity, database, apply, err := openRF3RetainedApply(bundle.SQL.Path, log, base, applyIdentity, opening)
		if err != nil {
			clear(key.Material[:])
			return result, closePreparedRF3Groups(result.groups,
				errors.Join(fmt.Errorf("open RF3 SQL/apply group %d: %w", index, err), wal.Close()))
		}
		// Recovery may have selected a successor schema generation; derive the
		// served manifest again against the activated SQL/apply identities.
		single, err = refreshRF3HostedGroupManifest(single, base, applyIdentity)
		if err != nil {
			return result, closePreparedRF3Groups(append(result.groups, preparedRF3Group{
				manifest: single, base: base, applyIdentity: applyIdentity, key: key,
				wal: wal, nodeLog: nodeLog, nodeOwner: selectedOwner, database: database, apply: apply,
				adoptedChild: adoptedChild}), fmt.Errorf("activated group %d: %w", index, err))
		}
		item := preparedRF3Group{manifest: single, base: base, applyIdentity: applyIdentity, key: key, wal: wal, nodeLog: nodeLog, nodeOwner: selectedOwner, database: database, apply: apply, publication: apply.Published(), splitRuntimeDigest: runtimeDigest, adoptedChild: adoptedChild}
		item.restoreOperation, err = validateRestoredRF3Bootstrap(log, bundle.SQL.Path, base.Binding.MemberID)
		if err != nil {
			return result, closePreparedRF3Groups(append(result.groups, item), err)
		}
		recovered, err := rf3RecoveredEnrollmentRoster(single, group, base.Binding.MemberID, item.publication, enrollmentPeers)
		if err != nil {
			return result, closePreparedRF3Groups(append(result.groups, item), err)
		}
		item.readAuthorityDynamicMember = recovered.dynamicMember
		for node, address := range recovered.endpoints {
			if prior, found := addresses[node]; found && prior != address {
				return result, closePreparedRF3Groups(append(result.groups, item), fmt.Errorf("%w: node address differs across groups", errRF3Serving))
			}
			addresses[node] = address
		}
		for _, dynamicPeer := range recovered.peers {
			duplicate := false
			for _, enrolled := range result.enrolledPeers {
				if enrolled.NodeID != dynamicPeer.NodeID {
					continue
				}
				if !sameRF3PhysicalPeerIdentity(enrolled, dynamicPeer) {
					return result, closePreparedRF3Groups(append(result.groups, item), fmt.Errorf("%w: enrolled peer identity differs across groups", errRF3Serving))
				}
				duplicate = true
				break
			}
			if !duplicate {
				result.enrolledPeers = append(result.enrolledPeers, dynamicPeer)
			}
		}
		result.groups = append(result.groups, item)
		result.members = append(result.members, recovered.members...)
		result.nativeConfigured = result.nativeConfigured || recovered.native
	}
	for node := range addresses {
		if node != profile.LocalIdentity().Node {
			result.remoteNodes = append(result.remoteNodes, node)
		}
	}
	slices.SortFunc(result.remoteNodes, func(a, b rafttransport.NodeID) int { return bytes.Compare(a[:], b[:]) })
	result.peerEndpoints = addresses
	return result, nil
}

// Resolve each reconnect against the committed directory, including peers
// enrolled after this process started. The startup manifest only seeds it.
func rf3RegistryPeerDialer(registry *rafttransport.StaticRegistry) rafttransport.RawPeerDialFunc {
	dialer := net.Dialer{Timeout: rf3NetworkTimeout}
	return func(ctx context.Context, node rafttransport.NodeID) (net.Conn, error) {
		peer, err := registry.PhysicalPeer(node)
		if err != nil || peer.State != rafttransport.PeerEnrolled || peer.Endpoint == "" {
			return nil, rafttransport.ErrPeerUnauthorized
		}
		return dialer.DialContext(ctx, "tcp", peer.Endpoint)
	}
}

// rf3HostedGroupManifest is the single-group manifest a hosted group serves
// under: the node manifest narrowed to bundle, with the split-child template
// refreshed from the group's SQL catalog. Restart recovery and runtime child
// adoption both derive it here, so a child's later splits, schema installs
// and donor exports do not depend on how the process acquired it.
func rf3HostedGroupManifest(manifest rf3Manifest, bundle rf3ManifestGroup,
	base clusterdriver.ReplicatedShardStoreIdentity, apply clusterdriver.ReplicatedApplyIdentity,
) (rf3Manifest, error) {
	return refreshRF3HostedGroupManifest(manifest.withGroup(bundle), base, apply)
}

// refreshRF3HostedGroupManifest re-derives single's split-child template from
// its SQL catalog and requires it to agree with the retained identities.
// Refreshing an already refreshed manifest against an unchanged catalog
// returns it unchanged.
func refreshRF3HostedGroupManifest(single rf3Manifest,
	base clusterdriver.ReplicatedShardStoreIdentity, apply clusterdriver.ReplicatedApplyIdentity,
) (rf3Manifest, error) {
	description, err := clusterdriver.DescribeReplicatedSchemaCatalog(single.SQL.Path)
	if err != nil {
		return single, fmt.Errorf("describe retained schema: %w", err)
	}
	registry, err := refreshRF3SplitChildSchema(single.SplitControl.ChildRegistry, description)
	if err != nil {
		return single, fmt.Errorf("refresh split child schema: %w", err)
	}
	if !rf3SplitChildTemplateMatchesRetained(registry, base, apply) || !rf3SplitChildSchemaMatchesRetained(registry, base) {
		return single, fmt.Errorf("%w: split child template differs from retained SQL/apply", errRF3Serving)
	}
	single.SplitControl.ChildRegistry = registry
	return single, nil
}

func rf3SplitChildTemplateMatchesRetained(
	registry rf3ManifestSplitChildRegistry,
	base clusterdriver.ReplicatedShardStoreIdentity,
	apply clusterdriver.ReplicatedApplyIdentity,
) bool {
	return registry.Table == base.UserTable &&
		registry.Apply.MaxSessions == apply.MaxSessions &&
		registry.Apply.RetryWindow == apply.RetryWindow &&
		registry.Apply.TxnLimits == apply.TxnLimits &&
		registry.Apply.RequestLedgerCapacityBytes == apply.RequestLedgerCapacityBytes &&
		registry.Apply.RequestLedgerCleanupReserveBytes == apply.RequestLedgerCleanupReserveBytes &&
		registry.Apply.RequestLedgerRangeStart == apply.RequestLedgerRangeStart &&
		registry.Apply.RequestLedgerRangeEnd == apply.RequestLedgerRangeEnd &&
		registry.Apply.RequestLedgerRangeIdentity == apply.RequestLedgerRangeIdentity &&
		registry.Apply.Format == apply.Placement.Format &&
		slices.Equal(registry.Apply.ShardKeys, apply.Placement.ShardKeys) &&
		registry.Apply.TupleVersion == apply.Placement.TupleVersion &&
		registry.Apply.MapperVersion == apply.Placement.MapperVersion
}

func rf3RouteMatchesBinding(
	route rf3ManifestGroupRoute,
	binding clusterdriver.ReplicatedShardStoreBinding,
) bool {
	return route.Group == groupFromBinding(binding) &&
		route.Distribution == binding.Distribution && route.Shard == binding.Shard &&
		route.AllocationGeneration == binding.AllocationGeneration &&
		route.MemberID == binding.MemberID && route.StoreID == binding.StoreID
}
