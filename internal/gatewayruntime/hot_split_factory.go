package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/bits"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/hotshard"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const gatewayHotSplitPrepareAttempts = 3

type hotSplitSourceSlot struct {
	key      gatewayHotSplitSourceKey
	val      gatewaySplitSource
	occupied bool
}

// hotSplitSourceTable is a zero-unsafe open-addressed table keyed by
// gatewayHotSplitSourceKey, mirroring groupKeyTable.
type hotSplitSourceTable struct {
	slots []hotSplitSourceSlot
	len   int
}

func hashHotSplitSourceKey64(key gatewayHotSplitSourceKey) uint64 {
	h := hashGroupKey64(key.Group)
	h ^= key.AllocationGeneration * 0x9e3779b97f4a7c15
	h ^= key.SchemaGeneration * 0xbf58476d1ce4e5b9
	h ^= binary.LittleEndian.Uint64(key.RelationManifestDigest[:8]) * 0x94d049bb133111eb
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ (h >> 31)
}

func newHotSplitSourceTable(hint int) hotSplitSourceTable {
	var t hotSplitSourceTable
	if hint > 0 {
		t.grow(hint * 2)
	}
	return t
}

func (t *hotSplitSourceTable) grow(newCap int) {
	if newCap < 8 {
		newCap = 8
	}
	if newCap&(newCap-1) != 0 {
		newCap = 1 << bits.Len(uint(newCap-1))
	}
	old := t.slots
	t.slots = make([]hotSplitSourceSlot, newCap)
	mask := uint64(newCap - 1)
	t.len = 0
	for i := range old {
		if !old[i].occupied {
			continue
		}
		idx := hashHotSplitSourceKey64(old[i].key) & mask
		for t.slots[idx].occupied {
			idx = (idx + 1) & mask
		}
		t.slots[idx] = old[i]
		t.len++
	}
}

func (t *hotSplitSourceTable) get(key gatewayHotSplitSourceKey) (gatewaySplitSource, bool) {
	n := len(t.slots)
	if n == 0 {
		return gatewaySplitSource{}, false
	}
	mask := uint64(n - 1)
	idx := hashHotSplitSourceKey64(key) & mask
	for {
		s := &t.slots[idx]
		if !s.occupied {
			return gatewaySplitSource{}, false
		}
		if s.key == key {
			return s.val, true
		}
		idx = (idx + 1) & mask
	}
}

func (t *hotSplitSourceTable) put(key gatewayHotSplitSourceKey, val gatewaySplitSource) {
	if len(t.slots) == 0 {
		t.grow(8)
	} else if (t.len+1)*4 >= len(t.slots)*3 {
		t.grow(len(t.slots) * 2)
	}
	mask := uint64(len(t.slots) - 1)
	idx := hashHotSplitSourceKey64(key) & mask
	for {
		s := &t.slots[idx]
		if !s.occupied {
			t.slots[idx] = hotSplitSourceSlot{key: key, val: val, occupied: true}
			t.len++
			return
		}
		if s.key == key {
			s.val = val
			return
		}
		idx = (idx + 1) & mask
	}
}

func (t *hotSplitSourceTable) delete(key gatewayHotSplitSourceKey) {
	n := len(t.slots)
	if n == 0 {
		return
	}
	mask := uint64(n - 1)
	hole := hashHotSplitSourceKey64(key) & mask
	for {
		s := &t.slots[hole]
		if !s.occupied {
			return
		}
		if s.key == key {
			break
		}
		hole = (hole + 1) & mask
	}
	j := (hole + 1) & mask
	for t.slots[j].occupied {
		home := hashHotSplitSourceKey64(t.slots[j].key) & mask
		if (j-home)&mask >= (j-hole)&mask {
			t.slots[hole] = t.slots[j]
			hole = j
		}
		j = (j + 1) & mask
	}
	t.slots[hole] = hotSplitSourceSlot{}
	t.len--
}

type gatewayHotSplitFactory struct {
	// Source versions are retained for the process lifetime. A later certified
	// schema/allocation version cannot replace an entry needed by an older
	// pending admission.
	sourceVersions hotSplitSourceTable
	shards         []gateway.ReplicatedEndpoint
	splitSnapshots []string
	// operations is the catalog operation journal, bound once at startup.
	// Descendant derivation needs it to prove a child's creating operation
	// was collected; exact registered sources do not.
	operations gatewayHotSplitOperationReader
	mu         sync.RWMutex
}

type gatewayHotSplitSourceKey struct {
	Group                  raftmember.GroupKey
	AllocationGeneration   uint64
	SchemaGeneration       uint64
	RelationManifestDigest [32]byte
}

type gatewayProvisionedSplitSource struct {
	Fragment *gateway.Snapshot
	Source   gatewaySplitSource
}

func newGatewayHotSplitFactory(
	manifest gatewayReplicaControlManifest,
	catalog *gateway.Snapshot,
	provisioned ...gatewayProvisionedSplitSource,
) (*gatewayHotSplitFactory, error) {
	sources, err := gatewayHotSplitSources(manifest, catalog)
	if err != nil {
		return nil, err
	}
	factory := &gatewayHotSplitFactory{
		sourceVersions: newHotSplitSourceTable(sources.len + len(provisioned)),
		shards:         slices.Clone(manifest.Shards),
		splitSnapshots: slices.Clone(manifest.SplitSnapshots),
	}
	var regErr error
	for i := range sources.slots {
		if !sources.slots[i].occupied {
			continue
		}
		if err := factory.registerSource(catalog, sources.slots[i].val); err != nil {
			regErr = err
			break
		}
	}
	if regErr != nil {
		return nil, regErr
	}
	for _, source := range provisioned {
		if err := factory.registerSource(source.Fragment, source.Source); err != nil {
			return nil, err
		}
	}
	return factory, nil
}

// RegisterProvisionedSource installs one source proved by a durable table
// provision fragment. Validation is performed against the exact fragment and
// the immutable enrolled roster captured at startup; it does not refresh the
// serving catalog. Registration is idempotent for identical bytes and keeps
// distinct source versions alive for pending admissions.
func (factory *gatewayHotSplitFactory) RegisterProvisionedSource(fragment *gateway.Snapshot, source gatewaySplitSource) error {
	if factory == nil || fragment == nil {
		return errGatewayHotSplitSourceRegistration
	}
	return factory.registerSource(fragment, source)
}

func (factory *gatewayHotSplitFactory) registerSource(fragment *gateway.Snapshot, source gatewaySplitSource) error {
	if factory == nil || fragment == nil {
		return errGatewayHotSplitSourceRegistration
	}
	if len(factory.shards) == 0 || len(factory.shards) != len(factory.splitSnapshots) {
		return errGatewayHotSplitSourceRegistration
	}
	for index, shard := range factory.shards {
		if shard.Node == (rafttransport.NodeID{}) ||
			shard.ControlAddress == "" || !validGatewayReplicaAddress(shard.ControlAddress) ||
			!validGatewayReplicaAddress(factory.splitSnapshots[index]) {
			return errGatewayHotSplitSourceRegistration
		}
		if index > 0 && bytes.Compare(factory.shards[index-1].Node[:], shard.Node[:]) >= 0 {
			return errGatewayHotSplitSourceRegistration
		}
	}
	manifest := gatewayReplicaControlManifest{
		Shards:         slices.Clone(factory.shards),
		SplitSnapshots: slices.Clone(factory.splitSnapshots),
		SplitSources:   []gatewaySplitSource{source},
	}
	// The source fragment is immutable evidence for this table. Bind every
	// catalog control endpoint to the exact enrolled roster before validating
	// or publishing the source; syntax and node membership alone are not enough.
	if err := manifest.ValidateCatalog(fragment); err != nil {
		return errors.Join(errGatewayHotSplitSourceRegistration, err)
	}
	validated, err := gatewayHotSplitSources(manifest, fragment)
	if err != nil {
		return errors.Join(errGatewayHotSplitSourceRegistration, err)
	}
	validatedSource, found := validated.get(source.Group)
	if !found {
		return errGatewayHotSplitSourceRegistration
	}
	key := gatewayHotSplitSourceVersionKey(validatedSource)
	factory.mu.Lock()
	defer factory.mu.Unlock()
	if existing, exists := factory.sourceVersions.get(key); exists {
		if !existing.equal(validatedSource) {
			return errGatewayHotSplitSourceRegistration
		}
		return nil
	}
	if factory.sourceVersions.len >= maxGatewaySplitSources {
		return errGatewayHotSplitSourceRegistration
	}
	for i := range factory.sourceVersions.slots {
		if !factory.sourceVersions.slots[i].occupied {
			continue
		}
		existingKey := factory.sourceVersions.slots[i].key
		existing := factory.sourceVersions.slots[i].val
		if existingKey.Group == key.Group {
			continue
		}
		for _, left := range existing.Replicas {
			for _, right := range validatedSource.Replicas {
				if left.Node == right.Node && left.Root == right.Root {
					return errGatewayHotSplitSourceRegistration
				}
			}
		}
	}
	owned := cloneGatewayHotSplitSource(validatedSource)
	factory.sourceVersions.put(key, owned)
	return nil
}

var errGatewayHotSplitSourceRegistration = errors.New("gatewayruntime: invalid provisioned hot split source registration")

func gatewayHotSplitSourceVersionKey(source gatewaySplitSource) gatewayHotSplitSourceKey {
	return gatewayHotSplitSourceKey{
		Group: source.Group, AllocationGeneration: source.SQL.Binding.AllocationGeneration,
		SchemaGeneration: source.SchemaGeneration, RelationManifestDigest: source.RelationManifestDigest,
	}
}

func cloneGatewayHotSplitSource(source gatewaySplitSource) gatewaySplitSource {
	source.Table = strings.Clone(source.Table)
	source.SQL = source.SQL.Clone()
	source.Placement = source.Placement.Clone()
	source.LocalIndexes = cloneGatewaySplitIndexes(source.LocalIndexes)
	source.Template.ShardKeys = slices.Clone(source.Template.ShardKeys)
	for i := range source.Template.ShardKeys {
		source.Template.ShardKeys[i] = strings.Clone(source.Template.ShardKeys[i])
	}
	for index := range source.Replicas {
		source.Replicas[index].Root = strings.Clone(source.Replicas[index].Root)
		source.Replicas[index].Snapshot = strings.Clone(source.Replicas[index].Snapshot)
	}
	return source
}

func (factory *gatewayHotSplitFactory) sourceForDescriptor(source gateway.ReplicatedShardDescriptor) (gatewaySplitSource, bool) {
	if factory == nil {
		return gatewaySplitSource{}, false
	}
	key := gatewayHotSplitSourceKey{Group: source.Group, AllocationGeneration: uint64(source.AllocationGeneration),
		SchemaGeneration: source.Command.SchemaGeneration, RelationManifestDigest: source.Command.RelationManifestDigest}
	factory.mu.RLock()
	defer factory.mu.RUnlock()
	configuration, found := factory.sourceVersions.get(key)
	return configuration, found
}

func (factory *gatewayHotSplitFactory) BuildHotSplitPlan(
	ctx context.Context,
	catalog *gateway.Snapshot,
	admission [32]byte,
	work hotshard.SplitWork,
) (*splitcontroller.Plan, error) {
	if factory == nil || ctx == nil || catalog == nil || admission == ([32]byte{}) ||
		work.Candidate.CatalogGeneration != catalog.Generation() ||
		!work.Candidate.Recommendation.Actionable() {
		return nil, hotshard.ErrInvalidPressureCut
	}
	source, profile, placement, err := gatewayHotSplitSource(catalog, work)
	if err != nil {
		return nil, err
	}
	// Resolve before any allocation: admission is the last point a refusal is
	// cheap, because prepare failures after admission retry forever.
	configuration, err := factory.resolveSource(ctx, catalog, source)
	if err != nil {
		return nil, err
	}
	split, err := factory.allocateSplit(catalog, admission, work, source)
	if err != nil {
		return nil, err
	}
	partitioner, err := rangesplit.NewPartitioner(
		split, profile.Table, placement.Columns, work.Candidate.Recommendation.Source.BucketBits,
	)
	if err != nil {
		return nil, err
	}
	operation, err := splitcontroller.OperationIDForSplit(catalog.Generation(), split, partitioner)
	if err != nil {
		return nil, err
	}
	targets := make([]splitcontroller.ChildTarget, 0, int(split.ChildCount)-1)
	for child := uint8(0); child < split.ChildCount; child++ {
		descriptor, _ := split.Child(int(child))
		if descriptor.Retained {
			continue
		}
		target, buildErr := factory.buildChildTarget(
			catalog, [32]byte(operation), child, descriptor, source, profile, configuration,
		)
		if buildErr != nil {
			return nil, buildErr
		}
		targets = append(targets, target)
	}
	plan, err := splitcontroller.NewPlan(catalog, split, partitioner, targets, splitcontroller.PlanSourceSchema{
		SQL: configuration.SQL, Placement: configuration.Placement, LocalIndexes: configuration.LocalIndexes,
	})
	if err != nil {
		return nil, err
	}
	if plan.OperationID() != operation {
		return nil, hotshard.ErrInvalidPressureCut
	}
	return plan, nil
}

func gatewayHotSplitSource(
	catalog *gateway.Snapshot, work hotshard.SplitWork,
) (gateway.ReplicatedShardDescriptor, gateway.ReplicatedTableProfile, distribution.TablePlacement, error) {
	recommendation := work.Candidate.Recommendation
	var source gateway.ReplicatedShardDescriptor
	foundSource := false
	for _, descriptor := range catalog.ReplicatedShardDescriptors() {
		if descriptor.Group == work.Group && descriptor.Distribution == recommendation.Source.Distribution &&
			descriptor.Shard == recommendation.Source.Shard &&
			descriptor.AllocationGeneration == recommendation.Source.AllocationGeneration {
			source, foundSource = descriptor, true
			break
		}
	}
	if !foundSource || len(source.Replicas) != gateway.ServingReplicaCount || !source.Command.Valid() {
		return source, gateway.ReplicatedTableProfile{}, distribution.TablePlacement{}, hotshard.ErrInvalidPressureCut
	}
	var profile gateway.ReplicatedTableProfile
	var placement distribution.TablePlacement
	count := 0
	for _, candidate := range catalog.ReplicatedTableProfiles() {
		candidatePlacement, ok := catalog.Placement(candidate.Table)
		if ok && candidatePlacement.Distribution == source.Distribution && candidate.Relation == 1 {
			profile, placement, count = candidate, candidatePlacement, count+1
		}
	}
	if count != 1 || profile.Relation != 1 || profile.SchemaGeneration != source.Command.SchemaGeneration ||
		profile.LogicalSchemaDigest != source.LogicalSchemaDigest ||
		len(placement.Columns) < 1 || len(placement.Columns) > distribution.KeyspaceWidth {
		return source, profile, placement, hotshard.ErrInvalidPressureCut
	}
	return source, profile, placement, nil
}

func (factory *gatewayHotSplitFactory) allocateSplit(
	catalog *gateway.Snapshot,
	admission [32]byte,
	work hotshard.SplitWork,
	source gateway.ReplicatedShardDescriptor,
) (*autosplit.SplitPlan, error) {
	next, ok := catalog.NextShardAllocationGeneration(source.Distribution)
	if !ok {
		return nil, hotshard.ErrInvalidPressureCut
	}
	destinations := make([]autosplit.Destination, work.Candidate.Recommendation.BoundaryCount)
	leaders := make([]distribution.EndpointID, len(source.Replicas))
	for index := range source.Replicas {
		leaders[index] = source.Replicas[index].NativeEndpoint
	}
	for index := range destinations {
		destinations[index] = autosplit.Destination{
			Shard:                gatewayHotSplitShardID(admission, uint8(index+1)),
			AllocationGeneration: next + distribution.ShardAllocationGeneration(index),
			OwnershipEpoch:       1, Leaders: append([]distribution.EndpointID(nil), leaders...),
		}
	}
	manifest, _ := catalog.Manifest(source.Distribution)
	return autosplit.PlanSplit(manifest, autosplit.SplitRequest{
		Recommendation: work.Candidate.Recommendation, RetainChild: 0,
		NextRoutingVersion: manifest.Version() + 1, AllocationHighWater: next - 1,
		Destinations: destinations,
	})
}

func (factory *gatewayHotSplitFactory) buildChildTarget(
	catalog *gateway.Snapshot,
	admission [32]byte,
	child uint8,
	descriptor autosplit.SplitChild,
	source gateway.ReplicatedShardDescriptor,
	profile gateway.ReplicatedTableProfile,
	configuration gatewaySplitSource,
) (splitcontroller.ChildTarget, error) {
	if factory == nil || !gatewaySplitSourceMatches(configuration, source, profile) {
		return splitcontroller.ChildTarget{}, hotshard.ErrInvalidPressureCut
	}
	group := gatewayHotSplitChildGroup(source.Group, admission, child)
	authority := sqldriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: source.Command.ActivePolicyGeneration,
		ProtectionEpoch:        source.Command.ProtectionEpoch,
		OwnershipEpoch:         uint64(descriptor.OwnershipEpoch),
		SchemaGeneration:       source.Command.SchemaGeneration,
		RoutingVersion:         uint64(catalogGenerationManifestVersion(catalog, source.Distribution) + 1),
		RouteGeneration:        catalog.Generation() + 1,
	}
	replicas := make([]splitcontroller.ChildReplicaTarget, len(source.Replicas))
	for index, sourceReplica := range source.Replicas {
		var localReplica gatewaySplitReplica
		for _, replica := range configuration.Replicas {
			if replica.Node == sourceReplica.Node {
				localReplica = replica
				break
			}
		}
		if localReplica.Root == "" || localReplica.Snapshot == "" {
			return splitcontroller.ChildTarget{}, hotshard.ErrInvalidPressureCut
		}
		peerAddress, peerErr := catalog.Address(sourceReplica.Endpoint)
		nativeAddress, nativeErr := catalog.Address(sourceReplica.NativeEndpoint)
		controlAddress, controlErr := catalog.Address(sourceReplica.ControlEndpoint)
		if peerErr != nil || nativeErr != nil || controlErr != nil {
			return splitcontroller.ChildTarget{}, errors.Join(hotshard.ErrInvalidPressureCut, peerErr, nativeErr, controlErr)
		}
		identity, err := gatewayHotSplitChildReplicaIdentity(admission, child, uint8(index), group,
			source.Distribution, descriptor.Shard, descriptor.AllocationGeneration, sourceReplica.Member,
			authority, descriptor.Range, configuration)
		if err != nil {
			return splitcontroller.ChildTarget{}, err
		}
		runtimeRoot := splitcontroller.SplitChildRuntimeRoot(localReplica.Root, admission, child)
		replicas[index] = splitcontroller.ChildReplicaTarget{
			Member: sourceReplica.Member, Node: sourceReplica.Node, StoreID: identity.StoreID,
			// A child has a new WAL and mints its own first incarnation.
			NodeIncarnation: 1,
			Endpoint:        sourceReplica.Endpoint, NativeEndpoint: sourceReplica.NativeEndpoint,
			ControlEndpoint: sourceReplica.ControlEndpoint, WAL: identity.WAL,
			PeerAddress: peerAddress, NativeAddress: nativeAddress, ControlAddress: controlAddress,
			SnapshotAddress: localReplica.Snapshot,
			WALPath:         filepath.Join(runtimeRoot, "child.wal"),
			SQLPath:         filepath.Join(runtimeRoot, "stage.vdb"), RuntimeRoot: runtimeRoot,
			SQL: identity.SQL, Apply: identity.Apply,
			CertificateDigest: gatewayHotSplitDigest("certificate", admission, child, uint8(index)),
		}
	}
	childDigest, digestErr := sqldriver.ReplicatedSchemaManifest(replicas[0].SQL, replicas[0].Apply.Placement, configuration.LocalIndexes)
	if digestErr != nil {
		return splitcontroller.ChildTarget{}, digestErr
	}
	return splitcontroller.ChildTarget{
		Child: child, Endpoint: replicas[0].NativeEndpoint, Replicas: replicas,
		// Child membership starts at its independent static bootstrap, not
		// the parent's latest membership-change index.
		ReplicaSetVersion:      1,
		RelationManifestDigest: childDigest, LocalIndexes: cloneGatewaySplitIndexes(configuration.LocalIndexes),
		WAL: replicas[0].WAL, TopologyRecoveryEpoch: source.Group.TopologyRecoveryEpoch,
		Authority: authority, SQL: replicas[0].SQL.Clone(),
	}, nil
}

// gatewayHotSplitChildGroup is the Raft group planned for one split child.
func gatewayHotSplitChildGroup(parent raftmember.GroupKey, operation [32]byte, child uint8) raftmember.GroupKey {
	return raftmember.GroupKey{ClusterID: parent.ClusterID, ClusterIncarnation: parent.ClusterIncarnation,
		TopologyRecoveryEpoch: parent.TopologyRecoveryEpoch,
		ShardIncarnation:      gatewayHotSplitID("shard", operation, child, 0),
		GroupID:               gatewayHotSplitID("group", operation, child, 0)}
}

// gatewayHotSplitChildReplica is one child replica's replica-local identity.
type gatewayHotSplitChildReplica struct {
	StoreID [16]byte
	WAL     raftstore.Identity
	SQL     sqldriver.ReplicatedShardStoreIdentity
	Apply   sqldriver.ReplicatedApplyIdentity
}

// gatewayHotSplitChildReplicaIdentity is a pure function of the operation,
// the child's catalog coordinates, the planned member and authority, and the
// parent source configuration. Planning and descendant-source derivation both
// call it, so a derived source binds exactly the bytes the plan prepared.
func gatewayHotSplitChildReplicaIdentity(
	operation [32]byte, child, replica uint8, group raftmember.GroupKey,
	distributionName distribution.DistributionName, shard distribution.ShardID,
	allocation distribution.ShardAllocationGeneration, member uint64,
	authority sqldriver.ReplicatedAuthorityProfile, childRange distribution.KeyRange,
	configuration gatewaySplitSource,
) (gatewayHotSplitChildReplica, error) {
	template := configuration.Template
	storeID := gatewayHotSplitID("store", operation, child, replica)
	wal := raftstore.Identity{
		ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
		Distribution: string(distributionName), Shard: string(shard),
		AllocationGeneration: uint64(allocation),
		ShardIncarnation:     group.ShardIncarnation, GroupID: group.GroupID,
		MemberID: member, StoreID: storeID,
	}
	binding, err := raftmember.BindingForNewWAL(wal, group.TopologyRecoveryEpoch, authority)
	if err != nil {
		return gatewayHotSplitChildReplica{}, err
	}
	local := sqldriver.ShardStoreIdentity{
		Distribution: distributionName, Shard: shard, AllocationGeneration: allocation,
		LogID: gatewayHotSplitID("log", operation, child, replica),
	}
	storages := make([]string, configuration.SQL.RelationCount)
	for relation := range storages {
		storages[relation] = gatewayHotSplitStorage("relation-"+strconv.Itoa(relation+1), operation, child, replica)
	}
	base, err := sqldriver.NewReplicatedChildShardStoreBundleIdentity(local, binding, configuration.SQL, storages)
	if err != nil {
		return gatewayHotSplitChildReplica{}, err
	}
	apply, err := sqldriver.NewReplicatedChildApplyIdentity(
		base, gatewayHotSplitStorage("apply", operation, child, replica),
		gatewayHotSplitStorage("capture", operation, child, replica),
		sqldriver.ReplicatedApplyOptions{
			MaxSessions: template.MaxSessions,
			RetryWindow: template.RetryWindow,
			TxnLimits:   template.TxnLimits,
			Placement: sqldriver.ReplicatedPlacementProfile{
				Format:        template.Format,
				ShardKeys:     slices.Clone(template.ShardKeys),
				TupleVersion:  distribution.TupleVersion(template.TupleVersion),
				MapperVersion: distribution.MapperVersion(template.MapperVersion),
				Range:         childRange,
			},
		},
	)
	if err != nil {
		return gatewayHotSplitChildReplica{}, err
	}
	return gatewayHotSplitChildReplica{StoreID: storeID, WAL: wal, SQL: base, Apply: apply}, nil
}

type gatewayChildPreparationClient interface {
	Prepare(context.Context, rafttransport.NodeID, splitcontroller.ChildPreparation) (splitcontroller.ChildPrepareReceipt, error)
}

type gatewayCommittedChildPreparer struct{ client gatewayChildPreparationClient }

func (preparer gatewayCommittedChildPreparer) PrepareCommittedPlan(ctx context.Context, plan *splitcontroller.Plan) error {
	if ctx == nil || plan == nil || preparer.client == nil {
		return splitcontroller.ErrChildPreparation
	}
	admission := [32]byte(plan.OperationID())
	type job struct {
		preparation splitcontroller.ChildPreparation
		node        rafttransport.NodeID
	}
	jobs := make([]job, 0, (autosplit.MaxSplitChildren-1)*gateway.ServingReplicaCount)
	for child := uint8(0); child < autosplit.MaxSplitChildren; child++ {
		target, found := plan.Target(child)
		if !found {
			continue
		}
		descriptor, err := plan.ChildDescriptor(child)
		if err != nil {
			return err
		}
		allocationDigest := gatewayHotSplitDigest("allocation", admission, target.Child, 0)
		for replica := range target.Replicas {
			preparation, err := splitcontroller.NewChildPreparation(
				splitcontroller.OperationID(admission), allocationDigest,
				descriptor, target.SQL.UserTable, target, uint8(replica),
			)
			if err != nil {
				return err
			}
			jobs = append(jobs, job{preparation: preparation, node: target.Replicas[replica].Node})
		}
	}
	errorsByJob := make([]error, len(jobs))
	var wait sync.WaitGroup
	wait.Add(len(jobs))
	for index := range jobs {
		go func(index int) {
			defer wait.Done()
			item := jobs[index]
			for attempt := 0; attempt < gatewayHotSplitPrepareAttempts; attempt++ {
				receipt, err := preparer.client.Prepare(ctx, item.node, item.preparation)
				if err == nil {
					expected, expectedErr := splitcontroller.NewChildPrepareReceipt(
						item.preparation, item.preparation.ReplicaTarget(),
					)
					if expectedErr == nil && receipt.ReceiptDigest == expected.ReceiptDigest {
						errorsByJob[index] = nil
						return
					}
					err = errors.Join(splitcontroller.ErrChildPreparation, expectedErr)
				}
				errorsByJob[index] = err
				if !errors.Is(err, splitcontroller.ErrRuntimeStoreOutcomeUnknown) {
					return
				}
			}
		}(index)
	}
	wait.Wait()
	return errors.Join(errorsByJob...)
}

func gatewayHotSplitShardID(admission [32]byte, child uint8) distribution.ShardID {
	id := gatewayHotSplitID("name", admission, child, 0)
	return distribution.ShardID("split-" + hex.EncodeToString(id[:8]))
}

func gatewayHotSplitStorage(domain string, admission [32]byte, child, replica uint8) string {
	id := gatewayHotSplitDigest(domain, admission, child, replica)
	return hex.EncodeToString(id[:])
}

func gatewayHotSplitID(domain string, admission [32]byte, child, replica uint8) [16]byte {
	digest := gatewayHotSplitDigest(domain, admission, child, replica)
	var result [16]byte
	copy(result[:], digest[:16])
	return result
}

func gatewayHotSplitDigest(domain string, admission [32]byte, child, replica uint8) [32]byte {
	hash := sha256.New()
	_, _ = hash.Write([]byte("vibedb/gateway/hot-split/" + domain + "\x00"))
	_, _ = hash.Write(admission[:])
	_, _ = hash.Write([]byte{child, replica})
	var result [32]byte
	_ = hash.Sum(result[:0])
	return result
}

func catalogGenerationManifestVersion(
	catalog *gateway.Snapshot, name distribution.DistributionName,
) distribution.RoutingVersion {
	manifest, _ := catalog.Manifest(name)
	return manifest.Version()
}

var _ hotshard.SplitPlanFactory = (*gatewayHotSplitFactory)(nil)
