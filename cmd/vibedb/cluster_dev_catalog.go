package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"path/filepath"
	"slices"
	"strconv"
	"time"
)

func validateExistingDevCatalog(
	path string,
	manifest devClusterManifest,
	catalogGroup, ledgerGroup, dataGroup raftmember.GroupKey,
) error {
	catalogRoute, err := inspectDevPreparedRoute(
		nil, "catalog", gateway.ReplicatedCatalogDistribution,
		gateway.ReplicatedCatalogShard, gateway.ReplicatedCatalogTable,
		[]string{gateway.ReplicatedCatalogPrimaryKey}, catalogGroup, replication.Digest{},
		false, manifest.Members,
	)
	if err != nil {
		return err
	}
	ledgerHomeIdentity := deriveDevLedgerHomeIdentity(ledgerGroup)
	ledgerRoute, err := inspectDevPreparedRoute(
		nil, "ledger", devLedgerDistribution, devLedgerShard, devLedgerTable,
		[]string{devLedgerPrimaryKey}, ledgerGroup, ledgerHomeIdentity, false,
		manifest.LedgerMembers,
	)
	if err != nil {
		return err
	}
	dataRoute, err := inspectDevPreparedRoute(
		nil, "data", devDataDistribution, devDataShard, devDataTable,
		[]string{devDataPrimaryKey}, dataGroup, replication.Digest{}, true,
		manifest.DataMembers,
	)
	if err != nil {
		return err
	}
	snapshot, err := manifest.genesisProof.loadCatalog(path)
	if err != nil {
		return errors.Join(errDevCluster, err)
	}
	var replicaScratch [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	key, ok := orderedkey.AppendString(nil, []byte("dev-catalog-probe"), orderedkey.Ascending)
	if !ok {
		return errDevCluster
	}
	var scalarScratch [replication.MaxMutationKeyBytes + 16]byte
	resolved, ok := snapshot.ResolveReplicatedTableKey(
		[]byte(devDataTable), key, scalarScratch[:0], replicaScratch[:0],
	)
	if !ok || !resolved.Profile.Equal(dataRoute.table) ||
		resolved.Profile.Table != devDataTable ||
		!slices.Equal(resolved.Profile.PrimaryKeys, []string{devDataPrimaryKey}) || resolved.Profile.Relation != 1 ||
		len(resolved.Route.Replicas) != gateway.ServingReplicaCount ||
		resolved.Route.Group != dataGroup ||
		resolved.Profile.SchemaGeneration != resolved.Route.Command.SchemaGeneration ||
		resolved.Profile.LogicalSchemaDigest != resolved.Route.LogicalSchemaDigest {
		return errDevCluster
	}
	if !matchesExistingDevRoute(
		snapshot, gateway.ReplicatedCatalogDistribution, gateway.ReplicatedCatalogShard,
		"catalog", manifest.Members, catalogGroup, catalogRoute, replicaScratch[:0],
	) || !matchesExistingDevRoute(
		snapshot, devLedgerDistribution, devLedgerShard,
		"ledger", manifest.LedgerMembers, ledgerGroup, ledgerRoute, replicaScratch[:0],
	) || !matchesExistingDevRoute(
		snapshot, devDataDistribution, devDataShard,
		"data", manifest.DataMembers, dataGroup, dataRoute, replicaScratch[:0],
	) {
		return errDevCluster
	}
	topology, ok := snapshot.DurableRequestLedgerTopology()
	if !ok || len(topology.Ranges) != 1 ||
		topology.Ranges[0].Start != ([sha256.Size]byte{}) ||
		topology.Ranges[0].End != ([sha256.Size]byte{}) ||
		topology.Ranges[0].Identity != deriveDevLedgerHomeIdentity(ledgerGroup) ||
		topology.Ranges[0].Route.Group != ledgerGroup {
		return errDevCluster
	}
	for _, controlTable := range []string{gateway.ReplicatedCatalogTable, devLedgerTable} {
		if _, exposed := snapshot.ResolveReplicatedTableKey(
			[]byte(controlTable), key, scalarScratch[:0], replicaScratch[:0],
		); exposed {
			return errDevCluster
		}
	}
	return nil
}

func matchesExistingDevRoute(
	snapshot *gateway.Snapshot,
	distributionName distribution.DistributionName,
	shard distribution.ShardID,
	role string,
	members []devClusterMember,
	group raftmember.GroupKey,
	prepared devPreparedRoute,
	scratch []gateway.ReplicatedEndpoint,
) bool {
	route, ok := snapshot.ResolveReplicatedRoute(distributionName, shard, scratch)
	if !ok || route.Distribution != distributionName || route.Shard != shard ||
		route.Group != group || route.AllocationGeneration != 1 ||
		len(route.Replicas) != len(members) ||
		route.Command.ReplicaSetVersion != 1 ||
		route.Command.ActivePolicyGeneration != 1 || route.Command.ProtectionEpoch != 1 ||
		route.Command.OwnershipEpoch != 1 ||
		route.Command.SchemaGeneration != prepared.schemaGeneration ||
		route.Command.RelationManifestDigest != prepared.digest ||
		route.LogicalSchemaDigest != prepared.logicalSchemaDigest ||
		route.Command.RoutingVersion != 1 || route.Command.RouteGeneration != 1 {
		return false
	}
	wantRange, wantLineage, wantForwarding := deriveDevLogicalRangeAuthority(
		group, distributionName, shard, route.Command.RelationManifestDigest,
	)
	if route.RangeIdentity != wantRange || route.LineageDigest != wantLineage ||
		route.ForwardingRuleDigest != wantForwarding {
		return false
	}
	for index, member := range members {
		node, nodeErr := decodeDev16(member.Node)
		store, storeErr := decodeDev16(member.Store)
		prefix := role + "-member-" + strconv.Itoa(index+1)
		replica := route.Replicas[index]
		if nodeErr != nil || storeErr != nil || replica.Member != member.Member ||
			replica.Node != rafttransport.NodeID(node) || replica.StoreID != store ||
			replica.NodeIncarnation != 1 || replica.Endpoint != prefix ||
			replica.DataAddress != member.Peer || replica.NativeEndpoint != prefix+"-native" ||
			replica.Address != member.Native || replica.ControlEndpoint != prefix+"-control" ||
			replica.ControlAddress != member.Control {
			return false
		}
	}
	return true
}

func inspectDevPreparedRoute(
	endpoints map[distribution.EndpointID]string,
	role string,
	distributionName distribution.DistributionName,
	shard distribution.ShardID,
	table string,
	primaryKeys []string,
	group raftmember.GroupKey,
	requestLedgerIdentity replication.Digest,
	publishTable bool,
	members []devClusterMember,
) (devPreparedRoute, error) {
	return inspectDevPreparedBundleRoute(endpoints, role, distributionName, shard, table, primaryKeys, group,
		requestLedgerIdentity, publishTable, nil, members)
}

// inspectDevPreparedBundleRoute also authenticates the table's colocated
// global relations; every member must expose the same dense relation slots.
func inspectDevPreparedBundleRoute(
	endpoints map[distribution.EndpointID]string,
	role string,
	distributionName distribution.DistributionName,
	shard distribution.ShardID,
	table string,
	primaryKeys []string,
	group raftmember.GroupKey,
	requestLedgerIdentity replication.Digest,
	publishTable bool,
	globals []devTableGlobalIndex,
	members []devClusterMember,
) (devPreparedRoute, error) {
	result := devPreparedRoute{
		leaders:  make([]distribution.EndpointID, len(members)),
		replicas: make([]gateway.ReplicatedReplicaDescriptor, len(members)),
	}
	// Cold supervisor validation opens the same SQL tables as serving
	// startup. A killed io_uring owner can retain kernel file references after
	// reaping, so share one bounded lock-admission deadline across this route.
	// Only lock acquisition waits; schema validation and recovery run once.
	opening := sqldriver.ReplicatedOpenOptions{WriterLockContext: context.Background(),
		WriterLockDeadline: time.Now().Add(devStartupWriterLockWait)}
	for index, member := range members {
		prefix := fmt.Sprintf("%s-member-%d", role, index+1)
		result.leaders[index] = distribution.EndpointID(prefix)
		native := distribution.EndpointID(prefix + "-native")
		control := distribution.EndpointID(prefix + "-control")
		if endpoints != nil {
			endpoints[result.leaders[index]] = member.Peer
			endpoints[native] = member.Native
			endpoints[control] = member.Control
		}
		node, nodeErr := decodeDev16(member.Node)
		store, storeErr := decodeDev16(member.Store)
		if nodeErr != nil || storeErr != nil {
			return devPreparedRoute{}, errDevCluster
		}
		result.replicas[index] = gateway.ReplicatedReplicaDescriptor{
			Member: member.Member, Node: rafttransport.NodeID(node), StoreID: store,
			NodeIncarnation: 1, Endpoint: result.leaders[index],
			NativeEndpoint: native, ControlEndpoint: control,
		}
		imageRaw, readErr := readDevFile(
			filepath.Join(devMemberRoot(member), "member.vdb"),
			devSQLCatalogMaxBytes,
		)
		if readErr != nil {
			return devPreparedRoute{}, errors.Join(errDevCluster, readErr)
		}
		var image sqldriver.ReplicatedSchemaCatalogImage
		var imageErr error
		if proof := member.fresh; proof != nil {
			digest := sha256.Sum256(imageRaw)
			if proof.catalog != digest {
				proof.image, proof.store, proof.state, imageErr = sqldriver.InspectFreshBootstrap(filepath.Join(devMemberRoot(member), "member.vdb.tables"), imageRaw)
				if imageErr == nil {
					proof.catalog = digest
					proof.sql, proof.apply = [32]byte{}, [32]byte{}
				}
			}
			image = proof.image
		} else {
			image, imageErr = sqldriver.ValidateReplicatedSchemaCatalogImage(imageRaw)
		}
		if imageErr != nil {
			return devPreparedRoute{}, errors.Join(errDevCluster, imageErr)
		}
		profile, relations, machineDigest, profileErr := readDevReplicatedBundleProfile(
			member, distributionName, shard, table, primaryKeys, group,
			requestLedgerIdentity, globals, image, opening,
		)
		if profileErr != nil {
			return devPreparedRoute{}, profileErr
		}
		if index == 0 {
			result.digest = machineDigest
			result.applyDigest = image.ApplyProfileDigest
			result.schemaGeneration = image.SchemaGeneration
			// Private catalog and ledger tables still need their portable schema
			// identity for durable group transitions and snapshot recovery.
			result.logicalSchemaDigest = profile.LogicalSchemaDigest
			if publishTable {
				result.table, result.relations = profile, relations
			}
		} else if result.digest != machineDigest ||
			result.applyDigest != image.ApplyProfileDigest ||
			result.schemaGeneration != image.SchemaGeneration ||
			result.logicalSchemaDigest != profile.LogicalSchemaDigest ||
			publishTable && (!result.table.Equal(profile) || !slices.EqualFunc(result.relations, relations, func(a, b gateway.ReplicatedTableProfile) bool { return a.Equal(b) })) {
			return devPreparedRoute{}, errDevCluster
		}
	}
	return result, nil
}

func writeDevCatalog(
	m devClusterManifest,
	clusterID, clusterIncarnation,
	catalogShardIncarnation, catalogGroupID,
	ledgerShardIncarnation, ledgerGroupID,
	dataShardIncarnation, dataGroupID [16]byte,
) error {
	endpoints := make(map[distribution.EndpointID]string,
		(len(m.Members)+len(m.LedgerMembers)+len(m.DataMembers))*3)
	catalogGroup := raftmember.GroupKey{ClusterID: clusterID, ClusterIncarnation: clusterIncarnation, TopologyRecoveryEpoch: 1, ShardIncarnation: catalogShardIncarnation, GroupID: catalogGroupID}
	ledgerGroup := raftmember.GroupKey{ClusterID: clusterID, ClusterIncarnation: clusterIncarnation, TopologyRecoveryEpoch: 1, ShardIncarnation: ledgerShardIncarnation, GroupID: ledgerGroupID}
	dataGroup := raftmember.GroupKey{ClusterID: clusterID, ClusterIncarnation: clusterIncarnation, TopologyRecoveryEpoch: 1, ShardIncarnation: dataShardIncarnation, GroupID: dataGroupID}
	ledgerHomeIdentity := deriveDevLedgerHomeIdentity(ledgerGroup)
	catalogRoute, err := inspectDevPreparedRoute(endpoints,
		"catalog", gateway.ReplicatedCatalogDistribution, gateway.ReplicatedCatalogShard,
		gateway.ReplicatedCatalogTable, []string{gateway.ReplicatedCatalogPrimaryKey},
		catalogGroup, replication.Digest{}, false, m.Members,
	)
	if err != nil {
		return err
	}
	ledgerRoute, err := inspectDevPreparedRoute(endpoints,
		"ledger", devLedgerDistribution, devLedgerShard, devLedgerTable,
		[]string{devLedgerPrimaryKey}, ledgerGroup, ledgerHomeIdentity, false, m.LedgerMembers,
	)
	if err != nil {
		return err
	}
	dataRoute, err := inspectDevPreparedRoute(endpoints,
		"data", devDataDistribution, devDataShard, devDataTable, []string{devDataPrimaryKey},
		dataGroup, replication.Digest{}, true, m.DataMembers,
	)
	if err != nil {
		return err
	}
	snapshot, err := newDevCatalogSnapshot(
		endpoints, catalogGroup, ledgerGroup, dataGroup,
		catalogRoute, ledgerRoute, dataRoute,
	)
	if err != nil {
		return err
	}
	if m.genesisProof != nil {
		m.genesisProof.catalog, err = gateway.SaveSnapshotAfterWithReceipt(m.CatalogPath, 0, snapshot)
		return err
	}
	return gateway.SaveSnapshot(m.CatalogPath, snapshot)
}

func newDevCatalogSnapshot(
	endpoints map[distribution.EndpointID]string,
	catalogGroup, ledgerGroup, dataGroup raftmember.GroupKey,
	catalogRoute, ledgerRoute, dataRoute devPreparedRoute,
) (*gateway.Snapshot, error) {
	catalogManifest, err := distribution.NewManifest(gateway.ReplicatedCatalogDistribution, 1, []distribution.Shard{{ID: gateway.ReplicatedCatalogShard, AllocationGeneration: 1, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}, Leaders: catalogRoute.leaders, Epoch: 1}})
	if err != nil {
		return nil, err
	}
	ledgerManifest, err := distribution.NewManifest(devLedgerDistribution, 1, []distribution.Shard{{ID: devLedgerShard, AllocationGeneration: 1, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}, Leaders: ledgerRoute.leaders, Epoch: 1}})
	if err != nil {
		return nil, err
	}
	dataManifest, err := distribution.NewManifest(devDataDistribution, 1, []distribution.Shard{{ID: devDataShard, AllocationGeneration: 1, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}, Leaders: dataRoute.leaders, Epoch: 1}})
	if err != nil {
		return nil, err
	}
	catalogRange, catalogLineage, catalogForwarding := deriveDevLogicalRangeAuthority(catalogGroup, gateway.ReplicatedCatalogDistribution, gateway.ReplicatedCatalogShard, catalogRoute.digest)
	ledgerRange, ledgerLineage, ledgerForwarding := deriveDevLogicalRangeAuthority(ledgerGroup, devLedgerDistribution, devLedgerShard, ledgerRoute.digest)
	dataRange, dataLineage, dataForwarding := deriveDevLogicalRangeAuthority(dataGroup, devDataDistribution, devDataShard, dataRoute.digest)
	ledgerHomeIdentity := deriveDevLedgerHomeIdentity(ledgerGroup)
	command := func(route devPreparedRoute) raftservice.CommandFence {
		return raftservice.CommandFence{ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1, SchemaGeneration: route.schemaGeneration, RelationManifestDigest: route.digest, RoutingVersion: 1, RouteGeneration: 1}
	}
	return gateway.NewSnapshotWithReplicatedTableMetadata(
		distribution.ClusterConfig{
			Distributions: []distribution.DistributionSpec{
				{Name: gateway.ReplicatedCatalogDistribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion},
				{Name: devLedgerDistribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion},
				{Name: devDataDistribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			},
			Placements: []distribution.TablePlacement{
				{Table: gateway.ReplicatedCatalogTable, Distribution: gateway.ReplicatedCatalogDistribution, Columns: []string{gateway.ReplicatedCatalogPrimaryKey}},
				{Table: devLedgerTable, Distribution: devLedgerDistribution, Columns: []string{devLedgerPrimaryKey}},
				{Table: devDataTable, Distribution: devDataDistribution, Columns: []string{devDataPrimaryKey}},
			},
			Manifests: []*distribution.Manifest{catalogManifest, ledgerManifest, dataManifest},
		},
		endpoints, 1, nil, nil,
		[]gateway.ReplicatedShardDescriptor{
			{Distribution: gateway.ReplicatedCatalogDistribution, Shard: gateway.ReplicatedCatalogShard, Group: catalogGroup, AllocationGeneration: 1, Command: command(catalogRoute), LogicalSchemaDigest: catalogRoute.logicalSchemaDigest, RangeIdentity: catalogRange, LineageDigest: catalogLineage, ForwardingRuleDigest: catalogForwarding, Replicas: catalogRoute.replicas},
			{Distribution: devLedgerDistribution, Shard: devLedgerShard, Group: ledgerGroup, AllocationGeneration: 1, Command: command(ledgerRoute), LogicalSchemaDigest: ledgerRoute.logicalSchemaDigest, RangeIdentity: ledgerRange, LineageDigest: ledgerLineage, ForwardingRuleDigest: ledgerForwarding, RequestLedgerRanges: []gateway.DurableRequestLedgerRangeDescriptor{{Identity: ledgerHomeIdentity}}, Replicas: ledgerRoute.replicas},
			{Distribution: devDataDistribution, Shard: devDataShard, Group: dataGroup, AllocationGeneration: 1, Command: command(dataRoute), LogicalSchemaDigest: dataRoute.logicalSchemaDigest, RangeIdentity: dataRange, LineageDigest: dataLineage, ForwardingRuleDigest: dataForwarding, Replicas: dataRoute.replicas},
		},
		[]gateway.ReplicatedTableProfile{dataRoute.table},
	)
}

func readDevReplicatedTableProfile(
	member devClusterMember,
	distributionName distribution.DistributionName,
	shard distribution.ShardID,
	table string, primaryKeys []string,
	group raftmember.GroupKey,
	requestLedgerIdentity replication.Digest,
	image sqldriver.ReplicatedSchemaCatalogImage,
	opening ...sqldriver.ReplicatedOpenOptions,
) (gateway.ReplicatedTableProfile, [32]byte, error) {
	profile, _, digest, err := readDevReplicatedBundleProfile(member, distributionName, shard, table, primaryKeys,
		group, requestLedgerIdentity, nil, image, opening...)
	return profile, digest, err
}

// readDevReplicatedBundleProfile returns the base profile plus one profile
// per colocated global relation. Each relation shares the bundle's portable
// schema identity and publishes its own retained storage limits.
func readDevReplicatedBundleProfile(
	member devClusterMember,
	distributionName distribution.DistributionName,
	shard distribution.ShardID,
	table string, primaryKeys []string,
	group raftmember.GroupKey,
	requestLedgerIdentity replication.Digest,
	globals []devTableGlobalIndex,
	image sqldriver.ReplicatedSchemaCatalogImage,
	opening ...sqldriver.ReplicatedOpenOptions,
) (gateway.ReplicatedTableProfile, []gateway.ReplicatedTableProfile, [32]byte, error) {
	fail := func(err error) (gateway.ReplicatedTableProfile, []gateway.ReplicatedTableProfile, [32]byte, error) {
		return gateway.ReplicatedTableProfile{}, nil, [32]byte{}, err
	}
	root := devMemberRoot(member)
	identityRaw, err := readDevFile(filepath.Join(root, "sql-identity.vibejson"), 1<<20)
	if err != nil {
		return fail(errors.Join(errDevCluster, err))
	}
	applyRaw, err := readDevFile(filepath.Join(root, "apply-identity.vibejson"), 1<<20)
	if err != nil {
		return fail(errors.Join(errDevCluster, err))
	}
	var identity sqldriver.ReplicatedShardStoreIdentity
	var apply sqldriver.ReplicatedApplyIdentity
	proof := member.fresh
	if proof != nil && proof.sql == sha256.Sum256(identityRaw) && proof.apply == sha256.Sum256(applyRaw) {
		identity, apply = proof.store, proof.state
	} else {
		if err := identity.UnmarshalJSON(identityRaw); err != nil {
			return fail(errors.Join(errDevCluster, err))
		}
		if err := apply.UnmarshalJSON(applyRaw); err != nil {
			return fail(errors.Join(errDevCluster, err))
		}
		if proof != nil {
			if !identity.Equal(proof.store) || !apply.Equal(proof.state) {
				return fail(errDevCluster)
			}
			proof.sql, proof.apply = sha256.Sum256(identityRaw), sha256.Sum256(applyRaw)
		}
	}
	storeID, err := decodeDev16(member.Store)
	if err != nil {
		return fail(err)
	}
	expectedBinding := sqldriver.ReplicatedShardStoreBinding{
		ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
		TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
		Distribution:          string(distributionName), Shard: string(shard),
		AllocationGeneration: 1, ShardIncarnation: group.ShardIncarnation,
		GroupID: group.GroupID, MemberID: member.Member, StoreID: storeID,
		Authority: sqldriver.ReplicatedAuthorityProfile{
			ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1,
			SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1,
		},
	}
	expectedPlacement := sqldriver.ReplicatedPlacementProfile{
		Format: sqldriver.ReplicatedPlacementProfileFormat, ShardKeys: slices.Clone(primaryKeys),
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		Range:         distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}
	ledgerMatches := apply.RequestLedgerCapacityBytes == 0 &&
		apply.RequestLedgerCleanupReserveBytes == 0 &&
		apply.RequestLedgerRangeStart == ([sha256.Size]byte{}) &&
		apply.RequestLedgerRangeEnd == ([sha256.Size]byte{}) &&
		apply.RequestLedgerRangeIdentity == ([sha256.Size]byte{})
	if requestLedgerIdentity != (replication.Digest{}) {
		ledgerMatches = apply.RequestLedgerCapacityBytes == devLedgerCapacityBytes &&
			apply.RequestLedgerCleanupReserveBytes == devLedgerCleanupReserveBytes &&
			apply.RequestLedgerRangeStart == ([sha256.Size]byte{}) &&
			apply.RequestLedgerRangeEnd == ([sha256.Size]byte{}) &&
			apply.RequestLedgerRangeIdentity == [sha256.Size]byte(requestLedgerIdentity)
	}
	if identity.Binding != expectedBinding || identity.UserTable != table ||
		!slices.Equal(identity.UserPrimaryKeys, primaryKeys) || int(identity.RelationCount) != 1+len(globals) ||
		len(identity.Relations) != 1+len(globals) || identity.RelationSchemaGeneration != image.SchemaGeneration ||
		identity.RelationManifestDigest != image.LocalRelationManifestDigest ||
		apply.ValidationDigest != image.ApplyProfileDigest || apply.MaxSessions != 128 ||
		apply.RetryWindow != 8 || apply.TxnLimits.MaxTables != 16 ||
		apply.TxnLimits.MaxDocuments != 4096 || apply.TxnLimits.MaxBytes != 384<<20 ||
		!apply.Placement.Equal(expectedPlacement) ||
		!ledgerMatches {
		return fail(errDevCluster)
	}
	relation := identity.Relations[0]
	if relation.Relation != 1 || relation.Kind != sqldriver.ReplicatedShardRelationJSON ||
		relation.Table != table || relation.Limits != identity.UserLimits ||
		identity.UserLimits.MaxKeyBytes <= 0 ||
		identity.UserLimits.MaxKeyBytes > replication.MaxMutationKeyBytes ||
		identity.UserLimits.MaxDocumentBytes <= 0 ||
		identity.UserLimits.MaxDocumentBytes > replication.MaxMutationValueBytes {
		return fail(errDevCluster)
	}
	manifestDigest := image.RelationManifestDigest
	if proof == nil {
		var manifestErr error
		database, err := sqldriver.OpenReplicatedShardStoreWithApply(
			filepath.Join(root, "member.vdb"), identity, apply, opening...,
		)
		if err != nil {
			return fail(errors.Join(errDevCluster, err))
		}
		manifestDigest, manifestErr = database.ReplicatedRelationManifestForBinding(identity, apply.Placement, identity.Binding)
		if err := errors.Join(manifestErr, database.Close()); err != nil {
			return fail(errors.Join(errDevCluster, err))
		}
	}
	logicalDigest, err := devLogicalSchemaForPreparedImage(identity, manifestDigest, image)
	if err != nil {
		return fail(errors.Join(errDevCluster, err))
	}
	relations, err := devGlobalRelationProfiles(identity, globals, len(primaryKeys), image.SchemaGeneration, replication.Digest(logicalDigest))
	if err != nil {
		return fail(err)
	}
	return gateway.ReplicatedTableProfile{
		Table: table, Relation: replication.RelationID(relation.Relation),
		PrimaryKeys: slices.Clone(primaryKeys), SchemaGeneration: image.SchemaGeneration,
		LogicalSchemaDigest: replication.Digest(logicalDigest),
		MaxKeyBytes:         uint16(identity.UserLimits.MaxKeyBytes),
		MaxDocumentBytes:    uint32(identity.UserLimits.MaxDocumentBytes),
	}, relations, manifestDigest, nil
}

// devGlobalRelationProfiles binds each retained global relation slot to its
// declared index before publishing it. The profile key is the index path: the
// relation is placed by the index key in the base table's own distribution.
func devGlobalRelationProfiles(identity sqldriver.ReplicatedShardStoreIdentity, globals []devTableGlobalIndex,
	locatorCount int, schemaGeneration uint64, logical replication.Digest,
) ([]gateway.ReplicatedTableProfile, error) {
	if len(identity.Relations) != 1+len(globals) {
		return nil, errDevCluster
	}
	var profiles []gateway.ReplicatedTableProfile
	for i, global := range globals {
		relation, want := identity.Relations[i+1], devTableRelationSQL(global, locatorCount)
		if relation.Relation != uint16(i+2) || relation.Kind != sqldriver.ReplicatedShardRelationGlobalIndex ||
			relation.Table != want.Table || relation.IndexID != want.IndexID || relation.Incarnation != want.Incarnation ||
			relation.LocatorCount != want.LocatorCount || relation.Unique != want.Unique || relation.KeyEncoding != want.KeyEncoding ||
			relation.KeyArity != want.KeyArity || relation.TupleVersion != want.TupleVersion ||
			relation.MapperVersion != want.MapperVersion || relation.BucketBits != want.BucketBits ||
			relation.Limits.MaxKeyBytes <= 0 || relation.Limits.MaxKeyBytes > replication.MaxMutationKeyBytes ||
			relation.Limits.MaxDocumentBytes <= 0 || relation.Limits.MaxDocumentBytes > replication.MaxMutationValueBytes {
			return nil, fmt.Errorf("%w: global relation slot %d differs from index %q", errDevCluster, i+2, global.Name)
		}
		profiles = append(profiles, gateway.ReplicatedTableProfile{
			Table: global.Relation, Relation: replication.RelationID(relation.Relation), PrimaryKeys: slices.Clone(global.Paths),
			SchemaGeneration: schemaGeneration, LogicalSchemaDigest: logical,
			MaxKeyBytes: uint16(relation.Limits.MaxKeyBytes), MaxDocumentBytes: uint32(relation.Limits.MaxDocumentBytes),
		})
	}
	return profiles, nil
}

// devMemberRoot points at the group-local SQL/WAL directory. Legacy role
// manifests kept those artifacts beside serve-rf3.vibejson; grouped physical
// nodes record the independent root explicitly while sharing one node log.
func devMemberRoot(member devClusterMember) string {
	if member.GroupRoot != "" {
		return member.GroupRoot
	}
	return filepath.Dir(member.ServeManifest)
}

func devLogicalSchemaForPreparedImage(identity sqldriver.ReplicatedShardStoreIdentity,
	machine [sha256.Size]byte, image sqldriver.ReplicatedSchemaCatalogImage,
) ([sha256.Size]byte, error) {
	if machine == ([sha256.Size]byte{}) || machine != image.RelationManifestDigest ||
		identity.RelationManifestDigest != image.LocalRelationManifestDigest || identity.RelationSchemaGeneration != image.SchemaGeneration {
		return [sha256.Size]byte{}, fmt.Errorf("%w: prepared catalog schema differs from opened store", errDevCluster)
	}
	// The image certifies the placement-bound machine manifest. Public table
	// profiles instead use the portable logical schema derived from the exact
	// authenticated SQL identity, never that machine digest.
	return sqldriver.ReplicatedRelationManifestDigest(identity)
}

// deriveDevLogicalRangeAuthority certifies the three independent logical
// authorities from the already-authenticated Raft group, manifest locator, and
// relation grammar. The domains are permanent and disjoint; no time, process,
// endpoint, member-local store, or caller-provided randomness participates, so
// every replica and a crash-resumed bootstrap derives byte-identical values.
func deriveDevLogicalRangeAuthority(
	group raftmember.GroupKey,
	distributionName distribution.DistributionName,
	shard distribution.ShardID,
	relationManifestDigest [32]byte,
) (replication.Digest, replication.Digest, replication.Digest) {
	return deriveDevAuthorityDigest("vibedb/dev/range-identity/format-0\x00", group, distributionName, shard, relationManifestDigest),
		deriveDevAuthorityDigest("vibedb/dev/range-lineage/format-0\x00", group, distributionName, shard, relationManifestDigest),
		deriveDevAuthorityDigest("vibedb/dev/forwarding-rule/format-0\x00", group, distributionName, shard, relationManifestDigest)
}

func deriveDevLedgerHomeIdentity(
	group raftmember.GroupKey,
) replication.Digest {
	hash := sha256.New()
	_, _ = hash.Write([]byte("vibedb/dev/request-ledger-home/format-0\x00"))
	appendDevGroupAuthority(hash, group)
	var width [4]byte
	binary.BigEndian.PutUint32(width[:], uint32(len(devLedgerDistribution)))
	_, _ = hash.Write(width[:])
	_, _ = hash.Write([]byte(devLedgerDistribution))
	binary.BigEndian.PutUint32(width[:], uint32(len(devLedgerShard)))
	_, _ = hash.Write(width[:])
	_, _ = hash.Write([]byte(devLedgerShard))
	var fullRange [sha256.Size * 2]byte
	_, _ = hash.Write(fullRange[:])
	var result replication.Digest
	copy(result[:], hash.Sum(nil))
	return result
}

func deriveDevAuthorityDigest(
	domain string,
	group raftmember.GroupKey,
	distributionName distribution.DistributionName,
	shard distribution.ShardID,
	relationManifestDigest [32]byte,
) replication.Digest {
	hash := sha256.New()
	_, _ = hash.Write([]byte(domain))
	appendDevGroupAuthority(hash, group)
	var width [4]byte
	binary.BigEndian.PutUint32(width[:], uint32(len(distributionName)))
	_, _ = hash.Write(width[:])
	_, _ = hash.Write([]byte(distributionName))
	binary.BigEndian.PutUint32(width[:], uint32(len(shard)))
	_, _ = hash.Write(width[:])
	_, _ = hash.Write([]byte(shard))
	// The bootstrap manifest is generation one and covers [0,+infinity).
	var generation [16]byte
	binary.BigEndian.PutUint64(generation[0:8], 1)
	binary.BigEndian.PutUint64(generation[8:16], 1)
	_, _ = hash.Write(generation[:])
	_, _ = hash.Write(relationManifestDigest[:])
	var result replication.Digest
	copy(result[:], hash.Sum(nil))
	return result
}

func appendDevGroupAuthority(hash interface{ Write([]byte) (int, error) }, group raftmember.GroupKey) {
	_, _ = hash.Write(group.ClusterID[:])
	_, _ = hash.Write(group.ClusterIncarnation[:])
	var epoch [8]byte
	binary.BigEndian.PutUint64(epoch[:], group.TopologyRecoveryEpoch)
	_, _ = hash.Write(epoch[:])
	_, _ = hash.Write(group.ShardIncarnation[:])
	_, _ = hash.Write(group.GroupID[:])
}
