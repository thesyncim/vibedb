package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sort"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// A fresh table's catalog and split-source proofs describe the same inspected
// route. Share that inspection for this call only. The split proof still reads
// and verifies each member's durable preparation and SQL identity.
type devPhysicalTableProof struct {
	schema    devTableSchema
	route     devPreparedRoute
	endpoints map[distribution.EndpointID]string
}

func inspectDevPhysicalTableProof(table devTableProvision, members []devClusterMember, group raftmember.GroupKey, completed bool) (devPhysicalTableProof, error) {
	if len(members) != devClusterRF3 || group == (raftmember.GroupKey{}) {
		return devPhysicalTableProof{}, errDevCluster
	}
	schema, err := devTableSchemaOf(table)
	if err != nil {
		return devPhysicalTableProof{}, err
	}
	endpoints := make(map[distribution.EndpointID]string)
	var route devPreparedRoute
	physical := members[0].GroupRoot != ""
	if completed && physical {
		route, err = plannedDevPhysicalTableRoute(endpoints, table, schema, members, group)
	} else {
		role := "data"
		if physical {
			role = table.artifactStem()
		}
		route, err = inspectDevPreparedBundleRoute(endpoints, role, distribution.DistributionName(table.distribution()), "all", table.Table, table.PrimaryKeys, group, replication.Digest{}, true, schema.globals, members)
	}
	if err != nil {
		return devPhysicalTableProof{}, err
	}

	return devPhysicalTableProof{schema: schema, route: route, endpoints: endpoints}, nil
}

func buildDevPhysicalTableProvision(table devTableProvision, members []devClusterMember, group raftmember.GroupKey, completed bool) ([]byte, error) {
	proof, err := inspectDevPhysicalTableProof(table, members, group, completed)
	if err != nil {
		return nil, err
	}
	return proof.provision(table, group)
}

func (proof *devPhysicalTableProof) provision(table devTableProvision, group raftmember.GroupKey) ([]byte, error) {
	addition, err := proof.snapshot(table, group)
	if err != nil {
		return nil, err
	}
	return gateway.AppendReplicatedTableProvision(nil, addition)
}

func (proof *devPhysicalTableProof) snapshot(table devTableProvision, group raftmember.GroupKey) (*gateway.Snapshot, error) {
	schema, route, endpoints := proof.schema, proof.route, proof.endpoints
	name := distribution.DistributionName(table.Distribution)
	manifest, err := distribution.NewManifest(name, 1, []distribution.Shard{{ID: "all", AllocationGeneration: 1, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}, Leaders: route.leaders, Epoch: 1}})
	if err != nil {
		return nil, err
	}
	// Each global relation is placed by its index key in the base table's own
	// distribution, so the one group owns base rows and index entries alike
	// until a split partitions both by their own key points.
	placements := []distribution.TablePlacement{{Table: table.Table, Distribution: name, Columns: slices.Clone(table.PrimaryKeys)}}
	for _, global := range schema.globals {
		placements = append(placements, distribution.TablePlacement{Table: global.Relation, Distribution: name, Columns: slices.Clone(global.Paths), Colocated: true})
	}
	rangeID, lineage, forwarding := deriveDevLogicalRangeAuthority(group, name, "all", route.digest)
	return gateway.NewSnapshotWithReplicatedTableMetadata(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: name, Arity: len(table.PrimaryKeys), MapperVersion: distribution.NativeMapperVersion}},
		Placements:    placements, Manifests: []*distribution.Manifest{manifest},
	}, endpoints, 1, schema.indexDescriptors(table), nil, []gateway.ReplicatedShardDescriptor{{Distribution: name, Shard: "all", Group: group, AllocationGeneration: 1,
		Command:             raftservice.CommandFence{ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1, SchemaGeneration: route.schemaGeneration, RelationManifestDigest: route.digest, RoutingVersion: 1, RouteGeneration: 1},
		LogicalSchemaDigest: route.table.LogicalSchemaDigest, RangeIdentity: rangeID, LineageDigest: lineage, ForwardingRuleDigest: forwarding, Replicas: route.replicas,
	}}, append([]gateway.ReplicatedTableProfile{route.table}, route.relations...), []gateway.ReplicatedTableDeclaration{{Table: table.Table, CreateTable: table.CreateTable}})
}

// buildDevPhysicalTableSplitSource retains the exact prepared SQL identity of
// one independently provisioned table. It deliberately reads the durable
// preparation records and every member-local identity instead of rebuilding a
// source from the mutable live route. nested opts the root into
// catalog-derived descendant sources; only a node-log group may set it.
func buildDevPhysicalTableSplitSource(root string, table devTableProvision, members []devClusterMember, group raftmember.GroupKey, completed, nested bool) ([]byte, error) {
	if len(members) != devClusterRF3 || group == (raftmember.GroupKey{}) || table.ProvisionBundleFormat != gateway.ReplicatedTableProvisionBundleFormat {
		return nil, errDevCluster
	}

	proof, err := inspectDevPhysicalTableProof(table, members, group, completed)
	if err != nil {
		return nil, err
	}
	return proof.splitSource(root, table, members, group, nested)
}

func (proof *devPhysicalTableProof) splitSource(root string, table devTableProvision, members []devClusterMember, group raftmember.GroupKey, nested bool) ([]byte, error) {
	schema, route := proof.schema, proof.route
	globals := schema.globalRelations(len(table.PrimaryKeys))
	placement := sqldriver.ReplicatedPlacementProfile{
		Format: sqldriver.ReplicatedPlacementProfileFormat, ShardKeys: slices.Clone(table.PrimaryKeys),
		TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
		Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}
	var source devReplicaSplitSource
	var logical replication.Digest
	var machine [sha256.Size]byte
	var apply devPrepareApply
	for index, member := range members {
		preparePath := filepath.Join(root, fmt.Sprintf("prepare-%s-member-%d.vibejson", table.artifactStem(), index+1))
		raw, readErr := readDevFile(preparePath, 1<<20)
		if readErr != nil {
			return nil, readErr
		}
		prepare, err := member.verifiedPreparation(raw)
		if err != nil ||
			prepare.Root != devMemberRoot(member) || prepare.MemberID != member.Member || prepare.StoreID != member.Store ||
			prepare.Table != table.Table || prepare.CreateTable != table.CreateTable ||
			!slices.Equal(prepare.SchemaStatements, schema.statements) || !slices.Equal(prepare.GlobalIndexes, globals) ||
			prepare.Distribution != table.distribution() || prepare.Shard != "all" || prepare.AllocationGeneration != 1 ||
			prepare.GroupID != table.GroupID || prepare.ShardIncarnation != table.ShardIncarnation ||
			!slices.Equal(prepare.Apply.ShardKeys, table.PrimaryKeys) || len(prepare.Members) != devClusterRF3 {
			return nil, errors.Join(errDevCluster, err)
		}
		clusterID, clusterErr := decodeDev16(prepare.ClusterID)
		clusterIncarnation, incarnationErr := decodeDev16(prepare.ClusterIncarnation)
		shardIncarnation, shardErr := decodeDev16(prepare.ShardIncarnation)
		groupID, groupErr := decodeDev16(prepare.GroupID)
		storeID, storeErr := decodeDev16(prepare.StoreID)
		if clusterErr != nil || incarnationErr != nil || shardErr != nil || groupErr != nil || storeErr != nil ||
			clusterID != group.ClusterID || clusterIncarnation != group.ClusterIncarnation ||
			shardIncarnation != group.ShardIncarnation || groupID != group.GroupID ||
			prepare.TopologyRecoveryEpoch != group.TopologyRecoveryEpoch {
			return nil, errors.Join(errDevCluster, clusterErr, incarnationErr, shardErr, groupErr, storeErr)
		}
		if index != 0 && !prepare.Apply.equal(apply) {
			return nil, errDevCluster
		}
		if index == 0 {
			apply = prepare.Apply
		}
		for peerIndex, peer := range members {
			preparedPeer := prepare.Members[peerIndex]
			if preparedPeer.MemberID != peer.Member || preparedPeer.NodeID != peer.Node || preparedPeer.PeerAddress != peer.Peer {
				return nil, errDevCluster
			}
		}
		identityRaw, err := readDevFile(filepath.Join(devMemberRoot(member), "sql-identity.vibejson"), 1<<20)
		if err != nil {
			return nil, err
		}
		var identity sqldriver.ReplicatedShardStoreIdentity
		if proof := member.fresh; proof != nil && proof.sql == sha256.Sum256(identityRaw) {
			identity = proof.store
		} else if err := identity.UnmarshalJSON(identityRaw); err != nil {
			return nil, errors.Join(errDevCluster, err)
		}
		if identity.Binding != (sqldriver.ReplicatedShardStoreBinding{
			ClusterID: clusterID, ClusterIncarnation: clusterIncarnation, TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
			Distribution: table.distribution(), Shard: "all", AllocationGeneration: 1,
			ShardIncarnation: shardIncarnation, GroupID: groupID, MemberID: member.Member, StoreID: storeID,
			Authority: sqldriver.ReplicatedAuthorityProfile{ActivePolicyGeneration: prepare.Authority.ActivePolicyGeneration,
				ProtectionEpoch: prepare.Authority.ProtectionEpoch, OwnershipEpoch: prepare.Authority.OwnershipEpoch,
				SchemaGeneration: prepare.Authority.SchemaGeneration, RoutingVersion: prepare.Authority.RoutingVersion,
				RouteGeneration: prepare.Authority.RouteGeneration},
		}) || identity.UserTable != table.Table || !slices.Equal(identity.UserPrimaryKeys, table.PrimaryKeys) || int(identity.RelationCount) != 1+len(globals) {
			return nil, errors.Join(errDevCluster, err)
		}
		// The retained statement list authenticates the local-index digest and
		// every global slot; no index proof is manufactured from a digest.
		if err := sqldriver.ValidateReplicatedChildSchema(identity, table.CreateTable, schema.statements, globals); err != nil {
			return nil, err
		}
		portable, err := sqldriver.ReplicatedRelationManifestDigest(identity)
		if err != nil {
			return nil, err
		}
		actualMachine, err := sqldriver.ReplicatedSchemaManifest(identity, placement, schema.locals)
		if err != nil || actualMachine != route.digest {
			return nil, errors.Join(errDevCluster, err)
		}
		if index == 0 {
			logical, machine = replication.Digest(portable), actualMachine
			source.ClusterID, source.ClusterIncarnation, source.TopologyRecoveryEpoch = group.ClusterID, group.ClusterIncarnation, group.TopologyRecoveryEpoch
			source.ShardIncarnation, source.GroupID = group.ShardIncarnation, group.GroupID
			source.SchemaGeneration, source.Table, source.SQL = identity.Binding.Authority.SchemaGeneration, table.Table, identity.Clone()
		} else if replication.Digest(portable) != logical || actualMachine != machine || identity.UserLimits != source.SQL.UserLimits {
			return nil, errDevCluster
		}
	}
	if logical != route.table.LogicalSchemaDigest || machine != route.digest || source.SQL.Binding.Authority.SchemaGeneration == 0 {
		return nil, errDevCluster
	}
	source.RelationManifestDigest = machine
	source.LocalIndexes = schema.splitIndexes()
	if nested {
		source.DescendantRoots = "nested"
	}
	source.Placement = devReplicaSplitPlacement{Format: placement.Format, ShardKeys: slices.Clone(placement.ShardKeys),
		TupleVersion: uint16(placement.TupleVersion), MapperVersion: uint16(placement.MapperVersion),
		RangeStart: placement.Range.Start, RangeEnd: placement.Range.End.Point, RangeEndMax: placement.Range.End.Max}
	source.Template = devReplicaSplitTemplate{MaxSessions: apply.MaxSessions, RetryWindow: apply.RetryWindow,
		TxnLimits: durable.TxnLimits{MaxTables: apply.MaxTables, MaxDocuments: apply.MaxDocuments, MaxBytes: apply.MaxBytes},
		Format:    placement.Format, ShardKeys: slices.Clone(placement.ShardKeys), TupleVersion: uint16(placement.TupleVersion), MapperVersion: uint16(placement.MapperVersion),
		MaxBatchDocuments: source.SQL.UserLimits.MaxBatchDocuments, MaxBatchBytes: source.SQL.UserLimits.MaxBatchBytes}
	for _, member := range members {
		source.Replicas = append(source.Replicas, devReplicaSplitSourceReplica{Node: member.Node,
			ChildRoot: filepath.Join(devMemberRoot(member), "split-children")})
	}
	sort.Slice(source.Replicas, func(left, right int) bool { return source.Replicas[left].Node < source.Replicas[right].Node })
	return marshalDevManifest(&source)
}

func validateDevPhysicalTableSplitSource(root string, bundleRaw []byte, table devTableProvision, members []devClusterMember, group raftmember.GroupKey, nested bool) error {
	schema, err := devTableSchemaOf(table)
	if err != nil {
		return err
	}
	globals := schema.globalRelations(len(table.PrimaryKeys))
	descendants := ""
	if nested {
		descendants = "nested"
	}
	catalogRaw, sourceRaw, err := gateway.OpenReplicatedTableProvisionBundle(bundleRaw)
	if err != nil {
		return err
	}
	addition, err := gateway.OpenReplicatedTableProvision(catalogRaw)
	if err != nil {
		return err
	}
	var source devReplicaSplitSource
	if err := vibejson.Unmarshal(sourceRaw, &source); err != nil {
		return errors.Join(errDevCluster, err)
	}
	canonical, err := marshalDevManifest(&source)
	if err != nil || !bytes.Equal(canonical, sourceRaw) || len(source.Replicas) != devClusterRF3 ||
		source.ClusterID != group.ClusterID || source.ClusterIncarnation != group.ClusterIncarnation ||
		source.TopologyRecoveryEpoch != group.TopologyRecoveryEpoch || source.ShardIncarnation != group.ShardIncarnation ||
		source.GroupID != group.GroupID || source.SchemaGeneration == 0 || source.Table != table.Table ||
		source.SQL.Binding.ClusterID != group.ClusterID || source.SQL.Binding.ClusterIncarnation != group.ClusterIncarnation ||
		source.SQL.Binding.TopologyRecoveryEpoch != group.TopologyRecoveryEpoch || source.SQL.Binding.Distribution != table.distribution() ||
		source.SQL.Binding.Shard != "all" || source.SQL.Binding.AllocationGeneration != 1 || source.SQL.Binding.ShardIncarnation != group.ShardIncarnation ||
		source.SQL.Binding.GroupID != group.GroupID || source.SQL.UserTable != table.Table || !slices.Equal(source.SQL.UserPrimaryKeys, table.PrimaryKeys) ||
		int(source.SQL.RelationCount) != 1+len(globals) || source.SQL.RelationSchemaGeneration != source.SchemaGeneration ||
		source.SQL.Binding.Authority.SchemaGeneration != source.SchemaGeneration ||
		!slices.EqualFunc(source.LocalIndexes, schema.splitIndexes(), func(a, b devReplicaSplitIndex) bool {
			return a.Name == b.Name && slices.Equal(a.Paths, b.Paths)
		}) || source.DescendantRoots != descendants {
		return errDevCluster
	}
	if err := sqldriver.ValidateReplicatedChildSchema(source.SQL, table.CreateTable, schema.statements, globals); err != nil {
		return err
	}
	placement := sqldriver.ReplicatedPlacementProfile{Format: source.Placement.Format, ShardKeys: slices.Clone(source.Placement.ShardKeys),
		TupleVersion: distribution.TupleVersion(source.Placement.TupleVersion), MapperVersion: distribution.MapperVersion(source.Placement.MapperVersion),
		Range: distribution.KeyRange{Start: source.Placement.RangeStart, End: distribution.KeyspaceEnd{Point: source.Placement.RangeEnd, Max: source.Placement.RangeEndMax}}}
	if placement.Format != sqldriver.ReplicatedPlacementProfileFormat ||
		placement.TupleVersion != distribution.CurrentTupleVersion || placement.MapperVersion != distribution.NativeMapperVersion ||
		!slices.Equal(placement.ShardKeys, table.PrimaryKeys) || placement.Range.Start != ([8]byte{}) || !placement.Range.End.Max {
		return errDevCluster
	}
	var apply devPrepareApply
	var preparedAuthority devPrepareAuthority
	for index, member := range members {
		preparePath := filepath.Join(root, fmt.Sprintf("prepare-%s-member-%d.vibejson", table.artifactStem(), index+1))
		prepareRaw, readErr := readDevFile(preparePath, 1<<20)
		if readErr != nil {
			return readErr
		}
		var prepare devPrepareManifest
		if err := vibejson.Unmarshal(prepareRaw, &prepare); err != nil {
			return errors.Join(errDevCluster, err)
		}
		canonicalPrepare, marshalErr := marshalDevManifest(&prepare)
		if marshalErr != nil || !bytes.Equal(canonicalPrepare, prepareRaw) ||
			prepare.Root != devMemberRoot(member) || prepare.MemberID != member.Member || prepare.StoreID != member.Store ||
			prepare.Table != table.Table || prepare.CreateTable != table.CreateTable || prepare.Distribution != table.distribution() ||
			!slices.Equal(prepare.SchemaStatements, schema.statements) || !slices.Equal(prepare.GlobalIndexes, globals) ||
			prepare.Shard != "all" || prepare.AllocationGeneration != 1 || prepare.GroupID != table.GroupID ||
			prepare.ShardIncarnation != table.ShardIncarnation || !slices.Equal(prepare.Apply.ShardKeys, table.PrimaryKeys) ||
			len(prepare.Members) != devClusterRF3 {
			return errors.Join(errDevCluster, marshalErr)
		}
		if index == 0 {
			apply = prepare.Apply
			preparedAuthority = prepare.Authority
		} else if !prepare.Apply.equal(apply) {
			return errDevCluster
		}
	}
	if source.Template.MaxSessions != apply.MaxSessions || source.Template.RetryWindow != apply.RetryWindow ||
		source.Template.TxnLimits.MaxTables != apply.MaxTables || source.Template.TxnLimits.MaxDocuments != apply.MaxDocuments ||
		source.Template.TxnLimits.MaxBytes != apply.MaxBytes || !slices.Equal(source.Template.ShardKeys, apply.ShardKeys) ||
		source.Template.Format != source.Placement.Format || source.Template.TupleVersion != source.Placement.TupleVersion ||
		source.Template.MapperVersion != source.Placement.MapperVersion ||
		source.Template.MaxBatchDocuments != source.SQL.UserLimits.MaxBatchDocuments ||
		source.Template.MaxBatchBytes != source.SQL.UserLimits.MaxBatchBytes ||
		source.SQL.Binding.Authority != (sqldriver.ReplicatedAuthorityProfile{
			ActivePolicyGeneration: preparedAuthority.ActivePolicyGeneration,
			ProtectionEpoch:        preparedAuthority.ProtectionEpoch,
			OwnershipEpoch:         preparedAuthority.OwnershipEpoch,
			SchemaGeneration:       preparedAuthority.SchemaGeneration,
			RoutingVersion:         preparedAuthority.RoutingVersion,
			RouteGeneration:        preparedAuthority.RouteGeneration,
		}) {
		return errDevCluster
	}
	logical, err := sqldriver.ReplicatedRelationManifestDigest(source.SQL)
	if err != nil {
		return err
	}
	machine, err := sqldriver.ReplicatedSchemaManifest(source.SQL, placement, schema.locals)
	if err != nil || machine != source.RelationManifestDigest || logical == ([sha256.Size]byte{}) {
		return errors.Join(errDevCluster, err)
	}
	descriptors, profiles := addition.ReplicatedShardDescriptors(), addition.ReplicatedTableProfiles()
	base := slices.IndexFunc(profiles, func(profile gateway.ReplicatedTableProfile) bool { return profile.Table == table.Table })
	relations, relationErr := devGlobalRelationProfiles(source.SQL, schema.globals, len(table.PrimaryKeys), source.SchemaGeneration, replication.Digest(logical))
	if base < 0 || relationErr != nil || len(profiles) != 1+len(relations) {
		return errors.Join(errDevCluster, relationErr)
	}
	for _, relation := range relations {
		if !slices.ContainsFunc(profiles, func(p gateway.ReplicatedTableProfile) bool { return p.Equal(relation) }) {
			return fmt.Errorf("%w: catalog profile for global relation %q differs from the retained source", errDevCluster, relation.Table)
		}
	}
	profiles[0], profiles[base] = profiles[base], profiles[0]
	if len(descriptors) != 1 || descriptors[0].Group != group ||
		descriptors[0].Distribution != distribution.DistributionName(table.distribution()) || descriptors[0].Shard != "all" ||
		descriptors[0].AllocationGeneration != 1 ||
		descriptors[0].Command.RelationManifestDigest != machine || descriptors[0].LogicalSchemaDigest != replication.Digest(logical) ||
		descriptors[0].Command.ActivePolicyGeneration != source.SQL.Binding.Authority.ActivePolicyGeneration ||
		descriptors[0].Command.ProtectionEpoch != source.SQL.Binding.Authority.ProtectionEpoch ||
		descriptors[0].Command.OwnershipEpoch != source.SQL.Binding.Authority.OwnershipEpoch ||
		descriptors[0].Command.SchemaGeneration != source.SQL.Binding.Authority.SchemaGeneration ||
		descriptors[0].Command.RoutingVersion != source.SQL.Binding.Authority.RoutingVersion ||
		descriptors[0].Command.RouteGeneration != source.SQL.Binding.Authority.RouteGeneration ||
		profiles[0].Table != table.Table || !slices.Equal(profiles[0].PrimaryKeys, table.PrimaryKeys) || profiles[0].SchemaGeneration != source.SchemaGeneration ||
		profiles[0].LogicalSchemaDigest != replication.Digest(logical) {
		return errDevCluster
	}
	var byNode bytemap.Table[uint32]
	byNode.Reserve(len(members))
	childRoots := make([]string, 0, len(members))
	boundMember := false
	for _, member := range members {
		byNode.PutString(member.Node, uint32(len(childRoots)))
		childRoots = append(childRoots, filepath.Join(devMemberRoot(member), "split-children"))
		storeID, decodeErr := decodeDev16(member.Store)
		if decodeErr != nil {
			return decodeErr
		}
		if source.SQL.Binding.MemberID == member.Member && source.SQL.Binding.StoreID == storeID {
			boundMember = true
		}
	}
	if !boundMember {
		return errDevCluster
	}
	for _, replica := range source.Replicas {
		idx, found := byNode.GetString(replica.Node)
		if !found || replica.ChildRoot != childRoots[idx] {
			return errDevCluster
		}
		byNode.DeleteString(replica.Node)
	}
	if byNode.Len() != 0 {
		return errDevCluster
	}
	return nil
}

// A completed fragment preserves the initial schema proof even after an
// authorized ALTER changes the live catalog. The pure driver schema builders
// share the cold store's exact digest grammar without acquiring writer locks.
// A relation bundle has no pure builder: its proof is each member's sealed
// preparation identity, authenticated against the retained declaration by the
// same validator and digest functions the gateway applies to the split source.
func plannedDevPhysicalTableRoute(endpoints map[distribution.EndpointID]string, table devTableProvision, tableSchema devTableSchema, members []devClusterMember, group raftmember.GroupKey) (devPreparedRoute, error) {
	statement, err := query.PrepareDML(table.CreateTable)
	if err != nil {
		return devPreparedRoute{}, err
	}
	defer statement.Release()
	definition, err := statement.LowerTable()
	if err != nil {
		return devPreparedRoute{}, err
	}
	result := devPreparedRoute{
		leaders: make([]distribution.EndpointID, len(members)), replicas: make([]gateway.ReplicatedReplicaDescriptor, len(members)),
		schemaGeneration: 1,
	}
	placement := sqldriver.ReplicatedPlacementProfile{
		Format: sqldriver.ReplicatedPlacementProfileFormat, ShardKeys: slices.Clone(table.PrimaryKeys),
		TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
		Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}
	triggers, err := sqldriver.ReplicatedDeclaredTriggers(statement.Tree().CreateTable)
	if err != nil {
		return devPreparedRoute{}, err
	}
	schema := sqldriver.InitialReplicatedRelationSchema{Table: table.Table, PrimaryKeys: slices.Clone(table.PrimaryKeys), Triggers: triggers,
		LocalIndexes: tableSchema.locals, Schema: definition.Schema}
	for index, member := range members {
		node, nodeErr := decodeDev16(member.Node)
		store, storeErr := decodeDev16(member.Store)
		if nodeErr != nil || storeErr != nil {
			return devPreparedRoute{}, errDevCluster
		}
		binding := sqldriver.ReplicatedShardStoreBinding{
			ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation, TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
			Distribution: table.Distribution, Shard: "all", AllocationGeneration: 1,
			ShardIncarnation: group.ShardIncarnation, GroupID: group.GroupID, MemberID: member.Member, StoreID: store,
			Authority: sqldriver.ReplicatedAuthorityProfile{ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1, SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1},
		}
		var digest [sha256.Size]byte
		var logical [sha256.Size]byte
		var limits sqldriver.ReplicatedShardStoreLimits
		var relations []gateway.ReplicatedTableProfile
		if len(tableSchema.globals) == 0 {
			digest, limits, err = sqldriver.InitialReplicatedRelationManifest(binding, placement, schema)
			if err == nil {
				logical, err = sqldriver.InitialReplicatedLogicalSchemaDigest(binding, placement, schema)
			}
		} else {
			digest, logical, limits, relations, err = sealedDevPhysicalBundleRoute(member, table, tableSchema, binding, placement)
		}
		if err != nil {
			return devPreparedRoute{}, err
		}
		profile := gateway.ReplicatedTableProfile{
			Table: table.Table, Relation: 1, PrimaryKeys: slices.Clone(table.PrimaryKeys), SchemaGeneration: 1,
			LogicalSchemaDigest: logical, MaxKeyBytes: uint16(limits.MaxKeyBytes), MaxDocumentBytes: uint32(limits.MaxDocumentBytes),
		}
		if index == 0 {
			result.digest, result.table, result.relations = digest, profile, relations
		} else if result.digest != digest || !result.table.Equal(profile) || !slices.EqualFunc(result.relations, relations, func(a, b gateway.ReplicatedTableProfile) bool { return a.Equal(b) }) {
			return devPreparedRoute{}, errDevCluster
		}
		prefix := fmt.Sprintf("%s-member-%d", table.artifactStem(), index+1)
		result.leaders[index] = distribution.EndpointID(prefix)
		result.replicas[index] = gateway.ReplicatedReplicaDescriptor{
			Member: member.Member, Node: rafttransport.NodeID(node), StoreID: store, NodeIncarnation: 1,
			Endpoint: result.leaders[index], NativeEndpoint: distribution.EndpointID(prefix + "-native"), ControlEndpoint: distribution.EndpointID(prefix + "-control"),
		}
		endpoints[result.leaders[index]] = member.Peer
		endpoints[result.replicas[index].NativeEndpoint] = member.Native
		endpoints[result.replicas[index].ControlEndpoint] = member.Control
	}
	return result, nil
}

func sealedDevPhysicalBundleRoute(member devClusterMember, table devTableProvision, schema devTableSchema,
	binding sqldriver.ReplicatedShardStoreBinding, placement sqldriver.ReplicatedPlacementProfile,
) ([sha256.Size]byte, [sha256.Size]byte, sqldriver.ReplicatedShardStoreLimits, []gateway.ReplicatedTableProfile, error) {
	fail := func(err error) ([sha256.Size]byte, [sha256.Size]byte, sqldriver.ReplicatedShardStoreLimits, []gateway.ReplicatedTableProfile, error) {
		return [sha256.Size]byte{}, [sha256.Size]byte{}, sqldriver.ReplicatedShardStoreLimits{}, nil, err
	}
	raw, err := readDevFile(filepath.Join(member.GroupRoot, "sql-identity.vibejson"), 1<<20)
	if err != nil {
		return fail(err)
	}
	var identity sqldriver.ReplicatedShardStoreIdentity
	if err := identity.UnmarshalJSON(raw); err != nil || identity.Binding != binding ||
		identity.UserTable != table.Table || !slices.Equal(identity.UserPrimaryKeys, table.PrimaryKeys) ||
		identity.RelationSchemaGeneration != binding.Authority.SchemaGeneration {
		return fail(errors.Join(errDevCluster, err))
	}
	if err := sqldriver.ValidateReplicatedChildSchema(identity, table.CreateTable, schema.statements, schema.globalRelations(len(table.PrimaryKeys))); err != nil {
		return fail(err)
	}
	digest, err := sqldriver.ReplicatedSchemaManifest(identity, placement, schema.locals)
	if err != nil {
		return fail(err)
	}
	logical, err := sqldriver.ReplicatedRelationManifestDigest(identity)
	if err != nil {
		return fail(err)
	}
	relations, err := devGlobalRelationProfiles(identity, schema.globals, len(table.PrimaryKeys), binding.Authority.SchemaGeneration, replication.Digest(logical))
	if err != nil {
		return fail(err)
	}
	return digest, logical, identity.UserLimits, relations, nil
}
