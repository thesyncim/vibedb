package gateway

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"errors"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// SchemaDDLReplicaBuild binds an authenticated build response to its replica.
// The coordinator retains all requests and receipts before installation. A
// plan constructed here is not permission to publish or release the route gate.
type SchemaDDLReplicaBuild struct {
	Node    rafttransport.NodeID
	Member  uint64
	Request schemainstall.BuildRequest
	Target  clusterdriver.ReplicatedSchemaDDLTarget
}

type schemaDDLReplicaKey struct {
	group  raftmember.GroupKey
	node   rafttransport.NodeID
	member uint64
}

type schemaDDLReplicaWantEntry struct {
	key  schemaDDLReplicaKey
	idx  int
	seen bool
}

func compareSchemaDDLReplicaKey(a, b schemaDDLReplicaKey) int {
	if c := compareMembershipGrantGroup(a.group, b.group); c != 0 {
		return c
	}
	if c := bytes.Compare(a.node[:], b.node[:]); c != 0 {
		return c
	}
	return cmp.Compare(a.member, b.member)
}

func buildSchemaDDLReplicaWant(descriptors []ReplicatedShardDescriptor, dist distribution.DistributionName) []schemaDDLReplicaWantEntry {
	var want []schemaDDLReplicaWantEntry
	for i, d := range descriptors {
		if d.Distribution == dist {
			for _, replica := range d.Replicas {
				want = append(want, schemaDDLReplicaWantEntry{
					key: schemaDDLReplicaKey{d.Group, replica.Node, replica.Member},
					idx: i,
				})
			}
		}
	}
	slices.SortFunc(want, func(a, b schemaDDLReplicaWantEntry) int {
		return compareSchemaDDLReplicaKey(a.key, b.key)
	})
	return want
}

func lookupSchemaDDLReplicaWant(want []schemaDDLReplicaWantEntry, key schemaDDLReplicaKey) (int, bool) {
	pos, ok := slices.BinarySearchFunc(want, key, func(e schemaDDLReplicaWantEntry, k schemaDDLReplicaKey) int {
		return compareSchemaDDLReplicaKey(e.key, k)
	})
	if !ok {
		return -1, false
	}
	return pos, true
}

func findReplicatedTableProfile(profiles []ReplicatedTableProfile, table string) (ReplicatedTableProfile, bool) {
	for _, profile := range profiles {
		if profile.Table == table {
			return profile, true
		}
	}
	return ReplicatedTableProfile{}, false
}

func validateAndDescribeSchemaDDLBuilds(
	state *Snapshot,
	operation [32]byte,
	sql string,
	sqlDigest [sha256.Size]byte,
	builds []SchemaDDLReplicaBuild,
	want []schemaDDLReplicaWantEntry,
	descriptors []ReplicatedShardDescriptor,
	expectedProfile ReplicatedTableProfile,
	indexes []IndexDescriptor,
	expected sqldriver.TableInfo,
	noOp bool,
	reconcile bool,
) (logical replication.Digest, finalRelations []clusterdriver.ReplicatedShardRelationIdentity, err error) {
	type groupCutEntry struct {
		group raftmember.GroupKey
		proof clusterdriver.ReplicatedSchemaTargetProof
	}
	var groupCuts []groupCutEntry
	for _, build := range builds {
		r := build.Request
		key := schemaDDLReplicaKey{r.Group, build.Node, build.Member}
		pos, found := lookupSchemaDDLReplicaWant(want, key)
		if !found || want[pos].seen {
			return logical, nil, ErrSchemaRollout
		}
		want[pos].seen = true
		desc := descriptors[want[pos].idx]
		proof := build.Target.Proof
		if _, err := schemainstall.BuildRequestDigest(r); err != nil || r.Operation != operation ||
			r.SQLBytes != uint64(len(sql)) || r.SQLDigest != sqlDigest ||
			r.AllocationGeneration != desc.AllocationGeneration ||
			build.Target.NoOp != noOp {
			if reconcile {
				return logical, nil, errors.Join(err, ErrSchemaRolloutConflict)
			}
			return logical, nil, errors.Join(err, ErrSchemaRollout)
		}
		if reconcile {
			if r.FromSchemaGeneration+1 != desc.Command.SchemaGeneration ||
				proof.Catalog.SchemaGeneration != desc.Command.SchemaGeneration ||
				proof.Catalog.RelationManifestDigest != desc.Command.RelationManifestDigest {
				return logical, nil, ErrSchemaRolloutConflict
			}
		} else if r.FromSchemaGeneration != desc.Command.SchemaGeneration ||
			r.FromRelationManifestDigest != replication.Digest(desc.Command.RelationManifestDigest) {
			return logical, nil, ErrSchemaRollout
		}
		if err := clusterdriver.ValidateReplicatedSchemaDDLTarget(build.Target, r.SourceApplied, r.FromSchemaGeneration); err != nil {
			return logical, nil, err
		}
		if noOp {
			continue
		}
		if !reconcile {
			gcPos, exists := slices.BinarySearchFunc(groupCuts, r.Group, func(e groupCutEntry, g raftmember.GroupKey) int {
				return compareMembershipGrantGroup(e.group, g)
			})
			if exists {
				prior := groupCuts[gcPos].proof
				if prior.SourceApplied != proof.SourceApplied || prior.ApplyContract != proof.ApplyContract ||
					prior.Catalog.RelationManifestDigest != proof.Catalog.RelationManifestDigest || prior.Relations.TotalRows != proof.Relations.TotalRows {
					return logical, nil, ErrSchemaRollout
				}
			} else {
				groupCuts = slices.Insert(groupCuts, gcPos, groupCutEntry{group: r.Group, proof: proof})
			}
		}
		description, err := clusterdriver.DescribeReplicatedSchemaCatalogImage(build.Target.Catalog)
		if err != nil {
			return logical, nil, err
		}
		if logical != (replication.Digest{}) && logical != replication.Digest(description.LogicalSchemaDigest) {
			if reconcile {
				return logical, nil, ErrSchemaRolloutConflict
			}
			return logical, nil, ErrSchemaRollout
		}
		logical = replication.Digest(description.LogicalSchemaDigest)
		if finalRelations == nil {
			finalRelations = slices.Clone(description.Store.Relations)
		} else if !sameSchemaDDLRelationTopology(finalRelations, description.Store.Relations) {
			if reconcile {
				return logical, nil, ErrSchemaRolloutConflict
			}
			return logical, nil, ErrSchemaRollout
		}
		validateDesc := desc
		if reconcile {
			validateDesc.Command.SchemaGeneration = r.FromSchemaGeneration
			validateDesc.Command.RelationManifestDigest = r.FromRelationManifestDigest
		}
		if err := state.validateSchemaDDLDescription(validateDesc, expectedProfile, build.Member, description, indexes, expected); err != nil {
			return logical, nil, err
		}
	}
	return logical, finalRelations, nil
}

// BuildReplicatedSchemaDDLPlan derives one complete distribution schema cut
// from all three receipts for every affected shard. It updates portable table
// schema, shard-specific command manifests, and exact index metadata together,
// preserving table placement, replica rosters, durable range/request identities,
// declarations and lifetime index-ID high-waters. No catalog is published here.
func BuildReplicatedSchemaDDLPlan(current *Snapshot, operation [32]byte, table, sql string, builds []SchemaDDLReplicaBuild) (*Snapshot, []SchemaRolloutReplicaPlan, error) {
	if current == nil || current.Generation() == math.MaxUint64 || operation == ([32]byte{}) || len(sql) == 0 || len(sql) > clusterdriver.ReplicatedChildSchemaMaxBytes {
		return nil, nil, ErrSchemaRollout
	}
	statement, err := query.PrepareDML(sql)
	if err != nil {
		return nil, nil, err
	}
	defer statement.Release()
	tree := statement.Tree()
	if err := rejectReplicatedUniqueIndex(sql, tree); err != nil {
		return nil, nil, err
	}
	state, err := current.initialCatalogState()
	if err != nil {
		return nil, nil, err
	}
	placement, found := state.Placement(table)
	if !found {
		return nil, nil, sqldriver.ErrTableNotFound
	}
	indexes, indexNoOp, err := state.schemaDDLPlanIndexesParsed(table, sql, statement)
	if err != nil {
		return nil, nil, err
	}
	declarations, declarationNoOp, err := state.schemaDDLPlanDeclarationsParsed(table, sql, tree)
	if err != nil {
		return nil, nil, err
	}
	noOp := indexNoOp || declarationNoOp
	targetTable := schemaDDLTargetTableFromStmt(table, tree)
	descriptors, profiles := state.replicatedDescriptors(), state.replicatedTableProfiles()
	sourceDescriptors := state.replicatedDescriptors()
	sourceProfile, foundProfile := findReplicatedTableProfile(profiles, table)
	if !foundProfile || sourceProfile.Table == "" {
		return nil, nil, ErrSchemaRollout
	}
	expectedProfile := sourceProfile
	expectedProfile.Table = targetTable
	want := buildSchemaDDLReplicaWant(descriptors, placement.Distribution)
	if len(want) == 0 || len(builds) != len(want) {
		return nil, nil, ErrSchemaRollout
	}
	var expected sqldriver.TableInfo
	if !noOp {
		var ok bool
		expected, ok = declaredTableInfoFromDeclarations(declarations, targetTable, sourceProfile.PrimaryKeys)
		if !ok {
			return nil, nil, ErrSchemaRollout
		}
	}
	logical, finalRelations, err := validateAndDescribeSchemaDDLBuilds(
		state, operation, sql, sha256.Sum256([]byte(sql)), builds, want,
		sourceDescriptors, expectedProfile, indexes, expected, noOp, false,
	)
	if err != nil {
		return nil, nil, err
	}
	if noOp {
		return current, nil, nil
	}
	for _, build := range builds {
		pos, _ := lookupSchemaDDLReplicaWant(want, schemaDDLReplicaKey{build.Request.Group, build.Node, build.Member})
		i := want[pos].idx
		proof := build.Target.Proof
		descriptors[i].Command.SchemaGeneration = proof.Catalog.SchemaGeneration
		descriptors[i].Command.RelationManifestDigest = proof.Catalog.RelationManifestDigest
		descriptors[i].LogicalSchemaDigest = logical
	}
	config, profiles, err := state.applySchemaDDLGlobalIndexTopology(placement, sourceProfile, targetTable, indexes, finalRelations, logical, profiles)
	if err != nil {
		return nil, nil, err
	}
	stats := renameSchemaDDLStatistics(state.statistics.Descriptors(), table, targetTable)
	target, err := NewSnapshotWithReplicatedTableMetadata(config, state.endpoints, state.Generation()+1, indexes,
		stats, descriptors, profiles, declarations)
	if err != nil {
		return nil, nil, err
	}
	target, err = state.advanceCatalogState(target)
	if err != nil {
		return nil, nil, err
	}
	changes, err := state.schemaRolloutChanges(target)
	if err != nil {
		return nil, nil, err
	}
	plans := make([]SchemaRolloutReplicaPlan, 0, len(builds))
	for _, build := range builds {
		// Derive against the specific group. A node/member pair can occur in
		// several groups on one multigroup node and is not globally unique.
		pos, _ := lookupSchemaDDLReplicaWant(want, schemaDDLReplicaKey{build.Request.Group, build.Node, build.Member})
		before := sourceDescriptors[want[pos].idx]
		proof := build.Target.Proof
		plans = append(plans, SchemaRolloutReplicaPlan{Node: build.Node, Member: build.Member, Bundle: slices.Clone(build.Target.Catalog),
			Request: schemainstall.Request{Operation: operation, Group: before.Group, AllocationGeneration: before.AllocationGeneration,
				FromSchemaGeneration: before.Command.SchemaGeneration, FromRelationManifestDigest: replication.Digest(before.Command.RelationManifestDigest),
				ToSchemaGeneration: proof.Catalog.SchemaGeneration, ToRelationManifestDigest: proof.Catalog.RelationManifestDigest,
				ApplyContractDigest: proof.ApplyContract, BundleDigest: proof.Catalog.Digest, BundleBytes: proof.Catalog.Bytes}})
	}
	if err := validateSchemaRolloutReplicaPlans(operation, target, changes, plans); err != nil {
		return nil, nil, err
	}
	slices.SortFunc(plans, func(a, b SchemaRolloutReplicaPlan) int {
		if c := compareMembershipGrantGroup(a.Request.Group, b.Request.Group); c != 0 {
			return c
		}
		if a.Member < b.Member {
			return -1
		}
		if a.Member > b.Member {
			return 1
		}
		return 0
	})
	return target, plans, nil
}

// ReconcileAppliedReplicatedSchemaDDLCatalog repairs the narrow publication
// cut where every shard descriptor already names the retained target, while
// the portable index/declaration metadata is still the source view. It returns
// matched=false for an ordinary source-generation rollout. No replica action
// is produced: all RF3 target generations and manifests must already match.
func ReconcileAppliedReplicatedSchemaDDLCatalog(current *Snapshot, operation [32]byte,
	table, sql string, builds []SchemaDDLReplicaBuild,
) (*Snapshot, bool, error) {
	if current == nil || current.Generation() == math.MaxUint64 || operation == ([32]byte{}) ||
		len(sql) == 0 || len(sql) > clusterdriver.ReplicatedChildSchemaMaxBytes {
		return nil, false, ErrSchemaRollout
	}
	statement, err := query.PrepareDML(sql)
	if err != nil {
		return nil, false, err
	}
	defer statement.Release()
	tree := statement.Tree()
	if err := rejectReplicatedUniqueIndex(sql, tree); err != nil {
		return nil, false, err
	}
	state, err := current.initialCatalogState()
	if err != nil {
		return nil, false, err
	}
	placement, found := state.Placement(table)
	if !found {
		return nil, false, sqldriver.ErrTableNotFound
	}
	descriptors, profiles := state.replicatedDescriptors(), state.replicatedTableProfiles()
	want := buildSchemaDDLReplicaWant(descriptors, placement.Distribution)
	if len(want) == 0 || len(builds) != len(want) {
		return nil, false, ErrSchemaRollout
	}
	// A single ordinary source descriptor means this is not the repair cut.
	for _, build := range builds {
		pos, ok := lookupSchemaDDLReplicaWant(want, schemaDDLReplicaKey{build.Request.Group, build.Node, build.Member})
		if !ok {
			return nil, false, ErrSchemaRollout
		}
		if build.Request.FromSchemaGeneration == descriptors[want[pos].idx].Command.SchemaGeneration {
			return nil, false, nil
		}
	}
	indexes, indexNoOp, err := state.schemaDDLPlanIndexesParsed(table, sql, statement)
	alreadyCataloged := errors.Is(err, sqldriver.ErrIndexExists)
	if alreadyCataloged {
		indexes = state.indexDescriptors()
		err = nil
	}
	if err != nil {
		return nil, true, err
	}
	declarations, declarationNoOp, err := state.schemaDDLPlanDeclarationsParsed(table, sql, tree)
	if err != nil || indexNoOp || declarationNoOp {
		return nil, true, errors.Join(err, ErrSchemaRolloutConflict)
	}
	sourceProfile, foundProfile := findReplicatedTableProfile(profiles, table)
	if !foundProfile || sourceProfile.Table == "" {
		return nil, true, ErrSchemaRollout
	}
	targetTable := schemaDDLTargetTableFromStmt(table, tree)
	expectedProfile := sourceProfile
	expectedProfile.Table = targetTable
	expected, ok := declaredTableInfoFromDeclarations(declarations, targetTable, sourceProfile.PrimaryKeys)
	if !ok {
		return nil, true, ErrSchemaRollout
	}
	logical, finalRelations, err := validateAndDescribeSchemaDDLBuilds(
		state, operation, sql, sha256.Sum256([]byte(sql)), builds, want,
		descriptors, expectedProfile, indexes, expected, false, true,
	)
	if err != nil {
		return nil, true, err
	}
	for _, profile := range profiles {
		p, ok := state.Placement(profile.Table)
		if !ok {
			return nil, true, ErrSchemaRollout
		}
		if p.Distribution == placement.Distribution &&
			(profile.SchemaGeneration == 0 || profile.LogicalSchemaDigest != logical) {
			return nil, true, ErrSchemaRolloutConflict
		}
	}
	if alreadyCataloged {
		return current, true, nil
	}
	config, nextProfiles, err := state.reconcileSchemaDDLGlobalIndexTopology(placement, sourceProfile, targetTable, indexes, finalRelations, logical, profiles)
	if err != nil {
		return nil, true, err
	}
	stats := renameSchemaDDLStatistics(state.statistics.Descriptors(), table, targetTable)
	target, err := NewSnapshotWithReplicatedTableMetadata(config, state.endpoints,
		state.Generation()+1, indexes, stats, descriptors, nextProfiles, declarations)
	if err != nil {
		return nil, true, err
	}
	target, err = state.advanceCatalogState(target)
	return target, true, err
}

// ResolveReplicatedSchemaDDLTable returns the one base table affected by the
// supported online DDL grammar. DROP INDEX follows PostgreSQL's table-free
// spelling by resolving the retained catalog index identity.
func ResolveReplicatedSchemaDDLTable(current *Snapshot, sql string) (string, error) {
	if current == nil {
		return "", ErrSchemaRollout
	}
	statement, err := query.PrepareDML(sql)
	if err != nil {
		return "", err
	}
	defer statement.Release()
	tree := statement.Tree()
	if err := rejectReplicatedUniqueIndex(sql, tree); err != nil {
		return "", err
	}
	switch tree.Kind {
	case sqlast.KindAlterTable:
		if tree.AlterTable.IfExists {
			if _, found := current.Placement(tree.AlterTable.Table); !found {
				return "", nil
			}
		}
		return tree.AlterTable.Table, nil
	case sqlast.KindCreateIndex:
		return tree.CreateIndex.Table, nil
	case sqlast.KindTruncate:
		if err := checkSingleTruncateTarget(sql, tree.Truncate); err != nil {
			return "", err
		}
		return tree.Truncate.Table, nil
	case sqlast.KindDropIndex:
		if tree.DropIndex.HasTable {
			return tree.DropIndex.Table, nil
		}
		result := ""
		for _, index := range current.indexDescriptors() {
			if index.Name != tree.DropIndex.Name {
				continue
			}
			if result != "" && result != index.Table {
				return "", ErrSchemaRollout
			}
			result = index.Table
		}
		if result == "" {
			if tree.DropIndex.IfExists {
				return "", nil
			}
			return "", sqldriver.ErrIndexNotFound
		}
		return result, nil
	default:
		return "", sqlast.NewFeatureNotSupportedError(sql, 0,
			"distributed PostgreSQL DDL supports ALTER TABLE ADD COLUMN, CREATE INDEX, DROP INDEX, and TRUNCATE")
	}
}

func rejectReplicatedUniqueIndex(text string, statement *sqlast.Statement) error {
	if statement == nil || statement.CreateIndex == nil ||
		!statement.CreateIndex.Unique && !sqldriver.ClusterCoveringIndex(statement.CreateIndex) {
		return nil
	}
	return sqldriver.ValidateClusterSchemaStatement(text, statement, sqldriver.ClusterSchemaOnline)
}

// ValidateReplicatedSchemaDDL validates one online DDL statement against the
// current catalog snapshot before starting any shard shadow build, returning
// exact PostgreSQL SQLSTATE errors (42701, 42703, 42704, 42710, 2BP01, 42P07,
// 0A000) and reporting whether the statement is an IF [NOT] EXISTS no-op.
func ValidateReplicatedSchemaDDL(current *Snapshot, table, sql string) (bool, error) {
	if current == nil || len(sql) == 0 || len(sql) > clusterdriver.ReplicatedChildSchemaMaxBytes {
		return false, ErrSchemaRollout
	}
	statement, err := query.PrepareDML(sql)
	if err != nil {
		return false, err
	}
	defer statement.Release()
	tree := statement.Tree()
	if err := rejectReplicatedUniqueIndex(sql, tree); err != nil {
		return false, err
	}
	state, err := current.initialCatalogState()
	if err != nil {
		return false, err
	}
	if _, found := state.Placement(table); !found {
		return false, sqldriver.ErrTableNotFound
	}
	_, indexNoOp, err := state.schemaDDLPlanIndexesParsed(table, sql, statement)
	if err != nil {
		return false, err
	}
	_, declarationNoOp, err := state.schemaDDLPlanDeclarationsParsed(table, sql, tree)
	if err != nil {
		return false, err
	}
	return indexNoOp || declarationNoOp, nil
}

// FormatReplicatedSchemaDDLSQL stamps coordinator-allocated global-index
// identity into CREATE UNIQUE INDEX and global DROP INDEX statements so shard
// builds materialize the exact relation name, IndexID, and BucketBits without
// wire-protocol changes. When the statement is an online CREATE UNIQUE INDEX
// that requires backfill (i.e. not an IF NOT EXISTS no-op), uniqueIndexName is
// returned non-empty.
func FormatReplicatedSchemaDDLSQL(current *Snapshot, table, sql string) (formatted string, uniqueIndexName string, err error) {
	if current == nil || table == "" || sql == "" {
		return "", "", ErrSchemaRollout
	}
	statement, err := query.PrepareDML(sql)
	if err != nil {
		return "", "", err
	}
	defer statement.Release()
	tree := statement.Tree()
	if err := rejectReplicatedUniqueIndex(sql, tree); err != nil {
		return "", "", err
	}
	_, spec, _, ok := current.plannerTableFor(table)
	if !ok {
		return "", "", sqldriver.ErrTableNotFound
	}
	bucketBits := spec.EffectiveBucketBits()
	switch tree.Kind {
	case sqlast.KindCreateIndex:
		if tree.CreateIndex == nil || !tree.CreateIndex.Unique && !sqldriver.ClusterCoveringIndex(tree.CreateIndex) {
			return sql, "", nil
		}
		if _, hasDir, dirErr := clusterdriver.ParseReplicatedGlobalIndexDDLDirective(sql); dirErr != nil {
			return "", "", dirErr
		} else if hasDir {
			return sql, tree.CreateIndex.Name, nil
		}
		if len(sql) > clusterdriver.ReplicatedChildSchemaMaxBytes {
			return "", "", ErrSchemaRollout
		}
		state, stateErr := current.initialCatalogState()
		if stateErr != nil {
			return "", "", stateErr
		}
		_, indexNoOp, err := state.schemaDDLPlanIndexesParsed(table, sql, statement)
		if err != nil {
			return "", "", err
		}
		_, declarationNoOp, err := state.schemaDDLPlanDeclarationsParsed(table, sql, tree)
		if err != nil {
			return "", "", err
		}
		if indexNoOp || declarationNoOp {
			return sql, "", nil
		}
		id, ok := current.NextIndexID()
		if !ok {
			return "", "", ErrSchemaRollout
		}
		relName, err := current.allocateUniqueGlobalIndexRelationName(table, tree.CreateIndex.Name)
		if err != nil {
			return "", "", err
		}
		formatted = clusterdriver.FormatReplicatedGlobalIndexDDLSQL(sql, clusterdriver.ReplicatedGlobalIndexDDLDirective{
			IndexID:    id,
			Relation:   relName,
			BucketBits: bucketBits,
		})
		return formatted, tree.CreateIndex.Name, nil
	case sqlast.KindDropIndex:
		if tree.DropIndex == nil {
			return sql, "", nil
		}
		if _, hasDir, dirErr := clusterdriver.ParseReplicatedGlobalIndexDDLDirective(sql); dirErr != nil {
			return "", "", dirErr
		} else if hasDir {
			return sql, "", nil
		}
		for _, idx := range current.indexDescriptors() {
			if idx.Table == table && idx.Name == tree.DropIndex.Name && idx.Flags&IndexGlobal != 0 {
				formatted = clusterdriver.FormatReplicatedGlobalIndexDDLSQL(sql, clusterdriver.ReplicatedGlobalIndexDDLDirective{
					IndexID:    idx.IndexID,
					Relation:   idx.Relation,
					BucketBits: bucketBits,
				})
				return formatted, "", nil
			}
		}
		return sql, "", nil
	default:
		return sql, "", nil
	}
}

func sameSchemaDDLRelationTopology(a, b []clusterdriver.ReplicatedShardRelationIdentity) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Relation != b[i].Relation || a[i].Kind != b[i].Kind ||
			a[i].Table != b[i].Table || a[i].Limits != b[i].Limits ||
			a[i].IndexID != b[i].IndexID || a[i].Incarnation != b[i].Incarnation ||
			a[i].LocatorCount != b[i].LocatorCount || a[i].Unique != b[i].Unique ||
			a[i].KeyEncoding != b[i].KeyEncoding || a[i].KeyArity != b[i].KeyArity ||
			a[i].TupleVersion != b[i].TupleVersion || a[i].MapperVersion != b[i].MapperVersion ||
			a[i].BucketBits != b[i].BucketBits {
			return false
		}
	}
	return true
}

func schemaDDLTargetTableFromStmt(table string, statement *sqlast.Statement) string {
	if statement == nil || statement.Kind != sqlast.KindAlterTable ||
		statement.AlterTable == nil || statement.AlterTable.Action != sqlast.AlterRenameTable ||
		statement.AlterTable.NewName == "" {
		return table
	}
	return statement.AlterTable.NewName
}

func renameSchemaDDLStatistics(stats []TableStatistics, oldTable, newTable string) []TableStatistics {
	if oldTable == newTable || len(stats) == 0 {
		return stats
	}
	out := slices.Clone(stats)
	for i := range out {
		if out[i].Table == oldTable {
			out[i].Table = newTable
		}
	}
	return out
}

func (current *Snapshot) validateSchemaDDLDescription(descriptor ReplicatedShardDescriptor, profile ReplicatedTableProfile, member uint64, d clusterdriver.ReplicatedSchemaCatalogDescription, indexes []IndexDescriptor, declared sqldriver.TableInfo) error {
	b := d.Store.Binding
	want := descriptor.Command
	if b.ClusterID != descriptor.Group.ClusterID || b.ClusterIncarnation != descriptor.Group.ClusterIncarnation ||
		b.TopologyRecoveryEpoch != descriptor.Group.TopologyRecoveryEpoch || b.ShardIncarnation != descriptor.Group.ShardIncarnation || b.GroupID != descriptor.Group.GroupID ||
		b.Distribution != string(descriptor.Distribution) || b.Shard != string(descriptor.Shard) || b.MemberID != member || b.AllocationGeneration != uint64(descriptor.AllocationGeneration) ||
		b.Authority.SchemaGeneration != want.SchemaGeneration+1 || b.Authority.ActivePolicyGeneration != want.ActivePolicyGeneration ||
		b.Authority.ProtectionEpoch != want.ProtectionEpoch || b.Authority.OwnershipEpoch != want.OwnershipEpoch || b.Authority.RoutingVersion != want.RoutingVersion || b.Authority.RouteGeneration != want.RouteGeneration ||
		d.Store.UserTable != profile.Table || !slices.Equal(d.Store.UserPrimaryKeys, profile.PrimaryKeys) || d.Store.UserLimits.MaxKeyBytes != int(profile.MaxKeyBytes) || d.Store.UserLimits.MaxDocumentBytes != int(profile.MaxDocumentBytes) {
		return ErrSchemaRollout
	}
	for _, replica := range descriptor.Replicas {
		if replica.Member == member && replica.StoreID != b.StoreID {
			return ErrSchemaRollout
		}
	}
	manifest, found := current.Manifest(descriptor.Distribution)
	if !found {
		return ErrSchemaRollout
	}
	_, shard := manifestShardOrdinal(manifest, descriptor.Shard)
	if d.Placement.Range != shard.Range || !slices.Equal(d.Placement.ShardKeys, profile.PrimaryKeys) {
		return ErrSchemaRollout
	}
	if !replicatedSchemaColumnsMatch(declared.Columns, d.Table.Columns) {
		return ErrSchemaRollout
	}
	if !slices.Equal(d.Table.Triggers, declared.Triggers) || !replicatedSchemaChecksMatch(declared.Checks, d.Table.Checks) {
		return ErrSchemaRollout
	}
	count := 0
	for _, index := range indexes {
		if index.Table != profile.Table || index.Flags&IndexLocal == 0 {
			continue
		}
		count++
		found := false
		for _, actual := range d.Table.Indexes {
			if actual.Name == index.Name && actual.Unique == (index.Flags&IndexUnique != 0) &&
				slices.Equal(actual.Paths, index.Paths) {
				found = true
				break
			}
		}
		if !found {
			return ErrSchemaRollout
		}
	}
	if count != len(d.Table.Indexes) {
		return ErrSchemaRollout
	}
	globalCount := 0
	for _, index := range indexes {
		if index.Table != profile.Table || index.Flags&IndexGlobal == 0 {
			continue
		}
		globalCount++
		found := false
		for _, actual := range d.Store.Relations[1:] {
			if actual.Kind == clusterdriver.ReplicatedShardRelationGlobalIndex &&
				actual.Table == index.Relation &&
				actual.IndexID == index.IndexID &&
				actual.Incarnation == index.Incarnation &&
				actual.Unique == (index.Flags&IndexUnique != 0) &&
				int(actual.KeyArity) == len(index.Paths) &&
				(actual.Unique || int(actual.LocatorCount) == len(index.LocatorPaths)) {
				found = true
				break
			}
		}
		if !found {
			return ErrSchemaRollout
		}
	}
	if globalCount != len(d.Store.Relations)-1 {
		return ErrSchemaRollout
	}
	return nil
}

func replicatedSchemaColumnsMatch(declared, actual []sqldriver.ColumnInfo) bool {
	if len(declared) != len(actual) {
		return false
	}
	left := slices.Clone(declared)
	right := slices.Clone(actual)
	slices.SortFunc(left, func(a, b sqldriver.ColumnInfo) int { return strings.Compare(a.Path, b.Path) })
	slices.SortFunc(right, func(a, b sqldriver.ColumnInfo) int { return strings.Compare(a.Path, b.Path) })
	for i := range left {
		a, b := left[i], right[i]
		if a.Path != b.Path || a.Types != b.Types || a.Required != b.Required ||
			strings.TrimSpace(a.GeneratedExpr) != strings.TrimSpace(b.GeneratedExpr) {
			return false
		}
		if a.SQLType != "" && b.SQLType != "" && !strings.EqualFold(a.SQLType, b.SQLType) &&
			!((a.Serial || a.Identity != "") && integerSQLType(a.SQLType) && integerSQLType(b.SQLType)) {
			// An auto-valued integer is BIGINT in the catalog whatever width
			// it names, while a shard keeps the width of its CREATE TABLE.
			return false
		}
		da, db := strings.TrimSpace(a.DefaultSQL), strings.TrimSpace(b.DefaultSQL)
		if da != db {
			// SERIAL columns carry a shard-local nextval(...) default in tableMeta
			// while the portable declaration renders SERIAL without explicit DEFAULT.
			if !(da == "" && len(db) >= len("nextval(") && eqFoldASCII(db[:len("nextval(")], "nextval(")) {
				return false
			}
		}
	}
	return true
}

func integerSQLType(name string) bool {
	return eqFoldASCII(name, "SMALLINT") || eqFoldASCII(name, "INTEGER") || eqFoldASCII(name, "BIGINT")
}

func replicatedSchemaChecksMatch(declared, actual []string) bool {
	if len(declared) != len(actual) {
		return false
	}
	if len(declared) == 0 {
		return true
	}
	left := make([]string, len(declared))
	right := make([]string, len(actual))
	for i := range declared {
		left[i] = strings.TrimSpace(declared[i])
		right[i] = strings.TrimSpace(actual[i])
	}
	slices.Sort(left)
	slices.Sort(right)
	return slices.Equal(left, right)
}
