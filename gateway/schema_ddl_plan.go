package gateway

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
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
	Target  sqldriver.ReplicatedSchemaDDLTarget
}

// BuildReplicatedSchemaDDLPlan derives one complete distribution schema cut
// from all three receipts for every affected shard. It updates portable table
// schema, shard-specific command manifests, and exact index metadata together,
// preserving table placement, replica rosters, durable range/request identities,
// declarations and lifetime index-ID high-waters. No catalog is published here.
func BuildReplicatedSchemaDDLPlan(current *Snapshot, operation [32]byte, table, sql string, builds []SchemaDDLReplicaBuild) (*Snapshot, []SchemaRolloutReplicaPlan, error) {
	if current == nil || current.Generation() == math.MaxUint64 || operation == ([32]byte{}) || len(sql) == 0 || len(sql) > sqldriver.ReplicatedChildSchemaMaxBytes {
		return nil, nil, ErrSchemaRollout
	}
	if err := rejectReplicatedUniqueIndexSQL(sql); err != nil {
		return nil, nil, err
	}
	state, err := initialCatalogState(current)
	if err != nil {
		return nil, nil, err
	}
	placement, found := state.Placement(table)
	if !found {
		return nil, nil, sqldriver.ErrTableNotFound
	}
	indexes, indexNoOp, err := schemaDDLPlanIndexes(state, table, sql)
	if err != nil {
		return nil, nil, err
	}
	declarations, declarationNoOp, err := schemaDDLPlanDeclarations(state, table, sql)
	if err != nil {
		return nil, nil, err
	}
	noOp := indexNoOp || declarationNoOp
	targetTable := schemaDDLTargetTable(table, sql)
	descriptors, profiles := state.replicatedDescriptors(), state.replicatedTableProfiles()
	sourceDescriptors := state.replicatedDescriptors()
	var sourceProfile ReplicatedTableProfile
	for _, profile := range profiles {
		if profile.Table == table {
			sourceProfile = profile
			break
		}
	}
	if sourceProfile.Table == "" {
		return nil, nil, ErrSchemaRollout
	}
	expectedProfile := sourceProfile
	expectedProfile.Table = targetTable
	type replicaKey struct {
		group  raftmember.GroupKey
		node   rafttransport.NodeID
		member uint64
	}
	want := make(map[replicaKey]int)
	for i, d := range descriptors {
		if d.Distribution == placement.Distribution {
			for _, replica := range d.Replicas {
				want[replicaKey{d.Group, replica.Node, replica.Member}] = i
			}
		}
	}
	if len(want) == 0 || len(builds) != len(want) {
		return nil, nil, ErrSchemaRollout
	}
	// All replica descriptions are compared against the same immutable
	// table declaration. Decode its predicates only once per rollout.
	var expected sqldriver.TableInfo
	if !noOp {
		var ok bool
		expected, ok = declaredTableInfoFromDeclarations(declarations, targetTable, sourceProfile.PrimaryKeys)
		if !ok {
			return nil, nil, ErrSchemaRollout
		}
	}
	seen := make(map[replicaKey]bool, len(builds))
	groupCuts := make(map[raftmember.GroupKey]sqldriver.ReplicatedSchemaTargetProof)
	var logical replication.Digest
	var finalRelations []sqldriver.ReplicatedShardRelationIdentity
	sqlDigest := sha256.Sum256([]byte(sql))
	for _, build := range builds {
		r := build.Request
		key := replicaKey{r.Group, build.Node, build.Member}
		i, found := want[key]
		if !found || seen[key] {
			return nil, nil, ErrSchemaRollout
		}
		seen[key] = true
		before := sourceDescriptors[i]
		if _, err := schemainstall.BuildRequestDigest(r); err != nil || r.Operation != operation || r.SQLBytes != uint64(len(sql)) || r.SQLDigest != sqlDigest ||
			r.AllocationGeneration != before.AllocationGeneration || r.FromSchemaGeneration != before.Command.SchemaGeneration || r.FromRelationManifestDigest != replication.Digest(before.Command.RelationManifestDigest) ||
			build.Target.NoOp != noOp {
			return nil, nil, errors.Join(err, ErrSchemaRollout)
		}
		if err := sqldriver.ValidateReplicatedSchemaDDLTarget(build.Target, r.SourceApplied, r.FromSchemaGeneration); err != nil {
			return nil, nil, err
		}
		if noOp {
			continue
		}
		proof := build.Target.Proof
		if prior, exists := groupCuts[r.Group]; exists && (prior.SourceApplied != proof.SourceApplied || prior.ApplyContract != proof.ApplyContract ||
			prior.Catalog.RelationManifestDigest != proof.Catalog.RelationManifestDigest || prior.Relations.TotalRows != proof.Relations.TotalRows) {
			return nil, nil, ErrSchemaRollout
		}
		groupCuts[r.Group] = proof
		description, err := sqldriver.DescribeReplicatedSchemaCatalogImage(build.Target.Catalog)
		if err != nil {
			return nil, nil, err
		}
		if logical != (replication.Digest{}) && logical != replication.Digest(description.LogicalSchemaDigest) {
			return nil, nil, ErrSchemaRollout
		}
		logical = replication.Digest(description.LogicalSchemaDigest)
		if finalRelations == nil {
			finalRelations = slices.Clone(description.Store.Relations)
		} else if !sameSchemaDDLRelationTopology(finalRelations, description.Store.Relations) {
			return nil, nil, ErrSchemaRollout
		}
		if err := validateSchemaDDLDescription(state, before, expectedProfile, build.Member, description, indexes, expected); err != nil {
			return nil, nil, err
		}
		descriptors[i].Command.SchemaGeneration = proof.Catalog.SchemaGeneration
		descriptors[i].Command.RelationManifestDigest = proof.Catalog.RelationManifestDigest
		descriptors[i].LogicalSchemaDigest = logical
	}
	if noOp {
		return current, nil, nil
	}
	config, profiles, err := applySchemaDDLGlobalIndexTopology(
		state, placement, sourceProfile, targetTable, indexes, finalRelations, logical, profiles,
	)
	if err != nil {
		return nil, nil, err
	}
	stats := renameSchemaDDLStatistics(state.statistics.Descriptors(), table, targetTable)
	target, err := NewSnapshotWithReplicatedTableMetadata(config, state.endpoints, state.Generation()+1, indexes,
		stats, descriptors, profiles, declarations)
	if err != nil {
		return nil, nil, err
	}
	target, err = advanceCatalogState(state, target)
	if err != nil {
		return nil, nil, err
	}
	if _, err := schemaRolloutChanges(state, target); err != nil {
		return nil, nil, err
	}
	plans := make([]SchemaRolloutReplicaPlan, 0, len(builds))
	for _, build := range builds {
		// Derive against the specific group. A node/member pair can occur in
		// several groups on one multigroup node and is not globally unique.
		before := sourceDescriptors[want[replicaKey{build.Request.Group, build.Node, build.Member}]]
		proof := build.Target.Proof
		plans = append(plans, SchemaRolloutReplicaPlan{Node: build.Node, Member: build.Member, Bundle: slices.Clone(build.Target.Catalog),
			Request: schemainstall.Request{Operation: operation, Group: before.Group, AllocationGeneration: before.AllocationGeneration,
				FromSchemaGeneration: before.Command.SchemaGeneration, FromRelationManifestDigest: replication.Digest(before.Command.RelationManifestDigest),
				ToSchemaGeneration: proof.Catalog.SchemaGeneration, ToRelationManifestDigest: proof.Catalog.RelationManifestDigest,
				ApplyContractDigest: proof.ApplyContract, BundleDigest: proof.Catalog.Digest, BundleBytes: proof.Catalog.Bytes}})
	}
	changes, _ := schemaRolloutChanges(state, target)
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
		len(sql) == 0 || len(sql) > sqldriver.ReplicatedChildSchemaMaxBytes {
		return nil, false, ErrSchemaRollout
	}
	if err := rejectReplicatedUniqueIndexSQL(sql); err != nil {
		return nil, false, err
	}
	state, err := initialCatalogState(current)
	if err != nil {
		return nil, false, err
	}
	placement, found := state.Placement(table)
	if !found {
		return nil, false, sqldriver.ErrTableNotFound
	}
	descriptors, profiles := state.replicatedDescriptors(), state.replicatedTableProfiles()
	type replicaKey struct {
		group  raftmember.GroupKey
		node   rafttransport.NodeID
		member uint64
	}
	want := make(map[replicaKey]int)
	for i, descriptor := range descriptors {
		if descriptor.Distribution == placement.Distribution {
			for _, replica := range descriptor.Replicas {
				want[replicaKey{descriptor.Group, replica.Node, replica.Member}] = i
			}
		}
	}
	if len(want) == 0 || len(builds) != len(want) {
		return nil, false, ErrSchemaRollout
	}
	// A single ordinary source descriptor means this is not the repair cut.
	for _, build := range builds {
		i, ok := want[replicaKey{build.Request.Group, build.Node, build.Member}]
		if !ok {
			return nil, false, ErrSchemaRollout
		}
		if build.Request.FromSchemaGeneration == descriptors[i].Command.SchemaGeneration {
			return nil, false, nil
		}
	}
	indexes, indexNoOp, err := schemaDDLPlanIndexes(state, table, sql)
	alreadyCataloged := errors.Is(err, sqldriver.ErrIndexExists)
	if alreadyCataloged {
		indexes = state.indexDescriptors()
		err = nil
	}
	if err != nil {
		return nil, true, err
	}
	declarations, declarationNoOp, err := schemaDDLPlanDeclarations(state, table, sql)
	if err != nil || indexNoOp || declarationNoOp {
		return nil, true, errors.Join(err, ErrSchemaRolloutConflict)
	}
	var sourceProfile ReplicatedTableProfile
	for _, profile := range profiles {
		if profile.Table == table {
			sourceProfile = profile
			break
		}
	}
	if sourceProfile.Table == "" {
		return nil, true, ErrSchemaRollout
	}
	targetTable := schemaDDLTargetTable(table, sql)
	expectedProfile := sourceProfile
	expectedProfile.Table = targetTable
	expected, ok := declaredTableInfoFromDeclarations(declarations, targetTable, sourceProfile.PrimaryKeys)
	if !ok {
		return nil, true, ErrSchemaRollout
	}
	seen := make(map[replicaKey]bool, len(builds))
	sqlDigest := sha256.Sum256([]byte(sql))
	var logical replication.Digest
	var finalRelations []sqldriver.ReplicatedShardRelationIdentity
	for _, build := range builds {
		r := build.Request
		key := replicaKey{r.Group, build.Node, build.Member}
		i, ok := want[key]
		if !ok || seen[key] {
			return nil, true, ErrSchemaRollout
		}
		seen[key] = true
		currentDescriptor := descriptors[i]
		proof := build.Target.Proof
		if _, err := schemainstall.BuildRequestDigest(r); err != nil || r.Operation != operation ||
			r.SQLBytes != uint64(len(sql)) || r.SQLDigest != sqlDigest ||
			r.AllocationGeneration != currentDescriptor.AllocationGeneration ||
			r.FromSchemaGeneration+1 != currentDescriptor.Command.SchemaGeneration ||
			proof.Catalog.SchemaGeneration != currentDescriptor.Command.SchemaGeneration ||
			proof.Catalog.RelationManifestDigest != currentDescriptor.Command.RelationManifestDigest ||
			build.Target.NoOp {
			return nil, true, errors.Join(err, ErrSchemaRolloutConflict)
		}
		if err := sqldriver.ValidateReplicatedSchemaDDLTarget(build.Target, r.SourceApplied, r.FromSchemaGeneration); err != nil {
			return nil, true, err
		}
		description, err := sqldriver.DescribeReplicatedSchemaCatalogImage(build.Target.Catalog)
		if err != nil {
			return nil, true, err
		}
		if logical != (replication.Digest{}) && logical != replication.Digest(description.LogicalSchemaDigest) {
			return nil, true, ErrSchemaRolloutConflict
		}
		logical = replication.Digest(description.LogicalSchemaDigest)
		if finalRelations == nil {
			finalRelations = slices.Clone(description.Store.Relations)
		} else if !sameSchemaDDLRelationTopology(finalRelations, description.Store.Relations) {
			return nil, true, ErrSchemaRolloutConflict
		}
		sourceDescriptor := currentDescriptor
		sourceDescriptor.Command.SchemaGeneration = r.FromSchemaGeneration
		sourceDescriptor.Command.RelationManifestDigest = r.FromRelationManifestDigest
		if err := validateSchemaDDLDescription(state, sourceDescriptor, expectedProfile, build.Member, description, indexes, expected); err != nil {
			return nil, true, err
		}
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
	config, nextProfiles, err := reconcileSchemaDDLGlobalIndexTopology(
		state, placement, sourceProfile, targetTable, indexes, finalRelations, logical, profiles,
	)
	if err != nil {
		return nil, true, err
	}
	stats := renameSchemaDDLStatistics(state.statistics.Descriptors(), table, targetTable)
	target, err := NewSnapshotWithReplicatedTableMetadata(config, state.endpoints,
		state.Generation()+1, indexes, stats, descriptors, nextProfiles, declarations)
	if err != nil {
		return nil, true, err
	}
	target, err = advanceCatalogState(state, target)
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

func rejectReplicatedUniqueIndexSQL(text string) error {
	statement, err := sqlast.ParseStatement(text)
	if err != nil {
		return err
	}
	return rejectReplicatedUniqueIndex(text, statement)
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
	if current == nil || len(sql) == 0 || len(sql) > sqldriver.ReplicatedChildSchemaMaxBytes {
		return false, ErrSchemaRollout
	}
	if err := rejectReplicatedUniqueIndexSQL(sql); err != nil {
		return false, err
	}
	state, err := initialCatalogState(current)
	if err != nil {
		return false, err
	}
	if _, found := state.Placement(table); !found {
		return false, sqldriver.ErrTableNotFound
	}
	_, indexNoOp, err := schemaDDLPlanIndexes(state, table, sql)
	if err != nil {
		return false, err
	}
	_, declarationNoOp, err := schemaDDLPlanDeclarations(state, table, sql)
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
		if _, hasDir, dirErr := sqldriver.ParseReplicatedGlobalIndexDDLDirective(sql); dirErr != nil {
			return "", "", dirErr
		} else if hasDir {
			return sql, tree.CreateIndex.Name, nil
		}
		noOp, err := ValidateReplicatedSchemaDDL(current, table, sql)
		if err != nil {
			return "", "", err
		}
		if noOp {
			return sql, "", nil
		}
		id, ok := current.NextIndexID()
		if !ok {
			return "", "", ErrSchemaRollout
		}
		relName, err := allocateUniqueGlobalIndexRelationName(current, table, tree.CreateIndex.Name)
		if err != nil {
			return "", "", err
		}
		formatted = sqldriver.FormatReplicatedGlobalIndexDDLSQL(sql, sqldriver.ReplicatedGlobalIndexDDLDirective{
			IndexID:    id,
			Relation:   relName,
			BucketBits: bucketBits,
		})
		return formatted, tree.CreateIndex.Name, nil
	case sqlast.KindDropIndex:
		if tree.DropIndex == nil {
			return sql, "", nil
		}
		if _, hasDir, dirErr := sqldriver.ParseReplicatedGlobalIndexDDLDirective(sql); dirErr != nil {
			return "", "", dirErr
		} else if hasDir {
			return sql, "", nil
		}
		for _, idx := range current.indexDescriptors() {
			if idx.Table == table && idx.Name == tree.DropIndex.Name && idx.Flags&IndexGlobal != 0 {
				formatted = sqldriver.FormatReplicatedGlobalIndexDDLSQL(sql, sqldriver.ReplicatedGlobalIndexDDLDirective{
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

func allocateUniqueGlobalIndexRelationName(current *Snapshot, table, indexName string) (string, error) {
	base := sqldriver.UniqueGlobalIndexRelationName(table, indexName)
	if _, exists := current.Placement(base); !exists {
		return base, nil
	}
	for suffix := 1; suffix < 1000; suffix++ {
		candidate := sqldriver.UniqueGlobalIndexRelationName(table, fmt.Sprintf("%s_%d", indexName, suffix))
		if _, exists := current.Placement(candidate); !exists {
			return candidate, nil
		}
	}
	return "", ErrSchemaRollout
}

func sameSchemaDDLRelationTopology(a, b []sqldriver.ReplicatedShardRelationIdentity) bool {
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

func schemaDDLTargetTable(table, sql string) string {
	statement, err := sqlast.ParseStatement(sql)
	if err != nil || statement == nil || statement.Kind != sqlast.KindAlterTable ||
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

func rewriteCreateTableForeignKeyRefTable(ct *sqlast.CreateTableStmt, oldTable, newTable string) bool {
	if ct == nil || oldTable == "" || newTable == "" || oldTable == newTable {
		return false
	}
	changed := false
	for i := range ct.ForeignKeys {
		if ct.ForeignKeys[i].RefTable == oldTable {
			ct.ForeignKeys[i].RefTable = newTable
			changed = true
		}
	}
	for i := range ct.Columns {
		if ct.Columns[i].References == oldTable {
			ct.Columns[i].References = newTable
			changed = true
		}
		if ct.Columns[i].ForeignKey != nil && ct.Columns[i].ForeignKey.RefTable == oldTable {
			ct.Columns[i].ForeignKey.RefTable = newTable
			changed = true
		}
	}
	return changed
}

func replicatedDeclarationChangedOnlyByTableRename(oldDDL, newDDL, renameOld, renameNew string) bool {
	if oldDDL == "" || newDDL == "" || renameOld == "" || renameNew == "" || renameOld == renameNew {
		return false
	}
	oldStmt, err := sqlast.ParseStatement(oldDDL)
	if err != nil || oldStmt == nil || oldStmt.CreateTable == nil {
		return false
	}
	newStmt, err := sqlast.ParseStatement(newDDL)
	if err != nil || newStmt == nil || newStmt.CreateTable == nil {
		return false
	}
	if oldStmt.CreateTable.Table != newStmt.CreateTable.Table {
		return false
	}
	if !rewriteCreateTableForeignKeyRefTable(oldStmt.CreateTable, renameOld, renameNew) {
		return false
	}
	return renderReplicatedCreateTable(oldStmt.CreateTable) == renderReplicatedCreateTable(newStmt.CreateTable)
}

func indexSchemaDDLGlobalTopology(
	oldDescriptors []IndexDescriptor,
	oldTable string,
	newDescriptors []IndexDescriptor,
	newTable string,
	finalRelations []sqldriver.ReplicatedShardRelationIdentity,
) (oldIdx bytemap.Table[uint32], newIdx bytemap.Table[uint32], relIdx bytemap.Table[uint32]) {
	for i := range oldDescriptors {
		if oldDescriptors[i].Table == oldTable && oldDescriptors[i].Flags&IndexGlobal != 0 {
			oldIdx.PutString(oldDescriptors[i].Relation, uint32(i))
		}
	}
	for i := range newDescriptors {
		if newDescriptors[i].Table == newTable && newDescriptors[i].Flags&IndexGlobal != 0 {
			newIdx.PutString(newDescriptors[i].Relation, uint32(i))
		}
	}
	if len(finalRelations) > 0 {
		relIdx.Reserve(len(finalRelations))
		for i := range finalRelations {
			relIdx.PutString(finalRelations[i].Table, uint32(i))
		}
	}
	return oldIdx, newIdx, relIdx
}

func applySchemaDDLGlobalIndexTopology(
	state *Snapshot,
	placement distribution.TablePlacement,
	sourceProfile ReplicatedTableProfile,
	targetTable string,
	indexes []IndexDescriptor,
	finalRelations []sqldriver.ReplicatedShardRelationIdentity,
	logical replication.Digest,
	profiles []ReplicatedTableProfile,
) (distribution.ClusterConfig, []ReplicatedTableProfile, error) {
	config := cloneConfig(state.config)
	oldDescriptors := state.indexDescriptors()
	oldGlobals, newGlobals, relByTable := indexSchemaDDLGlobalTopology(
		oldDescriptors, sourceProfile.Table, indexes, targetTable, finalRelations,
	)
	// Remove placements and profiles for any dropped global index relations.
	oldGlobals.Iterate(func(oldRel []byte, _ uint32) bool {
		if newGlobals.Has(oldRel) {
			return true
		}
		relName := string(oldRel)
		config.Placements = slices.DeleteFunc(config.Placements, func(p distribution.TablePlacement) bool {
			return p.Table == relName
		})
		profiles = slices.DeleteFunc(profiles, func(p ReplicatedTableProfile) bool {
			return p.Table == relName
		})
		return true
	})
	// Rename base table placement when ALTER TABLE ... RENAME TO changes the table name.
	if targetTable != sourceProfile.Table {
		for i := range config.Placements {
			if config.Placements[i].Table == sourceProfile.Table {
				config.Placements[i].Table = targetTable
			}
		}
	}
	// Update all surviving profiles in this distribution.
	for i := range profiles {
		p, found := state.Placement(profiles[i].Table)
		if !found {
			return distribution.ClusterConfig{}, nil, ErrSchemaRollout
		}
		if p.Distribution == placement.Distribution {
			if targetTable != sourceProfile.Table && profiles[i].Table == sourceProfile.Table {
				profiles[i].Table = targetTable
			}
			profiles[i].SchemaGeneration++
			profiles[i].LogicalSchemaDigest = logical
			if relIdx, ok := relByTable.GetString(profiles[i].Table); ok {
				profiles[i].Relation = replication.RelationID(finalRelations[relIdx].Relation)
			}
		}
	}
	// Add placement and profile for any newly introduced global index relation.
	for i := range indexes {
		idx := indexes[i]
		if idx.Table != targetTable || idx.Flags&IndexGlobal == 0 {
			continue
		}
		relName := idx.Relation
		if oldGlobals.HasString(relName) {
			continue
		}
		relIdx, ok := relByTable.GetString(relName)
		if !ok {
			return distribution.ClusterConfig{}, nil, ErrSchemaRollout
		}
		rel := finalRelations[relIdx]
		if rel.Kind != sqldriver.ReplicatedShardRelationGlobalIndex ||
			len(idx.Paths) < 1 || len(idx.Paths) > 4 || int(rel.KeyArity) != len(idx.Paths) {
			return distribution.ClusterConfig{}, nil, ErrSchemaRollout
		}
		config.Placements = append(config.Placements, distribution.TablePlacement{
			Table:        relName,
			Distribution: placement.Distribution,
			Columns:      slices.Clone(idx.Paths),
			Colocated:    true,
		})
		profiles = append(profiles, ReplicatedTableProfile{
			Table:               relName,
			Relation:            replication.RelationID(rel.Relation),
			PrimaryKeys:         slices.Clone(idx.Paths),
			SchemaGeneration:    sourceProfile.SchemaGeneration + 1,
			LogicalSchemaDigest: logical,
			MaxKeyBytes:         uint16(rel.Limits.MaxKeyBytes),
			MaxDocumentBytes:    uint32(rel.Limits.MaxDocumentBytes),
		})
	}
	return config, profiles, nil
}

func reconcileSchemaDDLGlobalIndexTopology(
	state *Snapshot,
	placement distribution.TablePlacement,
	sourceProfile ReplicatedTableProfile,
	targetTable string,
	indexes []IndexDescriptor,
	finalRelations []sqldriver.ReplicatedShardRelationIdentity,
	logical replication.Digest,
	profiles []ReplicatedTableProfile,
) (distribution.ClusterConfig, []ReplicatedTableProfile, error) {
	config := cloneConfig(state.config)
	oldDescriptors := state.indexDescriptors()
	oldGlobals, newGlobals, relByTable := indexSchemaDDLGlobalTopology(
		oldDescriptors, sourceProfile.Table, indexes, targetTable, finalRelations,
	)
	oldGlobals.Iterate(func(oldRel []byte, _ uint32) bool {
		if newGlobals.Has(oldRel) {
			return true
		}
		relName := string(oldRel)
		config.Placements = slices.DeleteFunc(config.Placements, func(p distribution.TablePlacement) bool {
			return p.Table == relName
		})
		profiles = slices.DeleteFunc(profiles, func(p ReplicatedTableProfile) bool {
			return p.Table == relName
		})
		return true
	})
	if targetTable != sourceProfile.Table {
		for i := range config.Placements {
			if config.Placements[i].Table == sourceProfile.Table {
				config.Placements[i].Table = targetTable
			}
		}
		for i := range profiles {
			if profiles[i].Table == sourceProfile.Table {
				profiles[i].Table = targetTable
			}
		}
	}
	for i := range indexes {
		idx := indexes[i]
		if idx.Table != targetTable || idx.Flags&IndexGlobal == 0 {
			continue
		}
		relName := idx.Relation
		if oldGlobals.HasString(relName) {
			continue
		}
		relIdx, ok := relByTable.GetString(relName)
		if !ok {
			return distribution.ClusterConfig{}, nil, ErrSchemaRollout
		}
		rel := finalRelations[relIdx]
		if rel.Kind != sqldriver.ReplicatedShardRelationGlobalIndex ||
			len(idx.Paths) < 1 || len(idx.Paths) > 4 || int(rel.KeyArity) != len(idx.Paths) {
			return distribution.ClusterConfig{}, nil, ErrSchemaRollout
		}
		if _, placed := state.Placement(relName); !placed {
			config.Placements = append(config.Placements, distribution.TablePlacement{
				Table:        relName,
				Distribution: placement.Distribution,
				Columns:      slices.Clone(idx.Paths),
				Colocated:    true,
			})
		}
		hasProfile := false
		for _, p := range profiles {
			if p.Table == relName {
				hasProfile = true
				break
			}
		}
		if !hasProfile {
			profiles = append(profiles, ReplicatedTableProfile{
				Table:               relName,
				Relation:            replication.RelationID(rel.Relation),
				PrimaryKeys:         slices.Clone(idx.Paths),
				SchemaGeneration:    sourceProfile.SchemaGeneration,
				LogicalSchemaDigest: logical,
				MaxKeyBytes:         uint16(rel.Limits.MaxKeyBytes),
				MaxDocumentBytes:    uint32(rel.Limits.MaxDocumentBytes),
			})
		}
	}
	return config, profiles, nil
}

func validateSchemaDDLDescription(current *Snapshot, descriptor ReplicatedShardDescriptor, profile ReplicatedTableProfile, member uint64, d sqldriver.ReplicatedSchemaCatalogDescription, indexes []IndexDescriptor, declared sqldriver.TableInfo) error {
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
			if actual.Kind == sqldriver.ReplicatedShardRelationGlobalIndex &&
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
			if !(da == "" && strings.HasPrefix(strings.ToLower(db), "nextval(")) {
				return false
			}
		}
	}
	return true
}

func integerSQLType(name string) bool {
	switch strings.ToUpper(name) {
	case "SMALLINT", "INTEGER", "BIGINT":
		return true
	}
	return false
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

func declaredTableInfoFromDeclarations(declarations []ReplicatedTableDeclaration, table string, primaryKeys []string) (sqldriver.TableInfo, bool) {
	for _, declaration := range declarations {
		if declaration.Table != table {
			continue
		}
		tree, err := sqlast.ParseStatement(declaration.CreateTable)
		if err != nil || tree.CreateTable == nil {
			return sqldriver.TableInfo{}, false
		}
		pk := ""
		if len(primaryKeys) > 0 {
			pk = primaryKeys[0]
		}
		info := sqldriver.TableInfo{Name: table, PrimaryKey: pk, PrimaryKeys: slices.Clone(primaryKeys)}
		for _, column := range tree.CreateTable.Columns {
			identity := ""
			switch column.Identity {
			case sqlast.IdentityAlways:
				identity = "always"
			case sqlast.IdentityByDefault:
				identity = "by_default"
			}
			info.Columns = append(info.Columns, sqldriver.ColumnInfo{
				Serial:        column.Serial != sqlast.SerialNone,
				Identity:      identity,
				Path:          string(column.Path.AppendPointer(nil)),
				Types:         column.Type,
				Required:      column.Required,
				SQLType:       column.SQLType,
				DefaultSQL:    strings.TrimSpace(column.DefaultSQL),
				GeneratedExpr: strings.TrimSpace(column.GeneratedSQL),
			})
			if chk := strings.TrimSpace(column.CheckSQL); chk != "" {
				info.Checks = append(info.Checks, chk)
			}
		}
		if err := collectTableValidators(&info, tree.CreateTable, func(_, chk string) {
			if trimmed := strings.TrimSpace(chk); trimmed != "" {
				info.Checks = append(info.Checks, trimmed)
			}
		}); err != nil {
			return sqldriver.TableInfo{}, false
		}
		return info, true
	}
	return sqldriver.TableInfo{}, false
}

func schemaDDLPlanDeclarations(current *Snapshot, table, text string) ([]ReplicatedTableDeclaration, bool, error) {
	declarations := current.ReplicatedTableDeclarations()
	statement, err := sqlast.ParseStatement(text)
	if err != nil {
		return nil, false, err
	}
	if statement.Kind != sqlast.KindAlterTable {
		return declarations, false, nil
	}
	if err := ValidateClusterDDL(text, statement); err != nil {
		return nil, false, err
	}
	alt := statement.AlterTable
	if alt == nil {
		return nil, false, ErrSchemaRollout
	}
	for i := range declarations {
		if declarations[i].Table != table {
			continue
		}
		created, err := sqlast.ParseStatement(declarations[i].CreateTable)
		if err != nil || created.CreateTable == nil {
			return nil, false, errors.Join(err, ErrSchemaRollout)
		}
		ct := created.CreateTable
		if info, ok := current.lookupDeclaration(table); ok && len(info.Triggers) > 0 {
			if (alt.Action != sqlast.AlterAddConstraint && alt.Action != sqlast.AlterDropConstraint) ||
				!strings.HasPrefix(alt.NewName, sqldriver.ReplicatedTriggerPrefix) {
				return nil, false, errClusterTriggerDependency
			}
		}
		var pkPaths []string
		for _, p := range ct.PrimaryKey {
			if p != nil {
				pkPaths = append(pkPaths, string(p.AppendPointer(nil)))
			}
		}
		findCol := func(ptr string) int {
			for j := range ct.Columns {
				if ct.Columns[j].Path != nil && string(ct.Columns[j].Path.AppendPointer(nil)) == ptr {
					return j
				}
			}
			return -1
		}
		switch alt.Action {
		case sqlast.AlterAddColumn:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			if findCol(ptr) >= 0 {
				if alt.IfNotExists {
					return declarations, true, nil
				}
				return nil, false, fmt.Errorf("%w: %q", sqldriver.ErrColumnExists, ptr)
			}
			ct.Columns = append(ct.Columns, alt.Column)
		case sqlast.AlterRenameTable:
			newName := alt.NewName
			if table == ReplicatedCatalogTable {
				return nil, false, sqlast.NewFeatureNotSupportedError(text, alt.Pos,
					"ALTER TABLE RENAME TO cannot rename internal controlplane table")
			}
			if err := sqldriver.ValidateReplicatedUserTableName(newName); err != nil {
				return nil, false, err
			}
			if newName == table {
				return nil, false, fmt.Errorf("%w: %q", sqldriver.ErrTableExists, newName)
			}
			if _, exists := current.Placement(newName); exists {
				return nil, false, fmt.Errorf("%w: %q", sqldriver.ErrTableExists, newName)
			}
			if _, exists := current.PropertyGraph(newName); exists {
				return nil, false, fmt.Errorf("%w: relation %q is a property graph", sqldriver.ErrTableExists, newName)
			}
			if dep := current.DependentPropertyGraph(table); dep != "" {
				return nil, false, fmt.Errorf("%w: cannot rename table %q because property graph %q depends on it", sqldriver.ErrDependentObjects, table, dep)
			}
			for _, other := range declarations {
				if other.Table == newName {
					return nil, false, fmt.Errorf("%w: %q", sqldriver.ErrTableExists, newName)
				}
			}
			ct.Table = newName
			rewriteCreateTableForeignKeyRefTable(ct, table, newName)
			declarations[i].Table = newName
			declarations[i].CreateTable = renderReplicatedCreateTable(ct)
			for k := range declarations {
				if k == i {
					continue
				}
				otherParsed, pErr := sqlast.ParseStatement(declarations[k].CreateTable)
				if pErr != nil || otherParsed == nil || otherParsed.CreateTable == nil {
					continue
				}
				if rewriteCreateTableForeignKeyRefTable(otherParsed.CreateTable, table, newName) {
					declarations[k].CreateTable = renderReplicatedCreateTable(otherParsed.CreateTable)
				}
			}
			return declarations, false, nil
		case sqlast.AlterDropColumn:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			colName := strings.TrimPrefix(ptr, "/")
			if slices.Contains(pkPaths, ptr) {
				return nil, false, fmt.Errorf("%w: ALTER TABLE cannot drop primary key column %q", sqldriver.ErrDependentObjects, ptr)
			}
			idx := findCol(ptr)
			if idx < 0 {
				if alt.IfExists {
					return declarations, true, nil
				}
				return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
			}
			for _, index := range current.indexDescriptors() {
				if index.Table == table && slices.Contains(index.Paths, ptr) {
					return nil, false, fmt.Errorf("%w: cannot drop indexed column %q of table %q", sqldriver.ErrDependentObjects, colName, table)
				}
			}
			if genCol := sqldriver.ColumnReferencedByGeneratedSQL(ct.Columns, ptr); genCol != "" {
				return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because generated column %q depends on it", sqldriver.ErrDependentObjects, colName, table, genCol)
			}
			for _, fk := range ct.ForeignKeys {
				for _, p := range fk.Columns {
					if p != nil && string(p.AppendPointer(nil)) == ptr {
						return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, colName, table)
					}
				}
				if fk.RefTable == table {
					for _, p := range fk.RefColumns {
						if p != nil && string(p.AppendPointer(nil)) == ptr {
							return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, colName, table)
						}
					}
				}
			}
			if ct.Columns[idx].ForeignKey != nil || ct.Columns[idx].References != "" {
				return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, colName, table)
			}
			for _, other := range declarations {
				if other.Table == table {
					continue
				}
				otherParsed, pErr := sqlast.ParseStatement(other.CreateTable)
				if pErr != nil || otherParsed.CreateTable == nil {
					continue
				}
				for _, fk := range otherParsed.CreateTable.ForeignKeys {
					if fk.RefTable == table {
						for _, p := range fk.RefColumns {
							if p != nil && string(p.AppendPointer(nil)) == ptr {
								return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because table %q references it", sqldriver.ErrDependentObjects, colName, table, other.Table)
							}
						}
					}
				}
				for _, c := range otherParsed.CreateTable.Columns {
					if c.ForeignKey != nil && c.ForeignKey.RefTable == table {
						for _, p := range c.ForeignKey.RefColumns {
							if p != nil && string(p.AppendPointer(nil)) == ptr {
								return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because table %q references it", sqldriver.ErrDependentObjects, colName, table, other.Table)
							}
						}
					}
				}
			}
			// Enforce CHECK constraint dependencies symmetrically with the shard:
			// checks referencing only colName are dropped with the column; checks
			// referencing colName alongside other columns fail with 2BP01.
			allCols := make([]string, 0, len(ct.Columns))
			for j := range ct.Columns {
				if ct.Columns[j].Path != nil {
					allCols = append(allCols, strings.TrimPrefix(string(ct.Columns[j].Path.AppendPointer(nil)), "/"))
				}
			}
			if chk := strings.TrimSpace(ct.Columns[idx].CheckSQL); chk != "" {
				if refsDrop, refsOther := sqldriver.ClassifyCheckColumnDependencies(chk, colName, allCols); refsDrop && refsOther {
					return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because a CHECK constraint depends on it", sqldriver.ErrDependentObjects, colName, table)
				}
			}
			var singleOtherColChecks []int
			for j := range ct.Columns {
				if j == idx {
					continue
				}
				chk := strings.TrimSpace(ct.Columns[j].CheckSQL)
				if chk == "" {
					continue
				}
				refsDrop, refsOther := sqldriver.ClassifyCheckColumnDependencies(chk, colName, allCols)
				if refsDrop && refsOther {
					return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because a CHECK constraint depends on it", sqldriver.ErrDependentObjects, colName, table)
				}
				if refsDrop {
					singleOtherColChecks = append(singleOtherColChecks, j)
				}
			}
			var singleTableChecks []int
			for k, chk := range ct.CheckSQLs {
				refsDrop, refsOther := sqldriver.ClassifyCheckColumnDependencies(strings.TrimSpace(chk), colName, allCols)
				if refsDrop && refsOther {
					return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because a CHECK constraint depends on it", sqldriver.ErrDependentObjects, colName, table)
				}
				if refsDrop {
					singleTableChecks = append(singleTableChecks, k)
				}
			}
			for _, j := range singleOtherColChecks {
				ct.Columns[j].CheckName = ""
				ct.Columns[j].CheckSQL = ""
				ct.Columns[j].CheckExpr = nil
			}
			if len(singleTableChecks) > 0 {
				nextSQLs := make([]string, 0, len(ct.CheckSQLs)-len(singleTableChecks))
				nextNames := make([]string, 0, len(ct.CheckNames))
				nextExprs := make([]*sqlast.Expr, 0, len(ct.CheckConstraints))
				for k := range ct.CheckSQLs {
					if slices.Contains(singleTableChecks, k) {
						continue
					}
					nextSQLs = append(nextSQLs, ct.CheckSQLs[k])
					if k < len(ct.CheckNames) {
						nextNames = append(nextNames, ct.CheckNames[k])
					}
					if k < len(ct.CheckConstraints) {
						nextExprs = append(nextExprs, ct.CheckConstraints[k])
					}
				}
				ct.CheckSQLs = nextSQLs
				if len(ct.CheckNames) > 0 {
					ct.CheckNames = nextNames
				}
				if len(ct.CheckConstraints) > 0 {
					ct.CheckConstraints = nextExprs
				}
			}
			ct.Columns = append(ct.Columns[:idx], ct.Columns[idx+1:]...)
		case sqlast.AlterRenameColumn:
			oldPtr := string(alt.Column.Path.AppendPointer(nil))
			oldCol := strings.TrimPrefix(oldPtr, "/")
			newCol := alt.NewName
			newPtr := "/" + newCol
			if slices.Contains(pkPaths, oldPtr) {
				return nil, false, sqlast.NewFeatureNotSupportedError(text, alt.Pos,
					fmt.Sprintf("ALTER TABLE cannot rename primary key column %q on a cluster table", oldCol))
			}
			idx := findCol(oldPtr)
			if idx < 0 {
				return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, oldPtr)
			}
			if findCol(newPtr) >= 0 {
				return nil, false, fmt.Errorf("%w: %q", sqldriver.ErrColumnExists, newPtr)
			}
			if ct.Columns[idx].HasGenerated {
				return nil, false, sqlast.NewFeatureNotSupportedError(text, alt.Pos,
					fmt.Sprintf("ALTER TABLE RENAME COLUMN on generated column %q is not supported on the cluster endpoint", oldCol))
			}
			for _, index := range current.indexDescriptors() {
				if index.Table == table && slices.Contains(index.Paths, oldPtr) {
					return nil, false, fmt.Errorf("%w: cannot rename indexed column %q of table %q", sqldriver.ErrDependentObjects, oldCol, table)
				}
			}
			if genCol := sqldriver.ColumnReferencedByGeneratedSQL(ct.Columns, oldPtr); genCol != "" {
				return nil, false, fmt.Errorf("%w: cannot rename column %q of table %q because generated column %q depends on it", sqldriver.ErrDependentObjects, oldCol, table, genCol)
			}
			for _, fk := range ct.ForeignKeys {
				for _, p := range fk.Columns {
					if p != nil && string(p.AppendPointer(nil)) == oldPtr {
						return nil, false, fmt.Errorf("%w: cannot rename column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, oldCol, table)
					}
				}
				if fk.RefTable == table {
					for _, p := range fk.RefColumns {
						if p != nil && string(p.AppendPointer(nil)) == oldPtr {
							return nil, false, fmt.Errorf("%w: cannot rename column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, oldCol, table)
						}
					}
				}
			}
			if ct.Columns[idx].ForeignKey != nil || ct.Columns[idx].References != "" {
				return nil, false, fmt.Errorf("%w: cannot rename column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, oldCol, table)
			}
			for _, other := range declarations {
				if other.Table == table {
					continue
				}
				otherParsed, pErr := sqlast.ParseStatement(other.CreateTable)
				if pErr != nil || otherParsed.CreateTable == nil {
					continue
				}
				for _, fk := range otherParsed.CreateTable.ForeignKeys {
					if fk.RefTable == table {
						for _, p := range fk.RefColumns {
							if p != nil && string(p.AppendPointer(nil)) == oldPtr {
								return nil, false, fmt.Errorf("%w: cannot rename column %q of table %q because table %q references it", sqldriver.ErrDependentObjects, oldCol, table, other.Table)
							}
						}
					}
				}
				for _, c := range otherParsed.CreateTable.Columns {
					if c.ForeignKey != nil && c.ForeignKey.RefTable == table {
						for _, p := range c.ForeignKey.RefColumns {
							if p != nil && string(p.AppendPointer(nil)) == oldPtr {
								return nil, false, fmt.Errorf("%w: cannot rename column %q of table %q because table %q references it", sqldriver.ErrDependentObjects, oldCol, table, other.Table)
							}
						}
					}
				}
			}
			ct.Columns[idx].Path = &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: newCol}}}
			for j := range ct.Columns {
				if strings.TrimSpace(ct.Columns[j].CheckSQL) != "" {
					ct.Columns[j].CheckSQL = sqldriver.RewriteCheckColumnName(ct.Columns[j].CheckSQL, oldCol, newCol)
				}
			}
			for j := range ct.CheckSQLs {
				if strings.TrimSpace(ct.CheckSQLs[j]) != "" {
					ct.CheckSQLs[j] = sqldriver.RewriteCheckColumnName(ct.CheckSQLs[j], oldCol, newCol)
				}
			}
		case sqlast.AlterSetNotNull:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			idx := findCol(ptr)
			if idx < 0 {
				return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
			}
			if ct.Columns[idx].Required && ct.Columns[idx].Type&sqlast.TypeNull == 0 {
				return declarations, true, nil
			}
			ct.Columns[idx].Required = true
			ct.Columns[idx].Type &^= sqlast.TypeNull
		case sqlast.AlterDropNotNull:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			if slices.Contains(pkPaths, ptr) {
				return nil, false, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", sqldriver.ErrInvalidTableDefinition, ptr)
			}
			idx := findCol(ptr)
			if idx < 0 {
				return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
			}
			if !ct.Columns[idx].Required && ct.Columns[idx].Type&sqlast.TypeNull != 0 {
				return declarations, true, nil
			}
			ct.Columns[idx].Required = false
			ct.Columns[idx].Type |= sqlast.TypeNull
		case sqlast.AlterSetType:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			colName := strings.TrimPrefix(ptr, "/")
			idx := findCol(ptr)
			if idx < 0 {
				return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
			}
			col := &ct.Columns[idx]
			oldKind := col.Type &^ sqlast.TypeNull
			newKind := alt.Column.Type &^ sqlast.TypeNull
			usingSQL := strings.TrimSpace(alt.UsingSQL)
			if slices.Contains(pkPaths, ptr) && (oldKind != newKind || usingSQL != "") {
				return nil, false, sqlast.NewFeatureNotSupportedError(text, alt.Pos,
					fmt.Sprintf("ALTER TABLE cannot change data type of primary key column %q on a cluster table", colName))
			}
			if col.HasGenerated {
				return nil, false, sqlast.NewFeatureNotSupportedError(text, alt.Pos,
					fmt.Sprintf("ALTER TABLE ALTER COLUMN TYPE on generated column %q is not supported on the cluster endpoint", colName))
			}
			if genCol := sqldriver.ColumnReferencedByGeneratedSQL(ct.Columns, ptr); genCol != "" {
				return nil, false, fmt.Errorf("%w: cannot alter type of column %q of table %q because generated column %q depends on it", sqldriver.ErrDependentObjects, colName, table, genCol)
			}
			if oldKind != newKind || usingSQL != "" {
				// Integers and numbers share the same canonical ordered key.
				// Widening without USING leaves existing entries and routes intact.
				if oldKind != sqlast.TypeInteger || newKind != sqlast.TypeNumber || usingSQL != "" {
					for _, index := range current.indexDescriptors() {
						if index.Table == table && index.Flags&IndexGlobal != 0 && slices.Contains(index.Paths, ptr) {
							return nil, false, fmt.Errorf("%w: cannot alter type of globally indexed column %q of table %q", sqldriver.ErrDependentObjects, colName, table)
						}
					}
				}
				for _, fk := range ct.ForeignKeys {
					for _, p := range fk.Columns {
						if p != nil && string(p.AppendPointer(nil)) == ptr {
							return nil, false, fmt.Errorf("%w: cannot alter type of column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, colName, table)
						}
					}
					if fk.RefTable == table {
						for _, p := range fk.RefColumns {
							if p != nil && string(p.AppendPointer(nil)) == ptr {
								return nil, false, fmt.Errorf("%w: cannot alter type of column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, colName, table)
							}
						}
					}
				}
				if col.ForeignKey != nil || col.References != "" {
					return nil, false, fmt.Errorf("%w: cannot alter type of column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, colName, table)
				}
				for _, other := range declarations {
					if other.Table == table {
						continue
					}
					otherParsed, pErr := sqlast.ParseStatement(other.CreateTable)
					if pErr != nil || otherParsed == nil || otherParsed.CreateTable == nil {
						continue
					}
					for _, fk := range otherParsed.CreateTable.ForeignKeys {
						if fk.RefTable == table {
							for _, p := range fk.RefColumns {
								if p != nil && string(p.AppendPointer(nil)) == ptr {
									return nil, false, fmt.Errorf("%w: cannot alter type of column %q of table %q because table %q references it", sqldriver.ErrDependentObjects, colName, table, other.Table)
								}
							}
						}
					}
					for _, c := range otherParsed.CreateTable.Columns {
						if c.ForeignKey != nil && c.ForeignKey.RefTable == table {
							for _, p := range c.ForeignKey.RefColumns {
								if p != nil && string(p.AppendPointer(nil)) == ptr {
									return nil, false, fmt.Errorf("%w: cannot alter type of column %q of table %q because table %q references it", sqldriver.ErrDependentObjects, colName, table, other.Table)
								}
							}
						}
					}
				}
			}
			if err := sqldriver.ValidateAlterTypeCompatibility(col.Type, alt.Column.Type, usingSQL != ""); err != nil {
				return nil, false, err
			}
			if (col.Serial != sqlast.SerialNone || col.Identity != sqlast.IdentityNone) && newKind != sqlast.TypeInteger {
				return nil, false, fmt.Errorf("%w: cannot alter type of identity/serial column %q to non-integer type", query.ErrScalarType, colName)
			}
			if col.HasDefault && strings.TrimSpace(col.DefaultSQL) != "" {
				if err := sqldriver.ValidateAlterTypeDefaultCompatibility(col.DefaultSQL, alt.Column.Type); err != nil {
					return nil, false, err
				}
			}
			nextType := newKind
			if !col.Required {
				nextType |= sqlast.TypeNull
			}
			col.Type = nextType
			col.ExactNumeric = alt.Column.ExactNumeric
			col.SQLType = alt.Column.SQLType
			if col.Serial != sqlast.SerialNone {
				if strings.EqualFold(alt.Column.SQLType, "BIGINT") {
					col.Serial = sqlast.SerialBig
				} else if strings.EqualFold(alt.Column.SQLType, "SMALLINT") {
					col.Serial = sqlast.SerialSmall
				}
			}
		case sqlast.AlterSetDefault:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			idx := findCol(ptr)
			if idx < 0 {
				return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
			}
			if ct.Columns[idx].HasGenerated {
				return nil, false, fmt.Errorf("%w: column %q is a generated column and cannot have a DEFAULT", sqldriver.ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
			}
			if ct.Columns[idx].Identity != sqlast.IdentityNone || ct.Columns[idx].Serial != sqlast.SerialNone {
				return nil, false, fmt.Errorf("%w: column %q is an identity column and cannot have a DEFAULT", sqldriver.ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
			}
			defSQL := strings.TrimSpace(alt.Column.DefaultSQL)
			if err := sqldriver.ValidateAlterTypeDefaultCompatibility(defSQL, ct.Columns[idx].Type); err != nil {
				return nil, false, err
			}
			ct.Columns[idx].HasDefault = true
			ct.Columns[idx].DefaultExpr = alt.Column.DefaultExpr
			ct.Columns[idx].DefaultSQL = defSQL
		case sqlast.AlterDropDefault:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			idx := findCol(ptr)
			if idx < 0 {
				return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
			}
			if ct.Columns[idx].HasGenerated {
				return nil, false, fmt.Errorf("%w: column %q is a generated column and cannot drop DEFAULT", sqldriver.ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
			}
			if ct.Columns[idx].Identity != sqlast.IdentityNone {
				return nil, false, fmt.Errorf("%w: column %q is an identity column and cannot drop DEFAULT", sqldriver.ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
			}
			ct.Columns[idx].HasDefault = false
			ct.Columns[idx].DefaultExpr = nil
			ct.Columns[idx].DefaultSQL = ""
		case sqlast.AlterAddConstraint:
			chkSQL := strings.TrimSpace(alt.Column.CheckSQL)
			if chkSQL == "" {
				return nil, false, ErrSchemaRollout
			}
			for len(ct.CheckNames) < len(ct.CheckSQLs) {
				ct.CheckNames = append(ct.CheckNames, "")
			}
			ct.CheckConstraints = append(ct.CheckConstraints, alt.Column.CheckExpr)
			ct.CheckSQLs = append(ct.CheckSQLs, chkSQL)
			ct.CheckNames = append(ct.CheckNames, alt.NewName)
		case sqlast.AlterDropConstraint:
			cname := alt.NewName
			removed := false
			if len(ct.ForeignKeys) > 0 {
				kept := ct.ForeignKeys[:0]
				usedNames := make([]string, 0, len(ct.ForeignKeys))
				for _, fk := range ct.ForeignKeys {
					fkName := effectiveDDLForeignKeyName(table, &fk, usedNames)
					usedNames = append(usedNames, fkName)
					if !removed && fkName == cname {
						removed = true
						continue
					}
					kept = append(kept, fk)
				}
				ct.ForeignKeys = kept
			}
			for j := range ct.Columns {
				col := &ct.Columns[j]
				if col.ForeignKey != nil {
					fkCopy := *col.ForeignKey
					if len(fkCopy.Columns) == 0 && col.Path != nil {
						fkCopy.Columns = []*sqlast.PathExpr{col.Path}
					}
					if effectiveDDLForeignKeyName(table, &fkCopy, nil) == cname {
						col.ForeignKey = nil
						col.References = ""
						removed = true
					}
				} else if col.References != "" && col.Path != nil {
					colName := strings.TrimPrefix(string(col.Path.AppendPointer(nil)), "/")
					if table+"_"+colName+"_fkey" == cname {
						col.References = ""
						removed = true
					}
				}
			}
			if !removed {
				for j := range ct.CheckSQLs {
					if j < len(ct.CheckNames) && ct.CheckNames[j] == cname {
						ct.CheckSQLs = append(ct.CheckSQLs[:j], ct.CheckSQLs[j+1:]...)
						ct.CheckNames = append(ct.CheckNames[:j], ct.CheckNames[j+1:]...)
						if j < len(ct.CheckConstraints) {
							ct.CheckConstraints = append(ct.CheckConstraints[:j], ct.CheckConstraints[j+1:]...)
						}
						removed = true
						break
					}
				}
			}
			if !removed {
				for j := range ct.Columns {
					if ct.Columns[j].CheckSQL != "" && ct.Columns[j].CheckName == cname {
						ct.Columns[j].CheckName = ""
						ct.Columns[j].CheckSQL = ""
						ct.Columns[j].CheckExpr = nil
						removed = true
						break
					}
				}
			}
			if !removed {
				if alt.IfExists {
					return declarations, true, nil
				}
				return nil, false, fmt.Errorf("%w: constraint %q of relation %q does not exist", sqldriver.ErrConstraintNotFound, cname, table)
			}
		case sqlast.AlterRenameConstraint:
			oldName, newName := alt.OldName, alt.NewName
			existing := collectDDLConstraintNames(table, ct)
			if slices.Contains(existing, newName) {
				return nil, false, fmt.Errorf("%w: constraint %q for relation %q already exists", sqldriver.ErrConstraintExists, newName, table)
			}
			renamed := false
			if len(ct.ForeignKeys) > 0 {
				usedNames := make([]string, 0, len(ct.ForeignKeys))
				for j := range ct.ForeignKeys {
					fkName := effectiveDDLForeignKeyName(table, &ct.ForeignKeys[j], usedNames)
					usedNames = append(usedNames, fkName)
					if !renamed && fkName == oldName {
						beforeFK := ct.ForeignKeys[j]
						ct.ForeignKeys[j].Name = newName
						for k := range ct.Columns {
							col := &ct.Columns[k]
							if col.ForeignKey != nil && tableHasMatchingForeignKey([]sqlast.ForeignKeyDef{beforeFK}, col.Path, col.ForeignKey) {
								col.ForeignKey.Name = newName
							}
						}
						renamed = true
					}
				}
			}
			if !renamed {
				for j := range ct.Columns {
					col := &ct.Columns[j]
					if col.ForeignKey != nil {
						if tableHasMatchingForeignKey(ct.ForeignKeys, col.Path, col.ForeignKey) {
							continue
						}
						fkCopy := *col.ForeignKey
						if len(fkCopy.Columns) == 0 && col.Path != nil {
							fkCopy.Columns = []*sqlast.PathExpr{col.Path}
						}
						if effectiveDDLForeignKeyName(table, &fkCopy, nil) == oldName {
							col.ForeignKey.Name = newName
							renamed = true
							break
						}
					} else if col.References != "" && col.Path != nil {
						colName := strings.TrimPrefix(string(col.Path.AppendPointer(nil)), "/")
						if table+"_"+colName+"_fkey" == oldName {
							col.ForeignKey = &sqlast.ForeignKeyDef{
								Name:     newName,
								Columns:  []*sqlast.PathExpr{col.Path},
								RefTable: col.References,
							}
							renamed = true
							break
						}
					}
				}
			}
			if !renamed {
				for j := range ct.CheckSQLs {
					if j < len(ct.CheckNames) && ct.CheckNames[j] == oldName {
						ct.CheckNames[j] = newName
						renamed = true
						break
					}
				}
			}
			if !renamed {
				for j := range ct.Columns {
					if ct.Columns[j].CheckSQL != "" && ct.Columns[j].CheckName == oldName {
						ct.Columns[j].CheckName = newName
						renamed = true
						break
					}
				}
			}
			if !renamed {
				return nil, false, fmt.Errorf("%w: constraint %q of relation %q does not exist", sqldriver.ErrConstraintNotFound, oldName, table)
			}
		case sqlast.AlterSeal:
			return declarations, false, nil
		case sqlast.AlterExpirePartitions:
			if ct.PartitionBy == nil || ct.PartitionBy.Strategy != "RANGE" {
				return nil, false, fmt.Errorf("vibedb: table %q is not a partitioned table", table)
			}
			return declarations, false, nil
		default:
			return nil, false, ErrSchemaRollout
		}
		declarations[i].CreateTable = renderReplicatedCreateTable(ct)
		if current.HasPropertyGraphs() {
			switch alt.Action {
			case sqlast.AlterDropColumn, sqlast.AlterRenameColumn, sqlast.AlterSetType, sqlast.AlterDropNotNull, sqlast.AlterDropConstraint:
				if err := checkClusterPropertyGraphsForAlter(current, table, alt, ct, declarations); err != nil {
					return nil, false, err
				}
			}
		}
		return declarations, false, nil
	}
	return nil, false, ErrSchemaRollout
}

func collectDDLConstraintNames(table string, ct *sqlast.CreateTableStmt) []string {
	if ct == nil {
		return nil
	}
	var names []string
	usedFK := make([]string, 0, len(ct.ForeignKeys))
	for i := range ct.ForeignKeys {
		fkName := effectiveDDLForeignKeyName(table, &ct.ForeignKeys[i], usedFK)
		usedFK = append(usedFK, fkName)
		names = append(names, fkName)
	}
	for i := range ct.Columns {
		col := &ct.Columns[i]
		if col.CheckSQL != "" && col.CheckName != "" {
			names = append(names, col.CheckName)
		}
		if col.ForeignKey != nil {
			if tableHasMatchingForeignKey(ct.ForeignKeys, col.Path, col.ForeignKey) {
				continue
			}
			fkCopy := *col.ForeignKey
			if len(fkCopy.Columns) == 0 && col.Path != nil {
				fkCopy.Columns = []*sqlast.PathExpr{col.Path}
			}
			names = append(names, effectiveDDLForeignKeyName(table, &fkCopy, usedFK))
		} else if col.References != "" && col.Path != nil {
			if tableHasMatchingForeignKey(ct.ForeignKeys, col.Path, &sqlast.ForeignKeyDef{RefTable: col.References}) {
				continue
			}
			colName := strings.TrimPrefix(string(col.Path.AppendPointer(nil)), "/")
			names = append(names, table+"_"+colName+"_fkey")
		}
	}
	for i := range ct.CheckSQLs {
		if i < len(ct.CheckNames) && ct.CheckNames[i] != "" {
			names = append(names, ct.CheckNames[i])
		}
	}
	return names
}

// RenderReplicatedCreateTable renders a canonical single-statement CREATE TABLE
// declaration for cluster catalog and shard provisioning, omitting inline UNIQUE
// clauses (which are lowered to global unique index relations).
func RenderReplicatedCreateTable(table *sqlast.CreateTableStmt) string {
	return renderReplicatedCreateTable(table)
}

func renderReplicatedCreateTable(table *sqlast.CreateTableStmt) string {
	var b strings.Builder
	b.WriteString("CREATE TABLE ")
	appendDDLIdentifier(&b, table.Table)
	b.WriteString(" (")
	for i, column := range table.Columns {
		if i != 0 {
			b.WriteString(", ")
		}
		appendDDLPath(&b, column.Path)
		b.WriteByte(' ')
		// Cluster SERIAL and IDENTITY integers are bigint
		// (sqlast.ClusterColumnSQLType).
		if column.Serial != sqlast.SerialNone {
			b.WriteString("BIGSERIAL")
		} else if sqlType := sqlast.ClusterColumnSQLType(&column); sqlType != "" {
			b.WriteString(sqlType)
		} else if column.Type|sqlast.TypeNull == sqlast.TypeAny {
			b.WriteString("ANY")
		} else if column.ExactNumeric && column.Type&^sqlast.TypeNull == sqlast.TypeNumber {
			b.WriteString("NUMERIC")
		} else {
			b.WriteString((column.Type &^ sqlast.TypeNull).String())
		}
		if column.Required && column.Serial == sqlast.SerialNone {
			b.WriteString(" NOT NULL")
		}
		if column.Identity == sqlast.IdentityAlways {
			b.WriteString(" GENERATED ALWAYS AS IDENTITY")
		} else if column.Identity == sqlast.IdentityByDefault {
			b.WriteString(" GENERATED BY DEFAULT AS IDENTITY")
		}
		if column.HasDefault && strings.TrimSpace(column.DefaultSQL) != "" {
			b.WriteString(" DEFAULT ")
			b.WriteString(strings.TrimSpace(column.DefaultSQL))
		}
		if column.HasGenerated && strings.TrimSpace(column.GeneratedSQL) != "" {
			b.WriteString(" GENERATED ALWAYS AS (")
			b.WriteString(strings.TrimSpace(column.GeneratedSQL))
			b.WriteString(") STORED")
		}
		if strings.TrimSpace(column.CheckSQL) != "" {
			if column.CheckName != "" {
				b.WriteString(" CONSTRAINT ")
				appendDDLIdentifier(&b, column.CheckName)
			}
			b.WriteString(" CHECK (")
			b.WriteString(strings.TrimSpace(column.CheckSQL))
			b.WriteByte(')')
		}
		if column.ForeignKey != nil {
			if !tableHasMatchingForeignKey(table.ForeignKeys, column.Path, column.ForeignKey) {
				if column.ForeignKey.Name != "" {
					b.WriteString(" CONSTRAINT ")
					appendDDLIdentifier(&b, column.ForeignKey.Name)
				}
				appendRenderedForeignKeyInline(&b, column.ForeignKey)
			}
		} else if column.References != "" {
			if !tableHasMatchingForeignKey(table.ForeignKeys, column.Path, &sqlast.ForeignKeyDef{RefTable: column.References}) {
				b.WriteString(" REFERENCES ")
				appendDDLIdentifier(&b, column.References)
			}
		}
	}
	if len(table.PrimaryKey) != 0 {
		if len(table.Columns) != 0 {
			b.WriteString(", ")
		}
		b.WriteString("PRIMARY KEY (")
		for i, path := range table.PrimaryKey {
			if i != 0 {
				b.WriteString(", ")
			}
			appendDDLPath(&b, path)
		}
		b.WriteByte(')')
	}
	for i, chkSQL := range table.CheckSQLs {
		if trimmed := strings.TrimSpace(chkSQL); trimmed != "" {
			b.WriteString(", ")
			if i < len(table.CheckNames) && table.CheckNames[i] != "" {
				b.WriteString("CONSTRAINT ")
				appendDDLIdentifier(&b, table.CheckNames[i])
				b.WriteByte(' ')
			}
			b.WriteString("CHECK (")
			b.WriteString(trimmed)
			b.WriteByte(')')
		}
	}
	for i := range table.ForeignKeys {
		fk := &table.ForeignKeys[i]
		b.WriteString(", ")
		if fk.Name != "" {
			b.WriteString("CONSTRAINT ")
			appendDDLIdentifier(&b, fk.Name)
			b.WriteByte(' ')
		}
		b.WriteString("FOREIGN KEY (")
		for j, p := range fk.Columns {
			if j != 0 {
				b.WriteString(", ")
			}
			appendDDLPath(&b, p)
		}
		b.WriteString(")")
		appendRenderedForeignKeyInline(&b, fk)
	}
	b.WriteByte(')')
	if strings.EqualFold(table.AccessMethod, "columnar") {
		b.WriteString(" USING columnar")
	}
	if table.PartitionBy != nil && table.PartitionBy.Column != nil {
		b.WriteString(" PARTITION BY ")
		b.WriteString(table.PartitionBy.Strategy)
		b.WriteString(" (")
		appendDDLPath(&b, table.PartitionBy.Column)
		b.WriteByte(')')
	}
	if len(table.StorageOptions) > 0 {
		b.WriteString(" WITH (")
		for i, opt := range table.StorageOptions {
			if i != 0 {
				b.WriteString(", ")
			}
			b.WriteString(opt.Name)
			b.WriteString(" = '")
			b.WriteString(strings.ReplaceAll(opt.Value, "'", "''"))
			b.WriteByte('\'')
		}
		b.WriteByte(')')
	}
	return b.String()
}

func appendRenderedForeignKeyInline(b *strings.Builder, fk *sqlast.ForeignKeyDef) {
	b.WriteString(" REFERENCES ")
	appendDDLIdentifier(b, fk.RefTable)
	if len(fk.RefColumns) != 0 {
		b.WriteString(" (")
		for i, p := range fk.RefColumns {
			if i != 0 {
				b.WriteString(", ")
			}
			appendDDLPath(b, p)
		}
		b.WriteByte(')')
	}
	if fk.OnDelete != sqlast.ReferentialNoAction {
		b.WriteString(" ON DELETE ")
		b.WriteString(fk.OnDelete.String())
	}
	if fk.OnUpdate != sqlast.ReferentialNoAction {
		b.WriteString(" ON UPDATE ")
		b.WriteString(fk.OnUpdate.String())
	}
}

func effectiveDDLForeignKeyName(table string, fk *sqlast.ForeignKeyDef, existing []string) string {
	if fk == nil {
		return ""
	}
	if fk.Name != "" {
		return fk.Name
	}
	parts := make([]string, 0, len(fk.Columns))
	for _, p := range fk.Columns {
		if p != nil {
			parts = append(parts, strings.TrimPrefix(string(p.AppendPointer(nil)), "/"))
		}
	}
	base := fmt.Sprintf("%s_%s_fkey", table, strings.Join(parts, "_"))
	if !slices.Contains(existing, base) {
		return base
	}
	for suffix := 1; ; suffix++ {
		candidate := fmt.Sprintf("%s_%d", base, suffix)
		if !slices.Contains(existing, candidate) {
			return candidate
		}
	}
}

func tableHasMatchingForeignKey(tableFKs []sqlast.ForeignKeyDef, colPath *sqlast.PathExpr, inlineFK *sqlast.ForeignKeyDef) bool {
	if colPath == nil || inlineFK == nil {
		return false
	}
	colPtr := string(colPath.AppendPointer(nil))
	for i := range tableFKs {
		fk := &tableFKs[i]
		if len(fk.Columns) != 1 || fk.Columns[0] == nil || string(fk.Columns[0].AppendPointer(nil)) != colPtr {
			continue
		}
		if fk.Name != inlineFK.Name || fk.RefTable != inlineFK.RefTable ||
			fk.OnDelete != inlineFK.OnDelete || fk.OnUpdate != inlineFK.OnUpdate ||
			len(fk.RefColumns) != len(inlineFK.RefColumns) {
			continue
		}
		match := true
		for j := range fk.RefColumns {
			if fk.RefColumns[j] == nil || inlineFK.RefColumns[j] == nil ||
				string(fk.RefColumns[j].AppendPointer(nil)) != string(inlineFK.RefColumns[j].AppendPointer(nil)) {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func appendDDLIdentifier(b *strings.Builder, identifier string) {
	b.WriteByte('"')
	b.WriteString(strings.ReplaceAll(identifier, "\"", "\"\""))
	b.WriteByte('"')
}

func appendDDLPath(b *strings.Builder, path *sqlast.PathExpr) {
	for i, segment := range path.Segments {
		if segment.IsIndex {
			fmt.Fprintf(b, "[%d]", segment.Index)
			continue
		}
		if i != 0 {
			b.WriteByte('.')
		}
		appendDDLIdentifier(b, segment.Key)
	}
}

func schemaDDLPlanIndexes(current *Snapshot, table, sql string) ([]IndexDescriptor, bool, error) {
	statement, err := query.PrepareDML(sql)
	if err != nil {
		return nil, false, err
	}
	defer statement.Release()
	indexes := current.indexDescriptors()
	tree := statement.Tree()
	find := func(name string) int {
		for i, index := range indexes {
			if index.Table == table && index.Name == name {
				return i
			}
		}
		return -1
	}
	targetTable := table
	switch tree.Kind {
	case sqlast.KindAlterTable:
		if tree.AlterTable.Table != table {
			return nil, false, ErrSchemaRollout
		}
		if tree.AlterTable.Action == sqlast.AlterRenameTable && tree.AlterTable.NewName != "" {
			targetTable = tree.AlterTable.NewName
			for i := range indexes {
				if indexes[i].Table == table {
					indexes[i].Table = targetTable
				}
			}
		}
	case sqlast.KindCreateIndex:
		if err := rejectReplicatedUniqueIndex(sql, tree); err != nil {
			return nil, false, err
		}
		index, err := statement.LowerIndex()
		if err != nil {
			return nil, false, err
		}
		if index.Table != table {
			return nil, false, ErrSchemaRollout
		}
		if find(index.Definition.Name) >= 0 {
			if index.IfNotExists {
				return indexes, true, nil
			}
			return nil, false, sqldriver.ErrIndexExists
		}
		if index.Unique || len(index.Include) != 0 {
			if len(index.Definition.Paths) < 1 || len(index.Definition.Paths) > 4 {
				return nil, false, sqlast.NewFeatureNotSupportedError(
					sql, 0,
					"a global index on the cluster endpoint supports between 1 and 4 columns",
				)
			}
			for pathIdx, path := range index.Definition.Paths {
				for prior := range pathIdx {
					if index.Definition.Paths[prior] == path {
						return nil, false, fmt.Errorf("%w: duplicate column %q in index %q", sqldriver.ErrInvalidTableDefinition, strings.TrimPrefix(path, "/"), index.Definition.Name)
					}
				}
			}
			placement, ok := current.Placement(table)
			if !ok || len(placement.Columns) != 1 {
				return nil, false, ErrSchemaRollout
			}
			dir, hasDir, dirErr := sqldriver.ParseReplicatedGlobalIndexDDLDirective(sql)
			if dirErr != nil {
				return nil, false, dirErr
			}
			var id uint64
			var relName string
			if hasDir {
				id = dir.IndexID
				relName = dir.Relation
				if id <= current.indexIDHighWater {
					return nil, false, ErrSchemaRollout
				}
			} else {
				var okID bool
				id, okID = current.NextIndexID()
				if !okID {
					return nil, false, ErrSchemaRollout
				}
				var allocErr error
				relName, allocErr = allocateUniqueGlobalIndexRelationName(current, table, index.Definition.Name)
				if allocErr != nil {
					return nil, false, allocErr
				}
			}
			if _, exists := current.Placement(relName); exists {
				return nil, false, ErrSchemaRollout
			}
			primaryPaths := slices.Clone(placement.Columns)
			for _, profile := range current.replicatedTableProfiles() {
				if profile.Table == table {
					primaryPaths = slices.Clone(profile.PrimaryKeys)
					break
				}
			}
			locator, flags := slices.Clone(placement.Columns), IndexGlobal|IndexUnique|IndexOrdered
			if !index.Unique {
				if err := checkCoveringIndexColumns(current, table, index.Definition.Paths, index.Include); err != nil {
					return nil, false, err
				}
				var ok bool
				if locator, ok = sqldriver.CoveringIndexLocator(primaryPaths, index.Include); !ok {
					return nil, false, sqlast.NewFeatureNotSupportedError(sql, 0,
						"CREATE INDEX ... INCLUDE on the cluster endpoint stores at most 8 columns with the primary key")
				}
				flags = IndexGlobal | IndexOrdered
			}
			indexes = append(indexes, IndexDescriptor{
				IndexID:      id,
				Incarnation:  1,
				Table:        table,
				Name:         index.Definition.Name,
				Relation:     relName,
				Paths:        slices.Clone(index.Definition.Paths),
				LocatorPaths: locator,
				PrimaryPaths: primaryPaths,
				Flags:        flags,
				Lifecycle:    IndexBuilding,
			})
			break
		}
		id, ok := current.NextIndexID()
		if !ok {
			return nil, false, ErrSchemaRollout
		}
		flags := IndexLocal
		if tree.CreateIndex.Method == "tin" {
			flags |= IndexTin
		}
		indexes = append(indexes, IndexDescriptor{IndexID: id, Incarnation: 1, Table: table, Name: index.Definition.Name,
			Paths: slices.Clone(index.Definition.Paths), Flags: flags, Lifecycle: IndexReady})
	case sqlast.KindDropIndex:
		if tree.DropIndex.HasTable && tree.DropIndex.Table != table {
			return nil, false, ErrSchemaRollout
		}
		i := find(tree.DropIndex.Name)
		if i < 0 {
			if tree.DropIndex.IfExists {
				return indexes, true, nil
			}
			return nil, false, sqldriver.ErrIndexNotFound
		}
		if indexes[i].Flags&(IndexLocal|IndexGlobal) == 0 {
			return nil, false, ErrSchemaRollout
		}
		dropped := indexes[i]
		indexes = slices.Delete(indexes, i, i+1)
		if dropped.Flags&IndexUnique != 0 && dropped.Lifecycle == IndexReady {
			if err := checkUniqueIndexDropForeignKeyDependency(current, table, dropped, indexes); err != nil {
				return nil, false, err
			}
		}
		if current.HasPropertyGraphs() && dropped.Flags&IndexLocal != 0 && dropped.Lifecycle == IndexReady && len(dropped.Paths) == 1 {
			for _, g := range current.PropertyGraphs() {
				if g.Edges != table || g.Source != dropped.Paths[0] {
					continue
				}
				hasOther := false
				for _, idx := range indexes {
					if idx.Table == table && idx.Flags&(IndexLocal|IndexTin) == IndexLocal && idx.Lifecycle == IndexReady && len(idx.Paths) == 1 && idx.Paths[0] == g.Source {
						hasOther = true
						break
					}
				}
				if !hasOther {
					return nil, false, fmt.Errorf("%w: cannot drop index %q on table %q because property graph %q requires a ready local exact index on %s", sqldriver.ErrDependentObjects, dropped.Name, table, g.Name, g.Source)
				}
			}
		}
	case sqlast.KindTruncate:
		if tree.Truncate.Table != table {
			return nil, false, ErrSchemaRollout
		}
		if err := checkReferencedTable(current, table, false); err != nil {
			return nil, false, err
		}
	default:
		return nil, false, ErrSchemaRollout
	}
	old := current.indexDescriptors()
	for i := range indexes {
		if indexes[i].Table != targetTable || indexes[i].Flags&IndexLocal == 0 {
			continue
		}
		for _, before := range old {
			if before.IndexID != indexes[i].IndexID {
				continue
			}
			if before.Incarnation == math.MaxUint64 || before.Lifecycle != IndexReady {
				return nil, false, ErrSchemaRollout
			}
			indexes[i].Incarnation++
		}
	}
	return indexes, false, nil
}

// checkCoveringIndexColumns refuses key or INCLUDE paths the table does not
// declare. A missing column would give every entry a null locator field.
func checkCoveringIndexColumns(current *Snapshot, table string, paths ...[]string) error {
	var declared []sqldriver.ColumnInfo
	for _, profile := range current.replicatedTableProfiles() {
		if profile.Table == table {
			info, ok := declaredTableInfoFromDeclarations(current.ReplicatedTableDeclarations(), table, profile.PrimaryKeys)
			if !ok {
				return ErrSchemaRollout
			}
			declared = info.Columns
			break
		}
	}
	for _, list := range paths {
		for _, path := range list {
			if !slices.ContainsFunc(declared, func(c sqldriver.ColumnInfo) bool { return c.Path == path }) {
				return fmt.Errorf("%w: column %q of relation %q", query.ErrUndefinedColumn, strings.TrimPrefix(path, "/"), table)
			}
		}
	}
	return nil
}
