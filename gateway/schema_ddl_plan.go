package gateway

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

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
	seen := make(map[replicaKey]bool, len(builds))
	groupCuts := make(map[raftmember.GroupKey]sqldriver.ReplicatedSchemaTargetProof)
	var logical replication.Digest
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
		expected, ok := declaredTableInfoFromDeclarations(declarations, table, sourceProfile.PrimaryKey)
		if !ok {
			return nil, nil, ErrSchemaRollout
		}
		if err := validateSchemaDDLDescription(state, before, sourceProfile, build.Member, description, indexes, expected); err != nil {
			return nil, nil, err
		}
		descriptors[i].Command.SchemaGeneration = proof.Catalog.SchemaGeneration
		descriptors[i].Command.RelationManifestDigest = proof.Catalog.RelationManifestDigest
		descriptors[i].LogicalSchemaDigest = logical
	}
	if noOp {
		return current, nil, nil
	}
	for i := range profiles {
		p, found := state.Placement(profiles[i].Table)
		if !found {
			return nil, nil, ErrSchemaRollout
		}
		if p.Distribution == placement.Distribution {
			profiles[i].SchemaGeneration++
			profiles[i].LogicalSchemaDigest = logical
		}
	}
	target, err := NewSnapshotWithReplicatedTableMetadata(state.config, state.endpoints, state.Generation()+1, indexes,
		state.statistics.Descriptors(), descriptors, profiles, declarations)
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
	seen := make(map[replicaKey]bool, len(builds))
	sqlDigest := sha256.Sum256([]byte(sql))
	var logical replication.Digest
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
		expected, ok := declaredTableInfoFromDeclarations(declarations, table, sourceProfile.PrimaryKey)
		if !ok {
			return nil, true, ErrSchemaRollout
		}
		sourceDescriptor := currentDescriptor
		sourceDescriptor.Command.SchemaGeneration = r.FromSchemaGeneration
		sourceDescriptor.Command.RelationManifestDigest = r.FromRelationManifestDigest
		if err := validateSchemaDDLDescription(state, sourceDescriptor, sourceProfile, build.Member, description, indexes, expected); err != nil {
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
	target, err := NewSnapshotWithReplicatedTableMetadata(state.config, state.endpoints,
		state.Generation()+1, indexes, state.statistics.Descriptors(), descriptors, profiles, declarations)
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
		return tree.AlterTable.Table, nil
	case sqlast.KindCreateIndex:
		return tree.CreateIndex.Table, nil
	case sqlast.KindTruncate:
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
	if statement == nil || statement.CreateIndex == nil || !statement.CreateIndex.Unique {
		return nil
	}
	return sqlast.NewFeatureNotSupportedError(
		text, 0,
		"distributed CREATE UNIQUE INDEX requires a coordinated uniqueness build and is not supported",
	)
}

func validateSchemaDDLDescription(current *Snapshot, descriptor ReplicatedShardDescriptor, profile ReplicatedTableProfile, member uint64, d sqldriver.ReplicatedSchemaCatalogDescription, indexes []IndexDescriptor, declared sqldriver.TableInfo) error {
	b := d.Store.Binding
	want := descriptor.Command
	if b.ClusterID != descriptor.Group.ClusterID || b.ClusterIncarnation != descriptor.Group.ClusterIncarnation ||
		b.TopologyRecoveryEpoch != descriptor.Group.TopologyRecoveryEpoch || b.ShardIncarnation != descriptor.Group.ShardIncarnation || b.GroupID != descriptor.Group.GroupID ||
		b.Distribution != string(descriptor.Distribution) || b.Shard != string(descriptor.Shard) || b.MemberID != member || b.AllocationGeneration != uint64(descriptor.AllocationGeneration) ||
		b.Authority.SchemaGeneration != want.SchemaGeneration+1 || b.Authority.ActivePolicyGeneration != want.ActivePolicyGeneration ||
		b.Authority.ProtectionEpoch != want.ProtectionEpoch || b.Authority.OwnershipEpoch != want.OwnershipEpoch || b.Authority.RoutingVersion != want.RoutingVersion || b.Authority.RouteGeneration != want.RouteGeneration ||
		d.Store.UserTable != profile.Table || d.Store.UserPrimaryKey != profile.PrimaryKey || d.Store.UserLimits.MaxKeyBytes != int(profile.MaxKeyBytes) || d.Store.UserLimits.MaxDocumentBytes != int(profile.MaxDocumentBytes) {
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
	if d.Placement.Range != shard.Range || d.Placement.ShardKey != profile.PrimaryKey {
		return ErrSchemaRollout
	}
	if !replicatedSchemaColumnsMatch(declared.Columns, d.Table.Columns) {
		return ErrSchemaRollout
	}
	if !replicatedSchemaChecksMatch(declared.Checks, d.Table.Checks) {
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
		if a.SQLType != "" && b.SQLType != "" && !strings.EqualFold(a.SQLType, b.SQLType) {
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

func declaredTableInfoFromDeclarations(declarations []ReplicatedTableDeclaration, table, primaryKey string) (sqldriver.TableInfo, bool) {
	for _, declaration := range declarations {
		if declaration.Table != table {
			continue
		}
		tree, err := sqlast.ParseStatement(declaration.CreateTable)
		if err != nil || tree.CreateTable == nil {
			return sqldriver.TableInfo{}, false
		}
		info := sqldriver.TableInfo{Name: table, PrimaryKey: primaryKey}
		for _, column := range tree.CreateTable.Columns {
			info.Columns = append(info.Columns, sqldriver.ColumnInfo{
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
		for _, chk := range tree.CreateTable.CheckSQLs {
			if trimmed := strings.TrimSpace(chk); trimmed != "" {
				info.Checks = append(info.Checks, trimmed)
			}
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
		pkPath := ""
		if len(ct.PrimaryKey) == 1 && ct.PrimaryKey[0] != nil {
			pkPath = string(ct.PrimaryKey[0].AppendPointer(nil))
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
				return nil, false, ErrSchemaRollout
			}
			ct.Columns = append(ct.Columns, alt.Column)
		case sqlast.AlterDropColumn:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			if ptr == pkPath {
				return nil, false, fmt.Errorf("vibedb: ALTER TABLE cannot drop primary key column %q", ptr)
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
					return nil, false, fmt.Errorf("%w: cannot drop indexed column %q of table %q", sqldriver.ErrDependentObjects, strings.TrimPrefix(ptr, "/"), table)
				}
			}
			for _, fk := range ct.ForeignKeys {
				for _, p := range fk.Columns {
					if p != nil && string(p.AppendPointer(nil)) == ptr {
						return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, strings.TrimPrefix(ptr, "/"), table)
					}
				}
			}
			if ct.Columns[idx].ForeignKey != nil || ct.Columns[idx].References != "" {
				return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, strings.TrimPrefix(ptr, "/"), table)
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
								return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because table %q references it", sqldriver.ErrDependentObjects, strings.TrimPrefix(ptr, "/"), table, other.Table)
							}
						}
					}
				}
				for _, c := range otherParsed.CreateTable.Columns {
					if c.ForeignKey != nil && c.ForeignKey.RefTable == table {
						for _, p := range c.ForeignKey.RefColumns {
							if p != nil && string(p.AppendPointer(nil)) == ptr {
								return nil, false, fmt.Errorf("%w: cannot drop column %q of table %q because table %q references it", sqldriver.ErrDependentObjects, strings.TrimPrefix(ptr, "/"), table, other.Table)
							}
						}
					}
				}
			}
			ct.Columns = append(ct.Columns[:idx], ct.Columns[idx+1:]...)
		case sqlast.AlterSetNotNull:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			idx := findCol(ptr)
			if idx < 0 {
				return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
			}
			ct.Columns[idx].Required = true
			ct.Columns[idx].Type &^= sqlast.TypeNull
		case sqlast.AlterDropNotNull:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			if ptr == pkPath {
				return nil, false, fmt.Errorf("vibedb: ALTER TABLE cannot drop NOT NULL on primary key column %q", ptr)
			}
			idx := findCol(ptr)
			if idx < 0 {
				return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
			}
			ct.Columns[idx].Required = false
			ct.Columns[idx].Type |= sqlast.TypeNull
		case sqlast.AlterSetDefault:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			idx := findCol(ptr)
			if idx < 0 {
				return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
			}
			if ct.Columns[idx].HasGenerated {
				return nil, false, fmt.Errorf("vibedb: column %q is a generated column and cannot have a DEFAULT", strings.TrimPrefix(ptr, "/"))
			}
			if ct.Columns[idx].Identity != sqlast.IdentityNone || ct.Columns[idx].Serial != sqlast.SerialNone {
				return nil, false, fmt.Errorf("vibedb: column %q is an identity column and cannot have a DEFAULT", strings.TrimPrefix(ptr, "/"))
			}
			ct.Columns[idx].HasDefault = true
			ct.Columns[idx].DefaultExpr = alt.Column.DefaultExpr
			ct.Columns[idx].DefaultSQL = strings.TrimSpace(alt.Column.DefaultSQL)
		case sqlast.AlterDropDefault:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			idx := findCol(ptr)
			if idx < 0 {
				return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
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
		default:
			return nil, false, ErrSchemaRollout
		}
		declarations[i].CreateTable = renderReplicatedCreateTable(ct)
		return declarations, false, nil
	}
	return nil, false, ErrSchemaRollout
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
		if column.Serial != sqlast.SerialNone {
			switch column.Serial {
			case sqlast.SerialSmall:
				b.WriteString("SMALLSERIAL")
			case sqlast.SerialBig:
				b.WriteString("BIGSERIAL")
			default:
				b.WriteString("SERIAL")
			}
		} else if column.Type == sqlast.TypeAny {
			b.WriteString("ANY")
		} else if column.SQLType != "" {
			b.WriteString(column.SQLType)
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
	switch tree.Kind {
	case sqlast.KindAlterTable:
		if tree.AlterTable.Table != table {
			return nil, false, ErrSchemaRollout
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
		id, ok := current.NextIndexID()
		if !ok {
			return nil, false, ErrSchemaRollout
		}
		indexes = append(indexes, IndexDescriptor{IndexID: id, Incarnation: 1, Table: table, Name: index.Definition.Name,
			Paths: slices.Clone(index.Definition.Paths), Flags: IndexLocal, Lifecycle: IndexReady})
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
		if indexes[i].Flags&IndexLocal == 0 {
			return nil, false, ErrSchemaRollout
		}
		indexes = slices.Delete(indexes, i, i+1)
	case sqlast.KindTruncate:
		if tree.Truncate.Table != table {
			return nil, false, ErrSchemaRollout
		}
	default:
		return nil, false, ErrSchemaRollout
	}
	old := current.indexDescriptors()
	for i := range indexes {
		if indexes[i].Table != table || indexes[i].Flags&IndexLocal == 0 {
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
