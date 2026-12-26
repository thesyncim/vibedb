package gateway

import (
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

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

func pruneDroppedGlobalIndexTopology(
	config *distribution.ClusterConfig,
	profiles []ReplicatedTableProfile,
	oldGlobals bytemap.Table[uint32],
	newGlobals bytemap.Table[uint32],
) []ReplicatedTableProfile {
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
	return profiles
}

func validateNewGlobalIndexRelation(
	idx IndexDescriptor,
	finalRelations []sqldriver.ReplicatedShardRelationIdentity,
	relByTable *bytemap.Table[uint32],
) (sqldriver.ReplicatedShardRelationIdentity, error) {
	relIdx, ok := relByTable.GetString(idx.Relation)
	if !ok {
		return sqldriver.ReplicatedShardRelationIdentity{}, ErrSchemaRollout
	}
	rel := finalRelations[relIdx]
	if rel.Kind != sqldriver.ReplicatedShardRelationGlobalIndex ||
		len(idx.Paths) < 1 || len(idx.Paths) > 4 || int(rel.KeyArity) != len(idx.Paths) {
		return sqldriver.ReplicatedShardRelationIdentity{}, ErrSchemaRollout
	}
	return rel, nil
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
	profiles = pruneDroppedGlobalIndexTopology(&config, profiles, oldGlobals, newGlobals)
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
		if idx.Table != targetTable || idx.Flags&IndexGlobal == 0 || oldGlobals.HasString(idx.Relation) {
			continue
		}
		rel, err := validateNewGlobalIndexRelation(idx, finalRelations, &relByTable)
		if err != nil {
			return distribution.ClusterConfig{}, nil, err
		}
		config.Placements = append(config.Placements, distribution.TablePlacement{
			Table:        idx.Relation,
			Distribution: placement.Distribution,
			Columns:      slices.Clone(idx.Paths),
			Colocated:    true,
		})
		profiles = append(profiles, ReplicatedTableProfile{
			Table:               idx.Relation,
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
	profiles = pruneDroppedGlobalIndexTopology(&config, profiles, oldGlobals, newGlobals)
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
		if idx.Table != targetTable || idx.Flags&IndexGlobal == 0 || oldGlobals.HasString(idx.Relation) {
			continue
		}
		rel, err := validateNewGlobalIndexRelation(idx, finalRelations, &relByTable)
		if err != nil {
			return distribution.ClusterConfig{}, nil, err
		}
		if _, placed := state.Placement(idx.Relation); !placed {
			config.Placements = append(config.Placements, distribution.TablePlacement{
				Table:        idx.Relation,
				Distribution: placement.Distribution,
				Columns:      slices.Clone(idx.Paths),
				Colocated:    true,
			})
		}
		hasProfile := false
		for _, p := range profiles {
			if p.Table == idx.Relation {
				hasProfile = true
				break
			}
		}
		if !hasProfile {
			profiles = append(profiles, ReplicatedTableProfile{
				Table:               idx.Relation,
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

func schemaDDLPlanIndexes(current *Snapshot, table, sql string) ([]IndexDescriptor, bool, error) {
	statement, err := query.PrepareDML(sql)
	if err != nil {
		return nil, false, err
	}
	defer statement.Release()
	return schemaDDLPlanIndexesParsed(current, table, sql, statement)
}

func schemaDDLPlanIndexesParsed(current *Snapshot, table, sql string, statement *query.DMLStatement) ([]IndexDescriptor, bool, error) {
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
			if profile, ok := findReplicatedTableProfile(current.replicatedTableProfiles(), table); ok {
				primaryPaths = slices.Clone(profile.PrimaryKeys)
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
	if profile, ok := findReplicatedTableProfile(current.replicatedTableProfiles(), table); ok {
		info, ok := declaredTableInfoFromDeclarations(current.ReplicatedTableDeclarations(), table, profile.PrimaryKeys)
		if !ok {
			return ErrSchemaRollout
		}
		declared = info.Columns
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
