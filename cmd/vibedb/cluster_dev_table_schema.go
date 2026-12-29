//go:build !norepl

package main

import (
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replication"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
)

// devTableGlobalIndex is one creation-time global index stored as a hidden
// relation colocated in its base table's own distribution. A colocated
// relation shares the base distribution while hashing its full 1..4-column
// canonical tuple via KeyArity; the locator is the base primary key, which is
// also the base placement column.
type devTableGlobalIndex struct {
	Name     string
	Relation string
	Paths    []string
	Unique   bool
	IndexID  uint64
}

// devTableSchema is the complete derivation of one inventory declaration. It
// is recomputed from the retained statements on every start, never persisted,
// so the same declaration yields byte-identical preparation and catalog input.
type devTableSchema struct {
	statements []string
	locals     []store.IndexDefinition
	localIDs   []uint64
	globals    []devTableGlobalIndex
}

// devTableIndexID fixes every creation-time index ID before preparation: the
// global relation bakes it into the immutable SQL bundle. The catalog's
// lifetime high-water rejects any new ID at or below it, and online CREATE
// INDEX allocates high-water+1. Placement ordinals only grow and tables are
// registered in ordinal order, so reserving the 2^32-ID block above each
// ordinal keeps later tables' IDs above every earlier table's and above every
// online index allocated since.
func devTableIndexID(placementOrdinal uint64, declaration int) uint64 {
	return (placementOrdinal+1)<<32 | uint64(declaration+1)
}

func devTableRelationSQL(index devTableGlobalIndex, locatorCount int) clusterdriver.ReplicatedGlobalIndexRelation {
	if locatorCount < 1 {
		locatorCount = 1
	}
	return clusterdriver.ReplicatedGlobalIndexRelation{Table: index.Relation, IndexID: index.IndexID, Incarnation: 1,
		LocatorCount: uint8(locatorCount), Unique: index.Unique, KeyEncoding: clusterdriver.ReplicatedRelationKeyCanonicalTuple, KeyArity: uint8(len(index.Paths)),
		TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
		BucketBits: distribution.DefaultVirtualBucketBits}
}

func (schema devTableSchema) globalRelations(locatorCount int) []clusterdriver.ReplicatedGlobalIndexRelation {
	if len(schema.globals) == 0 {
		return nil
	}
	relations := make([]clusterdriver.ReplicatedGlobalIndexRelation, len(schema.globals))
	for i, index := range schema.globals {
		relations[i] = devTableRelationSQL(index, locatorCount)
		relations[i].Relation = uint16(i + 2)
	}
	return relations
}

// indexDescriptors are the catalog's Ready descriptors. Creation-time
// uniqueness needs no coordinated build: every relation starts empty.
func (schema devTableSchema) indexDescriptors(table devTableProvision) []gateway.IndexDescriptor {
	descriptors := make([]gateway.IndexDescriptor, 0, len(schema.locals)+len(schema.globals))
	for i, local := range schema.locals {
		descriptors = append(descriptors, gateway.IndexDescriptor{IndexID: schema.localIDs[i], Incarnation: 1,
			Table: table.Table, Name: local.Name, Paths: slices.Clone(local.Paths),
			Flags: gateway.IndexLocal, Lifecycle: gateway.IndexReady})
	}
	for _, global := range schema.globals {
		flags := gateway.IndexGlobal | gateway.IndexOrdered
		if global.Unique {
			flags |= gateway.IndexUnique
		}
		descriptors = append(descriptors, gateway.IndexDescriptor{IndexID: global.IndexID, Incarnation: 1,
			Table: table.Table, Name: global.Name, Relation: global.Relation, Paths: slices.Clone(global.Paths),
			LocatorPaths: slices.Clone(table.PrimaryKeys), PrimaryPaths: slices.Clone(table.PrimaryKeys), Flags: flags, Lifecycle: gateway.IndexReady})
	}
	return descriptors
}

func (schema devTableSchema) splitIndexes() []devReplicaSplitIndex {
	if len(schema.locals) == 0 {
		return nil
	}
	indexes := make([]devReplicaSplitIndex, len(schema.locals))
	for i, local := range schema.locals {
		indexes[i] = devReplicaSplitIndex{Name: local.Name, Paths: slices.Clone(local.Paths)}
	}
	return indexes
}

func validDevTableIdentifier(name string) bool {
	if len(name) == 0 || len(name) > 63 {
		return false
	}
	for i, c := range name {
		if !(c >= 'a' && c <= 'z' || c == '_' || i > 0 && c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}

// parseDevTableDDL is the live /create-table grammar: exactly one CREATE
// TABLE with 1..4 ordered primary key columns and no index. Creation-time
// indexes exist only through --table-schema; a live caller cannot widen its schema.
func parseDevTableDDL(source string) (string, []string, error) {
	table, err := declareDevTable(source, nil, nil)
	return table.Table, table.PrimaryKeys, err
}

// declareDevTableSchema accepts one CREATE TABLE followed by zero or more
// CREATE [UNIQUE] INDEX statements. globals names the non-unique indexes the
// operator places as global relations; UNIQUE always means global.
func declareDevTableSchema(source string, globals []string) (devTableProvision, error) {
	statements, err := sqlast.SplitStatements(source)
	if err != nil {
		return devTableProvision{}, fmt.Errorf("%w: table schema: %v", errDevCluster, err)
	}
	return declareDevTable(statements[0], statements[1:], globals)
}

func declareDevTable(createTable string, indexes, globals []string) (devTableProvision, error) {
	tree, err := sqlast.ParseStatement(createTable)
	if err == nil && tree.CreateTable != nil {
		// Every provisioning entry refuses, by name, what no cluster write
		// would enforce, before any plan or file exists.
		if err := sqldriver.ValidateClusterSchemaStatement(createTable, tree, sqldriver.ClusterSchemaProvisioning); err != nil {
			return devTableProvision{}, fmt.Errorf("%w: %w", errDevCluster, err)
		}
	}
	if err != nil || tree.CreateTable == nil || tree.CreateTable.IfNotExists ||
		len(tree.CreateTable.PrimaryKey) < 1 || len(tree.CreateTable.PrimaryKey) > distribution.KeyspaceWidth {
		return devTableProvision{}, fmt.Errorf("%w: one CREATE TABLE with 1 to 4 primary key columns is required", errDevCluster)
	}
	name := tree.CreateTable.Table
	if name == devDataTable || name == devLedgerTable || name == gateway.ReplicatedCatalogTable || !validDevTableIdentifier(name) {
		return devTableProvision{}, errDevCluster
	}
	primaryKeys := make([]string, len(tree.CreateTable.PrimaryKey))
	for i, pkPath := range tree.CreateTable.PrimaryKey {
		if pkPath == nil {
			return devTableProvision{}, fmt.Errorf("%w: invalid primary key column", errDevCluster)
		}
		primaryKeys[i] = string(pkPath.AppendPointer(nil))
	}
	effectiveIndexes := slices.Clone(indexes)
	effectiveCreateTable := createTable

	// Lower inline and table-level UNIQUE (1..4 columns) constraints into
	// colocated global unique indexes so cluster writes enforce uniqueness
	// globally across shards (SQLSTATE 23505) without emitting untracked local
	// unique indexes in shards.
	var uniquePathSets [][]string
	var seenUniqueSet bytemap.Set
	var keyBuf []byte
	joinUniqueKey := func(ptrs []string) []byte {
		keyBuf = keyBuf[:0]
		for i, p := range ptrs {
			if i > 0 {
				keyBuf = append(keyBuf, 0)
			}
			keyBuf = append(keyBuf, p...)
		}
		return keyBuf
	}
	addUniqueSet := func(ptrs []string) {
		if len(ptrs) == 0 || slices.Equal(ptrs, primaryKeys) {
			return
		}
		if !seenUniqueSet.Add(joinUniqueKey(ptrs)) {
			return
		}
		uniquePathSets = append(uniquePathSets, ptrs)
	}
	hasInlineUnique := len(tree.CreateTable.UniqueConstraints) != 0
	for i := range tree.CreateTable.Columns {
		if tree.CreateTable.Columns[i].Unique {
			hasInlineUnique = true
			if tree.CreateTable.Columns[i].Path != nil {
				addUniqueSet([]string{string(tree.CreateTable.Columns[i].Path.AppendPointer(nil))})
			}
			tree.CreateTable.Columns[i].Unique = false
		}
	}
	for _, uq := range tree.CreateTable.UniqueConstraints {
		if len(uq) >= 1 && len(uq) <= 4 {
			ptrs := make([]string, 0, len(uq))
			valid := true
			for _, p := range uq {
				if p == nil {
					valid = false
					break
				}
				ptrs = append(ptrs, string(p.AppendPointer(nil)))
			}
			if valid {
				addUniqueSet(ptrs)
			}
		}
	}
	if hasInlineUnique {
		tree.CreateTable.UniqueConstraints = nil
		effectiveCreateTable = gateway.RenderReplicatedCreateTable(tree.CreateTable)
	}
	if len(uniquePathSets) != 0 {
		var existingUniqueSets bytemap.Set
		var usedNames bytemap.Set
		for _, source := range effectiveIndexes {
			if st, pErr := sqlast.ParseStatement(source); pErr == nil && st.CreateIndex != nil {
				usedNames.AddString(st.CreateIndex.Name)
				if st.CreateIndex.Unique && len(st.CreateIndex.Paths) >= 1 && len(st.CreateIndex.Paths) <= 4 {
					ptrs := make([]string, 0, len(st.CreateIndex.Paths))
					valid := true
					for _, p := range st.CreateIndex.Paths {
						if p == nil {
							valid = false
							break
						}
						ptrs = append(ptrs, string(p.AppendPointer(nil)))
					}
					if valid {
						existingUniqueSets.Add(joinUniqueKey(ptrs))
					}
				}
			}
		}
		ordinal := 0
		for _, ptrs := range uniquePathSets {
			if existingUniqueSets.Has(joinUniqueKey(ptrs)) {
				continue
			}
			colIdents := make([]string, len(ptrs))
			colExprs := make([]string, len(ptrs))
			for i, ptr := range ptrs {
				col := strings.TrimPrefix(ptr, "/")
				colIdents[i] = col
				if validDevTableIdentifier(col) {
					colExprs[i] = col
				} else {
					colExprs[i] = `"` + strings.ReplaceAll(col, `"`, `""`) + `"`
				}
			}
			candidate := "uq_" + strings.ToLower(strings.Join(colIdents, "_"))
			if !validDevTableIdentifier(candidate) || len(name)+2+len(candidate) > 63 || usedNames.HasString(candidate) {
				for {
					ordinal++
					candidate = fmt.Sprintf("uq_%d", ordinal)
					if !usedNames.HasString(candidate) {
						break
					}
				}
			}
			usedNames.AddString(candidate)
			effectiveIndexes = append(effectiveIndexes,
				fmt.Sprintf("CREATE UNIQUE INDEX %s ON %s (%s)", candidate, name, strings.Join(colExprs, ", ")))
		}
	}

	table := devTableProvision{Table: name, PrimaryKeys: primaryKeys,
		CreateTable: effectiveCreateTable, Indexes: effectiveIndexes}
	var declared bytemap.Table[uint8]
	declared.Reserve(len(effectiveIndexes))
	for _, source := range effectiveIndexes {
		statement, err := sqlast.ParseStatement(source)
		if err != nil || statement.CreateIndex == nil {
			return devTableProvision{}, fmt.Errorf("%w: table %q: only CREATE [UNIQUE] INDEX may follow CREATE TABLE", errDevCluster, name)
		}
		if err := sqldriver.ValidateClusterSchemaStatement(source, statement, sqldriver.ClusterSchemaProvisioning); err != nil {
			return devTableProvision{}, fmt.Errorf("%w: table %q: %w", errDevCluster, name, err)
		}
		index := statement.CreateIndex
		if !index.HasName || index.IfNotExists || !validDevTableIdentifier(index.Name) {
			return devTableProvision{}, fmt.Errorf("%w: table %q: every index needs an explicit lowercase name and no IF NOT EXISTS", errDevCluster, name)
		}
		if index.Table != name {
			return devTableProvision{}, fmt.Errorf("%w: index %q names table %q, not %q", errDevCluster, index.Name, index.Table, name)
		}
		if declared.HasString(index.Name) {
			return devTableProvision{}, fmt.Errorf("%w: index %q is declared twice", errDevCluster, index.Name)
		}
		var flag uint8
		if index.Unique {
			flag = 1
		}
		declared.PutString(index.Name, flag)
	}
	for i, global := range globals {
		uniqueFlag, found := declared.GetString(global)
		switch {
		case !found:
			return devTableProvision{}, fmt.Errorf("%w: --global-index %q names no index of table %q", errDevCluster, global, name)
		case uniqueFlag != 0:
			return devTableProvision{}, fmt.Errorf("%w: --global-index %q is UNIQUE and therefore already global", errDevCluster, global)
		case slices.Contains(globals[:i], global):
			return devTableProvision{}, fmt.Errorf("%w: --global-index %q is repeated", errDevCluster, global)
		}
	}
	// Persist the selection in declaration order so flag order cannot make
	// two otherwise identical declarations differ.
	for _, source := range effectiveIndexes {
		statement, _ := sqlast.ParseStatement(source)
		if slices.Contains(globals, statement.CreateIndex.Name) {
			table.GlobalIndexes = append(table.GlobalIndexes, statement.CreateIndex.Name)
		}
	}
	if _, err := devTableSchemaOf(table); err != nil {
		return devTableProvision{}, err
	}
	return table, nil
}

// devTableSchemaOf derives preparation statements, relations, and IDs from
// one retained declaration. Errors name the exact refused shape.
func devTableSchemaOf(table devTableProvision) (devTableSchema, error) {
	var schema devTableSchema
	for declaration, source := range table.Indexes {
		statement, err := sqlast.ParseStatement(source)
		if err != nil || statement.CreateIndex == nil || statement.CreateIndex.Table != table.Table {
			return devTableSchema{}, fmt.Errorf("%w: table %q index statement %d", errDevCluster, table.Table, declaration+1)
		}
		index := statement.CreateIndex
		if index.Method != "" {
			// A split source retains only exact scalar index paths; a method
			// index could not be reproduced in a split child.
			return devTableSchema{}, fmt.Errorf("%w: index %q uses access method %q; creation-time indexes are exact scalar indexes", errDevCluster, index.Name, index.Method)
		}
		paths := make([]string, len(index.Paths))
		for i, path := range index.Paths {
			paths[i] = string(path.AppendPointer(nil))
		}
		id := devTableIndexID(table.PlacementOrdinal, declaration)
		if !index.Unique && !slices.Contains(table.GlobalIndexes, index.Name) {
			schema.statements = append(schema.statements, source)
			schema.locals = append(schema.locals, store.IndexDefinition{Name: index.Name, Paths: paths})
			schema.localIDs = append(schema.localIDs, id)
			continue
		}
		if len(paths) < 1 || len(paths) > 4 {
			return devTableSchema{}, fmt.Errorf("%w: global index %q has %d columns; a global index supports between 1 and 4 columns", errDevCluster, index.Name, len(paths))
		}
		for pi, p := range paths {
			if slices.Contains(paths[:pi], p) {
				return devTableSchema{}, fmt.Errorf("%w: global index %q repeats column %q", errDevCluster, index.Name, strings.TrimPrefix(p, "/"))
			}
		}
		if slices.Equal(paths, table.PrimaryKeys) {
			return devTableSchema{}, fmt.Errorf("%w: global index %q repeats the primary key", errDevCluster, index.Name)
		}
		relation := table.Table + "__" + index.Name
		if !validDevTableIdentifier(relation) {
			return devTableSchema{}, fmt.Errorf("%w: global index relation %q exceeds the 63-byte table name bound", errDevCluster, relation)
		}
		schema.globals = append(schema.globals, devTableGlobalIndex{Name: index.Name, Relation: relation, Paths: paths, Unique: index.Unique, IndexID: id})
	}
	for _, global := range table.GlobalIndexes {
		if !slices.ContainsFunc(schema.globals, func(index devTableGlobalIndex) bool { return index.Name == global && !index.Unique }) {
			return devTableSchema{}, fmt.Errorf("%w: table %q retained global index %q is not a declared non-unique index", errDevCluster, table.Table, global)
		}
	}
	if len(schema.globals) >= replication.MaxRelationsPerBundle {
		return devTableSchema{}, fmt.Errorf("%w: table %q declares %d global indexes; at most %d relations share one group", errDevCluster, table.Table, len(schema.globals), replication.MaxRelationsPerBundle-1)
	}
	for _, global := range schema.globals {
		schema.statements = append(schema.statements, "CREATE TABLE "+global.Relation+" (PRIMARY KEY (key))")
	}
	if err := clusterdriver.ValidateReplicatedChildSchemaDefinition(table.Table, table.PrimaryKeys, table.CreateTable,
		schema.statements, schema.globalRelations(len(table.PrimaryKeys))); err != nil {
		return devTableSchema{}, err
	}
	return schema, nil
}

// devTableRelationNames lists every catalog placement one declaration owns.
func devTableRelationNames(table devTableProvision) ([]string, error) {
	schema, err := devTableSchemaOf(table)
	if err != nil {
		return nil, err
	}
	names := []string{table.Table}
	for _, global := range schema.globals {
		names = append(names, global.Relation)
	}
	return names, nil
}

// A global relation is a catalog placement. Its name may not alias a table
// or relation that another declaration owns, in either direction; refusing at
// planning time keeps a collision from surfacing only after preparation.
func checkDevTableRelationNames(inventory devTableInventory, declared devTableProvision) error {
	var owned bytemap.Set
	for _, table := range inventory.Tables {
		names, err := devTableRelationNames(table)
		if err != nil {
			return err
		}
		for _, name := range names {
			owned.AddString(name)
		}
	}
	names, err := devTableRelationNames(declared)
	if err != nil {
		return err
	}
	for _, name := range names {
		if owned.HasString(name) {
			return fmt.Errorf("%w: table %q relation %q is already owned by another table", errDevCluster, declared.Table, name)
		}
	}
	return nil
}

func sameDevTableDeclaration(left, right devTableProvision) bool {
	return left.Table == right.Table && left.CreateTable == right.CreateTable &&
		slices.Equal(left.Indexes, right.Indexes) && slices.Equal(left.GlobalIndexes, right.GlobalIndexes)
}

// partitionDevGlobalIndexes assigns each --global-index name to the one
// --table-schema file that declares it. An unknown or ambiguous name is
// refused before any table is planned.
func partitionDevGlobalIndexes(schemas, globals []string) ([][]string, error) {
	result := make([][]string, len(schemas))
	if len(globals) == 0 {
		return result, nil
	}
	declared := make([]bytemap.Set, len(schemas))
	for i, path := range schemas {
		raw, err := readDevFile(path, clusterdriver.ReplicatedChildSchemaMaxBytes)
		if err != nil {
			return nil, err
		}
		table, err := declareDevTableSchema(string(raw), nil)
		if err != nil {
			return nil, err
		}
		declared[i].Reserve(len(table.Indexes))
		for _, source := range table.Indexes {
			statement, _ := sqlast.ParseStatement(source)
			declared[i].AddString(statement.CreateIndex.Name)
		}
	}
	for _, global := range globals {
		owner := -1
		for i := range schemas {
			if !declared[i].HasString(global) {
				continue
			}
			if owner >= 0 {
				return nil, fmt.Errorf("%w: --global-index %q is declared by more than one --table-schema", errDevCluster, global)
			}
			owner = i
		}
		if owner < 0 {
			return nil, fmt.Errorf("%w: --global-index %q names no index in any --table-schema", errDevCluster, global)
		}
		result[owner] = append(result[owner], global)
	}
	return result, nil
}

// readDevTableSchema reads and declares one --table-schema file.
func readDevTableSchema(path string, globals []string) (devTableProvision, error) {
	raw, err := readDevFile(path, clusterdriver.ReplicatedChildSchemaMaxBytes)
	if err != nil {
		return devTableProvision{}, err
	}
	return declareDevTableSchema(string(raw), globals)
}
