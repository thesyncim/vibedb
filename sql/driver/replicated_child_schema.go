//go:build !norepl

package driver

import (
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	vibesql "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// ReplicatedChildSchemaMaxBytes bounds the complete cold provisioning schema,
// before parsing or allocating statement metadata.
const ReplicatedChildSchemaMaxBytes = 64 << 10

// ValidateReplicatedChildSchema authenticates explicit provisioning DDL against
// the retained relation manifest. Only exact table definitions and named
// exact indexes are accepted: provisioning cannot infer names or run data DML.
func ValidateReplicatedChildSchema(expected ReplicatedShardStoreIdentity, createTable string,
	statements []string, globals []ReplicatedGlobalIndexRelation,
) error {
	if validateReplicatedShardStoreIdentity(expected) != nil || !replicatedBundleProvisioningMatches(expected, globals) {
		return ErrReplicatedShardStoreProfile
	}
	return validateReplicatedChildSchemaDefinition(expected.UserTable, expected.UserPrimaryKeys,
		createTable, statements, globals, &expected.Relations[0])
}

// ValidateReplicatedChildSchemaDefinition checks an initial schema before any
// filesystem effects. It grants no retained identity or topology authority;
// child preparation must additionally call ValidateReplicatedChildSchema.
func ValidateReplicatedChildSchemaDefinition(table string, primaryKeys []string, createTable string,
	statements []string, globals []ReplicatedGlobalIndexRelation,
) error {
	return validateReplicatedChildSchemaDefinition(table, primaryKeys, createTable, statements, globals, nil)
}

// Only retain parsers for small DDL batches. Unusually large schemas
// should not keep their parsing arenas alive across provisioning calls.
var childSchemaParsers = memlife.NewPool[vibesql.Parser](nil, func(p *vibesql.Parser) bool {
	p.Release()
	return true
})

func validateReplicatedChildSchemaDefinition(table string, primaryKeys []string, createTable string,
	statements []string, globals []ReplicatedGlobalIndexRelation, expected *ReplicatedShardRelationIdentity,
) error {
	fail := func() error {
		return fmt.Errorf("%w: child schema differs from retained relation manifest", ErrReplicatedShardStoreProfile)
	}
	if len(createTable) == 0 || len(createTable) > ReplicatedChildSchemaMaxBytes ||
		len(statements) > 4096+replication.MaxRelationsPerBundle-1 ||
		len(globals) >= replication.MaxRelationsPerBundle {
		return fail()
	}
	total := len(createTable)
	for _, statement := range statements {
		if len(statement) == 0 || len(statement) > ReplicatedChildSchemaMaxBytes-total {
			return fail()
		}
		total += len(statement)
	}
	if validateReplicatedBundleRelationName(table) != nil {
		return fail()
	}
	for i, global := range globals {
		if global.Relation != uint16(i+2) || global.Table == table || validateReplicatedBundleRelationName(global.Table) != nil ||
			global.IndexID == 0 || global.Incarnation == 0 || global.LocatorCount == 0 || global.LocatorCount > 8 ||
			!validReplicatedGlobalIndexPlacement(global.KeyEncoding, global.KeyArity, global.TupleVersion, global.MapperVersion, global.BucketBits) {
			return fail()
		}
		for j := 0; j < i; j++ {
			if globals[j].Table == global.Table {
				return fail()
			}
		}
	}
	parser := childSchemaParsers.Get()
	if total <= 4096 {
		defer childSchemaParsers.Put(parser)
	}
	var base vibesql.Statement
	if parser.ParseStatement(&base, createTable) != nil || !replicatedChildTableMatches(&base, table, primaryKeys) {
		return fail()
	}
	if err := ValidateClusterSchemaStatement(createTable, &base, ClusterSchemaProvisioning); err != nil {
		return fmt.Errorf("%w: %w", ErrReplicatedShardStoreProfile, err)
	}
	if len(base.CreateTable.UniqueConstraints) != 0 {
		return fmt.Errorf("%w: shard base CREATE TABLE must lower UNIQUE constraints into global index relations", ErrReplicatedShardStoreProfile)
	}
	for i := range base.CreateTable.Columns {
		if base.CreateTable.Columns[i].Unique {
			return fmt.Errorf("%w: shard base CREATE TABLE must lower column UNIQUE constraint into a global index relation", ErrReplicatedShardStoreProfile)
		}
	}
	definition, err := query.LowerCreateTable(base.CreateTable)
	if err != nil {
		return fail()
	}
	for _, pk := range primaryKeys {
		if validatePrimarySchema(pk, definition.Schema) != nil {
			return fail()
		}
	}
	triggers, err := ReplicatedDeclaredTriggers(base.CreateTable)
	if err != nil {
		return err
	}
	target := &tableMeta{Schema: schemaMetaFrom(definition.Schema), Triggers: triggers, Columnar: strings.EqualFold(base.CreateTable.AccessMethod, "columnar")}
	if err = target.validateReplicatedTriggers(); err != nil {
		return err
	}
	if expected != nil && (target.replicatedDigest() != expected.SchemaDigest ||
		(strings.EqualFold(base.CreateTable.AccessMethod, "columnar") != expected.Columnar)) {
		return fail()
	}
	created := make([]bool, len(globals))
	indexes := make([]indexMeta, 0, len(statements))
	var names bytemap.Set
	names.Reserve(len(statements))
	for _, source := range statements {
		var statement vibesql.Statement
		if parser.ParseStatement(&statement, source) != nil {
			return fail()
		}
		switch {
		case statement.CreateTable != nil:
			found := false
			for i, global := range globals {
				if statement.CreateTable.Table != global.Table {
					continue
				}
				if created[i] || len(statement.CreateTable.Columns) != 0 || !replicatedChildTableMatches(&statement, global.Table, []string{"/key"}) {
					return fail()
				}
				created[i], found = true, true
				break
			}
			if !found {
				return fail()
			}
		case statement.CreateIndex != nil:
			index := statement.CreateIndex
			if index.Unique || !index.HasName || index.IfNotExists || index.Table != table || len(indexes) == 4096 {
				return fail()
			}
			if names.HasString(index.Name) {
				return fail()
			}
			paths := make([]string, len(index.Paths))
			for i, path := range index.Paths {
				paths[i] = string(path.AppendPointer(nil))
			}
			// The next parse can overwrite even a quoted identifier.
			name := strings.Clone(index.Name)
			definition := store.IndexDefinition{Name: name, Paths: paths}
			if index.Method == indexMethodTin {
				definition.Kind = store.IndexTin
			}
			meta, err := compileReplicatedLocalIndex(definition)
			if err != nil {
				return fail()
			}
			names.AddString(name)
			indexes = append(indexes, meta)
		default:
			return fail()
		}
	}
	for _, present := range created {
		if !present {
			return fail()
		}
	}
	if expected != nil && replicatedLocalIndexDigest(indexes) != expected.LocalIndexDigest {
		return fail()
	}
	return nil
}

func replicatedChildTableMatches(statement *vibesql.Statement, table string, primaryKeys []string) bool {
	if statement == nil || statement.CreateTable == nil {
		return false
	}
	definition := statement.CreateTable
	if definition.Table != table || definition.IfNotExists || len(definition.PrimaryKey) != len(primaryKeys) || len(primaryKeys) == 0 {
		return false
	}
	var scratch [64]byte
	for i, pk := range primaryKeys {
		if definition.PrimaryKey[i] == nil || string(definition.PrimaryKey[i].AppendPointer(scratch[:0])) != pk {
			return false
		}
	}
	return true
}
