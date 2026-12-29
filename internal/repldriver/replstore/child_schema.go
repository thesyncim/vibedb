package replstore

import (
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	vibesql "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibemem/memlife"
)

// Only retain parsers for small DDL batches. Unusually large schemas
// should not keep their parsing arenas alive across provisioning calls.
var childSchemaParsers = memlife.NewPool[vibesql.Parser](nil, func(p *vibesql.Parser) bool {
	p.Release()
	return true
})

// ValidateChildSchema authenticates explicit provisioning DDL against the
// retained relation manifest.
func ValidateChildSchema(
	h ChildSchemaHost,
	expected StoreIdentity,
	createTable string,
	statements []string,
	globals []GlobalIndexRelation,
) error {
	if h.ValidateStoreIdentity(expected) != nil || !BundleProvisioningMatches(expected, globals) {
		return h.Errors.StoreProfile
	}
	return ValidateChildSchemaDefinition(h, expected.UserTable, expected.UserPrimaryKeys,
		createTable, statements, globals, &expected.Relations[0])
}

// ValidateChildSchemaDefinition checks an initial provisioning schema before any
// filesystem effects.
func ValidateChildSchemaDefinition(
	h ChildSchemaHost,
	table string,
	primaryKeys []string,
	createTable string,
	statements []string,
	globals []GlobalIndexRelation,
	expected *RelationIdentity,
) error {
	fail := func() error {
		return fmt.Errorf("%w: child schema differs from retained relation manifest", h.Errors.StoreProfile)
	}
	vh := ValidationHost{
		Errors:                   h.Errors,
		ValidateStorageIdentity:  h.ValidateStorageIdentity,
		ValidateCatalogTableName: h.ValidateCatalogTableName,
	}
	if len(createTable) == 0 || len(createTable) > ChildSchemaMaxBytes ||
		len(statements) > 4096+replication.MaxRelationsPerBundle-1 ||
		len(globals) >= replication.MaxRelationsPerBundle {
		return fail()
	}
	total := len(createTable)
	for _, statement := range statements {
		if len(statement) == 0 || len(statement) > ChildSchemaMaxBytes-total {
			return fail()
		}
		total += len(statement)
	}
	if ValidateBundleRelationName(vh, table) != nil {
		return fail()
	}
	for i, global := range globals {
		if global.Relation != uint16(i+2) || global.Table == table || ValidateBundleRelationName(vh, global.Table) != nil ||
			global.IndexID == 0 || global.Incarnation == 0 || global.LocatorCount == 0 || global.LocatorCount > 8 ||
			!ValidGlobalIndexPlacement(global.KeyEncoding, global.KeyArity, global.TupleVersion, global.MapperVersion, global.BucketBits) {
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
	if parser.ParseStatement(&base, createTable) != nil || !ChildTableMatches(&base, table, primaryKeys) {
		return fail()
	}
	if err := h.ValidateClusterSchemaStmt(createTable, &base); err != nil {
		return fmt.Errorf("%w: %w", h.Errors.StoreProfile, err)
	}
	if len(base.CreateTable.UniqueConstraints) != 0 {
		return fmt.Errorf("%w: shard base CREATE TABLE must lower UNIQUE constraints into global index relations", h.Errors.StoreProfile)
	}
	for i := range base.CreateTable.Columns {
		if base.CreateTable.Columns[i].Unique {
			return fmt.Errorf("%w: shard base CREATE TABLE must lower column UNIQUE constraint into a global index relation", h.Errors.StoreProfile)
		}
	}
	definition, err := query.LowerCreateTable(base.CreateTable)
	if err != nil {
		return fail()
	}
	for _, pk := range primaryKeys {
		if h.ValidatePrimarySchema(pk, definition.Schema) != nil {
			return fail()
		}
	}
	columnar := strings.EqualFold(base.CreateTable.AccessMethod, "columnar")
	schemaDigest, err := h.DeclaredTriggersAndValidate(base.CreateTable, definition.Schema, columnar)
	if err != nil {
		return err
	}
	if expected != nil && (schemaDigest != expected.SchemaDigest || columnar != expected.Columnar) {
		return fail()
	}
	created := make([]bool, len(globals))
	indexes := make([]IndexMetaView, 0, len(statements))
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
				if created[i] || len(statement.CreateTable.Columns) != 0 || !ChildTableMatches(&statement, global.Table, []string{"/key"}) {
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
			name := strings.Clone(index.Name)
			def := store.IndexDefinition{Name: name, Paths: paths}
			if index.Method == h.IndexMethodTin {
				def.Kind = store.IndexTin
			}
			meta, err := h.CompileLocalIndex(def)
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
	if expected != nil && LocalIndexDigest(indexes) != expected.LocalIndexDigest {
		return fail()
	}
	return nil
}

// ChildTableMatches checks that statement is a CREATE TABLE matching table and primaryKeys.
func ChildTableMatches(statement *vibesql.Statement, table string, primaryKeys []string) bool {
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
