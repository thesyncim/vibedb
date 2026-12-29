package query

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// --- DDL lowering ------------------------------------------------------------

// A TableDefinition is a lowered CREATE TABLE: everything a storage layer needs
// to create the table, and nothing about how to create it.
type TableDefinition struct {
	// Name is the table to create.
	Name string
	// Schema is the compiled document schema, or nil for a CREATE TABLE with no
	// column list — a table that validates nothing beyond JSON syntax.
	Schema *store.Schema
	// PrimaryKey holds the declared key paths, rendered in the engine's path
	// language, or nil.
	//
	// The compiled Schema enforces that each path is a required scalar. Physical
	// key derivation belongs to the storage adapter; see
	// [DMLStatement.LowerTable].
	PrimaryKey []string
	// IfNotExists makes an existing table a no-op rather than an error.
	IfNotExists bool
}

// LowerTable compiles a CREATE TABLE into the definition a storage layer
// creates a table from.
//
// # What a declared primary key does here
//
// With a declared column list, every path the PRIMARY KEY names becomes a
// required, non-null field of the compiled schema, constrained to the declared
// type or to the scalars when that path has no matching column. With no column
// list, `CREATE TABLE t (PRIMARY KEY (p))` is the compact schemaless spelling:
// Schema stays nil while PrimaryKey still carries p to the storage adapter,
// which must validate and derive the physical scalar key on every mutation.
//
// This lowering does not choose a physical key codec. PrimaryKey is carried out
// so the storage adapter can derive a stable physical key from the declared
// scalar JSON value without teaching the query layer about table handles
// or catalogs. The base store itself remains intentionally unaware of SQL
// declarations.
func (d *DMLStatement) LowerTable() (TableDefinition, error) {
	if d.kind != DDLCreateTable {
		return TableDefinition{}, fmt.Errorf("query: %s is not a CREATE TABLE", d.kind)
	}
	return LowerCreateTable(d.tree.CreateTable)
}

// LowerCreateTable compiles a parsed table directly for callers that only
// need the schema and key paths, without preparing an executable statement.
func LowerCreateTable(stmt *sqlast.CreateTableStmt) (TableDefinition, error) {
	def := TableDefinition{Name: stmt.Table, IfNotExists: stmt.IfNotExists}
	if len(stmt.Columns) == 0 {
		for _, key := range stmt.PrimaryKey {
			def.PrimaryKey = append(def.PrimaryKey, key.Spec())
		}
		return def, nil
	}
	// These views borrow append-only scratch until CompileSchema copies
	// the paths. No bytes in a published prefix are overwritten.
	var scratch [128]byte
	spec := scratch[:0]
	fields := make([]store.SchemaField, 0, len(stmt.Columns))
	for i := range stmt.Columns {
		column := &stmt.Columns[i]
		start := len(spec)
		spec = column.Path.AppendPointer(spec)
		fields = append(fields, store.SchemaField{
			Path:     byteview.String(spec[start:]),
			Types:    schemaTypeOf(column.Type),
			Required: column.Required,
		})
	}
	// In a declared schema, a key path with no matching column still gets a
	// required scalar field. The no-column schemaless case returned above.
	for _, key := range stmt.PrimaryKey {
		start := len(spec)
		spec = key.AppendPointer(spec)
		pointer := byteview.String(spec[start:])
		def.PrimaryKey = append(def.PrimaryKey, key.Spec())
		found := false
		for i := range fields {
			if fields[i].Path == pointer {
				fields[i].Required = true
				found = true
				break
			}
		}
		if !found {
			fields = append(fields, store.SchemaField{
				Path:     pointer,
				Types:    store.SchemaBool | store.SchemaNumber | store.SchemaString,
				Required: true,
			})
		}
	}
	schema, err := store.CompileSchema(store.SchemaDefinition{
		Root:   store.SchemaObject,
		Fields: fields,
	})
	if err != nil {
		return TableDefinition{}, fmt.Errorf("query: CREATE TABLE %s: %w", stmt.Table, err)
	}
	def.Schema = schema
	return def, nil
}

// schemaTypeOf maps this dialect's JSON type set onto the store's.
//
// The mapping is one explicit case per bit rather than a numeric conversion,
// even though the two bit layouts happen to agree today. A conversion would
// make sql's constants and store's constants one thing spelled twice, so a
// renumbering on either side would silently permute every declared schema; a
// switch turns the same event into a compile error.
func schemaTypeOf(t sqlast.JSONType) store.SchemaType {
	var out store.SchemaType
	if t&sqlast.TypeNull != 0 {
		out |= store.SchemaNull
	}
	if t&sqlast.TypeBool != 0 {
		out |= store.SchemaBool
	}
	if t&sqlast.TypeNumber != 0 {
		out |= store.SchemaNumber
	}
	if t&sqlast.TypeInteger != 0 {
		out |= store.SchemaInteger
	}
	if t&sqlast.TypeString != 0 {
		out |= store.SchemaString
	}
	if t&sqlast.TypeArray != 0 {
		out |= store.SchemaArray
	}
	if t&sqlast.TypeObject != 0 {
		out |= store.SchemaObject
	}
	return out
}

// AlterTableDefinition is the lowered additive schema change. It carries one
// compiled store field so adapters cannot accidentally reinterpret SQL type
// bits at a catalog boundary.
type AlterTableDefinition struct {
	Table       string
	Field       store.SchemaField
	Action      sqlast.AlterTableAction
	NewName     string
	IfNotExists bool
	IfExists    bool
}

// LowerAlterTable compiles ALTER TABLE into its lowered action and schema field.
func (d *DMLStatement) LowerAlterTable() (AlterTableDefinition, error) {
	if d.kind != DDLAlterTable || d.tree.AlterTable == nil {
		return AlterTableDefinition{}, fmt.Errorf("query: %s is not an ALTER TABLE", d.kind)
	}
	stmt := d.tree.AlterTable
	def := AlterTableDefinition{
		Action:      stmt.Action,
		Table:       stmt.Table,
		NewName:     stmt.NewName,
		IfNotExists: stmt.IfNotExists,
		IfExists:    stmt.IfExists,
	}
	if stmt.Column.Path != nil {
		def.Field = store.SchemaField{
			Path:     string(stmt.Column.Path.AppendPointer(nil)),
			Types:    schemaTypeOf(stmt.Column.Type),
			Required: stmt.Column.Required,
		}
	}
	return def, nil
}

// An IndexDefinition is a lowered CREATE [UNIQUE] INDEX.
type IndexDefinition struct {
	// Definition is the store's own index definition, ready to create.
	Definition store.IndexDefinition
	// Unique requires every encoded index key to identify at most one document.
	// The catalog/storage adapter enforces this while building and maintaining
	// the index; it must not silently create an ordinary index instead.
	Unique bool
	// IfNotExists makes an existing index a no-op rather than an error.
	IfNotExists bool
	// Table is the table to index.
	Table string
	// Include holds the INCLUDE (...) paths as RFC 6901 pointers, in
	// declared order. A cluster endpoint stores them in a global entry's
	// locator; local stores ignore them.
	Include []string
}

// LowerIndex compiles a CREATE INDEX into the store's index definition.
//
// An unnamed index receives a deterministic SHA-256 name derived from a
// length-framed ordered vector of RFC 6901 paths. Framing prevents structural
// aliases such as one field named "a+b" colliding with a compound index over
// "a" and "b"; the fixed-size digest also prevents a legal long JSON path from
// manufacturing an index name too large for the durable catalog. Repeating the
// same statement therefore gives IF NOT EXISTS one stable target.
func (d *DMLStatement) LowerIndex() (IndexDefinition, error) {
	if d.kind != DDLCreateIndex {
		return IndexDefinition{}, fmt.Errorf("query: %s is not a CREATE INDEX", d.kind)
	}
	stmt := d.tree.CreateIndex
	if err := stmt.CheckUnique(d.text); err != nil {
		return IndexDefinition{}, err
	}
	out := IndexDefinition{
		IfNotExists: stmt.IfNotExists,
		Table:       stmt.Table,
		Unique:      stmt.Unique,
	}
	// The paths go to the store as RFC 6901 pointers, not as the dotted spec.
	// That is not a preference: store.CompileExactIndex hands each path to
	// vibejson.CompilePointer, which refuses anything without a leading '/',
	// and query's own candidate planner compares an index's declared columns
	// against compiledPath.indexPath, which is the pointer spelling too. A
	// dotted path here would fail to compile; one that somehow did would build
	// an index no query could ever match.
	var buf []byte
	paths := make([]string, 0, len(stmt.Paths))
	name := stmt.Name
	for _, path := range stmt.Paths {
		start := len(buf)
		buf = path.AppendPointer(buf)
		pointer := buf[start:]
		paths = append(paths, string(pointer))
	}
	if !stmt.HasName {
		hash := sha256.New()
		var size [8]byte
		for _, pointer := range paths {
			binary.BigEndian.PutUint64(size[:], uint64(len(pointer)))
			_, _ = hash.Write(size[:])
			_, _ = hash.Write(byteview.Bytes(pointer))
		}
		prefix := "idx_"
		if stmt.Unique {
			prefix = "uidx_"
		}
		name = prefix + hex.EncodeToString(hash.Sum(nil))
	}
	out.Definition = store.IndexDefinition{Name: name, Paths: paths, Unique: stmt.Unique}
	for _, path := range stmt.Include {
		out.Include = append(out.Include, string(path.AppendPointer(nil)))
	}
	if stmt.Method == "tin" {
		out.Definition.Kind = store.IndexTin
	}
	return out, nil
}
