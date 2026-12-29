package driver

import (
	"context"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
)

// The catalog-read door.
//
// Protocol adapters need to answer client-side introspection — a psql
// backslash command, a driver's table browser — from the catalog this package
// already owns, without executing catalog SQL the bounded dialect refuses.
// Everything below is a read-only copy of what table and index DDL persisted;
// nothing here can observe uncommitted state, because DDL is not
// transactional in this runtime and publishes atomically under the catalog
// lock this read takes.

// A TableInfo describes one cataloged table: its name, its primary-key path,
// its declared columns in the catalog's canonical path-sorted order (the
// order the compiled schema persists), and its exact indexes in creation
// order.
type TableInfo struct {
	Name string
	// PrimaryKey is the RFC 6901 pointer the storage key is derived from,
	// exactly as the catalog persists it (for example "/id").
	PrimaryKey       string
	PrimaryKeys      []string
	Columns          []ColumnInfo
	Indexes          []IndexInfo
	Checks           []string
	Triggers         []TriggerInfo `json:",omitempty"`
	CheckNames       []string
	ForeignKeys      []ForeignKeyInfo
	MaterializedView *MaterializedViewInfo
	Columnar         bool
}

// TriggerInfo identifies a row or statement trigger and its function.
type TriggerInfo struct {
	Transition                         bool `json:",omitempty"`
	Name, Function, Predicate, Message string
	Body                               string `json:",omitempty"`
	Events                             uint8  `json:",omitempty"`
	After                              bool   `json:",omitempty"`
	Statement                          bool   `json:",omitempty"`
}

// ForeignKeyInfo describes one declared FOREIGN KEY constraint.
type ForeignKeyInfo struct {
	Name       string
	Columns    []string
	RefTable   string
	RefColumns []string
	OnDelete   string
	OnUpdate   string
}

// MaterializedViewInfo describes a cataloged materialized view's definition and
// population state when TableInfo represents a materialized view.
type MaterializedViewInfo struct {
	Query     string
	Columns   []string
	Outputs   []string
	Populated bool
}

// A ColumnInfo describes one declared column constraint.
type ColumnInfo struct {
	// Path is the column's RFC 6901 pointer, exactly as persisted.
	Path string
	// Types is the set of JSON types the column accepts, in the SQL dialect's
	// own vocabulary. A nullable column carries sqlast.TypeNull in the set.
	Types sqlast.JSONType
	// Required reports whether the path must be present in every document.
	// NOT NULL in this dialect is Required together with an absent TypeNull.
	Required bool
	// SQLType records specialized PostgreSQL type names (DATE, TIME, TIMESTAMP,
	// TIMESTAMPTZ, UUID, BYTEA, NUMERIC) when declared.
	SQLType          string
	DefaultSQL       string
	Identity         string
	IdentitySequence string
	Serial           bool
	GeneratedExpr    string
}

// An IndexInfo describes one declared exact index.
type IndexInfo struct {
	Name string
	// Unique reports whether SQL rejects duplicate non-NULL indexed tuples.
	Unique bool
	// Paths are the indexed RFC 6901 pointers, in declaration order.
	Paths []string
	// Method is the index access method: "" for the exact scalar index,
	// "tin" for a full-text index (CREATE INDEX ... USING tin).
	Method string
}

// Tables returns a copy of the catalog: every table, sorted by name.
//
// The result is a snapshot taken under the catalog read lock and shares no
// storage with the catalog, so a caller may hold it across later DDL without
// observing mutation. This is a cold-path read for introspection; it is not
// allocation-free and is not meant to sit on a query path.
// A ViewInfo describes one cataloged read-only SQL view or distributed
// materialized view descriptor.
type ViewInfo struct {
	Name         string
	Query        string
	Columns      []string
	Outputs      []string
	Materialized bool
	Populated    bool
	BackingTable string
}

// CatalogEpoch returns the current monotonic catalog layout epoch for
// lock-free invalidation of protocol-layer metadata caches (such as pgwire's
// RowDescription OID/column cache). Returns 0 if the session is closed or no
// layout epoch is published.
func (s *Session) CatalogEpoch() uint64 {
	if s.live() != nil {
		return 0
	}
	tEpoch := s.conn.tempEpoch()
	if s.conn.db == nil {
		return tEpoch
	}
	epoch := s.conn.db.layoutEpoch.Load()
	if epoch == nil {
		return tEpoch
	}
	hasDDL := s.conn.tx != nil && s.conn.tx.ddl != nil
	if tEpoch == 0 && !hasDDL {
		return epoch.version
	}
	combined := epoch.version
	if tEpoch != 0 {
		combined ^= (tEpoch + 1) * 0x9e3779b97f4a7c15
	}
	if hasDDL {
		combined ^= uint64(s.conn.tx.ddl.opCount+1) * 0x517cc1b727220a95
	}
	if combined == 0 {
		combined = 1
	}
	return combined
}

// Views returns the cataloged SQL views sorted by name.
func (s *Session) Views(ctx context.Context) ([]ViewInfo, error) {
	if err := s.live(); err != nil {
		return nil, err
	}
	if s.conn.db == nil {
		return catalogViewInfos(s.conn.temps.views), nil
	}
	d := s.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, ErrDatabaseClosed
	}
	if s.conn.tx != nil && s.conn.tx.ddl != nil {
		return s.conn.tx.shadowViewsInfoLocked(), nil
	}
	return catalogViewInfos(d.catalog.Views), nil
}

func catalogViewInfos(views *nameTable[*viewMeta]) []ViewInfo {
	out := make([]ViewInfo, 0, views.len())
	for name, meta := range views.all {
		info := ViewInfo{
			Name:    name,
			Query:   meta.Query,
			Columns: slices.Clone(meta.Columns),
			Outputs: slices.Clone(meta.Outputs),
		}
		out = append(out, info)
	}
	slices.SortFunc(out, func(a, b ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (s *Session) Tables(ctx context.Context) ([]TableInfo, error) {
	if err := s.live(); err != nil {
		return nil, err
	}
	if s.conn.db == nil {
		return s.conn.temps.tableInfos(), nil
	}
	d := s.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, ErrDatabaseClosed
	}
	var perm []TableInfo
	if s.conn.tx != nil && s.conn.tx.ddl != nil {
		perm = s.conn.tx.shadowTablesInfoLocked()
	} else {
		perm = make([]TableInfo, 0, d.catalog.Tables.len())
		for name, meta := range d.catalog.Tables.all {
			perm = append(perm, tableInfoFromMeta(name, meta))
		}
	}
	if s.conn.temps == nil || s.conn.temps.tables.len() == 0 {
		slices.SortFunc(perm, func(a, b TableInfo) int {
			return strings.Compare(a.Name, b.Name)
		})
		return perm, nil
	}
	out := make([]TableInfo, 0, len(perm)+s.conn.temps.tables.len())
	for _, info := range perm {
		if s.conn.temps.tables.get(info.Name) != nil {
			continue // shadowed by session temporary table
		}
		out = append(out, info)
	}
	for name, tbl := range s.conn.temps.tables.all {
		out = append(out, tableInfoFromMeta(name, tbl.meta))
	}
	slices.SortFunc(out, func(a, b TableInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out, nil
}

func tableInfoFromMeta(name string, meta *tableMeta) TableInfo {
	pk := meta.PrimaryKey
	var pks []string
	if isSyntheticRowID(pk) {
		pk = ""
	} else {
		pks = slices.Clone(meta.PrimaryKeys)
	}
	info := TableInfo{
		Name:        name,
		PrimaryKey:  pk,
		PrimaryKeys: pks,
		Checks:      slices.Clone(meta.Checks),
		CheckNames:  slices.Clone(meta.CheckNames),
		Columnar:    meta.Columnar,
	}
	for _, tr := range meta.Triggers {
		info.Triggers = append(info.Triggers, tr)
	}
	if meta.Schema != nil {
		info.Columns = make([]ColumnInfo, 0, len(meta.Schema.Fields))
		for _, field := range meta.Schema.Fields {
			info.Columns = append(info.Columns, ColumnInfo{
				Path:             field.Path,
				Types:            jsonTypeFromStore(store.SchemaType(field.Types)),
				Required:         field.Required,
				SQLType:          field.SQLType,
				DefaultSQL:       field.DefaultSQL,
				Identity:         field.Identity,
				IdentitySequence: field.IdentitySequence,
				Serial:           field.Identity == "" && field.IdentitySequence != "",
				GeneratedExpr:    field.GeneratedExpr,
			})
		}
	}
	for _, index := range meta.Indexes {
		info.Indexes = append(info.Indexes, IndexInfo{
			Name: index.Name, Paths: slices.Clone(index.Paths), Unique: index.Unique,
			Method: index.Method,
		})
	}
	for _, fk := range meta.ForeignKeys {
		info.ForeignKeys = append(info.ForeignKeys, ForeignKeyInfo{
			Name:       fk.Name,
			Columns:    slices.Clone(fk.Columns),
			RefTable:   fk.RefTable,
			RefColumns: slices.Clone(fk.RefColumns),
			OnDelete:   fk.OnDelete,
			OnUpdate:   fk.OnUpdate,
		})
	}
	if mv := meta.MaterializedView; mv != nil {
		info.MaterializedView = &MaterializedViewInfo{
			Query:     mv.Query,
			Columns:   slices.Clone(mv.Columns),
			Outputs:   slices.Clone(mv.Outputs),
			Populated: mv.Populated,
		}
	}
	return info
}

// jsonTypeFromStore maps the persisted store type set back onto the SQL
// dialect's vocabulary one bit at a time. The two enumerations are declared in
// the same order today, but sqlast documents that a consumer must not depend
// on that numerically; mapping each bit explicitly turns a renumbering on
// either side into a visible bug here rather than a silently permuted schema.
func jsonTypeFromStore(t store.SchemaType) sqlast.JSONType {
	var out sqlast.JSONType
	if t&store.SchemaNull != 0 {
		out |= sqlast.TypeNull
	}
	if t&store.SchemaBool != 0 {
		out |= sqlast.TypeBool
	}
	if t&store.SchemaNumber != 0 {
		out |= sqlast.TypeNumber
	}
	if t&store.SchemaInteger != 0 {
		out |= sqlast.TypeInteger
	}
	if t&store.SchemaString != 0 {
		out |= sqlast.TypeString
	}
	if t&store.SchemaArray != 0 {
		out |= sqlast.TypeArray
	}
	if t&store.SchemaObject != 0 {
		out |= sqlast.TypeObject
	}
	return out
}
