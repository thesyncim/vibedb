package driver

import (
	"fmt"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
)

const (
	fkActionNoAction   = ""
	fkActionRestrict   = "restrict"
	fkActionCascade    = "cascade"
	fkActionSetNull    = "set_null"
	fkActionSetDefault = "set_default"

	maxFKCascadeDepth = 64
)

func referentialActionToMeta(a sqlast.ReferentialAction) string {
	switch a {
	case sqlast.ReferentialRestrict:
		return fkActionRestrict
	case sqlast.ReferentialCascade:
		return fkActionCascade
	case sqlast.ReferentialSetNull:
		return fkActionSetNull
	case sqlast.ReferentialSetDefault:
		return fkActionSetDefault
	default:
		return fkActionNoAction
	}
}

func (meta *tableMeta) primaryKeyPointers() []string {
	if meta == nil || isSyntheticRowID(meta.PrimaryKey) {
		return nil
	}
	return meta.primaryKeyPaths()
}

// matchColumnSetPermutation checks whether cols (in any order, without duplicates)
// equals target (in any order). When matched, perm[targetIdx] = colsIdx.
func matchColumnSetPermutation(target, cols []string) ([]int, bool) {
	if len(target) == 0 || len(target) != len(cols) {
		return nil, false
	}
	// A nil permutation means the identity to tuple encoders and probes.
	if len(target) == 1 {
		return nil, target[0] == cols[0]
	}
	perm := make([]int, len(target))
	for i, tCol := range target {
		found := -1
		for j, cCol := range cols {
			if cCol == tCol {
				if found >= 0 {
					return nil, false
				}
				found = j
			}
		}
		if found < 0 {
			return nil, false
		}
		perm[i] = found
	}
	return perm, true
}

func (meta *tableMeta) matchIndexBacking(cols []string, requireUnique bool) (isPK bool, indexName string, perm []int, ok bool) {
	if meta == nil || len(cols) == 0 {
		return false, "", nil, false
	}
	pkCols := meta.primaryKeyPointers()
	if p, matched := matchColumnSetPermutation(pkCols, cols); matched {
		return true, "", p, true
	}
	for i := range meta.Indexes {
		idx := &meta.Indexes[i]
		if idx.Method != "" || (requireUnique && !idx.Unique) {
			continue
		}
		if p, matched := matchColumnSetPermutation(idx.Paths, cols); matched {
			return false, idx.Name, p, true
		}
	}
	return false, "", nil, false
}

// matchUniqueBacking verifies that refCols is backed by parentMeta's PRIMARY KEY
// or one of its UNIQUE exact indexes. perm[backingPos] = refColsPos.
func (parentMeta *tableMeta) matchUniqueBacking(refCols []string) (isPK bool, indexName string, perm []int, ok bool) {
	return parentMeta.matchIndexBacking(refCols, true)
}

// findChildLookupIndex checks if childMeta has a PK or exact index matching cols
// (in any order) so parent DELETE/UPDATE can avoid scanning the child table.
func (childMeta *tableMeta) findChildLookupIndex(cols []string) (isPK bool, indexName string, perm []int, ok bool) {
	return childMeta.matchIndexBacking(cols, false)
}

func (meta *tableMeta) columnExists(ptr string) bool {
	if meta == nil {
		return false
	}
	for _, pk := range meta.primaryKeyPointers() {
		if pk == ptr {
			return true
		}
	}
	if meta.Schema == nil {
		// Schemaless table allows any path.
		return true
	}
	for i := range meta.Schema.Fields {
		if meta.Schema.Fields[i].Path == ptr {
			return true
		}
	}
	return false
}

func allocateForeignKeyName(tableName string, cols []string, existing []foreignKeyMeta) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = strings.TrimPrefix(c, "/")
	}
	base := fmt.Sprintf("%s_%s_fkey", tableName, strings.Join(parts, "_"))
	nameExists := func(candidate string) bool {
		for i := range existing {
			if existing[i].Name == candidate {
				return true
			}
		}
		return false
	}
	if !nameExists(base) {
		return base
	}
	for suffix := 1; ; suffix++ {
		candidate := fmt.Sprintf("%s_%d", base, suffix)
		if !nameExists(candidate) {
			return candidate
		}
	}
}

func joinPathPointers(paths []*sqlast.PathExpr) string {
	var b strings.Builder
	for i, p := range paths {
		if i > 0 {
			b.WriteByte(',')
		}
		if p != nil {
			b.Write(p.AppendPointer(nil))
		}
	}
	return b.String()
}

// collectCreateTableForeignKeys returns all declared table-level and inline
// column REFERENCES foreign key definitions without duplicates.
func collectCreateTableForeignKeys(ct *sqlast.CreateTableStmt) []sqlast.ForeignKeyDef {
	if ct == nil {
		return nil
	}
	out := make([]sqlast.ForeignKeyDef, 0, len(ct.ForeignKeys))
	type fkSignature struct {
		name     string
		cols     string
		refTable string
		refCols  string
		onDelete sqlast.ReferentialAction
		onUpdate sqlast.ReferentialAction
	}
	sigOf := func(fk sqlast.ForeignKeyDef) fkSignature {
		return fkSignature{
			name:     fk.Name,
			cols:     joinPathPointers(fk.Columns),
			refTable: fk.RefTable,
			refCols:  joinPathPointers(fk.RefColumns),
			onDelete: fk.OnDelete,
			onUpdate: fk.OnUpdate,
		}
	}
	seen := make([]fkSignature, 0, len(ct.ForeignKeys))
	add := func(fk sqlast.ForeignKeyDef) {
		sig := sigOf(fk)
		if slices.Contains(seen, sig) {
			return
		}
		seen = append(seen, sig)
		out = append(out, fk)
	}
	for _, fk := range ct.ForeignKeys {
		add(fk)
	}
	for _, col := range ct.Columns {
		if col.Path == nil {
			continue
		}
		if col.ForeignKey != nil {
			fk := *col.ForeignKey
			if len(fk.Columns) == 0 {
				fk.Columns = []*sqlast.PathExpr{col.Path}
			}
			add(fk)
		} else if col.References != "" {
			add(sqlast.ForeignKeyDef{
				Columns:  []*sqlast.PathExpr{col.Path},
				RefTable: col.References,
				Pos:      col.Pos,
			})
		}
	}
	return out
}

func resolveFKColumns(tableName string, meta *tableMeta, exprs []*sqlast.PathExpr, isRef, strict bool) ([]string, error) {
	label, missing := "foreign key column", "column"
	if isRef {
		label, missing = "referenced column", "referenced column"
	}
	cols := make([]string, len(exprs))
	var seen bytemap.Set
	useSeen := strict && len(exprs) > 4
	if useSeen {
		seen.Reserve(len(exprs))
	}
	for i, p := range exprs {
		if p == nil {
			return nil, fmt.Errorf("%w: invalid %s", ErrInvalidForeignKey, label)
		}
		ptr := string(p.AppendPointer(nil))
		if strict {
			if useSeen {
				if !seen.AddString(ptr) {
					return nil, fmt.Errorf("%w: duplicate %s %q", ErrInvalidForeignKey, label, ptr)
				}
			} else {
				for j := range i {
					if cols[j] == ptr {
						return nil, fmt.Errorf("%w: duplicate %s %q", ErrInvalidForeignKey, label, ptr)
					}
				}
			}
			if !meta.columnExists(ptr) {
				return nil, fmt.Errorf("%w: %s %q of relation %q does not exist", query.ErrUndefinedColumn, missing, strings.TrimPrefix(ptr, "/"), tableName)
			}
		}
		cols[i] = ptr
	}
	return cols, nil
}

// buildForeignKeyMeta validates one parsed ForeignKeyDef against the catalog
// (allowing self-referential FKs against childMeta) and returns the durable
// foreignKeyMeta. When strict is true, column existence, duplicate columns, and
// duplicate constraint names are enforced.
func buildForeignKeyMeta(
	childTableName string,
	childMeta *tableMeta,
	def sqlast.ForeignKeyDef,
	existing []foreignKeyMeta,
	lookupParent func(string) (*tableMeta, bool),
	strict bool,
) (foreignKeyMeta, error) {
	if len(def.Columns) == 0 {
		return foreignKeyMeta{}, fmt.Errorf("%w: foreign key must specify at least one column", ErrInvalidForeignKey)
	}
	if !strict && len(def.Columns) > store.MaxIndexColumns {
		return foreignKeyMeta{}, fmt.Errorf("%w: foreign key must reference between 1 and %d columns", ErrInvalidForeignKey, store.MaxIndexColumns)
	}
	cols, err := resolveFKColumns(childTableName, childMeta, def.Columns, false, strict)
	if err != nil {
		return foreignKeyMeta{}, err
	}

	var parentMeta *tableMeta
	if def.RefTable == childTableName {
		parentMeta = childMeta
	} else {
		var ok bool
		parentMeta, ok = lookupParent(def.RefTable)
		if !ok || parentMeta == nil {
			if strict {
				return foreignKeyMeta{}, fmt.Errorf("%w: %q", ErrTableNotFound, def.RefTable)
			}
			return foreignKeyMeta{}, fmt.Errorf("%w: referenced table %q does not exist", ErrTableNotFound, def.RefTable)
		}
	}

	var refCols []string
	if len(def.RefColumns) == 0 {
		refCols = append([]string(nil), parentMeta.primaryKeyPointers()...)
	} else if !strict && len(def.RefColumns) != len(cols) {
		return foreignKeyMeta{}, fmt.Errorf("%w: foreign key column count (%d) does not match referenced columns (%d)", ErrInvalidForeignKey, len(cols), len(def.RefColumns))
	} else {
		refCols, err = resolveFKColumns(def.RefTable, parentMeta, def.RefColumns, true, strict)
	}
	if err != nil {
		return foreignKeyMeta{}, err
	}

	if len(cols) != len(refCols) {
		return foreignKeyMeta{}, fmt.Errorf("%w: foreign key column count (%d) does not match referenced column count (%d)", ErrInvalidForeignKey, len(cols), len(refCols))
	}
	if _, _, _, ok := parentMeta.matchUniqueBacking(refCols); !ok {
		return foreignKeyMeta{}, fmt.Errorf("%w: there is no unique or primary key constraint matching given keys for referenced table %q", ErrInvalidForeignKey, def.RefTable)
	}

	name := def.Name
	if name != "" && strict {
		for i := range existing {
			if existing[i].Name == name {
				return foreignKeyMeta{}, fmt.Errorf("%w: constraint %q for relation %q already exists", ErrConstraintExists, name, childTableName)
			}
		}
	} else if name == "" {
		name = allocateForeignKeyName(childTableName, cols, existing)
	}

	return foreignKeyMeta{
		Name:       name,
		Columns:    cols,
		RefTable:   def.RefTable,
		RefColumns: refCols,
		OnDelete:   referentialActionToMeta(def.OnDelete),
		OnUpdate:   referentialActionToMeta(def.OnUpdate),
	}, nil
}

func buildForeignKeysMeta(
	childTableName string,
	childMeta *tableMeta,
	defs []sqlast.ForeignKeyDef,
	lookupParent func(string) (*tableMeta, bool),
	strict bool,
) ([]foreignKeyMeta, error) {
	if len(defs) == 0 {
		return nil, nil
	}
	out := make([]foreignKeyMeta, 0, len(defs))
	for _, def := range defs {
		fk, err := buildForeignKeyMeta(childTableName, childMeta, def, out, lookupParent, strict)
		if err != nil {
			return nil, err
		}
		out = append(out, fk)
	}
	return out, nil
}

func (d *database) parentTableMetaLocked(name string) (*tableMeta, bool) {
	if parent, ok := d.tables.find(name); ok {
		return parent.meta, true
	}
	return nil, false
}

func (d *database) buildForeignKeyMetaLocked(childTableName string, childMeta *tableMeta, def sqlast.ForeignKeyDef, existing []foreignKeyMeta) (foreignKeyMeta, error) {
	return buildForeignKeyMeta(childTableName, childMeta, def, existing, d.parentTableMetaLocked, true)
}

func (d *database) buildForeignKeysMetaLocked(childTableName string, childMeta *tableMeta, defs []sqlast.ForeignKeyDef) ([]foreignKeyMeta, error) {
	return buildForeignKeysMeta(childTableName, childMeta, defs, d.parentTableMetaLocked, true)
}

// firstReferencingForeignKeyLocked returns the first table and constraint name
// with a foreign key referencing targetTable. When excludeSelf is true,
// self-referential foreign keys on targetTable itself are ignored.
func (d *database) firstReferencingForeignKeyLocked(targetTable string, excludeSelf bool) (string, string) {
	var child, constraint string
	for name, t := range d.tables.all {
		if excludeSelf && name == targetTable || t == nil || t.meta == nil || child != "" && name >= child {
			continue
		}
		for i := range t.meta.ForeignKeys {
			fk := &t.meta.ForeignKeys[i]
			if fk.RefTable == targetTable {
				child, constraint = name, fk.Name
				break
			}
		}
	}
	return child, constraint
}

func (d *database) hasReferencingForeignKeysLocked(targetTable string) bool {
	child, _ := d.firstReferencingForeignKeyLocked(targetTable, false)
	return child != ""
}

type referencingFK struct {
	childTable string
	fk         foreignKeyMeta
}

func (d *database) referencingForeignKeysLocked(targetTable string) []referencingFK {
	return d.appendReferencingFKs(nil, targetTable)
}

func (d *database) appendReferencingFKs(out []referencingFK, targetTable string) []referencingFK {
	var firstNames [4]string
	names := firstNames[:0]
	for name, t := range d.tables.all {
		if t == nil || t.meta == nil || len(t.meta.ForeignKeys) == 0 {
			continue
		}
		for i := range t.meta.ForeignKeys {
			if t.meta.ForeignKeys[i].RefTable == targetTable {
				names = append(names, name)
				break
			}
		}
	}
	if len(names) == 0 {
		return nil
	}
	slices.Sort(names)
	for _, name := range names {
		t := d.tables.get(name)
		for i := range t.meta.ForeignKeys {
			if t.meta.ForeignKeys[i].RefTable == targetTable {
				out = append(out, referencingFK{childTable: name, fk: t.meta.ForeignKeys[i]})
			}
		}
	}
	return out
}

// columnReferencedByForeignKeyLocked checks whether colPtr on tableName is used
// by any foreign key on tableName or referenced by any foreign key on any table.
func (d *database) columnReferencedByForeignKeyLocked(tableName, colPtr string) (string, string) {
	if t := d.tables.get(tableName); t != nil && t.meta != nil {
		for i := range t.meta.ForeignKeys {
			fk := &t.meta.ForeignKeys[i]
			for _, c := range fk.Columns {
				if c == colPtr {
					return tableName, fk.Name
				}
			}
		}
	}
	for _, ref := range d.referencingForeignKeysLocked(tableName) {
		for _, rc := range ref.fk.RefColumns {
			if rc == colPtr {
				return ref.childTable, ref.fk.Name
			}
		}
	}
	return "", ""
}

func fkViolationError(childTable, constraintName, parentTable string) error {
	return fmt.Errorf("%w: insert or update on table %q violates foreign key constraint %q referencing %q", ErrForeignKeyViolation, childTable, constraintName, parentTable)
}

func fkReferencingError(parentTable, constraintName, childTable string) error {
	return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q", ErrForeignKeyViolation, parentTable, constraintName, childTable)
}
