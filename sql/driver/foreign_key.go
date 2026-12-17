package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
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

func tablePrimaryKeyPointers(meta *tableMeta) []string {
	if meta == nil || isSyntheticRowID(meta.PrimaryKey) {
		return nil
	}
	if len(meta.PrimaryKeys) > 1 {
		return meta.PrimaryKeys
	}
	if meta.PrimaryKey != "" {
		return []string{meta.PrimaryKey}
	}
	return nil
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

// matchUniqueBacking verifies that refCols is backed by parentMeta's PRIMARY KEY
// or one of its UNIQUE exact indexes. perm[backingPos] = refColsPos.
func matchUniqueBacking(parentMeta *tableMeta, refCols []string) (isPK bool, indexName string, perm []int, ok bool) {
	if parentMeta == nil || len(refCols) == 0 {
		return false, "", nil, false
	}
	pkCols := tablePrimaryKeyPointers(parentMeta)
	if p, matched := matchColumnSetPermutation(pkCols, refCols); matched {
		return true, "", p, true
	}
	for i := range parentMeta.Indexes {
		idx := &parentMeta.Indexes[i]
		if !idx.Unique || idx.Method != "" {
			continue
		}
		if p, matched := matchColumnSetPermutation(idx.Paths, refCols); matched {
			return false, idx.Name, p, true
		}
	}
	return false, "", nil, false
}

// findChildLookupIndex checks if childMeta has a PK or exact index matching cols
// (in any order) so parent DELETE/UPDATE can avoid scanning the child table.
func findChildLookupIndex(childMeta *tableMeta, cols []string) (isPK bool, indexName string, perm []int, ok bool) {
	if childMeta == nil || len(cols) == 0 {
		return false, "", nil, false
	}
	pkCols := tablePrimaryKeyPointers(childMeta)
	if p, matched := matchColumnSetPermutation(pkCols, cols); matched {
		return true, "", p, true
	}
	for i := range childMeta.Indexes {
		idx := &childMeta.Indexes[i]
		if idx.Method != "" {
			continue
		}
		if p, matched := matchColumnSetPermutation(idx.Paths, cols); matched {
			return false, idx.Name, p, true
		}
	}
	return false, "", nil, false
}

func columnExistsInTableMeta(meta *tableMeta, ptr string) bool {
	if meta == nil {
		return false
	}
	for _, pk := range tablePrimaryKeyPointers(meta) {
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
		var cols, refCols strings.Builder
		for i, p := range fk.Columns {
			if i > 0 {
				cols.WriteByte(',')
			}
			if p != nil {
				cols.Write(p.AppendPointer(nil))
			}
		}
		for i, p := range fk.RefColumns {
			if i > 0 {
				refCols.WriteByte(',')
			}
			if p != nil {
				refCols.Write(p.AppendPointer(nil))
			}
		}
		return fkSignature{
			name:     fk.Name,
			cols:     cols.String(),
			refTable: fk.RefTable,
			refCols:  refCols.String(),
			onDelete: fk.OnDelete,
			onUpdate: fk.OnUpdate,
		}
	}
	seen := make(map[fkSignature]struct{}, len(ct.ForeignKeys))
	add := func(fk sqlast.ForeignKeyDef) {
		sig := sigOf(fk)
		if _, dup := seen[sig]; dup {
			return
		}
		seen[sig] = struct{}{}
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

// buildForeignKeyMetaLocked validates one parsed ForeignKeyDef against the
// catalog (allowing self-referential FKs against childMeta) and returns the
// durable foreignKeyMeta.
func (d *database) buildForeignKeyMetaLocked(
	childTableName string,
	childMeta *tableMeta,
	def sqlast.ForeignKeyDef,
	existing []foreignKeyMeta,
) (foreignKeyMeta, error) {
	if len(def.Columns) == 0 {
		return foreignKeyMeta{}, fmt.Errorf("%w: foreign key must specify at least one column", ErrInvalidForeignKey)
	}
	cols := make([]string, len(def.Columns))
	seenCols := make(map[string]struct{}, len(def.Columns))
	for i, p := range def.Columns {
		if p == nil {
			return foreignKeyMeta{}, fmt.Errorf("%w: invalid foreign key column", ErrInvalidForeignKey)
		}
		ptr := string(p.AppendPointer(nil))
		if _, dup := seenCols[ptr]; dup {
			return foreignKeyMeta{}, fmt.Errorf("%w: duplicate column %q in foreign key", ErrInvalidForeignKey, ptr)
		}
		seenCols[ptr] = struct{}{}
		if !columnExistsInTableMeta(childMeta, ptr) {
			return foreignKeyMeta{}, fmt.Errorf("%w: column %q of relation %q does not exist", query.ErrUndefinedColumn, strings.TrimPrefix(ptr, "/"), childTableName)
		}
		cols[i] = ptr
	}

	var parentMeta *tableMeta
	if def.RefTable == childTableName {
		parentMeta = childMeta
	} else {
		parent, ok := d.tables[def.RefTable]
		if !ok {
			return foreignKeyMeta{}, fmt.Errorf("%w: %q", ErrTableNotFound, def.RefTable)
		}
		parentMeta = parent.meta
	}

	var refCols []string
	if len(def.RefColumns) == 0 {
		refCols = append([]string(nil), tablePrimaryKeyPointers(parentMeta)...)
	} else {
		refCols = make([]string, len(def.RefColumns))
		seenRef := make(map[string]struct{}, len(def.RefColumns))
		for i, p := range def.RefColumns {
			if p == nil {
				return foreignKeyMeta{}, fmt.Errorf("%w: invalid referenced column", ErrInvalidForeignKey)
			}
			ptr := string(p.AppendPointer(nil))
			if _, dup := seenRef[ptr]; dup {
				return foreignKeyMeta{}, fmt.Errorf("%w: duplicate referenced column %q", ErrInvalidForeignKey, ptr)
			}
			seenRef[ptr] = struct{}{}
			if !columnExistsInTableMeta(parentMeta, ptr) {
				return foreignKeyMeta{}, fmt.Errorf("%w: referenced column %q of relation %q does not exist", query.ErrUndefinedColumn, strings.TrimPrefix(ptr, "/"), def.RefTable)
			}
			refCols[i] = ptr
		}
	}

	if len(cols) != len(refCols) {
		return foreignKeyMeta{}, fmt.Errorf(
			"%w: foreign key column count (%d) does not match referenced column count (%d)",
			ErrInvalidForeignKey, len(cols), len(refCols),
		)
	}
	if _, _, _, ok := matchUniqueBacking(parentMeta, refCols); !ok {
		return foreignKeyMeta{}, fmt.Errorf(
			"%w: there is no unique or primary key constraint matching given keys for referenced table %q",
			ErrInvalidForeignKey, def.RefTable,
		)
	}

	name := def.Name
	if name != "" {
		for i := range existing {
			if existing[i].Name == name {
				return foreignKeyMeta{}, fmt.Errorf("%w: constraint %q for relation %q already exists", ErrConstraintExists, name, childTableName)
			}
		}
	} else {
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

func (d *database) buildForeignKeysMetaLocked(
	childTableName string,
	childMeta *tableMeta,
	defs []sqlast.ForeignKeyDef,
) ([]foreignKeyMeta, error) {
	if len(defs) == 0 {
		return nil, nil
	}
	out := make([]foreignKeyMeta, 0, len(defs))
	for _, def := range defs {
		fk, err := d.buildForeignKeyMetaLocked(childTableName, childMeta, def, out)
		if err != nil {
			return nil, err
		}
		out = append(out, fk)
	}
	return out, nil
}

// firstReferencingForeignKeyLocked returns the first table and constraint name
// with a foreign key referencing targetTable. When excludeSelf is true,
// self-referential foreign keys on targetTable itself are ignored.
func (d *database) firstReferencingForeignKeyLocked(targetTable string, excludeSelf bool) (string, string) {
	var names []string
	for name, t := range d.tables {
		if excludeSelf && name == targetTable {
			continue
		}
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
		return "", ""
	}
	slices.Sort(names)
	childName := names[0]
	for i := range d.tables[childName].meta.ForeignKeys {
		fk := &d.tables[childName].meta.ForeignKeys[i]
		if fk.RefTable == targetTable {
			return childName, fk.Name
		}
	}
	return "", ""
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
	var out []referencingFK
	var names []string
	for name, t := range d.tables {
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
		t := d.tables[name]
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
	if t := d.tables[tableName]; t != nil && t.meta != nil {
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

// --- Value Extraction & Tuple Key Encoding -----------------------------------

// appendOrderedScalarFromRaw appends the canonical orderedkey representation of
// a single JSON scalar value (bool, number, or string) to dst.
func appendOrderedScalarFromRaw(dst []byte, raw []byte) ([]byte, bool) {
	trimmed := (vibejson.RawValue{Src: raw}).TrimSpace().Src
	if len(trimmed) == 0 {
		return dst, false
	}
	switch trimmed[0] {
	case '"':
		return orderedkey.AppendJSONString(dst, trimmed, orderedkey.Ascending)
	case 't':
		if bytes.Equal(trimmed, []byte("true")) {
			return orderedkey.AppendBool(dst, true, orderedkey.Ascending)
		}
		return dst, false
	case 'f':
		if bytes.Equal(trimmed, []byte("false")) {
			return orderedkey.AppendBool(dst, false, orderedkey.Ascending)
		}
		return dst, false
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return orderedkey.AppendNumber(dst, trimmed, orderedkey.Ascending)
	default:
		return dst, false
	}
}

func appendOrderedTupleFromRaw(dst []byte, rawVals [][]byte, perm []int) ([]byte, bool) {
	start := len(dst)
	if perm == nil {
		for _, raw := range rawVals {
			var ok bool
			dst, ok = appendOrderedScalarFromRaw(dst, raw)
			if !ok {
				return dst[:start], false
			}
		}
		return dst, true
	}
	for _, srcIdx := range perm {
		var ok bool
		dst, ok = appendOrderedScalarFromRaw(dst, rawVals[srcIdx])
		if !ok {
			return dst[:start], false
		}
	}
	return dst, true
}

func compileFKPointers(paths []string) ([]vibejson.CompiledPointer, error) {
	ptrs := make([]vibejson.CompiledPointer, len(paths))
	for i, p := range paths {
		cp, err := vibejson.CompilePointer(p)
		if err != nil {
			return nil, fmt.Errorf("vibedb: compile foreign key path %q: %w", p, err)
		}
		ptrs[i] = cp
	}
	return ptrs, nil
}

// extractFKRawValues extracts raw JSON bytes for each pointer from doc.
// Under MATCH SIMPLE, if any column is missing or JSON null, returns hasNull=true.
func extractFKRawValues(doc []byte, ptrs []vibejson.CompiledPointer, dst [][]byte) ([][]byte, bool, error) {
	dst = dst[:0]
	for _, cp := range ptrs {
		val, found, err := cp.GetRaw(doc)
		if err != nil {
			return nil, false, fmt.Errorf("vibedb: read foreign key column: %w", err)
		}
		if !found || val.IsNull() {
			return nil, true, nil
		}
		switch val.Kind() {
		case jsondoc.Bool, jsondoc.Number, jsondoc.String:
			dst = append(dst, val.Bytes())
		default:
			return nil, false, fmt.Errorf("%w: foreign key column must hold a scalar value", ErrForeignKeyViolation)
		}
	}
	return dst, false, nil
}

func buildIndexProbesFromRaw(
	rawVals [][]byte,
	perm []int,
	values *[store.MaxIndexColumns]vibejson.Index,
	entries *[store.MaxIndexColumns]vibejson.IndexEntry,
) ([]vibejson.Index, error) {
	n := len(rawVals)
	if perm != nil {
		n = len(perm)
	}
	for i := 0; i < n; i++ {
		srcIdx := i
		if perm != nil {
			srcIdx = perm[i]
		}
		built, err := vibejson.BuildIndex(rawVals[srcIdx], entries[i:i+1:i+1])
		if err != nil {
			return nil, fmt.Errorf("vibedb: build foreign key index probe: %w", err)
		}
		values[i] = built
	}
	return values[:n], nil
}

// --- Fast-Path Autocommit INSERT Validation ----------------------------------

// validateInsertForeignKeysAutocommitLocked validates outgoing FKs for an
// autocommit INSERT batch (VALUES or INSERT ... SELECT). Uses direct O(log N)
// PK ContainsKey / unique index probes with zero full-table scans on parent.
func (d *database) validateInsertForeignKeysAutocommitLocked(
	ctx context.Context,
	childName string,
	childTable *table,
	seeds []seedDocument,
) error {
	if childTable == nil || childTable.meta == nil || len(childTable.meta.ForeignKeys) == 0 || len(seeds) == 0 {
		return nil
	}
	compiled := childTable.meta.compiledConstraintsFor()
	if compiled.fkErr != nil {
		return compiled.fkErr
	}
	// Cache parent snapshots per parent table name for this statement.
	snaps := make(map[string]*durable.Snapshot, len(childTable.meta.ForeignKeys))
	defer func() {
		for _, s := range snaps {
			if s != nil {
				_ = s.Close()
			}
		}
	}()
	getSnap := func(name string) (*durable.Snapshot, error) {
		if s, ok := snaps[name]; ok {
			return s, nil
		}
		pt := d.tables[name]
		if pt == nil || pt.collection == nil {
			snaps[name] = nil
			return nil, nil
		}
		s, err := pt.collection.Snapshot()
		if err != nil {
			return nil, err
		}
		snaps[name] = s
		return s, nil
	}

	var selfSeedByKey map[string][]byte
	var rawBuf [store.MaxIndexColumns][]byte
	var keyStack [128]byte
	var workspace durable.IndexWorkspace
	defer workspace.Release()
	var masks []store.Mask
	cancellable := contextCanCancel(ctx)

	for fkIdx := range childTable.meta.ForeignKeys {
		fk := &childTable.meta.ForeignKeys[fkIdx]
		parentTable := d.tables[fk.RefTable]
		if parentTable == nil || parentTable.meta == nil {
			return fmt.Errorf("%w: referenced table %q does not exist", ErrForeignKeyViolation, fk.RefTable)
		}
		isPK, indexName, perm, ok := matchUniqueBacking(parentTable.meta, fk.RefColumns)
		if !ok {
			return fmt.Errorf("%w: referenced table %q has no matching unique constraint for %q", ErrForeignKeyViolation, fk.RefTable, fk.Name)
		}
		childPtrs := compiled.fkPaths[fkIdx]
		// A single PK probe runs under the same catalog write lock as
		// publication. No separate snapshot or index workspace is needed.
		direct := isPK && len(seeds) == 1
		var parentSnap *durable.Snapshot
		if !direct {
			var err error
			parentSnap, err = getSnap(fk.RefTable)
			if err != nil {
				return err
			}
		}
		isSelf := fk.RefTable == childName
		var selfUniqueTuples map[string]struct{}
		if isSelf {
			if isPK {
				if selfSeedByKey == nil {
					selfSeedByKey = make(map[string][]byte, len(seeds))
					for i := range seeds {
						selfSeedByKey[seeds[i].key] = seeds[i].document
					}
				}
			} else {
				refPtrs, err := compileFKPointers(fk.RefColumns)
				if err != nil {
					return err
				}
				selfUniqueTuples = make(map[string]struct{}, len(seeds))
				for i := range seeds {
					rvals, hasNull, err := extractFKRawValues(seeds[i].document, refPtrs, rawBuf[:0])
					if err != nil {
						return err
					}
					if hasNull {
						continue
					}
					tk, ok := appendOrderedTupleFromRaw(keyStack[:0], rvals, perm)
					if ok {
						selfUniqueTuples[string(tk)] = struct{}{}
					}
				}
			}
		}

		for i := range seeds {
			if cancellable && i&63 == 0 {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
			}
			rawVals, hasNull, err := extractFKRawValues(seeds[i].document, childPtrs, rawBuf[:0])
			if err != nil {
				return err
			}
			if hasNull {
				continue
			}
			if isPK {
				keyBytes, ok := appendOrderedTupleFromRaw(keyStack[:0], rawVals, perm)
				if !ok {
					return fmt.Errorf("%w: constraint %q on table %q: invalid key value", ErrForeignKeyViolation, fk.Name, childName)
				}
				if isSelf {
					if _, inBatch := selfSeedByKey[string(keyBytes)]; inBatch {
						continue
					}
				}
				var exists bool
				if direct && parentTable.collection != nil {
					exists, err = collectionContainsKeyForTable(parentTable, keyBytes)
				} else if parentSnap != nil {
					exists, err = snapshotContainsKeyForTable(parentTable, parentSnap, keyBytes)
				}
				if err != nil {
					return err
				}
				if !exists {
					return fkViolationError(childName, fk.Name, fk.RefTable)
				}
			} else {
				if isSelf {
					tk, ok := appendOrderedTupleFromRaw(keyStack[:0], rawVals, perm)
					if ok {
						if _, inBatch := selfUniqueTuples[string(tk)]; inBatch {
							continue
						}
					}
				}
				if parentSnap == nil {
					return fkViolationError(childName, fk.Name, fk.RefTable)
				}
				var values [store.MaxIndexColumns]vibejson.Index
				var entries [store.MaxIndexColumns]vibejson.IndexEntry
				probes, err := buildIndexProbesFromRaw(rawVals, perm, &values, &entries)
				if err != nil {
					return err
				}
				masks, err = parentSnap.AppendIndexMasksInto(masks[:0], &workspace, indexName, probes...)
				if err != nil {
					return fmt.Errorf("vibedb: probe parent unique index %q: %w", indexName, err)
				}
				matches := 0
				for _, m := range masks {
					matches += bits.OnesCount64(m.Bits)
				}
				if matches == 0 {
					return fkViolationError(childName, fk.Name, fk.RefTable)
				}
			}
		}
	}
	return nil
}

// validateExistingRowsForForeignKeyLocked checks all committed rows in childTable
// against a newly added FK (used by ALTER TABLE ADD FOREIGN KEY).
func (d *database) validateExistingRowsForForeignKeyLocked(
	ctx context.Context,
	childName string,
	childTable *table,
	fk foreignKeyMeta,
) error {
	if childTable == nil || childTable.collection == nil {
		return nil
	}
	parentTable := d.tables[fk.RefTable]
	if parentTable == nil || parentTable.meta == nil {
		return fmt.Errorf("%w: %q", ErrTableNotFound, fk.RefTable)
	}
	isPK, indexName, perm, ok := matchUniqueBacking(parentTable.meta, fk.RefColumns)
	if !ok {
		return fmt.Errorf("%w: referenced table %q has no matching unique constraint", ErrInvalidForeignKey, fk.RefTable)
	}
	childPtrs, err := compileFKPointers(fk.Columns)
	if err != nil {
		return err
	}
	childSnap, err := childTable.collection.Snapshot()
	if err != nil {
		return err
	}
	defer childSnap.Close()

	var parentSnap *durable.Snapshot
	if fk.RefTable == childName {
		parentSnap = childSnap
	} else if parentTable.collection != nil {
		parentSnap, err = parentTable.collection.Snapshot()
		if err != nil {
			return err
		}
		defer parentSnap.Close()
	}

	var rawBuf [store.MaxIndexColumns][]byte
	var keyStack [128]byte
	var workspace durable.IndexWorkspace
	defer workspace.Release()
	var masks []store.Mask

	return rangeTableSnapshotRaw(childTable, childSnap, childTable.collection.MaxKeyBytes(), func(_, doc []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		rawVals, hasNull, err := extractFKRawValues(doc, childPtrs, rawBuf[:0])
		if err != nil {
			return err
		}
		if hasNull {
			return nil
		}
		if parentSnap == nil {
			return fkViolationError(childName, fk.Name, fk.RefTable)
		}
		if isPK {
			keyBytes, ok := appendOrderedTupleFromRaw(keyStack[:0], rawVals, perm)
			if !ok {
				return fkViolationError(childName, fk.Name, fk.RefTable)
			}
			exists, err := snapshotContainsKeyForTable(parentTable, parentSnap, keyBytes)
			if err != nil {
				return err
			}
			if !exists {
				return fkViolationError(childName, fk.Name, fk.RefTable)
			}
		} else {
			var values [store.MaxIndexColumns]vibejson.Index
			var entries [store.MaxIndexColumns]vibejson.IndexEntry
			probes, err := buildIndexProbesFromRaw(rawVals, perm, &values, &entries)
			if err != nil {
				return err
			}
			masks, err = parentSnap.AppendIndexMasksInto(masks[:0], &workspace, indexName, probes...)
			if err != nil {
				return err
			}
			matches := 0
			for _, m := range masks {
				matches += bits.OnesCount64(m.Bits)
			}
			if matches == 0 {
				return fkViolationError(childName, fk.Name, fk.RefTable)
			}
		}
		return nil
	})
}

func fkViolationError(childTable, constraintName, parentTable string) error {
	return fmt.Errorf(
		"%w: insert or update on table %q violates foreign key constraint %q referencing %q",
		ErrForeignKeyViolation, childTable, constraintName, parentTable,
	)
}

func fkReferencingError(parentTable, constraintName, childTable string) error {
	return fmt.Errorf(
		"%w: update or delete on table %q violates foreign key constraint %q on table %q",
		ErrForeignKeyViolation, parentTable, constraintName, childTable,
	)
}

// --- General Atomic FK Mutation Plan (Autocommit + Explicit Transactions) ----

type fkPlannedEdit struct {
	oldDoc  []byte // original document before this statement (may be nil for INSERT)
	newDoc  []byte // replacement document (nil when remove == true)
	remove  bool
	existed bool // whether key existed before this statement
}

type fkMatchedRow struct {
	key string
	doc []byte
}

// fkMutationPlan stages a primary mutation and all recursively cascaded
// referential actions (CASCADE / SET NULL / SET DEFAULT) across one or more
// tables in memory, validates all constraints, and then commits atomically
// (via single-table Update, multi-table durable.UpdateTables, or tx staging).
type fkMutationPlan struct {
	triggerOwner *stmt
	memoryConn   *conn
	actions      *cascadeActions
	memory       *tempCatalog
	db           *database
	tx           *tx // nil in autocommit
	seqProvider  query.SequenceProvider
	snapshots    map[string]*durable.Snapshot
	edits        map[string]map[string]*fkPlannedEdit
	editOrder    map[string][]string
	dirtyTables  []string
	dirtySet     map[string]struct{}
	insertTape   []vibejson.IndexEntry
}

func newFKMutationPlan(db *database, transaction *tx, seqProvider query.SequenceProvider) *fkMutationPlan {
	return &fkMutationPlan{
		db:          db,
		tx:          transaction,
		seqProvider: seqProvider,
		snapshots:   make(map[string]*durable.Snapshot),
		edits:       make(map[string]map[string]*fkPlannedEdit),
		editOrder:   make(map[string][]string),
		dirtySet:    make(map[string]struct{}),
	}
}

func (p *fkMutationPlan) close() {
	if p.tx == nil {
		for _, s := range p.snapshots {
			if s != nil {
				_ = s.Close()
			}
		}
	}
	clear(p.snapshots)
}

func (p *fkMutationPlan) getTable(name string) (*table, error) {
	if p.tx != nil {
		if st, ok := p.tx.tables[name]; ok && st != nil {
			return st.incarnation, nil
		}
		layout, ok := p.tx.tableLayoutAtBegin(name)
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
		}
		if err := p.tx.materializeTable(context.Background(), name, layout, true); err != nil {
			return nil, err
		}
		if st, ok := p.tx.tables[name]; ok && st != nil {
			if st.conflicts != nil {
				st.conflictRevision = st.conflicts.begin()
				st.statementRevision = st.conflictRevision
			}
			p.tx.attachTableToSavepoints(st)
			return st.incarnation, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	t, ok := p.db.tables[name]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	return t, nil
}

func (p *fkMutationPlan) getSnapshot(name string) (*durable.Snapshot, error) {
	if p.tx != nil {
		if _, err := p.getTable(name); err != nil {
			return nil, err
		}
		st := p.tx.tables[name]
		if st == nil || st.truncated {
			return nil, nil
		}
		return st.snapshot, nil
	}
	if s, ok := p.snapshots[name]; ok {
		return s, nil
	}
	t, ok := p.db.tables[name]
	if !ok || t.collection == nil {
		p.snapshots[name] = nil
		return nil, nil
	}
	s, err := t.collection.Snapshot()
	if err != nil {
		return nil, err
	}
	p.snapshots[name] = s
	return s, nil
}

func (p *fkMutationPlan) txPending(tableName string) map[string]*txMutation {
	if p.tx == nil {
		return nil
	}
	st := p.tx.tables[tableName]
	if st == nil {
		return nil
	}
	return st.pending
}

// effectiveDoc returns the current visible document for (tableName, key)
// observing plan edits -> tx pending overlay -> committed snapshot.
func (p *fkMutationPlan) effectiveDoc(tableName, key string) ([]byte, bool, error) {
	if tableEdits := p.edits[tableName]; tableEdits != nil {
		if ed, ok := tableEdits[key]; ok {
			if ed.remove {
				return nil, false, nil
			}
			return ed.newDoc, true, nil
		}
	}
	if pending := p.txPending(tableName); pending != nil {
		if m, ok := pending[key]; ok {
			if m.remove {
				return nil, false, nil
			}
			return m.document, true, nil
		}
	}
	if p.memory != nil {
		doc := p.memory.tables[tableName].rows.get(key)
		return doc, doc != nil, nil
	}
	snap, err := p.getSnapshot(tableName)
	if err != nil || snap == nil {
		return nil, false, err
	}
	tbl, err := p.getTable(tableName)
	if err != nil {
		return nil, false, err
	}
	raw, found, err := snapshotAppendRawForTable(tbl, snap, nil, []byte(key))
	if err != nil || !found {
		return nil, false, err
	}
	return raw, true, nil
}

func (p *fkMutationPlan) recordEdit(tableName, key string, oldDoc, newDoc []byte, remove, existed bool) {
	tableEdits := p.edits[tableName]
	if tableEdits == nil {
		tableEdits = make(map[string]*fkPlannedEdit)
		p.edits[tableName] = tableEdits
	}
	if _, dirty := p.dirtySet[tableName]; !dirty {
		p.dirtySet[tableName] = struct{}{}
		p.dirtyTables = append(p.dirtyTables, tableName)
	}
	if existing, ok := tableEdits[key]; ok {
		existing.newDoc = newDoc
		existing.remove = remove
		return
	}
	tableEdits[key] = &fkPlannedEdit{
		oldDoc:  oldDoc,
		newDoc:  newDoc,
		remove:  remove,
		existed: existed,
	}
	p.editOrder[tableName] = append(p.editOrder[tableName], key)
}

func (p *fkMutationPlan) isKeyShadowed(tableName, key string) bool {
	if tableEdits := p.edits[tableName]; tableEdits != nil {
		if _, ok := tableEdits[key]; ok {
			return true
		}
	}
	if pending := p.txPending(tableName); pending != nil {
		if _, ok := pending[key]; ok {
			return true
		}
	}
	return false
}

// parentTupleExists checks if parentName currently has a live row whose
// refCols equal rawVals, observing plan edits + tx overlay + snapshot.
func (p *fkMutationPlan) parentTupleExists(parentName string, refCols []string, rawVals [][]byte) (bool, error) {
	parentTable, err := p.getTable(parentName)
	if err != nil {
		return false, err
	}
	isPK, indexName, perm, ok := matchUniqueBacking(parentTable.meta, refCols)
	if !ok {
		return false, fmt.Errorf("%w: referenced table %q has no matching unique constraint", ErrForeignKeyViolation, parentName)
	}
	var keyStack [128]byte
	if isPK {
		keyBytes, ok := appendOrderedTupleFromRaw(keyStack[:0], rawVals, perm)
		if !ok {
			return false, nil
		}
		keyStr := string(keyBytes)
		if p.tx != nil && p.tx.isolation == IsolationSerializable {
			if st := p.tx.tables[parentName]; st != nil {
				p.tx.trackSerializablePointRead(st, keyStr)
			}
		}
		if tableEdits := p.edits[parentName]; tableEdits != nil {
			if ed, found := tableEdits[keyStr]; found {
				return !ed.remove, nil
			}
		}
		if pending := p.txPending(parentName); pending != nil {
			if m, found := pending[keyStr]; found {
				return !m.remove, nil
			}
		}
		if p.memory != nil {
			return p.memory.tables[parentName].rows.contains(keyStr), nil
		}
		snap, err := p.getSnapshot(parentName)
		if err != nil || snap == nil {
			return false, err
		}
		return snapshotContainsKeyForTable(parentTable, snap, keyBytes)
	}

	// UNIQUE index backing.
	if p.tx != nil && p.tx.isolation == IsolationSerializable {
		if st := p.tx.tables[parentName]; st != nil {
			st.serialReadCoarse = true
		}
	}
	targetTuple, ok := appendOrderedTupleFromRaw(keyStack[:0], rawVals, perm)
	if !ok {
		return false, nil
	}
	refPtrs, err := compileFKPointers(refCols)
	if err != nil {
		return false, err
	}
	var docValsBuf [store.MaxIndexColumns][]byte
	var tupleBuf [128]byte

	docMatches := func(doc []byte) (bool, error) {
		vals, hasNull, err := extractFKRawValues(doc, refPtrs, docValsBuf[:0])
		if err != nil || hasNull {
			return false, err
		}
		tk, ok := appendOrderedTupleFromRaw(tupleBuf[:0], vals, perm)
		return ok && bytes.Equal(tk, targetTuple), nil
	}

	// 1. Check plan edits first.
	if tableEdits := p.edits[parentName]; len(tableEdits) > 0 {
		for _, ed := range tableEdits {
			if ed.remove {
				continue
			}
			matched, err := docMatches(ed.newDoc)
			if err != nil {
				return false, err
			}
			if matched {
				return true, nil
			}
		}
	}
	// 2. Check tx pending overlay (excluding keys overridden by plan edits).
	if pending := p.txPending(parentName); len(pending) > 0 {
		tableEdits := p.edits[parentName]
		for k, m := range pending {
			if m.remove {
				continue
			}
			if tableEdits != nil {
				if _, overridden := tableEdits[k]; overridden {
					continue
				}
			}
			matched, err := docMatches(m.document)
			if err != nil {
				return false, err
			}
			if matched {
				return true, nil
			}
		}
	}
	if p.memory != nil {
		parent := p.memory.tables[parentName]
		for k, doc := range parent.rows.all {
			if p.isKeyShadowed(parentName, k) {
				continue
			}
			if found, err := docMatches(doc); err != nil || found {
				return found, err
			}
		}
		return false, nil
	}
	// 3. Probe parent snapshot unique index, skipping shadowed keys.
	snap, err := p.getSnapshot(parentName)
	if err != nil || snap == nil {
		return false, err
	}
	var values [store.MaxIndexColumns]vibejson.Index
	var entries [store.MaxIndexColumns]vibejson.IndexEntry
	probes, err := buildIndexProbesFromRaw(rawVals, perm, &values, &entries)
	if err != nil {
		return false, err
	}
	var workspace durable.IndexWorkspace
	defer workspace.Release()
	masks, err := snap.AppendIndexMasksInto(nil, &workspace, indexName, probes...)
	if err != nil {
		return false, err
	}
	if len(masks) == 0 {
		return false, nil
	}
	hasOverlay := len(p.edits[parentName]) > 0 || len(p.txPending(parentName)) > 0
	if !hasOverlay {
		for _, m := range masks {
			if m.Bits != 0 {
				return true, nil
			}
		}
		return false, nil
	}
	foundUnshadowed := false
	errStop := errors.New("stop")
	scanErr := snap.RangeMasksRaw(masks, func(key, _ []byte) error {
		if !p.isKeyShadowed(parentName, string(key)) {
			foundUnshadowed = true
			return errStop
		}
		return nil
	})
	if scanErr != nil && !errors.Is(scanErr, errStop) {
		return false, scanErr
	}
	return foundUnshadowed, nil
}

// findReferencingChildren returns all live rows in childName whose fk.Columns
// match parentRawVals (using PK or exact index on child if available, else scan),
// observing plan edits + tx overlay + committed snapshot.
func (p *fkMutationPlan) findReferencingChildren(
	ctx context.Context,
	childName string,
	fk foreignKeyMeta,
	parentRawVals [][]byte,
) ([]fkMatchedRow, error) {
	childTable, err := p.getTable(childName)
	if err != nil {
		return nil, err
	}
	childPtrs, err := compileFKPointers(fk.Columns)
	if err != nil {
		return nil, err
	}
	var targetTupleBuf [128]byte
	targetTuple, ok := appendOrderedTupleFromRaw(targetTupleBuf[:0], parentRawVals, nil)
	if !ok {
		return nil, nil
	}

	isPK, indexName, perm, hasIdx := findChildLookupIndex(childTable.meta, fk.Columns)
	if hasIdx && isPK {
		var pkBuf [128]byte
		pkBytes, ok := appendOrderedTupleFromRaw(pkBuf[:0], parentRawVals, perm)
		if !ok {
			return nil, nil
		}
		pkStr := string(pkBytes)
		if p.tx != nil && p.tx.isolation == IsolationSerializable {
			if st := p.tx.tables[childName]; st != nil {
				p.tx.trackSerializablePointRead(st, pkStr)
			}
		}
		doc, present, err := p.effectiveDoc(childName, pkStr)
		if err != nil || !present {
			return nil, err
		}
		return []fkMatchedRow{{key: pkStr, doc: bytes.Clone(doc)}}, nil
	}
	if p.tx != nil && p.tx.isolation == IsolationSerializable {
		if st := p.tx.tables[childName]; st != nil {
			st.serialReadCoarse = true
		}
	}

	var matched []fkMatchedRow
	var rawBuf [store.MaxIndexColumns][]byte
	var tupleBuf [128]byte

	docMatches := func(doc []byte) (bool, error) {
		vals, hasNull, err := extractFKRawValues(doc, childPtrs, rawBuf[:0])
		if err != nil || hasNull {
			return false, err
		}
		tk, ok := appendOrderedTupleFromRaw(tupleBuf[:0], vals, nil)
		return ok && bytes.Equal(tk, targetTuple), nil
	}

	if p.memory != nil {
		matched, err = p.memoryChildren(ctx, childName, fk, targetTuple)
		if err != nil {
			return nil, err
		}
	}
	// 1. Check committed snapshot (via exact index if available, else full scan).
	snap, err := p.getSnapshot(childName)
	if err != nil {
		return nil, err
	}
	if snap != nil {
		if hasIdx && !childTable.isColumnar() {
			var values [store.MaxIndexColumns]vibejson.Index
			var entries [store.MaxIndexColumns]vibejson.IndexEntry
			probes, err := buildIndexProbesFromRaw(parentRawVals, perm, &values, &entries)
			if err != nil {
				return nil, err
			}
			var workspace durable.IndexWorkspace
			defer workspace.Release()
			masks, err := snap.AppendIndexMasksInto(nil, &workspace, indexName, probes...)
			if err != nil {
				return nil, err
			}
			if len(masks) > 0 {
				if err := snap.RangeMasksRaw(masks, func(key, doc []byte) error {
					if err := contextCheckpoint(ctx); err != nil {
						return err
					}
					kStr := string(key)
					if p.isKeyShadowed(childName, kStr) {
						return nil
					}
					matched = append(matched, fkMatchedRow{key: kStr, doc: bytes.Clone(doc)})
					return nil
				}); err != nil {
					return nil, err
				}
			}
		} else {
			maxKeyBytes := durableOptions(childTable).MaxKeyBytes
			if childTable.collection != nil {
				maxKeyBytes = childTable.collection.MaxKeyBytes()
			}
			if err := rangeTableSnapshotRaw(childTable, snap, maxKeyBytes, func(key, doc []byte) error {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
				kStr := string(key)
				if p.isKeyShadowed(childName, kStr) {
					return nil
				}
				ok, err := docMatches(doc)
				if err != nil {
					return err
				}
				if ok {
					matched = append(matched, fkMatchedRow{key: kStr, doc: bytes.Clone(doc)})
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
	}

	// 2. Check tx pending overlay (skipping keys overridden by plan edits).
	if pending := p.txPending(childName); len(pending) > 0 {
		tableEdits := p.edits[childName]
		for k, m := range pending {
			if m.remove {
				continue
			}
			if tableEdits != nil {
				if _, overridden := tableEdits[k]; overridden {
					continue
				}
			}
			ok, err := docMatches(m.document)
			if err != nil {
				return nil, err
			}
			if ok {
				matched = append(matched, fkMatchedRow{key: k, doc: bytes.Clone(m.document)})
			}
		}
	}

	// 3. Check plan edits (e.g. rows inserted/updated earlier in this cascade or statement).
	if tableEdits := p.edits[childName]; len(tableEdits) > 0 {
		for _, k := range p.editOrder[childName] {
			ed := tableEdits[k]
			if ed == nil || ed.remove {
				continue
			}
			ok, err := docMatches(ed.newDoc)
			if err != nil {
				return nil, err
			}
			if ok {
				matched = append(matched, fkMatchedRow{key: k, doc: bytes.Clone(ed.newDoc)})
			}
		}
	}

	return matched, nil
}

// propagateDelete enforces all incoming FKs referencing a deleted parent row.
func (p *fkMutationPlan) propagateDelete(
	ctx context.Context,
	parentName string,
	parentOldDoc []byte,
	depth int,
) error {
	if depth > maxFKCascadeDepth {
		return fmt.Errorf("%w: foreign key cascade depth exceeded maximum (%d)", ErrForeignKeyViolation, maxFKCascadeDepth)
	}
	var refs []referencingFK
	if p.tx != nil && p.tx.ddl != nil {
		refs = p.tx.referencingShadowForeignKeysLocked(parentName)
	} else {
		refs = p.db.referencingForeignKeysLocked(parentName)
	}
	if len(refs) == 0 {
		return nil
	}
	var rawBuf [store.MaxIndexColumns][]byte
	for _, ref := range refs {
		refPtrs, err := compileFKPointers(ref.fk.RefColumns)
		if err != nil {
			return err
		}
		oldVals, hasNull, err := extractFKRawValues(parentOldDoc, refPtrs, rawBuf[:0])
		if err != nil {
			return err
		}
		if hasNull {
			continue
		}
		children, err := p.findReferencingChildren(ctx, ref.childTable, ref.fk, oldVals)
		if err != nil {
			return err
		}
		if len(children) == 0 {
			continue
		}
		switch ref.fk.OnDelete {
		case fkActionNoAction, fkActionRestrict:
			return fkReferencingError(parentName, ref.fk.Name, ref.childTable)
		case fkActionCascade:
			target, err := p.getTable(ref.childTable)
			if err != nil {
				return err
			}
			for _, child := range children {
				// Skip if already deleted in an earlier branch of this cascade.
				old, stillPresent, err := p.effectiveDoc(ref.childTable, child.key)
				if err != nil {
					return err
				} else if !stillPresent {
					continue
				}
				if hasDeleteTriggers(target.meta) {
					if _, err := rewriteTriggerImagesInto(nil, target.meta, nil, old, sqlast.TriggerDelete, 0); err != nil {
						return err
					}
					if err := p.queueCascade(target.meta, sqlast.TriggerDelete, old, nil); err != nil {
						return err
					}
				}
				p.recordEdit(ref.childTable, child.key, old, nil, true, true)
				if err := p.propagateDelete(ctx, ref.childTable, old, depth+1); err != nil {
					return err
				}
			}
		case fkActionSetNull:
			nullVals := make([][]byte, len(ref.fk.Columns))
			for i := range nullVals {
				nullVals[i] = []byte("null")
			}
			if err := p.applyChildColumnUpdatesBatch(ctx, ref.childTable, ref.fk.Columns, []fkChildUpdateGroup{{children: children, newRawVals: nullVals}}, depth+1); err != nil {
				return err
			}
		case fkActionSetDefault:
			childTable, err := p.getTable(ref.childTable)
			if err != nil {
				return err
			}
			limits, err := tableMutationLimits(childTable)
			if err != nil {
				return err
			}
			defVals, err := evaluateForeignKeyColumnDefaults(childTable.meta, ref.fk.Columns, limits.MaxDocumentBytes, p.seqProvider)
			if err != nil {
				return err
			}
			if err := p.applyChildColumnUpdatesBatch(ctx, ref.childTable, ref.fk.Columns, []fkChildUpdateGroup{{children: children, newRawVals: defVals}}, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

type fkRowUpdate struct {
	oldDoc []byte
	newDoc []byte
}

type fkChildUpdateGroup struct {
	children   []fkMatchedRow
	newRawVals [][]byte
}

// propagateUpdateBatch enforces all incoming FKs referencing a batch of updated
// parent rows. Matching happens against the pre-batch child state before any
// child edits from this batch are applied, preventing multi-row key shifts or
// swaps (e.g. u = u + 10 or u1 <-> u2) from re-matching already-cascaded rows.
func (p *fkMutationPlan) propagateUpdateBatch(
	ctx context.Context,
	parentName string,
	updates []fkRowUpdate,
	depth int,
) error {
	if len(updates) == 0 {
		return nil
	}
	if depth > maxFKCascadeDepth {
		return fmt.Errorf("%w: foreign key cascade depth exceeded maximum (%d)", ErrForeignKeyViolation, maxFKCascadeDepth)
	}
	var refs []referencingFK
	if p.tx != nil && p.tx.ddl != nil {
		refs = p.tx.referencingShadowForeignKeysLocked(parentName)
	} else {
		refs = p.db.referencingForeignKeysLocked(parentName)
	}
	if len(refs) == 0 {
		return nil
	}
	var oldBuf [store.MaxIndexColumns][]byte
	var newBuf [store.MaxIndexColumns][]byte
	var oldTupleBuf [128]byte
	var newTupleBuf [128]byte

	for _, ref := range refs {
		refPtrs, err := compileFKPointers(ref.fk.RefColumns)
		if err != nil {
			return err
		}
		var groups []fkChildUpdateGroup
		for i := range updates {
			oldVals, oldNull, err := extractFKRawValues(updates[i].oldDoc, refPtrs, oldBuf[:0])
			if err != nil {
				return err
			}
			if oldNull {
				continue
			}
			newVals, newNull, err := extractFKRawValues(updates[i].newDoc, refPtrs, newBuf[:0])
			if err != nil {
				return err
			}
			oldTuple, okOld := appendOrderedTupleFromRaw(oldTupleBuf[:0], oldVals, nil)
			if !okOld {
				continue
			}
			if !newNull {
				newTuple, okNew := appendOrderedTupleFromRaw(newTupleBuf[:0], newVals, nil)
				if okNew && bytes.Equal(oldTuple, newTuple) {
					// Referenced key did not change!
					continue
				}
			}
			children, err := p.findReferencingChildren(ctx, ref.childTable, ref.fk, oldVals)
			if err != nil {
				return err
			}
			if len(children) == 0 {
				continue
			}
			switch ref.fk.OnUpdate {
			case fkActionRestrict:
				return fkReferencingError(parentName, ref.fk.Name, ref.childTable)
			case fkActionNoAction:
				// Under NO ACTION, a key swap where another parent row now holds
				// oldVals leaves referencing children valid at end of statement.
				stillExists, err := p.parentTupleExists(parentName, ref.fk.RefColumns, oldVals)
				if err != nil {
					return err
				}
				if !stillExists {
					return fkReferencingError(parentName, ref.fk.Name, ref.childTable)
				}
			case fkActionCascade:
				var targetVals [][]byte
				if newNull {
					targetVals = make([][]byte, len(ref.fk.Columns))
					for j := range targetVals {
						targetVals[j] = []byte("null")
					}
				} else {
					targetVals = make([][]byte, len(newVals))
					for j := range newVals {
						targetVals[j] = bytes.Clone(newVals[j])
					}
				}
				groups = append(groups, fkChildUpdateGroup{children: children, newRawVals: targetVals})
			case fkActionSetNull:
				nullVals := make([][]byte, len(ref.fk.Columns))
				for j := range nullVals {
					nullVals[j] = []byte("null")
				}
				groups = append(groups, fkChildUpdateGroup{children: children, newRawVals: nullVals})
			case fkActionSetDefault:
				childTable, err := p.getTable(ref.childTable)
				if err != nil {
					return err
				}
				limits, err := tableMutationLimits(childTable)
				if err != nil {
					return err
				}
				defVals, err := evaluateForeignKeyColumnDefaults(childTable.meta, ref.fk.Columns, limits.MaxDocumentBytes, p.seqProvider)
				if err != nil {
					return err
				}
				groups = append(groups, fkChildUpdateGroup{children: children, newRawVals: defVals})
			}
		}
		if len(groups) > 0 {
			if err := p.applyChildColumnUpdatesBatch(ctx, ref.childTable, ref.fk.Columns, groups, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *fkMutationPlan) applyChildColumnUpdatesBatch(
	ctx context.Context,
	childName string,
	cols []string,
	groups []fkChildUpdateGroup,
	depth int,
) error {
	childTable, err := p.getTable(childName)
	if err != nil {
		return err
	}
	limits, err := tableMutationLimits(childTable)
	if err != nil {
		return err
	}
	type plannedChildWrite struct {
		oldKey  string
		newKey  string
		curDoc  []byte
		patched []byte
	}
	var planned []plannedChildWrite
	seenOld := make(map[string]struct{})
	for _, g := range groups {
		for _, child := range g.children {
			if _, dup := seenOld[child.key]; dup {
				continue
			}
			curDoc, present, err := p.effectiveDoc(childName, child.key)
			if err != nil {
				return err
			}
			if !present {
				continue
			}
			seenOld[child.key] = struct{}{}
			curDocClone := bytes.Clone(curDoc)
			patched, err := patchJSONDocumentFields(curDocClone, cols, g.newRawVals, limits.MaxDocumentBytes)
			if err != nil {
				return err
			}
			if hasTriggerActions(childTable.meta) {
				patched, err = rewriteTriggerImagesInto(nil, childTable.meta, patched, curDocClone, sqlast.TriggerUpdate, limits.MaxDocumentBytes)
				if err != nil {
					return err
				}
			}
			patched, err = applyGeneratedColumns(patched, childTable.meta, limits.MaxDocumentBytes, false)
			if err != nil {
				return err
			}
			if err := validateDocument(childTable.schema, patched, limits.MaxDocumentBytes, &p.insertTape); err != nil {
				return err
			}
			if err := validateAfterBeforeRow(childTable.meta, patched); err != nil {
				return err
			}
			newKey := child.key
			if p.memory == nil || !p.memory.tables[childName].syntheticPK {
				newKey, err = tableDocumentKey(childTable, patched, limits.MaxKeyBytes)
			}
			if err != nil {
				return err
			}
			planned = append(planned, plannedChildWrite{
				oldKey:  child.key,
				newKey:  newKey,
				curDoc:  curDocClone,
				patched: patched,
			})
		}
	}
	if len(planned) == 0 {
		return nil
	}
	// Phase 1: remove all old keys for rows whose primary key changed so that
	// multi-row PK shifts (10->20, 20->30) and swaps (10<->20) do not collide.
	for i := range planned {
		if planned[i].newKey != planned[i].oldKey {
			p.recordEdit(childName, planned[i].oldKey, planned[i].curDoc, nil, true, true)
		}
	}
	// Phase 2: write all updated rows, verifying no PK collision with surviving rows.
	nextUpdates := make([]fkRowUpdate, 0, len(planned))
	for i := range planned {
		w := &planned[i]
		if w.newKey != w.oldKey {
			if _, exists, err := p.effectiveDoc(childName, w.newKey); err != nil {
				return err
			} else if exists {
				return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, w.newKey)
			}
			p.recordEdit(childName, w.newKey, nil, w.patched, false, false)
		} else {
			p.recordEdit(childName, w.oldKey, w.curDoc, w.patched, false, true)
		}
		if hasTriggerActions(childTable.meta) {
			if err := p.queueCascade(childTable.meta, sqlast.TriggerUpdate, w.curDoc, w.patched); err != nil {
				return err
			}
		}
		nextUpdates = append(nextUpdates, fkRowUpdate{oldDoc: w.curDoc, newDoc: w.patched})
	}
	return p.propagateUpdateBatch(ctx, childName, nextUpdates, depth)
}

// validateAllFinalOutgoingFKs checks every non-removed document in the plan
// against its table's outgoing foreign keys (observing the full final plan state).
func (p *fkMutationPlan) validateAllFinalOutgoingFKs(ctx context.Context) error {
	var rawBuf [store.MaxIndexColumns][]byte
	for _, tableName := range p.dirtyTables {
		t, err := p.getTable(tableName)
		if err != nil {
			return err
		}
		if t.meta == nil || len(t.meta.ForeignKeys) == 0 {
			continue
		}
		tableEdits := p.edits[tableName]
		for _, fk := range t.meta.ForeignKeys {
			childPtrs, err := compileFKPointers(fk.Columns)
			if err != nil {
				return err
			}
			for _, key := range p.editOrder[tableName] {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
				ed := tableEdits[key]
				if ed == nil || ed.remove {
					continue
				}
				rawVals, hasNull, err := extractFKRawValues(ed.newDoc, childPtrs, rawBuf[:0])
				if err != nil {
					return err
				}
				if hasNull {
					continue
				}
				exists, err := p.parentTupleExists(fk.RefTable, fk.RefColumns, rawVals)
				if err != nil {
					return err
				}
				if !exists {
					return fkViolationError(tableName, fk.Name, fk.RefTable)
				}
			}
		}
	}
	return nil
}

// validateAllFinalUniqueConstraints checks unique indexes on every dirty table
// in the plan (necessary when cascades update child rows).
func (p *fkMutationPlan) validateAllFinalUniqueConstraints(ctx context.Context) error {
	for _, tableName := range p.dirtyTables {
		t, err := p.getTable(tableName)
		if err != nil {
			return err
		}
		if !tableHasUniqueIndexes(t) {
			continue
		}
		tableEdits := p.edits[tableName]
		if p.tx != nil {
			st := p.tx.tables[tableName]
			staged := make([]stagedTxMutation, 0, len(tableEdits))
			for _, key := range p.editOrder[tableName] {
				ed := tableEdits[key]
				staged = append(staged, stagedTxMutation{
					key: key, document: ed.newDoc, remove: ed.remove,
				})
			}
			if err := validateTransactionUniqueStatement(ctx, st, staged); err != nil {
				return err
			}
		} else {
			snap, err := p.getSnapshot(tableName)
			if err != nil {
				return err
			}
			var postimages []seedDocument
			affected := make([]string, 0, len(tableEdits))
			for _, key := range p.editOrder[tableName] {
				ed := tableEdits[key]
				affected = append(affected, key)
				if !ed.remove {
					postimages = append(postimages, seedDocument{key: key, document: ed.newDoc})
				}
			}
			if len(postimages) > 0 {
				if err := validateUniquePostimages(ctx, t.meta.Indexes, snap, postimages, affected); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// commitAutocommitLocked atomically commits all dirty tables in the plan.
// Must be called with p.db.mu held for writing and p.tx == nil.
func (p *fkMutationPlan) commitAutocommitLocked(ctx context.Context) error {
	if len(p.dirtyTables) == 0 {
		return nil
	}
	if err := p.validateAllFinalOutgoingFKs(ctx); err != nil {
		return err
	}
	if err := p.validateAllFinalUniqueConstraints(ctx); err != nil {
		return err
	}
	// Close read snapshots before committing writes.
	p.close()

	// Ensure all dirty tables with non-empty edits are materialized.
	dirty := make([]string, 0, len(p.dirtyTables))
	for _, name := range p.dirtyTables {
		if len(p.editOrder[name]) == 0 {
			continue
		}
		t := p.db.tables[name]
		if t == nil {
			return fmt.Errorf("%w: %q", ErrTableNotFound, name)
		}
		if t.collection == nil {
			// Check if there are any PUTs; DELETEs on an unmaterialized table are no-ops.
			hasPut := false
			for _, k := range p.editOrder[name] {
				if !p.edits[name][k].remove {
					hasPut = true
					break
				}
			}
			if !hasPut {
				continue
			}
			if _, err := p.db.materializeLocked(name, nil); err != nil {
				return err
			}
		}
		dirty = append(dirty, name)
	}
	if len(dirty) == 0 {
		return nil
	}

	applyColumnarTableEdits := func(name string, t *table) error {
		beforeGen := t.collection.Generation()
		keys := p.editOrder[name]
		tableEdits := p.edits[name]
		var delKeys [][]byte
		var putKeys [][]byte
		var putDocs [][]byte
		for _, k := range keys {
			ed := tableEdits[k]
			if ed.remove {
				if !ed.existed {
					continue
				}
				delKeys = append(delKeys, []byte(k))
			} else {
				putKeys = append(putKeys, []byte(k))
				putDocs = append(putDocs, ed.newDoc)
			}
		}
		var err error
		if len(delKeys) > 0 {
			_, err = t.collection.DeleteColumnarKeys(delKeys)
		}
		if err == nil && len(putKeys) > 0 {
			err = putColumnarDocs(t, putKeys, putDocs)
		}
		if collectionMutationPublished(t.collection, beforeGen, err) {
			t.conflicts.recordKeys(keys)
			p.db.hnswOnFKEditsLocked(name, t, keys, tableEdits)
			p.db.sidecarsOnFKEditsLocked(name, t, keys, tableEdits)
		}
		return mapDurableUniqueConstraintError(err)
	}

	var nonColumnarDirty []string
	for _, name := range dirty {
		t := p.db.tables[name]
		if t.isColumnar() {
			if err := applyColumnarTableEdits(name, t); err != nil {
				return err
			}
		} else {
			nonColumnarDirty = append(nonColumnarDirty, name)
		}
	}
	if len(nonColumnarDirty) == 0 {
		return nil
	}
	dirty = nonColumnarDirty

	if len(dirty) == 1 {
		name := dirty[0]
		t := p.db.tables[name]
		beforeGen := t.collection.Generation()
		keys := p.editOrder[name]
		tableEdits := p.edits[name]
		err := t.collection.Update(func(batch *durable.WriteBatch) error {
			for _, k := range keys {
				ed := tableEdits[k]
				if ed.remove {
					if !ed.existed {
						continue
					}
					if err := batch.Delete([]byte(k)); err != nil {
						return err
					}
				} else {
					if err := batch.Put([]byte(k), ed.newDoc); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if collectionMutationPublished(t.collection, beforeGen, err) {
			t.conflicts.recordKeys(keys)
			p.db.hnswOnFKEditsLocked(name, t, keys, tableEdits)
			p.db.sidecarsOnFKEditsLocked(name, t, keys, tableEdits)
		}
		return mapDurableUniqueConstraintError(err)
	}

	// Multi-table atomic commit via d.txnLog (UpdateTables).
	if p.db.txnLog == nil {
		return errors.New("vibedb: database transaction log is not open")
	}
	members := make([]durable.NamedTable, 0, len(p.db.tables))
	for name, t := range p.db.tables {
		if t.collection == nil {
			continue
		}
		members = append(members, durable.NamedTable{
			Name: name, Table: t.collection,
		})
	}
	slices.SortFunc(members, func(a, b durable.NamedTable) int {
		return strings.Compare(a.Name, b.Name)
	})
	before := make(map[string]uint64, len(dirty))
	for _, name := range dirty {
		before[name] = p.db.tables[name].collection.Generation()
	}
	err := durable.UpdateTables(
		p.db.txnLog, members, p.db.txnLimits,
		func(batch *durable.DatabaseBatch) error {
			for _, name := range dirty {
				wb, batchErr := batch.Table(name)
				if batchErr != nil {
					return batchErr
				}
				tableEdits := p.edits[name]
				for _, k := range p.editOrder[name] {
					ed := tableEdits[k]
					if ed.remove {
						if !ed.existed {
							continue
						}
						if err := wb.Delete([]byte(k)); err != nil {
							return err
						}
					} else {
						if err := wb.Put([]byte(k), ed.newDoc); err != nil {
							return err
						}
					}
				}
			}
			return nil
		},
	)
	for _, name := range dirty {
		t := p.db.tables[name]
		if collectionMutationPublished(t.collection, before[name], err) {
			t.conflicts.recordKeys(p.editOrder[name])
			p.db.hnswOnFKEditsLocked(name, t, p.editOrder[name], p.edits[name])
			p.db.sidecarsOnFKEditsLocked(name, t, p.editOrder[name], p.edits[name])
		}
	}
	return mapDurableUniqueConstraintError(err)
}

// applyToTx validates all constraints and stages every dirty table's edits into
// p.tx.tables atomically (nothing is staged if any check fails).
func (p *fkMutationPlan) applyToTx(ctx context.Context) error {
	if p.tx == nil || len(p.dirtyTables) == 0 {
		return nil
	}
	if err := p.validateAllFinalOutgoingFKs(ctx); err != nil {
		return err
	}
	if err := p.validateAllFinalUniqueConstraints(ctx); err != nil {
		return err
	}
	// Resolve all staged mutations across all dirty tables before mutating any txTable.
	type resolvedTableBatch struct {
		state  *txTable
		staged []stagedTxMutation
	}
	batches := make([]resolvedTableBatch, 0, len(p.dirtyTables))
	for _, name := range p.dirtyTables {
		keys := p.editOrder[name]
		if len(keys) == 0 {
			continue
		}
		if _, err := p.getTable(name); err != nil {
			return err
		}
		st := p.tx.tables[name]
		if st.pending == nil {
			st.pending = make(map[string]*txMutation)
		}
		tableEdits := p.edits[name]
		staged := make([]stagedTxMutation, 0, len(keys))
		for _, k := range keys {
			ed := tableEdits[k]
			staged = append(staged, stagedTxMutation{
				key: k, document: ed.newDoc, remove: ed.remove,
			})
		}
		if err := p.tx.resolveStagedMutationsContext(ctx, st, staged); err != nil {
			return err
		}
		batches = append(batches, resolvedTableBatch{state: st, staged: staged})
	}
	for i := range batches {
		p.tx.applyResolvedMutations(batches[i].state, batches[i].staged)
	}
	return nil
}

// --- Document Patching & Default Evaluation Helpers --------------------------

func evaluateForeignKeyColumnDefaults(
	meta *tableMeta,
	cols []string,
	maxDocumentBytes int,
	seqProvider query.SequenceProvider,
) ([][]byte, error) {
	out := make([][]byte, len(cols))
	for i, colPtr := range cols {
		var defaultSQL string
		if meta != nil && meta.Schema != nil {
			for j := range meta.Schema.Fields {
				if meta.Schema.Fields[j].Path == colPtr {
					defaultSQL = meta.Schema.Fields[j].DefaultSQL
					break
				}
			}
		}
		if defaultSQL == "" {
			out[i] = []byte("null")
			continue
		}
		val, err := evalDefaultExpressionJSON(defaultSQL, maxDocumentBytes, seqProvider)
		if err != nil {
			return nil, fmt.Errorf("vibedb: evaluate DEFAULT for %q: %w", colPtr, err)
		}
		out[i] = val
	}
	return out, nil
}

// patchJSONDocumentFields rewrites top-level fields in doc named by JSON pointers
// paths ("/col") to rawJSONValues (valid JSON scalars or "null").
func patchJSONDocumentFields(
	doc []byte,
	paths []string,
	rawJSONValues [][]byte,
	maxDocumentBytes int,
) ([]byte, error) {
	if len(paths) == 0 {
		return doc, nil
	}
	targets := make(map[string][]byte, len(paths))
	targetOrder := make([]string, 0, len(paths))
	for i, p := range paths {
		key := strings.TrimPrefix(p, "/")
		if key == "" || strings.Contains(key, "/") {
			return nil, fmt.Errorf("vibedb: foreign key action on nested path %q is unsupported", p)
		}
		if _, exists := targets[key]; !exists {
			targetOrder = append(targetOrder, key)
		}
		targets[key] = rawJSONValues[i]
	}

	idx, poolBuf, err := buildPooledJSONIndex(doc)
	if err != nil {
		return nil, fmt.Errorf("vibedb: parse JSON document for foreign key update: %w", err)
	}
	defer releasePooledJSONIndex(poolBuf)

	root := idx.Root()
	iter, isObj := root.ObjectIter()
	if !isObj {
		return nil, errors.New("vibedb: foreign key target document is not a JSON object")
	}

	out := make([]byte, 0, len(doc)+32)
	out = append(out, '{')
	wrote := 0
	replaced := make(map[string]struct{}, len(targets))
	var keyScratch [64]byte

	for {
		kNode, vNode, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		var keyStr string
		if raw, clean := kNode.StringBytes(); clean {
			keyStr = string(raw)
		} else {
			keyText, _, textErr := kNode.AppendText(keyScratch[:0])
			if textErr != nil {
				return nil, textErr
			}
			keyStr = string(keyText)
		}
		if wrote > 0 {
			out = append(out, ',')
		}
		out = appendJSONString(out, keyStr)
		out = append(out, ':')
		if newVal, ok := targets[keyStr]; ok {
			out = append(out, newVal...)
			replaced[keyStr] = struct{}{}
		} else {
			out = append(out, vNode.Bytes()...)
		}
		wrote++
	}
	for _, k := range targetOrder {
		if _, done := replaced[k]; done {
			continue
		}
		if wrote > 0 {
			out = append(out, ',')
		}
		out = appendJSONString(out, k)
		out = append(out, ':')
		out = append(out, targets[k]...)
		wrote++
	}
	out = append(out, '}')
	if maxDocumentBytes > 0 && len(out) > maxDocumentBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

// --- Autocommit DML Integration Helpers --------------------------------------

func (c *conn) commitUpdateWithFKAutocommitLocked(
	ctx context.Context,
	tableName string,
	t *table,
	seeds []seedDocument,
) (bool, error) {
	if len(seeds) == 0 {
		return false, nil
	}
	hasOutgoing := t.meta != nil && len(t.meta.ForeignKeys) > 0
	hasIncoming := c.db.hasReferencingForeignKeysLocked(tableName)
	if !hasOutgoing && !hasIncoming {
		return false, nil
	}
	plan := newFKMutationPlan(c.db, nil, &c.seqSession)
	defer plan.close()

	snap, err := plan.getSnapshot(tableName)
	if err != nil {
		return true, err
	}
	updates := make([]fkRowUpdate, 0, len(seeds))
	for i := range seeds {
		var oldDoc []byte
		if snap != nil {
			raw, found, rErr := snapshotAppendRawForTable(t, snap, nil, []byte(seeds[i].key))
			if rErr != nil {
				return true, rErr
			}
			if found {
				oldDoc = raw
			}
		}
		plan.recordEdit(tableName, seeds[i].key, oldDoc, seeds[i].document, false, oldDoc != nil)
		if oldDoc != nil {
			updates = append(updates, fkRowUpdate{oldDoc: oldDoc, newDoc: seeds[i].document})
		}
	}
	if hasIncoming && len(updates) > 0 {
		if err := plan.propagateUpdateBatch(ctx, tableName, updates, 0); err != nil {
			return true, err
		}
	}
	return true, plan.commitAutocommitLocked(ctx)
}

func (c *conn) commitDeleteWithFKAutocommitLocked(
	ctx context.Context,
	tableName string,
	t *table,
	keys []string,
) (bool, int64, error) {
	if len(keys) == 0 || !c.db.hasReferencingForeignKeysLocked(tableName) {
		return false, 0, nil
	}
	plan := newFKMutationPlan(c.db, nil, &c.seqSession)
	defer plan.close()

	snap, err := plan.getSnapshot(tableName)
	if err != nil {
		return true, 0, err
	}
	if snap == nil {
		return true, 0, nil
	}
	type deletedRow struct {
		key    string
		oldDoc []byte
	}
	deleted := make([]deletedRow, 0, len(keys))
	for _, key := range keys {
		raw, found, rErr := snapshotAppendRawForTable(t, snap, nil, []byte(key))
		if rErr != nil {
			return true, 0, rErr
		}
		if !found {
			continue
		}
		plan.recordEdit(tableName, key, raw, nil, true, true)
		deleted = append(deleted, deletedRow{key: key, oldDoc: raw})
	}
	for i := range deleted {
		if err := plan.propagateDelete(ctx, tableName, deleted[i].oldDoc, 0); err != nil {
			return true, 0, err
		}
	}
	if err := plan.commitAutocommitLocked(ctx); err != nil {
		return true, 0, err
	}
	return true, int64(len(deleted)), nil
}

// commitTxStagedWithFK validates outgoing FKs and propagates incoming FK actions
// for a transaction statement's staged mutations on tableName. When FKs apply,
// it stages all primary + cascaded mutations atomically into t.tables and
// returns handled=true.
func (t *tx) commitTxStagedWithFK(
	ctx context.Context,
	tableName string,
	state *txTable,
	staged []stagedTxMutation, owner *stmt,
) (bool, error) {
	if len(staged) == 0 {
		return false, nil
	}
	hasOutgoing := state.incarnation != nil && state.incarnation.meta != nil && len(state.incarnation.meta.ForeignKeys) > 0
	t.conn.db.mu.RLock()
	var hasIncoming bool
	if t.ddl != nil {
		hasIncoming = t.hasReferencingShadowForeignKeysLocked(tableName)
	} else {
		hasIncoming = t.conn.db.hasReferencingForeignKeysLocked(tableName)
	}
	t.conn.db.mu.RUnlock()
	if !hasOutgoing && !hasIncoming {
		return false, nil
	}

	t.conn.db.mu.RLock()
	defer t.conn.db.mu.RUnlock()

	plan := newFKMutationPlan(t.conn.db, t, &t.conn.seqSession)
	plan.triggerOwner = owner
	defer plan.close()

	var deletedDocs [][]byte
	var updatedRows []fkRowUpdate
	for i := range staged {
		st := &staged[i]
		oldDoc, existed, err := plan.effectiveDoc(tableName, st.key)
		if err != nil {
			return true, err
		}
		if existed {
			oldDoc = bytes.Clone(oldDoc)
		}
		plan.recordEdit(tableName, st.key, oldDoc, st.document, st.remove, existed)
		if oldDoc != nil {
			if st.remove {
				deletedDocs = append(deletedDocs, oldDoc)
			} else {
				updatedRows = append(updatedRows, fkRowUpdate{oldDoc: oldDoc, newDoc: st.document})
			}
		}
	}
	if hasIncoming {
		for _, oldDoc := range deletedDocs {
			if err := plan.propagateDelete(ctx, tableName, oldDoc, 0); err != nil {
				return true, err
			}
		}
		if len(updatedRows) > 0 {
			if err := plan.propagateUpdateBatch(ctx, tableName, updatedRows, 0); err != nil {
				return true, err
			}
		}
	}
	if plan.actions != nil {
		return true, plan.applyTriggeredTx(ctx)
	}
	return true, plan.applyToTx(ctx)
}

// validateForeignKeysAtCommitLocked re-validates all outgoing and incoming FK
// invariants for dirty tables against the live committed database state while
// t.conn.db.mu is exclusively held for commit. This prevents concurrent
// transactions (e.g. concurrent parent DELETE vs child INSERT) from committing
// broken foreign key references under any isolation level.
func (t *tx) validateForeignKeysAtCommitLocked(dirty []commitDirtyTable) error {
	db := t.conn.db
	needsCheck := false
	for i := range dirty {
		tbl := dirty[i].table
		if (tbl.meta != nil && len(tbl.meta.ForeignKeys) > 0) || db.hasReferencingForeignKeysLocked(dirty[i].name) {
			needsCheck = true
			break
		}
	}
	if !needsCheck {
		return nil
	}

	// Build a commit-time plan (tx == nil) observing live committed snapshots
	// overlaid with this transaction's final pending writes across all dirty tables.
	plan := newFKMutationPlan(db, nil, &t.conn.seqSession)
	defer plan.close()

	for i := range dirty {
		name := dirty[i].name
		st := dirty[i].state
		for _, key := range st.order {
			m := st.pending[key]
			if m == nil {
				continue
			}
			plan.recordEdit(name, key, nil, m.document, m.remove, true)
		}
	}

	ctx := context.Background()
	// 1. Validate all outgoing FKs on every dirty table's non-removed rows.
	if err := plan.validateAllFinalOutgoingFKs(ctx); err != nil {
		return err
	}

	// 2. Validate all incoming FKs for every dirty table whose committed rows
	// were deleted or had their referenced key columns modified.
	var oldBuf [store.MaxIndexColumns][]byte
	var newBuf [store.MaxIndexColumns][]byte
	var oldTupleBuf [128]byte
	var newTupleBuf [128]byte

	for i := range dirty {
		parentName := dirty[i].name
		refs := db.referencingForeignKeysLocked(parentName)
		if len(refs) == 0 {
			continue
		}
		snap, err := plan.getSnapshot(parentName)
		if err != nil {
			return err
		}
		if snap == nil {
			continue
		}
		st := dirty[i].state
		for _, key := range st.order {
			m := st.pending[key]
			if m == nil {
				continue
			}
			oldDoc, found, err := snapshotAppendRawForTable(dirty[i].table, snap, nil, []byte(key))
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			for _, ref := range refs {
				refPtrs, err := compileFKPointers(ref.fk.RefColumns)
				if err != nil {
					return err
				}
				oldVals, oldNull, err := extractFKRawValues(oldDoc, refPtrs, oldBuf[:0])
				if err != nil {
					return err
				}
				if oldNull {
					continue
				}
				if !m.remove {
					newVals, newNull, err := extractFKRawValues(m.document, refPtrs, newBuf[:0])
					if err != nil {
						return err
					}
					if !newNull {
						oldTuple, okOld := appendOrderedTupleFromRaw(oldTupleBuf[:0], oldVals, nil)
						newTuple, okNew := appendOrderedTupleFromRaw(newTupleBuf[:0], newVals, nil)
						if okOld && okNew && bytes.Equal(oldTuple, newTuple) {
							continue
						}
					}
				}
				// If another row on parentName now holds oldVals in the post-commit
				// state (e.g. key swap), existing children remain valid.
				stillExists, err := plan.parentTupleExists(parentName, ref.fk.RefColumns, oldVals)
				if err != nil {
					return err
				}
				if stillExists {
					continue
				}
				children, err := plan.findReferencingChildren(ctx, ref.childTable, ref.fk, oldVals)
				if err != nil {
					return err
				}
				if len(children) > 0 {
					return fkReferencingError(parentName, ref.fk.Name, ref.childTable)
				}
			}
		}
	}
	return nil
}
