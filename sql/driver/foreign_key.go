package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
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
	var seenCols bytemap.Set
	useSeenCols := len(def.Columns) > 4
	if useSeenCols {
		seenCols.Reserve(len(def.Columns))
	}
	for i, p := range def.Columns {
		if p == nil {
			return foreignKeyMeta{}, fmt.Errorf("%w: invalid foreign key column", ErrInvalidForeignKey)
		}
		ptr := string(p.AppendPointer(nil))
		if useSeenCols {
			if !seenCols.AddString(ptr) {
				return foreignKeyMeta{}, fmt.Errorf("%w: duplicate column %q in foreign key", ErrInvalidForeignKey, ptr)
			}
		} else {
			for j := range i {
				if cols[j] == ptr {
					return foreignKeyMeta{}, fmt.Errorf("%w: duplicate column %q in foreign key", ErrInvalidForeignKey, ptr)
				}
			}
		}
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
		var seenRef bytemap.Set
		useSeenRef := len(def.RefColumns) > 4
		if useSeenRef {
			seenRef.Reserve(len(def.RefColumns))
		}
		for i, p := range def.RefColumns {
			if p == nil {
				return foreignKeyMeta{}, fmt.Errorf("%w: invalid referenced column", ErrInvalidForeignKey)
			}
			ptr := string(p.AppendPointer(nil))
			if useSeenRef {
				if !seenRef.AddString(ptr) {
					return foreignKeyMeta{}, fmt.Errorf("%w: duplicate referenced column %q", ErrInvalidForeignKey, ptr)
				}
			} else {
				for j := range i {
					if refCols[j] == ptr {
						return foreignKeyMeta{}, fmt.Errorf("%w: duplicate referenced column %q", ErrInvalidForeignKey, ptr)
					}
				}
			}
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
	var child, constraint string
	for name, t := range d.tables {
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
type sota6SnapCache struct {
	inline        [8]sota6SnapEntry
	n             int
	overflowIdx   *bytemap.Table[uint32]
	overflowSnaps []*durable.Snapshot
}

type sota6SnapEntry struct {
	name string
	snap *durable.Snapshot
}

func (c *sota6SnapCache) lookup(name string) (*durable.Snapshot, bool) {
	for i := range c.n {
		if c.inline[i].name == name {
			return c.inline[i].snap, true
		}
	}
	if c.overflowIdx != nil {
		if idx, ok := c.overflowIdx.GetString(name); ok {
			return c.overflowSnaps[idx], true
		}
	}
	return nil, false
}

func (c *sota6SnapCache) set(name string, snap *durable.Snapshot) {
	if c.n < len(c.inline) {
		c.inline[c.n] = sota6SnapEntry{name: name, snap: snap}
		c.n++
		return
	}
	if c.overflowIdx == nil {
		c.overflowIdx = bytemap.NewTable[uint32](8)
	}
	if idx, ok := c.overflowIdx.GetString(name); ok {
		c.overflowSnaps[idx] = snap
		return
	}
	idx := uint32(len(c.overflowSnaps))
	c.overflowSnaps = append(c.overflowSnaps, snap)
	c.overflowIdx.PutString(name, idx)
}

func (c *sota6SnapCache) close() {
	for i := range c.n {
		if s := c.inline[i].snap; s != nil {
			_ = s.Close()
		}
		c.inline[i] = sota6SnapEntry{}
	}
	c.n = 0
	for i, s := range c.overflowSnaps {
		if s != nil {
			_ = s.Close()
		}
		c.overflowSnaps[i] = nil
	}
	c.overflowSnaps = c.overflowSnaps[:0]
	if c.overflowIdx != nil {
		c.overflowIdx.Reset()
	}
}

type sota6SeenStrings struct {
	inline   [16]string
	n        int
	overflow *bytemap.Set
}

func (s *sota6SeenStrings) has(key string) bool {
	for i := range s.n {
		if s.inline[i] == key {
			return true
		}
	}
	if s.overflow != nil {
		return s.overflow.HasString(key)
	}
	return false
}

func (s *sota6SeenStrings) add(key string) bool {
	if s.has(key) {
		return false
	}
	if s.n < len(s.inline) {
		s.inline[s.n] = key
		s.n++
		return true
	}
	if s.overflow == nil {
		s.overflow = bytemap.NewSet(16)
	}
	s.overflow.AddString(key)
	return true
}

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
	var snaps sota6SnapCache
	defer snaps.close()
	getSnap := func(name string) (*durable.Snapshot, error) {
		if s, ok := snaps.lookup(name); ok {
			return s, nil
		}
		pt := d.tables[name]
		if pt == nil || pt.collection == nil {
			snaps.set(name, nil)
			return nil, nil
		}
		s := new(durable.Snapshot)
		if err := pt.collection.SnapshotLatestInto(s); err != nil {
			return nil, err
		}
		snaps.set(name, s)
		return s, nil
	}

	var selfSeedKeys *bytemap.Set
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
		var selfUniqueTuples *bytemap.Set
		if isSelf {
			if isPK {
				if selfSeedKeys == nil {
					selfSeedKeys = bytemap.NewSet(len(seeds))
					for i := range seeds {
						selfSeedKeys.AddString(seeds[i].key)
					}
				}
			} else {
				refPtrs, err := compileFKPointers(fk.RefColumns)
				if err != nil {
					return err
				}
				selfUniqueTuples = bytemap.NewSet(len(seeds))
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
						selfUniqueTuples.Add(tk)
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
				if isSelf && selfSeedKeys.Has(keyBytes) {
					continue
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
						if selfUniqueTuples.Has(tk) {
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
	stored  bool // the transaction already holds newDoc
}

type fkMatchedRow struct {
	keyOff uint32
	keyLen uint32
	doc    []byte
}

// fkMutationPlan stages a primary mutation and all recursively cascaded
// referential actions (CASCADE / SET NULL / SET DEFAULT) across one or more
// tables in memory, validates all constraints, and then commits atomically
// (via single-table Update, multi-table durable.UpdateTables, or tx staging).
type fkMutationPlan struct {
	// Only the single-parent autocommit path can publish in place. All
	// snapshots, trigger OLD consumers and multi-row stages retain COW.
	privatePoint bool
	triggerOwner *stmt
	memoryConn   *conn
	actions      *cascadeActions
	memory       *tempCatalog
	db           *database
	tx           *tx // nil in autocommit
	env          ExprEnv
	// commitWrites, at commit (tx nil), holds the committing transaction's
	// final write sets, which overlay the live store like a tx's pending
	// writes do.
	commitWritesInline [4]sota6CommitWrite
	commitWritesN      int
	commitWrites       map[string]*txWriteSet
	tables             []fkTablePlan
	tableIdx           map[string]int // lazily created when len(tables) > fkTableIndexThreshold
	scratch            fkPlanScratch
	insertTape         []vibejson.IndexEntry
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
		if p.tx.isolation == IsolationReadCommitted {
			// Read-only FK lookup (e.g. checkParents under db.mu.RLock):
			// never mutate p.tx.tables or call conflicts.begin() without db.mu.Lock().
			if cur := p.db.tables[name]; cur != nil && cur == layout.incarnation {
				return cur, nil
			}
			return nil, fmt.Errorf("%w: table %q was dropped or replaced during a READ COMMITTED transaction", ErrTransactionConflict, name)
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

type sota6CommitWrite struct {
	name   string
	writes *txWriteSet
}

func (p *fkMutationPlan) txPending(tableName string) *txWriteSet {
	if p.tx == nil {
		for i := range p.commitWritesN {
			if p.commitWritesInline[i].name == tableName {
				return p.commitWritesInline[i].writes
			}
		}
		if p.commitWrites != nil {
			return p.commitWrites[tableName]
		}
		return nil
	}
	st := p.tx.tables[tableName]
	if st == nil {
		return nil
	}
	return &st.writes
}

func (p *fkMutationPlan) txPendingCount(tableName string) int {
	if pending := p.txPending(tableName); pending != nil {
		return pending.count()
	}
	return 0
}

// effectiveDoc returns the current visible document for (tableName, key)
// observing plan edits -> tx pending overlay -> committed snapshot.
func (p *fkMutationPlan) effectiveDoc(tableName, key string) ([]byte, bool, error) {
	if tp := p.tablePlan(tableName); tp != nil {
		if idx := tp.findEditString(key); idx >= 0 {
			ed := &tp.edits[idx]
			if ed.remove {
				return nil, false, nil
			}
			return ed.newDoc, true, nil
		}
	}
	if pending := p.txPending(tableName); pending != nil {
		if m, ok := pending.get(key); ok {
			if m.remove {
				return nil, false, nil
			}
			return m.document(), true, nil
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
	raw, found, err := snapshotAppendRawForTable(tbl, snap, nil, byteview.Bytes(key))
	if err != nil || !found {
		return nil, false, err
	}
	return raw, true, nil
}

func (p *fkMutationPlan) recordEdit(tableName, key string, oldDoc, newDoc []byte, remove, existed bool) {
	tp := p.ensureTablePlan(tableName)
	tp.upsertEdit(byteview.Bytes(key), oldDoc, newDoc, remove, existed, false)
}

func (p *fkMutationPlan) recordEditBytes(tableName string, key, oldDoc, newDoc []byte, remove, existed bool) {
	tp := p.ensureTablePlan(tableName)
	tp.upsertEdit(key, oldDoc, newDoc, remove, existed, false)
}

func (p *fkMutationPlan) recordStoredEdit(tableName, key string, oldDoc, newDoc []byte, remove, existed bool) {
	tp := p.ensureTablePlan(tableName)
	tp.upsertEdit(byteview.Bytes(key), oldDoc, newDoc, remove, existed, true)
}

func (p *fkMutationPlan) isKeyShadowed(tableName, key string) bool {
	if tp := p.tablePlan(tableName); tp != nil {
		if tp.findEditString(key) >= 0 {
			return true
		}
	}
	if pending := p.txPending(tableName); pending != nil {
		if pending.has(key) {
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
		keyStr := byteview.String(keyBytes)
		if p.tx != nil && p.tx.isolation == IsolationSerializable {
			if st := p.tx.tables[parentName]; st != nil {
				p.tx.trackSerializablePointRead(st, keyStr)
			}
		}
		if tp := p.tablePlan(parentName); tp != nil {
			if idx := tp.findEdit(keyBytes); idx >= 0 {
				return !tp.edits[idx].remove, nil
			}
		}
		if pending := p.txPending(parentName); pending != nil {
			if m, found := pending.get(keyStr); found {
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
	refPtrs, err := p.pointers(refCols)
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
	parentPlan := p.tablePlan(parentName)
	if parentPlan != nil && len(parentPlan.edits) > 0 {
		for i := range parentPlan.edits {
			ed := &parentPlan.edits[i]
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
	if pending := p.txPending(parentName); pending != nil && pending.count() > 0 {
		for wi := range pending.count() {
			k, m := pending.at(wi)
			if m.remove {
				continue
			}
			if parentPlan != nil && parentPlan.findEditString(k) >= 0 {
				continue
			}
			matched, err := docMatches(m.document())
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
	hasOverlay := p.tableEditsLen(parentName) > 0 || p.txPendingCount(parentName) > 0
	if !hasOverlay {
		for _, m := range masks {
			if m.Bits != 0 {
				return true, nil
			}
		}
		return false, nil
	}
	foundUnshadowed := false
	scanErr := snap.RangeMasksRaw(masks, func(key, _ []byte) error {
		if !p.isKeyShadowed(parentName, byteview.String(key)) {
			foundUnshadowed = true
			return errFKMatch
		}
		return nil
	})
	if scanErr != nil && !errors.Is(scanErr, errFKMatch) {
		return false, scanErr
	}
	return foundUnshadowed, nil
}

var errFKMatch = errors.New("foreign key match")

// Only rewriting actions need owned child images. Choose the policy for the
// current operation, even when ON DELETE and ON UPDATE differ.
func (p *fkMutationPlan) childrenForAction(ctx context.Context, ref referencingFK, vals [][]byte, action string) ([]fkMatchedRow, bool, error) {
	existsOnly := action == fkActionNoAction || action == fkActionRestrict
	rows, err := p.scanReferencingChildren(ctx, ref.childTable, ref.fk, vals, existsOnly)
	if err == errFKMatch {
		return nil, true, nil
	}
	return rows, len(rows) > 0, err
}

// scanReferencingChildren searches live rows in childName whose fk.Columns
// match parentRawVals (using PK or exact index on child if available, else scan),
// observing plan edits + tx overlay + committed snapshot.
func (p *fkMutationPlan) scanReferencingChildren(
	ctx context.Context,
	childName string,
	fk foreignKeyMeta,
	parentRawVals [][]byte,
	existsOnly bool,
) ([]fkMatchedRow, error) {
	childTable, err := p.getTable(childName)
	if err != nil {
		return nil, err
	}
	childPtrs, err := p.pointers(fk.Columns)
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
		pkStr := byteview.String(pkBytes)
		if p.tx != nil && p.tx.isolation == IsolationSerializable {
			if st := p.tx.tables[childName]; st != nil {
				p.tx.trackSerializablePointRead(st, pkStr)
			}
		}
		doc, present, err := p.effectiveDoc(childName, pkStr)
		if err != nil || !present {
			return nil, err
		}
		if existsOnly {
			return nil, errFKMatch
		}
		start := len(p.scratch.children)
		p.scratch.children = p.appendMatchRow(p.scratch.children, pkBytes, bytes.Clone(doc))
		return p.scratch.children[start:len(p.scratch.children):len(p.scratch.children)], nil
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
		matched, err = p.memoryChildren(ctx, childName, fk, targetTuple, existsOnly)
		if err != nil {
			return nil, err
		}
	}
	// 1. Check committed snapshot (via exact index if available, else full scan).
	snap, err := p.getSnapshot(childName)
	if err != nil {
		return nil, err
	}
	var vrt *durable.TypedTupleSchema
	if childTable.collection != nil {
		vrt = childTable.collection.TypedTupleSchema()
	}
	var vrtBuf []byte
	visitRow := func(key, doc []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		if p.isKeyShadowed(childName, byteview.String(key)) {
			return nil
		}
		if vrt != nil && durable.IsTypedTuple(doc) {
			var derr error
			vrtBuf, derr = durable.AppendVRT1AsCanonicalJSON(vrtBuf[:0], vrt, doc)
			if derr != nil {
				return derr
			}
			doc = vrtBuf
		}
		if !hasIdx {
			ok, err := docMatches(doc)
			if !ok || err != nil {
				return err
			}
		}
		if existsOnly {
			return errFKMatch
		}
		matched = p.appendMatchRow(matched, key, bytes.Clone(doc))
		return nil
	}
	if snap != nil {
		if childTable.isColumnar() {
			err := p.scanColumnarFKChildren(ctx, childName, childTable, snap, fk, parentRawVals, docMatches, existsOnly, &matched)
			if err != nil {
				return nil, err
			}
		} else if hasIdx {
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
				if err := snap.RangeMasksRaw(masks, visitRow); err != nil {
					return nil, err
				}
			}
		} else if err := rangeTableSnapshotRaw(childTable, snap, 0, visitRow); err != nil {
			return nil, err
		}
	}

	// 2. Check tx pending overlay (skipping keys overridden by plan edits).
	childPlan := p.tablePlan(childName)
	if pending := p.txPending(childName); pending != nil && pending.count() > 0 {
		for wi := range pending.count() {
			k, m := pending.at(wi)
			if m.remove {
				continue
			}
			if childPlan != nil && childPlan.findEditString(k) >= 0 {
				continue
			}
			ok, err := docMatches(m.document())
			if err != nil {
				return nil, err
			}
			if ok {
				if existsOnly {
					return nil, errFKMatch
				}
				matched = p.appendMatchRow(matched, byteview.Bytes(k), bytes.Clone(m.document()))
			}
		}
	}

	// 3. Check plan edits (e.g. rows inserted/updated earlier in this cascade or statement).
	if childPlan != nil && len(childPlan.edits) > 0 {
		for i := range childPlan.edits {
			ed := &childPlan.edits[i]
			if ed.remove {
				continue
			}
			ok, err := docMatches(ed.newDoc)
			if err != nil {
				return nil, err
			}
			if ok {
				if existsOnly {
					return nil, errFKMatch
				}
				matched = p.appendMatchRow(matched, childPlan.Key(i), bytes.Clone(ed.newDoc))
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
		var first [1]referencingFK
		refs = p.db.appendReferencingFKs(first[:0], parentName)
	}
	if len(refs) == 0 {
		return nil
	}
	var rawBuf [store.MaxIndexColumns][]byte
	for _, ref := range refs {
		refPtrs, err := p.pointers(ref.fk.RefColumns)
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
		children, found, err := p.childrenForAction(ctx, ref, oldVals, ref.fk.OnDelete)
		if err != nil {
			return err
		}
		if !found {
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
				// The match already owns the visible image. Only an earlier
				// branch of this cascade can have changed it since the scan.
				childKey := p.matchKeyBytes(child)
				old := child.doc
				if tp := p.tablePlan(ref.childTable); tp != nil {
					if idx := tp.findEdit(childKey); idx >= 0 {
						edit := &tp.edits[idx]
						if edit.remove {
							continue
						}
						old = edit.newDoc
					}
				}
				if hasDeleteTriggers(target.meta) {
					if _, err := rewriteTriggerImagesInto(nil, target.meta, nil, old, sqlast.TriggerDelete, 0); err != nil {
						return err
					}
					if err := p.queueCascade(target.meta, sqlast.TriggerDelete, old, nil); err != nil {
						return err
					}
				}
				p.recordEditBytes(ref.childTable, childKey, old, nil, true, true)
				if err := p.propagateDelete(ctx, ref.childTable, old, depth+1); err != nil {
					return err
				}
			}
		case fkActionSetNull:
			var nullBuf [store.MaxIndexColumns][]byte
			nullVals := fkNullValues(&nullBuf, len(ref.fk.Columns))
			if err := p.applyChildColumnUpdatesBatch(ctx, ref.childTable, ref.fk.Columns, []fkChildUpdateGroup{{children: children, newRawVals: nullVals}}, depth+1); err != nil {
				return err
			}
		case fkActionSetDefault:
			childTable, err := p.getTable(ref.childTable)
			if err != nil {
				return err
			}
			limits, err := p.childLimits(childTable)
			if err != nil {
				return err
			}
			defVals, err := evaluateForeignKeyColumnDefaults(childTable.meta, ref.fk.Columns, limits.MaxDocumentBytes, p.env)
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
		var first [1]referencingFK
		refs = p.db.appendReferencingFKs(first[:0], parentName)
	}
	if len(refs) == 0 {
		return nil
	}
	var oldBuf [store.MaxIndexColumns][]byte
	var newBuf [store.MaxIndexColumns][]byte
	var oldTupleBuf [128]byte
	var newTupleBuf [128]byte

	for _, ref := range refs {
		refPtrs, err := p.pointers(ref.fk.RefColumns)
		if err != nil {
			return err
		}
		var firstGroup [1]fkChildUpdateGroup
		groups := firstGroup[:0]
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
			children, found, err := p.childrenForAction(ctx, ref, oldVals, ref.fk.OnUpdate)
			if err != nil {
				return err
			}
			if !found {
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
					var nullBuf [store.MaxIndexColumns][]byte
					targetVals = fkNullValues(&nullBuf, len(ref.fk.Columns))
				} else {
					if depth == 0 && len(updates) == 1 && len(newVals) <= len(p.scratch.single) {
						// Child planning consumes the values before the next top-level reference.
						targetVals = append(p.scratch.single[:0], newVals...)
					} else {
						targetVals = slices.Clone(newVals)
					}
				}
				groups = append(groups, fkChildUpdateGroup{children: children, newRawVals: targetVals})
			case fkActionSetNull:
				var nullBuf [store.MaxIndexColumns][]byte
				nullVals := fkNullValues(&nullBuf, len(ref.fk.Columns))
				groups = append(groups, fkChildUpdateGroup{children: children, newRawVals: nullVals})
			case fkActionSetDefault:
				childTable, err := p.getTable(ref.childTable)
				if err != nil {
					return err
				}
				limits, err := p.childLimits(childTable)
				if err != nil {
					return err
				}
				defVals, err := evaluateForeignKeyColumnDefaults(childTable.meta, ref.fk.Columns, limits.MaxDocumentBytes, p.env)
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
	limits, err := p.childLimits(childTable)
	if err != nil {
		return err
	}
	type plannedChildWrite struct {
		oldKeyOff uint32
		oldKeyLen uint32
		newKeyOff uint32
		newKeyLen uint32
		changed   bool
		curDoc    []byte
		patched   []byte
	}
	var firstWrites [4]plannedChildWrite
	planned := firstWrites[:0]
	var seenOld sota6SeenTuples
	defer func() {
		if seenOld.overflow != nil {
			seenOld.overflow = nil
		}
	}()
	for _, g := range groups {
		for _, child := range g.children {
			childKey := p.matchKeyBytes(child)
			if seenOld.has(childKey) {
				continue
			}
			curDoc, present, err := p.effectiveDoc(childName, byteview.String(childKey))
			if err != nil {
				return err
			}
			if !present {
				continue
			}
			seenOld.add(childKey)
			slot := -1
			var oldBuf, patchBuf, rewriteBuf []byte
			if p.memory != nil && p.scratch.ndocs < len(p.scratch.docs) {
				slot = p.scratch.ndocs
				p.scratch.ndocs++
				d := &p.scratch.docs[slot]
				oldBuf, patchBuf, rewriteBuf = d.old[:0], d.patch[:0], d.rewrite[:0]
			}
			curDocClone := append(oldBuf, curDoc...)
			patched, err := patchJSONDocumentFieldsInto(patchBuf, curDocClone, cols, g.newRawVals, limits.MaxDocumentBytes)
			if err != nil {
				return err
			}
			if slot >= 0 {
				d := &p.scratch.docs[slot]
				d.old, d.patch = curDocClone, patched
			}
			if hasTriggerActions(childTable.meta) {
				before := patched
				patched, err = rewriteTriggerImagesInto(rewriteBuf, childTable.meta, patched, curDocClone, sqlast.TriggerUpdate, limits.MaxDocumentBytes)
				if slot >= 0 && len(patched) > 0 && &patched[0] != &before[0] {
					p.scratch.docs[slot].rewrite = patched
				}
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
			if err := validateAfterBeforeRow(childTable.meta, patched, p.env.Clock); err != nil {
				return err
			}
			var newKeyOff, newKeyLen uint32
			changed := false
			if p.memory == nil || !p.memory.tables[childName].syntheticPK {
				if len(childTable.primaries) <= 1 {
					var keyBuf [128]byte
					keyBytes, _, keyErr := appendDocumentKey(keyBuf[:0], patched, childTable.meta.PrimaryKey, childTable.primary, limits.MaxKeyBytes)
					if keyErr != nil {
						return keyErr
					}
					if !bytes.Equal(keyBytes, childKey) {
						changed = true
						newKeyOff = uint32(len(p.scratch.matchKeys))
						newKeyLen = uint32(len(keyBytes))
						p.scratch.matchKeys = append(p.scratch.matchKeys, keyBytes...)
					}
				} else {
					keyStr, keyErr := tableDocumentKey(childTable, patched, limits.MaxKeyBytes)
					if keyErr != nil {
						return keyErr
					}
					if keyStr != byteview.String(childKey) {
						changed = true
						newKeyOff = uint32(len(p.scratch.matchKeys))
						newKeyLen = uint32(len(keyStr))
						p.scratch.matchKeys = append(p.scratch.matchKeys, keyStr...)
					}
				}
			}
			planned = append(planned, plannedChildWrite{
				oldKeyOff: child.keyOff,
				oldKeyLen: child.keyLen,
				newKeyOff: newKeyOff,
				newKeyLen: newKeyLen,
				changed:   changed,
				curDoc:    curDocClone,
				patched:   patched,
			})
		}
	}
	if len(planned) == 0 {
		return nil
	}
	// Phase 1: remove all old keys for rows whose primary key changed so that
	// multi-row PK shifts (10->20, 20->30) and swaps (10<->20) do not collide.
	for i := range planned {
		if planned[i].changed {
			oldKey := p.scratch.matchKeys[planned[i].oldKeyOff : planned[i].oldKeyOff+planned[i].oldKeyLen]
			p.recordEditBytes(childName, oldKey, planned[i].curDoc, nil, true, true)
		}
	}
	// Phase 2: write all updated rows, verifying no PK collision with surviving rows.
	var firstUpdates [4]fkRowUpdate
	nextUpdates := firstUpdates[:0]
	for i := range planned {
		w := &planned[i]
		if w.changed {
			newKey := p.scratch.matchKeys[w.newKeyOff : w.newKeyOff+w.newKeyLen]
			if _, exists, err := p.effectiveDoc(childName, byteview.String(newKey)); err != nil {
				return err
			} else if exists {
				return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(newKey))
			}
			p.recordEditBytes(childName, newKey, nil, w.patched, false, false)
		} else {
			oldKey := p.scratch.matchKeys[w.oldKeyOff : w.oldKeyOff+w.oldKeyLen]
			p.recordEditBytes(childName, oldKey, w.curDoc, w.patched, false, true)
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

func fkNullValues(buf *[store.MaxIndexColumns][]byte, n int) [][]byte {
	if n <= len(buf) {
		for i := range n {
			buf[i] = jsonNullBytes
		}
		return buf[:n]
	}
	out := make([][]byte, n)
	for i := range out {
		out[i] = jsonNullBytes
	}
	return out
}

// validateAllFinalOutgoingFKs checks every non-removed document in the plan
// against its table's outgoing foreign keys (observing the full final plan state).
func (p *fkMutationPlan) validateAllFinalOutgoingFKs(ctx context.Context) error {
	var rawBuf [store.MaxIndexColumns][]byte
	for ti := range p.tables {
		if len(p.tables[ti].edits) == 0 {
			continue
		}
		tableName := p.tables[ti].name
		t, err := p.getTable(tableName)
		if err != nil {
			return err
		}
		if t.meta == nil || len(t.meta.ForeignKeys) == 0 {
			continue
		}
		for _, fk := range t.meta.ForeignKeys {
			childPtrs, err := p.pointers(fk.Columns)
			if err != nil {
				return err
			}
			for ei := range p.tables[ti].edits {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
				ed := &p.tables[ti].edits[ei]
				if ed.remove {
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
	var stagedBuf [8]stagedTxMutation
	var postBuf [8]seedDocument
	var affBuf [8]string
	for ti := range p.tables {
		if len(p.tables[ti].edits) == 0 {
			continue
		}
		tableName := p.tables[ti].name
		t, err := p.getTable(tableName)
		if err != nil {
			return err
		}
		if !tableHasUniqueIndexes(t) {
			continue
		}
		tp := &p.tables[ti]
		if p.tx != nil {
			st := p.tx.tables[tableName]
			staged := stagedBuf[:0]
			if len(tp.edits) > len(stagedBuf) {
				staged = make([]stagedTxMutation, 0, len(tp.edits))
			}
			for ei := range tp.edits {
				ed := &tp.edits[ei]
				staged = append(staged, stagedTxMutation{
					key: tp.KeyString(ei), document: ed.newDoc, remove: ed.remove,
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
			tp = &p.tables[ti]
			postimages := postBuf[:0]
			affected := affBuf[:0]
			if len(tp.edits) > len(affBuf) {
				affected = make([]string, 0, len(tp.edits))
				postimages = make([]seedDocument, 0, len(tp.edits))
			}
			for ei := range tp.edits {
				ed := &tp.edits[ei]
				k := tp.KeyString(ei)
				affected = append(affected, k)
				if !ed.remove {
					postimages = append(postimages, seedDocument{key: k, document: ed.newDoc})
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

// applyToTx validates all constraints and stages every dirty table's edits into
// p.tx.tables atomically (nothing is staged if any check fails).
func (p *fkMutationPlan) applyToTx(ctx context.Context) error {
	if p.tx == nil || !p.hasDirtyTables() {
		return nil
	}
	// Ensure every dirty target table is materialized in p.tx.tables under
	// db.mu.Lock() before validation or staging (callers hold db.mu.RLock()).
	needsMat := false
	for ti := range p.tables {
		if len(p.tables[ti].edits) > 0 && p.tx.tables[p.tables[ti].name] == nil {
			needsMat = true
			break
		}
	}
	if needsMat {
		p.db.mu.RUnlock()
		p.db.mu.Lock()
		p.db.drainPendingConflictsLocked()
		var matErr error
		for ti := range p.tables {
			if len(p.tables[ti].edits) == 0 {
				continue
			}
			name := p.tables[ti].name
			if p.tx.tables[name] != nil {
				continue
			}
			layout, ok := p.tx.tableLayoutAtBegin(name)
			if !ok {
				matErr = fmt.Errorf("%w: %q", ErrTableNotFound, name)
				break
			}
			if err := p.tx.materializeTable(ctx, name, layout, true); err != nil {
				matErr = err
				break
			}
			if st := p.tx.tables[name]; st != nil {
				if st.conflicts != nil {
					st.conflictRevision = st.conflicts.begin()
					st.statementRevision = st.conflictRevision
				}
				p.tx.attachTableToSavepoints(st)
			}
		}
		p.db.mu.Unlock()
		p.db.mu.RLock()
		if matErr != nil {
			return matErr
		}
	}
	if err := p.validateAllFinalOutgoingFKs(ctx); err != nil {
		return err
	}
	if err := p.validateAllFinalUniqueConstraints(ctx); err != nil {
		return err
	}
	// Resolve all staged mutations across all dirty tables before mutating any txTable.
	type resolvedTableBatch struct {
		state      *txTable
		start, end int
	}
	var batchBuf [4]resolvedTableBatch
	batches := batchBuf[:0]
	var stagedBuf [8]stagedTxMutation
	stagedAll := stagedBuf[:0]
	for ti := range p.tables {
		if len(p.tables[ti].edits) == 0 {
			continue
		}
		name := p.tables[ti].name
		if _, err := p.getTable(name); err != nil {
			return err
		}
		st := p.tx.tables[name]
		tp := &p.tables[ti]
		start := len(stagedAll)
		for ei := range tp.edits {
			if ed := &tp.edits[ei]; !ed.stored {
				stagedAll = append(stagedAll, stagedTxMutation{
					key: tp.KeyString(ei), document: ed.newDoc, remove: ed.remove,
				})
			}
		}
		end := len(stagedAll)
		if err := p.tx.resolveStagedMutationsContext(ctx, st, stagedAll[start:end]); err != nil {
			return err
		}
		batches = append(batches, resolvedTableBatch{state: st, start: start, end: end})
	}
	for i := range batches {
		b := &batches[i]
		if err := p.tx.applyResolvedMutations(b.state, stagedAll[b.start:b.end]); err != nil {
			return err
		}
	}
	return nil
}

// --- Document Patching & Default Evaluation Helpers --------------------------

func evaluateForeignKeyColumnDefaults(
	meta *tableMeta,
	cols []string,
	maxDocumentBytes int,
	env ExprEnv,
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
		val, err := evalDefaultExpressionJSON(defaultSQL, maxDocumentBytes, env)
		if err != nil {
			return nil, fmt.Errorf("vibedb: evaluate DEFAULT for %q: %w", colPtr, err)
		}
		out[i] = val
	}
	return out, nil
}

// patchJSONDocumentFieldsInto rewrites top-level fields in doc named by JSON pointers
// paths ("/col") to rawJSONValues (valid JSON scalars or "null").
func patchJSONDocumentFieldsInto(dst []byte,
	doc []byte,
	paths []string,
	rawJSONValues [][]byte,
	maxDocumentBytes int,
) ([]byte, error) {
	if len(paths) == 0 {
		return doc, nil
	}
	var first [4]jsonObjectPatch
	patches := first[:0]
	for i, path := range paths {
		key := strings.TrimPrefix(path, "/")
		if key == "" || strings.Contains(key, "/") {
			return nil, fmt.Errorf("vibedb: foreign key action on nested path %q is unsupported", path)
		}
		patches = append(patches, jsonObjectPatch{column: key, value: rawJSONValues[i]})
	}
	return patchJSONObjectInto(dst, doc, patches, maxDocumentBytes)
}

// --- Autocommit DML Integration Helpers --------------------------------------

// commitTxStagedWithFK validates outgoing FKs and propagates incoming FK actions
// for a transaction statement's staged mutations on tableName. When FKs apply,
// it stages all primary + cascaded mutations atomically into t.tables and
// returns handled=true. A MERGE passes the rows it wrote: its staged mutations
// are final states by key, where a moved row looks like a delete and an insert.
func (t *tx) commitTxStagedWithFK(
	ctx context.Context,
	tableName string,
	state *txTable,
	staged []stagedTxMutation, merged []mergeFired, owner *stmt,
) (bool, error) {
	if len(staged) == 0 {
		return false, nil
	}
	hasOutgoing := state.incarnation != nil && state.incarnation.meta != nil && len(state.incarnation.meta.ForeignKeys) > 0
	var hasIncoming bool
	t.conn.db.mu.RLock()
	for {
		if t.ddl != nil {
			hasIncoming = t.hasReferencingShadowForeignKeysLocked(tableName)
		} else {
			hasIncoming = t.conn.db.hasReferencingForeignKeysLocked(tableName)
		}
		if !hasOutgoing && !hasIncoming {
			t.conn.db.mu.RUnlock()
			return false, nil
		}
		if !t.fkClosureNeedsMaterializeLocked(tableName) {
			break
		}
		t.conn.db.mu.RUnlock()
		t.conn.db.mu.Lock()
		t.conn.db.drainPendingConflictsLocked()
		err := t.materializeFKClosureLocked(ctx, tableName)
		t.conn.db.mu.Unlock()
		if err != nil {
			return true, err
		}
		t.conn.db.mu.RLock()
	}
	defer t.conn.db.mu.RUnlock()

	plan := newFKMutationPlan(t.conn.db, t, t.conn.exprEnv())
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
		if oldDoc != nil && merged == nil {
			if st.remove {
				deletedDocs = append(deletedDocs, oldDoc)
			} else {
				updatedRows = append(updatedRows, fkRowUpdate{oldDoc: oldDoc, newDoc: st.document})
			}
		}
	}
	for i := range merged {
		switch row := &merged[i]; row.event {
		case sqlast.TriggerDelete:
			deletedDocs = append(deletedDocs, row.old)
		case sqlast.TriggerUpdate:
			updatedRows = append(updatedRows, fkRowUpdate{oldDoc: row.old, newDoc: row.doc})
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

// fkClosureNeedsMaterializeLocked reports whether any table reachable from
// rootTable via outgoing or incoming foreign keys is missing from t.tables.
// Caller must hold t.conn.db.mu.RLock().
func (t *tx) fkClosureNeedsMaterializeLocked(rootTable string) bool {
	if t == nil || t.conn == nil || t.conn.db == nil {
		return false
	}
	var queueBuf [8]string
	queue := append(queueBuf[:0], rootTable)
	var seen bytemap.Set
	seen.AddString(rootTable)
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		if t.isDroppedTable(name) {
			continue
		}
		var tbl *table
		if st := t.tables[name]; st != nil {
			tbl = st.incarnation
		} else {
			layout, ok := t.tableLayoutAtBegin(name)
			if !ok {
				continue
			}
			_ = layout
			return true
		}
		if tbl != nil && tbl.meta != nil {
			for i := range tbl.meta.ForeignKeys {
				parent := tbl.meta.ForeignKeys[i].RefTable
				if seen.AddString(parent) {
					queue = append(queue, parent)
				}
			}
		}
		if t.ddl != nil {
			for _, ref := range t.referencingShadowForeignKeysLocked(name) {
				if seen.AddString(ref.childTable) {
					queue = append(queue, ref.childTable)
				}
			}
		} else {
			for _, ref := range t.conn.db.referencingForeignKeysLocked(name) {
				if seen.AddString(ref.childTable) {
					queue = append(queue, ref.childTable)
				}
			}
		}
	}
	return false
}

// materializeFKClosureLocked loads every table reachable from rootTable via
// outgoing or incoming foreign keys into t.tables under t.conn.db.mu.Lock()
// so subsequent RLock FK planning never mutates conflict clocks.
func (t *tx) materializeFKClosureLocked(ctx context.Context, rootTable string) error {
	var queueBuf [8]string
	queue := append(queueBuf[:0], rootTable)
	var seen bytemap.Set
	seen.AddString(rootTable)
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		if t.isDroppedTable(name) {
			continue
		}
		var tbl *table
		if st := t.tables[name]; st != nil {
			tbl = st.incarnation
		} else {
			layout, ok := t.tableLayoutAtBegin(name)
			if !ok {
				continue
			}
			if err := t.materializeTable(ctx, name, layout, true); err != nil {
				return err
			}
			if st := t.tables[name]; st != nil {
				if st.conflicts != nil {
					st.conflictRevision = st.conflicts.begin()
					st.statementRevision = st.conflictRevision
				}
				t.attachTableToSavepoints(st)
				tbl = st.incarnation
			}
		}
		if tbl != nil && tbl.meta != nil {
			for i := range tbl.meta.ForeignKeys {
				parent := tbl.meta.ForeignKeys[i].RefTable
				if seen.AddString(parent) {
					queue = append(queue, parent)
				}
			}
		}
		if t.ddl != nil {
			for _, ref := range t.referencingShadowForeignKeysLocked(name) {
				if seen.AddString(ref.childTable) {
					queue = append(queue, ref.childTable)
				}
			}
		} else {
			for _, ref := range t.conn.db.referencingForeignKeysLocked(name) {
				if seen.AddString(ref.childTable) {
					queue = append(queue, ref.childTable)
				}
			}
		}
	}
	return nil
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
	// The write sets overlay the live store directly; no per-row plan edit
	// is built, so a write set of any size is checked in bounded memory.
	plan := newFKMutationPlan(db, nil, t.conn.exprEnv())
	defer plan.close()
	if len(dirty) <= len(plan.commitWritesInline) {
		for i := range dirty {
			plan.commitWritesInline[i] = sota6CommitWrite{name: dirty[i].name, writes: &dirty[i].state.writes}
		}
		plan.commitWritesN = len(dirty)
	} else {
		plan.commitWrites = make(map[string]*txWriteSet, len(dirty))
		for i := range dirty {
			plan.commitWrites[dirty[i].name] = &dirty[i].state.writes
		}
	}

	ctx := context.Background()
	// 1. Validate all outgoing FKs on every dirty table's non-removed rows.
	for i := range dirty {
		if err := validateForeignKeyRun(
			ctx, plan, dirty[i].name, dirty[i].table.meta, &dirty[i].state.writes, nil,
			&t.conn.ingestSort, t.conn.exec.Options.SpillBytes,
		); err != nil {
			return err
		}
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
		for wi := range st.writes.count() {
			key, m := st.writes.at(wi)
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
					newVals, newNull, err := extractFKRawValues(m.document(), refPtrs, newBuf[:0])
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
				_, found, err := plan.childrenForAction(ctx, ref, oldVals, fkActionRestrict)
				if err != nil {
					return err
				}
				if found {
					return fkReferencingError(parentName, ref.fk.Name, ref.childTable)
				}
			}
		}
	}
	return nil
}
