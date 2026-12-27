package driver

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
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
	var seenOld fkTupleSet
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
