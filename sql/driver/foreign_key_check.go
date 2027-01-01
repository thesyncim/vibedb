package driver

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (p *fkMutationPlan) referencingFKs(parentName string, inline []referencingFK) []referencingFK {
	if p.tx != nil && p.tx.ddl != nil {
		return p.tx.referencingShadowForeignKeysLocked(parentName)
	}
	return p.db.appendReferencingFKs(inline, parentName)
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
	var first [1]referencingFK
	refs := p.referencingFKs(parentName, first[:0])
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
				if target.meta.hasDeleteTriggers() {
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
		case fkActionSetNull, fkActionSetDefault:
			var nullBuf [store.MaxIndexColumns][]byte
			g := fkChildUpdateGroup{children: children}
			if ref.fk.OnDelete == fkActionSetNull {
				g.newRawVals = fkNullValues(&nullBuf, len(ref.fk.Columns))
			} else {
				g.evalDefault = true
			}
			if err := p.applyChildColumnUpdatesBatch(ctx, ref.childTable, ref.fk.Columns, []fkChildUpdateGroup{g}, depth+1); err != nil {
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
	children    []fkMatchedRow
	newRawVals  [][]byte
	evalDefault bool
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
	var first [1]referencingFK
	refs := p.referencingFKs(parentName, first[:0])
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
			if !newNull && fkTuplesEqual(oldVals, newVals, oldTupleBuf[:0], newTupleBuf[:0]) {
				// Referenced key did not change!
				continue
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
			case fkActionSetNull, fkActionSetDefault:
				var nullBuf [store.MaxIndexColumns][]byte
				g := fkChildUpdateGroup{children: children}
				if ref.fk.OnUpdate == fkActionSetNull {
					g.newRawVals = fkNullValues(&nullBuf, len(ref.fk.Columns))
				} else {
					g.evalDefault = true
				}
				groups = append(groups, g)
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
			vals := g.newRawVals
			if g.evalDefault {
				vals, err = childTable.meta.evaluateForeignKeyColumnDefaults(cols, limits.MaxDocumentBytes, p.env)
				if err != nil {
					return err
				}
			}
			patched, err := patchJSONDocumentFieldsInto(patchBuf, curDocClone, cols, vals, limits.MaxDocumentBytes)
			if err != nil {
				return err
			}
			if slot >= 0 {
				d := &p.scratch.docs[slot]
				d.old, d.patch = curDocClone, patched
			}
			if childTable.meta.hasTriggerActions() {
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
			if err := childTable.meta.validateAfterBeforeRow(patched, p.env.Clock); err != nil {
				return err
			}
			var newKeyOff, newKeyLen uint32
			changed := false
			if !isSyntheticRowID(childTable.meta.PrimaryKey) && (p.memory == nil || !p.memory.tables.get(childName).syntheticPK) {
				var keyBytes []byte
				if len(childTable.primaries) <= 1 {
					var keyBuf [128]byte
					var keyErr error
					keyBytes, _, keyErr = appendDocumentKey(keyBuf[:0], patched, childTable.meta.PrimaryKey, childTable.primary, limits.MaxKeyBytes)
					if keyErr != nil {
						return keyErr
					}
				} else {
					keyStr, keyErr := childTable.documentKey(patched, limits.MaxKeyBytes)
					if keyErr != nil {
						return keyErr
					}
					keyBytes = byteview.Bytes(keyStr)
				}
				newKeyOff, newKeyLen, changed = p.appendChangedKey(childKey, keyBytes)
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
		if childTable.meta.hasTriggerActions() {
			if err := p.queueCascade(childTable.meta, sqlast.TriggerUpdate, w.curDoc, w.patched); err != nil {
				return err
			}
		}
		nextUpdates = append(nextUpdates, fkRowUpdate{oldDoc: w.curDoc, newDoc: w.patched})
	}
	return p.propagateUpdateBatch(ctx, childName, nextUpdates, depth)
}

func (p *fkMutationPlan) appendChangedKey(oldKey, newKey []byte) (off, length uint32, changed bool) {
	if bytes.Equal(newKey, oldKey) {
		return 0, 0, false
	}
	off = uint32(len(p.scratch.matchKeys))
	length = uint32(len(newKey))
	p.scratch.matchKeys = append(p.scratch.matchKeys, newKey...)
	return off, length, true
}

func (p *fkMutationPlan) fkActionTargetValues(ref referencingFK, action string, nullBuf *[store.MaxIndexColumns][]byte) ([][]byte, error) {
	if action == fkActionSetNull {
		return fkNullValues(nullBuf, len(ref.fk.Columns)), nil
	}
	return p.resolveFKActionDefaults(ref)
}

func fkNullValues(buf *[store.MaxIndexColumns][]byte, n int) [][]byte {
	var out [][]byte
	if n <= len(buf) {
		out = buf[:n]
	} else {
		out = make([][]byte, n)
	}
	for i := range out {
		out[i] = jsonNullBytes
	}
	return out
}

func fkTuplesEqual(oldVals, newVals [][]byte, oldBuf, newBuf []byte) bool {
	oldTuple, okOld := appendOrderedTupleFromRaw(oldBuf, oldVals, nil)
	if !okOld {
		return false
	}
	newTuple, okNew := appendOrderedTupleFromRaw(newBuf, newVals, nil)
	return okNew && bytes.Equal(oldTuple, newTuple)
}

func (p *fkMutationPlan) resolveFKActionDefaults(ref referencingFK) ([][]byte, error) {
	childTable, err := p.getTable(ref.childTable)
	if err != nil {
		return nil, err
	}
	limits, err := p.childLimits(childTable)
	if err != nil {
		return nil, err
	}
	return childTable.meta.evaluateForeignKeyColumnDefaults(ref.fk.Columns, limits.MaxDocumentBytes, p.env)
}

func (meta *tableMeta) evaluateForeignKeyColumnDefaults(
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
