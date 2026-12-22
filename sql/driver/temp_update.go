package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	vibejson "github.com/thesyncim/vibejson"
)

// memoryTriggerRow is one row an INSERT wrote, with the event that wrote it.
// An upsert's updated row carries its OLD image.
type memoryTriggerRow struct {
	doc, old []byte
	event    sqlast.TriggerEvent
}

func (c *conn) execUpdateTemp(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (res sqldriver.Result, resultErr error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	tree := s.tree.Update
	tbl, _, _ := c.temps.lookup(tree.Table)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
	}
	c.temps.beforeWrite()
	actions := hasTriggerActions(tbl.meta)
	var triggers dmlTriggers
	if actions {
		triggers = newDMLTriggers(s, tbl.meta, sqlast.TriggerUpdate, false)
		if (triggers.afterRows || triggers.afterStatement || triggers.beforeStatement) && c.triggerDepth == 0 {
			tx, err := s.beginMemoryTrigger(ctx, tbl)
			if err != nil {
				return nil, err
			}
			defer func() { resultErr = c.finishMemoryTrigger(tx, resultErr) }()
		}
		if err := triggers.fireBefore(ctx); err != nil {
			return nil, err
		}
	}
	if !actions && tbl.rows.columns != nil && s.pointCandidate && tbl.meta.PrimaryKey == s.pointPath && s.mutation.JoinFilter() == nil && returning == nil && !c.exec.Options.Cancel.Canceled() {
		if n, ok, err := s.updateColumns(ctx, tbl, args); err != nil {
			return nil, err
		} else if ok {
			if !c.inActiveTx() {
				c.temps.applyOnCommit()
			}
			return result{affected: n}, nil
		}
	}
	limits := tempMutationLimits()
	seqProv := c.exprEnv()
	assignments := tree.Assignments
	if len(assignments) != 0 {
		if err := validateDeclaredColumnAssignments(tbl.name, tbl.meta, assignments); err != nil {
			return nil, err
		}
		if err := validateColumnAssignmentBindings(assignments, args); err != nil {
			return nil, err
		}
		if err := s.mutation.ValidateUpdateExpressionBindings(args); err != nil {
			return nil, err
		}
	}

	if !actions && c.memory != nil && !tbl.syntheticPK && len(tbl.primaries) <= 1 &&
		tree.Filter != nil && tree.Filter.Where != nil && len(assignments) > 0 && s.mutation.JoinFilter() == nil {
		point := s.memoryMutationPoint(tbl, tree.Filter.Where)
		if point != nil {
			direct := tbl.incoming == 0 && tbl.directFKs()
			parent := tbl.incoming > 0 && len(tbl.fks) == 0 && tbl.rows.columns == nil
			if direct || parent {
				return c.updateMemoryPoint(ctx, s, tbl, point, args, returning, returned)
			}
		}
	}

	type updateCandidate struct {
		oldKey string
		newDoc []byte
	}
	var candidates []updateCandidate
	var joined joinedReturning
	var tape []vibejson.IndexEntry

	if jf := s.mutation.JoinFilter(); jf != nil {
		deps := selectExecutablePhysicalDependencies(tree.Filter)
		tables, err := c.snapshotTables(ctx, deps, tree.Table)
		if err != nil {
			return nil, err
		}
		driving := jf.Table()
		if driving == "" && len(deps) > 0 {
			driving = deps[0].name
		}
		cur, err := jf.RunInto(&c.exec, query.FromNamedSnapshots(tables, driving), args)
		if err != nil {
			return nil, err
		}
		seen := make(map[string]struct{})
		patches := make([]jsonObjectPatch, len(assignments))
		for cur.Next() {
			rawOld := cur.Cell(0).Payload()
			var key string
			if tbl.syntheticPK {
				var ok bool
				key, ok = extractTempRowID(rawOld)
				if !ok {
					return nil, errors.New("vibedb: internal temp rowid missing in UPDATE join filter")
				}
			} else {
				var kErr error
				key, kErr = tbl.documentKey(rawOld, limits.MaxKeyBytes)
				if kErr != nil {
					return nil, kErr
				}
			}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			origDoc := tbl.rows.get(key)
			if origDoc == nil {
				continue
			}
			var newDoc []byte
			if len(assignments) == 0 {
				var docErr error
				newDoc, docErr = operandDocument(s.mutation, tree.Doc, args)
				if docErr != nil {
					return nil, docErr
				}
				newDoc = append([]byte(nil), newDoc...)
			} else {
				for i, a := range assignments {
					cell := cur.Cell(1 + i)
					val := cell.JSON()
					if cell.IsNull() || len(val) == 0 {
						val = jsonNullBytes
					} else if cell.Kind() == query.TypeNumber {
						if integer, ok := canonicalComputedInteger(val, limits.MaxDocumentBytes); ok {
							val = integer
						}
					}
					patches[i] = jsonObjectPatch{column: a.Column, value: val}
				}
				var pErr error
				newDoc, pErr = patchJSONObject(origDoc, patches, limits.MaxDocumentBytes)
				if pErr != nil {
					return nil, pErr
				}
				newDoc, pErr = applyUpdateAssignmentDefaults(newDoc, assignments, tbl.meta, limits.MaxDocumentBytes, seqProv)
				if pErr != nil {
					return nil, pErr
				}
			}
			joined.capture(&cur, tree)
			candidates = append(candidates, updateCandidate{oldKey: key, newDoc: newDoc})
		}
	} else {
		keys, err := c.matchTempFilterKeys(ctx, s.mutation, args, tbl)
		if err != nil {
			return nil, err
		}
		for _, key := range keys {
			origDoc := tbl.rows.get(key)
			if origDoc == nil {
				continue
			}
			var newDoc []byte
			if len(assignments) == 0 {
				newDoc, err = operandDocument(s.mutation, tree.Doc, args)
				if err != nil {
					return nil, err
				}
				newDoc = append([]byte(nil), newDoc...)
			} else {
				newDoc, err = materializeColumnAssignmentsWithMeta(
					s.mutation, &c.exec, origDoc, assignments, args, limits.MaxDocumentBytes, tbl.meta, seqProv,
				)
				if err != nil {
					return nil, err
				}
				newDoc, err = applyUpdateAssignmentDefaults(newDoc, assignments, tbl.meta, limits.MaxDocumentBytes, seqProv)
				if err != nil {
					return nil, err
				}
			}
			candidates = append(candidates, updateCandidate{oldKey: key, newDoc: newDoc})
		}
	}

	var plan *fkMutationPlan
	var updates []fkRowUpdate
	// A zero-row UPDATE still fires statement effects. Reuse the current
	// table and skip cloning the directory when there is nothing to stage.
	staged := tbl
	if len(candidates) != 0 {
		if tbl.incoming > 0 || len(tbl.fks) != 0 {
			plan = c.memoryFKPlan()
			defer plan.close()
			plan.triggerOwner = s
		}
	}
	unique := len(candidates) != 0 && hasUniqueIndex(tbl.meta.Indexes)
	if unique {
		if _, err := tbl.rows.openUnique(ctx, tbl.meta.Indexes); err != nil {
			return nil, err
		}
	}
	if len(candidates) != 0 {
		staged = tbl.cloneRows()
	}
	var firstDoc [1][]byte
	returningDocs := firstDoc[:0]
	for i := range candidates {
		cand := &candidates[i]
		doc := cand.newDoc
		var gErr error
		if actions {
			doc, gErr = c.rewriteMemoryRow(staged.meta, doc, tbl.rows.get(cand.oldKey), sqlast.TriggerUpdate, limits.MaxDocumentBytes)
			if gErr != nil {
				return nil, gErr
			}
		}
		doc, gErr = applyGeneratedColumns(doc, staged.meta, limits.MaxDocumentBytes, false)
		if gErr != nil {
			return nil, gErr
		}
		if err := validateDocument(staged.schema, doc, limits.MaxDocumentBytes, &tape); err != nil {
			return nil, err
		}
		if err := validateAfterBeforeRow(staged.meta, doc, c.sqlClock()); err != nil {
			return nil, err
		}
		changedKey := cand.oldKey
		if !staged.syntheticPK {
			newKey, err := staged.documentKey(doc, limits.MaxKeyBytes)
			if err != nil {
				return nil, err
			}
			if newKey != cand.oldKey {
				if len(assignments) == 0 {
					return nil, fmt.Errorf("%w: replacement key %q does not match selected key %q", ErrUpdatePrimaryKey, newKey, cand.oldKey)
				}
				staged.rows.remove(cand.oldKey)
				if staged.rows.get(newKey) != nil {
					return nil, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, newKey)
				}
				changedKey = newKey
			}
		}
		if unique {
			directory, err := staged.rows.openUnique(ctx, staged.meta.Indexes)
			if err != nil {
				return nil, err
			}
			row, _ := staged.rows.readKey(changedKey, &c.pointRaw)
			if err := directory.check(&staged.rows, changedKey, doc, row); err != nil {
				return nil, err
			}
		}
		changedKey, docCopy := staged.rows.put(changedKey, doc)
		if triggers.afterRows {
			// The replacement is owned by staged now. Reuse the candidate slot
			// to pin OLD even when the foreign-key planner replaces the live rows.
			cand.newDoc = tbl.rows.get(cand.oldKey)
		}
		if plan != nil {
			old := tbl.rows.get(cand.oldKey)
			if changedKey != cand.oldKey {
				plan.recordEdit(tbl.name, cand.oldKey, old, nil, true, true)
			}
			plan.recordEdit(tbl.name, changedKey, tbl.rows.get(changedKey), docCopy, false, tbl.rows.get(changedKey) != nil)
			updates = append(updates, fkRowUpdate{oldDoc: old, newDoc: docCopy})
		}
		if returning != nil || triggers.afterRows {
			returningDocs = append(returningDocs, docCopy)
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		for i, doc := range returningDocs {
			if _, err := c.pointDocs.Append(joined.document(i, doc)); err != nil {
				return nil, err
			}
		}
		cursor, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}

	deferCascade := false
	if plan != nil {
		if len(updates) > 0 && tbl.incoming > 0 {
			if err := plan.propagateUpdateBatch(ctx, tbl.name, updates, 0); err != nil {
				return nil, err
			}
		}
		if plan.actions != nil && (triggers.afterRows || triggers.afterStatement) {
			if err := plan.stageTriggeredMemory(ctx, s); err != nil {
				return nil, err
			}
			deferCascade = true
		} else if err := plan.commitMemory(ctx); err != nil {
			return nil, err
		}
	} else {
		c.temps.tables[tbl.name] = staged
	}
	if triggers.afterRows {
		for i, doc := range returningDocs {
			if err := triggers.fireRow(ctx, doc, candidates[i].newDoc, sqlast.TriggerUpdate); err != nil {
				return nil, err
			}
		}
	}
	if err := triggers.fireAfter(ctx); err != nil {
		return nil, err
	}
	if deferCascade {
		if err := plan.actions.fire(ctx, s, true); err != nil {
			return nil, err
		}
	}
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{affected: int64(len(candidates))}, nil
}

func (c *conn) matchTempFilterKeys(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	tbl *tempTable,
) ([]string, error) {
	limits := tempMutationLimits()
	window, err := newMutationWindow(statement, args, tbl.meta.PrimaryKey, limits.MaxBatchDocuments)
	if err != nil {
		return nil, err
	}
	if window.limited && window.limit == 0 {
		return nil, nil
	}
	var keys []string
	selector := newMutationKeySelector(window, limits.MaxBatchDocuments)
	filter, err := statement.Filter(&c.exec, args, func(key, _ []byte) error {
		if window.limited {
			selector.add(string(key))
			return nil
		}
		keys = append(keys, string(key))
		return nil
	})
	if err != nil {
		return nil, err
	}
	for key, doc := range tbl.rows.all {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		if err := filter.Add([]byte(key), doc); err != nil {
			return nil, err
		}
	}
	if err := filter.Done(); err != nil {
		return nil, err
	}
	if window.limited {
		return selector.keys, nil
	}
	sortMutationKeys(keys)
	return keys, nil
}

func (c *conn) execPermUpdateWithTempDep(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	if c.db == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, s.tree.Update.Table)
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	tree := s.tree.Update
	jf := s.mutation.JoinFilter()
	if jf == nil {
		return nil, errors.New("vibedb: expected join/subquery filter for permanent UPDATE referencing temp table")
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	permTbl, ok := c.db.tables[tree.Table]
	var pkPath string
	triggered := false
	if ok && permTbl != nil && permTbl.meta != nil {
		pkPath = permTbl.meta.PrimaryKey
		triggered = hasTriggerActions(permTbl.meta)
	}
	c.db.mu.RUnlock()
	if !ok || pkPath == "" {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
	}
	if triggered {
		return c.execTriggeredTempDependentMutation(ctx, s, args, returning, returned, tree.Filter)
	}
	deps := selectExecutablePhysicalDependencies(tree.Filter)
	tables, err := c.snapshotTables(ctx, deps, "")
	if err != nil {
		return nil, err
	}
	driving := jf.Table()
	if driving == "" && len(deps) > 0 {
		driving = deps[0].name
	}
	cur, err := jf.RunInto(&c.exec, query.FromNamedSnapshots(tables, driving), args)
	if err != nil {
		return nil, err
	}
	limits := tempMutationLimits()
	assignments := tree.Assignments
	patches := make([]jsonObjectPatch, len(assignments))
	type matchedRow struct {
		pkVal  any
		newDoc []byte
	}
	pkCol := strings.TrimPrefix(pkPath, "/")
	pkPtr, err := vibejson.CompilePointer(pkPath)
	if err != nil {
		return nil, err
	}
	var rowsToUpdate []matchedRow
	var joined joinedReturning
	seen := make(map[string]struct{})
	for cur.Next() {
		oldDoc := cur.Cell(0).Payload()
		key, kErr := tableDocumentKey(permTbl, oldDoc, limits.MaxKeyBytes)
		if kErr != nil {
			return nil, kErr
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		pkRaw, found, pErr := pkPtr.GetRaw(oldDoc)
		if pErr != nil || !found {
			return nil, errors.New("vibedb: matched permanent row missing primary key")
		}
		pkScalar, sErr := rawValueToGoScalar(pkRaw)
		if sErr != nil {
			return nil, sErr
		}
		for i, a := range assignments {
			cell := cur.Cell(1 + i)
			val := cell.JSON()
			if cell.IsNull() || len(val) == 0 {
				val = jsonNullBytes
			} else if cell.Kind() == query.TypeNumber {
				if integer, ok := canonicalComputedInteger(val, limits.MaxDocumentBytes); ok {
					val = integer
				}
			}
			patches[i] = jsonObjectPatch{column: a.Column, value: val}
		}
		newDoc, patchErr := patchJSONObject(oldDoc, patches, limits.MaxDocumentBytes)
		if patchErr != nil {
			return nil, patchErr
		}
		joined.capture(&cur, tree)
		rowsToUpdate = append(rowsToUpdate, matchedRow{pkVal: pkScalar, newDoc: append([]byte(nil), newDoc...)})
	}
	if len(rowsToUpdate) == 0 {
		if returning != nil && returned != nil {
			c.pointDocs.Reset()
			rc, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
			if err != nil {
				return nil, err
			}
			*returned = rc
		}
		return result{affected: 0}, nil
	}
	updSQL := fmt.Sprintf("UPDATE %s SET \"$doc\" = ? WHERE %s = ?", quoteSQLIdent(tree.Table), quoteSQLIdent(pkCol))
	updStmt, err := c.prepareContext(ctx, updSQL)
	if err != nil {
		return nil, err
	}
	defer updStmt.Close()
	c.pointDocs.Reset()
	for i, r := range rowsToUpdate {
		uArgs := []any{r.newDoc, r.pkVal}
		if c.tx != nil {
			_, err = c.tx.execPreparedMutationContext(ctx, updStmt, uArgs)
		} else {
			_, err = c.execPreparedMutationContext(ctx, updStmt, uArgs)
		}
		if err != nil {
			return nil, err
		}
		if returning != nil {
			if _, err := c.pointDocs.Append(joined.document(i, r.newDoc)); err != nil {
				return nil, err
			}
		}
	}
	if returning != nil {
		rc, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = rc
	}
	return result{affected: int64(len(rowsToUpdate))}, nil
}
