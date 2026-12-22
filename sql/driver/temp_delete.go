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

func (c *conn) execDeleteTemp(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (res sqldriver.Result, resultErr error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	tree := s.tree.Delete
	tbl, _, _ := c.temps.lookup(tree.Table)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
	}
	actions := hasDeleteTriggers(tbl.meta)
	// Unconditional deletes have no key selection, predicates or row effects.
	// Keep at most one private page for the next small batch.
	if tree.All && !actions && returning == nil && tree.Limit == nil && len(tree.OrderBy) == 0 && s.mutation.JoinFilter() == nil && tbl.incoming == 0 && len(tbl.fks) == 0 && c.memory != nil && tbl.rows.columns == nil && !c.inActiveTx() && !c.exec.Options.Cancel.Canceled() {
		n := tbl.rows.count
		tbl.rows.clearPrivate()
		c.temps.applyOnCommit()
		return result{affected: int64(n)}, nil
	}
	var triggers dmlTriggers
	var deferredDelete bool
	if actions {
		// Statement effects can write even when the filter matches no rows.
		c.temps.beforeWrite()
		triggers = newDMLTriggers(s, tbl.meta, sqlast.TriggerDelete, false)
		if (triggers.afterRows || triggers.afterStatement || triggers.beforeStatement) && c.triggerDepth == 0 {
			mark, err := s.beginMemoryTrigger(ctx, tbl)
			if err != nil {
				return nil, err
			}
			defer func() { resultErr = c.finishMemoryTrigger(mark, resultErr) }()
			deferredDelete = len(mark.tables) > 0 && tbl.incoming == 0
		}
		if err := triggers.fireBefore(ctx); err != nil {
			return nil, err
		}
	}
	limits := tempMutationLimits()

	var keys []string
	var err error
	if jf := s.mutation.JoinFilter(); jf != nil {
		deps := selectExecutablePhysicalDependencies(tree.Filter)
		tables, bErr := c.snapshotTables(ctx, deps, tree.Table)
		if bErr != nil {
			return nil, bErr
		}
		driving := jf.Table()
		if driving == "" && len(deps) > 0 {
			driving = deps[0].name
		}
		cur, rErr := jf.RunInto(&c.exec, query.FromNamedSnapshots(tables, driving), args)
		if rErr != nil {
			return nil, rErr
		}
		seen := make(map[string]struct{})
		for cur.Next() {
			raw := cur.Cell(0).Payload()
			var key string
			if tbl.syntheticPK {
				var ok bool
				key, ok = extractTempRowID(raw)
				if !ok {
					return nil, errors.New("vibedb: internal temp rowid missing in DELETE join filter")
				}
			} else {
				key, err = tbl.documentKey(raw, limits.MaxKeyBytes)
				if err != nil {
					return nil, err
				}
			}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
	} else {
		var point *sqlast.Expr
		if !actions && returning == nil && tbl.incoming == 0 && c.memory != nil && !tbl.syntheticPK && len(tbl.primaries) <= 1 && tree.Filter != nil && tree.Filter.Where != nil {
			point = s.memoryMutationPoint(tbl, tree.Filter.Where)
		}
		if point != nil {
			keys, _, _, err = c.matchMemoryPoint(s, tbl, point, args)
		} else {
			keys, err = c.matchTempFilterKeys(ctx, s.mutation, args, tbl)
		}
		if err != nil {
			return nil, err
		}
	}

	if len(keys) > 0 {
		c.temps.beforeWrite()
	}
	var firstDoc [1][]byte
	returningDocs := firstDoc[:0]
	if actions || returning != nil {
		for _, k := range keys {
			if old := tbl.rows.get(k); old != nil {
				if actions {
					if _, err := rewriteTriggerImagesInto(nil, tbl.meta, nil, old, sqlast.TriggerDelete, limits.MaxDocumentBytes); err != nil {
						return nil, err
					}
				}
				if triggers.afterRows || returning != nil {
					returningDocs = append(returningDocs, old)
				}
			}
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		for _, doc := range returningDocs {
			if _, err := c.pointDocs.Append(doc); err != nil {
				return nil, err
			}
		}
		cursor, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}

	if deferredDelete {
		// No static effect can observe this table. Keep the keys staged until
		// all effects succeed, avoiding a copy of the source row directory.
		if err := triggers.fireMemoryDeleteEffects(ctx, returningDocs); err != nil {
			return nil, err
		}
	}
	before := tbl.rows.count
	var deleted int64
	deferCascade := false
	var plan *fkMutationPlan
	if tbl.incoming != 0 && len(keys) > 0 {
		plan = c.memoryFKPlan()
		defer plan.close()
		plan.triggerOwner = s
		for _, k := range keys {
			plan.recordEdit(tbl.name, k, tbl.rows.get(k), nil, true, true)
		}
		for _, k := range keys {
			if err := plan.propagateDelete(ctx, tbl.name, tbl.rows.get(k), 0); err != nil {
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
		deleted = int64(len(keys))
	} else {
		for _, k := range keys {
			for i := range tbl.fks {
				tbl.fks[i].unlink(k)
			}
			tbl.rows.removeRow(k, len(keys) == 1 && !actions && returning == nil && c.memory != nil && c.triggerDepth == 0 && !c.inActiveTx() && len(tbl.fks) == 0)
		}
		deleted = int64(before - tbl.rows.count)
	}
	if !deferredDelete && (triggers.afterRows || triggers.afterStatement) {
		if err := triggers.fireMemoryDeleteEffects(ctx, returningDocs); err != nil {
			return nil, err
		}
	}
	if deferCascade {
		if err := plan.actions.fire(ctx, s, true); err != nil {
			return nil, err
		}
	}
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{affected: deleted}, nil
}

func (d *dmlTriggers) fireMemoryDeleteEffects(ctx context.Context, docs [][]byte) error {
	if d.afterRows {
		for _, old := range docs {
			if err := d.fireRow(ctx, nil, old, sqlast.TriggerDelete); err != nil {
				return err
			}
		}
	}
	return d.fireAfter(ctx)
}

func (c *conn) execPermDeleteWithTempDep(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	if c.db == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, s.tree.Delete.Table)
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	tree := s.tree.Delete
	jf := s.mutation.JoinFilter()
	if jf == nil {
		return nil, errors.New("vibedb: expected join/subquery filter for permanent DELETE referencing temp table")
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	permTbl, ok := c.db.tables[tree.Table]
	var pkPath string
	triggered := false
	if ok && permTbl != nil && permTbl.meta != nil {
		pkPath = permTbl.meta.PrimaryKey
		triggered = hasDeleteTriggers(permTbl.meta)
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
	pkCol := strings.TrimPrefix(pkPath, "/")
	pkPtr, err := vibejson.CompilePointer(pkPath)
	if err != nil {
		return nil, err
	}
	var pkVals []any
	var retDocs [][]byte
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
		pkVals = append(pkVals, pkScalar)
		if returning != nil {
			retDocs = append(retDocs, append([]byte(nil), oldDoc...))
		}
	}
	if len(pkVals) == 0 {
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
	var sb strings.Builder
	sb.WriteString("DELETE FROM ")
	sb.WriteString(quoteSQLIdent(tree.Table))
	sb.WriteString(" WHERE ")
	sb.WriteString(quoteSQLIdent(pkCol))
	sb.WriteString(" IN (")
	for i := range pkVals {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('?')
	}
	sb.WriteByte(')')
	delStmt, err := c.prepareContext(ctx, sb.String())
	if err != nil {
		return nil, err
	}
	defer delStmt.Close()
	var res sqldriver.Result
	if c.tx != nil {
		res, err = c.tx.execPreparedMutationContext(ctx, delStmt, pkVals)
	} else {
		res, err = c.execPreparedMutationContext(ctx, delStmt, pkVals)
	}
	if err != nil {
		return nil, err
	}
	if returning != nil {
		c.pointDocs.Reset()
		for _, d := range retDocs {
			if _, err := c.pointDocs.Append(d); err != nil {
				return nil, err
			}
		}
		rc, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = rc
	}
	return res, nil
}
