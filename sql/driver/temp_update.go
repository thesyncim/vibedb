package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/query"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// memoryTriggerRow is one row an INSERT wrote, with the event that wrote it.
// An upsert's updated row carries its OLD image.
type memoryTriggerRow struct {
	doc, old []byte
}

func (c *conn) execUpdateTemp(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	tree := s.tree.Update
	tbl, _, _ := c.temps.lookup(tree.Table)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
	}
	actions := hasTriggerActions(tbl.meta)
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
	if !actions && c.memory != nil && !tbl.syntheticPK && len(tbl.primaries) <= 1 &&
		tree.Filter != nil && tree.Filter.Where != nil && len(tree.Assignments) > 0 && s.mutation.JoinFilter() == nil {
		point := s.memoryMutationPoint(tbl, tree.Filter.Where)
		if point != nil {
			direct := tbl.incoming == 0 && tbl.directFKs()
			parent := tbl.incoming > 0 && len(tbl.fks) == 0 && tbl.rows.columns == nil
			if direct || parent {
				c.temps.beforeWrite()
				if err := validateDeclaredColumnAssignments(tbl.name, tbl.meta, tree.Assignments); err != nil {
					return nil, err
				}
				if err := validateColumnAssignmentBindings(tree.Assignments, args); err != nil {
					return nil, err
				}
				if err := s.mutation.ValidateUpdateExpressionBindings(args); err != nil {
					return nil, err
				}
				return c.updateMemoryPoint(ctx, s, tbl, point, args, returning, returned)
			}
		}
	}
	return c.changeRowsMemory(ctx, s, tbl, args, returning, returned)
}

func (c *conn) matchTempFilterKeys(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	tbl *tempTable,
	m *memoryChange,
) ([]string, error) {
	limits := tempMutationLimits()
	window, err := newMutationWindow(statement, args, tbl.meta.PrimaryKey, limits.MaxBatchDocuments)
	if err != nil {
		return nil, err
	}
	if window.limited && window.limit == 0 {
		return nil, nil
	}
	clear(c.matchKeys)
	keys := c.matchKeys[:0]
	m.keyBuf = m.keyBuf[:0]
	selector := newMutationKeySelector(window, limits.MaxBatchDocuments)
	filter, err := statement.Filter(&c.exec, args, func(key, _ []byte) error {
		// Filter may overwrite the key slice before the next row.
		start := len(m.keyBuf)
		m.keyBuf = append(m.keyBuf, key...)
		k := byteview.String(m.keyBuf[start:len(m.keyBuf):len(m.keyBuf)])
		if window.limited {
			selector.add(k)
			return nil
		}
		keys = append(keys, k)
		return nil
	})
	if err != nil {
		m.keyBuf = m.keyBuf[:0]
		return nil, err
	}
	cancellable := contextCanCancel(ctx)
	row := 0
	for key, doc := range tbl.rows.all {
		if cancellable && row&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				m.keyBuf = m.keyBuf[:0]
				return nil, err
			}
		}
		row++
		if err := filter.Add(byteview.Bytes(key), doc); err != nil {
			m.keyBuf = m.keyBuf[:0]
			return nil, err
		}
	}
	if err := filter.Done(); err != nil {
		m.keyBuf = m.keyBuf[:0]
		return nil, err
	}
	if window.limited {
		return selector.keys, nil
	}
	sortMutationKeys(keys)
	c.matchKeys = keys
	return keys, nil
}

type inlineSeenStrings struct {
	inline   [16]string
	n        int
	overflow map[string]struct{}
}

func (s *inlineSeenStrings) add(key string) bool {
	for i := range s.n {
		if s.inline[i] == key {
			return false
		}
	}
	if s.n < len(s.inline) {
		s.inline[s.n] = key
		s.n++
		return true
	}
	if s.overflow == nil {
		s.overflow = make(map[string]struct{}, 16)
	}
	if _, dup := s.overflow[key]; dup {
		return false
	}
	s.overflow[key] = struct{}{}
	return true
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
	var patchesBuf [8]jsonObjectPatch
	var patches []jsonObjectPatch
	if len(assignments) <= len(patchesBuf) {
		patches = patchesBuf[:len(assignments)]
	} else {
		patches = make([]jsonObjectPatch, len(assignments))
	}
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
	var seen inlineSeenStrings
	for cur.Next() {
		oldDoc := cur.Cell(0).Payload()
		key, kErr := tableDocumentKey(permTbl, oldDoc, limits.MaxKeyBytes)
		if kErr != nil {
			return nil, kErr
		}
		if !seen.add(key) {
			continue
		}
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
	updSQL := "UPDATE " + quoteSQLIdent(tree.Table) + ` SET "$doc" = ? WHERE ` + quoteSQLIdent(pkCol) + " = ?"
	updStmt, err := c.prepareContext(ctx, updSQL)
	if err != nil {
		return nil, err
	}
	defer updStmt.Close()
	c.pointDocs.Reset()
	var uArgs [2]any
	for i, r := range rowsToUpdate {
		uArgs[0], uArgs[1] = r.newDoc, r.pkVal
		if c.tx != nil {
			_, err = c.tx.execPreparedMutationContext(ctx, updStmt, uArgs[:])
		} else {
			_, err = c.execPreparedMutationContext(ctx, updStmt, uArgs[:])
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
