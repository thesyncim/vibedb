package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

// columnUpdateScratch belongs to a single connection or memory catalog.
type columnUpdateScratch struct {
	doc     []byte
	tape    []vibejson.IndexEntry
	scalar  [256]byte
	matched bool
	visit   func([]byte, []byte) error
}

// A single assignment can use the entire inline area. Limit capacity
// for multiple assignments so append cannot overwrite a sibling value.
func (w *columnUpdateScratch) scalarBuf(i, n int) []byte {
	if w == nil || i >= 4 {
		return nil
	}
	width := len(w.scalar) / min(4, n)
	return w.scalar[i*width : i*width : (i+1)*width]
}

func (w *columnUpdateScratch) match(_, _ []byte) error { w.matched = true; return nil }

// A point update stages only the proposed row. All potentially failing work,
// including RETURNING, precedes the single publication to the memory table.
func (c *conn) updateMemoryPoint(
	ctx context.Context, s *stmt, tbl *tempTable, point *sqlast.Expr, args []any,
	returning *query.Statement, returned *query.Cursor,
) (sqldriver.Result, error) {
	limits := tempMutationLimits()
	tree := s.tree.Update
	keys, row, old, err := c.matchMemoryPoint(s, tbl, point, args)
	if err != nil {
		return nil, err
	}
	w := c.temps.updateScratch
	// Do not retain a large row’s index after the call.
	defer func() {
		if cap(w.tape) > 16<<10 {
			w.tape = nil
		}
	}()
	var doc []byte
	var nextKey string
	if w.matched {
		maxBytes := limits.MaxDocumentBytes
		var evaluated *query.Cursor
		if s.mutation.HasUpdateExpressions() {
			cur, err := s.mutation.EvaluateUpdateExpressions(&c.exec, old, args, maxBytes)
			if err != nil {
				return nil, err
			}
			evaluated = &cur
		}
		seq := c.exprEnv()
		doc, err = applyColumnAssignmentsInto(w, old, nil, tree.Assignments, args, evaluated, maxBytes, tbl.meta, seq)
		if err != nil {
			return nil, err
		}
		doc, err = applyUpdateAssignmentDefaults(doc, tree.Assignments, tbl.meta, maxBytes, seq)
		if err != nil {
			return nil, err
		}
		doc, err = applyGeneratedColumns(doc, tbl.meta, maxBytes, false)
		if err != nil {
			return nil, err
		}
		if err = validateDocument(tbl.schema, doc, maxBytes, &w.tape); err != nil {
			return nil, err
		}
		if err = validateCheckConstraints(tbl.meta, doc, c.sqlClock()); err != nil {
			return nil, err
		}
		defer c.resetInsertKeyRaw()
		c.insertKeyRaw, nextKey, err = appendDocumentKey(c.insertKeyRaw[:0], doc, tbl.meta.PrimaryKey, tbl.primary, limits.MaxKeyBytes)
		if err != nil {
			return nil, err
		}
		if len(tbl.fks) != 0 {
			if err := c.temps.checkDirectFKs(tbl, doc); err != nil {
				return nil, err
			}
		}
		if nextKey != keys[0] && tbl.rows.get(nextKey) != nil {
			return nil, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, nextKey)
		}
		if tbl.incoming == 0 && hasUniqueIndex(tbl.meta.Indexes) {
			directory, err := tbl.rows.openUnique(ctx, tbl.meta.Indexes)
			if err != nil {
				return nil, err
			}
			if err := directory.check(&tbl.rows, nextKey, doc, row); err != nil {
				return nil, err
			}
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		if w.matched {
			if _, err = c.pointDocs.Append(doc); err != nil {
				return nil, err
			}
		}
		cur, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = cur
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	var affected int64
	if w.matched {
		// The row owns its key. A variable-width edit that still fits needs
		// no index update, and the borrowed predicate never escapes.
		if tbl.incoming != 0 {
			// Hand the one row directly to the FK planner. Its final view also
			// checks unique indexes. Avoid a second copy of the table and
			// borrow the stored key rather than the connection predicate buffer.
			plan := c.memoryFKPlan()
			defer plan.close()
			plan.triggerOwner = s
			plan.privatePoint = !c.inActiveTx() && c.triggerDepth == 0
			key := tbl.rows.key(tbl.rows.order[row])
			if nextKey != key {
				plan.recordEdit(tbl.name, key, old, nil, true, true)
				plan.recordEdit(tbl.name, strings.Clone(nextKey), nil, doc, false, false)
			} else {
				plan.recordEdit(tbl.name, key, old, doc, false, true)
			}
			if err := plan.stageMemoryRows(ctx, tbl, []fkRowUpdate{{oldDoc: old, newDoc: doc}}); err != nil {
				return nil, err
			}
		} else if nextKey == keys[0] {
			kept := tbl.rows.columns != nil && len(tbl.fks) == 0 && len(tree.Assignments) == 1 &&
				tbl.rows.replaceInteger(row, tree.Assignments[0].Column, old, doc)
			if !kept {
				if tbl.rows.columns != nil {
					tbl.rows.unpack()
				}
				tbl.rows.replace(row, doc, !c.inActiveTx())
			}
			if len(tbl.fks) != 0 {
				tbl.publishFKs(tbl.rows.key(tbl.rows.order[row]))
			}
		} else {
			for i := range tbl.fks {
				tbl.fks[i].unlink(keys[0])
			}
			tbl.rows.remove(keys[0])
			owned, _ := tbl.rows.insert(nextKey, doc)
			tbl.publishFKs(owned)
		}
		affected = 1
	}
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{affected: affected}, nil
}

func (s *stmt) memoryMutationPoint(tbl *tempTable, where *sqlast.Expr) *sqlast.Expr {
	if s.pointCandidate && tbl.meta.PrimaryKey == s.pointPath && where.Kind == sqlast.ExprCompare {
		return where
	}
	return guardedPrimaryPoint(where, tbl.meta.PrimaryKey)
}

// A required primary equality bounds guarded updates and deletes to one
// candidate. Keep scalar expressions, subqueries and runtime path-domain
// comparisons on the ordinary path. The full filter still runs on a hit.
func guardedPrimaryPoint(where *sqlast.Expr, primary string) *sqlast.Expr {
	if where == nil || where.Kind != sqlast.ExprAnd || where.Negated {
		return nil
	}
	var point *sqlast.Expr
	for _, term := range where.Kids {
		if term == nil || term.Kind != sqlast.ExprCompare || term.Path == nil || term.RightPath != nil || term.Subquery != nil || term.Negated {
			return nil
		}
		if point == nil && isPrimaryPredicate(term, primary) {
			point = term
		}
	}
	return point
}

// matchMemoryPoint uses the primary index to bound the candidate set, then
// evaluates the full SQL predicate. The keys borrow connection storage.
func (c *conn) matchMemoryPoint(s *stmt, tbl *tempTable, where *sqlast.Expr, args []any) ([]string, int, []byte, error) {
	limits := tempMutationLimits()
	win, err := newMutationWindow(s.mutation, args, tbl.meta.PrimaryKey, limits.MaxBatchDocuments)
	if err != nil {
		return nil, 0, nil, err
	}
	keys, err := c.bindPointPredicateKeys(where, args, limits.MaxKeyBytes)
	if err != nil {
		return nil, 0, nil, err
	}
	w := c.temps.updateScratch
	if w == nil {
		w = new(columnUpdateScratch)
		w.visit = w.match
		c.temps.updateScratch = w
	}
	w.matched = false
	filter, err := s.mutation.Filter(&c.exec, args, w.visit)
	if err != nil {
		return nil, 0, nil, err
	}
	var old []byte
	var row int
	if len(keys) == 1 && (!win.limited || win.limit > 0) {
		if row, old = tbl.rows.readKey(keys[0], &c.pointRaw); row >= 0 {
			if err := filter.Add(nil, old); err != nil {
				return nil, 0, nil, err
			}
		}
	}
	if err := filter.Done(); err != nil {
		return nil, 0, nil, err
	}

	if !w.matched {
		return nil, 0, nil, nil
	}
	return keys, row, old, nil
}
