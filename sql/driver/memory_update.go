package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson"
)

// memoryUpdateScratch belongs to one single-consumer catalog.
type memoryUpdateScratch struct {
	doc     []byte
	tape    []vibejson.IndexEntry
	scalar  [4][64]byte
	matched bool
	visit   func([]byte, []byte) error
	key     string
}

func (w *memoryUpdateScratch) match(_, _ []byte) error { w.matched = true; return nil }

// A point update stages only the proposed row. All potentially failing work,
// including RETURNING, precedes the single publication to the memory table.
func (c *conn) updateMemoryPoint(
	ctx context.Context, s *stmt, tbl *tempTable, args []any,
	returning *query.Statement, returned *query.Cursor,
) (sqldriver.Result, error) {
	limits := tempMutationLimits()
	win, err := newMutationWindow(s.mutation, args, tbl.meta.PrimaryKey, limits.MaxBatchDocuments)
	if err != nil {
		return nil, err
	}
	tree := s.tree.Update
	keys, err := c.bindPointPredicateKeys(tree.Filter.Where, args, limits.MaxKeyBytes)
	if err != nil {
		return nil, err
	}
	w := c.temps.updateScratch
	if w == nil {
		w = new(memoryUpdateScratch)
		w.visit = w.match
		c.temps.updateScratch = w
	}
	// Do not retain a large row’s index or primary key after the call.
	defer func() {
		if cap(w.tape) > 16<<10 {
			w.tape = nil
		}
		if len(w.key) > maxRetainedFlatInsertBuf {
			w.key = ""
		}
	}()
	w.matched = false
	filter, err := s.mutation.Filter(&c.exec, args, w.visit)
	if err != nil {
		return nil, err
	}
	var old []byte
	if len(keys) == 1 && (!win.limited || win.limit > 0) {
		if old = tbl.docs[keys[0]]; old != nil {
			if err := filter.Add(nil, old); err != nil {
				return nil, err
			}
		}
	}
	if err := filter.Done(); err != nil {
		return nil, err
	}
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
		seq := c.activeSeqProvider()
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
		if err = validateCheckConstraints(tbl.meta, doc); err != nil {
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
		if nextKey != keys[0] && tbl.docs[nextKey] != nil {
			return nil, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, nextKey)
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
		if len(tbl.fks) != 0 {
			if w.key != nextKey {
				w.key = strings.Clone(nextKey)
			}
			if nextKey != keys[0] {
				for i := range tbl.fks {
					tbl.fks[i].unlink(keys[0])
				}
			}
			tbl.publishFKs(w.key)
		}
		// Transaction snapshots share old bytes. Outside transactions,
		// equal-length updates can reuse them without touching the map.
		if !c.inActiveTx() && nextKey == keys[0] && len(old) == len(doc) {
			copy(old, doc)
		} else {
			// Map assignment may replace the string header. Never publish
			// either borrowed key buffer into the table.
			if w.key != nextKey {
				w.key = strings.Clone(nextKey)
			}
			if nextKey != keys[0] {
				tbl.deleteKey(keys[0])
			}
			if c.inActiveTx() || (cap(old) > maxRetainedFlatInsertBuf && len(doc) < cap(old)/2) {
				old = nil
			}
			tbl.appendDoc(w.key, append(old[:0], doc...))
		}
		affected = 1
	}
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{affected: affected}, nil
}
