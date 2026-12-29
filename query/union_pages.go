package query

import (
	"errors"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// UnionPageTable reports the physical table for a plain UNION ALL arm.
// Callers consume the arms in order, at one read cut.
func (s *Statement) UnionPageTable(arm int) string {
	r := s.setSQL()
	if r == nil || r.tail != nil || r.descriptor == nil || arm < 0 || arm >= len(r.descriptor.leaves) {
		return ""
	}
	st, ok := r.descriptor.leaves[arm].runner.(*Statement)
	if !ok || st.RequiresCatalog() {
		return ""
	}
	return st.Table()
}

// RunUnionPage applies a prepared UNION ALL arm to a borrowed page. The
// caller must prove that every arm is a page-local projection or filter.
func (s *Statement) RunUnionPage(arm int, e *Exec, src Source, args []any) (Cursor, error) {
	if s.UnionPageTable(arm) == "" || len(args) != s.params {
		return Cursor{}, errors.New("query: invalid union page")
	}
	r := s.setSQL()
	if !r.runtime.running.CompareAndSwap(false, true) {
		return Cursor{}, ErrSetTreeInUse
	}
	defer r.runtime.running.Store(false)
	leaf := &r.descriptor.leaves[arm]
	st := leaf.runner.(*Statement)
	start, end := leaf.paramBase, leaf.paramBase+st.NumParams()
	if start < 0 || end > len(args) || st.tree == nil || st.tree.Set != nil || st.tree.LockMode != sqlast.RowLockNone {
		return Cursor{}, errors.New("query: invalid union arm")
	}
	if _, err := st.RunInto(e, src, args[start:end]); err != nil {
		return Cursor{}, err
	}
	if err := r.runtime.coerceSetStatementLeafResult(&e.Result, leaf.coercions, e.Options.Cancel); err != nil {
		return Cursor{}, err
	}
	return s.cursor(&e.Result), nil
}
