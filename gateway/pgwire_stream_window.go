package gateway

import (
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func streamWindowEligible(tree *sqlast.SelectStmt, compiled *query.Statement) bool {
	return streamPredicate(tree.Where) && compiled.CanPageWindow()
}

type streamWindowState query.WindowPages

func (w *streamWindowState) close() error { return (*query.WindowPages)(w).Close() }
func (s *distributedRowStream) nextWindow() (query.Cursor, bool, error) {
	if s.windows == nil {
		pages, err := s.stmt.compiled.OpenWindowPages(&s.exec, s.args)
		if err != nil {
			return query.Cursor{}, false, err
		}
		s.windows = (*streamWindowState)(pages)
	}
	w := (*query.WindowPages)(s.windows)
	if w.Done() {
		return query.Cursor{}, false, nil
	}
	if !w.Ordered() || !s.evaluated {
		for {
			ok, err := s.readPage()
			if err != nil {
				return query.Cursor{}, false, err
			}
			if !ok && s.evaluated {
				if !w.Ordered() {
					return query.Cursor{}, false, nil
				}
				break
			}
			if err := w.Add(&s.segment, s.args); err != nil {
				return query.Cursor{}, false, err
			}
			s.evaluated = true
			if !w.Ordered() || !ok {
				break
			}
		}
	}
	if err := s.ctx.Err(); err != nil {
		return query.Cursor{}, false, err
	}
	return w.Next(&s.exec, readPageRows)
}
