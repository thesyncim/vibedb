package gateway

import (
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func streamOrderEligible(tree *sqlast.SelectStmt, compiled *query.Statement) bool {
	return streamPredicate(tree.Where) && compiled.CanPageOrder()
}

type streamOrderState struct{ pages query.OrderedPages }

func (o *streamOrderState) close() error { return o.pages.Close() }

func (s *distributedRowStream) nextOrder() (query.Cursor, bool, error) {
	if s.order == nil {
		s.order = new(streamOrderState)
		for {
			ok, err := s.readPage()
			if err != nil {
				return query.Cursor{}, false, err
			}
			if !ok && s.evaluated {
				break
			}
			if err := s.order.pages.Add(s.stmt.compiled, &s.exec, &s.segment, s.args); err != nil {
				return query.Cursor{}, false, err
			}
			s.evaluated = true
			if !ok {
				break
			}
		}
	}
	if err := s.ctx.Err(); err != nil {
		return query.Cursor{}, false, err
	}
	return s.order.pages.Next(&s.exec, readPageRows)
}
