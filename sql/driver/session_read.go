package driver

import (
	"context"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// Never let the convenience API become an unbounded plan cache. Own the
// text (it may be a small substring of a large request) and recycle parser
// arenas only after the previous cursor and statement are both closed.
func (s *Session) readForCall(ctx context.Context, text string) (*Prepared, error) {
	c := s.conn
	if s.state != SessionIdle || len(text) > 2048 || (c.db != nil && c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() != 0) {
		return s.Prepare(ctx, text)
	}
	var parser *sqlast.Parser
	if old := s.lastRead; old != nil {
		if s.lastSQL == text && ((c.memory != nil && old.tempEpoch == c.tempEpoch()) || old.LayoutCurrent()) {
			return old, nil
		}
		s.lastRead, s.lastSQL = nil, ""
		parser, old.statement.parser = old.statement.parser, nil
		if err := old.Close(); err != nil {
			return nil, err
		}
	}
	if parser == nil {
		parser = new(sqlast.Parser)
	}
	text = strings.Clone(text)
	before := pinnedLayoutToken(c)
	st, err := c.prepareWithParser(ctx, text, false, nil, parser)
	if err != nil {
		return nil, s.fail(err)
	}
	p := &Prepared{session: s, statement: st, tempEpoch: c.tempEpoch()}
	p.pinLayout(before)
	// Only direct reads have a small dependency set. DDL, mutation CTEs,
	// virtual catalogs and expanded views follow ordinary cursor ownership.
	if (c.memory != nil || p.LayoutCurrent()) && st.query != nil && st.tree.Kind == sqlast.KindSelect &&
		!st.explain && !st.virtualCatalog && st.views == nil && !st.query.RequiresCatalog() &&
		serializableDirectRelationSelect(st.tree.Select, st.query.Collection()) {
		if n, ok := parser.ReadPreparationRetainedBytes(); ok && n <= 64<<10 {
			if s.prepared == nil {
				s.prepared = make(map[*Prepared]struct{})
			}
			s.prepared[p] = struct{}{}
			s.lastRead, s.lastSQL = p, text
		}
	}
	return p, nil
}
