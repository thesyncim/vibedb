package driver

import (
	"context"
	"errors"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// Only a hint for choosing scratch storage. The parser still classifies
// and validates the whole statement on every call.
func mutationPrefix(text string) bool {
	text = strings.TrimSpace(text)
	return len(text) > 6 && (strings.EqualFold(text[:6], "UPDATE") || strings.EqualFold(text[:6], "DELETE") || strings.EqualFold(text[:6], "INSERT"))
}

// Private to synchronous Exec. Nothing here is shared with explicit
// prepared handles, open cursors or an execution still in progress.
type mutationScratch struct {
	parser    sqlast.Parser
	tree      sqlast.Statement
	statement stmt
	prepared  Prepared
}

func (s *Session) execMutation(ctx context.Context, text string, args []any) (Result, error) {
	m := s.writeScratch
	s.writeScratch = nil
	if m == nil {
		m = new(mutationScratch)
	}
	reuse := readScratch{parser: &m.parser, tree: &m.tree, stmt: &m.statement, hook: s.parserHook(ctx)}
	before := pinnedLayoutToken(s.conn)
	st, err := s.conn.prepareWithParser(ctx, strings.Clone(text), false, nil, &reuse)
	if err != nil {
		return Result{}, s.fail(err)
	}
	p := &m.prepared
	*p = Prepared{session: s, statement: st}
	p.pinLayout(before)
	result, err := p.Exec(ctx, args)
	keep := err == nil && st.parser == &m.parser && st.mutation != nil && !st.mutationCTE && st.triggerPlan == nil
	if keep {
		size, ok := m.parser.SessionReadRetainedBytes()
		keep = ok && size <= 64<<10
	}
	if keep {
		st.parser = nil
	}
	if closeErr := p.Close(); closeErr != nil {
		return result, errors.Join(err, closeErr)
	}
	if keep && s.state == SessionIdle {
		m.statement = stmt{}
		m.tree = sqlast.Statement{}
		m.prepared = Prepared{}
		s.writeScratch = m
	}
	return result, err
}
