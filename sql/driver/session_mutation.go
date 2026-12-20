package driver

import (
	"context"
	"errors"
	"strings"

	"github.com/thesyncim/vibedb/query"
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
	compiler  query.DMLScratch
	sources   [2]string
	tree      sqlast.Statement
	statement stmt
	prepared  Prepared
	kinds     []ParamKind
	checks    []rbacRequirement
}

func (s *Session) execMutation(ctx context.Context, text string, args []any) (Result, error) {
	m := s.writeScratch
	s.writeScratch = nil
	if m == nil {
		m = new(mutationScratch)
	}
	reuse := readScratch{parser: &m.parser, tree: &m.tree, stmt: &m.statement, hook: s.parserHook(ctx), kinds: m.kinds, checks: m.checks, dml: &m.compiler}
	before := pinnedLayoutToken(s.conn)
	// Only immutable source text is shared across calls. Bound the
	// retained strings to two short inputs, even for substring arguments.
	if text != m.sources[0] {
		owned := m.sources[1]
		if owned != text {
			owned = strings.Clone(text)
		}
		m.sources[1], m.sources[0] = m.sources[0], owned
	}
	st, err := s.conn.prepareWithParser(ctx, m.sources[0], false, nil, &reuse)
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
		// Retain storage only. Bindings, parameter classifications and access
		// checks must be derived afresh, including after a savepoint rollback.
		st.parser = nil
		if cap(st.paramKinds) <= 128 {
			m.kinds = st.paramKinds[:0]
		}
		if cap(st.rbacChecks) <= 16 {
			clear(st.rbacChecks)
			m.checks = st.rbacChecks[:0]
		}
	}
	if closeErr := p.Close(); closeErr != nil {
		return result, errors.Join(err, closeErr)
	}
	if keep && (s.state == SessionIdle || s.state == SessionInTransaction) {
		m.statement = stmt{}
		m.tree = sqlast.Statement{}
		m.prepared = Prepared{}
		s.writeScratch = m
	}
	return result, err
}
