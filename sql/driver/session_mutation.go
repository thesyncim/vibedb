package driver

import (
	"context"
	"errors"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

// Only a hint for choosing scratch storage. A cache miss always goes through the parser.
func mutationPrefix(text string) bool {
	i := skipASCIIWhitespace(text, 0)
	if len(text)-i <= 6 {
		return false
	}
	text = text[i:]
	return matchPrefix6FoldASCII(text, "update") ||
		matchPrefix6FoldASCII(text, "delete") ||
		matchPrefix6FoldASCII(text, "insert")
}

func matchPrefix6FoldASCII(s, lower string) bool {
	for i := range 6 {
		b := s[i]
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		if b != lower[i] {
			return false
		}
	}
	return true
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
	types     []sqlast.SQLType
	checks    []rbacRequirement
}

func (s *Session) execMutation(ctx context.Context, text string, args []any) (Result, error) {
	m := s.writeScratch
	s.writeScratch = nil
	if m == nil {
		m = new(mutationScratch)
	} else if p := &m.prepared; p.statement != nil {
		if s.state == SessionIdle && s.conn.memory != nil && m.sources[0] == text && p.tempEpoch == s.conn.tempEpoch() {
			result, err := p.execLocal(ctx, args)
			if err == nil {
				s.writeScratch = m
				return result, nil
			}
			if closeErr := p.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
			return result, err
		}
		// The retired plan borrowed the parser and source. Release the plan
		// before either can be overwritten by a different statement.
		p.statement.parser = nil
		if err := p.Close(); err != nil {
			return Result{}, s.fail(err)
		}
		m.statement = stmt{}
		m.tree = sqlast.Statement{}
	}
	reuse := readScratch{parser: &m.parser, tree: &m.tree, stmt: &m.statement, hook: s.parserHook(ctx), kinds: m.kinds, types: m.types, checks: m.checks, dml: &m.compiler}
	before := s.conn.pinnedLayoutToken()
	epoch := s.conn.tempEpoch()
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
	result, err := p.execLocal(ctx, args)
	keep := err == nil && st.parser == &m.parser && st.mutation != nil && !st.mutationCTE && st.triggerPlan == nil
	if keep {
		size, ok := m.parser.SessionReadRetainedBytes()
		keep = ok && size <= 64<<10
	}
	// Only retain a single simple in-memory point mutation. Rebind every
	// call and drop it on a catalog change, BEGIN or failed execution.
	if keep && s.reusePointMutation(st, epoch) {
		p.tempEpoch = epoch
		s.writeScratch = m
		return result, nil
	}
	if keep {
		// Retain storage only. Bindings, parameter classifications and access
		// checks must be derived afresh, including after a savepoint rollback.
		st.parser = nil
		if cap(st.paramKinds) <= 128 {
			m.kinds, m.types = st.paramKinds[:0], st.paramColumnTypes[:0]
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

func (s *Session) reusePointMutation(st *stmt, epoch uint64) bool {
	if s.state != SessionIdle || s.conn.memory == nil || epoch != s.conn.tempEpoch() ||
		!st.pointCandidate || !st.serialMutationSafe || st.views != nil || st.query != nil || len(st.dependencies) > 1 {
		return false
	}
	var name string
	switch st.tree.Kind {
	case sqlast.KindUpdate:
		name = st.tree.Update.Table
	case sqlast.KindDelete:
		name = st.tree.Delete.Table
	default:
		return false
	}
	tbl := s.conn.lookupTempTable(name)
	return tbl != nil && !tbl.syntheticPK && len(tbl.primaries) <= 1 && tbl.meta.PrimaryKey == st.pointPath && !tbl.meta.hasTriggerActions()
}
