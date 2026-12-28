package driver

import (
	"context"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// A parser calls this hook synchronously. Between calls it keeps neither
// a request context nor a cancellation flag alive.
type readCancel struct {
	ctx   context.Context
	flag  *query.CancelFlag
	check func() error
}

func (r *readCancel) canceled() error {
	if err := contextCheckpoint(r.ctx); err != nil {
		return err
	}
	if r.flag != nil && r.flag.Canceled() {
		return query.ErrCanceled
	}
	return nil
}

type readScratch struct {
	hook     *readCancel
	parser   *sqlast.Parser
	tree     *sqlast.Statement
	stmt     *stmt
	kinds    []ParamKind
	types    []sqlast.SQLType
	checks   []rbacRequirement
	deps     []physicalDependency
	compiler query.ReadScratch
	dml      *query.DMLScratch
}

// Never let the convenience API become an unbounded plan cache. Own the
// text (it may be a small substring of a large request) and recycle parser
// arenas only after the previous cursor and statement are both closed.
func (s *Session) readForCall(ctx context.Context, text string) (*Prepared, error) {
	c := s.conn
	if s.state != SessionIdle || len(text) > 2048 || (c.db != nil && c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() != 0) {
		return s.Prepare(ctx, text)
	}
	var reuse readScratch
	var p *Prepared
	var owned []byte
	if old := s.lastRead; old != nil {
		if string(s.lastSQL) == text && ((c.memory != nil && old.tempEpoch == c.tempEpoch()) || old.LayoutCurrent()) {
			return old, nil
		}
		previous := s.lastSQL
		s.lastRead, s.lastSQL = nil, nil
		p = old
		st := old.statement
		reuse.parser, st.parser = st.parser, nil
		reuse.tree, reuse.stmt, reuse.kinds, reuse.types = st.tree, st, st.paramKinds, st.paramColumnTypes
		clear(st.rbacChecks)
		reuse.checks = st.rbacChecks[:0]
		clear(st.dependencies)
		reuse.deps = st.dependencies[:0]
		if reuse.compiler.Take(st.query) {
			st.query = nil
			owned = previous[:0]
		}
		if err := old.Close(); err != nil {
			return nil, err
		}
	}
	if reuse.parser == nil {
		reuse.parser = new(sqlast.Parser)
		reuse.tree = new(sqlast.Statement)
	}
	// Only a successfully retired direct read can donate its source.
	// All parser, statement and cursor views borrow these bytes until
	// retirement. Failed or non-reusable preparations drop the buffer.
	owned = append(owned, text...)
	text = byteview.String(owned)
	reuse.hook = s.parserHook(ctx)
	before := c.pinnedLayoutToken()
	st, err := c.prepareWithParser(ctx, text, false, nil, &reuse)
	if err != nil {
		return nil, s.fail(err)
	}
	if p == nil {
		p = new(Prepared)
	}
	*p = Prepared{session: s, statement: st, tempEpoch: c.tempEpoch()}
	p.pinLayout(before)
	// Only direct reads have a small dependency set. DDL, mutation CTEs,
	// virtual catalogs and expanded views follow ordinary cursor ownership.
	if (c.memory != nil || p.LayoutCurrent()) && st.query != nil && st.tree.Kind == sqlast.KindSelect &&
		!st.explain && !st.virtualCatalog && st.views == nil && !st.query.RequiresCatalog() &&
		(serializableDirectRelationSelect(st.tree.Select, st.query.Table()) || st.reusableScalarRead()) {
		if n, ok := reuse.parser.SessionReadRetainedBytes(); ok && n <= 64<<10 {
			if s.prepared == nil {
				s.prepared = make(map[*Prepared]struct{})
			}
			s.prepared[p] = struct{}{}
			s.lastRead, s.lastSQL = p, owned
		}
	}
	return p, nil
}

// Keep small projections without FROM under the same one-plan limit.
// Function values, graph bindings and arguments are evaluated on every call.
func (st *stmt) reusableScalarRead() bool {
	sel := st.tree.Select
	return sel != nil && len(sel.From) == 0 && sel.With == nil && sel.Set == nil &&
		len(sel.Columns) <= 8 && len(st.dependencies) == 0 && sourceIndependentStatement(st.query)
}

// plainTableRead has no other relation or computed output to discover.
// Keep the full dependency and timestamp walks for richer expressions.
func plainTableRead(sel *sqlast.SelectStmt) bool {
	if sel == nil || len(sel.From) != 1 || sel.From[0].Name == "" || len(sel.Windows) != 0 || sel.GroupBy != nil || sel.Distinct || sel.Having != nil || len(sel.OrderBy) != 0 || !serializableDirectRelationSelect(sel, sel.From[0].Name) {
		return false
	}
	for i := range sel.Columns {
		col := &sel.Columns[i]
		if col.Path == nil || col.Scalar != nil || col.Window != nil || col.Agg != sqlast.AggNone || col.AggFilter != nil || len(col.AggOrder) != 0 {
			return false
		}
	}
	return true
}

func (s *Session) parserHook(ctx context.Context) *readCancel {
	c := s.conn
	if ctx.Done() != nil || c.exec.Options.Cancel != nil {
		if s.readCancel == nil {
			hook := new(readCancel)
			hook.check = hook.canceled
			s.readCancel = hook
		}
		return s.readCancel
	}
	return nil
}
