package gateway

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// The extended protocol normally opens an implicit transaction. A live
// graph establishes its own validated read cut, so execute it on its own.
// Ordinary reads and exported graphs keep the normal transaction policy.
func (p *postgresStatement) RequiresAutocommit() bool {
	if !p.local || p.session == nil || !p.referencesGraph || (p.explain && !p.analyze) {
		return false
	}
	if p.singleGraphName != "" {
		if p.session.liveGraphs != nil {
			if _, ok := p.session.liveGraphs.names[p.singleGraphName]; ok {
				return true
			}
		}
		if p.session.backend != nil && p.session.backend.Executor != nil && p.session.backend.Executor.catalog != nil {
			if _, ok := p.session.backend.Executor.catalog.Current().PropertyGraph(p.singleGraphName); ok {
				return true
			}
		}
		if p.session.graph != nil {
			if ng, ok := p.session.graph.(query.NamedGraph); ok && ng.Name == p.singleGraphName {
				return false
			}
		}
		return p.session.backend != nil && p.session.backend.Executor != nil
	}
	return p.compiled.ReferencesGraph(func(name string) bool {
		if p.session.liveGraphs != nil {
			if _, ok := p.session.liveGraphs.names[name]; ok {
				return true
			}
		}
		if p.session.backend != nil && p.session.backend.Executor != nil && p.session.backend.Executor.catalog != nil {
			if _, ok := p.session.backend.Executor.catalog.Current().PropertyGraph(name); ok {
				return true
			}
		}
		if p.session.graph != nil {
			if ng, ok := p.session.graph.(query.NamedGraph); ok && ng.Name == name {
				return false
			}
		}
		return p.session.backend != nil && p.session.backend.Executor != nil
	})
}

func (p *liveGraphStatement) RequiresAutocommit() bool { return true }

// Only source-free scalar queries may open live graph reads. Validate after
// every projection has run and before making even the first row visible.
func (p *postgresStatement) runScalar(ctx context.Context, exec *query.Exec, args []any) (query.Cursor, error) {
	g := p.session.liveGraphs
	if g == nil {
		return p.compiled.RunInto(exec, query.Source{}, args)
	}
	defer g.finish()
	cursor, err := p.compiled.RunInto(exec, query.Source{}, args)
	if err == nil && g.active != "" {
		err = g.validate(ctx)
	}
	return cursor, err
}

func (s *postgresSession) liveGraphDDL(t *sqlast.Statement) bool {
	if t.Kind == sqlast.KindCreatePropertyGraph {
		return t.CreatePropertyGraph.Temporary
	}
	if t.Kind == sqlast.KindDropPropertyGraph && s.liveGraphs != nil && t.DropPropertyGraph != nil {
		_, ok := s.liveGraphs.names[t.DropPropertyGraph.Name]
		return ok
	}
	return false
}

type liveGraphStatement struct {
	s    *postgresSession
	tree *sqlast.Statement
}

func (p *liveGraphStatement) Kind() sqlast.Kind                                          { return p.tree.Kind }
func (p *liveGraphStatement) SessionLocal() bool                                         { return true }
func (p *liveGraphStatement) ReturnsRows() bool                                          { return false }
func (p *liveGraphStatement) NumParams() int                                             { return 0 }
func (p *liveGraphStatement) ParamKind(int) driver.ParamKind                             { return driver.ParamInvalid }
func (p *liveGraphStatement) ParamPosition(int) int                                      { return 0 }
func (p *liveGraphStatement) Columns() []string                                          { return nil }
func (p *liveGraphStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn { return dst }
func (p *liveGraphStatement) QueryInto(context.Context, []any, *pgwire.BackendRows) error {
	return errors.New("gateway: graph declarations return no rows")
}
func (p *liveGraphStatement) Close() error { p.s = nil; return nil }
func (p *liveGraphStatement) Exec(ctx context.Context, args []any) (driver.Result, error) {
	var r driver.Result
	s := p.s
	if s == nil || s.state == driver.SessionClosed {
		return r, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return r, driver.ErrTransactionFailed
	}
	if s.state != driver.SessionIdle {
		return r, driver.ErrDDLInTransaction
	}
	if err := ctx.Err(); err != nil {
		return r, err
	}
	if len(args) != 0 {
		return r, ErrPlanParameters
	}
	g := s.liveGraphs
	if drop := p.tree.DropPropertyGraph; drop != nil {
		if g != nil {
			if _, ok := g.names[drop.Name]; ok {
				delete(g.names, drop.Name)
				g.answer.ready = false
				g.plan = liveGraphPlan{}
				if len(g.names) == 0 {
					s.liveGraphs.close()
					s.liveGraphs = nil
				}
				return r, nil
			}
		}
		if drop.IfExists {
			return r, nil
		}
		return r, fmt.Errorf("gateway: unknown session graph %q", drop.Name)
	}
	transport, ok := s.backend.Executor.client.(*ReplicatedSQLTransport)
	if !ok || transport == nil || transport.Executor == nil {
		return r, ErrReplicatedRoute
	}
	create := p.tree.CreatePropertyGraph
	if g == nil {
		g = &liveGraphCatalog{s: s, data: transport.Executor, names: make(map[string]driver.SessionGraphDefinition)}
	} else if g.names == nil {
		g.names = make(map[string]driver.SessionGraphDefinition)
	}
	if _, exists := g.names[create.Name]; exists {
		if create.IfNotExists {
			return r, nil
		}
		return r, fmt.Errorf("gateway: graph %q already exists", create.Name)
	}
	d, err := driver.DescribeSessionGraph(create)
	if err != nil {
		return r, err
	}
	if err := g.check(ctx, d); err != nil {
		return r, err
	}
	plan, err := planLiveGraph(s.backend.Executor.catalog.Current(), d, s.graphBudget())
	if err != nil {
		return r, err
	}
	g.answer.ready = false
	g.plan = plan
	g.names[d.Name] = d
	s.liveGraphs = g
	return r, nil
}
