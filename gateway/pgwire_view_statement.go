package gateway

import (
	"context"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/pgwire"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// viewStatement is a prepared statement whose text names views. Its plan
// holds the expanded definitions, so each execution first makes sure they
// are current and prepares again if a view was replaced or dropped.
type viewStatement struct {
	pgwire.BackendStatement
	session    *postgresSession
	text       string
	types      []driver.ParamType
	generation uint64
	// replaced are earlier plans. An open portal may still read from one, so
	// they are closed with the statement.
	replaced []pgwire.BackendStatement
}

// prepareCurrentViews prepares text. If it names views, they are current.
func (s *postgresSession) prepareCurrentViews(ctx context.Context, text string, types []driver.ParamType) (pgwire.BackendStatement, error) {
	if s.backend == nil {
		return s.prepareStatement(ctx, text, types)
	}
	views := s.backend.viewRegistry()
	outer := s.usedViews
	defer func() { s.usedViews = outer }()
	for {
		s.usedViews = false
		generation := views.currentGeneration()
		stmt, err := s.prepareStatement(ctx, text, types)
		if !s.usedViews {
			return stmt, err
		}
		held := s.backend.holdViews(ctx)
		if held == nil && views.currentGeneration() == generation {
			if err != nil {
				return nil, err
			}
			return &viewStatement{BackendStatement: stmt, session: s, text: strings.Clone(text),
				types: slices.Clone(types), generation: generation}, nil
		}
		if err == nil {
			_ = stmt.Close()
		}
		if held != nil {
			return nil, held
		}
	}
}

func (p *viewStatement) follow(ctx context.Context) error {
	s := p.session
	if s.state == driver.SessionClosed || s.state == driver.SessionFailedTransaction {
		return nil // the plan reports it
	}
	if err := s.backend.holdViews(ctx); err != nil {
		return err
	}
	if s.backend.viewRegistry().currentGeneration() == p.generation {
		return nil
	}
	stmt, err := s.prepareFollowingCatalog(ctx, p.text, p.types)
	if err != nil {
		return err
	}
	next, ok := stmt.(*viewStatement)
	if !ok {
		// A table took the view's name.
		next = &viewStatement{BackendStatement: stmt, generation: s.backend.viewRegistry().currentGeneration()}
	}
	if next.NumParams() != p.NumParams() || !slices.Equal(next.Columns(), p.Columns()) ||
		!slices.Equal(next.AppendSchema(nil), p.AppendSchema(nil)) {
		_ = stmt.Close()
		return sqlStateError{"0A000", "cached plan must not change result type"}
	}
	p.replaced = append(p.replaced, p.BackendStatement)
	p.BackendStatement, p.generation = next.BackendStatement, next.generation
	return nil
}

func (p *viewStatement) Exec(ctx context.Context, args []any) (driver.Result, error) {
	for {
		if err := p.follow(ctx); err != nil {
			return driver.Result{}, err
		}
		result, err := p.BackendStatement.Exec(ctx, args)
		if err == nil || !p.outdated(ctx, err) {
			return result, err
		}
	}
}

func (p *viewStatement) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) error {
	for {
		if err := p.follow(ctx); err != nil {
			return err
		}
		err := p.BackendStatement.QueryInto(ctx, args, rows)
		if err == nil || !p.outdated(ctx, err) {
			return err
		}
	}
}

// outdated reports whether err only tells that a view changed after follow. A
// refresh of a materialized view moves it to another table and drops the old
// one, which the plan still names. A statement that finds a table missing has
// returned no row and written nothing, so it can run again.
func (p *viewStatement) outdated(ctx context.Context, err error) bool {
	s := p.session
	return undefinedRelation(err) &&
		s.state != driver.SessionClosed && s.state != driver.SessionFailedTransaction &&
		s.backend.holdViews(ctx) == nil &&
		s.backend.viewRegistry().currentGeneration() != p.generation
}

func (p *viewStatement) Close() error {
	for _, plan := range p.replaced {
		_ = plan.Close()
	}
	p.replaced = nil
	return p.BackendStatement.Close()
}

func (p *viewStatement) ReusableForParse() bool {
	r, ok := p.BackendStatement.(pgwire.BackendStatementParseReuser)
	return ok && r.ReusableForParse() && p.session.backend.viewRegistry().currentGeneration() == p.generation
}

func (p *viewStatement) ParamType(i int) driver.ParamType {
	if t, ok := p.BackendStatement.(pgwire.BackendStatementParamTyper); ok {
		return t.ParamType(i)
	}
	return driver.ParamTypeUnspecified
}

func (p *viewStatement) ParamTypePosition(i int) int {
	if t, ok := p.BackendStatement.(pgwire.BackendStatementParamTypePositioner); ok {
		return t.ParamTypePosition(i)
	}
	return -1
}

func (p *viewStatement) ParamTypeTargetDefault(i int) bool {
	t, ok := p.BackendStatement.(pgwire.BackendStatementParamTypeTargetDefaulter)
	return ok && t.ParamTypeTargetDefault(i)
}

func (p *viewStatement) SessionLocal() bool {
	l, ok := p.BackendStatement.(pgwire.BackendStatementSessionLocal)
	return ok && l.SessionLocal()
}

func (p *viewStatement) RequiresAutocommit() bool {
	a, ok := p.BackendStatement.(pgwire.BackendStatementAutocommit)
	return ok && a.RequiresAutocommit()
}

func (p *viewStatement) RetainedBytes() (int, bool) {
	r, ok := p.BackendStatement.(pgwire.BackendStatementRetainedBytes)
	if !ok {
		return 0, false
	}
	n, ok := r.RetainedBytes()
	return n + len(p.text) + len(p.types), ok
}

// planOf is the statement under a view wrapper.
func planOf(stmt pgwire.BackendStatement) pgwire.BackendStatement {
	if v, ok := stmt.(*viewStatement); ok {
		return v.BackendStatement
	}
	return stmt
}
