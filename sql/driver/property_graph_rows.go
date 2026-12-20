package driver

import (
	"context"
	"errors"
	"fmt"
)

// GraphRows borrows the two indexed tables for one WithGraphRows callback.
type GraphRows struct{ walk *graphWalk }

// WithGraphRows pins both tables for an explicit export or analysis. The
// callback is synchronous. Do not retain rows or reenter the session.
func (s *Session) WithGraphRows(ctx context.Context, name string, fn func(*GraphRows) error) error {
	if err := s.ready(ctx); err != nil {
		return s.fail(err)
	}
	g := s.conn.sessionGraphs()
	var p *propertyGraph
	if g != nil {
		p = g.names[name]
	}
	if p == nil {
		var err error
		p, err = s.conn.lookupPersistentPropertyGraph(ctx, name)
		if err != nil {
			return s.fail(err)
		}
	}
	if p == nil {
		return s.fail(fmt.Errorf("vibedb: unknown session graph %q", name))
	}
	if fn == nil {
		return s.fail(errors.New("vibedb: missing graph row visitor"))
	}
	if g == nil {
		g = s.conn.attachSessionGraphsIfNeeded()
	}
	if s.conn.open || g.active != nil {
		return ErrCursorOpen
	}
	defer g.finish()
	if err := g.pin(ctx, p, true); err != nil {
		return s.fail(err)
	}
	w := &g.work
	if err := w.checkIndexBudget(); err != nil {
		return s.fail(err)
	}
	w.ctx = ctx
	g.active = w.graph
	r := &GraphRows{walk: w}
	s.conn.open = true
	defer func() { s.conn.open = false; r.walk = nil }()
	if err := fn(r); err != nil {
		return s.fail(err)
	}
	return nil
}

// NodeCount counts vertices, including isolated vertices.
func (r *GraphRows) NodeCount() uint32 { return r.walk.count }

// AppendNeighbors appends one directed adjacency row. Parallel edges repeat
// their target. A missing vertex returns ErrGraphVertex so a dense export
// cannot silently turn a gap in the ID space into an isolated vertex.
func (r *GraphRows) AppendNeighbors(dst []uint32, id uint32, incoming bool) ([]uint32, error) {
	w := r.walk
	if w == nil {
		return dst, ErrSessionClosed
	}
	if err := w.ctx.Err(); err != nil {
		return dst, err
	}
	if incoming && w.edges == nil && w.indexes.target == "" {
		return dst, errors.New("vibedb: incoming graph reads require an exact destination index")
	}
	if ok, err := w.contains(id); err != nil {
		return dst, err
	} else if !ok {
		return dst, ErrGraphVertex
	}
	w.incoming, w.probes = incoming, 0
	w.export, w.exporting, w.exportStart = dst, true, len(dst)
	err := w.expand(id)
	dst = w.export
	w.export, w.exporting = nil, false
	return dst, err
}

// ErrGraphVertex identifies a missing vertex in a requested adjacency row.
var ErrGraphVertex = errors.New("vibedb: missing graph vertex")
