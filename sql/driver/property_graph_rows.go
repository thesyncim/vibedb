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
	return r.neighbors(dst, id, incoming, nil)
}

// VisitNeighborBatches streams one adjacency row through caller storage.
// Each batch is valid only during visit. An error can follow earlier batches.
// The visitor must not reenter the session or retain the slice.
func (r *GraphRows) VisitNeighborBatches(id uint32, incoming bool, buf []uint32, visit func([]uint32) error) error {
	if len(buf) == 0 || visit == nil {
		return errors.New("vibedb: missing adjacency buffer or visitor")
	}
	_, err := r.neighbors(buf[:0:len(buf)], id, incoming, visit)
	return err
}

func (r *GraphRows) neighbors(dst []uint32, id uint32, incoming bool, visit func([]uint32) error) ([]uint32, error) {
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
	if visit != nil && w.Limit >= 0 && int64(cap(dst)) > w.Limit/4 {
		dst = dst[: 0 : w.Limit/4]
	}
	w.export, w.exporting, w.exportStart, w.exportBatch = dst, true, len(dst), visit
	defer func() { w.export, w.exporting, w.exportBatch = nil, false, nil }()
	err := w.expand(id)
	dst = w.export
	if err == nil && visit != nil && len(dst) > 0 {
		err = visit(dst)
	}
	return dst, err
}

// ErrGraphVertex identifies a missing vertex in a requested adjacency row.
var ErrGraphVertex = errors.New("vibedb: missing graph vertex")
