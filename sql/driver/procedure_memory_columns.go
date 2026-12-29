package driver

import (
	"context"

	ast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

// The integer-key column store is already in increasing key order. Feed
// narrow projections straight into the portal, without a document, segment,
// sort run or intermediate result. A cell only lives until appendRow copies it.
type cursorColumns struct {
	m         *memoryRows
	slots     [8]int
	raw       [8][20]byte
	schema    [8]query.OutputColumn
	row, step int
}

func (s *stmt) openColumns(ctx context.Context, call *procedureCall, m *memoryRows) (bool, error) {
	d := m.columns
	opts := &s.conn.exec.Options
	t := s.tree.Select
	if d == nil || d.keys != nil || opts.ResultRows > 0 || opts.ResultBytes > 0 || opts.Cancel.Canceled() || t.Where != nil || t.Limit != nil || t.Offset != nil || len(t.OrderBy) > 1 || len(t.Columns) > 8 || len(t.Columns) != len(s.query.Columns()) {
		return false, nil
	}
	plain := *t
	plain.OrderBy = nil
	if !plainTableRead(&plain) {
		return false, nil
	}
	slot := func(p *ast.PathExpr) int {
		if p == nil || len(p.Segments) != 1 || p.Segments[0].IsIndex {
			return -1
		}
		return d.index(p.Segments[0].Key)
	}
	var slots [8]int
	for i, c := range t.Columns {
		slots[i] = slot(c.Path)
		if slots[i] < 0 {
			return false, nil
		}
	}
	row, step := -1, 1
	if len(t.OrderBy) == 1 {
		k := t.OrderBy[0]
		if k.Output != 0 || k.Scalar != nil || slot(k.Path) != d.primary {
			return false, nil
		}
		if k.Desc {
			row, step = m.count, -1
		}
	}
	// No statement runs while this projection is being copied.
	var r *cursorColumns
	if b := s.conn.portals.buffers; b != nil && b.reader.m == nil {
		r = &b.reader
	} else {
		if call.reader == nil {
			call.reader = new(cursorColumns)
		}
		r = call.reader
	}
	r.m, r.slots, r.row, r.step = m, slots, row, step
	return true, call.OpenCursorSchema(ctx, call.openID, s.query.Columns(), r, s.query.AppendSchema(r.schema[:0]))
}

func (r *cursorColumns) Next() bool {
	r.row += r.step
	return r.row >= 0 && r.row < r.m.count
}

func (r *cursorColumns) Cell(i int) query.Cell {
	d, k := r.m.columns, r.slots[i]
	f := &d.fields[k]
	if f.text != nil {
		return f.text.values[f.code(r.row)]
	}
	_, cell := query.AppendInt64Cell(r.raw[i][:0], d.integer(k, r.row, r.m.first))
	return cell
}

func (r *cursorColumns) Close() error {
	*r = cursorColumns{}
	return nil
}
