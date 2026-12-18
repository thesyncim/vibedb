package driver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
)

// ProcedureCursors owns the portals in a single CALL. OPEN drains and
// detaches the projection before releasing its statement, so later DML and
// other OPENs on the same connection cannot change its snapshot.
type ProcedureCursors struct {
	Registry *PortalRegistry
	slots    []procedurePortal
	depth    int
	bytes    int64
}

type procedurePortal struct {
	namebuf             []byte
	schema              []query.OutputColumn
	id, depth, position int
	columns             []string
	cells               []query.Cell
	data                []byte
	bytes               int64
}

const cursorBudget = 64 << 20

// CursorID identifies OPEN steps. Other statements use zero.
func (p *Procedure) CursorID(index int) int {
	if p.block == nil {
		return 0
	}
	return p.block.IntoTargets(index).Cursor
}

func (p *procedurePortal) Cell(i int) query.Cell { return p.cells[(p.position-1)*len(p.columns)+i] }
func (p *procedurePortal) Next() bool            { p.position++; return p.position <= len(p.cells)/len(p.columns) }
func (p *procedurePortal) Close() error {
	clear(p.columns)
	clear(p.cells)
	clear(p.schema)
	*p = procedurePortal{namebuf: p.namebuf[:0], schema: p.schema[:0], columns: p.columns[:0], cells: p.cells[:0], data: p.data[:0]}
	if cap(p.namebuf) > 256 || cap(p.schema) > 64 || cap(p.cells)*64+cap(p.data)+cap(p.columns)*16 > 64<<10 {
		*p = procedurePortal{}
	}
	return nil
}

// OpenCursor consumes rows and closes the source on every path. The limit
// covers logical cell storage and payloads across all open portals.
func (s *ProcedureCursors) OpenCursor(ctx context.Context, id int, columns []string, rows procedureRows) (err error) {
	return s.OpenCursorSchema(ctx, id, columns, rows, nil)
}

func (s *ProcedureCursors) OpenCursorSchema(ctx context.Context, id int, columns []string, rows procedureRows, schema []query.OutputColumn) (err error) {
	var p *procedurePortal
	defer func() {
		if e := rows.Close(); e != nil {
			err = errors.Join(e, err)
		}
		if p != nil {
			if err != nil {
				_ = p.Close()
			} else {
				p.id = id
				p.depth = s.depth
				s.bytes += p.bytes
			}
		}
	}()
	for i := range s.slots {
		if s.slots[i].id == id {
			return &wasmFuncError{"42P03", "cursor already open"}
		}
		if p == nil && s.slots[i].id == 0 {
			p = &s.slots[i]
		}
	}
	if len(columns) == 0 {
		return &wasmFuncError{"42804", "cursor requires a projection"}
	}
	if p == nil {
		s.slots = append(s.slots, procedurePortal{})
		p = &s.slots[len(s.slots)-1]
	}
	if r := s.Registry; r != nil && cap(p.columns) == 0 && len(r.spare) > 0 {
		last := len(r.spare) - 1
		*p = r.spare[last]
		r.spare[last] = procedurePortal{}
		r.spare = r.spare[:last]
	}
	// Even an empty projection owns metadata. Count it toward the same
	// limit so repeated exports cannot retain unlimited empty portals.
	p.bytes = 128 + int64(len(columns))*16 + int64(len(schema))*128
	for _, name := range columns {
		p.bytes += int64(len(name))
	}
	if p.bytes+s.bytes > cursorBudget {
		return &wasmFuncError{"54000", "procedure cursor storage exceeded"}
	}
	p.columns = append(p.columns, columns...)
	p.schema = append(p.schema, schema...)
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		for i := range columns {
			cell := rows.Cell(i)
			payload := query.OwnedCellBytes(cell)
			p.bytes += 64 + payload
			if p.bytes+s.bytes > cursorBudget {
				return &wasmFuncError{"54000", "procedure cursor storage exceeded"}
			}
			// Cells point into their arena. Growing via append would copy
			// earlier bytes while still pinning every previous backing array.
			if int(payload) > cap(p.data)-len(p.data) {
				p.data = make([]byte, 0, max(int(payload), min(64<<10, max(256, cap(p.data)*2))))
			}
			cell, p.data = query.OwnCellInto(p.data, cell)
			p.cells = append(p.cells, cell)
		}
	}
	return nil
}

func (s *ProcedureCursors) closePortal(p *procedurePortal) {
	s.bytes -= p.bytes
	_ = p.Close()
}

// ResetCursors also drops unclosed portals on an early RETURN or error.
func (s *ProcedureCursors) ResetCursors() {
	for i := range s.slots {
		s.closePortal(&s.slots[i])
	}
	if cap(s.slots) > 4 {
		s.slots = nil
	}
	s.depth = 0
	s.Registry = nil
}

// BeginCursorScope tracks a subtransaction created for an EXCEPTION block.
func (s *ProcedureCursors) BeginCursorScope() { s.depth++ }

// EndCursorScope rolls back new portals only. FETCH on an older portal
// remains advanced even when a nested block fails.
func (s *ProcedureCursors) EndCursorScope(failed bool) {
	for i := range s.slots {
		p := &s.slots[i]
		if p.id != 0 && p.depth == s.depth {
			if failed {
				s.closePortal(p)
			} else {
				p.depth--
			}
		}
	}
	s.depth--
}

// ExecCursor handles FETCH, MOVE and CLOSE for both embedded and remote CALLs.
func (s *ProcedureCursors) ExecCursor(ctx context.Context, id int, t sqlfunc.IntoTargets, locals []sqlfunc.Value) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	for i := range s.slots {
		p := &s.slots[i]
		if p.id != id {
			continue
		}
		if t.Count == 0 && !t.Move {
			s.closePortal(p)
			return false, nil
		}
		n := len(p.cells) / len(p.columns)
		old := p.position
		switch t.Direction {
		case sqlfunc.FetchNext:
			p.position++
		case sqlfunc.FetchPrior:
			p.position--
		case sqlfunc.FetchFirst:
			p.position = 1
		case sqlfunc.FetchLast:
			p.position = n
		case sqlfunc.FetchAbsolute:
			p.position = t.Offset
			if p.position < 0 {
				p.position += n + 1
			}
		case sqlfunc.FetchRelative, sqlfunc.MoveCount:
			p.position += min(n+1, max(-n-1, t.Offset))
		}
		p.position = min(n+1, max(0, p.position))
		found := p.position > 0 && p.position <= n
		if t.Move {
			if t.Direction == sqlfunc.MoveCount && t.Offset != 0 {
				found = n > 0 && (t.Offset > 0 && old < n || t.Offset < 0 && old > 1)
			}
			return found, nil
		}
		return found, assignProcedureRow(t, locals, p.columns, p, found)
	}
	return false, &wasmFuncError{"34000", "cursor is not open"}
}
