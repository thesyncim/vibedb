package driver

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
)

// ProcedureCursors owns the portals in a single CALL. OPEN drains and
// detaches the projection before releasing its statement, so later DML and
// other OPENs on the same connection cannot change its snapshot.
type ProcedureCursors struct {
	Registry *PortalRegistry
	slots    []procedurePortal
	local    *localPortalScratch
	depth    int
	bytes    int64
}

type portalPrefix struct {
	cells [256]query.Cell
	data  [4096]byte
}

// A detached procedure-local snapshot can borrow a cleared scratch slot.
// Transaction-scoped exports always use independently owned slots.
var localPortals scratchlease.WithFirst[localPortalScratch]

// A wide lease follows its portal on export. While open it holds the
// narrow inline slices to restore on CLOSE. Only cleared, detached slices
// can enter the idle pool.
type portalMetadata struct {
	columns []string
	schema  []query.OutputColumn
}

// One shared idle budget of 32K column/schema pairs accommodates a single
// outlier or many smaller cursors. Live snapshots own their own storage.
const idleColumnBudget = 32 << 10

var wideHeaders scratchlease.Elastic[portalMetadata]
var idleColumnPairs atomic.Int64

func (p *procedurePortal) borrowHeaders(columns, schema int) {
	h := wideHeaders.Get()
	if h == nil {
		h = new(portalMetadata)
	} else {
		idleColumnPairs.Add(-int64(max(cap(h.columns), cap(h.schema))))
	}
	if cap(h.columns) < columns {
		h.columns = make([]string, 0, columns)
	}
	if cap(h.schema) < schema {
		h.schema = make([]query.OutputColumn, 0, schema)
	}
	p.columns, h.columns = h.columns, p.columns
	p.schema, h.schema = h.schema, p.schema
	p.wide = h
}

func (p *procedurePortal) releaseHeaders() {
	h := p.wide
	p.wide = nil
	p.columns, h.columns = h.columns, p.columns[:0]
	p.schema, h.schema = h.schema, p.schema[:0]
	n := int64(max(cap(h.columns), cap(h.schema)))
	if idleColumnPairs.Add(n) > idleColumnBudget || !wideHeaders.Put(h) {
		idleColumnPairs.Add(-n)
	}
}

type localPortalScratch struct {
	slot    [1]procedurePortal
	columns [2]string
	schema  [2]query.OutputColumn
	cells   [4]query.Cell
	data    [64]byte
	spool   query.PortalSpool
}

var portalPrefixes scratchlease.WithFirst[portalPrefix]
var singlePortalSlots scratchlease.Elastic[[1]procedurePortal]

type procedurePortal struct {
	wide                *portalMetadata
	prefix              *portalPrefix
	spill, spareSpool   *query.PortalSpool
	rowCount            int
	namebuf             []byte
	schema              []query.OutputColumn
	id, depth, position int
	columns             []string
	cells               []query.Cell
	data                []byte
	bytes               int64
}

// Logical payload threshold shared with prior exported portals.
const cursorMemory = 1 << 20

// CursorID identifies OPEN steps. Other statements use zero.
func (p *Procedure) CursorID(index int) int {
	if p.block == nil {
		return 0
	}
	return p.block.IntoTargets(index).Cursor
}

func (p *procedurePortal) Cell(i int) query.Cell {
	if p.spill != nil {
		return p.cells[i]
	}
	return p.cells[(p.position-1)*len(p.columns)+i]
}
func (p *procedurePortal) Next() bool { p.position++; return p.position <= p.rowCount }
func (p *procedurePortal) releasePrefix() {
	if p.prefix != nil {
		portalPrefixes.Release(p.prefix)
		p.prefix = nil
		p.cells = nil
		p.data = nil
	}
}

func (p *procedurePortal) Close() error {
	p.releasePrefix()
	var err error
	if p.spill != nil {
		clear(p.cells[:cap(p.cells)])
		err = p.spill.Close()
		p.spareSpool = p.spill
		p.cells = nil
	}
	clear(p.columns)
	clear(p.cells)
	clear(p.schema)
	if p.wide != nil {
		p.releaseHeaders()
	}
	*p = procedurePortal{spareSpool: p.spareSpool, namebuf: p.namebuf[:0], schema: p.schema[:0], columns: p.columns[:0], cells: p.cells[:0], data: p.data[:0]}
	if cap(p.namebuf) > 256 || cap(p.schema) > 64 || cap(p.cells)*64+cap(p.data)+cap(p.columns)*16 > 64<<10 {
		*p = procedurePortal{}
	}
	return err
}

// OpenCursor consumes rows and closes the source on every path.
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
		if cap(s.slots) == 0 && s.Registry != nil && s.Registry.buffers != nil {
			// Detach while a CALL is active so nested calls cannot alias it.
			b := s.Registry.buffers
			slots := b.slots
			b.slots = nil
			if slots == nil {
				slots = new([4]procedurePortal)
			}
			s.slots = slots[:1]
		} else if cap(s.slots) == 0 && s.Registry == nil {
			f := localPortals.Acquire()
			s.local = f
			f.slot[0] = procedurePortal{columns: f.columns[:0], schema: f.schema[:0], cells: f.cells[:0], data: f.data[:0], spareSpool: &f.spool}
			s.slots = f.slot[:]
		} else if cap(s.slots) == 0 {
			slots := singlePortalSlots.Get()
			if slots == nil {
				slots = new([1]procedurePortal)
			}
			s.slots = slots[:]
		} else {
			s.slots = append(s.slots, procedurePortal{})
		}
		p = &s.slots[len(s.slots)-1]
	}
	if r := s.Registry; r != nil && cap(p.columns) == 0 && len(r.spare) > 0 {
		last := len(r.spare) - 1
		*p = r.spare[last]
		r.spare[last] = procedurePortal{}
		r.spare = r.spare[:last]
	}
	// Allocate tiny cell storage only with the first projection. A reused
	// projection with no cells already outgrew it and goes straight to
	// the pooled prefix on its next row.
	if cap(p.columns) == 0 && len(columns) <= 2 && len(schema) <= 2 {
		small := new(struct {
			columns [2]string
			schema  [2]query.OutputColumn
			name    [40]byte
			cells   [4]query.Cell
			data    [64]byte
		})
		p.columns = small.columns[:0]
		p.schema = small.schema[:0]
		p.namebuf = small.name[:0]
		p.cells = small.cells[:0]
		p.data = small.data[:0]
	}
	// Once this projection would exceed the shared memory threshold,
	// migrate its prefix exactly once and write the remaining rows directly.
	p.bytes = 128 + int64(len(columns))*16 + int64(len(schema))*128
	for _, name := range columns {
		p.bytes += int64(len(name))
	}
	metadata := p.bytes
	limit := int64(cursorMemory) - s.bytes
	if s.Registry != nil {
		limit -= s.Registry.bytes
	}
	if len(columns) > cap(p.columns) || len(schema) > cap(p.schema) {
		p.borrowHeaders(len(columns), len(schema))
	}
	p.columns = append(p.columns, columns...)
	p.schema = append(p.schema, schema...)
	if pages, ok := rows.(*localCursorPages); ok {
		if err := pages.drain(p, limit, metadata); err != nil {
			return err
		}
	} else {
		for rows.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := p.appendRow(rows, limit, metadata); err != nil {
				return err
			}
		}
	}
	if p.spill != nil {
		p.releasePrefix()
		clear(p.cells[:cap(p.cells)])
		p.cells = nil
		return p.spill.Seal()
	}
	return nil
}

func (p *procedurePortal) startSpool() error {
	spool := p.spareSpool
	if spool == nil {
		spool = new(query.PortalSpool)
	}
	if err := spool.Init(len(p.columns)); err != nil {
		return err
	}
	p.spill, p.spareSpool = spool, nil
	return nil
}

func (p *procedurePortal) appendRow(rows procedureRows, limit, metadata int64) error {
	columns := p.columns
	// A single row wider than the prefix always goes to the spool. Stage
	// directly in its decode buffer while OPEN still owns the writer.
	if p.spill == nil && len(columns) > 256 {
		if err := p.startSpool(); err != nil {
			return err
		}
		p.cells = p.spill.StagingRow()[:0]
	}
	start := len(p.cells)
	if p.spill == nil && start+len(columns) > cap(p.cells) && p.prefix == nil && start+len(columns) <= 256 {
		p.prefix = portalPrefixes.Acquire()
		// Narrow portal metadata can still own the old cell array.
		old := p.cells
		p.cells = append(p.prefix.cells[:0], old...)
		clear(old)
		p.data = p.prefix.data[:0]
	}
	onDisk := p.spill != nil && p.spill.Spilled()
	for i := range columns {
		cell := rows.Cell(i)
		p.cells = append(p.cells, cell)
		if !onDisk {
			p.bytes += 64 + query.OwnedCellBytes(cell)
		}
	}
	p.rowCount++
	// Keep tiny snapshots directly addressable. Longer ones are encoded
	// once, in pointer-free blocks that become the file prefix on spill.
	if p.spill == nil && (p.bytes > limit || len(p.cells)+len(columns) > 256 || p.bytes-metadata > 24<<10) {
		if err := p.startSpool(); err != nil {
			return err
		}
	}
	if p.spill != nil {
		if !onDisk && p.bytes > limit {
			if err := p.spill.Spill(); err != nil {
				return err
			}
			p.bytes = metadata
		}
		for base := 0; base < len(p.cells); base += len(columns) {
			if err := p.spill.Append(p.cells[base : base+len(columns)]); err != nil {
				return err
			}
		}
		p.cells = p.cells[:0]
		p.data = nil
		return nil
	}
	for i := start; i < len(p.cells); i++ {
		cell := p.cells[i]
		payload := query.OwnedCellBytes(cell)
		// Cells point into their arena. Growing via append would copy
		// earlier bytes while still pinning every previous backing array.
		if int(payload) > cap(p.data)-len(p.data) {
			p.data = make([]byte, 0, max(int(payload), min(64<<10, max(256, cap(p.data)*2))))
		}
		p.cells[i], p.data = query.OwnCellInto(p.data, cell)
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
	if s.local != nil {
		// A generated name is separately allocated and can outlive CALL.
		s.slots = nil
		localPortals.Release(s.local)
		s.local = nil
	} else if cap(s.slots) == 1 {
		// Generated names can still be borrowed by output parameters.
		s.slots[0].namebuf = nil
		singlePortalSlots.Put((*[1]procedurePortal)(s.slots))
		s.slots = nil
	} else if cap(s.slots) == 4 && s.Registry != nil && s.Registry.buffers != nil {
		slots := (*[4]procedurePortal)(s.slots[:4])
		clear(slots[:])
		s.Registry.buffers.slots = slots
		s.slots = nil
	} else if cap(s.slots) > 4 {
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
		n := p.rowCount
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
		if found && p.spill != nil {
			var err error
			p.cells, err = p.spill.Row(p.position - 1)
			if err != nil {
				p.position = old
				return false, err
			}
		}
		return found, assignProcedureRow(t, locals, p.columns, p, found)
	}
	return false, &wasmFuncError{"34000", "cursor is not open"}
}
