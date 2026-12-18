package driver

import (
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

// PortalRegistry owns detached cursor snapshots for one explicit transaction.
// Marks record creation order only. A rollback does not rewind a prior FETCH.
type PortalRegistry struct {
	buffers *portalBuffers
	entries []exportedPortal
	spare   []procedurePortal
	serial  uint64
	bytes   int64
}

// Grow only on the first OPEN inside a transaction. The common narrow
// projections can recycle their detached storage across short connections.
type portalBuffers struct {
	frame      *sqlFuncScratch
	slots      *[4]procedurePortal
	reader     cursorColumns
	schema     [4]query.OutputColumn
	result     query.Result
	projection *columnProjection
	entries    [4]exportedPortal
	spare      [4]procedurePortal
	count      int
}

// Keep one process-wide lease for a short report. It is zero-initialized
// storage, with no startup constructors. Concurrent owners grow independently.
type firstPortalBuffers struct {
	b     portalBuffers
	slots [4]procedurePortal
	small [4]struct {
		columns [2]string
		schema  [2]query.OutputColumn
		cells   [4]query.Cell
		data    [64]byte
		name    [40]byte
	}
	output     query.SingleRowBuffer
	projection smallColumnProjection
	frame      sqlFuncScratch
	eval       sqlfunc.EvalScratch
	values     [16]sqlfunc.Value
	raw        [128]byte
}

var firstPortals firstPortalBuffers
var firstPortalsBusy atomic.Bool
var freePortalBuffers atomic.Pointer[portalBuffers]

func (f *firstPortalBuffers) bind() *portalBuffers {
	b := &f.b
	b.slots = &f.slots
	b.count = len(f.small)
	for i := range f.small {
		v := &f.small[i]
		b.spare[i] = procedurePortal{columns: v.columns[:0], schema: v.schema[:0], cells: v.cells[:0], data: v.data[:0], namebuf: v.name[:0]}
	}
	b.result = f.output.Result()
	b.projection = f.projection.bind()
	f.eval.BindFrame(f.values[:8:8], f.values[8:], nil)
	f.frame.eval = &f.eval
	f.frame.extBuf = f.raw[:0]
	b.frame = &f.frame
	return b
}

func (r *PortalRegistry) acquireBuffers() {
	if r.buffers != nil || r.entries != nil || r.spare != nil {
		return
	}
	var b *portalBuffers
	if firstPortalsBusy.CompareAndSwap(false, true) {
		b = firstPortals.bind()
	} else if b = freePortalBuffers.Swap(nil); b == nil {
		b = new(portalBuffers)
	}
	r.buffers = b
	r.entries = b.entries[:0]
	r.spare = b.spare[:b.count]
}

// Only borrow these buffers for CALLs exporting cursors. Their lifetime
// is the connection's, so the caller may leave a portal open after CALL.
func (c *conn) borrowPortalBuffers() {
	if c.portals.buffers != nil {
		return
	}
	c.portals.acquireBuffers()
	b := c.portals.buffers
	if b == nil {
		return
	}
	if cap(c.rowset.schema) == 0 {
		c.rowset.schema = b.schema[:0]
	}
	if cap(c.exec.Result.Columns) == 0 && c.exec.Result.ReuseCapacityBytes() == 0 {
		c.exec.Result, b.result = b.result, query.Result{}
	}
	if c.temps != nil && c.temps.spareProjection == nil {
		c.temps.spareProjection, b.projection = b.projection, nil
	}
}

func (c *conn) returnPortalBuffers() {
	b := c.portals.buffers
	if b == nil || b == &firstPortals.b {
		return
	}
	clear(b.schema[:])
	c.exec.Result.ResetForReuse(2048)
	b.result, c.exec.Result = c.exec.Result, query.Result{}
	if c.temps != nil {
		if p := c.temps.spareProjection; p != nil && cap(p.slots) <= 2 && cap(p.scratch) <= 256 {
			clear(p.scratch[:cap(p.scratch)])
			b.projection, c.temps.spareProjection = p, nil
		}
	}
}

// release is called only after the connection has closed every row lease.
func (r *PortalRegistry) release() {
	r.Reset()
	if r.buffers == &firstPortals.b {
		*r = PortalRegistry{}
		firstPortals = firstPortalBuffers{}
		firstPortalsBusy.Store(false)
		return
	}
	if b := r.buffers; b != nil {
		clear(b.entries[:]) // entries may have moved to a larger slice
		b.count = 0
		for i := range r.spare {
			if b.count == len(b.spare) {
				break
			}
			p := &r.spare[i]
			if cap(p.cells) <= 4 && cap(p.data) <= 256 && cap(p.schema) <= 4 && cap(p.columns) <= 4 && p.spareSpool == nil {
				clear(p.namebuf[:cap(p.namebuf)])
				clear(p.data[:cap(p.data)])
				clear(p.cells[:cap(p.cells)])
				b.spare[b.count] = *p
				b.count++
			}
		}
		clear(b.spare[b.count:])
		*r = PortalRegistry{}
		freePortalBuffers.CompareAndSwap(nil, b)
	}
}

type exportedPortal struct {
	name   string
	serial uint64
	procedurePortal
}

func (r *PortalRegistry) Mark() uint64 { return r.serial }
func (r *PortalRegistry) Reset() {
	r.RollbackTo(0)
	r.serial = 0
	if cap(r.entries) > 8 {
		r.entries = nil
	}
}
func (r *PortalRegistry) RollbackTo(mark uint64) {
	for len(r.entries) > 0 && r.entries[len(r.entries)-1].serial > mark {
		r.remove(len(r.entries) - 1)
	}
}
func (r *PortalRegistry) remove(i int) {
	r.bytes -= r.entries[i].bytes
	// Return up to four small cleared projection buffers to this
	// connection. No active registry entry or result borrows them now.
	p := &r.entries[i].procedurePortal
	_ = p.Close()
	if len(r.spare) < 4 && cap(p.columns) > 0 {
		r.spare = append(r.spare, *p)
	}
	r.entries = append(r.entries[:i], r.entries[i+1:]...)
	clear(r.entries[len(r.entries) : len(r.entries)+1])
}

// NamesSince returns caller-owned names in declaration order.
func (r *PortalRegistry) NamesSince(mark uint64) []string {
	var names []string
	for _, p := range r.entries {
		if p.serial > mark {
			names = append(names, strings.Clone(p.name))
		}
	}
	return names
}

// AppendBorrowedNamesSince appends names in declaration order. The caller
// must exclude registry mutations until it has finished reading the names.
func (r *PortalRegistry) AppendBorrowedNamesSince(dst []string, mark uint64) []string {
	i := len(r.entries)
	for i > 0 && r.entries[i-1].serial > mark {
		i--
	}
	for ; i < len(r.entries); i++ {
		dst = append(dst, r.entries[i].name)
	}
	return dst
}

func (r *PortalRegistry) find(name string) *exportedPortal {
	for i := range r.entries {
		if r.entries[i].name == name {
			return &r.entries[i]
		}
	}
	return nil
}

func (s *ProcedureCursors) portalOwner() *ProcedureCursors { return s }
func (p *Procedure) exportPortals(executor sqlfunc.MutationExecutor, inputs []sqlfunc.Value) error {
	var s *ProcedureCursors
	if call, ok := executor.(*procedureCall); ok {
		s = &call.ProcedureCursors
	} else if owner, ok := executor.(interface{ portalOwner() *ProcedureCursors }); ok {
		s = owner.portalOwner()
	} else {
		return nil
	}
	r := s.Registry
	for i, param := range p.spec.Params {
		if param.Type != "REFCURSOR" || param.Mode == "" {
			continue
		}
		for j := range s.slots {
			slot := &s.slots[j]
			if slot.id != i+1 {
				continue
			}
			serial := uint64(i + 1)
			if r != nil {
				r.serial++
				serial = r.serial
			}
			if inputs[i].Kind == sqlfunc.KindNull {
				for {
					slot.namebuf = append(slot.namebuf[:0], "<unnamed portal "...)
					slot.namebuf = strconv.AppendUint(slot.namebuf, serial, 10)
					slot.namebuf = append(slot.namebuf, '>')
					name := byteview.String(slot.namebuf)
					if r == nil || r.find(name) == nil {
						inputs[i] = sqlfunc.TextValue(slot.namebuf)
						break
					}
					r.serial++
					serial = r.serial
				}
			}
			if r == nil {
				break
			}
			// The registry exclusively owns the slot and its name until
			// removal. Clone caller text before releasing the VM frame.
			if len(slot.namebuf) == 0 {
				slot.namebuf = append(slot.namebuf, inputs[i].Bytes...)
			}
			name := byteview.String(slot.namebuf)
			if r.find(name) != nil {
				return &wasmFuncError{"42P03", "cursor already exists"}
			}

			s.bytes -= slot.bytes
			slot.bytes += int64(len(name))
			previous := r.entries
			r.entries = append(r.entries, exportedPortal{name, serial, *slot})
			if len(previous) == cap(previous) && r.buffers != nil {
				clear(r.buffers.entries[:])
			}
			r.bytes += slot.bytes
			*slot = procedurePortal{}
			break
		}
	}
	return nil
}

// PortalCommand is a session-local SQL FETCH or CLOSE.
type PortalCommand struct {
	Name         string
	IsClose, All bool
	count        int
	backwards    bool
	direction    string
}

// ParsePortalCommand recognizes transaction cursor commands before the
// ordinary SQL planner resolves table names.
func ParsePortalCommand(text string) (PortalCommand, bool, error) {
	var c PortalCommand
	text = strings.TrimSpace(text)
	if len(text) < 5 || !(strings.EqualFold(text[:5], "fetch") || strings.EqualFold(text[:5], "close")) || len(text) > 5 && !strings.ContainsRune(" \t\n\r;", rune(text[5])) {
		return c, false, nil
	}
	c.IsClose = strings.EqualFold(text[:5], "close")
	t := strings.TrimSpace(strings.TrimSuffix(text[5:], ";"))
	bad := func() (PortalCommand, bool, error) { return c, true, &wasmFuncError{"42601", "invalid cursor command"} }
	var prefix string
	if i := strings.IndexByte(t, '"'); i >= 0 {
		prefix = t[:i]
		if len(t)-i < 3 || t[len(t)-1] != '"' {
			return bad()
		}
		quoted := t[i+1 : len(t)-1]
		if strings.Contains(strings.ReplaceAll(quoted, `""`, ""), `"`) {
			return bad()
		}
		c.Name = strings.ReplaceAll(quoted, `""`, `"`)
	} else {
		i := strings.LastIndexAny(t, " \t\n\r") + 1
		prefix = t[:i]
		c.Name = strings.ToLower(t[i:])
		if c.Name == "" {
			return bad()
		}
		for j, ch := range c.Name {
			if ch != '_' && !(ch >= 'a' && ch <= 'z') && !(j > 0 && (ch >= '0' && ch <= '9' || ch == '$')) && ch < 128 {
				return bad()
			}
		}
		if c.IsClose && c.Name == "all" {
			c.All = true
		}
	}
	parts := strings.Fields(strings.ToLower(prefix))
	if c.IsClose {
		if len(parts) != 0 {
			return bad()
		}
		return c, true, nil
	}
	if n := len(parts); n > 0 && (parts[n-1] == "from" || parts[n-1] == "in") {
		parts = parts[:n-1]
	}
	c.count = 1
	if len(parts) > 0 {
		switch parts[0] {
		case "next", "prior", "first", "last", "relative", "absolute":
			c.direction = parts[0]
			parts = parts[1:]
			if c.direction == "relative" || c.direction == "absolute" {
				if len(parts) != 1 {
					return bad()
				}
				var err error
				c.count, err = strconv.Atoi(parts[0])
				if err != nil {
					return bad()
				}
				parts = nil
			}
			if len(parts) != 0 {
				return bad()
			}
		case "forward", "backward":
			c.backwards = parts[0] == "backward"
			parts = parts[1:]
		}
	}
	if len(parts) > 1 {
		return bad()
	}
	if len(parts) == 1 {
		if parts[0] == "all" {
			c.All = true
		} else {
			n, err := strconv.Atoi(parts[0])
			if err != nil || n < 0 {
				return bad()
			}
			c.count = n
		}
	}
	return c, true, nil
}
func missingPortal() error { return &wasmFuncError{"34000", "cursor is not open"} }
func (c PortalCommand) Columns(r *PortalRegistry) ([]string, error) {
	p := r.find(c.Name)
	if p == nil {
		return nil, missingPortal()
	}
	return p.columns, nil
}
func (c PortalCommand) Schema(r *PortalRegistry) []query.OutputColumn {
	if p := r.find(c.Name); p != nil {
		return p.schema
	}
	return nil
}
func (c PortalCommand) Close(r *PortalRegistry) error {
	if c.All {
		r.RollbackTo(0)
		return nil
	}
	for i, p := range r.entries {
		if p.name == c.Name {
			r.remove(i)
			return nil
		}
	}
	return missingPortal()
}
func (c PortalCommand) Fetch(r *PortalRegistry, e *query.Exec) (query.Cursor, error) {
	p := r.find(c.Name)
	if p == nil {
		return query.Cursor{}, missingPortal()
	}
	n := p.rowCount
	at, step, count := p.position, 1, c.count
	if c.backwards {
		step = -1
	}
	if c.All {
		count = n + 1
	}
	switch c.direction {
	case "first":
		at = 1
	case "last":
		at = n
	case "absolute":
		at = count
		if at < 0 {
			at += n + 1
		}
	case "relative":
		at += max(-n-1, min(count, n+1))
	case "prior":
		at--
	case "next":
		at++
	default:
		if count > 0 {
			at += step
		}
	}
	at = max(0, min(at, n+1))
	if c.direction != "" || count == 0 {
		count = 1
	}
	available := n - at + 1
	if step < 0 {
		available = at
	}
	if at == 0 || at > n {
		available = 0
	}
	size := min(count, available)
	var cur query.Cursor
	var err error
	if p.spill != nil {
		cur, err = p.spill.Fetch(e, p.columns, at-1, step, size)
	} else {
		cur, err = e.PortalRows(p.columns, p.cells, at-1, step, size)
	}
	if err == nil {
		p.position = at
		if size > 0 {
			p.position += step * (size - 1)
			if count > size {
				p.position += step
			}
		}
	}
	return cur, err
}
