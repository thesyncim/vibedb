package driver

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/scratchlease"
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
	storage    portalStorage
}

// The storage belongs to this connection until release. Growable slices
// can detach without changing the fixed arrays a later borrower receives.
type portalStorage struct {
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

var registryBuffers scratchlease.WithFirst[portalBuffers]

func (b *portalBuffers) bind() {
	f := &b.storage
	b.slots = &f.slots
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
}

func (r *PortalRegistry) acquireBuffers() {
	if r.buffers != nil || r.entries != nil || r.spare != nil {
		return
	}
	b := registryBuffers.Acquire()
	b.bind()
	r.buffers = b
	r.entries = b.entries[:0]
	r.spare = b.spare[:]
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

// release is called only after the connection has closed every row lease.
func (r *PortalRegistry) release() {
	r.Reset()
	if b := r.buffers; b != nil {
		*r = PortalRegistry{}
		registryBuffers.Release(b)
	}
}

type exportedPortal struct {
	name     string
	serial   uint64
	withHold bool
	held     bool
	noScroll bool
	procedurePortal
}

func (r *PortalRegistry) Mark() uint64 { return r.serial }
func (r *PortalRegistry) CloseAll() {
	for len(r.entries) > 0 {
		r.remove(len(r.entries) - 1)
	}
}
func (r *PortalRegistry) Reset() {
	r.CloseAll()
	r.serial = 0
	if cap(r.entries) > 8 {
		r.entries = nil
	}
}
func (r *PortalRegistry) CommitTx() {
	for i := len(r.entries) - 1; i >= 0; i-- {
		if r.entries[i].held {
			continue
		}
		if r.entries[i].withHold {
			r.entries[i].held = true
			r.entries[i].serial = 0
			continue
		}
		r.remove(i)
	}
}
func (r *PortalRegistry) RollbackTo(mark uint64) {
	for i := len(r.entries) - 1; i >= 0; i-- {
		if !r.entries[i].held && r.entries[i].serial > mark {
			r.remove(i)
		}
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

func (p *Procedure) exportPortals(s *ProcedureCursors, inputs []sqlfunc.Value) error {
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
			r.entries = append(r.entries, exportedPortal{name: name, serial: serial, procedurePortal: *slot})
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

func (r *PortalRegistry) openSQLPortal(
	ctx context.Context,
	name string,
	withHold, held, noScroll bool,
	columns []string,
	schema []query.OutputColumn,
	src ProcedureRows,
) (err error) {
	var p procedurePortal
	defer func() {
		if e := src.Close(); e != nil {
			err = errors.Join(e, err)
		}
		if err != nil {
			_ = p.Close()
		}
	}()
	if len(columns) == 0 {
		return &wasmFuncError{"42804", "cursor requires a projection"}
	}
	if r.find(name) != nil {
		return &wasmFuncError{"42P03", fmt.Sprintf("cursor %q already exists", name)}
	}
	if len(r.entries) >= maxSQLCursors {
		return &wasmFuncError{"54000", "too many open cursors"}
	}
	p.bytes = 128 + int64(len(columns))*16 + int64(len(schema))*128
	for _, col := range columns {
		p.bytes += int64(len(col))
	}
	metadata := p.bytes
	limit := int64(cursorMemory) - r.bytes
	if len(columns) > cap(p.columns) || len(schema) > cap(p.schema) {
		p.borrowHeaders(len(columns), len(schema))
	}
	p.columns = append(p.columns, columns...)
	p.schema = append(p.schema, schema...)
	for src.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := p.appendRow(src, limit, metadata); err != nil {
			return err
		}
	}
	if p.spill != nil {
		p.releasePrefix()
		clear(p.cells[:cap(p.cells)])
		p.cells = nil
		if err := p.spill.Seal(); err != nil {
			return err
		}
	}
	ownedName := strings.Clone(name)
	var serial uint64
	if !held {
		r.serial++
		serial = r.serial
	}
	p.bytes += int64(len(ownedName))
	previous := r.entries
	r.entries = append(r.entries, exportedPortal{
		name:            ownedName,
		serial:          serial,
		withHold:        withHold,
		held:            held,
		noScroll:        noScroll,
		procedurePortal: p,
	})
	if len(previous) == cap(previous) && r.buffers != nil {
		clear(r.buffers.entries[:])
	}
	r.bytes += p.bytes
	return nil
}

// PortalCommand is a session-local SQL FETCH, MOVE, or CLOSE.
type PortalCommand struct {
	Name                 string
	IsClose, IsMove, All bool
	count                int
	backwards            bool
	zero                 bool
	direction            string
}

// ParsePortalCommand recognizes transaction cursor commands before the
// ordinary SQL planner resolves table names.
func ParsePortalCommand(text string) (PortalCommand, bool, error) {
	var c PortalCommand
	text = strings.TrimSpace(text)
	if len(text) < 4 {
		return c, false, nil
	}
	var headLen int
	var isClose, isMove bool
	switch text[0] {
	case 'f', 'F':
		if len(text) >= 5 && eqFoldASCII(text[:5], "fetch") {
			headLen = 5
		}
	case 'c', 'C':
		if len(text) >= 5 && eqFoldASCII(text[:5], "close") {
			headLen = 5
			isClose = true
		}
	case 'm', 'M':
		if eqFoldASCII(text[:4], "move") {
			headLen = 4
			isMove = true
		}
	}
	if headLen == 0 || (len(text) > headLen && text[headLen] != ' ' && text[headLen] != '\t' && text[headLen] != '\n' && text[headLen] != '\r' && text[headLen] != ';') {
		return c, false, nil
	}
	c.IsClose = isClose
	c.IsMove = isMove
	t := strings.TrimSpace(strings.TrimSuffix(text[headLen:], ";"))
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
		c.Name = lowerASCIIOwned(t[i:])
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
	var fields [3]string
	parts := fields[:0]
	for word := range strings.FieldsSeq(prefix) {
		if len(parts) == cap(parts) {
			return bad()
		}
		parts = append(parts, word)
	}
	if c.IsClose {
		if len(parts) != 0 {
			return bad()
		}
		return c, true, nil
	}
	if n := len(parts); n > 0 && (eqFoldASCII(parts[n-1], "from") || eqFoldASCII(parts[n-1], "in")) {
		parts = parts[:n-1]
	}
	c.count = 1
	if len(parts) > 0 {
		for _, direction := range [...]string{"next", "prior", "first", "last", "relative", "absolute"} {
			if eqFoldASCII(parts[0], direction) {
				c.direction = direction
				break
			}
		}
		switch {
		case c.direction != "":
			parts = parts[1:]
			if c.direction == "relative" || c.direction == "absolute" {
				if len(parts) != 1 {
					return bad()
				}
				var err error
				c.count, err = strconv.Atoi(parts[0])
				if err != nil {
					if errors.Is(err, strconv.ErrRange) {
						return c, true, &wasmFuncError{"54000", "cursor fetch count out of range"}
					}
					return bad()
				}
				parts = nil
			}
			if len(parts) != 0 {
				return bad()
			}
		case eqFoldASCII(parts[0], "forward"), eqFoldASCII(parts[0], "backward"):
			c.backwards = eqFoldASCII(parts[0], "backward")
			parts = parts[1:]
		}
	}
	if len(parts) > 1 {
		return bad()
	}
	if len(parts) == 1 {
		if eqFoldASCII(parts[0], "all") {
			c.All = true
		} else {
			n, err := strconv.Atoi(parts[0])
			if err != nil {
				if errors.Is(err, strconv.ErrRange) {
					return c, true, &wasmFuncError{"54000", "cursor fetch count out of range"}
				}
				return bad()
			}
			if n < 0 {
				return bad()
			}
			c.count = n
			if n == 0 {
				c.zero = true
			}
		}
	}
	return c, true, nil
}
func missingPortal() error { return &wasmFuncError{"34000", "cursor is not open"} }
func (c PortalCommand) isBackward(pos int) bool {
	switch c.direction {
	case "prior", "first", "last":
		return true
	case "relative":
		return c.count < 0
	case "absolute":
		if c.count < 0 {
			return true
		}
		if c.count == 0 {
			return pos > 0
		}
		return c.count < pos
	default:
		return c.backwards
	}
}
func (c PortalCommand) planMove(p *exportedPortal) (at, step, count, size int, err error) {
	if p.noScroll && c.isBackward(p.position) {
		return 0, 0, 0, 0, &wasmFuncError{"55000", "cursor can only scan forward"}
	}
	n := p.rowCount
	at, step, count = p.position, 1, c.count
	if c.backwards {
		step = -1
	}
	if c.zero {
		return max(0, min(at, n+1)), step, 0, 0, nil
	}
	if c.All {
		count = n + 1
	}
	switch c.direction {
	case "first":
		if n == 0 {
			at = 0
		} else {
			at = 1
		}
	case "last":
		at = n
	case "absolute":
		if count < 0 {
			if count < -n-1 {
				at = 0
			} else {
				at = n + 1 + count
			}
		} else {
			at = count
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
	if c.direction != "" {
		count = 1
	}
	available := n - at + 1
	if step < 0 {
		available = at
	}
	if at == 0 || at > n {
		available = 0
	}
	size = min(count, available)
	return at, step, count, size, nil
}
func (c PortalCommand) applyMove(p *exportedPortal, at, step, count, size int) {
	if c.zero {
		return
	}
	p.position = at
	if size > 0 {
		p.position += step * (size - 1)
		if count > size {
			p.position += step
		}
	}
}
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
		r.CloseAll()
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
func (c PortalCommand) Move(r *PortalRegistry) (int64, error) {
	p := r.find(c.Name)
	if p == nil {
		return 0, missingPortal()
	}
	at, step, count, size, err := c.planMove(p)
	if err != nil {
		return 0, err
	}
	c.applyMove(p, at, step, count, size)
	return int64(size), nil
}
func (c PortalCommand) Fetch(r *PortalRegistry, e *query.Exec) (query.Cursor, error) {
	p := r.find(c.Name)
	if p == nil {
		return query.Cursor{}, missingPortal()
	}
	at, step, count, size, err := c.planMove(p)
	if err != nil {
		return query.Cursor{}, err
	}
	var cur query.Cursor
	if size == 0 {
		cur, err = e.PortalRows(p.columns, p.cells, 0, 1, 0)
	} else if p.spill != nil {
		cur, err = p.spill.Fetch(e, p.columns, at-1, step, size)
	} else {
		cur, err = e.PortalRows(p.columns, p.cells, at-1, step, size)
	}
	if err == nil {
		c.applyMove(p, at, step, count, size)
	}
	return cur, err
}
