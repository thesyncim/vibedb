package query

import (
	"cmp"
	"errors"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// colPlaceBits is how many bits of a colRow value number a row within the block
// it came in. The bits above them number the block.
const colPlaceBits = 16

// colPlaces remembers where the blocks of a plan's scans begin, by the primary
// key of their first row. All workers of a plan share it.
type colPlaces struct {
	mu   sync.Mutex
	keys []byte
	ends []int
}

func (p *colPlaces) reset() { p.keys, p.ends = p.keys[:0], p.ends[:0] }

func (p *colPlaces) key(block int) []byte {
	start := 0
	if block != 0 {
		start = p.ends[block-1]
	}
	return p.keys[start:p.ends[block]:p.ends[block]]
}

// add notes the block that scratch delivers and returns its number.
func (p *colPlaces) add(scratch *durable.ColumnBlockScratch) (block int, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	keys, ok := scratch.AppendKey(p.keys, 0)
	if !ok {
		return 0, false
	}
	p.keys, p.ends = keys, append(p.ends, len(keys))
	return len(p.ends) - 1, true
}

// places returns where r and the runs it shares work with keep places.
func (r *colRun) places() *colPlaces {
	if r.parent != nil {
		return &r.parent.rows.places
	}
	return &r.rows.places
}

// colLate is the columns of one source that only the result needs. They are
// read for its rows alone, once those are known by their places.
type colLate struct {
	source int
	col    int // the output with the places
	cells  []int
	paths  []string // empty for the document
	types  []colType

	filter   *durable.ProjectionFilter // nil if the document is all it reads
	pointers []vibejson.CompiledPointer
	readers  []colReader
	vecs     []colVec
}

// open prepares l to read its paths.
func (l *colLate) open() error {
	if l.readers != nil {
		return nil
	}
	if len(l.paths) != 1 || l.paths[0] != "" {
		filter, err := durable.NewProjectionFilter(l.paths)
		if err != nil {
			return errColumnPlan
		}
		for _, path := range l.paths {
			pointer, err := vibejson.CompilePointer(path)
			if err != nil {
				return errColumnPlan
			}
			l.pointers = append(l.pointers, pointer)
		}
		l.filter = filter
	}
	l.readers, l.vecs = make([]colReader, len(l.paths)), make([]colVec, len(l.paths))
	for i := range l.readers {
		l.readers[i].typ = l.types[i]
	}
	return nil
}

// colFetch reads late columns.
type colFetch struct {
	places  colPlaces
	wanted  []colWanted
	offsets []int
	scratch durable.ColumnBlockScratch
	single  []storeio.ColumnBlock
	columns func(picked bool, blocks []storeio.ColumnBlock) error
	row     func(raw []byte) error

	// the block being read
	run     *colRun
	late    *colLate
	result  *Result
	group   []colWanted
	next    int // of the offsets, when rows come one by one
	text    []byte
	payload int64
}

type colWanted struct {
	place int64
	cell  int32
}

func (w colWanted) offset() int { return int(w.place & (1<<colPlaceBits - 1)) }

// read fills l's columns of r, in the order of rows, for the places v has, and
// returns their size.
func (f *colFetch) read(run *colRun, l *colLate, table string, r *Result, v *colVec, rows []int32) (int64, error) {
	snap, ok := run.snapshot(table)
	if !ok {
		return 0, errColumnPlan
	}
	if err := l.open(); err != nil {
		return 0, err
	}
	f.wanted, f.payload = f.wanted[:0], 0
	for at, row := range rows {
		if v.nulls != nil && v.nulls[row] {
			for _, cell := range l.cells {
				r.Columns[cell].Cells[at] = nullCell()
				f.payload += int64(len(nullBytes))
			}
			continue
		}
		f.wanted = append(f.wanted, colWanted{v.ints[row], int32(at)})
	}
	slices.SortFunc(f.wanted, func(a, b colWanted) int { return cmp.Compare(a.place, b.place) })
	if f.columns == nil {
		f.columns, f.row = f.takeColumns, f.takeRow
	}
	f.run, f.late, f.result = run, l, r
	defer func() {
		f.scratch.EndRows()
		f.run, f.late, f.result, f.group = nil, nil, nil, nil
	}()
	for rest := f.wanted; len(rest) != 0; {
		if err := run.canceled(); err != nil {
			return 0, err
		}
		block := rest[0].place >> colPlaceBits
		f.offsets = f.offsets[:0]
		n := 0
		for n < len(rest) && rest[n].place>>colPlaceBits == block {
			if n == 0 || rest[n].place != rest[n-1].place {
				f.offsets = append(f.offsets, rest[n].offset())
			}
			n++
		}
		f.group, f.next, rest = rest[:n], 0, rest[n:]
		if err := snap.VisitRowsAt(l.filter, f.places.key(int(block)), f.offsets, &f.scratch, f.columns, f.row); err != nil {
			return 0, err
		}
	}
	return f.payload, nil
}

// takeColumns stores the values of all rows of the block. Row i of the columns
// is offset i if picked, and otherwise i rows after the first offset.
func (f *colFetch) takeColumns(picked bool, blocks []storeio.ColumnBlock) error {
	n := len(f.offsets)
	if !picked {
		n = f.offsets[n-1] - f.offsets[0] + 1
	}
	if err := f.decode(blocks, n); err != nil {
		return err
	}
	at := 0
	for i, w := range f.group {
		if picked {
			if i != 0 && w.place != f.group[i-1].place {
				at++
			}
		} else {
			at = w.offset() - f.offsets[0]
		}
		if err := f.store(at, w); err != nil {
			return err
		}
	}
	return nil
}

func (f *colFetch) decode(blocks []storeio.ColumnBlock, rows int) error {
	for i := range f.late.readers {
		v, err := f.late.readers[i].read(&f.run.texts, &blocks[i], rows)
		if err != nil {
			return err
		}
		f.late.vecs[i] = v
	}
	return nil
}

// store writes row at of the decoded columns to where w wants it.
func (f *colFetch) store(at int, w colWanted) error {
	for i, cell := range f.late.cells {
		value, size, err := f.run.cell(f.result, f.late.types[i], &f.late.vecs[i], int32(at))
		if err != nil {
			return err
		}
		f.result.Columns[cell].Cells[w.cell] = value
		f.payload += size
	}
	return nil
}

// takeRow stores the next row of the block from its document.
func (f *colFetch) takeRow(raw []byte) error {
	if f.next == len(f.offsets) {
		return errors.New("query: a leaf returned more rows than asked for")
	}
	offset := f.offsets[f.next]
	f.next++
	var document Cell
	var err error
	if f.late.filter == nil {
		if document, err = ParseJSONCellInto(raw, &f.text); err == nil {
			document = f.result.ownFileCell(document)
		}
	} else if f.single, err = f.run.tape.colBlocksOf(raw, f.late.pointers, f.single); err == nil {
		err = f.decode(f.single, 1)
	}
	if err != nil {
		return err
	}
	for len(f.group) != 0 && f.group[0].offset() == offset {
		w := f.group[0]
		f.group = f.group[1:]
		if f.late.filter != nil {
			if err := f.store(0, w); err != nil {
				return err
			}
			continue
		}
		f.result.Columns[f.late.cells[0]].Cells[w.cell] = document
		f.payload += resultCellPayloadBytes(document)
	}
	return nil
}

// stored returns whether path belongs to a stored table whose rows the
// statement returns as they are.
func (c *colCompiler) stored(column *sqlast.ResultColumn) bool {
	p := column.Path
	return c.outermost && p != nil && !c.post && column.Scalar == nil && column.Window == nil && column.Agg == sqlast.AggNone &&
		!p.JSONStep && c.outerBinding(p) == nil && p.Source >= 0 && p.Source < len(c.block.sources) &&
		c.block.sources[p.Source].query == nil
}

// document compiles an entry of the select list that is all of a stored row.
func (c *colCompiler) document(column *sqlast.ResultColumn) *colExpr {
	if !c.stored(column) || len(column.Path.Segments) != 0 {
		return nil
	}
	return c.slot(colSlot{source: column.Path.Source, typ: colType{kind: colRow}})
}

// untyped compiles an entry of the select list that is a column without an SQL
// type the plan knows, which can only be returned.
func (c *colCompiler) untyped(column *sqlast.ResultColumn) *colExpr {
	if !c.stored(column) || len(column.Path.Segments) != 1 || column.Path.Segments[0].IsIndex {
		return nil
	}
	return c.slot(colSlot{
		source: column.Path.Source, path: colPointer(column.Path.Segments[0].Key), typ: colType{kind: colSpell},
	})
}

// postpone leaves columns that only the result needs to be read last, for its
// rows alone. The scan reads the places of the rows instead.
func (c *colCompiler) postpone() bool {
	b := c.block
	o := &b.output
	documents := slices.ContainsFunc(o.exprs, func(e *colExpr) bool { return e.typ.kind == colRow })
	if !c.outermost || b.windows != nil || b.group != nil || len(o.order) == 0 && c.tree.Where == nil {
		return !documents
	}
	needed := make([]bool, len(b.slots))
	need := func(e *colExpr) {
		if e != nil {
			e.uses(func(slot int) { needed[slot] = true })
		}
	}
	b.conditions(need)
	late := make([]bool, len(o.exprs))
	for i, e := range o.exprs {
		late[i] = i < b.width && e.op == colOpSlot && b.sources[b.slots[e.slot].source].query == nil &&
			(b.limit.set || e.typ.dictionary() || e.typ.kind == colRow) &&
			!slices.ContainsFunc(o.order, func(k colOrder) bool { return k.col == i })
		if !late[i] {
			need(e)
		}
	}
	reads := make([]bool, len(b.sources)) // a column, which a scan has to
	for slot, is := range needed {
		reads[b.slots[slot].source] = reads[b.slots[slot].source] || is
	}
	exprs, moved := []*colExpr(nil), make([]int, len(o.exprs))
	for i, e := range o.exprs {
		moved[i] = -1
		if late[i] {
			s := &b.slots[e.slot]
			if document := s.typ.kind == colRow; document || reads[s.source] && !needed[e.slot] {
				if !reads[s.source] {
					return false
				}
				b.postponed(i, s, document)
				continue
			}
			reads[s.source] = true
		}
		moved[i] = len(exprs)
		exprs = append(exprs, e)
	}
	if len(b.late) == 0 {
		return true
	}
	for i := range b.late {
		l := &b.late[i]
		l.col = len(exprs)
		exprs = append(exprs, c.slot(colSlot{source: l.source, typ: colType{kind: colRow}}))
	}
	o.exprs, b.shown = exprs, moved[:b.width]
	for i := range o.order {
		o.order[i].col = moved[o.order[i].col]
	}
	return true
}

// postponed adds result column i, of slot s, to the late ones.
func (b *colBlock) postponed(i int, s *colSlot, document bool) {
	at := -1
	if !document {
		at = slices.IndexFunc(b.late, func(l colLate) bool { return l.source == s.source && l.paths[0] != "" })
	}
	if at < 0 {
		at = len(b.late)
		b.late = append(b.late, colLate{source: s.source})
	}
	l := &b.late[at]
	l.cells, l.paths, l.types = append(l.cells, i), append(l.paths, s.path), append(l.types, s.typ)
}
