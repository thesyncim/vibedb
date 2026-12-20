package query

import (
	"fmt"
	"strconv"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/keyhash"
)

// Compute the projection once per input row, before key comparison. ORDER BY
// must name an output so its value survives run merging.
func (s *Statement) canPageOutputDistinct() bool {
	t := s.tree
	if !t.Distinct || len(t.DistinctOnExprs()) != 0 || len(t.GroupBy) != 0 || t.Having != nil {
		return false
	}
	for _, col := range t.Columns {
		if _, agg := firstScalarAggregatePos(col.Scalar); agg || col.Agg != 0 || col.Window != nil {
			return false
		}
	}
	for _, o := range t.OrderBy {
		if o.Output < 1 || o.Output > len(t.Columns) {
			return false
		}
	}
	return true
}

func (a *AggregatePages) addOutputDistinct(s *Statement, e *Exec, seg *store.Segment, args []any) error {
	d := s.distinctOn
	if a.reader == nil {
		if !a.stream {
			return fmt.Errorf("query: computed DISTINCT requires group spill")
		}
		opts, err := normalizeFileOptions(e.Options)
		if err != nil {
			return err
		}
		win, err := s.BindPageWindow(args)
		if err != nil {
			return err
		}
		if a.grouped == nil {
			a.grouped = takePageGroups()
			if a.grouped == nil {
				a.grouped = new(pageGroups)
			}
		}
		r := &a.grouped.stream
		a.reader = r
		r.window = win
		r.target = min(opts.memoryBytes/4, 1<<20)
		if b := e.Options.IntermediateBytes; b > 0 {
			r.target = min(r.target, b)
		}
		r.order = d.pageOrder
		r.manager = newSpillManager(opts.spillDir, nil, nil, d.visibleCount, &e.Workspace.aggregateBudget, opts.spillBytes, e.Options.Cancel)
		a.accs = []aggAcc{}
		a.statement, a.exec = s, e
	}
	g, r := a.grouped, a.reader
	d.inExec.Options = e.Options
	d.inExec.Options.ResultRows = -1
	d.inExec.Options.ResultBytes = -1
	defer clearExecBorrowedViews(&d.inExec)
	// The merge owns global ordering. Sorting each input page would
	// consume workspace proportional to its input and repeat the sort.
	d.inExec.deferDistinctOrder = d.pageOrder != nil
	defer func() {
		d.inExec.deferDistinctOrder = false
		d.inExec.Options = ExecOptions{}
	}()
	c, err := d.input.RunInto(&d.inExec, FromSegment(seg), args)
	if err != nil {
		return err
	}
	for {
		ok, err := c.NextWithCancel(e.Options.Cancel)
		if err != nil || !ok {
			return err
		}
		key := d.keyScratch[:0]
		charge := keyGroupFixedBytes(d.visibleCount)
		for i := range d.visibleCount {
			v := c.Cell(i)
			key = appendExtKeyCell(key, v)
			charge = saturatedBytes(charge, saturatedProduct(4, resultCellPayloadBytes(v)))
		}
		d.keyScratch = key
		hash := keyhash.Bytes(key)
		_, pos, found := g.index.lookupBytesSlot(key, hash, g.groups)
		if found {
			continue
		}
		charge = saturatedBytes(charge, saturatedProduct(4, int64(len(key))))
		if e.Options.MemoryBytes > 0 && charge > e.Options.MemoryBytes {
			return &WorkBudgetError{Resource: "computed DISTINCT key", Bytes: charge, Limit: e.Options.MemoryBytes}
		}
		if len(g.groups) > 0 && charge > r.target-g.bytes {
			if err := r.flush(g, nil); err != nil {
				return err
			}
			_, pos, _ = g.index.lookupBytesSlot(key, hash, g.groups)
		}
		owned, err := g.arena.takeString(key)
		if err != nil {
			return err
		}
		values, err := g.arena.takeHeads(d.visibleCount)
		if err != nil {
			return err
		}
		for i := range values {
			d.valArena = d.valArena[:0]
			v := scalarFromResultCell(c.Cell(i), &d.valArena)
			if v.kind == kindNumber && v.isInt && len(v.num) == 0 {
				v.num = strconv.AppendInt(d.valArena[:0], v.ival, 10)
				d.valArena = v.num
			}
			buf, err := g.arena.takeBytes(scalarOwnBytes(v))
			if err != nil {
				return err
			}
			_, values[i] = ownScalarInto(buf, v)
		}
		g.groups = append(g.groups, fileGroup{key: owned, scalars: values, first: r.first, bytes: charge})
		g.index.insertAt(pos, hash, len(g.groups)-1)
		g.bytes = saturatedBytes(g.bytes, charge)
		r.first++
	}
}

func (s *Statement) outputDistinctPage(e *Exec, groups []fileGroup) (Cursor, error) {
	d := s.distinctOn
	d.resetExecution(s.names)
	out := &d.result
	rows, bytes, err := normalizeResultBudget(e.Options)
	if err != nil {
		return Cursor{}, err
	}
	out.node.bind(e.Options.Memory)
	out.beginResultBudget(rows, bytes)
	var payload int64
	for _, g := range groups {
		for _, v := range g.scalars {
			c := cellFromScalar(v)
			payload = saturatedBytes(payload, resultCellPayloadBytes(c))
		}
	}
	out.RowCount = len(groups)
	out.resultBytesUsed, err = out.checkResultBudget(d.visibleCount, len(groups), payload)
	if err != nil {
		return Cursor{}, err
	}
	for _, g := range groups {
		for i, v := range g.scalars {
			out.Columns[i].Cells = append(out.Columns[i].Cells, cellFromScalar(v))
		}
	}
	return NewResultCursor(out)
}
