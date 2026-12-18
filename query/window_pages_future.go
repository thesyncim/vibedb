package query

import (
	sqlast "github.com/thesyncim/vibedb/sql"
)

// Each distinct distant offset advances one position through the sorted
// input. It never retains the intervening rows. Positions across a partition
// boundary stay on the next partition's first row until output catches up.
type futureWindow struct {
	cols    []int
	at      int
	reader  *rowCursor
	pending bool
}

func (a *WindowPages) prepareFuture() {
outer:
	for i := range a.state {
		offset := a.state[i].ahead
		if offset <= windowPageLookahead {
			continue
		}
		for j := range a.future {
			f := &a.future[j]
			if a.state[f.cols[0]].ahead == offset {
				f.cols = append(f.cols, i)
				continue outer
			}
		}
		a.future = append(a.future, futureWindow{cols: []int{i}})
	}
}

func (st *pageWindowColumn) resetPartition() {
	if st.acc.num != nil {
		st.acc.num.reset()
	}
	st.acc = aggAcc{num: st.acc.num, lease: st.acc.lease}
	st.held = nullCell()
	st.through = 0
}

// peek borrows one row until the reader advances. In-memory sorts already
// own their rows. For spilled runs reuse a single decode buffer per offset.
func (f *futureWindow) peek(o *OrderedPages) ([]scalar, error) {
	if o.merge == nil {
		return o.rows[f.at].values, nil
	}
	if f.reader == nil {
		c, err := openRowCursor(o.p, o.sortedRun)
		if err != nil {
			return nil, err
		}
		f.reader = c
	} else if !f.pending {
		c := f.reader
		frame, err := c.fr.readFrame()
		if err != nil {
			return nil, spillDecodeError(err)
		}
		c.row, err = decodeSpillRowInto(frame, c.row.values[:cap(c.row.values)], len(o.p.columns), len(o.p.order))
		if err != nil {
			return nil, err
		}
	}
	f.pending = true
	return f.reader.row.values, nil
}

func (f *futureWindow) advance(a *WindowPages, e *Exec, partition bool, np int) error {
	if partition {
		for _, i := range f.cols {
			a.state[i].resetPartition()
		}
	}
	first := &a.state[f.cols[0]]
	for first.through-a.row < first.ahead && uint64(f.at) < a.sorted.ordinal {
		if err := cancellationCheckpoint(e.Options.Cancel, f.at); err != nil {
			return err
		}
		vals, err := f.peek(&a.sorted)
		if err != nil {
			return err
		}
		a.scratch = a.scratch[:0]
		for j, k := range a.keys[:np] {
			if compareScalar(scalarFromResultCell(a.prev[j], &a.scratch), vals[k]) != 0 {
				return nil
			}
		}
		for _, i := range f.cols {
			st := &a.state[i]
			st.through++
			if st.input < 0 {
				st.acc.count++
				continue
			}
			v := vals[st.input]
			switch a.owner.tree.Columns[i].Window.Kind {
			case sqlast.WindowCount:
				if v.kind != kindNull {
					st.acc.count++
				}
			case sqlast.WindowSum, sqlast.WindowAvg:
				if v.kind == kindNumber {
					kind := aggSum
					if a.owner.tree.Columns[i].Window.Kind == sqlast.WindowAvg {
						kind = aggAvg
					}
					if err := st.acc.accumulateNumber(kind, v, &e.Workspace.aggregateBudget); err != nil {
						return err
					}
				}
			case sqlast.WindowLastValue, sqlast.WindowLead:
				st.held, st.data = OwnCellInto(st.data[:0], cellFromScalar(v))
			}
		}
		f.at++
		f.pending = false
	}
	return nil
}
