package stmt

import (
	"context"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/tableaccess"
)

// RowUpdater computes the rows an UPDATE stores, with every per-row rule of
// the table applied in PostgreSQL's order: SET and its defaults, BEFORE ROW
// triggers, generated columns, types, NOT NULL, CHECK and the new key.
type RowUpdater interface {
	// UpdateRow returns the replacement of one row. row counts the
	// statement's rows. What it returns stays valid until Reset.
	UpdateRow(ctx context.Context, row int, key, old []byte) (newKey, doc []byte, err error)
	// Reset ends the life of the rows returned so far.
	Reset()
}

// Splitter is a RowUpdater that several goroutines can share when a
// statement's rows don't depend on each other.
type Splitter interface {
	RowUpdater
	// Split returns the updater of the i-th goroutine, or nil if the rows
	// must be computed one after another.
	Split(i int) RowUpdater
}

const (
	// splitRows is the least number of rows worth a goroutine.
	splitRows = 256
	maxSplits = 16
)

// updatedRow is a row that a share of an Update has computed.
type updatedRow struct{ key, doc []byte }

// Update is UPDATE as a Source and its Rules. A row that breaks a rule fails
// after the rows before it are written, so the first row in key order with an
// error decides which one the statement reports.
type Update struct {
	Rows
	Table RowUpdater
	row   int
	split []updatedRow // the rows of a batch shared among goroutines
}

// Each implements Source.
func (u *Update) Each(ctx context.Context, c *tableaccess.Changes, emit func() error) error {
	for {
		more, err := u.next(ctx)
		if err != nil || !more {
			return err
		}
		for i := range u.old.Len() {
			c.Update(u.old.Key(i), u.old.Doc(i), nil, nil)
		}
		if err := emit(); err != nil {
			return err
		}
	}
}

// Apply implements Rules.
func (u *Update) Apply(ctx context.Context, in *tableaccess.Changes, from int, out *tableaccess.Changes) (int, error) {
	if n, took, err := u.applySplit(ctx, in, from, out); took {
		return n, err
	}
	u.Table.Reset()
	bytes := 0
	for i := from; i < in.Len(); i++ {
		key, old := in.Old(i)
		newKey, doc, err := u.Table.UpdateRow(ctx, u.row, key, old)
		if err != nil {
			return i - from, err
		}
		out.Update(key, old, newKey, doc)
		u.row++
		if bytes += len(doc); bytes >= targetBytes && !u.Whole {
			return i + 1 - from, nil
		}
	}
	return in.Len() - from, nil
}

// applySplit is Apply on several processors. took is false when the batch is
// too small for that or its rows must be computed in order.
func (u *Update) applySplit(ctx context.Context, in *tableaccess.Changes, from int, out *tableaccess.Changes) (n int, took bool, err error) {
	rows := in.Len() - from
	workers := min(rows/splitRows, cores.Count(), maxSplits)
	if workers < 2 {
		return 0, false, nil
	}
	table, ok := u.Table.(Splitter)
	if !ok {
		return 0, false, nil
	}
	var tables [maxSplits]RowUpdater
	for i := range workers {
		if tables[i] = table.Split(i); tables[i] == nil {
			return 0, false, nil
		}
	}
	u.split = slices.Grow(u.split[:0], rows)[:rows]
	var ends [maxSplits]int // where each share stopped
	var errs [maxSplits]error
	var wait sync.WaitGroup
	share := func(w int) {
		start, end := rows*w/workers, rows*(w+1)/workers
		tables[w].Reset()
		bytes := 0
		for i := start; i < end; i++ {
			key, old := in.Old(from + i)
			newKey, doc, err := tables[w].UpdateRow(ctx, u.row+i, key, old)
			if err != nil {
				ends[w], errs[w] = i, err
				return
			}
			u.split[i] = updatedRow{newKey, doc}
			if bytes += len(doc); bytes >= targetBytes && !u.Whole {
				ends[w] = i + 1
				return
			}
		}
		ends[w] = end
	}
	for w := 1; w < workers; w++ {
		wait.Go(func() { share(w) })
	}
	share(0)
	wait.Wait()
	// The rows up to the first one that a share didn't get to are handed on.
	for w := range workers {
		n, err = ends[w], errs[w]
		if err != nil || n != rows*(w+1)/workers {
			break
		}
	}
	for i, row := range u.split[:n] {
		key, old := in.Old(from + i)
		out.Update(key, old, row.key, row.doc)
	}
	clear(u.split)
	u.row += n
	return n, true, err
}

// End drops what the statement lent and keeps the buffers.
func (u *Update) End() {
	u.Rows.end()
	if cap(u.split) > maxRetainedBytes/16 {
		u.split = nil
	}
	u.Table, u.row = nil, 0
}
