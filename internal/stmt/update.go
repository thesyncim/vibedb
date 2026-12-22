package stmt

import (
	"context"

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

// Update is UPDATE as a Source and its Rules. A row that breaks a rule fails
// after the rows before it are written, so the first row in key order with an
// error decides which one the statement reports.
type Update struct {
	Rows
	Table RowUpdater
	row   int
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

// End drops what the statement lent and keeps the buffers.
func (u *Update) End() {
	u.Rows.end()
	u.Table, u.row = nil, 0
}
