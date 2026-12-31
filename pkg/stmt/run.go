// Package stmt runs write statements over the table access contract. One
// implementation serves the memory, file and cluster engines; what an engine
// does differently is its tableaccess backend.
//
// Rows flow in bounded batches. A Source fills a batch of changes, Rules
// check and complete them, the table's Writer applies them, and After steps
// see every change that was made. Nothing holds a whole statement: what must
// outlive its batch goes to a Log, which spills.
package stmt

import (
	"context"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/pkg/tableaccess"
)

func growSlice[T any](s []T, n int) []T { return slices.Grow(s[:0], n)[:n] }

func applyRules(ctx context.Context, rules Rules, in, out *tableaccess.Changes, emit func(batch *tableaccess.Changes, allInOne bool) error) error {
	if rules == nil {
		if err := emit(in, true); err != nil {
			return err
		}
	} else {
		for from := 0; from < in.Len(); {
			out.Reset()
			n, refused := rules.Apply(ctx, in, from, out)
			if err := emit(out, refused == nil && n == in.Len()); err != nil {
				return err
			}
			if refused != nil {
				return refused
			}
			from += n
		}
	}
	in.Reset()
	return nil
}

// Emitter consumes a batch synchronously. A Source borrows the emitter
// and changes batch only during Each. It must not retain either or call
// Emit concurrently. After Emit returns the source may reuse the row bytes.
type Emitter interface {
	// Mark takes the statement mark for Writer.Touched. Sources that
	// need it must call Mark before reading or emitting their first row.
	Mark() (tableaccess.Mark, error)
	Emit() error
}

// Source produces a statement's changes: VALUES, a query, the rows an UPDATE
// or DELETE selects, or a MERGE's actions. It reads tables through scans,
// which do not see what the statement writes meanwhile.
type Source interface {
	// Each fills c and calls dst.Emit after each bounded batch. Emit
	// applies and empties c on success. A failure ends the statement
	// and Each must return that error. Any last changes left in c are
	// applied after Each returns, so their rows must outlive Each.
	Each(ctx context.Context, c *tableaccess.Changes, dst Emitter) error
}

// Rules are a table's per-row rules, in PostgreSQL's order: defaults, BEFORE
// ROW triggers, generated columns, types, NOT NULL, CHECK, size and key.
type Rules interface {
	// Apply takes the changes of in from row from on and appends the rows to
	// store to out, which is empty. It may leave a row out. n is the number
	// of rows it took. When a row breaks a rule, n stops before it and err
	// is its error; the rows before it are applied first, so an earlier
	// duplicate key decides the statement's error.
	//
	// Apply may stop early without an error, and is called again once those
	// rows are written. A rule that reads tables takes one row at a time, so
	// each row sees the effect of the one before. What it lends to out stays
	// valid until the next call.
	Apply(ctx context.Context, in *tableaccess.Changes, from int, out *tableaccess.Changes) (n int, err error)
}

// After is work that follows a statement's changes: foreign keys, AFTER
// triggers, transition tables and RETURNING.
type After interface {
	// Changed sees each batch once it is applied. It copies what it keeps.
	Changed(ctx context.Context, c *tableaccess.Changes) error
	// Done runs once every row of the statement is written.
	Done(ctx context.Context) error
}

// Write runs one write statement. It keeps its batches between runs, so a
// warmed run allocates nothing of its own. The zero value is ready to use,
// by one statement at a time.
type Write struct {
	in, out tableaccess.Changes

	// The running statement.
	ctx  context.Context
	to   Target
	rows int64
	mark tableaccess.Mark
	held bool // mark is taken
	undo uncanceled
}

// uncanceled is context.WithoutCancel without its allocation. It lives only
// for the undo of one statement.
type uncanceled struct{ context.Context }

func (*uncanceled) Deadline() (time.Time, bool) { return time.Time{}, false }
func (*uncanceled) Done() <-chan struct{}       { return nil }
func (*uncanceled) Err() error                  { return nil }

// Target is what a statement writes: a table and the rules and steps that
// come with it. Rules may be nil. After steps run in order.
//
// Whole says that a failed Writer.Apply changes nothing. A statement that
// writes one batch and has no After steps then needs no mark. A nil Txn says
// that the caller undoes a failed statement.
type Target struct {
	Whole  bool
	Txn    tableaccess.Txn
	Writer tableaccess.Writer
	Rules  Rules
	After  []After
}

// Run makes every change src produces and returns how many rows it changed.
// A failed statement leaves nothing behind.
func (w *Write) Run(ctx context.Context, src Source, to Target) (int64, error) {
	w.ctx, w.to, w.rows, w.held = ctx, to, 0, false
	err := w.run(src)
	rows, mark, held := w.rows, w.mark, w.held
	w.ctx, w.to, w.mark, w.held = nil, Target{}, tableaccess.Mark{}, false
	w.in.Reset()
	w.out.Reset()
	if !held {
		if err != nil {
			rows = 0
		}
		return rows, err
	}
	if err == nil {
		return rows, to.Txn.Release(ctx, mark)
	}
	// Undo must finish even when the statement was canceled.
	w.undo.Context = ctx
	undo := to.Txn.RollbackTo(&w.undo, mark)
	if undo == nil {
		undo = to.Txn.Release(&w.undo, mark)
	}
	w.undo.Context = nil
	if undo != nil {
		return 0, &UndoError{Cause: err, Undo: undo}
	}
	return 0, err
}

// UndoError reports a failed statement whose changes could not be undone.
// The transaction must not commit.
type UndoError struct{ Cause, Undo error }

func (e *UndoError) Error() string {
	return e.Cause.Error() + "; undoing the statement failed: " + e.Undo.Error()
}

func (e *UndoError) Unwrap() []error { return []error{e.Cause, e.Undo} }

func (w *Write) run(src Source) error {
	w.in.Reset()
	if err := src.Each(w.ctx, &w.in, w); err != nil {
		return err
	}
	if err := w.flush(true); err != nil {
		return err
	}
	for _, after := range w.to.After {
		if err := after.Done(w.ctx); err != nil {
			return err
		}
	}
	return nil
}

// Mark takes the statement mark once during Run. Without a Txn the
// caller handles undo and the mark is zero.
func (w *Write) Mark() (tableaccess.Mark, error) {
	var err error
	if !w.held && w.to.Txn != nil {
		w.mark, err = w.to.Txn.Mark(w.ctx)
		w.held = err == nil
	}
	return w.mark, err
}

// Emit consumes the current batch during Run.
func (w *Write) Emit() error { return w.flush(false) }

// flush makes the changes waiting in w.in and empties it. last says the
// source has no more.
func (w *Write) flush(last bool) error {
	whole := last && w.to.Whole && len(w.to.After) == 0
	return applyRules(w.ctx, w.to.Rules, &w.in, &w.out, func(batch *tableaccess.Changes, allInOne bool) error {
		return w.apply(batch, whole && allInOne)
	})
}

// apply writes one batch. whole says nothing can fail after it.
func (w *Write) apply(c *tableaccess.Changes, whole bool) error {
	if c.Len() == 0 {
		return nil
	}
	if !whole {
		if _, err := w.Mark(); err != nil {
			return err
		}
	}
	if _, err := w.to.Writer.Apply(w.ctx, c); err != nil {
		return err
	}
	for _, after := range w.to.After {
		if err := after.Changed(w.ctx, c); err != nil {
			return err
		}
	}
	w.rows += int64(c.Len())
	return nil
}
