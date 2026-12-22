// Package stmt runs statements over the table access contract. One
// implementation serves the memory, file and cluster engines; what an engine
// does differently is its tableaccess backend.
package stmt

import (
	"context"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/tableaccess"
)

// ErrDuplicateKey reports an inserted row whose primary key already exists,
// in the table or earlier in the same statement.
var ErrDuplicateKey = errors.New("stmt: duplicate primary key")

// InsertHook maintains what depends on an inserted row, such as unique
// indexes, before the row is written.
type InsertHook interface {
	BeforeInsert(ctx context.Context, doc []byte) error
}

// Insert applies the prepared rows of INSERT statements. It keeps its
// scratch between runs, so a warmed run allocates nothing of its own. The
// zero value is ready to use, by one statement at a time.
type Insert struct {
	found []bool
	seen  keySet
	rows  tableaccess.RowBatch
}

// Run stores docs[i] at keys[i] for every row. It looks up all keys in one
// batched read before it writes, which costs a cluster one parallel round
// trip per statement. Rows then apply in order, so the first row that breaks
// a rule decides the error, as in PostgreSQL. Rows before it stay staged in
// w; the caller's statement boundary discards them.
func (x *Insert) Run(ctx context.Context, r tableaccess.Reader, w tableaccess.Writer, keys, docs [][]byte, hook InsertHook) error {
	x.rows.Reset()
	x.found = slices.Grow(x.found[:0], len(keys))[:len(keys)]
	clear(x.found)
	err := r.Get(ctx, keys, &x.rows, x.found)
	x.rows.Reset()
	if err != nil {
		return err
	}
	x.seen.reset(len(keys))
	for i, key := range keys {
		if x.found[i] || len(keys) > 1 && !x.seen.add(keys, i) {
			return ErrDuplicateKey
		}
		if hook != nil {
			if err := hook.BeforeInsert(ctx, docs[i]); err != nil {
				return err
			}
		}
		if err := w.Put(ctx, key, docs[i]); err != nil {
			return err
		}
	}
	return nil
}

// Release drops scratch larger than maxBytes, for an Insert its owner pools.
func (x *Insert) Release(maxBytes int) {
	x.rows.Reset()
	if cap(x.found)+4*cap(x.seen.slots) > maxBytes {
		*x = Insert{}
	}
}
