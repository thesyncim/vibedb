package driver

import (
	"bytes"
	"context"
	"fmt"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// fileAccess is a file table to a statement outside a transaction. The caller
// holds the database lock, so there is one writer. The statement makes its
// changes in one batch: Apply checks them against the store, and commit
// writes them as one atomic batch. A statement that needs a second batch runs
// in a transaction instead.
type fileAccess struct {
	c      *conn
	table  *table
	name   string
	limits durable.Options
	claims tableaccess.Claims
	rows   []seedDocument // borrowed by Commit until it returns
	oneRow bool           // one whole batch, so Get cannot overwrite raw
	// removed holds the keys of deleted rows and the old keys of moved ones.
	removed []string
	moved   bool
	// keys commits through the foreign keys when the table has any, and
	// writes the rows that move.
	keys *changedForeignKeys
	raw  []byte
	// values checks a row's column types when the store has yet to.
	values *valuesInsert
	// pgftsUnchanged is true when every row in this single-statement UPDATE
	// batch kept every pgfts-indexed column byte-identical to its before-image.
	pgftsUnchanged bool
}

func (a *fileAccess) Reader(string) (tableaccess.Reader, error) {
	return nil, tableaccess.ErrUnsupported
}
func (a *fileAccess) Writer(string) (tableaccess.Writer, error) { return a, nil }

func (a *fileAccess) Mark(context.Context) (tableaccess.Mark, error)  { return tableaccess.Mark{}, nil }
func (a *fileAccess) Release(context.Context, tableaccess.Mark) error { return nil }

func (a *fileAccess) RollbackTo(context.Context, tableaccess.Mark) error {
	clear(a.rows)
	clear(a.removed)
	a.rows, a.removed, a.moved, a.pgftsUnchanged = a.rows[:0], a.removed[:0], false, false
	return nil
}

func (a *fileAccess) Rollback() error { return a.RollbackTo(nil, tableaccess.Mark{}) }

func (a *fileAccess) Ordered() bool { return true }

// Scan is not implemented yet.
func (a *fileAccess) Scan(context.Context, tableaccess.Span, *tableaccess.Pushdown, int, tableaccess.Sink) error {
	return tableaccess.ErrUnsupported
}

// Get reads rows as they were before the statement.
func (a *fileAccess) Get(ctx context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	t, c := a.table, a.c
	if t.collection == nil {
		clear(found)
		return nil
	}
	// A single row needs no consistent cut.
	single := len(keys) == 1 && !t.collection.SnapshotLagExceeded()
	if !single {
		if err := t.collection.SnapshotLatestInto(&c.insertSnapshot); err != nil {
			return err
		}
		defer c.insertSnapshot.Close()
	}
	cancellable, columnar := contextCanCancel(ctx), t.isColumnar()
	for i, key := range keys {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		var err error
		switch {
		case !single:
			a.raw, found[i], err = t.snapshotAppendRaw(&c.insertSnapshot, a.raw[:0], key)
		case columnar:
			a.raw, found[i], err = getColumnarRowJSONFromTable(a.raw[:0], t.collection, key)
		default:
			a.raw, found[i], err = t.collection.LatestAppendDocument(a.raw[:0], key)
		}
		if err != nil {
			return err
		}
		if found[i] {
			if a.oneRow {
				tableaccess.AppendBorrowed(dst, key, a.raw)
			} else {
				dst.Append(key, a.raw)
			}
		}
	}
	return nil
}

func (a *fileAccess) Exists(ctx context.Context, keys [][]byte, found []bool) error {
	collection := a.table.collection
	if collection == nil {
		clear(found)
		return nil
	}
	cancellable, columnar := contextCanCancel(ctx), a.table.isColumnar()
	c := a.c
	if len(keys) > 1 && !collection.SnapshotLagExceeded() {
		var order []int
		var stackOrder [64]int
		if len(keys) <= len(stackOrder) {
			order = stackOrder[:len(keys)]
		} else {
			if cap(c.pointKeyOrder) < len(keys) {
				c.pointKeyOrder = make([]int, len(keys))
			}
			order = c.pointKeyOrder[:len(keys)]
		}
		for i := range keys {
			order[i] = i
		}
		slices.SortFunc(order, func(i, j int) int {
			return bytes.Compare(keys[i], keys[j])
		})
		if err := collection.SnapshotLatestInto(&c.insertSnapshot); err != nil {
			return err
		}
		defer c.insertSnapshot.Close()
		bs := c.insertSnapshot.BeginBatchProbe(&c.batchProbe)
		defer bs.End()
		var colBatch *columnbatch.Batch
		if columnar {
			colBatch = columnbatch.GetBatch()
			defer columnbatch.PutBatch(colBatch)
		}
		var emptyCols = []int{}
		for _, idx := range order {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
			}
			var err error
			if columnar {
				found[idx], err = bs.ProbeColumnarInto(keys[idx], emptyCols, colBatch)
			} else {
				var projected bool
				found[idx], projected, err = bs.ProbeProjected(keys[idx], nil, nil)
				if err == nil && !projected {
					found[idx], err = c.insertSnapshot.ContainsKey(keys[idx])
				}
			}
			if err != nil {
				return err
			}
		}
		return nil
	}
	for i, key := range keys {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		var err error
		if columnar {
			found[i], err = hasColumnarKeyInTable(collection, key)
		} else {
			found[i], err = collection.LatestContainsKey(key)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Apply takes the statement's one batch. It keeps the keys and rows the batch
// lends until commit.
func (a *fileAccess) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	if len(a.rows)+len(a.removed) != 0 {
		return 0, tableaccess.ErrUnsupported
	}
	defer a.claims.Release(maxRetainedAccessBytes)
	if err := a.claims.ReadKeys(ctx, a, c); err != nil {
		return 0, err
	}
	n, bytes, taken := 0, 0, error(nil)
	pgftsEntries := a.c.db.pgftsIdx.tableEntries(a.name)
	pgftsUnchanged := pgftsEntries.len() != 0 && c.Len() != 0
	for ; n < c.Len(); n++ {
		oldKey, oldDoc := c.Old(n)
		key, document := c.New(n)
		if !a.claims.Take(c, n) {
			taken = a.c.duplicateKey(byteview.String(key))
			break
		}
		kind, moves := c.Kind(n), c.Moves(n)
		if kind == tableaccess.Delete || moves {
			a.removed = append(a.removed, byteview.String(oldKey))
			a.moved = a.moved || moves
		}
		if kind == tableaccess.Delete {
			pgftsUnchanged = false
			continue
		}
		if pgftsUnchanged && (kind != tableaccess.Update || moves || len(oldDoc) == 0 || !pgftsAllColumnsUnchanged(pgftsEntries, oldDoc, document)) {
			pgftsUnchanged = false
		}
		if bytes += len(key) + len(document); bytes > a.limits.MaxBatchBytes {
			return 0, a.tooLarge(kind)
		}
		a.rows = append(a.rows, seedDocument{key: byteview.String(key), document: document})
	}
	a.pgftsUnchanged = pgftsUnchanged
	if n > a.limits.MaxBatchDocuments && c.Kind(0) != tableaccess.Insert {
		return 0, fmt.Errorf(
			"vibedb: statement matches more than %d documents in table %q: %w",
			a.limits.MaxBatchDocuments, a.name, durable.ErrBatchTooLarge,
		)
	}
	// A unique value an earlier row lacks decides the error before a primary
	// key a later row lacks.
	if err := a.table.checkUniqueChanges(ctx, c, n); err != nil {
		return 0, a.refuse(c, n, err)
	}
	if taken != nil {
		return n, a.refuse(c, n, taken)
	}
	return n, a.c.db.validateExcludeConstraintsLocked(a.name, a.rows, a.removed, c.Kind(0) != tableaccess.Insert)
}

func (a *fileAccess) tooLarge(kind tableaccess.ChangeKind) error {
	if kind == tableaccess.Insert {
		return fmt.Errorf(
			"vibedb: INSERT exceeds the %d-byte durable batch limit: %w",
			a.limits.MaxBatchBytes, durable.ErrBatchTooLarge,
		)
	}
	return fmt.Errorf(
		"vibedb: UPDATE exceeds the %d-byte mutation batch limit for table %q: %w",
		a.limits.MaxBatchBytes, a.name, durable.ErrBatchTooLarge,
	)
}

// refuse returns the error of a batch in which row at breaks a key. A value
// that is not of its column's type comes first wherever it is, and a missing
// one if it is no later than that row.
func (a *fileAccess) refuse(c *tableaccess.Changes, at int, err error) error {
	if a.values == nil {
		return err
	}
	r := &a.values.rows
	for i := range c.Len() {
		_, document := c.New(i)
		if typeErr := validateDocument(r.schema, document, r.maxBytes, r.tape); typeErr != nil && (i <= at || !store.IsNotNullViolation(typeErr)) {
			return typeErr
		}
	}
	return err
}

func (a *fileAccess) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return tableaccess.ErrUnsupported
}

// Commit makes the changes and tells everything that follows the table.
func (a *fileAccess) Commit(ctx context.Context) error {
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	d, t := a.c.db, a.table
	if a.keys != nil && (a.keys.foreign || a.moved) {
		return a.keys.commit(ctx)
	}
	if len(a.removed) != 0 && len(a.rows) != 0 {
		before := t.collection.LatestGeneration()
		err := t.collection.Update(func(batch *durable.WriteBatch) error {
			for _, key := range a.removed {
				if err := batch.Delete(byteview.Bytes(key)); err != nil {
					return err
				}
			}
			for i := range a.rows {
				if err := batch.Put(byteview.Bytes(a.rows[i].key), a.rows[i].document); err != nil {
					return err
				}
			}
			return nil
		})
		if collectionMutationPublished(t.collection, before, err) {
			d.onDeleteKeysLocked(a.name, t, a.removed)
			t.conflicts.recordSeeds(a.rows)
			d.hnswOnPutSeedsLocked(a.name, t, a.rows)
			d.sidecarsOnPutSeedsMaybeSkipPGFTSLocked(a.name, t, a.rows, a.pgftsUnchanged)
		}
		return err
	}
	var err error
	if len(a.removed) != 0 {
		before := t.collection.LatestGeneration()
		_, err = t.deleteKeysAtomic(a.removed)
		if collectionMutationPublished(t.collection, before, err) {
			d.onDeleteKeysLocked(a.name, t, a.removed)
		}
		return err
	}
	return d.publishSeedRowsLocked(a.name, t, a.rows, a.put, a.pgftsUnchanged)
}

// storeRowsLocked writes rows as one atomic batch and tells everything that
// follows the table.
func (d *database) storeRowsLocked(name string, t *table, rows []seedDocument) error {
	return d.publishSeedRowsLocked(name, t, rows, func() error { return t.putSeedsAtomic(rows) }, false)
}

func (d *database) publishSeedRowsLocked(name string, t *table, rows []seedDocument, put func() error, skipPGFTS bool) error {
	var err error
	if t.collection == nil {
		// A table whose file was published but not acknowledged stays live, so
		// its rows still count as written.
		if _, err = d.materializeLocked(name, rows); t.collection == nil {
			return err
		}
	} else {
		before := t.collection.LatestGeneration()
		err = put()
		if !collectionMutationPublished(t.collection, before, err) {
			return err
		}
	}
	t.conflicts.recordSeeds(rows)
	d.hnswOnPutSeedsLocked(name, t, rows)
	d.sidecarsOnPutSeedsMaybeSkipPGFTSLocked(name, t, rows, skipPGFTS)
	return err
}

func (a *fileAccess) put() error {
	t, c := a.table, a.c
	if !t.isColumnar() {
		return putSeedsAtomic(t.collection, a.rows)
	}
	defer c.resetColScratch()
	for i := range a.rows {
		c.colKeys, c.colDocs = append(c.colKeys, byteview.Bytes(a.rows[i].key)), append(c.colDocs, a.rows[i].document)
	}
	return t.putColumnarDocs(c.colKeys, c.colDocs)
}
