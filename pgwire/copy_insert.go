package pgwire

import (
	"context"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	copyBatchSavepointName    = "__vibedb_copy_batch"
	copyBatchMaxRetainedArena = 2 << 20
)

// copyInsertBatch owns the converted arguments and input line numbers for a
// multi-row INSERT. The caller owns single, which also serves diagnostic replay.
type copyInsertBatch struct {
	cmd    *copyCommand
	cols   []string
	single BackendStatement
	full   BackendStatement
	slots  []copyValueSlot
	args   []any
	lines  []int64
	arena  []byte
	count  int
}

func (b *copyInsertBatch) close() {
	if b.full != nil {
		_ = b.full.Close()
	}
}

func (b *copyInsertBatch) reset() {
	n := b.count * len(b.cols)
	clear(b.args[:n])
	clear(b.slots[:n])
	b.count = 0
	if cap(b.arena) > copyBatchMaxRetainedArena {
		b.arena = nil
	} else {
		b.arena = b.arena[:0]
	}
}

func (b *copyInsertBatch) execRow(ctx context.Context, i int) error {
	width := len(b.cols)
	if _, err := b.single.Exec(ctx, b.args[i*width:(i+1)*width]); err != nil {
		return copyLineError(err, b.cmd.table, b.lines[i])
	}
	return nil
}

func (b *copyInsertBatch) flush(ctx context.Context, s *session, tx *copyFromTxn) error {
	if b.count == 0 {
		return nil
	}
	defer b.reset()
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	if b.count == 1 {
		if err := b.execRow(ctx, 0); err != nil {
			return err
		}
		tx.rows++
		tx.chunkRows++
		return nil
	}

	// Reuse the full batch statement. A partial batch has its own arity.
	stmt := b.full
	full := b.count == len(b.lines)
	if !full || stmt == nil {
		var err error
		stmt, err = tx.sql.Prepare(ctx, buildCopyInsertSQL(b.cmd.schema, b.cmd.table, b.cols, b.count))
		if full {
			b.full = stmt
		}
		if err != nil {
			return asPGError(err)
		}
		if !full {
			defer stmt.Close()
		}
	}

	saved := tx.sql.State() == sqldriver.SessionInTransaction
	if saved {
		if err := tx.sql.Savepoint(ctx, copyBatchSavepointName); err != nil {
			// A healthy transaction without a savepoint can still execute each
			// row once and report the exact input line on failure.
			if tx.sql.State() != sqldriver.SessionInTransaction {
				return asPGError(err)
			}
			for i := range b.count {
				if err := b.execRow(ctx, i); err != nil {
					return err
				}
				tx.rows++
				tx.chunkRows++
			}
			return nil
		}
	}

	if _, err := stmt.Exec(ctx, b.args[:b.count*len(b.cols)]); err != nil {
		if !saved || ctx.Err() != nil {
			return asPGError(err)
		}
		return b.diagnose(ctx, tx, err)
	}
	if saved {
		if err := tx.sql.ReleaseSavepoint(ctx, copyBatchSavepointName); err != nil {
			return asPGError(err)
		}
	}
	tx.rows += int64(b.count)
	tx.chunkRows += b.count
	return nil
}

// diagnose replays only after rolling back the failed batch. Rewind again
// before releasing the savepoint so no successfully replayed prefix survives.
func (b *copyInsertBatch) diagnose(ctx context.Context, tx *copyFromTxn, cause error) error {
	if err := tx.sql.RollbackTo(ctx, copyBatchSavepointName); err != nil {
		return asPGError(cause)
	}
	var rowErr error
	for i := range b.count {
		if rowErr = b.execRow(ctx, i); rowErr != nil {
			break
		}
	}
	_ = tx.sql.RollbackTo(ctx, copyBatchSavepointName)
	_ = tx.sql.ReleaseSavepoint(ctx, copyBatchSavepointName)
	if !tx.owned {
		tx.sql.MarkFailed()
	}
	if rowErr != nil {
		return rowErr
	}
	return asPGError(cause)
}
