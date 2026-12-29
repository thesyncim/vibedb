package pgdump

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"strings"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	// maxParamsPerInsert caps parameter count per prepared multi-row INSERT.
	maxParamsPerInsert = 16384
	// maxRetainedLineBytes caps scratch buffer retention across COPY blocks.
	maxRetainedLineBytes = 4 << 20
)

// copyStreamError marks a COPY failure of the input stream itself: a read
// error or a missing terminator. The block cannot be skipped, so the import
// stops there even under WithContinueOnError.
type copyStreamError struct{ err error }

func (e *copyStreamError) Error() string { return e.err.Error() }
func (e *copyStreamError) Unwrap() error { return e.err }

// copyTailError marks a COPY failure raised after the block's terminator was
// consumed: the stream already stands at the next statement.
type copyTailError struct{ err error }

func (e *copyTailError) Error() string { return e.err.Error() }
func (e *copyTailError) Unwrap() error { return e.err }

// copyReadError wraps a ReadCopyLine failure as a copyStreamError.
func copyReadError(err error) error {
	if errors.Is(err, io.EOF) {
		err = errors.New("unexpected EOF before COPY terminator \\.")
	}
	return &copyStreamError{err: err}
}

// skipCopyBlock discards the rest of a COPY data block through its terminator.
func skipCopyBlock(sr *StreamReader) error {
	for {
		line, err := sr.ReadCopyLine()
		if err != nil {
			return copyReadError(err)
		}
		if IsCopyTerminator(line) {
			return nil
		}
	}
}

func trimCopyArena(arena []byte) []byte {
	if cap(arena) > maxRetainedLineBytes {
		return make([]byte, 0, 64<<10)
	}
	return arena[:0]
}

func releaseCopyScratch(arenaPtr *[]byte, arena []byte, argsPtr *[]any, args []any) {
	if cap(arena) <= maxRetainedLineBytes {
		*arenaPtr = arena[:0]
	} else {
		*arenaPtr = nil
	}
	*argsPtr = args[:0]
}

func readAndDecodeCopyLine(sr *StreamReader, scratch *CopyRowScratch, numCols int, lineNum int64) (line []byte, done bool, err error) {
	line, err = sr.ReadCopyLine()
	if err != nil {
		return nil, false, copyReadError(err)
	}
	if IsCopyTerminator(line) {
		return nil, true, nil
	}
	if err := DecodeCopyRow(line, scratch); err != nil {
		return nil, false, fmt.Errorf("line %d: %w", lineNum, err)
	}
	if len(scratch.Fields) != numCols {
		return nil, false, fmt.Errorf("line %d: expected %d columns, got %d", lineNum, numCols, len(scratch.Fields))
	}
	return line, false, nil
}

func importCopyBlock(
	ctx context.Context,
	conn *sql.Conn,
	sr *StreamReader,
	hdr CopyHeader,
	cfg Options,
	scratch *CopyRowScratch,
	arenaPtr *[]byte,
	argsPtr *[]any,
	onRows func(delta int64),
) (int64, error) {
	cols, colInfos, err := resolveCopyTableColumns(ctx, conn, hdr)
	if err != nil {
		return 0, err
	}
	numCols := len(cols)
	if numCols == 0 {
		return 0, fmt.Errorf("table %q has no target COPY columns", hdr.Table)
	}

	insertBatch := cfg.InsertBatchRows
	if insertBatch*numCols > maxParamsPerInsert {
		insertBatch = maxParamsPerInsert / numCols
		if insertBatch < 1 {
			insertBatch = 1
		}
	}
	if insertBatch > cfg.BatchSize {
		insertBatch = cfg.BatchSize
	}

	// Direct autocommit fast path: when an entire commit batch fits into a
	// single multi-row INSERT (e.g. 64 rows on embedded VibeDB), prepare the
	// multi-row INSERT ONCE for the entire table on conn (avoiding per-batch
	// BEGIN/PREPARE/COMMIT overhead and tx overlay map allocations).
	if insertBatch == cfg.BatchSize {
		return importCopyBlockDirect(ctx, conn, sr, hdr, cols, colInfos, insertBatch, cfg.MaxBatchBytes, scratch, arenaPtr, argsPtr, onRows)
	}

	fullInsertSQL := buildBatchInsertSQL(hdr.Table, cols, insertBatch)
	oneInsertSQL := buildBatchInsertSQL(hdr.Table, cols, 1)

	arena := (*arenaPtr)[:0]
	staged := make([]stagedCopyVal, 0, insertBatch*numCols)
	args := (*argsPtr)[:0]
	if cap(args) < insertBatch*numCols {
		args = make([]any, 0, insertBatch*numCols)
	}

	var (
		tx        *sql.Tx
		fullStmt  *sql.Stmt
		oneStmt   *sql.Stmt
		txRows    int
		txBytes   int
		batchRows int
		totalRows int64
		// committed counts the rows whose transaction committed; it is what
		// a failed block leaves in the table.
		committed int64
		lineNum   int64
	)

	closeTxStmts := func() {
		if fullStmt != nil {
			_ = fullStmt.Close()
			fullStmt = nil
		}
		if oneStmt != nil {
			_ = oneStmt.Close()
			oneStmt = nil
		}
	}

	ensureTx := func() error {
		if tx != nil {
			return nil
		}
		var txErr error
		tx, txErr = conn.BeginTx(ctx, nil)
		if txErr != nil {
			return txErr
		}
		txRows = 0
		txBytes = 0
		return nil
	}

	flushInsertBatch := func() error {
		if batchRows == 0 {
			return nil
		}
		if err := ensureTx(); err != nil {
			return err
		}
		if batchRows == insertBatch && insertBatch > 1 {
			if fullStmt == nil {
				var pErr error
				fullStmt, pErr = tx.PrepareContext(ctx, fullInsertSQL)
				if pErr != nil {
					return pErr
				}
			}
			args = materializeStagedArgs(args[:0], staged, arena)
			if _, err := fullStmt.ExecContext(ctx, args...); err != nil {
				return err
			}
		} else {
			if oneStmt == nil {
				var pErr error
				oneStmt, pErr = tx.PrepareContext(ctx, oneInsertSQL)
				if pErr != nil {
					return pErr
				}
			}
			for r := 0; r < batchRows; r++ {
				rowSlice := staged[r*numCols : (r+1)*numCols]
				args = materializeStagedArgs(args[:0], rowSlice, arena)
				if _, err := oneStmt.ExecContext(ctx, args...); err != nil {
					return err
				}
			}
		}
		flushed := int64(batchRows)
		txRows += batchRows
		totalRows += flushed
		batchRows = 0
		staged = staged[:0]
		arena = trimCopyArena(arena)
		if onRows != nil {
			onRows(flushed)
		}
		return nil
	}

	commitTx := func() error {
		if err := flushInsertBatch(); err != nil {
			return err
		}
		if tx == nil {
			return nil
		}
		closeTxStmts()
		cErr := tx.Commit()
		tx = nil
		txRows = 0
		txBytes = 0
		if cErr == nil {
			committed = totalRows
		}
		return cErr
	}

	rollbackTx := func() {
		closeTxStmts()
		if tx != nil {
			_ = tx.Rollback()
			tx = nil
		}
	}

	defer func() {
		rollbackTx()
		releaseCopyScratch(arenaPtr, arena, argsPtr, args)
	}()

	for {
		line, done, err := readAndDecodeCopyLine(sr, scratch, numCols, lineNum+1)
		if err != nil {
			return committed, err
		}
		if done {
			break
		}
		lineNum++

		// If adding this row would push the active transaction over MaxBatchBytes,
		// commit first so even multi-MB full_text rows never hit MaxBatchBytes.
		rowApproxBytes := len(line) + 64
		if (txRows+batchRows) > 0 && (txBytes+rowApproxBytes > cfg.MaxBatchBytes || txRows+batchRows >= cfg.BatchSize) {
			if err := commitTx(); err != nil {
				return committed, fmt.Errorf("commit batch before line %d: %w", lineNum, err)
			}
		}

		staged, arena, err = stageCopyRow(staged, arena, scratch.Fields, cols, colInfos, lineNum)
		if err != nil {
			return committed, err
		}
		batchRows++
		txBytes += rowApproxBytes

		if batchRows >= insertBatch {
			if err := flushInsertBatch(); err != nil {
				return committed, fmt.Errorf("insert batch at line %d: %w", lineNum, err)
			}
		}
		if txRows >= cfg.BatchSize || txBytes >= cfg.MaxBatchBytes {
			if err := commitTx(); err != nil {
				return committed, fmt.Errorf("commit at line %d: %w", lineNum, err)
			}
		}
	}

	if err := commitTx(); err != nil {
		return committed, &copyTailError{err: fmt.Errorf("final commit: %w", err)}
	}
	return totalRows, nil
}

// importCopyBlockDirect prepares ONE full-batch multi-row INSERT on conn for
// the entire COPY table, executing each batch as a single atomic table
// update with zero per-batch SQL re-preparation and zero tx overlay allocations.
func importCopyBlockDirect(
	ctx context.Context,
	conn *sql.Conn,
	sr *StreamReader,
	hdr CopyHeader,
	cols []string,
	colInfos []sqldriver.ColumnInfo,
	batchLimit int,
	maxBatchBytes int,
	scratch *CopyRowScratch,
	arenaPtr *[]byte,
	argsPtr *[]any,
	onRows func(delta int64),
) (int64, error) {
	numCols := len(cols)
	fullInsertSQL := buildBatchInsertSQL(hdr.Table, cols, batchLimit)
	oneInsertSQL := buildBatchInsertSQL(hdr.Table, cols, 1)

	var (
		fullStmt   *sql.Stmt
		oneStmt    *sql.Stmt
		arena      = (*arenaPtr)[:0]
		staged     = make([]stagedCopyVal, 0, batchLimit*numCols)
		args       = (*argsPtr)[:0]
		batchRows  int
		batchBytes int
		totalRows  int64
		lineNum    int64
	)
	if cap(args) < batchLimit*numCols {
		args = make([]any, 0, batchLimit*numCols)
	}
	defer func() {
		if fullStmt != nil {
			_ = fullStmt.Close()
		}
		if oneStmt != nil {
			_ = oneStmt.Close()
		}
		releaseCopyScratch(arenaPtr, arena, argsPtr, args)
	}()

	flush := func() error {
		if batchRows == 0 {
			return nil
		}
		if batchRows == batchLimit && batchLimit > 1 {
			if fullStmt == nil {
				var pErr error
				fullStmt, pErr = conn.PrepareContext(ctx, fullInsertSQL)
				if pErr != nil {
					return pErr
				}
			}
			args = materializeStagedArgs(args[:0], staged, arena)
			if _, err := fullStmt.ExecContext(ctx, args...); err != nil {
				return err
			}
		} else if batchRows == 1 {
			if oneStmt == nil {
				var pErr error
				oneStmt, pErr = conn.PrepareContext(ctx, oneInsertSQL)
				if pErr != nil {
					return pErr
				}
			}
			args = materializeStagedArgs(args[:0], staged, arena)
			if _, err := oneStmt.ExecContext(ctx, args...); err != nil {
				return err
			}
		} else {
			// Exact-size multi-row INSERT for partial/tail batch: single atomic commit!
			partialSQL := buildBatchInsertSQL(hdr.Table, cols, batchRows)
			args = materializeStagedArgs(args[:0], staged, arena)
			if _, err := conn.ExecContext(ctx, partialSQL, args...); err != nil {
				return err
			}
		}
		flushed := int64(batchRows)
		totalRows += flushed
		batchRows = 0
		batchBytes = 0
		staged = staged[:0]
		arena = trimCopyArena(arena)
		if onRows != nil {
			onRows(flushed)
		}
		return nil
	}

	for {
		line, done, err := readAndDecodeCopyLine(sr, scratch, numCols, lineNum+1)
		if err != nil {
			return totalRows, err
		}
		if done {
			break
		}
		lineNum++

		rowApproxBytes := len(line) + 64
		if batchRows > 0 && batchBytes+rowApproxBytes > maxBatchBytes {
			if err := flush(); err != nil {
				return totalRows, fmt.Errorf("insert batch before line %d: %w", lineNum, err)
			}
		}

		staged, arena, err = stageCopyRow(staged, arena, scratch.Fields, cols, colInfos, lineNum)
		if err != nil {
			return totalRows, err
		}
		batchRows++
		batchBytes += rowApproxBytes

		if batchRows >= batchLimit || batchBytes >= maxBatchBytes {
			if err := flush(); err != nil {
				return totalRows, fmt.Errorf("insert batch at line %d: %w", lineNum, err)
			}
		}
	}

	if err := flush(); err != nil {
		return totalRows, &copyTailError{err: fmt.Errorf("final flush: %w", err)}
	}
	return totalRows, nil
}

func buildBatchInsertSQL(table string, cols []string, rows int) string {
	var sb strings.Builder
	sb.WriteString("INSERT INTO ")
	quoteIdent(&sb, table)
	sb.WriteString(" (")
	for i, c := range cols {
		if i > 0 {
			sb.WriteString(", ")
		}
		quoteIdent(&sb, c)
	}
	sb.WriteString(") VALUES ")
	for r := 0; r < rows; r++ {
		if r > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('(')
		for c := range cols {
			if c > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte('?')
		}
		sb.WriteByte(')')
	}
	return sb.String()
}

func quoteIdent(sb *strings.Builder, name string) {
	sb.WriteByte('"')
	for i := 0; i < len(name); i++ {
		if name[i] == '"' {
			sb.WriteString(`""`)
		} else {
			sb.WriteByte(name[i])
		}
	}
	sb.WriteByte('"')
}
