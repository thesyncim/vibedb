package pgwire

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const defaultCopyBatchRows = 4096

// copyFromTxn tracks the rows accepted by the backend across COPY batches.
// An explicit transaction belongs to the caller. COPY may only commit or
// roll back a transaction it started itself.
type copyFromTxn struct {
	sql        BackendSession
	job        *dbjob.Job
	rows       int64
	chunkRows  int
	chunkLimit int
	rowLimit   int
	owned      bool
	sealed     bool
}

func (tx *copyFromTxn) batchSize(rows, paramCols int) int {
	if paramCols > 0 {
		rows = min(rows, maxParameters/paramCols)
	}
	if tx.chunkLimit > 0 {
		rows = min(rows, tx.chunkLimit)
	}
	if tx.rowLimit > 0 {
		rows = min(rows, tx.rowLimit)
	}
	return max(1, rows)
}

func (tx *copyFromTxn) limitError() *pgError {
	return newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
		"COPY FROM on this endpoint is atomic and carries at most %d rows in one transaction; "+
			"the load was rolled back with nothing written: split it into loads of at most %d rows or SET vibedb.copy_chunk_rows = %d",
		tx.rowLimit, tx.rowLimit, tx.rowLimit))
}

func (tx *copyFromTxn) rollback(ctx context.Context) {
	if tx.owned {
		_ = tx.sql.Rollback(context.WithoutCancel(ctx))
		tx.owned = false
	}
}

func (tx *copyFromTxn) commit(ctx context.Context) error {
	if !tx.owned {
		return nil
	}
	err := tx.sql.Commit(ctx)
	tx.owned = false
	if err != nil {
		return asPGError(err)
	}
	return nil
}

func (tx *copyFromTxn) nextChunk(ctx context.Context) error {
	if err := resourceguard.CheckDiskWatermark(); err != nil {
		return asPGError(err)
	}
	if tx.job != nil && !tx.sealed {
		if err := tx.job.Publish(ctx, uint64(tx.rows)); err != nil {
			return asPGError(err)
		}
		tx.sealed = true
	}
	if err := tx.commit(ctx); err != nil {
		return err
	}
	if err := tx.sql.Begin(ctx, sqldriver.TxOptions{}); err != nil {
		return asPGError(err)
	}
	tx.owned = true
	tx.chunkRows = 0
	return nil
}

// nextCopyData ignores Flush and Sync even while draining a failed import.
// A zero-length CopyData payload is distinct from CopyDone.
func (s *session) nextCopyData() (data []byte, done bool, err error) {
	for {
		tag, body, err := s.nextMessage(maxMessageBody, s.server.opts.MessageReadTimeout, waitCopyData)
		if err != nil {
			return nil, false, err
		}
		switch tag {
		case msgCopyData:
			return body, false, nil
		case msgCopyDone:
			return nil, true, nil
		case msgCopyFail:
			msg := string(bytes.TrimRight(body, "\x00"))
			if msg == "" {
				msg = "COPY from stdin failed"
			}
			return nil, false, newError(sqlstateQueryCanceled, msg)
		case msgFlush, msgSync:
			continue
		default:
			return nil, false, newError(sqlstateProtocolViolation,
				fmt.Sprintf("unexpected message %q during COPY FROM STDIN", tag))
		}
	}
}

func (s *session) executeCopyFromStdin(cmd *copyCommand) (resultErr error) {
	cols, colMap, err := s.resolveCopyColumns(cmd)
	if err != nil {
		return err
	}
	forceNull, err := resolveCopyForceFlags(cols, cmd.forceNull)
	if err != nil {
		return err
	}
	forceNotNull, err := resolveCopyForceFlags(cols, cmd.forceNotNull)
	if err != nil {
		return err
	}
	numCols := len(cols)
	colInfos := make([]sqldriver.ColumnInfo, numCols)
	colKinds := make([]copyBinaryKind, numCols)
	colRetains := make([]bool, numCols)
	for i, colName := range cols {
		colInfos[i], _ = colMap.lookup(colName)
		colKinds[i] = resolveCopyBinaryKind(colInfos[i])
		colRetains[i] = copyColumnRetainsBytes(colInfos[i])
	}
	if cmd.format == copyFormatBinary && (len(cmd.forceNull) > 0 || len(cmd.forceNotNull) > 0 || cmd.header) {
		return newError(sqlstateFeatureNotSupported,
			"COPY HEADER/FORCE_NULL/FORCE_NOT_NULL are not supported in binary format")
	}
	ctx := s.operationContext()
	// Prepare the 1-row INSERT up front to validate target table/columns and
	// permissions before entering CopyIn mode. This statement also serves 1-row
	// tails and row-by-row diagnostic replay when a multi-row batch fails.
	stmt1, err := s.sql.Prepare(ctx, buildCopyInsertSQL(cmd.schema, cmd.table, cols, 1))
	if err != nil {
		return asPGError(err)
	}
	defer stmt1.Close()

	if autocommitWrites(s.sql) && !isSessionLocalStatement(stmt1) {
		// Each row would be its own durable request, so a failure part way
		// through would leave a committed prefix. COPY is atomic or refused.
		return newError(sqlstateFeatureNotSupported,
			"COPY FROM is not supported on this endpoint: its writes are individually committed, so a failed load would leave a partial prefix")
	}
	if checker, ok := s.sql.(BackendPrivilegeChecker); ok {
		if err := checker.CheckTablePrivilege(ctx, cmd.table, sqlast.PrivInsert); err != nil {
			return asPGError(err)
		}
	}
	var handle dbjob.Handle
	var job *dbjob.Job
	if source, ok := s.sql.(interface {
		BeginImport(context.Context, string) (context.Context, dbjob.Handle, error)
	}); ok {
		ctx, handle, err = source.BeginImport(ctx, cmd.table)
		job = handle.Job()
		if err != nil {
			return asPGError(err)
		}
		defer func() { resultErr = job.Complete(ctx, resultErr) }()
	}
	tx := copyFromTxn{sql: s.sql, job: job, rowLimit: copyRowLimit(s.sql)}
	if isSessionLocalStatement(stmt1) {
		tx.rowLimit = 0
	}

	// Only COPY's own transaction may be split into explicit chunks.
	if s.sql.State() == sqldriver.SessionIdle {
		if err := s.sql.Begin(ctx, sqldriver.TxOptions{}); err != nil {
			return asPGError(err)
		}
		tx.owned = true
		if s.copyChunkRows > 0 {
			tx.chunkLimit = s.copyChunkRows
			if tx.rowLimit > 0 {
				tx.chunkLimit = min(tx.chunkLimit, tx.rowLimit)
			}
		}
	}

	s.w.copyResponse(msgCopyInResponse, cmd.wireFormat(), numCols)
	if err := s.w.flush(); err != nil {
		tx.rollback(ctx)
		return err
	}

	// Fast path: stream COPY TEXT/CSV/BINARY directly through CopyColumnarStage
	// into sql/driver's direct typed bulk overlay writer (including in-memory
	// and pg_temp tables) or an optional BackendCopyColumnarConsumer (such as
	// the distributed gateway), bypassing per-row text/CSV/binary parsing.
	if len(cmd.forceNull) == 0 && len(cmd.forceNotNull) == 0 {
		if tx.owned && tx.chunkLimit == 0 {
			if bulkSess, ok := s.sql.(interface {
				BeginCopyBulk(context.Context, string, []string) (*sqldriver.CopyBulkWriter, bool, error)
			}); ok {
				if specs, specsOK := copyStageSpecsForColumns(colKinds); specsOK {
					bulkName := cmd.table
					if cmd.schema == "pg_temp" {
						bulkName = "pg_temp." + cmd.table
					}
					bulkWriter, eligible, bulkErr := bulkSess.BeginCopyBulk(ctx, bulkName, cols)
					if bulkErr != nil {
						tx.rollback(ctx)
						return asPGError(bulkErr)
					}
					if eligible && bulkWriter != nil {
						return s.executeCopyFromStdinColumnar(ctx, cmd, specs, bulkWriter, nil, &tx)
					}
				}
			}
		}
		if cmd.schema != "pg_temp" && s.sql.State() == sqldriver.SessionInTransaction {
			if consumer, ok := s.sql.(BackendCopyColumnarConsumer); ok {
				if specs, specsOK := copyStageSpecsForColumns(colKinds); specsOK {
					writer, eligible, cErr := consumer.BeginCopyColumnar(ctx, cmd.schema, cmd.table, cols, colInfos, stmt1)
					if cErr != nil {
						tx.rollback(ctx)
						return asPGError(cErr)
					}
					if eligible && writer != nil {
						return s.executeCopyFromStdinColumnar(ctx, cmd, specs, nil, writer, &tx)
					}
				}
			}
		}
	}

	batchRows := tx.batchSize(defaultCopyBatchRows, numCols)
	batch := copyInsertBatch{
		cmd:    cmd,
		cols:   cols,
		single: stmt1,
		slots:  make([]copyValueSlot, batchRows*numCols),
		args:   make([]any, batchRows*numCols),
		lines:  make([]int64, batchRows),
	}
	defer batch.close()
	if batchRows > 1 {
		batch.arena = make([]byte, 0, min(batchRows*128, 128<<10))
	}

	var (
		pending   []byte
		lineNum   int64
		eofMarker bool
		copyErr   error
		parser    = copyLineParser{fields: make([]copyField, 0, numCols)}
		binDec    copyBinaryDecoder
	)
	if cmd.format == copyFormatBinary {
		binDec.reset(numCols)
	}

	// Check the disk before every new chunk, every 64 text or CSV rows,
	// and every 256 binary rows. Only flushed rows count as job progress.
	beforeRow := func() error {
		if tx.chunkLimit > 0 && tx.chunkRows+batch.count >= tx.chunkLimit {
			if err := batch.flush(ctx, s, &tx); err != nil {
				return err
			}
			return tx.nextChunk(ctx)
		}
		total := tx.rows + int64(batch.count)
		if total > 0 && total%64 == 0 && (cmd.format != copyFormatBinary || total%256 == 0) {
			if job != nil && total%4096 == 0 {
				if err := job.Report(ctx, uint64(tx.rows)); err != nil {
					return asPGError(err)
				}
			}
			if err := resourceguard.CheckDiskWatermark(); err != nil {
				return asPGError(err)
			}
		}
		if tx.chunkLimit == 0 && tx.rowLimit > 0 && total >= int64(tx.rowLimit) {
			return tx.limitError()
		}
		return nil
	}

	finishRow := func() error {
		batch.lines[batch.count] = lineNum
		batch.count++
		if batch.count >= batchRows {
			return batch.flush(ctx, s, &tx)
		}
		return nil
	}

	processLine := func(line []byte) error {
		lineNum++
		// Strip trailing \r for CRLF inputs.
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		if cmd.format == copyFormatText && len(line) == 2 && line[0] == '\\' && line[1] == '.' {
			eofMarker = true
			return batch.flush(ctx, s, &tx)
		}
		if cmd.header && lineNum == 1 {
			return nil
		}
		if parseErr := parser.parseLine(line, cmd, forceNull, forceNotNull); parseErr != nil {
			return copyLineError(parseErr, cmd.table, lineNum)
		}
		if err := beforeRow(); err != nil {
			return err
		}
		if len(parser.fields) != numCols {
			return newError(sqlstateCopyDataException,
				fmt.Sprintf("COPY line %d: expected %d columns, got %d", lineNum, numCols, len(parser.fields))).
				withWhere(fmt.Sprintf("COPY %s, line %d", cmd.table, lineNum))
		}
		base := batch.count * numCols
		for i, f := range parser.fields {
			if f.isNull {
				batch.args[base+i] = nil
				continue
			}
			raw := f.data
			if batchRows > 1 && colRetains[i] {
				if len(raw) == 0 {
					raw = nil
				} else {
					start := len(batch.arena)
					batch.arena = append(batch.arena, raw...)
					raw = batch.arena[start:len(batch.arena):len(batch.arena)]
				}
			}
			val, convErr := convertCopyFieldSlot(raw, colInfos[i], &batch.slots[base+i])
			if convErr != nil {
				// A typed input function's own SQLSTATE and message (22003
				// out of range, 22P02 syntax) stand as PostgreSQL reports
				// them, with the line in CONTEXT.
				var typed *pgError
				if errors.As(convErr, &typed) {
					return newError(typed.code, typed.message).
						withWhere(fmt.Sprintf("COPY %s, line %d, column %s: %q", cmd.table, lineNum, cols[i], raw))
				}
				return newError(sqlstateInvalidTextRepresentation,
					fmt.Sprintf("COPY line %d, column %s: %v", lineNum, cols[i], convErr)).
					withWhere(fmt.Sprintf("COPY %s, line %d", cmd.table, lineNum))
			}
			batch.args[base+i] = val
		}
		return finishRow()
	}

	processBinaryRow := func(fields []copyField) error {
		lineNum++
		if err := beforeRow(); err != nil {
			return err
		}
		base := batch.count * numCols
		for i, f := range fields {
			if f.isNull {
				batch.args[base+i] = nil
				continue
			}
			val, convErr := convertCopyBinaryFieldSlot(f.data, colKinds[i], &batch.slots[base+i], &batch.arena)
			if convErr != nil {
				return copyLineError(convErr, cmd.table, lineNum)
			}
			batch.args[base+i] = val
		}
		return finishRow()
	}

	for {
		body, done, err := s.nextCopyData()
		if err != nil {
			tx.rollback(ctx)
			return err
		}
		if done {
			break
		}
		if copyErr != nil || eofMarker {
			continue
		}
		if cmd.format == copyFormatBinary {
			if err := binDec.feed(body, numCols, processBinaryRow); err != nil {
				copyErr = copyLineError(err, cmd.table, lineNum)
			}
			if binDec.eofTrailer {
				eofMarker = true
			}
			continue
		}
		var buf []byte
		usingPending := len(pending) > 0
		if usingPending {
			pending = append(pending, body...)
			buf = pending
		} else {
			buf = body
		}
		consumed := 0
		for consumed < len(buf) {
			var nl int
			if cmd.format == copyFormatCSV {
				nl = swarFindCSVRecord(buf[consumed:], cmd.delimiter, cmd.quote, cmd.escape)
			} else {
				nl = bytes.IndexByte(buf[consumed:], '\n')
			}
			if nl < 0 {
				break
			}
			line := buf[consumed : consumed+nl]
			consumed += nl + 1
			if err := processLine(line); err != nil {
				copyErr = err
				break
			}
			if eofMarker {
				consumed = len(buf)
				break
			}
		}
		if copyErr != nil || eofMarker {
			pending = pending[:0]
		} else if usingPending {
			if consumed == len(pending) {
				pending = pending[:0]
			} else if consumed > 0 {
				rem := copy(pending, pending[consumed:])
				pending = pending[:rem]
			}
		} else if consumed < len(body) {
			pending = append(pending[:0], body[consumed:]...)
		}
	}
	if cmd.format == copyFormatBinary {
		if copyErr == nil {
			if err := binDec.finish(); err != nil {
				copyErr = copyLineError(err, cmd.table, lineNum)
			}
		}
	} else if copyErr == nil && !eofMarker && len(pending) > 0 {
		copyErr = processLine(pending)
	}
	if copyErr == nil {
		copyErr = batch.flush(ctx, s, &tx)
	}
	if copyErr == nil && job != nil {
		if e := job.Publish(ctx, uint64(tx.rows)); e != nil {
			copyErr = asPGError(e)
		}
	}
	if copyErr != nil {
		tx.rollback(ctx)
		return copyErr
	}
	if err := tx.commit(ctx); err != nil {
		return err
	}
	s.w.commandCompleteCopy(tx.rows)
	return nil
}
