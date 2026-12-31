package pgwire

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/dbjob"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/resourceguard"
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

type copyFromMeta struct {
	cols         []string
	colInfos     []sqldriver.ColumnInfo
	colKinds     []copyBinaryKind
	colRetains   []bool
	forceNull    []bool
	forceNotNull []bool
}

func (s *session) prepareCopyFromMeta(cmd *copyCommand) (*copyFromMeta, error) {
	cols, colMap, err := s.resolveCopyColumns(cmd)
	if err != nil {
		return nil, err
	}
	forceNull, err := resolveCopyForceFlags(cols, cmd.forceNull)
	if err != nil {
		return nil, err
	}
	forceNotNull, err := resolveCopyForceFlags(cols, cmd.forceNotNull)
	if err != nil {
		return nil, err
	}
	if cmd.format == copyFormatBinary && (len(cmd.forceNull) > 0 || len(cmd.forceNotNull) > 0 || cmd.header) {
		return nil, newError(sqlstateFeatureNotSupported,
			"COPY HEADER/FORCE_NULL/FORCE_NOT_NULL are not supported in binary format")
	}
	numCols := len(cols)
	meta := &copyFromMeta{
		cols:         cols,
		colInfos:     make([]sqldriver.ColumnInfo, numCols),
		colKinds:     make([]copyBinaryKind, numCols),
		colRetains:   make([]bool, numCols),
		forceNull:    forceNull,
		forceNotNull: forceNotNull,
	}
	for i, colName := range cols {
		meta.colInfos[i], _ = colMap.lookup(colName)
		if cmd.format == copyFormatBinary && isCopyTimeType(meta.colInfos[i]) {
			var buf [32]byte
			return nil, newError(sqlstateFeatureNotSupported,
				fmt.Sprintf("COPY FORMAT BINARY is not supported for column %q of type %s", colName, copySQLTypeBaseUpper(meta.colInfos[i], &buf)))
		}
		meta.colKinds[i] = resolveCopyBinaryKind(meta.colInfos[i])
		meta.colRetains[i] = copyColumnRetainsBytes(meta.colInfos[i])
	}
	return meta, nil
}

// tryCopyFromColumnar streams COPY TEXT/CSV/BINARY directly through
// CopyColumnarStage into sql/driver's direct typed bulk overlay writer or an
// optional BackendCopyColumnarConsumer, bypassing per-row parsing.
func (s *session) tryCopyFromColumnar(
	ctx context.Context,
	cmd *copyCommand,
	meta *copyFromMeta,
	stmt1 BackendStatement,
	tx *copyFromTxn,
) (bool, error) {
	if len(cmd.forceNull) > 0 || len(cmd.forceNotNull) > 0 {
		return false, nil
	}
	specs, specsOK := copyStageSpecsForCopy(cmd.format, meta.colKinds, meta.colInfos)
	if !specsOK {
		return false, nil
	}
	if tx.owned && tx.chunkLimit == 0 {
		if bulkSess, ok := s.sql.(interface {
			BeginCopyBulk(context.Context, string, []string) (*sqldriver.CopyBulkWriter, bool, error)
		}); ok {
			bulkName := cmd.table
			if cmd.schema == "pg_temp" {
				bulkName = "pg_temp." + cmd.table
			}
			bulkWriter, eligible, err := bulkSess.BeginCopyBulk(ctx, bulkName, meta.cols)
			if err != nil {
				tx.rollback(ctx)
				return true, asPGError(err)
			}
			if eligible && bulkWriter != nil {
				return true, s.executeCopyFromStdinColumnar(ctx, cmd, specs, bulkWriter, nil, tx)
			}
		}
	}
	if cmd.schema != "pg_temp" && s.sql.State() == sqldriver.SessionInTransaction {
		if consumer, ok := s.sql.(BackendCopyColumnarConsumer); ok {
			writer, eligible, err := consumer.BeginCopyColumnar(ctx, cmd.schema, cmd.table, meta.cols, meta.colInfos, stmt1)
			if err != nil {
				tx.rollback(ctx)
				return true, asPGError(err)
			}
			if eligible && writer != nil {
				return true, s.executeCopyFromStdinColumnar(ctx, cmd, specs, nil, writer, tx)
			}
		}
	}
	return false, nil
}

type copyFromRunner struct {
	s         *session
	ctx       context.Context
	cmd       *copyCommand
	meta      *copyFromMeta
	tx        *copyFromTxn
	batch     copyInsertBatch
	batchRows int
	parser    copyLineParser
	binDec    copyBinaryDecoder
	lineNum   int64
	eofMarker bool
}

// beforeRow checks the disk before every new chunk, every 64 text/CSV rows,
// and every 256 binary rows. Only flushed rows count as job progress.
func (r *copyFromRunner) beforeRow() error {
	if r.tx.chunkLimit > 0 && r.tx.chunkRows+r.batch.count >= r.tx.chunkLimit {
		if err := r.batch.flush(r.ctx, r.s, r.tx); err != nil {
			return err
		}
		return r.tx.nextChunk(r.ctx)
	}
	total := r.tx.rows + int64(r.batch.count)
	if total > 0 && total%64 == 0 && (r.cmd.format != copyFormatBinary || total%256 == 0) {
		if r.tx.job != nil && total%4096 == 0 {
			if err := r.tx.job.Report(r.ctx, uint64(r.tx.rows)); err != nil {
				return asPGError(err)
			}
		}
		if err := resourceguard.CheckDiskWatermark(); err != nil {
			return asPGError(err)
		}
	}
	if r.tx.chunkLimit == 0 && r.tx.rowLimit > 0 && total >= int64(r.tx.rowLimit) {
		return r.tx.limitError()
	}
	return nil
}

func (r *copyFromRunner) finishRow() error {
	r.batch.lines[r.batch.count] = r.lineNum
	r.batch.count++
	if r.batch.count >= r.batchRows {
		return r.batch.flush(r.ctx, r.s, r.tx)
	}
	return nil
}

func (r *copyFromRunner) processLine(line []byte) error {
	r.lineNum++
	// Strip trailing \r for CRLF inputs.
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	if r.cmd.format == copyFormatText && len(line) == 2 && line[0] == '\\' && line[1] == '.' {
		r.eofMarker = true
		return r.batch.flush(r.ctx, r.s, r.tx)
	}
	if r.cmd.header && r.lineNum == 1 {
		return nil
	}
	if err := r.parser.parseLine(line, r.cmd, r.meta.forceNull, r.meta.forceNotNull); err != nil {
		return copyLineError(err, r.cmd.table, r.lineNum)
	}
	if err := r.beforeRow(); err != nil {
		return err
	}
	numCols := len(r.meta.cols)
	if len(r.parser.fields) != numCols {
		return newError(sqlstateCopyDataException,
			fmt.Sprintf("COPY line %d: expected %d columns, got %d", r.lineNum, numCols, len(r.parser.fields))).
			withWhere(fmt.Sprintf("COPY %s, line %d", r.cmd.table, r.lineNum))
	}
	base := r.batch.count * numCols
	for i, f := range r.parser.fields {
		if f.isNull {
			r.batch.args[base+i] = nil
			continue
		}
		raw := f.data
		if r.batchRows > 1 && r.meta.colRetains[i] {
			if len(raw) == 0 {
				raw = nil
			} else {
				start := len(r.batch.arena)
				r.batch.arena = append(r.batch.arena, raw...)
				raw = r.batch.arena[start:len(r.batch.arena):len(r.batch.arena)]
			}
		}
		val, convErr := convertCopyFieldSlot(raw, r.meta.colInfos[i], &r.batch.slots[base+i])
		if convErr != nil {
			// A typed input function's own SQLSTATE and message (22003 out of
			// range, 22P02 syntax) stand as PostgreSQL reports them, with the
			// line in CONTEXT.
			var typed *pgError
			if errors.As(convErr, &typed) {
				return newError(typed.code, typed.message).
					withWhere(fmt.Sprintf("COPY %s, line %d, column %s: %q", r.cmd.table, r.lineNum, r.meta.cols[i], raw))
			}
			return newError(sqlstateInvalidTextRepresentation,
				fmt.Sprintf("COPY line %d, column %s: %v", r.lineNum, r.meta.cols[i], convErr)).
				withWhere(fmt.Sprintf("COPY %s, line %d", r.cmd.table, r.lineNum))
		}
		r.batch.args[base+i] = val
	}
	return r.finishRow()
}

func (r *copyFromRunner) processBinaryRow(fields []copyField) error {
	r.lineNum++
	if err := r.beforeRow(); err != nil {
		return err
	}
	base := r.batch.count * len(r.meta.cols)
	for i, f := range fields {
		if f.isNull {
			r.batch.args[base+i] = nil
			continue
		}
		val, convErr := convertCopyBinaryFieldSlot(f.data, r.meta.colKinds[i], &r.batch.slots[base+i], &r.batch.arena)
		if convErr != nil {
			return copyLineError(convErr, r.cmd.table, r.lineNum)
		}
		r.batch.args[base+i] = val
	}
	return r.finishRow()
}

func (r *copyFromRunner) run() (error, bool) {
	numCols := len(r.meta.cols)
	var pending []byte
	var copyErr error
	for {
		body, done, err := r.s.nextCopyData()
		if err != nil {
			return err, true
		}
		if done {
			break
		}
		if copyErr != nil || (r.eofMarker && r.cmd.format != copyFormatBinary) {
			continue
		}
		if r.cmd.format == copyFormatBinary {
			if err := r.binDec.feed(body, numCols, r.processBinaryRow); err != nil {
				copyErr = copyLineError(err, r.cmd.table, r.lineNum)
			}
			if r.binDec.eofTrailer {
				r.eofMarker = true
			}
			continue
		}
		usingPending := len(pending) > 0
		buf := body
		if usingPending {
			pending = append(pending, body...)
			buf = pending
		}
		consumed := 0
		for consumed < len(buf) {
			var nl int
			if r.cmd.format == copyFormatCSV {
				nl = swarFindCSVRecord(buf[consumed:], r.cmd.delimiter, r.cmd.quote, r.cmd.escape)
			} else {
				nl = bytes.IndexByte(buf[consumed:], '\n')
			}
			if nl < 0 {
				break
			}
			line := buf[consumed : consumed+nl]
			consumed += nl + 1
			if err := r.processLine(line); err != nil {
				copyErr = err
				break
			}
			if r.eofMarker {
				consumed = len(buf)
				break
			}
		}
		if copyErr != nil || r.eofMarker {
			pending = pending[:0]
		} else {
			compactPending(&pending, usingPending, body, consumed)
		}
	}
	if r.cmd.format == copyFormatBinary {
		if copyErr == nil {
			if err := r.binDec.finish(); err != nil {
				copyErr = copyLineError(err, r.cmd.table, r.lineNum)
			}
		}
	} else if copyErr == nil && !r.eofMarker && len(pending) > 0 {
		copyErr = r.processLine(pending)
	}
	return copyErr, false
}

func (s *session) executeCopyFromStdin(cmd *copyCommand) (resultErr error) {
	meta, err := s.prepareCopyFromMeta(cmd)
	if err != nil {
		return err
	}
	numCols := len(meta.cols)
	ctx := s.operationContext()
	// Prepare the 1-row INSERT up front to validate target table/columns and
	// permissions before entering CopyIn mode. This statement also serves 1-row
	// tails and row-by-row diagnostic replay when a multi-row batch fails.
	stmt1, err := s.sql.Prepare(ctx, buildCopyInsertSQL(cmd.schema, cmd.table, meta.cols, 1))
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
	if handled, err := s.tryCopyFromColumnar(ctx, cmd, meta, stmt1, &tx); handled {
		return err
	}

	batchRows := tx.batchSize(defaultCopyBatchRows, numCols)
	r := copyFromRunner{
		s:         s,
		ctx:       ctx,
		cmd:       cmd,
		meta:      meta,
		tx:        &tx,
		batchRows: batchRows,
		batch: copyInsertBatch{
			cmd:    cmd,
			cols:   meta.cols,
			single: stmt1,
			slots:  make([]copyValueSlot, batchRows*numCols),
			args:   make([]any, batchRows*numCols),
			lines:  make([]int64, batchRows),
		},
		parser: copyLineParser{fields: make([]copyField, 0, numCols)},
	}
	defer r.batch.close()
	if batchRows > 1 {
		r.batch.arena = make([]byte, 0, min(batchRows*128, 128<<10))
	}
	if cmd.format == copyFormatBinary {
		r.binDec.reset(numCols)
	}

	copyErr, transportErr := r.run()
	if transportErr {
		tx.rollback(ctx)
		return copyErr
	}
	if copyErr == nil {
		copyErr = r.batch.flush(ctx, s, &tx)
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
