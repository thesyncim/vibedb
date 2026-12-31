package pgwire

import (
	"context"
	"slices"
	"strings"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/resourceguard"
	"github.com/thesyncim/vibemem/memlife"
)

// BackendCopyColumnarConsumer is optionally implemented by a backend session
// (such as the distributed gateway) to receive COPY FROM STDIN rows decoded
// through CopyColumnarStage's SWAR columnar pipeline instead of the per-row
// text/CSV/binary parser.
type BackendCopyColumnarConsumer interface {
	BeginCopyColumnar(ctx context.Context, schema, table string, cols []string, colInfos []sqldriver.ColumnInfo, stmt1 BackendStatement) (BackendCopyColumnarWriter, bool, error)
}

// BackendCopyColumnarWriter consumes column-major COPY batches inside the
// active transaction. firstLine is the 1-based input line number of row 0 in
// the batch (accounting for optional HEADER). Close releases reusable scratch.
type BackendCopyColumnarWriter interface {
	WriteBatch(ctx context.Context, cols []CopyColumnSlab, rows int, firstLine int64) error
	Close()
}

var copyStageSpecByKind = [...]CopyStageColumnSpec{
	copyBinInt2:        CopyStageColInt64(16),
	copyBinInt4:        CopyStageColInt64(32),
	copyBinInt8:        CopyStageColInt64(64),
	copyBinFloat4:      CopyStageColFloat32(),
	copyBinFloat8:      CopyStageColFloat64(),
	copyBinFloatAny:    CopyStageColFloatAny(),
	copyBinBool:        CopyStageColBool(),
	copyBinText:        CopyStageColText(),
	copyBinBytea:       CopyStageColBytea(),
	copyBinUUID:        CopyStageColUUID(),
	copyBinDate:        CopyStageColDate(),
	copyBinTimestamp:   CopyStageColTimestamp(),
	copyBinTimestamptz: CopyStageColTimestamptz(),
	copyBinJSON:        CopyStageColJSON(),
	copyBinJSONB:       CopyStageColJSONB(),
}

func isCopyJSONSQLType(sqlType string) bool {
	up := strings.ToUpper(strings.TrimSpace(sqlType))
	return up == "JSON" || up == "JSONB"
}

func copyStageSpecsForColumns(kinds []copyBinaryKind) ([]CopyStageColumnSpec, bool) {
	specs := make([]CopyStageColumnSpec, len(kinds))
	for i, k := range kinds {
		if int(k) >= len(copyStageSpecByKind) {
			return nil, false
		}
		specs[i] = copyStageSpecByKind[k]
	}
	return specs, true
}

func copyStageSpecsForCopy(format copyFormat, kinds []copyBinaryKind, infos []sqldriver.ColumnInfo) ([]CopyStageColumnSpec, bool) {
	specs := make([]CopyStageColumnSpec, len(kinds))
	for i, k := range kinds {
		if int(k) >= len(copyStageSpecByKind) {
			return nil, false
		}
		if i < len(infos) {
			if isCopyExactDecimalType(infos[i]) || (format == copyFormatBinary && isCopyTimeType(infos[i])) {
				return nil, false
			}
			if (infos[i].Types&^sqlast.TypeNull) == sqlast.TypeArray && !isCopyJSONSQLType(infos[i].SQLType) {
				// COPY TEXT/CSV sends PostgreSQL array literals (e.g. {a,b}); route
				// through raw text slabs so the driver can convert them to canonical JSON.
				if format == copyFormatBinary {
					return nil, false
				}
				specs[i] = CopyStageColText()
				continue
			}
		}
		specs[i] = copyStageSpecByKind[k]
	}
	return specs, true
}

type pooledCopyColumnar struct {
	stage    *CopyColumnarStage
	bulkCols []sqldriver.CopyColumnBatch
}

var copyColumnarPool = memlife.NewPool(nil, (*pooledCopyColumnar).resetForPool)

func acquireCopyColumnarStage(specs []CopyStageColumnSpec, opts CopyStageOptions) (*pooledCopyColumnar, error) {
	opts.setDefaults()
	var pooled *pooledCopyColumnar
	if opts.BatchRows <= CopyStageBatchRows {
		pooled = copyColumnarPool.Get()
		if st := pooled.stage; st != nil && st.batchRows == opts.BatchRows && st.opts == opts && slices.Equal(st.specs, specs) && !(opts.Format == CopyStageBinary && opts.Header) {
			return pooled, nil
		}
	} else {
		pooled = new(pooledCopyColumnar)
	}
	st, err := NewCopyColumnarStage(specs, opts)
	if err != nil {
		return nil, err
	}
	pooled.stage = st
	pooled.bulkCols = slices.Grow(pooled.bulkCols[:0], len(specs))[:len(specs)]
	return pooled, nil
}

func (pooled *pooledCopyColumnar) resetForPool() bool {
	st := pooled.stage
	if st == nil || st.batchRows > CopyStageBatchRows || cap(pooled.bulkCols) > 256 {
		return false
	}
	clear(pooled.bulkCols)
	st.Reset()
	return true
}

func (s *session) executeCopyFromStdinColumnar(
	ctx context.Context,
	cmd *copyCommand,
	specs []CopyStageColumnSpec,
	bulkWriter *sqldriver.CopyBulkWriter,
	consumerWriter BackendCopyColumnarWriter,
	tx *copyFromTxn,
) error {
	if bulkWriter != nil {
		defer bulkWriter.Close()
	}
	if consumerWriter != nil {
		defer consumerWriter.Close()
	}
	markFailedIfNeeded := func() {
		if !tx.owned && s.sql.State() == sqldriver.SessionInTransaction {
			s.sql.MarkFailed()
		}
	}
	stageFmt := CopyStageText
	switch cmd.format {
	case copyFormatCSV:
		stageFmt = CopyStageCSV
	case copyFormatBinary:
		stageFmt = CopyStageBinary
	}
	paramCols := 0
	if consumerWriter != nil {
		paramCols = len(specs)
	}
	pooled, err := acquireCopyColumnarStage(specs, CopyStageOptions{
		Format:    stageFmt,
		Delimiter: cmd.delimiter,
		Quote:     cmd.quote,
		Escape:    cmd.escape,
		NullStr:   cmd.nullStr,
		NullSet:   true,
		Header:    cmd.header,
		BatchRows: tx.batchSize(CopyStageBatchRows, paramCols),
	})
	if err != nil {
		tx.rollback(ctx)
		return asPGError(err)
	}
	defer copyColumnarPool.Put(pooled)
	stage := pooled.stage
	bulkCols := pooled.bulkCols
	var lineOff int64
	if cmd.header && stageFmt != CopyStageBinary {
		lineOff = 1
	}
	lastJobReport := time.Now()
	onBatch := func(cols []CopyColumnSlab, rows int) error {
		if s.takeCancel() {
			return s.queryCanceledError()
		}
		if err := ctx.Err(); err != nil {
			return asPGError(err)
		}
		if tx.chunkLimit == 0 && tx.rowLimit > 0 && tx.rows+int64(rows) > int64(tx.rowLimit) {
			return tx.limitError()
		}
		if diskErr := resourceguard.CheckDiskWatermark(); diskErr != nil {
			return asPGError(diskErr)
		}
		if tx.job != nil && tx.rows > 0 && time.Since(lastJobReport) >= 250*time.Millisecond {
			if e := tx.job.Report(ctx, uint64(tx.rows)); e != nil {
				return asPGError(e)
			}
			lastJobReport = time.Now()
		}
		if consumerWriter != nil {
			lineNum := lineOff + stage.RowsDecoded() + int64(rows)
			firstLine := lineNum - int64(rows) + 1
			if firstLine < 1 {
				firstLine = 1
			}
			if err := consumerWriter.WriteBatch(ctx, cols, rows, firstLine); err != nil {
				markFailedIfNeeded()
				return copyLineError(err, cmd.table, lineNum)
			}
			tx.rows += int64(rows)
			tx.chunkRows += rows
			if tx.chunkLimit > 0 && tx.chunkRows >= tx.chunkLimit {
				return tx.nextChunk(ctx)
			}
			return nil
		}
		for i := range cols {
			c := &cols[i]
			bulkCols[i] = sqldriver.CopyColumnBatch{
				Kind:      sqldriver.CopyColumnKind(c.Kind),
				Ints:      c.Ints,
				Floats:    c.Floats,
				Bools:     c.Bools,
				Data:      c.Data,
				Offsets:   c.Offsets,
				Nulls:     c.Nulls,
				NullCount: c.NullCount,
			}
		}
		if err := bulkWriter.WriteBatch(bulkCols, rows); err != nil {
			return copyLineError(err, cmd.table, lineOff+stage.RowsDecoded()+int64(rows))
		}
		tx.rows += int64(rows)
		return nil
	}

	var copyErr error
	for {
		body, done, err := s.nextCopyData()
		if err != nil {
			tx.rollback(ctx)
			return err
		}
		if done {
			break
		}
		if copyErr != nil {
			continue
		}
		if feedErr := stage.Feed(body, onBatch); feedErr != nil {
			copyErr = copyLineError(feedErr, cmd.table, lineOff+stage.RowsDecoded()+1)
		}
	}
	if copyErr == nil {
		if finErr := stage.Finish(onBatch); finErr != nil {
			copyErr = copyLineError(finErr, cmd.table, lineOff+stage.RowsDecoded()+1)
		}
	}
	if copyErr == nil && tx.job != nil && !tx.sealed {
		if e := tx.job.Publish(ctx, uint64(tx.rows)); e != nil {
			copyErr = asPGError(e)
		}
	}
	if copyErr != nil {
		tx.rollback(ctx)
		markFailedIfNeeded()
		return copyErr
	}
	if err := tx.commit(ctx); err != nil {
		return err
	}
	s.w.commandCompleteCopy(tx.rows)
	return nil
}
