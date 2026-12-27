package pgwire

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/resourceguard"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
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

func copyStageSpecsForColumns(kinds []copyBinaryKind) ([]CopyStageColumnSpec, bool) {
	specs := make([]CopyStageColumnSpec, len(kinds))
	for i, k := range kinds {
		switch k {
		case copyBinInt2:
			specs[i] = CopyStageColInt64(16)
		case copyBinInt4:
			specs[i] = CopyStageColInt64(32)
		case copyBinInt8:
			specs[i] = CopyStageColInt64(64)
		case copyBinFloat4:
			specs[i] = CopyStageColFloat32()
		case copyBinFloat8:
			specs[i] = CopyStageColFloat64()
		case copyBinFloatAny:
			specs[i] = CopyStageColFloatAny()
		case copyBinBool:
			specs[i] = CopyStageColBool()
		case copyBinText:
			specs[i] = CopyStageColText()
		case copyBinBytea:
			specs[i] = CopyStageColBytea()
		case copyBinUUID:
			specs[i] = CopyStageColUUID()
		case copyBinDate:
			specs[i] = CopyStageColDate()
		case copyBinTimestamp:
			specs[i] = CopyStageColTimestamp()
		case copyBinTimestamptz:
			specs[i] = CopyStageColTimestamptz()
		default:
			return nil, false
		}
	}
	return specs, true
}

type pooledCopyColumnar struct {
	stage    *CopyColumnarStage
	bulkCols []sqldriver.CopyColumnBatch
}

var copyColumnarPool sync.Pool

func acquireCopyColumnarStage(specs []CopyStageColumnSpec, opts CopyStageOptions) (*pooledCopyColumnar, error) {
	opts.setDefaults()
	if opts.BatchRows <= CopyStageBatchRows {
		if pooled, ok := copyColumnarPool.Get().(*pooledCopyColumnar); ok && pooled != nil && pooled.stage != nil {
			st := pooled.stage
			if st.batchRows == opts.BatchRows && slices.Equal(st.specs, specs) && !(opts.Format == CopyStageBinary && opts.Header) {
				st.opts = opts
				st.Reset()
				return pooled, nil
			}
		}
	}
	st, err := NewCopyColumnarStage(specs, opts)
	if err != nil {
		return nil, err
	}
	return &pooledCopyColumnar{
		stage:    st,
		bulkCols: make([]sqldriver.CopyColumnBatch, len(specs)),
	}, nil
}

func releaseCopyColumnarStage(pooled *pooledCopyColumnar) {
	if pooled == nil || pooled.stage == nil {
		return
	}
	st := pooled.stage
	if st.batchRows > CopyStageBatchRows || cap(st.pending) > 256<<10 || cap(st.fieldScratch) > 64<<10 {
		return
	}
	for i := range st.slabs {
		if cap(st.slabs[i].Data) > 1<<20 {
			return
		}
	}
	clear(pooled.bulkCols)
	st.Reset()
	copyColumnarPool.Put(pooled)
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
	defer releaseCopyColumnarStage(pooled)
	stage := pooled.stage
	bulkCols := pooled.bulkCols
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
			firstLine := stage.lineNum - int64(rows) + 1
			if firstLine < 1 {
				firstLine = 1
			}
			if err := consumerWriter.WriteBatch(ctx, cols, rows, firstLine); err != nil {
				markFailedIfNeeded()
				return copyLineError(err, cmd.table, stage.lineNum)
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
			return copyLineError(err, cmd.table, stage.lineNum)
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
		if copyErr != nil || stage.eofSeen {
			continue
		}
		if feedErr := stage.Feed(body, onBatch); feedErr != nil {
			copyErr = copyLineError(feedErr, cmd.table, stage.lineNum)
		}
	}
	if copyErr == nil {
		if finErr := stage.Finish(onBatch); finErr != nil {
			copyErr = copyLineError(finErr, cmd.table, stage.lineNum)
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
