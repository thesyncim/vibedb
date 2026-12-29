package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibemem/spill"
)

const (
	// streamSpillMemThreshold keeps small fallback results in memory and spills
	// anything larger to an unlinked temp file backed by internal/spill.
	streamSpillMemThreshold = 256 << 10
	// streamSpillChunkBytes bounds each serialized row chunk appended to spill.Log.
	streamSpillChunkBytes = 64 << 10
	// defaultStreamSpillBytes matches query.defaultSpillBytes when temp_file_limit is 0.
	defaultStreamSpillBytes = int64(1 << 30)
)

// fallbackSpillStreamEligible admits SELECT shapes that the incremental
// PageDriver cannot execute directly: duplicate-eliminating or complex set
// operations (UNION, INTERSECT, EXCEPT), predicate/scalar subqueries
// (IN, EXISTS, scalar), and recursive CTEs (WITH RECURSIVE).
func fallbackSpillStreamEligible(tree *sqlast.SelectStmt, compiled *query.Statement) bool {
	if tree == nil || compiled == nil || tree.Extensions != nil || tree.LockMode != sqlast.RowLockNone ||
		tree.Correlation != nil || selectUsesFullText(tree) {
		return false
	}
	return hasFallbackStreamShape(tree)
}

func hasFallbackStreamShape(tree *sqlast.SelectStmt) bool {
	found := false
	_ = sqlast.WalkSelectStatements(tree, func(s *sqlast.SelectStmt) error {
		if s == nil {
			return nil
		}
		if s.Set != nil || (s.With != nil && s.With.Recursive) {
			found = true
			return errStopTableScan
		}
		return sqlast.EachSubquery(s, func(*sqlast.SelectStmt) error {
			found = true
			return errStopTableScan
		})
	})
	return found
}

// spilledRowStream executes a fallback SELECT once inside the active
// distributed transaction, spills serialized rows to an unlinked spill.File
// once output exceeds streamSpillMemThreshold, and delivers bounded pages.
type spilledRowStream struct {
	ctx        context.Context
	dtx        *DistributedTxSession
	stmt       *postgresStatement
	args       []any
	opts       query.ExecOptions
	headers    []string
	spillLimit int64

	spooled  bool
	done     bool
	closed   bool
	spilled  bool
	rowCount int

	file         *spill.File
	log          *spill.Log
	chunks       []spill.Ref
	spilledBytes uint64
	chunkBuf     []byte
	rowBuf       []byte
	cellBuf      []byte

	chunkIdx      int
	chunkOff      int
	decodeScratch []byte
	result        query.Result
}

func newSpilledRowStream(
	ctx context.Context,
	dtx *DistributedTxSession,
	stmt *postgresStatement,
	args []any,
	opts query.ExecOptions,
) *spilledRowStream {
	return &spilledRowStream{
		ctx:     ctx,
		dtx:     dtx,
		stmt:    stmt,
		args:    args,
		opts:    opts,
		headers: stmt.compiled.Columns(),
	}
}

func (s *spilledRowStream) next() (query.Cursor, bool, error) {
	if s.closed || s.stmt.compiled == nil {
		return query.Cursor{}, false, driver.ErrPreparedClosed
	}
	if s.done {
		return query.Cursor{}, false, nil
	}
	if err := s.ctx.Err(); err != nil {
		return query.Cursor{}, false, err
	}
	if !s.spooled {
		if err := s.spool(); err != nil {
			s.done = true
			s.releaseSpill()
			return query.Cursor{}, false, err
		}
		s.spooled = true
		if s.rowCount == 0 {
			s.done = true
			s.releaseSpill()
			return query.Cursor{}, false, nil
		}
		s.prepareResult()
	}
	return s.nextPage()
}

func (s *spilledRowStream) spool() error {
	limit, err := normalizeStreamSpillLimit(s.opts.SpillBytes)
	if err != nil {
		return err
	}
	s.spillLimit = limit

	runOpts := s.opts
	// streamAfterBound passes zero ResultRows/ResultBytes so >4 MiB autocommit
	// reads succeed; an explicit positive limit from SetResultLimits is kept.
	if runOpts.ResultRows == 0 {
		runOpts.ResultRows = -1
	}
	if runOpts.ResultBytes == 0 {
		runOpts.ResultBytes = -1
	}

	width := len(s.headers)
	if width == 0 {
		return errors.New("gateway: fallback stream has no columns")
	}

	cursor, release, err := s.dtx.QueryPrepared(s.ctx, s.stmt.compiled, s.stmt.tree, s.args, runOpts)
	if err != nil {
		return err
	}
	defer func() {
		if release != nil {
			_ = release()
		}
	}()

	for i := 0; ; i++ {
		if i&1023 == 0 {
			if err := s.ctx.Err(); err != nil {
				return err
			}
		}
		ok, nextErr := cursor.NextWithCancel(s.opts.Cancel)
		if nextErr != nil {
			return nextErr
		}
		if !ok {
			break
		}
		s.rowBuf = s.rowBuf[:0]
		for col := range width {
			s.cellBuf = cursor.Cell(col).AppendJSON(s.cellBuf[:0])
			s.rowBuf = binary.AppendUvarint(s.rowBuf, uint64(len(s.cellBuf)))
			s.rowBuf = append(s.rowBuf, s.cellBuf...)
		}
		if err := s.appendRow(s.rowBuf); err != nil {
			return err
		}
		s.rowCount++
	}

	if s.spilled {
		if err := s.flushChunk(); err != nil {
			return err
		}
		if s.log != nil {
			if err := s.log.Flush(); err != nil {
				return err
			}
		}
		s.chunkBuf = nil
	}
	s.rowBuf = nil
	s.cellBuf = nil
	return nil
}

func (s *spilledRowStream) appendRow(row []byte) error {
	if !s.spilled {
		total := uint64(len(s.chunkBuf)) + uint64(len(row))
		if total <= streamSpillMemThreshold {
			s.chunkBuf = append(s.chunkBuf, row...)
			return nil
		}
		if err := s.checkSpillLimit(total); err != nil {
			return err
		}
		if !spill.Supported {
			return spill.ErrUnsupported
		}
		file, err := spill.Create(s.opts.SpillDirectory)
		if err != nil {
			return err
		}
		s.file = file
		s.log = spill.NewLog(file)
		s.spilled = true
		if err := s.flushChunk(); err != nil {
			return err
		}
	}

	projected := s.spilledBytes + uint64(len(s.chunkBuf)) + uint64(len(row))
	if projected < s.spilledBytes {
		return &query.SpillBudgetError{Bytes: math.MaxInt64, Limit: s.spillLimit}
	}
	if err := s.checkSpillLimit(projected); err != nil {
		return err
	}
	if len(s.chunkBuf) > 0 && len(s.chunkBuf)+len(row) > streamSpillChunkBytes {
		if err := s.flushChunk(); err != nil {
			return err
		}
	}
	s.chunkBuf = append(s.chunkBuf, row...)
	return nil
}

func (s *spilledRowStream) flushChunk() error {
	if len(s.chunkBuf) == 0 {
		return nil
	}
	nextBytes := s.spilledBytes + uint64(len(s.chunkBuf))
	if nextBytes < s.spilledBytes {
		return &query.SpillBudgetError{Bytes: math.MaxInt64, Limit: s.spillLimit}
	}
	if err := s.checkSpillLimit(nextBytes); err != nil {
		return err
	}
	ref, err := s.log.Append(s.chunkBuf)
	if err != nil {
		return err
	}
	s.chunks = append(s.chunks, ref)
	s.spilledBytes = nextBytes
	s.chunkBuf = s.chunkBuf[:0]
	return nil
}

func (s *spilledRowStream) checkSpillLimit(projected uint64) error {
	if s.spillLimit > 0 && projected > uint64(s.spillLimit) {
		bytes := int64(math.MaxInt64)
		if projected < math.MaxInt64 {
			bytes = int64(projected)
		}
		return &query.SpillBudgetError{Bytes: bytes, Limit: s.spillLimit}
	}
	return nil
}

func (s *spilledRowStream) prepareResult() {
	width := len(s.headers)
	cols := make([]query.ResultColumn, width)
	for i, h := range s.headers {
		cols[i] = query.ResultColumn{
			Header: h,
			Cells:  make([]query.Cell, 0, readPageRows),
		}
	}
	s.result = query.Result{Columns: cols}
}

func (s *spilledRowStream) nextPage() (query.Cursor, bool, error) {
	width := len(s.headers)
	cols := s.result.Columns
	for i := range cols {
		cols[i].Cells = cols[i].Cells[:0]
	}
	s.decodeScratch = s.decodeScratch[:0]

	rows := 0
	pageBytes := 0
	for rows < readPageRows && (rows == 0 || pageBytes < streamRetainPageBytes) {
		var chunk []byte
		if !s.spilled {
			if s.chunkOff >= len(s.chunkBuf) {
				break
			}
			chunk = s.chunkBuf
		} else {
			if s.chunkIdx >= len(s.chunks) {
				break
			}
			chunk = s.log.Get(s.chunks[s.chunkIdx])
			if s.chunkOff >= len(chunk) {
				s.chunkIdx++
				s.chunkOff = 0
				continue
			}
		}
		rest := chunk[s.chunkOff:]
		consumed := 0
		for col := range width {
			size, n := binary.Uvarint(rest[consumed:])
			if n <= 0 || size > uint64(len(rest)-consumed-n) {
				return query.Cursor{}, false, query.ErrSpillCorrupt
			}
			consumed += n
			raw := rest[consumed : consumed+int(size) : consumed+int(size)]
			consumed += int(size)
			cell, err := query.ParseJSONCellInto(raw, &s.decodeScratch)
			if err != nil {
				return query.Cursor{}, false, fmt.Errorf("%w: %v", query.ErrSpillCorrupt, err)
			}
			cols[col].Cells = append(cols[col].Cells, cell)
		}
		s.chunkOff += consumed
		pageBytes += consumed
		rows++
		if s.spilled && s.chunkOff >= len(chunk) {
			s.chunkIdx++
			s.chunkOff = 0
			break
		}
	}

	if rows == 0 {
		s.done = true
		s.releaseSpill()
		return query.Cursor{}, false, nil
	}
	s.result.RowCount = rows
	cur, err := query.NewResultCursor(&s.result)
	if err != nil {
		return query.Cursor{}, false, err
	}
	return cur, true, nil
}

func (s *spilledRowStream) releaseSpill() {
	if s.file != nil {
		_ = s.file.Close()
		s.file = nil
	}
	s.log = nil
	s.chunks = nil
	s.chunkBuf = nil
	s.rowBuf = nil
	s.cellBuf = nil
}

func (s *spilledRowStream) close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	s.done = true
	var err error
	if s.file != nil {
		err = s.file.Close()
		s.file = nil
	}
	s.log = nil
	s.chunks = nil
	s.chunkBuf = nil
	s.rowBuf = nil
	s.cellBuf = nil
	s.decodeScratch = nil
	s.result = query.Result{}
	s.ctx, s.dtx, s.stmt, s.args, s.headers = nil, nil, nil, nil, nil
	return err
}

func normalizeStreamSpillLimit(limit int64) (int64, error) {
	switch {
	case limit < -1:
		return 0, fmt.Errorf("gateway: invalid temp_file_limit %d", limit)
	case limit == 0:
		return defaultStreamSpillBytes, nil
	default:
		return limit, nil
	}
}
