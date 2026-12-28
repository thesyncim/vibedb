package gateway

import (
	"context"
	"math"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
)

// sqlStreamRequestKey marks a read whose caller can consume its result as a
// stream of batches instead of one materialized result.
type sqlStreamRequestKey struct{}

// sqlStreamRequest carries the consumer's context, which outlives the
// executor call: the stream keeps pulling shard pages until the consumer
// closes it or that context ends.
type sqlStreamRequest struct {
	ctx context.Context
}

// withSQLStreamRequest asks the executor to return eligible reads as a
// stream in Result.Stream. ctx bounds the stream's life.
func withSQLStreamRequest(ctx context.Context) context.Context {
	return context.WithValue(ctx, sqlStreamRequestKey{}, &sqlStreamRequest{ctx: ctx})
}

// noSQLStream masks a stream request from nested reads.
type noSQLStream struct{}

// sqlStreamBatchRows is the number of rows each streamed batch carries.
var sqlStreamBatchRows = 1024

// cursorStreamEligible reports a routed read whose gateway work is only a
// concatenation or an ordered merge plus OFFSET and LIMIT, so the merged
// rows can leave the gateway as the shard cursors page them.
func (e *Executor) cursorStreamEligible(ctx context.Context, pl *plan) bool {
	if _, ok := ctx.Value(sqlStreamRequestKey{}).(*sqlStreamRequest); !ok {
		return false
	}
	// A single-shard read streams only once its first reply shows more
	// pages (see single), so a point read pays nothing for streaming.
	if _, native := e.client.(*ReplicatedSQLTransport); !native || len(pl.calls) < 2 {
		return false
	}
	if len(pl.aggregates) != 0 || len(pl.groupKeys) != 0 || pl.repartition || pl.fts != nil || pl.avg != nil {
		return false
	}
	for i := range pl.calls {
		if !pl.calls[i].req.CursorEligible() || pl.calls[i].req.PartialAggregate {
			return false
		}
	}
	return true
}

// cursorSource is one shard's cursor within a stream.
type cursorSource struct {
	ctx     context.Context
	address string
	step    shardservice.ShardRequest
	id      uint64
	rows    colwire.Rows
	cols    [][]query.Cell
	pos     int
}

// cursorStream merges shard cursor pages into batches. Each shard's next
// page is requested only when the merge has consumed its current one, so
// the consumer paces every shard and the gateway holds one page per shard.
type cursorStream struct {
	transport *ReplicatedSQLTransport
	ctx       context.Context
	cancel    context.CancelFunc
	stop      func() bool
	columns   []shardservice.Column
	sources   []cursorSource
	order     []OrderKey
	merger    query.ExchangeMerger
	taken     bool // the row at the top of merger heap was returned
	next      int  // concatenation: the source being drained
	offset    int
	remaining int // rows still allowed by LIMIT; -1 for none
	batch     query.Result
	err       error
	closed    bool
	session   *postgresSession // its statement ends with the stream
}

// openCursorStream opens one cursor per routed shard and returns the merged
// rows as a stream. Any failure before it returns has delivered no row, so
// the statement may still be retried.
func (e *Executor) openCursorStream(ctx context.Context, pl *plan, p Profile) (*Result, error) {
	request := ctx.Value(sqlStreamRequestKey{}).(*sqlStreamRequest)
	transport := e.client.(*ReplicatedSQLTransport)
	// The sources outlive this call: they keep the attempt's values (its
	// authority and snapshot) but end with the consumer's context.
	streamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s := &cursorStream{
		transport: transport, ctx: streamCtx, cancel: cancel,
		stop:  context.AfterFunc(request.ctx, cancel),
		order: pl.order, offset: pl.offset, remaining: -1,
	}
	if pl.hasLimit {
		s.remaining = pl.limit
	}
	s.sources = make([]cursorSource, len(pl.calls))
	firsts := make([]*shardservice.ShardResponse, len(pl.calls))
	errs := make([]error, len(pl.calls))
	var wg sync.WaitGroup
	for i := range pl.calls {
		src := &s.sources[i]
		*src = cursorSource{
			ctx:     context.WithValue(streamCtx, sqlCursorPinKey{}, &sqlCursorPin{}),
			address: pl.calls[i].address,
			step:    *pl.calls[i].req,
		}
		src.step.Params = cloneParams(src.step.Params)
		// pl.inlineScopes backs single-target routes and is zeroed by release.
		src.step.AccessScopes = slices.Clone(src.step.AccessScopes)
		src.step.Cursor.Op, src.step.Cursor.PageBytes = shardservice.SQLCursorOpen, shardPageBytes
		wg.Add(1)
		go func(i int, src *cursorSource) {
			defer wg.Done()
			openCtx, openCancel := tightenTimeout(src.ctx, p.PerShardDeadline)
			defer openCancel()
			firsts[i], errs[i] = transport.Do(openCtx, src.address, &src.step)
			if errs[i] == nil && firsts[i].Kind == shardservice.ResponseError {
				errs[i] = shardError(firsts[i])
			}
		}(i, src)
	}
	wg.Wait()
	for i, err := range errs {
		if err == nil && firsts[i].Kind != shardservice.ResponseRows {
			errs[i] = ErrUnmergeableResult
		}
	}
	for i, err := range errs {
		if err != nil {
			for j, first := range firsts {
				if errs[j] == nil && first != nil {
					s.sources[j].id = first.CursorID
				}
			}
			_ = s.Close()
			return nil, err
		}
		if i == 0 {
			s.columns = firsts[0].Columns
		} else if len(firsts[i].Columns) != len(s.columns) {
			for j, first := range firsts {
				s.sources[j].id = first.CursorID
			}
			_ = s.Close()
			return nil, ErrMergeSchema
		}
	}
	for _, key := range s.order {
		if key.Column < 0 || key.Column >= len(s.columns) {
			for j, first := range firsts {
				s.sources[j].id = first.CursorID
			}
			_ = s.Close()
			return nil, ErrMergeColumn
		}
	}
	for i, first := range firsts {
		src := &s.sources[i]
		src.id, src.rows, src.pos = first.CursorID, first.Rows, 0
		if n := src.rows.Len(); n > 0 {
			src.cols = rowCols(&src.rows, len(s.columns), src.cols)
		}
		e.observeShardTimestamp(first.ObservedTimestamp())
	}
	if len(s.order) != 0 {
		s.merger.Reset(s.order, len(s.sources))
		for i := range s.sources {
			src := &s.sources[i]
			ok, err := s.fill(src)
			if err != nil {
				_ = s.Close()
				return nil, err
			}
			if ok {
				s.merger.AddRun(i, src.cols, src.rows.Len())
			}
		}
		s.merger.BuildHeap()
	}
	return &Result{Kind: shardservice.ResponseRows, Columns: s.columns, stream: s}, nil
}

func cloneParams(params []shardservice.Param) []shardservice.Param {
	if len(params) == 0 {
		return nil
	}
	size := 0
	for _, p := range params {
		size += len(p.Bytes)
	}
	buf := make([]byte, 0, size)
	out := make([]shardservice.Param, len(params))
	for i, p := range params {
		out[i] = p
		if p.Bytes != nil {
			start := len(buf)
			buf = append(buf, p.Bytes...)
			out[i].Bytes = buf[start:len(buf):len(buf)]
		}
	}
	return out
}

// fill makes src's current page non-empty, pulling pages until one has a
// row or the cursor ends. It reports whether src has a row.
func (s *cursorStream) fill(src *cursorSource) (bool, error) {
	for src.pos >= src.rows.Len() {
		if src.id == 0 {
			return false, nil
		}
		if sqlCursorStepHook != nil {
			if pin, ok := src.ctx.Value(sqlCursorPinKey{}).(*sqlCursorPin); ok {
				sqlCursorStepHook(pin.member)
			}
		}
		src.step.Cursor = shardservice.SQLCursorRequest{Op: shardservice.SQLCursorNext, PageBytes: shardPageBytes, ID: src.id}
		page, err := s.transport.Do(src.ctx, src.address, &src.step)
		if err != nil {
			return false, err
		}
		if page.Kind == shardservice.ResponseError {
			return false, shardError(page)
		}
		if len(page.Columns) != len(s.columns) || page.Rows.Len() != 0 && page.Rows.Columns() != len(s.columns) {
			src.id = page.CursorID
			return false, ErrMergeSchema
		}
		src.id, src.rows, src.pos = page.CursorID, page.Rows, 0
		if n := src.rows.Len(); n > 0 {
			src.cols = rowCols(&src.rows, len(s.columns), src.cols)
		}
	}
	return true, nil
}

// nextRows returns the next rows of the merge, at most limit of them, as
// consecutive rows of one shard's page; n is zero at the end.
func (s *cursorStream) nextRows(limit int) (page *colwire.Rows, from, n int, err error) {
	if len(s.order) == 0 {
		for s.next < len(s.sources) {
			src := &s.sources[s.next]
			ok, err := s.fill(src)
			if err != nil {
				return nil, 0, 0, err
			}
			if !ok {
				s.next++
				continue
			}
			from, n = src.pos, min(limit, src.rows.Len()-src.pos)
			src.pos += n
			return &src.rows, from, n, nil
		}
		return nil, 0, 0, nil
	}
	if s.taken {
		// The page of the last row may be replaced only now that the caller
		// has copied the row.
		s.taken = false
		top := s.merger.PeekRun()
		src := &s.sources[top.ID]
		src.pos = top.Pos
		if src.pos >= src.rows.Len() {
			ok, err := s.fill(src)
			if err != nil {
				return nil, 0, 0, err
			}
			if !ok {
				s.merger.ReplaceTop(nil, 0)
			} else {
				s.merger.ReplaceTop(src.cols, src.rows.Len())
			}
		} else {
			s.merger.AdvanceTop()
		}
	}
	top := s.merger.PeekRun()
	if top == nil {
		return nil, 0, 0, nil
	}
	src := &s.sources[top.ID]
	from = top.Pos
	s.taken = true
	if from+1 >= src.rows.Len() {
		src.pos = from + 1
		top.Pos = from + 1
	}
	return &src.rows, from, 1, nil
}

// NextBatch implements pgwire.BatchStream. The returned cursor is valid
// until the next call. Without an order it borrows a shard's page; an ordered
// merge collects its rows, which alternate between pages.
func (s *cursorStream) NextBatch() (query.Cursor, bool, error) {
	if s.err != nil || s.closed {
		return query.Cursor{}, false, s.err
	}
	cols := len(s.columns)
	if cap(s.batch.Columns) < cols {
		s.batch.Columns = make([]query.ResultColumn, cols)
	}
	s.batch.Columns = s.batch.Columns[:cols]
	whole := len(s.order) == 0
	batchRows := sqlStreamBatchRows
	if whole {
		batchRows = math.MaxInt
	}
	for c := range s.batch.Columns {
		s.batch.Columns[c] = query.ResultColumn{Header: s.columns[c].Name, Cells: s.batch.Columns[c].Cells[:0]}
	}
	rows := 0
	for rows < batchRows && s.remaining != 0 {
		limit := batchRows - rows
		if s.offset > 0 {
			limit = s.offset
		} else if s.remaining > 0 {
			limit = min(limit, s.remaining)
		}
		page, from, n, err := s.nextRows(limit)
		if err != nil {
			if s.session != nil {
				err = s.session.statementError(err)
			}
			s.err = err
			return query.Cursor{}, false, err
		}
		if n == 0 {
			break
		}
		if s.offset > 0 {
			s.offset -= n
			continue
		}
		for c := range s.batch.Columns {
			column := &s.batch.Columns[c]
			if cells := page.Column(c)[from : from+n : from+n]; whole {
				column.Cells = cells
			} else {
				column.Cells = append(column.Cells, cells...)
			}
		}
		rows += n
		if s.remaining > 0 {
			s.remaining -= n
		}
		if whole {
			break
		}
	}
	if rows == 0 {
		return query.Cursor{}, false, nil
	}
	s.batch.RowCount = rows
	cursor, err := query.NewResultCursor(&s.batch)
	if err != nil {
		s.err = err
		return query.Cursor{}, false, err
	}
	return cursor, true, nil
}

// Close releases every open shard cursor. It is idempotent.
func (s *cursorStream) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	for i := range s.sources {
		src := &s.sources[i]
		if src.id != 0 {
			s.transport.closeSQLCursor(src.ctx, src.address, &src.step, src.id)
			src.id = 0
		}
	}
	s.stop()
	s.cancel()
	if s.session != nil {
		s.session.endStatement()
	}
	return nil
}

// newSingleCursorStream turns a single-shard read whose first reply opened
// a cursor into a stream over that cursor.
func newSingleCursorStream(
	ctx context.Context, request *sqlStreamRequest, transport *ReplicatedSQLTransport,
	call shardCall, pin *sqlCursorPin, first *shardservice.ShardResponse,
) *Result {
	streamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s := &cursorStream{
		transport: transport, ctx: streamCtx, cancel: cancel,
		stop: context.AfterFunc(request.ctx, cancel), remaining: -1,
		columns: first.Columns,
	}
	src := cursorSource{
		ctx:     context.WithValue(streamCtx, sqlCursorPinKey{}, pin),
		address: call.address, step: *call.req, id: first.CursorID,
	}
	src.step.Params = cloneParams(src.step.Params)
	// pl.inlineScopes backs single-target routes and is zeroed by release.
	src.step.AccessScopes = slices.Clone(src.step.AccessScopes)
	src.rows = first.Rows
	s.sources = []cursorSource{src}
	return &Result{Kind: shardservice.ResponseRows, ReadCut: call.req.ReadCut,
		ObservedTimestamp: first.ObservedTimestamp(), Columns: first.Columns, stream: s}
}
