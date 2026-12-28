package gateway

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// dispatch executes the routed plan: an empty route returns no rows without
// contacting a shard, a single-shard route streams through unchanged, and a
// multi-shard route fans out and merges.
func (e *Executor) dispatch(ctx context.Context, pl *plan, p Profile) (*Result, error) {
	if e.cursorStreamEligible(ctx, pl) {
		return e.openCursorStream(ctx, pl, p)
	}
	switch len(pl.calls) {
	case 0:
		if len(pl.aggregates) != 0 {
			return pl.emptyAggregateResult(), nil
		}
		return &Result{Kind: shardservice.ResponseRows}, nil
	case 1:
		return e.single(ctx, pl.calls[0], p)
	default:
		_, native := e.client.(*ReplicatedSQLTransport)
		usesRepartition := pl.repartition && (native || p.ReadPolicy != shardservice.ReadStale)
		var savedOrder []OrderKey
		var savedOffset, savedLimit int
		var savedHasLimit bool
		if usesRepartition && pl.avg != nil {
			// Defer post-aggregation ORDER BY / LIMIT / OFFSET until after
			// lowered (SUM, COUNT) columns are finalized into exact AVG cells.
			savedOrder, savedOffset, savedLimit, savedHasLimit = pl.order, pl.offset, pl.limit, pl.hasLimit
			pl.order, pl.offset, pl.limit, pl.hasLimit = nil, 0, 0, false
		}
		var res *Result
		var err error
		if native {
			// Each native request owns a leader ReadIndex cut. Legacy transaction
			// read fences are neither supported nor a global RF3 snapshot.
			if pl.repartition {
				res, err = e.fanoutReplicatedRepartitionGrouped(ctx, pl, p)
			} else {
				res, err = e.fanout(ctx, pl, p)
			}
		} else if p.ReadPolicy == shardservice.ReadStale {
			res, err = e.fanout(ctx, pl, p)
		} else {
			res, err = e.snapshotFanout(ctx, pl, p)
		}
		if usesRepartition && pl.avg != nil {
			pl.order, pl.offset, pl.limit, pl.hasLimit = savedOrder, savedOffset, savedLimit, savedHasLimit
		}
		if err != nil {
			return nil, err
		}
		if usesRepartition && pl.avg != nil {
			res.Columns, res.Rows, err = finalizeAVGColumnsAndRows(
				res.Columns, res.Rows, pl.avg, p.withDefaults().MaxAggregateBytes,
			)
			if err != nil {
				return nil, err
			}
			res.Rows, err = finalizeGroupedRowsWindow(
				res.Rows, pl.order, pl.offset, pl.limit, pl.hasLimit, p.withDefaults().MaxAggregateBytes,
			)
			if err != nil {
				return nil, err
			}
		}
		return res, nil
	}
}

// tightenTimeout returns a context expiring after d, reusing ctx unchanged
// when ctx already expires at or before that instant. Per-request and
// per-shard fences nest (global over per-shard over transport), and arming a
// runtime timer at every level costs ~1KB plus timer-heap churn each even
// when an outer fence is already tighter. Inheriting the tighter parent
// keeps the exact same cancellation instant with no timer, no propagation
// linkage, and a no-op deferred cancel.
func tightenTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return attemptTimeoutContext(ctx, d, false)
}

// An independently abortable call needs its own cancellation signal even
// when the caller already supplies the tighter deadline.
func attemptTimeoutContext(ctx context.Context, d time.Duration, independent bool) (context.Context, context.CancelFunc) {
	if d <= 0 {
		// Preserve WithTimeout's already-expired semantics exactly: a
		// non-positive fence must report done even when the parent is live.
		return context.WithTimeout(ctx, d)
	}
	switch c := ctx.(type) {
	case *statementContext:
		return c.pushAttempt(nil, d, independent)
	case *statementAttemptContext:
		return c.stmt.pushAttempt(c, d, independent)
	}
	if deadline, ok := ctx.Deadline(); ok && !deadline.After(time.Now().Add(d)) {
		if independent {
			return context.WithCancel(ctx)
		}
		return ctx, noopCancel
	}
	return context.WithTimeout(ctx, d)
}

// tightenTimeoutSignal is tightenTimeout for fences whose cancel doubles as
// a fail-fast signal (fanout aborts sibling shards through it). A no-op
// cancel would silently drop that signal, so an already-tighter parent is
// inherited through WithCancel: explicit cancellation still propagates,
// only the redundant timer is skipped.
func tightenTimeoutSignal(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithTimeout(ctx, d)
	}
	if deadline, ok := ctx.Deadline(); ok && !deadline.After(time.Now().Add(d)) {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, d)
}

// single performs a single-shard route: one round-trip, streamed through
// unchanged. The shard already applied the statement's own ORDER BY and LIMIT.
func (e *Executor) single(ctx context.Context, call shardCall, p Profile) (*Result, error) {
	opctx, cancel := tightenTimeout(ctx, p.PerShardDeadline)
	defer cancel()
	// The first page runs on the ordinary path; a larger result continues
	// through the shard cursor that page opened.
	var pin *sqlCursorPin
	transport, paged := e.client.(*ReplicatedSQLTransport)
	if paged = paged && call.req.CursorEligible(); paged {
		pin = &sqlCursorPin{}
		opctx = context.WithValue(opctx, sqlCursorPinKey{}, pin)
		open := call.req.Cursor
		call.req.Cursor.Op, call.req.Cursor.PageBytes = shardservice.SQLCursorOpen, shardPageBytes
		defer func() { call.req.Cursor = open }()
	}
	resp, err := e.client.Do(opctx, call.address, call.req)
	if err != nil {
		return nil, err
	}
	if paged && resp.Kind == shardservice.ResponseRows && resp.CursorID != 0 {
		if request, ok := ctx.Value(sqlStreamRequestKey{}).(*sqlStreamRequest); ok {
			// The reply outgrew one page and the caller streams: hand it
			// the cursor instead of collecting the rest here.
			return newSingleCursorStream(ctx, request, transport, call, pin, resp), nil
		}
		whole := &shardservice.ShardResponse{Kind: shardservice.ResponseRows, Columns: resp.Columns, Rows: resp.Rows}
		whole.SetObservedTimestamp(resp.ObservedTimestamp())
		err = transport.continueSQLCursor(opctx, call.address, call.req, resp.CursorID, shardPageBytes, len(resp.Columns),
			func(page *shardservice.ShardResponse) error {
				whole.Rows.AppendRange(&page.Rows, 0, page.Rows.Len())
				return checkAggregate(p, uint64(whole.Rows.Len()), 0)
			})
		if err != nil {
			return nil, err
		}
		resp = whole
	}
	obsTS := resp.ObservedTimestamp()
	e.observeShardTimestamp(obsTS)
	attempt, hasAttempt := ctx.Value(replicatedSQLSnapshotKey{}).(*replicatedSQLAttempt)
	if hasAttempt && attempt.directTarget != nil && attempt.directTarget.RawColwire != nil && attempt.directTarget.RawColwire.Populated {
		raw := attempt.directTarget.RawColwire
		rows := uint64(raw.RowCount)
		bytes := raw.WireBytes
		if err := checkAggregate(p, rows, bytes); err != nil {
			raw.Populated = false
			raw.Buf = raw.Buf[:0]
			return nil, err
		}
		e.metrics.observeResult(rows, bytes)
		attempt.result = Result{Kind: resp.Kind, ReadCut: call.req.ReadCut, ObservedTimestamp: obsTS, Columns: resp.Columns}
		return &attempt.result, nil
	}
	if hasAttempt && attempt.directTarget != nil && attempt.directTarget.Populated {
		rows := uint64(attempt.directTarget.RowCount)
		bytes := attempt.directTarget.WireBytes
		if err := checkAggregate(p, rows, bytes); err != nil {
			return nil, err
		}
		e.metrics.observeResult(rows, bytes)
		attempt.result = Result{Kind: resp.Kind, ReadCut: call.req.ReadCut, ObservedTimestamp: obsTS}
		return &attempt.result, nil
	}
	rows := uint64(resp.Rows.Len())
	bytes := responseBytes(resp)
	if err := checkAggregate(p, rows, bytes); err != nil {
		return nil, err
	}
	e.metrics.observeResult(rows, bytes)
	if hasAttempt && attempt.directTarget != nil {
		attempt.result = Result{
			Kind:              resp.Kind,
			ReadCut:           call.req.ReadCut,
			ObservedTimestamp: obsTS,
			Columns:           resp.Columns,
			Rows:              resp.Rows,
			RowsAffected:      resp.RowsAffected,
		}
		return &attempt.result, nil
	}
	return &Result{
		Kind:              resp.Kind,
		ReadCut:           call.req.ReadCut,
		ObservedTimestamp: obsTS,
		Columns:           resp.Columns,
		Rows:              resp.Rows,
		RowsAffected:      resp.RowsAffected,
	}, nil
}

// fanout dispatches every shard call concurrently through a bounded worker pool,
// enforces the aggregate caps, cancels outstanding shards on a hard failure or
// once a cap is hit, and merges the results. The partial-result policy is
// fail-closed: any shard failure fails the whole operation.
func (e *Executor) fanout(ctx context.Context, pl *plan, p Profile) (*Result, error) {
	if pl.fts != nil {
		return e.fanoutFTS(ctx, pl, p)
	}
	if len(pl.aggregates) != 0 && len(pl.groupKeys) != 0 {
		return e.fanoutGroupedBatches(ctx, pl, p)
	}
	results, totals, err := e.fanoutResponses(ctx, pl.calls, p)
	if err != nil {
		return nil, err
	}

	var columns []shardservice.Column
	var rows colwire.Rows
	var parts []colwire.Rows
	if len(pl.aggregates) != 0 {
		if len(pl.groupKeys) != 0 {
			columns, rows, err = mergeGroupedAggregateRows(
				results, pl.aggregates, pl.extremeOrders, pl.groupKeys, p.MaxAggregateBytes,
			)
			if err == nil && pl.avg != nil {
				columns, rows, err = finalizeAVGColumnsAndRows(columns, rows, pl.avg, p.MaxAggregateBytes)
			}
			if err == nil {
				rows, err = finalizeGroupedRowsWindow(
					rows, pl.order, pl.offset, pl.limit, pl.hasLimit, p.MaxAggregateBytes,
				)
			}
		} else {
			columns, rows, err = mergeAggregateRows(results, pl.aggregates, pl.extremeOrders, p.MaxAggregateBytes)
			if err == nil && pl.avg != nil {
				columns, rows, err = finalizeAVGColumnsAndRows(columns, rows, pl.avg, p.MaxAggregateBytes)
			}
		}
	} else if pl.apart {
		columns, err = validateRowResults(results)
		parts = make([]colwire.Rows, len(results))
		for i := range results {
			if err == nil {
				parts[i] = results[i].Rows
			}
		}
	} else if len(pl.order) > 0 && pl.hasLimit && pl.limit >= 0 && pl.offset >= 0 && len(results) > 0 {
		columns, rows, err = mergeDistributedTopKOwned(results, pl.order, pl.offset, pl.limit, pl.hasLimit)
	} else {
		columns, rows, err = mergeRowsWindow(results, pl.order, pl.offset, pl.limit, pl.hasLimit)
	}
	if err != nil {
		return nil, err
	}
	e.metrics.observeResult(totals.rows, totals.bytes)
	return &Result{
		Kind:              shardservice.ResponseRows,
		ReadCut:           pl.readCut,
		ObservedTimestamp: totals.observed,
		Columns:           columns,
		Rows:              rows,
		parts:             parts,
	}, nil
}

// fanoutTotals is what the replies of one fanout add up to.
type fanoutTotals struct {
	rows, bytes uint64
	observed    hlc.Timestamp
}

func runFanoutWorkers(opctx context.Context, n, maxConc int, include func(int) bool, work func(int)) {
	workers := min(max(1, maxConc), n)
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range jobs {
				select {
				case <-opctx.Done():
					return
				default:
				}
				work(i)
			}
		})
	}
	go func() {
		defer close(jobs)
		for i := range n {
			if include != nil && !include(i) {
				continue
			}
			select {
			case jobs <- i:
			case <-opctx.Done():
				return
			}
		}
	}()
	wg.Wait()
}

// fanoutResponses returns the reply of every call, in call order.
func (e *Executor) fanoutResponses(ctx context.Context, calls []shardCall, p Profile) ([]*shardservice.ShardResponse, fanoutTotals, error) {
	opctx, cancel := tightenTimeoutSignal(ctx, p.GlobalDeadline)
	defer cancel()

	results := make([]*shardservice.ShardResponse, len(calls))

	var (
		mu       sync.Mutex
		firstErr error
		totals   fanoutTotals
	)
	fail := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mu.Unlock()
		cancel()
	}

	jobs := make(chan int)
	workers := min(max(1, p.MaxConcurrency), len(calls))
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range jobs {
				select {
				case <-opctx.Done():
					return
				default:
				}
				sctx, sc := tightenTimeout(opctx, p.PerShardDeadline)
				resp, err := e.doPaged(sctx, calls[i].address, calls[i].req)
				sc()
				if err != nil {
					fail(err)
					return
				}
				results[i] = resp
				obsTS := resp.ObservedTimestamp()
				e.observeShardTimestamp(obsTS)

				rows := uint64(resp.Rows.Len() + len(resp.Records))
				b := responseBytes(resp)
				mu.Lock()
				if totals.observed.Less(obsTS) {
					totals.observed = obsTS
				}
				totals.rows += rows
				totals.bytes += b
				over := checkAggregate(p, totals.rows, totals.bytes)
				mu.Unlock()
				if over != nil {
					fail(over)
					return
				}
			}
		})
	}
	go func() {
		defer close(jobs)
		for i := range calls {
			select {
			case jobs <- i:
			case <-opctx.Done():
				return
			}
		}
	}()
	wg.Wait()

	if firstErr != nil {
		return nil, totals, firstErr
	}

	return results, totals, nil
}

const (
	distributedBatchRows  uint32 = 4 << 10
	distributedBatchBytes uint32 = 256 << 10
)

type groupedShardStream struct {
	batches chan *shardservice.ShardResponse
	done    chan error
}

// fanoutGroupedBatches incrementally combines grouped shard fragments in
// canonical route order. One unbuffered channel per active request lets a shard
// hold at most its current decoded frame while the coordinator is busy; the
// synchronous client callback propagates that pressure to the shard cursor.
func (e *Executor) fanoutGroupedBatches(
	ctx context.Context,
	pl *plan,
	p Profile,
) (*Result, error) {
	opctx, cancel := tightenTimeoutSignal(ctx, p.GlobalDeadline)
	defer cancel()

	var merger *groupedAggregateMerger
	var err error
	var disjointRows colwire.Rows
	var disjointBytes uint64
	if !pl.groupLocal {
		merger, err = newGroupedAggregateMerger(pl.aggregates, pl.extremeOrders, pl.groupKeys, p.MaxAggregateBytes)
		if err != nil {
			return nil, err
		}
	}
	streams := make([]groupedShardStream, len(pl.calls))
	for i := range streams {
		streams[i] = groupedShardStream{
			batches: make(chan *shardservice.ShardResponse),
			done:    make(chan error, 1),
		}
	}

	var (
		errMu    sync.Mutex
		firstErr error
	)
	fail := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
	}
	readError := func() error {
		errMu.Lock()
		defer errMu.Unlock()
		return firstErr
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		runFanoutWorkers(opctx, len(pl.calls), p.MaxConcurrency, nil, func(i int) {
			req := *pl.calls[i].req
			req.RowBatch = distributedRowBatch(&req)
			sctx, stop := tightenTimeout(opctx, p.PerShardDeadline)
			err := e.client.DoBatches(
				sctx, pl.calls[i].address, &req,
				func(batch *shardservice.ShardResponse) error {
					select {
					case streams[i].batches <- batch:
						return nil
					case <-sctx.Done():
						return sctx.Err()
					}
				},
			)
			stop()
			if err != nil {
				fail(err)
			}
			streams[i].done <- err
			close(streams[i].batches)
		})
	})

	var (
		columns       []shardservice.Column
		totalRows     uint64
		totalBytes    uint64
		maxObservedTS hlc.Timestamp
	)
	for shard := range streams {
		shardRows := 0
		for {
			select {
			case batch, ok := <-streams[shard].batches:
				if !ok {
					if streamErr := <-streams[shard].done; streamErr != nil {
						fail(streamErr)
					}
					goto nextShard
				}
				if obsTS := batch.ObservedTimestamp(); !obsTS.IsEmpty() {
					e.observeShardTimestamp(obsTS)
					if maxObservedTS.Less(obsTS) {
						maxObservedTS = obsTS
					}
				}
				if batch.RowBatch.Sequence == 0 {
					if columns == nil {
						columns = append([]shardservice.Column(nil), batch.Columns...)
					} else if !sameColumns(columns, batch.Columns) {
						fail(ErrMergeSchema)
						goto finished
					}
				}
				batchRows := uint64(batch.Rows.Len())
				batchBytes := responseBytes(batch)
				if ^uint64(0)-totalRows < batchRows || ^uint64(0)-totalBytes < batchBytes {
					fail(ErrResultLimit)
					goto finished
				}
				totalRows += batchRows
				totalBytes += batchBytes
				if limitErr := checkAggregate(p, totalRows, totalBytes); limitErr != nil {
					fail(limitErr)
					goto finished
				}
				if pl.groupLocal {
					if batchRows != 0 && batch.Rows.Columns() != len(pl.aggregates) {
						fail(ErrMergeSchema)
						goto finished
					}
					// The cells the coordinator holds, and the bytes they own.
					charge := batchRows*uint64(len(pl.aggregates))*resultCellBytes + batchBytes
					if charge > p.MaxAggregateBytes-disjointBytes {
						fail(ErrResultLimit)
						goto finished
					}
					disjointBytes += charge
					owned := batch.Rows.Clone()
					disjointRows.AppendRange(&owned, 0, owned.Len())
				} else if row, addErr := merger.add(&batch.Rows); addErr != nil {
					fail(fmt.Errorf("%w: shard %d row %d: %v",
						ErrMergeAggregate, shard, shardRows+row, addErr))
					goto finished
				}
				shardRows += batch.Rows.Len()
			case <-opctx.Done():
				goto finished
			}
		}
	nextShard:
	}

finished:
	operationErr := opctx.Err()
	cancel()
	wg.Wait()
	if err := readError(); err != nil {
		return nil, err
	}
	if operationErr != nil {
		return nil, operationErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(columns) != len(pl.aggregates) {
		return nil, ErrMergeSchema
	}
	rows := disjointRows
	if merger != nil {
		rows, err = merger.finish()
		if err != nil {
			return nil, err
		}
	}
	if pl.avg != nil {
		columns, rows, err = finalizeAVGColumnsAndRows(columns, rows, pl.avg, p.MaxAggregateBytes)
		if err != nil {
			return nil, err
		}
	}
	rows, err = finalizeGroupedRowsWindow(
		rows, pl.order, pl.offset, pl.limit, pl.hasLimit, p.MaxAggregateBytes,
	)
	if err != nil {
		return nil, err
	}
	e.metrics.observeResult(totalRows, totalBytes)
	return &Result{
		Kind:              shardservice.ResponseRows,
		ReadCut:           pl.readCut,
		ObservedTimestamp: maxObservedTS,
		Columns:           columns,
		Rows:              rows,
	}, nil
}

// shardPageBytes is the encoded row payload of one shard cursor page.
var shardPageBytes uint32 = 1 << 20

// doPaged reads one shard's rows through a shard cursor when the transport
// pages, so no single reply bounds the shard's result. A result that fits
// one page costs the same single round trip as Do.
func (e *Executor) doPaged(ctx context.Context, address string, req *shardservice.ShardRequest) (*shardservice.ShardResponse, error) {
	transport, ok := e.client.(*ReplicatedSQLTransport)
	if !ok || !req.CursorEligible() {
		return e.client.Do(ctx, address, req)
	}
	paged := *req
	paged.RowBatch = shardservice.RowBatchRequest{BatchRows: shardservice.MaxRowBatchRows, BatchBytes: shardPageBytes}
	var out *shardservice.ShardResponse
	err := transport.DoBatches(ctx, address, &paged, func(batch *shardservice.ShardResponse) error {
		if out == nil {
			out = &shardservice.ShardResponse{Kind: shardservice.ResponseRows, Columns: batch.Columns, Rows: batch.Rows}
		} else {
			out.Rows.AppendRange(&batch.Rows, 0, batch.Rows.Len())
		}
		if obs := batch.ObservedTimestamp(); !obs.IsEmpty() {
			out.SetObservedTimestamp(obs)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if out == nil {
		out = &shardservice.ShardResponse{Kind: shardservice.ResponseRows}
	}
	return out, nil
}

func distributedRowBatch(req *shardservice.ShardRequest) shardservice.RowBatchRequest {
	rows := min(uint64(distributedBatchRows), req.MaxRows)
	bytes := min(uint64(distributedBatchBytes), req.MaxResultBytes)
	return shardservice.RowBatchRequest{BatchRows: uint32(rows), BatchBytes: uint32(bytes)}
}

func sameColumns(a, b []shardservice.Column) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (pl *plan) emptyAggregateResult() *Result {
	const oidJSON int32 = 114
	kinds := pl.aggregates
	headers := pl.aggHeaders
	if pl.avg != nil {
		kinds = pl.avg.outputKinds
		headers = pl.avg.outputHeaders
	}
	columns := make([]shardservice.Column, len(kinds))
	for i := range kinds {
		columns[i] = shardservice.Column{Name: headers[i], TypeOID: oidJSON}
	}
	if len(pl.groupKeys) != 0 {
		return &Result{Kind: shardservice.ResponseRows, Columns: columns}
	}
	row := make([]query.Cell, len(kinds))
	for i := range kinds {
		if kinds[i] == sqlast.AggCount {
			row[i] = query.Int64Cell(0)
		} else {
			row[i] = query.NullCell()
		}
	}
	return &Result{Kind: shardservice.ResponseRows, Columns: columns, Rows: colwire.RowsOf(row)}
}

// checkAggregate reports ErrResultLimit when the running row or byte total
// exceeds the profile's aggregate cap.
func checkAggregate(p Profile, rows, bytes uint64) error {
	if p.MaxAggregateRows > 0 && rows > p.MaxAggregateRows {
		return fmt.Errorf("%w: buffered %d rows exceeds the %d aggregate cap", ErrResultLimit, rows, p.MaxAggregateRows)
	}
	if p.MaxAggregateBytes > 0 && bytes > p.MaxAggregateBytes {
		return fmt.Errorf("%w: buffered %d bytes exceeds the %d aggregate cap", ErrResultLimit, bytes, p.MaxAggregateBytes)
	}
	return nil
}

// responseBytes is the size of a response's values as JSON text.
func responseBytes(resp *shardservice.ShardResponse) uint64 {
	n := resp.Rows.PayloadBytes()
	for _, record := range resp.Records {
		for _, field := range record {
			n += uint64(len(field.Bytes))
		}
	}
	return n
}
