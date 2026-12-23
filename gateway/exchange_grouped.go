package gateway

import (
	"context"
	cryptorand "crypto/rand"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedagg"
	"github.com/thesyncim/vibedb/internal/exchange"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

type groupedExchangeLimits struct {
	blockRows, blockBytes uint32
	producerMemory        uint64
	reducerMemory         uint64
	input, output         exchange.Spec
}

const exchangeJSONOID int32 = 114

var exchangeDecoders = sync.Pool{New: func() any { return new(colwire.Decoder) }}

func makeGroupedExchangeLimits(profile Profile, partitions int, columns int) (groupedExchangeLimits, error) {
	if partitions < 2 || partitions > int(exchange.MaxProducers) || columns <= 0 ||
		columns > shardservice.MaxExchangeReducerColumns || profile.MaxAggregateRows == 0 ||
		profile.MaxAggregateBytes == 0 || profile.MaxAggregateRows > exchange.MaxMailboxRows ||
		profile.MaxAggregateBytes > exchange.MaxMailboxBytes {
		return groupedExchangeLimits{}, ErrExchangeProducer
	}
	rows := min(uint64(distributedBatchRows), profile.MaxAggregateRows)
	rows = min(rows, exchange.MaxBlockCells/uint64(columns))
	perPartitionBytes := profile.MaxAggregateBytes / uint64(partitions)
	if rows == 0 || perPartitionBytes < 64 {
		return groupedExchangeLimits{}, ErrExchangeProducer
	}
	blockBytes := uint32(min(uint64(distributedBatchBytes), perPartitionBytes))
	if !exchange.ValidBlockLimits(uint32(columns), uint32(rows), blockBytes) {
		return groupedExchangeLimits{}, ErrExchangeProducer
	}
	producerMemory := uint64(partitions) * uint64(blockBytes)
	if producerMemory > profile.MaxAggregateBytes {
		return groupedExchangeLimits{}, ErrExchangeProducer
	}
	bufferedBytes := min(perPartitionBytes, uint64(blockBytes)*4)
	bufferedBytes = max(uint64(blockBytes), bufferedBytes)
	bufferedRows := min(profile.MaxAggregateRows, max(rows, profile.MaxAggregateRows/uint64(partitions)))
	queued := min(uint64(exchange.MaxQueuedBatches), max(uint64(partitions), bufferedBytes/uint64(blockBytes)+1))
	base := exchange.Spec{
		QueuedBatches: uint16(queued), ProducerBatches: 1,
		BufferedRows: bufferedRows, BufferedBytes: bufferedBytes,
		TotalRows: profile.MaxAggregateRows, TotalBytes: profile.MaxAggregateBytes,
	}
	input := base
	input.Producers = uint16(partitions)
	output := base
	output.Producers = 1
	return groupedExchangeLimits{
		blockRows: uint32(rows), blockBytes: blockBytes,
		producerMemory: producerMemory, reducerMemory: profile.withDefaults().MaxWorkerAggregateBytes,
		input: input, output: output,
	}, nil
}

func distributedAggregateProgram(
	kinds []sqlast.AggKind,
	orders []aggregateArg,
	groupKeys []int,
) ([]distributedagg.Kind, []uint16, error) {
	program := make([]distributedagg.Kind, len(kinds))
	for i, kind := range kinds {
		var err error
		program[i], err = distributedAggregateKind(kind, extremeOrderAt(orders, i))
		if err != nil {
			return nil, nil, err
		}
	}
	keys := make([]uint16, len(groupKeys))
	for i, column := range groupKeys {
		if column < 0 || column > int(^uint16(0)) {
			return nil, nil, ErrMergeColumn
		}
		keys[i] = uint16(column)
	}
	return program, keys, nil
}

// aggregateArg is what merging a distributed aggregate's shard states needs
// of its argument's type: the MIN/MAX ordering, and whether SUM adds float8s
// (PostgreSQL's float8pl) rather than exact numerics.
type aggregateArg struct {
	order  query.ExtremeOrder
	float8 bool
}

// extremeOrderAt is column i's argument; exact numbers when unplanned.
func extremeOrderAt(orders []aggregateArg, i int) aggregateArg {
	if i < len(orders) {
		return orders[i]
	}
	return aggregateArg{order: query.ExtremeJSON}
}

func distributedAggregateKind(kind sqlast.AggKind, arg aggregateArg) (distributedagg.Kind, error) {
	order := arg.order
	switch kind {
	case sqlast.AggNone:
		return distributedagg.None, nil
	case sqlast.AggCount:
		return distributedagg.Count, nil
	case sqlast.AggSum:
		if arg.float8 {
			return distributedagg.SumFloat8, nil
		}
		return distributedagg.Sum, nil
	case sqlast.AggMin:
		return distributedagg.ExtremeKind(false, order), nil
	case sqlast.AggMax:
		return distributedagg.ExtremeKind(true, order), nil
	default:
		return distributedagg.None, fmt.Errorf("%w: aggregate %s has no exchange reducer", ErrMergeAggregate, kind)
	}
}

// fanoutRepartitionGrouped executes the physical OpRepartition shape. Source
// shards stream partial groups directly to destination workers; reducers drain
// those inputs concurrently and stream disjoint finalized partitions back.
func (e *Executor) fanoutRepartitionGrouped(
	ctx context.Context,
	pl *plan,
	profile Profile,
) (*Result, error) {
	if len(pl.calls) < 2 || len(pl.aggregates) == 0 || len(pl.groupKeys) == 0 {
		return nil, ErrExchangeProducer
	}
	program, keys, err := distributedAggregateProgram(pl.aggregates, pl.extremeOrders, pl.groupKeys)
	if err != nil {
		return nil, err
	}
	limits, err := makeGroupedExchangeLimits(profile, len(pl.calls), len(program))
	if err != nil {
		return nil, err
	}
	var operation exchange.ID
	if _, err := cryptorand.Read(operation[:]); err != nil {
		return nil, err
	}
	inputKey := exchange.Key{Operation: operation, Stage: 1, Attempt: 1}
	outputKey := exchange.Key{Operation: operation, Stage: 2, Attempt: 1}
	input, err := newExchangeStage(
		e.client, pl.calls, inputKey, limits.input, profile.leaseBound(), profile.MaxConcurrency,
	)
	if err != nil {
		return nil, err
	}
	output, err := newExchangeStage(
		e.client, pl.calls, outputKey, limits.output, profile.leaseBound(), profile.MaxConcurrency,
	)
	if err != nil {
		return nil, err
	}
	if err := input.Open(ctx); err != nil {
		return nil, err
	}
	if err := output.Open(ctx); err != nil {
		return nil, errors.Join(err, cancelExchangeStages(input, output))
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	repartition := input.repartitionRequest(
		0, keys, limits.blockRows, limits.blockBytes, limits.producerMemory,
	)
	rowsByPartition := make([]colwire.Rows, len(pl.calls))
	var totals exchangeResultTotals
	done := make(chan error, 3)
	go func() {
		done <- runExchangePartitions(workCtx, len(pl.calls), len(pl.calls),
			func(ctx context.Context, partition int) error {
				return consumeReducedPartition(
					ctx, output, uint32(partition), len(program), profile,
					&totals, &rowsByPartition[partition],
				)
			})
	}()
	go func() {
		done <- runExchangePartitions(workCtx, len(pl.calls), len(pl.calls),
			func(ctx context.Context, partition int) error {
				return input.Reduce(
					ctx, uint32(partition), output, program, keys,
					limits.reducerMemory, limits.blockRows, limits.blockBytes,
				)
			})
	}()
	go func() {
		done <- runExchangePartitions(workCtx, len(pl.calls), profile.MaxConcurrency,
			func(ctx context.Context, producer int) error {
				req := *pl.calls[producer].req
				req.PartialAggregate = true
				req.Repartition = repartition
				req.Repartition.Producer = uint16(producer)
				sourceCtx, stop := tightenTimeout(ctx, profile.PerShardDeadline)
				defer stop()
				resp, err := e.client.Do(sourceCtx, pl.calls[producer].address, &req)
				if err != nil {
					return err
				}
				if resp.Kind != shardservice.ResponseCompletion {
					return ErrUnexpectedError
				}
				return nil
			})
	}()

	var firstErr error
	for range 3 {
		if stageErr := <-done; stageErr != nil && firstErr == nil {
			firstErr = stageErr
			cancel()
		}
	}
	cleanupErr := cancelExchangeStages(input, output)
	if firstErr != nil {
		return nil, errors.Join(firstErr, cleanupErr)
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, cleanupErr)
	}
	if cleanupErr != nil {
		return nil, cleanupErr
	}

	rows := joinPartitions(rowsByPartition)
	rows, err = finalizeGroupedRowsWindow(
		rows, pl.order, pl.offset, pl.limit, pl.hasLimit, profile.MaxAggregateBytes,
	)
	if err != nil {
		return nil, err
	}
	columns := make([]shardservice.Column, len(pl.aggHeaders))
	for i := range columns {
		columns[i] = shardservice.Column{Name: pl.aggHeaders[i], TypeOID: exchangeJSONOID}
	}
	e.metrics.observeResult(totals.rows.Load(), totals.bytes.Load())
	return &Result{Kind: shardservice.ResponseRows, Columns: columns, Rows: rows}, nil
}

type exchangeResultTotals struct {
	rows  atomic.Uint64
	bytes atomic.Uint64
}

func addAtomicBounded(counter *atomic.Uint64, delta uint64) (uint64, bool) {
	for {
		cur := counter.Load()
		if ^uint64(0)-cur < delta {
			return 0, false
		}
		next := cur + delta
		if counter.CompareAndSwap(cur, next) {
			return next, true
		}
	}
}

func (t *exchangeResultTotals) add(profile Profile, rows, bytes uint64) error {
	totalRows, ok := addAtomicBounded(&t.rows, rows)
	if !ok {
		return ErrResultLimit
	}
	totalBytes, ok := addAtomicBounded(&t.bytes, bytes)
	if !ok {
		return ErrResultLimit
	}
	return checkAggregate(profile, totalRows, totalBytes)
}

func consumeReducedPartition(
	ctx context.Context,
	stage *exchangeStage,
	partition uint32,
	columns int,
	profile Profile,
	totals *exchangeResultTotals,
	rows *colwire.Rows,
) error {
	decoder := exchangeDecoders.Get().(*colwire.Decoder)
	defer func() {
		// The cells of every block may borrow the decoder's text.
		decoder.Detach()
		exchangeDecoders.Put(decoder)
	}()
	var block colwire.Rows
	var hasAck bool
	var ackProducer uint16
	var ackSequence uint32
	for {
		batch, eof, err := stage.Pull(ctx, partition, hasAck, ackProducer, ackSequence)
		if err != nil {
			return err
		}
		if eof {
			return nil
		}
		hasAck, ackProducer, ackSequence = true, batch.Producer, batch.Sequence
		if batch.Rows == 0 {
			continue
		}
		if err := exchange.ReadBlock(decoder, &block, &batch, columns); err != nil {
			return errors.Join(ErrMergeSchema, err)
		}
		if err := totals.add(profile, uint64(batch.Rows), block.PayloadBytes()); err != nil {
			return err
		}
		rows.AppendRange(&block, 0, block.Len())
		decoder.Detach()
	}
}

func runExchangePartitions(
	ctx context.Context,
	partitions int,
	concurrency int,
	operation func(context.Context, int) error,
) error {
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan int)
	workers := min(max(1, concurrency), partitions)
	var wait sync.WaitGroup
	errs := make([]error, partitions)
	var failed atomic.Bool
	for range workers {
		wait.Go(func() {
			for partition := range jobs {
				if err := operation(workCtx, partition); err != nil {
					errs[partition] = err
					if failed.CompareAndSwap(false, true) {
						cancel()
					}
					return
				}
			}
		})
	}
	for partition := 0; partition < partitions; partition++ {
		select {
		case jobs <- partition:
		case <-workCtx.Done():
			partition = partitions
		}
	}
	close(jobs)
	wait.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

func cancelExchangeStages(stages ...*exchangeStage) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	errs := make([]error, 0, len(stages))
	for _, stage := range stages {
		if stage != nil {
			errs = append(errs, stage.Cancel(ctx))
		}
	}
	return errors.Join(errs...)
}

// fanoutReplicatedRepartitionGrouped executes OpRepartition grouped queries
// over RF3 ReplicatedSQLTransport. Every shard computes its partial aggregates
// locally and streams partial-aggregate batches; the gateway hash-partitions
// incoming group rows across len(pl.calls) parallel distributedagg.Merger
// workers (each bounded by MaxWorkerAggregateBytes) so high-cardinality GROUP
// BY stays parallel and never falls back to raw-row coordinator scans.
func (e *Executor) fanoutReplicatedRepartitionGrouped(
	ctx context.Context,
	pl *plan,
	profile Profile,
) (*Result, error) {
	if pl == nil || len(pl.calls) < 2 || len(pl.aggregates) == 0 || len(pl.groupKeys) == 0 {
		return nil, ErrExchangeProducer
	}
	program, keys, err := distributedAggregateProgram(pl.aggregates, pl.extremeOrders, pl.groupKeys)
	if err != nil {
		return nil, err
	}
	defaults := profile.withDefaults()
	partitions := len(pl.calls)
	mergers := make([]*groupedAggregateMerger, partitions)
	for i := range mergers {
		mergers[i], err = newGroupedAggregateMerger(
			pl.aggregates, pl.extremeOrders, pl.groupKeys, defaults.MaxWorkerAggregateBytes,
		)
		if err != nil {
			return nil, err
		}
	}

	opctx, cancel := tightenTimeoutSignal(ctx, defaults.GlobalDeadline)
	defer cancel()

	// Each partition owns a buffered channel of small row batches so producers
	// can hash-route without per-row channel contention.
	partCh := make([]chan colwire.Rows, partitions)
	for i := range partCh {
		partCh[i] = make(chan colwire.Rows, 16)
	}

	// Each producer writes only into its own cache-line-padded slot; metadata
	// is merged lock-free after all producers finish.
	type repartitionProducerSlot struct {
		maxTS   hlc.Timestamp
		columns []shardservice.Column
		_       [64]byte
	}
	producerSlots := make([]repartitionProducerSlot, len(pl.calls))
	var firstErr atomic.Pointer[error]
	recordErr := func(err error) {
		if err == nil {
			return
		}
		cp := err
		if firstErr.CompareAndSwap(nil, &cp) {
			cancel()
		}
	}

	// Start parallel hash-partition reducer workers.
	rowsByPartition := make([]colwire.Rows, partitions)
	var reducerWG sync.WaitGroup
	for p := range partitions {
		reducerWG.Go(func() {
			for batch := range partCh[p] {
				if _, err := mergers[p].add(&batch); err != nil {
					recordErr(err)
					return
				}
			}
			out, err := mergers[p].finish()
			if err != nil {
				recordErr(err)
				return
			}
			rowsByPartition[p] = out
		})
	}

	// Stream partial-aggregate batches from every RF3 shard concurrently and
	// hash-repartition rows across the parallel reducer workers.
	prodErr := runExchangePartitions(opctx, len(pl.calls), defaults.MaxConcurrency,
		func(pctx context.Context, idx int) error {
			req := *pl.calls[idx].req
			req.PartialAggregate = true
			req.RowBatch = shardservice.RowBatchRequest{
				BatchRows:  distributedBatchRows,
				BatchBytes: distributedBatchBytes,
			}
			sctx, stop := tightenTimeout(pctx, defaults.PerShardDeadline)
			defer stop()
			partitioner, err := exchange.NewPartitioner(keys, uint32(partitions))
			if err != nil {
				return err
			}
			slot := &producerSlots[idx]
			buckets := make([][]int, partitions)
			var places []uint32
			return e.client.DoBatches(sctx, pl.calls[idx].address, &req, func(batch *shardservice.ShardResponse) error {
				if batch == nil {
					return nil
				}
				if obsTS := batch.ObservedTimestamp(); !obsTS.IsEmpty() {
					e.observeShardTimestamp(obsTS)
					if slot.maxTS.Less(obsTS) {
						slot.maxTS = obsTS
					}
				}
				if len(slot.columns) == 0 && len(batch.Columns) > 0 {
					slot.columns = batch.Columns
				}
				if batch.Rows.Len() == 0 {
					return nil
				}
				if batch.Rows.Columns() != len(program) {
					return ErrMergeSchema
				}
				// The batch outlives the callback in the reducers.
				owned := batch.Rows.Clone()
				for i := range buckets {
					buckets[i] = buckets[i][:0]
				}
				places, err = partitioner.Places(places, &owned, 0, owned.Len())
				if err != nil {
					return errors.Join(ErrMergeSchema, err)
				}
				for row, part := range places {
					buckets[part] = append(buckets[part], row)
				}
				totalRows := owned.Len()
				for part, positions := range buckets {
					if len(positions) == 0 {
						continue
					}
					partBatch := owned
					if len(positions) != totalRows {
						partBatch = owned.Select(positions)
					}
					select {
					case partCh[part] <- partBatch:
					case <-pctx.Done():
						return pctx.Err()
					}
				}
				return nil
			})
		})
	recordErr(prodErr)
	for i := range partCh {
		close(partCh[i])
	}
	reducerWG.Wait()

	if errPtr := firstErr.Load(); errPtr != nil {
		return nil, *errPtr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var maxObservedTS hlc.Timestamp
	var columns []shardservice.Column
	for i := range producerSlots {
		if maxObservedTS.Less(producerSlots[i].maxTS) {
			maxObservedTS = producerSlots[i].maxTS
		}
		if len(columns) == 0 && len(producerSlots[i].columns) > 0 {
			columns = producerSlots[i].columns
		}
	}

	var totalRows, totalBytes uint64
	for i := range rowsByPartition {
		totalRows += uint64(rowsByPartition[i].Len())
		totalBytes += rowsByPartition[i].PayloadBytes()
	}
	if err := checkAggregate(defaults, totalRows, totalBytes); err != nil {
		return nil, err
	}
	rows := joinPartitions(rowsByPartition)
	rows, err = finalizeGroupedRowsWindow(
		rows, pl.order, pl.offset, pl.limit, pl.hasLimit, defaults.MaxAggregateBytes,
	)
	if err != nil {
		return nil, err
	}
	if len(columns) == 0 {
		columns = make([]shardservice.Column, len(pl.aggHeaders))
		for i := range columns {
			columns[i] = shardservice.Column{Name: pl.aggHeaders[i], TypeOID: exchangeJSONOID}
		}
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

// joinPartitions concatenates the finished partitions.
func joinPartitions(parts []colwire.Rows) colwire.Rows {
	var out colwire.Rows
	for i := range parts {
		out.AppendRange(&parts[i], 0, parts[i].Len())
	}
	return out
}
