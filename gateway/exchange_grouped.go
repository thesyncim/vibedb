package gateway

import (
	"context"
	cryptorand "crypto/rand"
	"errors"
	"fmt"
	"sync"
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

var (
	groupedExchangeBlockDecoderPool = sync.Pool{
		New: func() any { return new(exchange.BlockDecoder) },
	}
	emptyNonNullCellBytes = []byte{}
)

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
	e.metrics.observeResult(totals.rows, totals.bytes)
	return &Result{Kind: shardservice.ResponseRows, Columns: columns, Rows: rows}, nil
}

type exchangeResultTotals struct {
	mu    sync.Mutex
	rows  uint64
	bytes uint64
}

func (t *exchangeResultTotals) add(profile Profile, rows, bytes uint64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if ^uint64(0)-t.rows < rows || ^uint64(0)-t.bytes < bytes {
		return ErrResultLimit
	}
	t.rows += rows
	t.bytes += bytes
	return checkAggregate(profile, t.rows, t.bytes)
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
	decoder := groupedExchangeBlockDecoderPool.Get().(*exchange.BlockDecoder)
	defer groupedExchangeBlockDecoderPool.Put(decoder)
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
		block, err := decoder.Open(batch.Data)
		if err != nil || block.Columns() != uint32(columns) || block.Rows() != batch.Rows {
			return errors.Join(ErrMergeSchema, err)
		}
		cellCount := int(batch.Rows) * columns
		cells := make([]shardservice.Cell, cellCount)
		var valueBytes uint64
		for row := 0; row < int(batch.Rows); row++ {
			decoded := cells[row*columns : (row+1)*columns : (row+1)*columns]
			if !block.NextInto(decoded) {
				return ErrMergeSchema
			}
			for column := range decoded {
				if ^uint64(0)-valueBytes < uint64(len(decoded[column].Bytes)) {
					return ErrResultLimit
				}
				valueBytes += uint64(len(decoded[column].Bytes))
			}
		}
		if err := totals.add(profile, uint64(batch.Rows), valueBytes); err != nil {
			return err
		}
		// Cell bytes decoded from an LZ4-compressed block borrow the decoder's
		// reusable decompression buffer; pack them into one owned slice before
		// the next batch or pool return overwrites it.
		if block.Compressed() {
			var owned []byte
			if valueBytes > 0 {
				owned = make([]byte, valueBytes)
			}
			offset := 0
			for i := range cells {
				if cells[i].Null {
					continue
				}
				if len(cells[i].Bytes) == 0 {
					cells[i].Bytes = emptyNonNullCellBytes
					continue
				}
				n := copy(owned[offset:], cells[i].Bytes)
				cells[i].Bytes = owned[offset : offset+n : offset+n]
				offset += n
			}
		}
		for ; len(cells) != 0; cells = cells[columns:] {
			if err := appendSpelledRow(rows, cells[:columns]); err != nil {
				return errors.Join(ErrMergeSchema, err)
			}
		}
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
	var once sync.Once
	var firstErr error
	for range workers {
		wait.Go(func() {
			for partition := range jobs {
				if err := operation(workCtx, partition); err != nil {
					once.Do(func() { firstErr = err; cancel() })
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
	if firstErr != nil {
		return firstErr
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

	var (
		errMu         sync.Mutex
		firstErr      error
		tsMu          sync.Mutex
		maxObservedTS hlc.Timestamp
		columnsMu     sync.Mutex
		columns       []shardservice.Column
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		errMu.Unlock()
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
			var keyEnc query.JSONGroupKeyEncoder
			var keyBuf []byte
			buckets := make([][]int, partitions)
			return e.client.DoBatches(sctx, pl.calls[idx].address, &req, func(batch *shardservice.ShardResponse) error {
				if batch == nil {
					return nil
				}
				if obsTS := batch.ObservedTimestamp(); !obsTS.IsEmpty() {
					e.observeShardTimestamp(obsTS)
					tsMu.Lock()
					if maxObservedTS.Less(obsTS) {
						maxObservedTS = obsTS
					}
					tsMu.Unlock()
				}
				if len(batch.Columns) > 0 {
					columnsMu.Lock()
					if len(columns) == 0 {
						columns = batch.Columns
					}
					columnsMu.Unlock()
				}
				if batch.Rows.Len() == 0 {
					return nil
				}
				if batch.Rows.Columns() != len(program) {
					return ErrMergeSchema
				}
				// The batch outlives the callback in the reducers.
				owned := batch.Rows.Clone()
				var err error
				for i := range buckets {
					buckets[i] = buckets[i][:0]
				}
				for row := range owned.Len() {
					var part uint32
					if part, keyBuf, err = partitionGroupedRow(&keyEnc, keyBuf, &owned, row, keys, uint32(partitions)); err != nil {
						return err
					}
					buckets[part] = append(buckets[part], row)
				}
				for part, positions := range buckets {
					if len(positions) == 0 {
						continue
					}
					select {
					case partCh[part] <- owned.Select(positions):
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

	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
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

// partitionGroupedRow hashes a partial-aggregate row using the canonical JSON
// group key encoding (identical to shardservice/repartition.go and
// distributedagg.Merger) so semantically equal keys such as 1 and 1.0 always
// land on the same reducer partition.
func partitionGroupedRow(
	enc *query.JSONGroupKeyEncoder,
	keyBuf []byte,
	rows *colwire.Rows,
	row int,
	keys []uint16,
	partitions uint32,
) (uint32, []byte, error) {
	keyBuf = keyBuf[:0]
	var spelled [32]byte
	for _, col := range keys {
		if int(col) >= rows.Columns() {
			return 0, keyBuf, ErrMergeSchema
		}
		cell := &rows.Column(int(col))[row]
		value := cell.Payload()
		if value == nil {
			value = cell.AppendJSON(spelled[:0])
		}
		var ok bool
		keyBuf, ok = enc.Append(keyBuf, value)
		if !ok {
			return 0, keyBuf, ErrMergeSchema
		}
	}
	part, err := exchange.PartitionForKey(keyBuf, partitions)
	if err != nil {
		return 0, keyBuf, err
	}
	return part, keyBuf, nil
}
