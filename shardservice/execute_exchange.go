package shardservice

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/exchange"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// executeRepartition runs a read-only shard fragment and pushes its rows
// directly into destination worker mailboxes. The gateway coordinates mailbox
// lifecycle but is not on the row data path.
func (c *shardConn) executeRepartition(req *ShardRequest) *ShardResponse {
	if err := c.setExecutionLimits(c.server.resultLimits(req)); err != nil {
		return classifyError(err)
	}

	ctx, cancel := c.server.requestContext(req)
	defer cancel()
	prep, columns, release, err := c.prepareCached(
		ctx, req.SQL, req.ParamTypes, req.PartialAggregate,
	)
	if err != nil {
		return classifyError(err)
	}
	defer release()
	if prep.Kind() != sqlast.KindSelect || !prep.ReturnsRows() {
		return NewErrorResponse(ErrorReadOnly,
			"shardservice: repartition producer requires a row-returning SELECT")
	}
	// A single SELECT observes exactly one statement cut. BeginPinnedRead
	// keeps the Repeatable Read guarantee while leasing snapshots only for
	// this statement's closure instead of every table in the database.
	if err := c.sess.BeginPinnedRead(ctx, prep); err != nil {
		return classifyError(err)
	}
	defer c.sess.Rollback(context.Background())

	var cursor sqldriver.Cursor
	if err := prep.QueryInto(ctx, runtimeArgs(req.Params), &cursor); err != nil {
		return classifyError(err)
	}
	defer cursor.Close()
	if columns == nil {
		columns = responseColumns(prep)
	}
	ncolumns := len(columns)
	if ncolumns == 0 || ncolumns > int(exchange.MaxBlockColumns) ||
		!exchange.ValidBlockLimits(uint32(ncolumns), req.Repartition.BlockRows, req.Repartition.BlockBytes) {
		return NewErrorResponse(ErrorResourceLimit, errBadRepartition.Error())
	}
	for _, ordinal := range req.Repartition.KeyColumns {
		if int(ordinal) >= ncolumns {
			return NewErrorResponse(ErrorMalformedRequest, errBadRepartition.Error())
		}
	}

	sink, err := newRepartitionPeerSink(c.server, req.Repartition)
	if err != nil {
		return repartitionError(err)
	}
	defer sink.Close()
	partitioner, err := exchange.NewPartitioner(
		req.Repartition.KeyColumns, uint32(len(req.Repartition.Targets)),
	)
	if err != nil {
		return NewErrorResponse(ErrorMalformedRequest, errBadRepartition.Error())
	}
	producer, err := exchange.NewProducer(
		partitioner, uint32(ncolumns),
		req.Repartition.BlockRows, req.Repartition.BlockBytes, req.Repartition.MaxMemory,
		req.Repartition.Producer, sink,
	)
	if err != nil {
		return repartitionError(err)
	}
	var produced int64
	var run colwire.Rows
	source := cursor.Snapshot()
	for {
		n, err := source.NextRun(sqlCursorInputRows, nil)
		if err != nil {
			return classifyError(err)
		}
		if n == 0 {
			break
		}
		run.SetRun(&source, ncolumns, n)
		if err := producer.Add(ctx, &run); err != nil {
			return repartitionError(err)
		}
		produced += int64(n)
	}
	if err := producer.Finish(ctx); err != nil {
		return repartitionError(err)
	}
	return CompletionResponse(produced)
}

func repartitionError(err error) *ShardResponse {
	var peer *peerExchangeError
	if errors.As(err, &peer) && peer.kind.valid() {
		return NewErrorResponse(peer.kind, peer.Error())
	}
	if errors.Is(err, exchange.ErrBlockLimit) || errors.Is(err, exchange.ErrTotalLimit) ||
		errors.Is(err, exchange.ErrRegistryLimit) {
		return NewErrorResponse(ErrorResourceLimit, err.Error())
	}
	return classifyError(err)
}

// executeExchange runs the ephemeral mailbox protocol after ordinary ownership
// admission but before SQL transaction barriers. Its keys and payloads remain
// raw bytes; no SQL parser, JSON decoder, or formatted identifier is involved.
func (c *shardConn) executeExchange(req *ShardRequest) *ShardResponse {
	command := req.Exchange
	if command.Operation == ExchangeOpen {
		budget := req.Deadline
		if budget <= 0 {
			budget = c.server.opts.DefaultRequestDeadline
		}
		var deadline int64
		if budget > 0 {
			deadline = time.Now().Add(budget).UnixNano()
		}
		_, err := c.server.exchanges.Open(exchange.Spec{
			Key: command.Key, Producers: command.Producers,
			QueuedBatches: command.QueuedBatches, ProducerBatches: command.ProducerBatches,
			BufferedRows: command.BufferedRows, BufferedBytes: command.BufferedBytes,
			TotalRows: command.TotalRows, TotalBytes: command.TotalBytes,
			DeadlineUnixNano: deadline,
		})
		if err != nil {
			return exchangeError(err)
		}
		return exchangeCompletion(ExchangeOpen)
	}

	box, ok := c.server.exchanges.Lookup(command.Key)
	if command.Operation == ExchangeCancel {
		if ok {
			c.server.exchanges.Delete(command.Key, exchange.ErrClosed)
		}
		return exchangeCompletion(ExchangeCancel)
	}
	if !ok {
		return exchangeError(exchange.ErrNotFound)
	}

	ctx, cancel := c.server.requestContext(req)
	defer cancel()
	switch command.Operation {
	case ExchangePush:
		if err := box.Push(ctx, command.Batch); err != nil {
			return exchangeError(err)
		}
		return exchangeCompletion(ExchangePush)
	case ExchangePull:
		if command.HasAck {
			if err := box.Ack(command.AckProducer, command.AckSequence); err != nil {
				return exchangeError(err)
			}
		}
		batch, err := box.Pull(ctx)
		if errors.Is(err, io.EOF) {
			resp := exchangeCompletion(ExchangePull)
			resp.Exchange.EOF = true
			return resp
		}
		if err != nil {
			return exchangeError(err)
		}
		resp := exchangeCompletion(ExchangePull)
		resp.Exchange.Batch = batch
		return resp
	case ExchangeReduce:
		return c.executeExchangeReduce(ctx, box, command)
	default:
		return exchangeError(exchange.ErrInvalidSpec)
	}
}

func exchangeCompletion(operation ExchangeOperation) *ShardResponse {
	resp := CompletionResponse(0)
	resp.Exchange.Operation = operation
	return resp
}

func exchangeError(err error) *ShardResponse {
	switch {
	case errors.Is(err, exchange.ErrNotFound):
		return NewErrorResponse(ErrorExchangeNotFound, err.Error())
	case errors.Is(err, exchange.ErrSpecConflict):
		return NewErrorResponse(ErrorExchangeConflict, err.Error())
	case errors.Is(err, exchange.ErrSequence),
		errors.Is(err, exchange.ErrAck),
		errors.Is(err, exchange.ErrProducer),
		errors.Is(err, exchange.ErrProducerBusy),
		errors.Is(err, exchange.ErrProducerFinal):
		return NewErrorResponse(ErrorExchangeSequence, err.Error())
	case errors.Is(err, exchange.ErrClosed):
		return NewErrorResponse(ErrorExchangeClosed, err.Error())
	case errors.Is(err, exchange.ErrRegistryLimit),
		errors.Is(err, exchange.ErrBatchLimit),
		errors.Is(err, exchange.ErrTotalLimit):
		return NewErrorResponse(ErrorResourceLimit, err.Error())
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return NewErrorResponse(ErrorDeadlineExceeded, err.Error())
	default:
		return NewErrorResponse(ErrorMalformedRequest, err.Error())
	}
}
