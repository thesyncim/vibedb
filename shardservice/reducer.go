package shardservice

import (
	"context"
	"errors"
	"io"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedagg"
	"github.com/thesyncim/vibedb/internal/exchange"
	"github.com/thesyncim/vibedb/internal/memlife"
)

var exchangeDecoders = memlife.NewPool(nil, func(d *colwire.Decoder) bool {
	keep := poolResultShape(d.Rows(), d.Columns())
	d.Release()
	return keep
})

// executeExchangeReduce drains one hash partition, combines equal grouped
// partials locally, and transfers the final rows into a second local mailbox.
// The output producer's terminal marker is the retry proof: a duplicate reduce
// request returns success without touching the already-drained input.
func (c *shardConn) executeExchangeReduce(
	ctx context.Context,
	input *exchange.Mailbox,
	command ExchangeRequest,
) *ShardResponse {
	output, ok := c.server.exchanges.Lookup(command.Output)
	if !ok {
		return reducerError(exchange.ErrNotFound)
	}
	progress, err := output.ProducerProgress(0)
	if err != nil {
		return reducerError(err)
	}
	if progress.Final {
		return exchangeCompletion(ExchangeReduce)
	}
	// A prior reducer that emitted only a prefix cannot reconstruct acknowledged
	// input. The attempt must be canceled and restarted with a fresh attempt ID.
	if progress.Accepted {
		return reducerError(exchange.ErrSpecConflict)
	}
	if !input.ClaimConsumer() {
		return reducerError(exchange.ErrProducerBusy)
	}
	defer input.ReleaseConsumer()

	merger, err := distributedagg.NewMerger(
		command.Kinds, command.GroupKeys, command.MaxStateBytes,
	)
	if err != nil {
		return reducerError(err)
	}
	decoder := exchangeDecoders.Get()
	defer exchangeDecoders.Put(decoder)
	var rows colwire.Rows
	for {
		batch, pullErr := input.Pull(ctx)
		if errors.Is(pullErr, io.EOF) {
			break
		}
		if pullErr != nil {
			return reducerError(pullErr)
		}
		if batch.Rows != 0 {
			if err := exchange.ReadBlock(decoder, &rows, &batch, len(command.Kinds)); err != nil {
				return reducerError(err)
			}
			if _, err := merger.Add(&rows); err != nil {
				return reducerError(err)
			}
		}
		if ackErr := input.Ack(batch.Producer, batch.Sequence); ackErr != nil {
			return reducerError(ackErr)
		}
	}
	reduced, err := merger.Finish()
	if err != nil {
		return reducerError(err)
	}
	if err := pushReducedRows(ctx, output, &reduced, command.BlockRows, command.BlockBytes); err != nil {
		return reducerError(err)
	}
	return exchangeCompletion(ExchangeReduce)
}

func reducerError(err error) *ShardResponse {
	if errors.Is(err, distributedagg.ErrLimit) {
		return NewErrorResponse(ErrorResourceLimit, err.Error())
	}
	return exchangeError(err)
}

func pushReducedRows(
	ctx context.Context,
	output *exchange.Mailbox,
	rows *colwire.Rows,
	maxRows, maxBytes uint32,
) error {
	sequence := uint32(0)
	for from := 0; ; sequence++ {
		n := exchange.Fit(rows, from, maxRows, maxBytes)
		batch := exchange.Batch{Sequence: sequence, Rows: uint32(n), Final: from+n == rows.Len()}
		if n != 0 {
			block := rows.Slice(from, from+n)
			var err error
			// A push hands the bytes over, so every block gets its own.
			if batch.Data, err = exchange.AppendBlock(nil, &block, maxBytes); err != nil {
				return err
			}
		}
		if err := output.Push(ctx, batch); err != nil || batch.Final {
			return err
		}
		from += n
	}
}
