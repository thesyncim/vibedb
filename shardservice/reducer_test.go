package shardservice

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedagg"
	"github.com/thesyncim/vibedb/internal/exchange"
	"github.com/thesyncim/vibedb/query"
)

func TestExchangeReduceSharesKeysAcrossBlocks(t *testing.T) {
	srv := &Server{exchanges: exchange.NewRegistry(exchange.RegistryOptions{})}
	t.Cleanup(srv.exchanges.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var op exchange.ID
	op[0] = 0x5A
	inKey := exchange.Key{Operation: op, Stage: 1, Attempt: 1, Partition: 0}
	outKey := exchange.Key{Operation: op, Stage: 2, Attempt: 1, Partition: 0}
	inSpec := exchange.Spec{
		Key:              inKey,
		Producers:        1,
		QueuedBatches:    8,
		ProducerBatches:  8,
		BufferedRows:     512,
		BufferedBytes:    256 << 10,
		TotalRows:        1024,
		TotalBytes:       1 << 20,
		DeadlineUnixNano: time.Now().Add(time.Minute).UnixNano(),
	}
	outSpec := inSpec
	outSpec.Key = outKey
	input, err := srv.exchanges.Open(inSpec)
	if err != nil {
		t.Fatalf("open input: %v", err)
	}
	output, err := srv.exchanges.Open(outSpec)
	if err != nil {
		t.Fatalf("open output: %v", err)
	}

	const numBatches = 3
	const rowsPerBatch = 32
	prefix := strings.Repeat("group-key-compressible-", 6)
	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		var rows colwire.Rows
		for r := range rowsPerBatch {
			key := fmt.Appendf(nil, `"%s-%02d"`, prefix, r%8)
			rows.AppendRow(query.QuotedStringCell(key), query.Int64Cell(int64(batchIdx+1)))
		}
		data, err := exchange.AppendBlock(nil, &rows, 64<<10)
		if err != nil {
			t.Fatal(err)
		}
		if err := input.Push(ctx, exchange.Batch{
			Producer: 0,
			Sequence: uint32(batchIdx),
			Rows:     uint32(rows.Len()),
			Data:     data,
			Final:    batchIdx == numBatches-1,
		}); err != nil {
			t.Fatalf("Push batch %d: %v", batchIdx, err)
		}
	}

	conn := &shardConn{server: srv}
	resp := conn.executeExchangeReduce(ctx, input, ExchangeRequest{
		Output:        outKey,
		Kinds:         []distributedagg.Kind{distributedagg.None, distributedagg.Sum},
		GroupKeys:     []uint16{0},
		MaxStateBytes: 1 << 20,
		BlockRows:     64,
		BlockBytes:    64 << 10,
	})
	if resp == nil || resp.Kind != ResponseCompletion {
		t.Fatalf("executeExchangeReduce = %+v", resp)
	}

	batch, err := output.Pull(ctx)
	if err != nil {
		t.Fatalf("output Pull: %v", err)
	}
	if batch.Rows != 8 {
		t.Fatalf("reduced groups = %d, want 8", batch.Rows)
	}
	var decoder colwire.Decoder
	var rows colwire.Rows
	if err := exchange.ReadBlock(&decoder, &rows, &batch, 2); err != nil {
		t.Fatalf("decode output block: %v", err)
	}
	// Each key appeared 4 times per batch with values 1, 2 and 3.
	for i := range rows.Len() {
		if sum := rows.Cell(i, 1).String(); sum != "24" {
			t.Fatalf("key %s sum = %s, want 24", rows.Cell(i, 0), sum)
		}
	}
}
