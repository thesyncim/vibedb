package shardservice

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedagg"
	"github.com/thesyncim/vibedb/internal/exchange"
)

func TestExchangeReduceLZ4CompressedBlocksWithPooledDecoder(t *testing.T) {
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

	// Push 3 distinct LZ4-compressed batches sharing keys across batches.
	const numBatches = 3
	const rowsPerBatch = 32
	prefix := strings.Repeat("group-key-compressible-", 6)
	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		var builder exchange.BlockBuilder
		if err := builder.Reset(nil, 2, rowsPerBatch, 64<<10); err != nil {
			t.Fatal(err)
		}
		for r := 0; r < rowsPerBatch; r++ {
			keyBytes := []byte(fmt.Sprintf(`"%s-%02d"`, prefix, r%8))
			valBytes := []byte(fmt.Sprintf(`%d`, batchIdx+1))
			if err := builder.AppendRow([]exchange.Cell{{Bytes: keyBytes}, {Bytes: valBytes}}); err != nil {
				t.Fatalf("AppendRow: %v", err)
			}
		}
		data, count := builder.Bytes()
		probe, err := exchange.OpenBlock(data)
		if err != nil {
			t.Fatalf("OpenBlock: %v", err)
		}
		if !probe.Compressed() {
			t.Fatalf("batch %d was not LZ4-compressed", batchIdx)
		}
		if err := input.Push(ctx, exchange.Batch{
			Producer: 0,
			Sequence: uint32(batchIdx),
			Rows:     count,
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
	var dec exchange.BlockDecoder
	block, err := dec.Open(batch.Data)
	if err != nil {
		t.Fatalf("decode output block: %v", err)
	}
	row := make([]exchange.Cell, 2)
	// Each of the 8 keys appeared 4 times per batch across 3 batches with values 1, 2, 3:
	// sum per key = 4 * (1 + 2 + 3) = 24.
	seen := 0
	for block.NextInto(row) {
		if string(row[1].Bytes) != "24" {
			t.Fatalf("key %s sum = %q, want 24", row[0].Bytes, row[1].Bytes)
		}
		seen++
	}
	if seen != 8 {
		t.Fatalf("decoded %d rows, want 8", seen)
	}
}
