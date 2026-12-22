package gateway

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/exchange"
	"github.com/thesyncim/vibedb/shardservice"
)

func TestConsumeReducedPartitionMultiBatchCompressedNoAliasing(t *testing.T) {
	server := newShardServer(t)
	client := pipeClient(server)
	t.Cleanup(func() { _ = client.Close() })
	owner := testOwnership()
	base := ownedReq("")
	targets := []shardCall{
		{
			address: "worker-a",
			req:     base,
			target: distribution.Target{
				Shard:                owner.Shard,
				AllocationGeneration: owner.AllocationGeneration,
				OwnershipEpoch:       owner.Epoch,
				Role:                 distribution.RoleLeader,
			},
		},
	}
	key := testExchangeStageKey(211)
	stage, err := newExchangeStage(client, targets, key, exchange.Spec{
		Producers:       1,
		QueuedBatches:   8,
		ProducerBatches: 8,
		BufferedRows:    512,
		BufferedBytes:   256 << 10,
		TotalRows:       1024,
		TotalBytes:      1 << 20,
	}, 5*time.Second, 2)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := stage.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = stage.Cancel(context.Background()) })

	// Build 3 distinct LZ4-compressed batches (highly compressible payloads so
	// BlockBuilder emits compressed VBXB blocks).
	const numBatches = 3
	const rowsPerBatch = 32
	var expected [][]shardservice.Cell
	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		var builder exchange.BlockBuilder
		if err := builder.Reset(nil, 2, rowsPerBatch, 64<<10); err != nil {
			t.Fatal(err)
		}
		prefix := strings.Repeat(fmt.Sprintf("batch-%d-payload-", batchIdx), 8)
		for r := 0; r < rowsPerBatch; r++ {
			col0 := []byte(fmt.Sprintf(`"%s-row-%03d"`, prefix, r))
			var col1Cell shardservice.Cell
			switch r % 4 {
			case 0:
				col1Cell = shardservice.Cell{Null: true}
			case 1:
				col1Cell = shardservice.Cell{Bytes: []byte(`""`)}
			default:
				col1Cell = shardservice.Cell{Bytes: []byte(fmt.Sprintf(`%d`, batchIdx*1000+r))}
			}
			row := []shardservice.Cell{{Bytes: col0}, col1Cell}
			if err := builder.AppendRow(row); err != nil {
				t.Fatalf("AppendRow batch %d row %d: %v", batchIdx, r, err)
			}
			expected = append(expected, row)
		}
		data, count := builder.Bytes()
		// Verify the test actually exercises the compressed VBXB path.
		probe, err := exchange.OpenBlock(data)
		if err != nil {
			t.Fatalf("OpenBlock probe: %v", err)
		}
		if !probe.Compressed() {
			t.Fatalf("batch %d was not LZ4-compressed; test must exercise compressed BlockDecoder path", batchIdx)
		}
		if err := stage.Push(ctx, 0, exchange.Batch{
			Producer: 0,
			Sequence: uint32(batchIdx),
			Rows:     count,
			Data:     data,
			Final:    batchIdx == numBatches-1,
		}); err != nil {
			t.Fatalf("Push batch %d: %v", batchIdx, err)
		}
	}

	profile := Profile{
		MaxAggregateRows:  1024,
		MaxAggregateBytes: 4 << 20,
	}
	var totals exchangeResultTotals
	var reduced colwire.Rows
	if err := consumeReducedPartition(ctx, stage, 0, 2, profile, &totals, &reduced); err != nil {
		t.Fatalf("consumeReducedPartition: %v", err)
	}
	got := cellsOf(reduced)
	if len(got) != len(expected) {
		t.Fatalf("got %d rows, want %d", len(got), len(expected))
	}
	for i := range expected {
		for col := 0; col < 2; col++ {
			if got[i][col].Null != expected[i][col].Null || !bytes.Equal(got[i][col].Bytes, expected[i][col].Bytes) {
				t.Fatalf("row %d col %d = %q (null=%v), want %q (null=%v)",
					i, col, got[i][col].Bytes, got[i][col].Null, expected[i][col].Bytes, expected[i][col].Null)
			}
		}
	}
}
