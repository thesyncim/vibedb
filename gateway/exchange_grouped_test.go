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

func TestConsumeReducedPartitionKeepsEveryBatch(t *testing.T) {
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

	// The rows of every batch must outlive the decoding of the next.
	const numBatches = 3
	const rowsPerBatch = 32
	var expected [][]shardservice.Cell
	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		var cells [][]shardservice.Cell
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
			cells = append(cells, row)
			expected = append(expected, row)
		}
		rows := rowsOfJSON(cells)
		data, err := exchange.AppendBlock(nil, &rows, 64<<10)
		if err != nil {
			t.Fatal(err)
		}
		if err := stage.Push(ctx, 0, exchange.Batch{
			Producer: 0,
			Sequence: uint32(batchIdx),
			Rows:     uint32(rows.Len()),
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
