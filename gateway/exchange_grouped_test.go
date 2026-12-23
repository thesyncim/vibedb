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
	"github.com/thesyncim/vibedb/query"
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

func TestConsumeReducedPartitionVZT1ParityAndFailClosed(t *testing.T) {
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
	key := testExchangeStageKey(212)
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

	// Batch 0: VZT1 with integer col + string col + NULLs + SelMask pushdown (keep even rows).
	const rowsPerBatch = 32
	var expected [][]shardservice.Cell
	var batch0Rows colwire.Rows
	col0 := make([]query.Cell, rowsPerBatch)
	col1 := make([]query.Cell, rowsPerBatch)
	selMask := make([]byte, (rowsPerBatch+7)/8)
	for r := range rowsPerBatch {
		if r%6 == 0 {
			col0[r] = query.NullCell()
		} else {
			col0[r] = query.Int64Cell(int64(r * 10))
		}
		if r%4 == 0 {
			col1[r] = query.NullCell()
		} else {
			col1[r] = query.QuotedStringCell([]byte(fmt.Sprintf(`"g-%02d"`, r)))
		}
		if r%2 == 0 {
			selMask[r>>3] |= 1 << uint(r&7)
			var c0, c1 shardservice.Cell
			if col0[r].IsNull() {
				c0 = shardservice.Cell{Null: true}
			} else {
				c0 = shardservice.Cell{Bytes: []byte(fmt.Sprintf("%d", r*10))}
			}
			if col1[r].IsNull() {
				c1 = shardservice.Cell{Null: true}
			} else {
				c1 = shardservice.Cell{Bytes: []byte(fmt.Sprintf(`"g-%02d"`, r))}
			}
			expected = append(expected, []shardservice.Cell{c0, c1})
		}
	}
	batch0Rows.SetColumn(0, col0)
	batch0Rows.SetColumn(1, col1)
	var vw VZT1StreamWriter
	vztData0, kept0, err := encodeGroupedRowsVZT1Into(nil, &batch0Rows, &vw, &VZT1PushdownOpts{
		SelMask: selMask,
		Bloom:   bytes.Repeat([]byte{0x3c}, 16),
		BloomK:  3,
		Final:   true,
	})
	if err != nil {
		t.Fatalf("encodeGroupedRowsVZT1Into: %v", err)
	}
	if err := stage.Push(ctx, 0, exchange.Batch{
		Producer: 0, Sequence: 0, Rows: kept0, Data: vztData0, Final: false,
	}); err != nil {
		t.Fatalf("Push VZT1 batch 0: %v", err)
	}

	// Batch 1: legacy XCB2/row block mixed in the same partition.
	var batch1Cells [][]shardservice.Cell
	for r := range 16 {
		row := []shardservice.Cell{
			{Bytes: []byte(fmt.Sprintf("%d", 1000+r))},
			{Bytes: []byte(fmt.Sprintf(`"legacy-%d"`, r))},
		}
		batch1Cells = append(batch1Cells, row)
		expected = append(expected, row)
	}
	b1Rows := rowsOfJSON(batch1Cells)
	b1Data, err := exchange.AppendBlock(nil, &b1Rows, 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.Push(ctx, 0, exchange.Batch{
		Producer: 0, Sequence: 1, Rows: uint32(b1Rows.Len()), Data: b1Data, Final: true,
	}); err != nil {
		t.Fatalf("Push legacy batch 1: %v", err)
	}

	profile := Profile{MaxAggregateRows: 1024, MaxAggregateBytes: 4 << 20}
	var totals exchangeResultTotals
	var reduced colwire.Rows
	if err := consumeReducedPartition(ctx, stage, 0, 2, profile, &totals, &reduced); err != nil {
		t.Fatalf("consumeReducedPartition mixed: %v", err)
	}
	got := cellsOf(reduced)
	if len(got) != len(expected) {
		t.Fatalf("got %d rows, want %d", len(got), len(expected))
	}
	for i := range expected {
		for col := range 2 {
			if got[i][col].Null != expected[i][col].Null || !bytes.Equal(got[i][col].Bytes, expected[i][col].Bytes) {
				t.Fatalf("row %d col %d = %q (null=%v), want %q (null=%v)",
					i, col, got[i][col].Bytes, got[i][col].Null, expected[i][col].Bytes, expected[i][col].Null)
			}
		}
	}

	// Corrupt VZT1 CRC32C batch must fail closed.
	key2 := testExchangeStageKey(213)
	stage2, err := newExchangeStage(client, targets, key2, exchange.Spec{
		Producers: 1, QueuedBatches: 4, ProducerBatches: 4,
		BufferedRows: 512, BufferedBytes: 256 << 10, TotalRows: 1024, TotalBytes: 1 << 20,
	}, 5*time.Second, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := stage2.Open(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stage2.Cancel(context.Background()) })
	bad := append([]byte(nil), vztData0...)
	bad[len(bad)-1] ^= 0x01
	if err := stage2.Push(ctx, 0, exchange.Batch{
		Producer: 0, Sequence: 0, Rows: kept0, Data: bad, Final: true,
	}); err != nil {
		t.Fatal(err)
	}
	if err := consumeReducedPartition(ctx, stage2, 0, 2, profile, &totals, &reduced); err == nil {
		t.Fatal("expected fail-closed error on corrupt VZT1 batch in consumeReducedPartition")
	}
}
