package gateway

import (
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	queryengine "github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
)

func TestExchangeResultTotalsLockFreeOverflow(t *testing.T) {
	p := Profile{MaxAggregateRows: 10, MaxAggregateBytes: 100}
	var totals exchangeResultTotals
	if err := totals.add(p, 6, 60); err != nil {
		t.Fatal(err)
	}
	if err := totals.add(p, 5, 10); !errors.Is(err, ErrResultLimit) {
		t.Fatalf("row cap err = %v, want ErrResultLimit", err)
	}
	var ov exchangeResultTotals
	if err := ov.add(p, math.MaxUint64, 1); err == nil {
		t.Fatal("expected overflow error")
	}
}

func BenchmarkExchangeResultTotalsParallel(b *testing.B) {
	p := Profile{MaxAggregateRows: math.MaxUint64, MaxAggregateBytes: math.MaxUint64}
	var totals exchangeResultTotals
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := totals.add(p, 1, 64); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func makeBenchShardResults(shards, rowsPerShard int) []*shardservice.ShardResponse {
	out := make([]*shardservice.ShardResponse, shards)
	for s := range shards {
		k := make([]queryengine.Cell, rowsPerShard)
		v := make([]queryengine.Cell, rowsPerShard)
		for r := range rowsPerShard {
			k[r] = queryengine.Int64Cell(int64(r*shards + s))
			v[r] = queryengine.Int64Cell(int64(r))
		}
		var rows colwire.Rows
		rows.SetColumn(0, k)
		rows.SetColumn(1, v)
		out[s] = &shardservice.ShardResponse{
			Kind: shardservice.ResponseRows,
			Columns: []shardservice.Column{
				{Name: "k", TypeOID: 20},
				{Name: "v", TypeOID: 20},
			},
			Rows: rows,
		}
	}
	return out
}

func BenchmarkKWayMerge4x256(b *testing.B) {
	results := makeBenchShardResults(4, 256)
	order := []OrderKey{{Column: 0}}
	b.ReportAllocs()
	for b.Loop() {
		_, rows, err := mergeRowsWindow(results, order, 0, 128, true)
		if err != nil || rows.Len() != 128 {
			b.Fatalf("mergeRowsWindow: len=%d err=%v", rows.Len(), err)
		}
	}
}

func BenchmarkFinalizeGroupedTopK(b *testing.B) {
	res := makeBenchShardResults(1, 1024)[0]
	order := []OrderKey{{Column: 0, Desc: true}}
	b.ReportAllocs()
	for b.Loop() {
		rows, err := finalizeGroupedRowsWindow(res.Rows, order, 0, 64, true, 0)
		if err != nil || rows.Len() != 64 {
			b.Fatalf("finalizeGroupedRowsWindow: len=%d err=%v", rows.Len(), err)
		}
	}
}
