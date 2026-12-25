package shardservice

import (
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/tin"
)

func TestShardQEncZeroAllocs(t *testing.T) {
	t.Run("ownership_admit_valid", func(t *testing.T) {
		own := Ownership{
			Distribution:         distribution.DistributionName("d1"),
			Shard:                distribution.ShardID("s1"),
			AllocationGeneration: 1,
			Epoch:                1,
			RoutingVersion:       1,
		}
		req := &ShardRequest{
			Distribution:         own.Distribution,
			Shard:                own.Shard,
			AllocationGeneration: own.AllocationGeneration,
			OwnershipEpoch:       own.Epoch,
			RoutingVersion:       own.RoutingVersion,
			ExecutionMode:        ExecutionReadOnly,
		}
		allocs := alloctest.PerRun(100, func() {
			if err := own.Admit(req); err != nil {
				t.Fatalf("Admit: %v", err)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("fts_cache_get_warm", func(t *testing.T) {
		c := newFTSIndexCache()
		key := ftsCacheKey{table: "docs", path: "/body"}
		entry := &ftsCacheEntry{approxBytes: 1024}
		c.putIfGen(key, c.tableGeneration("docs"), entry)
		allocs := alloctest.PerRun(100, func() {
			got, _ := c.get(key)
			if got != entry {
				t.Fatal("cache miss")
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("fts_populate_scores_large", func(t *testing.T) {
		const n = 128
		scored := make([]tin.Scored, n)
		rowDocIDs := make([]tin.DocID, n)
		scores := make([]float64, n)
		for i := range n {
			scored[i] = tin.Scored{Doc: tin.DocID(i * 3), Score: float64(i) + 0.5}
			rowDocIDs[i] = tin.DocID(i * 3)
		}
		var scratch ftsConnScratch
		// Warm up.
		scratch.populateScoresFromHits(scored, rowDocIDs, scores)
		allocs := alloctest.PerRun(100, func() {
			scratch.populateScoresFromHits(scored, rowDocIDs, scores)
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("fts_finish_rows_scores", func(t *testing.T) {
		const n = 64
		cols := []Column{
			{Name: "id", TypeOID: pgOIDJSON},
			{Name: "score", TypeOID: pgOIDJSON},
		}
		baseRows := make([][]Cell, n)
		for i := range n {
			baseRows[i] = []Cell{
				{Bytes: []byte("1")},
				{Bytes: []byte("0")},
			}
		}
		scores := make([]float64, n)
		for i := range n {
			scores[i] = float64(i) + 0.125
		}
		cfg := &FTSGlobalScoreRequest{ScoreCols: []int32{1}}
		var sc shardConn
		workRows := rowsOfJSON(baseRows)
		r := ShardResponse{Kind: ResponseRows, Columns: cols, Rows: workRows}
		sc.finishFTSRows(&r, cfg, scores)
		allocs := alloctest.PerRun(100, func() {
			r = ShardResponse{Kind: ResponseRows, Columns: cols, Rows: workRows}
			out := sc.finishFTSRows(&r, cfg, scores)
			if out.Rows.Len() != n {
				t.Fatalf("rows = %d, want %d", out.Rows.Len(), n)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})

	t.Run("fts_remove_column_at_into", func(t *testing.T) {
		cols := []Column{
			{Name: "id", TypeOID: pgOIDJSON},
			{Name: "score", TypeOID: pgOIDJSON},
			{Name: "__fts_text", TypeOID: pgOIDJSON},
		}
		var dst []Column
		dst = removeColumnAtInto(dst, cols, 2)
		allocs := alloctest.PerRun(100, func() {
			dst = removeColumnAtInto(dst, cols, 2)
			if len(dst) != 2 || dst[0].Name != "id" || dst[1].Name != "score" {
				t.Fatalf("unexpected cols: %+v", dst)
			}
		})
		if allocs != 0 {
			t.Fatalf("allocs = %v, want 0", allocs)
		}
	})
}

func BenchmarkFTSCacheGetTwoKeys(b *testing.B) {
	c := newFTSIndexCache()
	k1 := ftsCacheKey{table: "t1", path: "/body"}
	k2 := ftsCacheKey{table: "t2", path: "/body"}
	e1 := &ftsCacheEntry{approxBytes: 1024}
	e2 := &ftsCacheEntry{approxBytes: 1024}
	c.putIfGen(k1, c.tableGeneration("t1"), e1)
	c.putIfGen(k2, c.tableGeneration("t2"), e2)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if i&1 == 0 {
				if got, _ := c.get(k1); got != e1 {
					b.Fatal("miss k1")
				}
			} else {
				if got, _ := c.get(k2); got != e2 {
					b.Fatal("miss k2")
				}
			}
			i++
		}
	})
}

func BenchmarkFTSPopulateScoresLarge(b *testing.B) {
	const n = 256
	scored := make([]tin.Scored, n)
	rowDocIDs := make([]tin.DocID, n)
	scores := make([]float64, n)
	for i := range n {
		scored[i] = tin.Scored{Doc: tin.DocID(i * 3), Score: float64(i) + 0.5}
		rowDocIDs[i] = tin.DocID(i * 3)
	}
	var scratch ftsConnScratch
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		scratch.populateScoresFromHits(scored, rowDocIDs, scores)
	}
}
