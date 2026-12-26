package query

import (
	"fmt"
	"math/rand/v2"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func makeHyperChain(n int) *HyperGraph {
	rels := make([]HyperRelation, n)
	edges := make([]HyperEdge, n-1)
	for i := range n {
		rows := float64(500 * (i + 1))
		rels[i] = HyperRelation{
			Name:     fmt.Sprintf("r%d", i),
			Rows:     rows,
			Width:    32,
			ScanCost: rows,
			PKColID:  1,
		}
		if i > 0 {
			edges[i-1] = HyperEdge{
				LeftRel:  uint8(i - 1),
				RightRel: uint8(i),
				LeftCol:  2,
				RightCol: 1,
				LeftNDV:  rows * 0.5,
				RightNDV: rows * 0.5,
				EquiJoin: true,
			}
		}
	}
	return &HyperGraph{Relations: rels, Edges: edges}
}

func makeHyperClique(n int) *HyperGraph {
	rels := make([]HyperRelation, n)
	var edges []HyperEdge
	for i := range n {
		rows := float64(1000 + i*200)
		rels[i] = HyperRelation{
			Name:     fmt.Sprintf("c%d", i),
			Rows:     rows,
			Width:    32,
			ScanCost: rows,
			PKColID:  1,
		}
		for j := i + 1; j < n; j++ {
			edges = append(edges, HyperEdge{
				LeftRel:  uint8(i),
				RightRel: uint8(j),
				LeftCol:  uint32(j + 1),
				RightCol: uint32(i + 1),
				LeftNDV:  500,
				RightNDV: 500,
				EquiJoin: true,
			})
		}
	}
	return &HyperGraph{Relations: rels, Edges: edges}
}

func BenchmarkLane32J_Hypergraph(b *testing.B) {
	cases := []struct {
		name string
		g    *HyperGraph
	}{
		{"chain10", makeHyperChain(10)},
		{"clique8", makeHyperClique(8)},
		{"snowflake12", makeSnowflake12()},
	}
	sc := NewHyperDPhypScratch(8192)
	for _, tc := range cases {
		if _, err := OptimizeHypergraph(tc.g, sc); err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := OptimizeHypergraph(tc.g, sc); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkLane32J_ExchangeMerger(b *testing.B) {
	const numRuns = 8
	const runLen = 256
	rng := rand.New(rand.NewPCG(32, 10))
	runs := make([][][]Cell, numRuns)
	for r := range numRuns {
		k0 := make([]Cell, runLen)
		k1 := make([]Cell, runLen)
		v := make([]Cell, runLen)
		cur := int64(r)
		for i := range runLen {
			cur += 1 + rng.Int64N(5)
			k0[i] = Int64Cell(cur)
			k1[i] = Int64Cell(int64(i))
			v[i] = Int64Cell(cur * 3)
		}
		runs[r] = [][]Cell{k0, k1, v}
	}
	totalRows := numRuns * runLen
	singleOrder := []ExchangeOrderKey{{Column: 0}}
	multiOrder := []ExchangeOrderKey{{Column: 0}, {Column: 1, Desc: true}}

	var m ExchangeMerger
	kDst := make([]Cell, 0, totalRows)
	vDst := make([]Cell, 0, totalRows)

	for _, tc := range []struct {
		name  string
		order []ExchangeOrderKey
	}{
		{"single_key_8x256", singleOrder},
		{"multi_key_8x256", multiOrder},
	} {
		b.Run(tc.name, func(b *testing.B) {
			m.Reset(tc.order, numRuns)
			for r := range numRuns {
				m.AddRun(r, runs[r], runLen)
			}
			p := m.MergePicks(0, totalRows)
			kDst = m.MaterializeColumn(kDst, 0, p)
			vDst = m.MaterializeColumn(vDst, 2, p)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				m.Reset(tc.order, numRuns)
				for r := range numRuns {
					m.AddRun(r, runs[r], runLen)
				}
				p := m.MergePicks(0, totalRows)
				kDst = m.MaterializeColumn(kDst, 0, p)
				vDst = m.MaterializeColumn(vDst, 2, p)
			}
		})
	}

	// Single-run exhaustion / long-tail merge case.
	tailRuns := [][][]Cell{runs[0], {runs[1][0][:8], runs[1][1][:8], runs[1][2][:8]}}
	b.Run("skewed_tail_2runs", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			m.Reset(singleOrder, 2)
			m.AddRun(0, tailRuns[0], runLen)
			m.AddRun(1, tailRuns[1], 8)
			p := m.MergePicks(0, runLen+8)
			kDst = m.MaterializeColumn(kDst, 0, p)
		}
	})

	var sortScratch ExchangeSortScratch
	b.Run("topk_256_of_2048", func(b *testing.B) {
		big := make([]Cell, totalRows)
		for i := range big {
			big[i] = Int64Cell(rng.Int64N(100000))
		}
		cols := [][]Cell{big}
		_ = ExchangeTopKPositions(cols, totalRows, 256, singleOrder, &sortScratch)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			out := ExchangeTopKPositions(cols, totalRows, 256, singleOrder, &sortScratch)
			if len(out) != 256 {
				b.Fatal("bad topk len")
			}
		}
	})
	_ = sqlast.WindowNullsDefault
}

func BenchmarkLane32J_SharedScanMixedTopK(b *testing.B) {
	const rows = 262_144
	tbl := makeSharedScanTable(rows, 2026)
	var sc SharedScanScratch
	// 16 queries: 14 aggregate-only, 2 with TopK=16.
	queries := make([]SharedScanQuery, 16)
	results := make([]SharedScanResult, 16)
	for i := range queries {
		lo := int64((i * 37) % 900)
		q := SharedScanQuery{KeyLo: lo, KeyHi: lo + 80}
		if i == 0 || i == 7 {
			q.TopK = 16
		}
		queries[i] = q
	}
	results = ExecuteSharedScanBatchInto(tbl, queries, results, &sc)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		results = ExecuteSharedScanBatchInto(tbl, queries, results, &sc)
	}
	_ = results
}

func BenchmarkLane32J_StringGroupHash(b *testing.B) {
	samples := []string{
		"us-east-1", "eu-west-1", "ap-southeast-2", "production-cluster-alpha",
		"billing-service-events-v2", "ok", "pending", "cancelled",
	}
	var sink uint32
	b.ReportAllocs()
	for b.Loop() {
		for _, s := range samples {
			sink ^= stringGroupHash(s)
		}
	}
	if sink == 0xffffffff {
		b.Fatal("unreachable")
	}
}
