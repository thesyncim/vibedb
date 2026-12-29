package query

import (
	"fmt"
	"testing"
)

func makeSnowflake12() *HyperGraph {
	// 12-relation snowflake: fact(0) -> d1..d5(1..5), d1->(6,7), d2->(8,9), d3->(10), d4->(11).
	rels := make([]HyperRelation, 12)
	for i := range 12 {
		rows := float64(5000 + i*1000)
		if i == 0 {
			rows = 500_000
		}
		rels[i] = HyperRelation{Name: fmt.Sprintf("t%d", i), Rows: rows, Width: 24, PKColID: 1}
	}
	edges := []HyperEdge{
		{LeftRel: 0, RightRel: 1, LeftCol: 2, RightCol: 1, EquiJoin: true, LeftNDV: 1000, RightNDV: 6000},
		{LeftRel: 0, RightRel: 2, LeftCol: 3, RightCol: 1, EquiJoin: true, LeftNDV: 2000, RightNDV: 7000},
		{LeftRel: 0, RightRel: 3, LeftCol: 4, RightCol: 1, EquiJoin: true, LeftNDV: 3000, RightNDV: 8000},
		{LeftRel: 0, RightRel: 4, LeftCol: 5, RightCol: 1, EquiJoin: true, LeftNDV: 4000, RightNDV: 9000},
		{LeftRel: 0, RightRel: 5, LeftCol: 6, RightCol: 1, EquiJoin: true, LeftNDV: 5000, RightNDV: 10000},
		{LeftRel: 1, RightRel: 6, LeftCol: 2, RightCol: 1, EquiJoin: true, LeftNDV: 500, RightNDV: 11000},
		{LeftRel: 1, RightRel: 7, LeftCol: 3, RightCol: 1, EquiJoin: true, LeftNDV: 400, RightNDV: 12000},
		{LeftRel: 2, RightRel: 8, LeftCol: 2, RightCol: 1, EquiJoin: true, LeftNDV: 300, RightNDV: 13000},
		{LeftRel: 2, RightRel: 9, LeftCol: 3, RightCol: 1, EquiJoin: true, LeftNDV: 200, RightNDV: 14000},
		{LeftRel: 3, RightRel: 10, LeftCol: 2, RightCol: 1, EquiJoin: true, LeftNDV: 150, RightNDV: 15000},
		{LeftRel: 4, RightRel: 11, LeftCol: 2, RightCol: 1, EquiJoin: true, LeftNDV: 100, RightNDV: 16000},
	}
	return &HyperGraph{Relations: rels, Edges: edges}
}

func TestHypergraphQueryWrapperSmoke(t *testing.T) {
	sc := NewHyperDPhypScratch(8192)
	p, err := OptimizeHypergraph(makeSnowflake12(), sc)
	if err != nil {
		t.Fatal(err)
	}
	if p.Topology != HyperTopoSnowflake || p.Truncated {
		t.Fatalf("unexpected snowflake12 plan: topo=%s truncated=%v", p.Topology, p.Truncated)
	}
}
