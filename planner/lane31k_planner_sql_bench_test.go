package planner

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/sql"
)

func BenchmarkLane31KDPhypChain14(b *testing.B) {
	const n = 14
	rels := make([]JoinRelationSpec, n)
	edges := make([]JoinHyperedge, 0, n-1)
	for i := range n {
		rows := uint64((n - i) * 4000)
		rels[i] = JoinRelationSpec{
			Name:     fmt.Sprintf("t%d", i),
			HasStats: true,
			RowBytes: 64,
			Stats: JoinTableStats{
				RowCount: rows,
				Analyzed: true,
				Columns: []JoinColumnStats{
					{Name: "id", NonNullCount: rows, DistinctEstimate: rows},
					{Name: "pid", NonNullCount: rows, DistinctEstimate: max(uint64(10), rows/4)},
				},
			},
		}
		if i > 0 {
			edges = append(edges, JoinHyperedge{
				Left:     SingletonRel(i - 1),
				Right:    SingletonRel(i),
				JoinType: JoinInner,
				Predicates: []JoinEdgeInput{
					{Left: i - 1, Right: i, LeftCol: "id", RightCol: "pid"},
				},
			})
		}
	}
	hg := JoinHypergraph{
		Relations:         rels,
		Edges:             edges,
		Config:            DefaultCostConfig(),
		Objective:         DefaultObjective(),
		DPhypMaxRelations: 16,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		plan := PlanJoinTree(hg)
		if plan.Root == nil {
			b.Fatal("nil plan")
		}
	}
}

func BenchmarkLane31KTimestampParse(b *testing.B) {
	inputs := []string{
		"2024-06-01 14:30:00+02:00",
		"2024-06-01T14:30:00.123456Z",
		"2024-06-01T14:30:00-05:00",
		"2024-06-01",
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for _, s := range inputs {
			if _, ok := sql.ParseTimestamp(s); !ok {
				b.Fatalf("failed to parse %q", s)
			}
		}
	}
}

func BenchmarkLane31KJSONContainmentParse(b *testing.B) {
	q := `SELECT id FROM docs WHERE payload @> '{"user":{"name":"` +
		strings.Repeat("abcdefgh", 16) +
		`","tags":["alpha","beta","gamma","delta"]},"active":true}'`
	var p sql.Parser
	var st sql.Statement
	if err := p.ParseStatement(&st, q); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(q)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := p.ParseStatement(&st, q); err != nil {
			b.Fatal(err)
		}
	}
}
