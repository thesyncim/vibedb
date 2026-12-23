package sql

import (
	"fmt"
	"strings"
	"testing"
)

func buildMultiRowInsertSQL(rows int) string {
	var b strings.Builder
	b.Grow(rows * 64)
	b.WriteString("INSERT INTO items (id, grp, val, region, active, score) VALUES ")
	for i := 1; i <= rows; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d, %d, %d, 'us-east', true, %.2f)", i, i%50, i*7+3, float64(i)*0.25)
	}
	return b.String()
}

func TestParseMultiRowInsertWarmZeroAllocs(t *testing.T) {
	src := buildMultiRowInsertSQL(500)
	var p Parser
	var stmt Statement
	for i := 0; i < 2; i++ {
		if err := p.ParseStatement(&stmt, src); err != nil {
			t.Fatalf("warm-up ParseStatement: %v", err)
		}
	}
	allocs := testing.AllocsPerRun(50, func() {
		if err := p.ParseStatement(&stmt, src); err != nil {
			t.Fatalf("ParseStatement: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warmed multi-row INSERT ParseStatement allocated %.1f times/run, want 0", allocs)
	}
}

func BenchmarkParseMultiRowInsertCold(b *testing.B) {
	src := buildMultiRowInsertSQL(500)
	b.ReportAllocs()
	for b.Loop() {
		var p Parser
		var stmt Statement
		if err := p.ParseStatement(&stmt, src); err != nil {
			b.Fatal(err)
		}
	}
}
