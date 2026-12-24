//go:build !noext

package driver

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func BenchmarkSota5ApplyColumnAssignments2(b *testing.B) {
	doc := []byte(`{"id":1001,"name":"widget","price":42,"qty":7,"tag":"blue","note":"ok"}`)
	assignments := []sqlast.UpdateAssignment{
		{Column: "price", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0}},
		{Column: "qty", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 1}},
	}
	args := []any{int64(99), int64(12)}
	var scratch columnUpdateScratch
	b.ReportAllocs()
	for b.Loop() {
		out, err := applyColumnAssignmentsInto(&scratch, doc, nil, assignments, args, nil, 64<<10, nil, ExprEnv{})
		if err != nil || len(out) == 0 {
			b.Fatal(len(out), err)
		}
	}
}

func BenchmarkSota5ApplyColumnAssignments4(b *testing.B) {
	doc := []byte(`{"id":1001,"name":"widget","price":42,"qty":7,"tag":"blue","note":"ok"}`)
	assignments := []sqlast.UpdateAssignment{
		{Column: "name", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0}},
		{Column: "price", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 1}},
		{Column: "qty", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 2}},
		{Column: "tag", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 3}},
	}
	args := []any{"gadget", int64(99), int64(12), "red"}
	var scratch columnUpdateScratch
	b.ReportAllocs()
	for b.Loop() {
		out, err := applyColumnAssignmentsInto(&scratch, doc, nil, assignments, args, nil, 64<<10, nil, ExprEnv{})
		if err != nil || len(out) == 0 {
			b.Fatal(len(out), err)
		}
	}
}

func BenchmarkSota5CanonicalVirtualCatalogMiss(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if canonicalVirtualCatalogTable("orders") != "" {
			b.Fatal("unexpected hit")
		}
	}
}

func BenchmarkSota5CanonicalVirtualCatalogHitUpper(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if canonicalVirtualCatalogTable("PG_CATALOG.PG_CLASS") != "pg_class" {
			b.Fatal("unexpected miss")
		}
	}
}

func BenchmarkSota5ParseHNSWMetricUpper(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, name, err := parseHNSWMetricName("VECTOR_COSINE_OPS"); err != nil || name != "cosine" {
			b.Fatal(name, err)
		}
	}
}

func BenchmarkSota5ValidateClusterDefaultStatic(b *testing.B) {
	col := &sqlast.ColumnDef{
		Path:       &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "qty"}}},
		HasDefault: true,
		DefaultSQL: "42",
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := validateClusterDefaultExpression("", 0, col); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSota5ValidateClusterFK4(b *testing.B) {
	fk := &sqlast.ForeignKeyDef{
		Columns: []*sqlast.PathExpr{
			{Segments: []sqlast.Segment{{Key: "a"}}},
			{Segments: []sqlast.Segment{{Key: "b"}}},
			{Segments: []sqlast.Segment{{Key: "c"}}},
			{Segments: []sqlast.Segment{{Key: "d"}}},
		},
		RefColumns: []*sqlast.PathExpr{
			{Segments: []sqlast.Segment{{Key: "ra"}}},
			{Segments: []sqlast.Segment{{Key: "rb"}}},
			{Segments: []sqlast.Segment{{Key: "rc"}}},
			{Segments: []sqlast.Segment{{Key: "rd"}}},
		},
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := validateClusterForeignKeyDef("", fk); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSota5PGFKActionCodeLower(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if pgFKActionCode("set null") != "n" {
			b.Fatal("unexpected code")
		}
	}
}

func BenchmarkSota5ProcedureNameLower(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if name, err := ProcedureName("PUBLIC", "transfer_funds"); err != nil || name != "transfer_funds" {
			b.Fatal(name, err)
		}
	}
}
