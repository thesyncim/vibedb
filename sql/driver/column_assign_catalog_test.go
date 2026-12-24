//go:build !noext

package driver

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestSota5ApplyColumnAssignmentsParityAndZeroAllocs(t *testing.T) {
	doc := []byte(`{"id":1,"a":10,"b":20,"a":30,"c":"keep"}`)
	// Duplicate JSON member ("a") must replace only the last occurrence,
	// preserving the shadowed earlier member byte-for-byte.
	assignments := []sqlast.UpdateAssignment{
		{Column: "a", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0}},
		{Column: "b", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 1}},
	}
	args := []any{int64(222), int64(333)}
	var scratch columnUpdateScratch
	got, err := applyColumnAssignmentsInto(&scratch, doc, nil, assignments, args, nil, 64<<10, nil, ExprEnv{})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"id":1,"a":10,"b":333,"a":222,"c":"keep"}`
	if string(got) != want {
		t.Fatalf("got %s, want %s", got, want)
	}
	allocs := testing.AllocsPerRun(100, func() {
		out, err := applyColumnAssignmentsInto(&scratch, doc, nil, assignments, args, nil, 64<<10, nil, ExprEnv{})
		if err != nil || string(out) != want {
			t.Fatalf("out=%s err=%v", out, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm applyColumnAssignmentsInto allocs = %v, want 0", allocs)
	}

	// Duplicate assignment target ("a" assigned twice) must preserve exact
	// existing last-wins map behavior (assignment 1 replaces the existing "a",
	// assignment 0 keeps lastMember=-1 and appends).
	dupAssignments := []sqlast.UpdateAssignment{
		{Column: "a", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0}},
		{Column: "a", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 1}},
		{Column: "b", Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 2}},
	}
	dupArgs := []any{int64(111), int64(222), int64(333)}
	dupGot, err := applyColumnAssignmentsInto(&scratch, doc, nil, dupAssignments, dupArgs, nil, 64<<10, nil, ExprEnv{})
	if err != nil {
		t.Fatal(err)
	}
	dupWant := `{"id":1,"a":10,"b":333,"a":222,"c":"keep","a":111}`
	if string(dupGot) != dupWant {
		t.Fatalf("dup got %s, want %s", dupGot, dupWant)
	}
}

func TestSota5ApplyColumnAssignmentsWideFallback(t *testing.T) {
	doc := []byte(`{"c0":0,"c1":1,"c2":2,"c3":3,"c4":4,"c5":5,"c6":6,"c7":7,"c8":8,"c9":9}`)
	assignments := make([]sqlast.UpdateAssignment, 10)
	args := make([]any, 10)
	for i := range 10 {
		assignments[i] = sqlast.UpdateAssignment{
			Column: "c" + string(rune('0'+i)),
			Value:  sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: i},
		}
		args[i] = int64(100 + i)
	}
	var scratch columnUpdateScratch
	got, err := applyColumnAssignmentsInto(&scratch, doc, nil, assignments, args, nil, 64<<10, nil, ExprEnv{})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"c0":100,"c1":101,"c2":102,"c3":103,"c4":104,"c5":105,"c6":106,"c7":107,"c8":108,"c9":109}`
	if string(got) != want {
		t.Fatalf("wide fallback got %s, want %s", got, want)
	}
}

func TestSota5ZeroAllocHelpers(t *testing.T) {
	cases := []struct {
		name string
		fn   func()
	}{
		{"canonicalVirtualCatalogTable_miss", func() {
			if canonicalVirtualCatalogTable("orders") != "" {
				t.Fatal("unexpected hit")
			}
		}},
		{"canonicalVirtualCatalogTable_upper", func() {
			if canonicalVirtualCatalogTable("PG_CATALOG.PG_CLASS") != "pg_class" {
				t.Fatal("unexpected miss")
			}
		}},
		{"canonicalVirtualCatalogTable_infoschema", func() {
			if canonicalVirtualCatalogTable("Information_Schema.Columns") != "information_schema.columns" {
				t.Fatal("unexpected miss")
			}
		}},
		{"parseHNSWMetricName", func() {
			if _, m, err := parseHNSWMetricName("VECTOR_COSINE_OPS"); err != nil || m != "cosine" {
				t.Fatal(m, err)
			}
		}},
		{"parseHNSWQuantName", func() {
			if _, q, err := parseHNSWQuantName("FLOAT32"); err != nil || q != "f32" {
				t.Fatal(q, err)
			}
		}},
		{"pgFKActionCode", func() {
			if pgFKActionCode("  set null ") != "n" {
				t.Fatal("unexpected code")
			}
		}},
		{"pgFKActionSQLName", func() {
			if pgFKActionSQLName("set_default") != "SET DEFAULT" {
				t.Fatal("unexpected name")
			}
		}},
		{"ProcedureName", func() {
			if n, err := ProcedureName("PUBLIC", "transfer_funds"); err != nil || n != "transfer_funds" {
				t.Fatal(n, err)
			}
		}},
		{"containsSQLFuncCallFold", func() {
			if !containsSQLFuncCallFold("NEXTVAL \t ('orders_id_seq')", "nextval") {
				t.Fatal("expected match")
			}
			if containsSQLFuncCallFold("my_nextval('orders_id_seq')", "nextval") {
				t.Fatal("unexpected match inside identifier")
			}
		}},
		{"validateClusterForeignKeyDef4", func() {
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
			if err := validateClusterForeignKeyDef("", fk); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range cases {
		if allocs := testing.AllocsPerRun(100, tc.fn); allocs != 0 {
			t.Fatalf("%s allocs = %v, want 0", tc.name, allocs)
		}
	}

	dupFK := &sqlast.ForeignKeyDef{
		Columns: []*sqlast.PathExpr{
			{Segments: []sqlast.Segment{{Key: "a"}}},
			{Segments: []sqlast.Segment{{Key: "a"}}},
		},
	}
	if err := validateClusterForeignKeyDef("", dupFK); err == nil {
		t.Fatal("expected duplicate FK column error")
	}
}
