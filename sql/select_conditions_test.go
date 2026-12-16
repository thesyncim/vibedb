package sql

import "testing"

func TestBetweenParametersAndScalarBounds(t *testing.T) {
	const text = `SELECT id FROM t
    WHERE a BETWEEN ? AND ? AND b BETWEEN ?+1 AND c-? AND d BETWEEN a AND ?`
	st, err := Parse(text)
	if err != nil {
		t.Fatal(err)
	}
	if st.Params != 5 || st.Where.Kind != ExprAnd || len(st.Where.Kids) != 5 {
		t.Fatalf("got %d params and %d predicates", st.Params, len(st.Where.Kids))
	}
	kids := st.Where.Kids
	native := kids[0]
	if native.Kind != ExprBetween || len(native.List) != 2 || native.List[0].Ordinal != 0 || native.List[1].Ordinal != 1 {
		t.Fatalf("literal and parameter ranges must keep the native BETWEEN plan: %+v", native)
	}
	for i, kid := range kids[1:] {
		if kid.Kind != ExprScalarCompare || kid.Op != []CmpOp{OpGe, OpLe, OpGe, OpLe}[i] {
			t.Fatalf("comparison %d = %+v", i, kid)
		}
	}
	if kids[1].ScalarRight.Left.Value.Ordinal != 2 || kids[2].ScalarRight.Right.Value.Ordinal != 3 || kids[4].ScalarRight.Value.Ordinal != 4 {
		t.Fatal("computed BETWEEN reordered the placeholders")
	}
}

func TestSelectConditionSubqueryRequiresOneColumn(t *testing.T) {
	if _, err := Parse(`SELECT CASE WHEN x=(SELECT a,b FROM y) THEN 1 ELSE 0 END FROM t`); err == nil {
		t.Fatal("accepted a two-column scalar subquery")
	}
}

func BenchmarkSQLiteSelectConditions(b *testing.B) {
	for _, c := range []struct{ name, sql string }{
		{"literal", "SELECT id FROM t WHERE a BETWEEN 1 AND 10"},
		{"computed", "SELECT id FROM t WHERE a BETWEEN b-2 AND c+2"},
		{"subquery", "SELECT CASE WHEN c>(SELECT avg(c) FROM t) THEN a*2 ELSE b*10 END FROM t"},
	} {
		b.Run(c.name, func(b *testing.B) {
			var p Parser
			var stmt SelectStmt
			if err := p.Parse(&stmt, c.sql); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := p.Parse(&stmt, c.sql); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
