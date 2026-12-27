package sql

import (
	"strings"
	"testing"
)

func TestQuantifiedArrayPredicates(t *testing.T) {
	tests := []struct {
		where string
		kind  ExprKind
		count int
	}{
		{"a = ANY(ARRAY[1, (2)::int])", ExprIn, 2},
		{"a <> ALL(ARRAY[1, 2])", ExprIn, 2},
		{"a > SOME(ARRAY[1])", ExprCompare, 0},
		{"a > ALL(ARRAY[1, 2])", ExprAnd, 2},
		{"a = ANY(ARRAY[1, 2 + b, c])", ExprOr, 3},
		{"a + 1 = ANY(ARRAY[2, b])", ExprOr, 2},
		{"a = ANY(ARRAY[])", ExprConstant, 0},
		{"a + 1 > ALL(ARRAY[])", ExprConstant, 0},
		{"a = ANY(pg_catalog.current_schemas(true))", ExprIn, 2},
		{"lower(a) = ANY(current_schemas(false))", ExprScalarCompare, 0},
		{"a = ANY(?::int[])", ExprArrayQuant, 0},
		{"a + 1 = ALL(b)", ExprArrayQuant, 0},
		{"a = ANY(string_to_array(b, ','))", ExprArrayQuant, 0},
	}
	var p Parser
	var stmt SelectStmt
	for _, tt := range tests {
		if err := p.Parse(&stmt, "SELECT id FROM docs WHERE "+tt.where); err != nil {
			t.Fatalf("%s: %v", tt.where, err)
		}
		e := stmt.Where
		if e == nil || e.Kind != tt.kind || len(e.List)+len(e.Kids) != tt.count {
			t.Fatalf("%s: unexpected predicate %+v", tt.where, e)
		}
		all := strings.Contains(tt.where, " ALL(")
		switch tt.kind {
		case ExprIn:
			if e.Negated != all {
				t.Fatalf("%s: negated = %v", tt.where, e.Negated)
			}
		case ExprConstant:
			if e.Value.Kind != OperandBool || e.Value.Bool != all {
				t.Fatalf("%s: constant = %+v", tt.where, e.Value)
			}
		case ExprArrayQuant:
			if e.Insensitive != all {
				t.Fatalf("%s: wrong quantifier", tt.where)
			}
		case ExprOr:
			for _, kid := range e.Kids {
				if kid.Kind != ExprScalarCompare || kid.ScalarLeft != e.Kids[0].ScalarLeft {
					t.Fatalf("%s: expected comparisons sharing a scalar left side", tt.where)
				}
			}
		}
	}
}
