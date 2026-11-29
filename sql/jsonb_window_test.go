package sql

import (
	"strings"
	"testing"
)

func TestJSONBContainsPostgreSQLQuotedCastAndParam(t *testing.T) {
	tests := []struct {
		name     string
		src      string
		wantJSON string
		isParam  bool
		params   int
	}{
		{
			name:     "single quoted object",
			src:      `SELECT * FROM docs WHERE payload @> '{"a":1,"b":[2,3]}'`,
			wantJSON: `{"a":1,"b":[2,3]}`,
		},
		{
			name:     "single quoted with spaces and escaped quote",
			src:      `SELECT * FROM docs WHERE payload @> '{"msg": "it''s ok", "nested": {"k": true}}'`,
			wantJSON: `{"msg": "it's ok", "nested": {"k": true}}`,
		},
		{
			name:     "single quoted with jsonb cast",
			src:      `SELECT * FROM docs WHERE payload @> '{"a":1}'::jsonb`,
			wantJSON: `{"a":1}`,
		},
		{
			name:     "single quoted with pg_catalog json cast",
			src:      `SELECT * FROM docs WHERE payload @> '{"a":1}'::pg_catalog.json`,
			wantJSON: `{"a":1}`,
		},
		{
			name:    "parameterized contains",
			src:     `SELECT * FROM docs WHERE payload @> ?`,
			isParam: true,
			params:  1,
		},
		{
			name:    "parameterized contains with jsonb cast",
			src:     `SELECT * FROM docs WHERE payload @> ?::jsonb`,
			isParam: true,
			params:  1,
		},
		{
			name:     "unquoted legacy json still works",
			src:      `SELECT * FROM docs WHERE payload @> {"a":1}`,
			wantJSON: `{"a":1}`,
		},
		{
			name:     "nested arrow then contains",
			src:      `SELECT * FROM docs WHERE payload -> 'user' @> '{"role":"admin"}'`,
			wantJSON: `{"role":"admin"}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := Parse(tc.src)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.src, err)
			}
			if stmt.Params != tc.params {
				t.Fatalf("Params = %d, want %d", stmt.Params, tc.params)
			}
			if stmt.Where == nil || stmt.Where.Kind != ExprContains {
				t.Fatalf("Where = %+v, want ExprContains", stmt.Where)
			}
			if tc.isParam {
				if stmt.Where.Value.Kind != OperandParam || stmt.Where.Value.Ordinal != 0 {
					t.Fatalf("Value = %+v, want OperandParam(0)", stmt.Where.Value)
				}
			} else {
				if stmt.Where.Value.Kind != OperandJSON || stmt.Where.Value.Text != tc.wantJSON {
					t.Fatalf("Value = %+v, want OperandJSON(%q)", stmt.Where.Value, tc.wantJSON)
				}
			}
		})
	}
}

func TestJSONBContainsInvalidCastRejected(t *testing.T) {
	if _, err := Parse(`SELECT * FROM docs WHERE payload @> '{"a":1}'::int`); err == nil {
		t.Fatal("expected error for non-JSON cast on @> operand")
	}
}

func TestJSONBSelectProjectionsAndWarmZeroAlloc(t *testing.T) {
	for _, src := range []string{
		`SELECT payload @> '{"a":1}' AS has_a, payload ? 'k' AS has_k FROM docs`,
		`SELECT payload ?| ARRAY['a','b'], payload ?& ARRAY['a','b'] FROM docs`,
		`SELECT payload -> 'user' ->> 'name' FROM docs WHERE payload @> '{"active":true}' AND payload ? 'user'`,
	} {
		stmt, err := Parse(src)
		if err != nil {
			t.Fatalf("Parse(%q): %v", src, err)
		}
		if len(stmt.Columns) == 0 {
			t.Fatalf("Parse(%q) returned no columns", src)
		}
	}

	var p Parser
	var stmt SelectStmt
	for _, src := range []string{
		`SELECT * FROM docs WHERE payload @> '{"a":1}'::jsonb AND payload ? 'k'`,
		`SELECT payload @> '{"a":1}', payload ? 'k' FROM docs`,
	} {
		run := func() {
			if err := p.Parse(&stmt, src); err != nil {
				t.Fatal(err)
			}
		}
		run()
		run()
		if n := testing.AllocsPerRun(100, run); n != 0 {
			t.Fatalf("%s: %g allocations, want 0", src, n)
		}
	}
}

func TestWindowScalarExpressionsAndJSONBKeysParse(t *testing.T) {
	src := `SELECT
		ROW_NUMBER() OVER (PARTITION BY payload ->> 'team' ORDER BY (payload ->> 'score')::int DESC) AS rn,
		SUM(price * qty) OVER (PARTITION BY dept ORDER BY seq) AS running_rev,
		LAG(payload ->> 'name', 1, 'none') OVER (PARTITION BY payload -> 'team' ORDER BY seq) AS prev_name
	FROM orders`
	stmt, err := Parse(src)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if len(stmt.Columns) != 3 {
		t.Fatalf("columns = %d, want 3", len(stmt.Columns))
	}
	rn := stmt.Columns[0].Window
	if rn == nil || rn.Kind != WindowRowNumber ||
		len(rn.Spec.PartitionScalars) != 1 || rn.Spec.PartitionScalars[0] == nil ||
		len(rn.Spec.OrderBy) != 1 || rn.Spec.OrderBy[0].Scalar == nil || !rn.Spec.OrderBy[0].Desc {
		t.Fatalf("rn window = %+v", rn)
	}
	rev := stmt.Columns[1].Window
	if rev == nil || rev.Kind != WindowSum || rev.ArgumentScalar == nil || rev.Argument != nil {
		t.Fatalf("rev window = %+v", rev)
	}
	lag := stmt.Columns[2].Window
	if lag == nil || lag.Kind != WindowLag || lag.ArgumentScalar == nil || lag.Argument != nil {
		t.Fatalf("lag window = %+v", lag)
	}
	dump := dumpStmt(stmt)
	if !strings.Contains(dump, "row_number()") || !strings.Contains(dump, "sum(") || !strings.Contains(dump, "lag(") {
		t.Fatalf("unexpected dump: %s", dump)
	}
}

func TestWindowScalarGroupByValidationAndOrderByJSONB(t *testing.T) {
	// Ungrouped paths inside window scalar expressions must be rejected at parse time.
	for _, src := range []string{
		`SELECT dept, ROW_NUMBER() OVER (PARTITION BY payload ->> 'team') FROM docs GROUP BY dept`,
		`SELECT dept, ROW_NUMBER() OVER (ORDER BY val + 1) FROM docs GROUP BY dept`,
		`SELECT dept, SUM(val * 2) OVER (PARTITION BY dept) FROM docs GROUP BY dept`,
	} {
		if _, err := Parse(src); err == nil {
			t.Errorf("Parse(%q): expected ungrouped window scalar error, got nil", src)
		}
	}

	// ORDER BY and OVER (...) accept JSONB @> and ? boolean predicates.
	for _, src := range []string{
		`SELECT id FROM docs ORDER BY payload @> '{"a":1}' DESC, payload ? 'k' ASC`,
		`SELECT id FROM docs ORDER BY (payload @> '{"a":1}') DESC`,
		`SELECT id, ROW_NUMBER() OVER (PARTITION BY payload @> '{"a":1}' ORDER BY payload ? 'k' DESC) FROM docs`,
	} {
		stmt, err := Parse(src)
		if err != nil {
			t.Fatalf("Parse(%q): %v", src, err)
		}
		checkStatementInvariants(t, stmt)
	}
}
