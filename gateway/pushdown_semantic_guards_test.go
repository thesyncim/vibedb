package gateway

import (
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestExprDeclinesFilterPushdown(t *testing.T) {
	colPath := func(name string, typ sqlast.SQLType) *sqlast.PathExpr {
		return &sqlast.PathExpr{
			Segments: []sqlast.Segment{{Key: name}},
			Type:     typ,
		}
	}

	tests := []struct {
		name string
		expr *sqlast.Expr
		args []any
		want bool
	}{
		{
			name: "nil expr",
			expr: nil,
			want: false,
		},
		{
			name: "int eq literal",
			expr: &sqlast.Expr{
				Kind:  sqlast.ExprCompare,
				Op:    sqlast.OpEq,
				Path:  colPath("n", sqlast.SQLTypeInt8),
				Value: sqlast.Operand{Kind: sqlast.OperandNumber, Text: "42"},
			},
			want: false,
		},
		{
			name: "text is null allowed",
			expr: &sqlast.Expr{
				Kind: sqlast.ExprIsNull,
				Path: colPath("iv", sqlast.SQLTypeInterval),
			},
			want: false,
		},
		{
			name: "interval compare declined",
			expr: &sqlast.Expr{
				Kind:  sqlast.ExprCompare,
				Op:    sqlast.OpLt,
				Path:  colPath("iv", sqlast.SQLTypeInterval),
				Value: sqlast.Operand{Kind: sqlast.OperandString, Text: "1 day"},
			},
			want: true,
		},
		{
			name: "timetz compare declined",
			expr: &sqlast.Expr{
				Kind:  sqlast.ExprCompare,
				Op:    sqlast.OpEq,
				Path:  colPath("tz", sqlast.SQLTypeTimeTZ),
				Value: sqlast.Operand{Kind: sqlast.OperandString, Text: "08:00:00+02"},
			},
			want: true,
		},
		{
			name: "jsonb compare declined",
			expr: &sqlast.Expr{
				Kind:  sqlast.ExprCompare,
				Op:    sqlast.OpEq,
				Path:  colPath("jb", sqlast.SQLTypeJSONB),
				Value: sqlast.Operand{Kind: sqlast.OperandString, Text: `{"a":1}`},
			},
			want: true,
		},
		{
			name: "interval IN declined",
			expr: &sqlast.Expr{
				Kind: sqlast.ExprIn,
				Path: colPath("iv", sqlast.SQLTypeInterval),
				List: []sqlast.Operand{{Kind: sqlast.OperandString, Text: "24 hours"}},
			},
			want: true,
		},
		{
			name: "x = NULL literal declined",
			expr: &sqlast.Expr{
				Kind:  sqlast.ExprCompare,
				Op:    sqlast.OpEq,
				Path:  colPath("n", sqlast.SQLTypeInt8),
				Value: sqlast.Operand{Kind: sqlast.OperandNull},
			},
			want: true,
		},
		{
			name: "x != NULL literal declined",
			expr: &sqlast.Expr{
				Kind:  sqlast.ExprCompare,
				Op:    sqlast.OpNe,
				Path:  colPath("n", sqlast.SQLTypeInt8),
				Value: sqlast.Operand{Kind: sqlast.OperandNull},
			},
			want: true,
		},
		{
			name: "x > NULL literal declined",
			expr: &sqlast.Expr{
				Kind:  sqlast.ExprCompare,
				Op:    sqlast.OpGt,
				Path:  colPath("s", sqlast.SQLTypeText),
				Value: sqlast.Operand{Kind: sqlast.OperandNull},
			},
			want: true,
		},
		{
			name: "x = nil param declined",
			expr: &sqlast.Expr{
				Kind:  sqlast.ExprCompare,
				Op:    sqlast.OpEq,
				Path:  colPath("n", sqlast.SQLTypeInt8),
				Value: sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0},
			},
			args: []any{nil},
			want: true,
		},
		{
			name: "nested AND with jsonb declined",
			expr: &sqlast.Expr{
				Kind: sqlast.ExprAnd,
				Kids: []*sqlast.Expr{
					{
						Kind:  sqlast.ExprCompare,
						Op:    sqlast.OpEq,
						Path:  colPath("n", sqlast.SQLTypeInt8),
						Value: sqlast.Operand{Kind: sqlast.OperandNumber, Text: "1"},
					},
					{
						Kind:  sqlast.ExprCompare,
						Op:    sqlast.OpEq,
						Path:  colPath("jb", sqlast.SQLTypeJSONB),
						Value: sqlast.Operand{Kind: sqlast.OperandString, Text: `{}`},
					},
				},
			},
			want: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := exprDeclinesFilterPushdown(tc.expr, tc.args); got != tc.want {
				t.Fatalf("exprDeclinesFilterPushdown() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCoordinatorSemanticParityGuards(t *testing.T) {
	// Verify semantic types are never misclassified as contradictory in EquivClasses
	// and never pushed as raw shard SQL filters or implied constants.
	for _, tc := range []struct {
		name  string
		typ   sqlast.SQLType
		v1    string
		v2    string
		query string
	}{
		{"interval", sqlast.SQLTypeInterval, "1 day", "24 hours", "SELECT k FROM t WHERE k = '1 day' AND k = '24 hours'"},
		{"timetz", sqlast.SQLTypeTimeTZ, "08:00:00+02", "06:00:00+00", "SELECT k FROM t WHERE k = '08:00:00+02' AND k = '06:00:00+00'"},
		{"jsonb", sqlast.SQLTypeJSONB, `{"a":1,"b":2}`, `{"b":2,"a":1}`, `SELECT k FROM t WHERE k = '{"a":1,"b":2}' AND k = '{"b":2,"a":1}'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var p sqlast.Parser
			var stmt sqlast.Statement
			if err := p.ParseStatement(&stmt, tc.query); err != nil {
				t.Fatalf("parse %q: %v", tc.query, err)
			}
			// Mark the column with the semantic SQLType.
			stmt.Select.Columns[0].Path.Type = tc.typ
			for _, kid := range stmt.Select.Where.Kids {
				kid.Path.Type = tc.typ
			}
			if coordinatorEquivContradictory(stmt.Select, nil) {
				t.Fatalf("%s: coordinatorEquivContradictory wrongly returned true for %q vs %q", tc.name, tc.v1, tc.v2)
			}
			filters, fullyFiltered := coordinatorLocalSourceFilters(stmt.Select, nil)
			if len(filters) != 0 {
				t.Fatalf("%s: coordinatorLocalSourceFilters wrongly pushed %+v", tc.name, filters)
			}
			if fullyFiltered.HasString("t") {
				t.Fatalf("%s: fullyFiltered wrongly includes t", tc.name)
			}
			implied := coordinatorImpliedConstantPredicates(stmt.Select, []coordinatorPredicate{{expr: stmt.Select.Where}}, nil)
			if len(implied) != 0 {
				t.Fatalf("%s: coordinatorImpliedConstantPredicates wrongly derived %+v", tc.name, implied)
			}
			mapped := coordinatorMapPredicate(stmt.Select.Where.Kids[0], 0, func(p *sqlast.PathExpr) *sqlast.PathExpr { return p })
			if mapped != nil {
				t.Fatalf("%s: coordinatorMapPredicate wrongly mapped %+v", tc.name, mapped)
			}
		})
	}

	// Normal int8 contradiction and pushdown still work.
	var p sqlast.Parser
	var intStmt sqlast.Statement
	if err := p.ParseStatement(&intStmt, `SELECT k FROM t WHERE k = 1 AND k = 2`); err != nil {
		t.Fatal(err)
	}
	intStmt.Select.Columns[0].Path.Type = sqlast.SQLTypeInt8
	for _, kid := range intStmt.Select.Where.Kids {
		kid.Path.Type = sqlast.SQLTypeInt8
	}
	if !coordinatorEquivContradictory(intStmt.Select, nil) {
		t.Fatal("expected int8 contradiction to be detected")
	}
	filters, _ := coordinatorLocalSourceFilters(intStmt.Select, nil)
	if len(filters) != 1 || !strings.Contains(filters[0].filter.sql, `"k" = ?`) {
		t.Fatalf("expected int8 local filter pushdown, got %+v", filters)
	}
}

func TestTopKOrderAndTwoStageAggDeclineSemanticTypes(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  sqlast.SQLType
	}{
		{"interval", sqlast.SQLTypeInterval},
		{"timetz", sqlast.SQLTypeTimeTZ},
		{"jsonb", sqlast.SQLTypeJSONB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var p sqlast.Parser
			var orderStmt sqlast.Statement
			if err := p.ParseStatement(&orderStmt, `SELECT k FROM t ORDER BY k LIMIT 5`); err != nil {
				t.Fatal(err)
			}
			orderStmt.Select.Columns[0].Path.Type = tc.typ
			orderStmt.Select.OrderBy[0].Path.Type = tc.typ
			if _, reason := planOrder(orderStmt.Select, ""); reason == "" {
				t.Fatalf("%s: planOrder allowed semantic type ordering", tc.name)
			}
			if _, ok := PlanDistributedTopK(orderStmt.Select, ""); ok {
				t.Fatalf("%s: PlanDistributedTopK allowed semantic type pushdown", tc.name)
			}

			var aggStmt sqlast.Statement
			if err := p.ParseStatement(&aggStmt, `SELECT k, MIN(k) FROM t GROUP BY k`); err != nil {
				t.Fatal(err)
			}
			aggStmt.Select.Columns[0].Path.Type = tc.typ
			aggStmt.Select.Columns[1].Path.Type = tc.typ
			aggStmt.Select.GroupBy[0].Type = tc.typ
			if _, ok := planCoordinatorTwoStageAgg(aggStmt.Select); ok {
				t.Fatalf("%s: planCoordinatorTwoStageAgg allowed semantic GROUP BY / MIN", tc.name)
			}
		})
	}

	// Scalar cast to interval or jsonb in ORDER BY also declines top-K pushdown.
	for _, expr := range []string{`CAST(k AS INTERVAL)`, `CAST(k AS JSONB)`} {
		var p sqlast.Parser
		var stmt sqlast.Statement
		if err := p.ParseStatement(&stmt, `SELECT `+expr+` AS v FROM t ORDER BY 1 LIMIT 5`); err != nil {
			t.Fatalf("parse %s: %v", expr, err)
		}
		if _, reason := planOrder(stmt.Select, ""); reason == "" {
			t.Fatalf("%s: planOrder allowed semantic cast ordering", expr)
		}
		if _, ok := PlanDistributedTopK(stmt.Select, ""); ok {
			t.Fatalf("%s: PlanDistributedTopK allowed semantic cast pushdown", expr)
		}
	}

	// Normal int8 ORDER BY LIMIT and GROUP BY MIN still use pushdown.
	var p sqlast.Parser
	var okOrder sqlast.Statement
	if err := p.ParseStatement(&okOrder, `SELECT k FROM t ORDER BY k LIMIT 5`); err != nil {
		t.Fatal(err)
	}
	okOrder.Select.Columns[0].Path.Type = sqlast.SQLTypeInt8
	okOrder.Select.OrderBy[0].Path.Type = sqlast.SQLTypeInt8
	if _, reason := planOrder(okOrder.Select, ""); reason != "" {
		t.Fatalf("int8 planOrder unexpectedly declined: %s", reason)
	}
	if _, ok := PlanDistributedTopK(okOrder.Select, ""); !ok {
		t.Fatal("int8 PlanDistributedTopK unexpectedly declined")
	}

	var ties sqlast.Statement
	if err := p.ParseStatement(&ties, `SELECT k FROM t ORDER BY k FETCH FIRST 2 ROWS WITH TIES`); err != nil {
		t.Fatal(err)
	}
	if _, ok := planDistributedLimitOffset(ties.Select, ""); ok {
		t.Fatal("FETCH WITH TIES unexpectedly allowed in planDistributedLimitOffset")
	}
	if _, ok := PlanDistributedTopK(ties.Select, ""); ok {
		t.Fatal("FETCH WITH TIES unexpectedly allowed in PlanDistributedTopK")
	}
	if reason := multiShardSemanticBoundary(ties.Select, "", false, false, false, false); reason == "" {
		t.Fatal("FETCH WITH TIES must require coordinator evaluation on multi-shard plans")
	}
}

func TestDistributedTxNullComparison3VLParity(t *testing.T) {
	type spec = struct{ name, ddl string }
	exec, snap := buildFKTestSnapshot(t, []spec{
		{"dst", `CREATE TABLE dst (id INTEGER PRIMARY KEY, val INTEGER, note TEXT)`},
	}, false)
	parts := NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore())
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: parts,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	e := NewExecutor(exec.client, NewCatalogHolder(snap), Options{})
	ctx := t.Context()
	dtx, err := e.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, new(DistributedTxWorkspace))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dtx.ExecSQL(ctx, `INSERT INTO dst (id, val, note) VALUES (1, 10, 'a'), (2, 20, 'b')`, nil); err != nil {
		t.Fatal(err)
	}

	// Parameterized nil comparisons (? = nil) must affect 0 rows under SQL 3VL.
	for _, q := range []string{
		`UPDATE dst SET val = 99 WHERE val = ?`,
		`UPDATE dst SET val = 99 WHERE val != ?`,
		`UPDATE dst SET val = 99 WHERE val > ?`,
		`UPDATE dst SET val = 99 WHERE val < ?`,
		`DELETE FROM dst WHERE val != ?`,
		`DELETE FROM dst WHERE val > ?`,
	} {
		res, err := dtx.ExecSQL(ctx, q, []any{nil})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if res.RowsAffected != 0 {
			t.Fatalf("%s: RowsAffected = %d, want 0", q, res.RowsAffected)
		}
	}
	if _, err := dtx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}
