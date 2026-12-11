package sql

import (
	"errors"
	"strings"
	"testing"
)

func TestCreateViewASTOwnsNormalizedDefinition(t *testing.T) {
	const source = "CREATE VIEW \"recent orders\" (order_id, customer) AS\n" +
		"  SELECT o.id, o.customer FROM orders AS o WHERE o.state = 'open' ;  "
	statement, err := ParseStatement(source)
	if err != nil {
		t.Fatal(err)
	}
	if statement.Kind != KindCreateView || statement.CreateView == nil {
		t.Fatalf("statement = %#v, want CREATE VIEW", statement)
	}
	view := statement.CreateView
	if view.Name != "recent orders" || view.Materialized || view.Query == nil {
		t.Fatalf("view AST = %+v", *view)
	}
	if got, want := view.Columns, []string{"order_id", "customer"}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("columns = %q, want %q", got, want)
	}
	if len(view.ColumnPos) != 2 || view.ColumnPos[0] != strings.Index(source, "order_id") ||
		view.ColumnPos[1] != strings.Index(source, "customer)") {
		t.Fatalf("column positions = %v", view.ColumnPos)
	}
	if view.Pos != strings.Index(source, `"recent orders"`) ||
		view.QueryPos != strings.Index(source, "SELECT") {
		t.Fatalf("positions = name %d query %d", view.Pos, view.QueryPos)
	}
	const normalized = "SELECT o.id, o.customer FROM orders AS o WHERE o.state = 'open'"
	if view.QuerySQL != normalized {
		t.Fatalf("normalized query = %q, want %q", view.QuerySQL, normalized)
	}
	if statement.Table() != "recent orders" || statement.Params() != 0 ||
		statement.ReturnsRows() || statement.Kind.String() != "CREATE VIEW" {
		t.Fatalf("statement contract = table %q params %d rows %t kind %q",
			statement.Table(), statement.Params(), statement.ReturnsRows(), statement.Kind)
	}
}

func TestDropViewASTAndRestrictContract(t *testing.T) {
	tests := []struct {
		source   string
		ifExists bool
		restrict bool
	}{
		{"DROP VIEW live_orders", false, false},
		{"DROP VIEW IF EXISTS live_orders", true, false},
		{"DROP VIEW IF EXISTS live_orders RESTRICT", true, true},
	}
	for _, test := range tests {
		t.Run(test.source, func(t *testing.T) {
			statement, err := ParseStatement(test.source)
			if err != nil {
				t.Fatal(err)
			}
			if statement.Kind != KindDropView || statement.DropView == nil {
				t.Fatalf("statement = %#v, want DROP VIEW", statement)
			}
			drop := statement.DropView
			if drop.Name != "live_orders" || drop.IfExists != test.ifExists ||
				drop.Restrict != test.restrict {
				t.Fatalf("DROP VIEW AST = %+v", *drop)
			}
			if drop.Pos != strings.Index(test.source, "live_orders") {
				t.Fatalf("name position = %d", drop.Pos)
			}
			if test.restrict && drop.BehaviorPos != strings.Index(test.source, "RESTRICT") {
				t.Fatalf("behavior position = %d", drop.BehaviorPos)
			}
			if statement.Table() != "live_orders" || statement.Params() != 0 ||
				statement.ReturnsRows() || statement.Kind.String() != "DROP VIEW" {
				t.Fatalf("statement contract = %+v", statement)
			}
		})
	}
}

func TestViewParserReuseDoesNotRetainDefinitionState(t *testing.T) {
	var parser Parser
	var statement Statement
	if err := parser.ParseStatement(
		&statement,
		"CREATE VIEW first_view (renamed) AS SELECT id FROM first_table",
	); err != nil {
		t.Fatal(err)
	}
	if statement.CreateView == nil || len(statement.CreateView.Columns) != 1 {
		t.Fatalf("initial AST = %+v", statement)
	}
	if err := parser.ParseStatement(
		&statement,
		"CREATE VIEW second_view AS SELECT name FROM second_table",
	); err != nil {
		t.Fatal(err)
	}
	if statement.CreateView == nil || statement.CreateView.Name != "second_view" ||
		len(statement.CreateView.Columns) != 0 || statement.CreateView.Materialized {
		t.Fatalf("reused CREATE VIEW retained state: %+v", statement.CreateView)
	}
	if err := parser.ParseStatement(&statement, "DROP VIEW IF EXISTS second_view RESTRICT"); err != nil {
		t.Fatal(err)
	}
	if statement.CreateView != nil || statement.DropView == nil ||
		!statement.DropView.IfExists || !statement.DropView.Restrict {
		t.Fatalf("reused DROP VIEW AST = %+v", statement)
	}
	if err := parser.ParseStatement(&statement, "CREATE VIEW broken AS SELECT FROM"); err == nil {
		t.Fatal("invalid definition was accepted")
	}
	if statement != (Statement{}) {
		t.Fatalf("failed parse published partial AST: %+v", statement)
	}
}

func TestViewDefinitionsRejectParametersAtExactUTF8Position(t *testing.T) {
	const source = "CREATE VIEW café AS\nSELECT id FROM orders WHERE city = '東京' AND id = ?"
	_, err := ParseStatement(source)
	var unsupported *FeatureNotSupportedError
	var positioned *ParseError
	if !errors.As(err, &unsupported) || !errors.As(err, &positioned) {
		t.Fatalf("error = %T %v, want positioned feature refusal", err, err)
	}
	if want := strings.Index(source, "?"); positioned.Pos != want ||
		positioned.Line != 2 || positioned.Col != want-strings.Index(source, "SELECT")+1 {
		t.Fatalf("position = offset %d line %d col %d, want offset %d",
			positioned.Pos, positioned.Line, positioned.Col, want)
	}
}

func TestViewMaterializationAndCascadeAreStructurallyTypedRefusals(t *testing.T) {
	tests := []struct {
		source string
		at     string
	}{
		{"DROP VIEW latest CASCADE", "CASCADE"},
		{"DROP MATERIALIZED VIEW latest CASCADE", "CASCADE"},
		{"CREATE OR REPLACE TABLE latest (id TEXT PRIMARY KEY)", "TABLE"},
	}
	for _, test := range tests {
		t.Run(test.source, func(t *testing.T) {
			_, err := ParseStatement(test.source)
			var unsupported *FeatureNotSupportedError
			var positioned *ParseError
			if !errors.As(err, &unsupported) || !errors.As(err, &positioned) {
				t.Fatalf("error = %T %v, want positioned feature refusal", err, err)
			}
			if positioned.Pos != strings.Index(test.source, test.at) {
				t.Fatalf("position = %d, want %d", positioned.Pos, strings.Index(test.source, test.at))
			}
		})
	}

	for _, source := range []string{
		"CREATE MATERIALIZED latest AS SELECT id FROM docs",
		"CREATE MATERIALIZED VIEW latest AS SELECT FROM docs",
		"CREATE MATERIALIZED VIEW latest AS SELECT id FROM docs WITH",
		"CREATE MATERIALIZED VIEW latest AS SELECT id FROM docs WITH MAYBE DATA",
		"CREATE OR REPLACE VIEW IF NOT EXISTS latest AS SELECT id FROM docs",
		"DROP MATERIALIZED latest",
		"DROP MATERIALIZED VIEW",
		"DROP VIEW latest CASCADE trailing",
		"DROP MATERIALIZED VIEW latest CASCADE trailing",
		"REFRESH latest",
		"REFRESH MATERIALIZED latest",
		"REFRESH MATERIALIZED VIEW",
		"REFRESH MATERIALIZED VIEW public.latest",
		"REFRESH MATERIALIZED VIEW latest WITH",
		"REFRESH MATERIALIZED VIEW latest WITH MAYBE DATA",
	} {
		t.Run("malformed/"+source, func(t *testing.T) {
			_, err := ParseStatement(source)
			var unsupported *FeatureNotSupportedError
			if err == nil || errors.As(err, &unsupported) {
				t.Fatalf("error = %T %v, want syntax error", err, err)
			}
		})
	}
}

func TestCreateOrReplaceViewAST(t *testing.T) {
	stmt, err := ParseStatement(`CREATE OR REPLACE VIEW active_docs (doc_id) AS SELECT id FROM docs WHERE active = true`)
	if err != nil {
		t.Fatal(err)
	}
	if stmt.Kind != KindCreateView || stmt.CreateView == nil {
		t.Fatalf("stmt = %#v, want KindCreateView", stmt)
	}
	v := stmt.CreateView
	if !v.OrReplace || v.Materialized || v.IfNotExists || v.Name != "active_docs" {
		t.Fatalf("CreateView = %+v", *v)
	}
	if len(v.Columns) != 1 || v.Columns[0] != "doc_id" {
		t.Fatalf("Columns = %v", v.Columns)
	}
	if v.QuerySQL != "SELECT id FROM docs WHERE active = true" {
		t.Fatalf("QuerySQL = %q", v.QuerySQL)
	}
}

func TestMaterializedViewAndAnalyzeAST(t *testing.T) {
	t.Run("create_matview_default", func(t *testing.T) {
		stmt, err := ParseStatement(`CREATE MATERIALIZED VIEW mv_docs AS SELECT id, name FROM docs`)
		if err != nil {
			t.Fatal(err)
		}
		if stmt.Kind != KindCreateView || stmt.CreateView == nil || !stmt.CreateView.Materialized ||
			stmt.CreateView.WithNoData || stmt.CreateView.IfNotExists || stmt.CreateView.Name != "mv_docs" {
			t.Fatalf("stmt = %+v", stmt.CreateView)
		}
		if stmt.CreateView.QuerySQL != "SELECT id, name FROM docs" {
			t.Fatalf("QuerySQL = %q", stmt.CreateView.QuerySQL)
		}
	})
	t.Run("create_matview_if_not_exists_with_no_data", func(t *testing.T) {
		stmt, err := ParseStatement(`CREATE MATERIALIZED VIEW IF NOT EXISTS mv_docs (a, b) AS SELECT id, name FROM docs WITH NO DATA`)
		if err != nil {
			t.Fatal(err)
		}
		v := stmt.CreateView
		if v == nil || !v.Materialized || !v.IfNotExists || !v.WithNoData || v.Name != "mv_docs" {
			t.Fatalf("CreateView = %+v", v)
		}
		if v.QuerySQL != "SELECT id, name FROM docs" {
			t.Fatalf("QuerySQL = %q, want without WITH NO DATA", v.QuerySQL)
		}
	})
	t.Run("create_matview_set_op_with_data", func(t *testing.T) {
		stmt, err := ParseStatement(`CREATE MATERIALIZED VIEW mv_union AS SELECT id FROM a UNION ALL SELECT id FROM b WITH DATA`)
		if err != nil {
			t.Fatal(err)
		}
		v := stmt.CreateView
		if v == nil || !v.Materialized || v.WithNoData || v.QuerySQL != "SELECT id FROM a UNION ALL SELECT id FROM b" {
			t.Fatalf("CreateView = %+v", v)
		}
	})
	t.Run("create_matview_cte_and_order_limit_with_no_data", func(t *testing.T) {
		stmt, err := ParseStatement(`CREATE MATERIALIZED VIEW mv_cte AS WITH c AS (SELECT id FROM docs) SELECT id FROM c ORDER BY id LIMIT 5 WITH NO DATA`)
		if err != nil {
			t.Fatal(err)
		}
		v := stmt.CreateView
		if v == nil || !v.Materialized || !v.WithNoData || v.QuerySQL != "WITH c AS (SELECT id FROM docs) SELECT id FROM c ORDER BY id LIMIT 5" {
			t.Fatalf("CreateView = %+v", v)
		}
	})
	t.Run("refresh_matview", func(t *testing.T) {
		stmt, err := ParseStatement(`REFRESH MATERIALIZED VIEW CONCURRENTLY mv_docs WITH NO DATA`)
		if err != nil {
			t.Fatal(err)
		}
		if stmt.Kind != KindRefreshMaterializedView || stmt.RefreshMaterializedView == nil {
			t.Fatalf("stmt = %#v", stmt)
		}
		r := stmt.RefreshMaterializedView
		if r.Name != "mv_docs" || !r.Concurrently || !r.WithNoData {
			t.Fatalf("RefreshMaterializedView = %+v", *r)
		}
		if KindOf(`REFRESH MATERIALIZED VIEW mv_docs`) != KindRefreshMaterializedView {
			t.Fatalf("KindOf(REFRESH) = %v", KindOf(`REFRESH MATERIALIZED VIEW mv_docs`))
		}
	})
	t.Run("drop_matview", func(t *testing.T) {
		stmt, err := ParseStatement(`DROP MATERIALIZED VIEW IF EXISTS mv_docs RESTRICT`)
		if err != nil {
			t.Fatal(err)
		}
		if stmt.Kind != KindDropView || stmt.DropView == nil || !stmt.DropView.Materialized ||
			!stmt.DropView.IfExists || !stmt.DropView.Restrict || stmt.DropView.Name != "mv_docs" {
			t.Fatalf("DropView = %+v", stmt.DropView)
		}
	})
	t.Run("analyze", func(t *testing.T) {
		for _, tc := range []struct {
			src   string
			table string
			cols  []string
		}{
			{`ANALYZE`, "", nil},
			{`ANALYSE;`, "", nil},
			{`ANALYZE docs`, "docs", nil},
			{`ANALYSE "my docs"`, "my docs", nil},
			{`ANALYZE docs (id)`, "docs", []string{"id"}},
			{`ANALYZE docs (id, score, "full name");`, "docs", []string{"id", "score", "full name"}},
			{`ANALYSE "my docs" (c1, c2)`, "my docs", []string{"c1", "c2"}},
		} {
			stmt, err := ParseStatement(tc.src)
			if err != nil {
				t.Fatalf("%q: %v", tc.src, err)
			}
			if stmt.Kind != KindAnalyze || stmt.AnalyzeStmt == nil || stmt.AnalyzeStmt.Table != tc.table {
				t.Fatalf("%q: stmt = %#v", tc.src, stmt)
			}
			if len(stmt.AnalyzeStmt.Columns) != len(tc.cols) {
				t.Fatalf("%q: cols = %v, want %v", tc.src, stmt.AnalyzeStmt.Columns, tc.cols)
			}
			for i := range tc.cols {
				if stmt.AnalyzeStmt.Columns[i] != tc.cols[i] {
					t.Fatalf("%q: col[%d] = %q, want %q", tc.src, i, stmt.AnalyzeStmt.Columns[i], tc.cols[i])
				}
			}
			if KindOf(tc.src) != KindAnalyze {
				t.Fatalf("KindOf(%q) = %v, want KindAnalyze", tc.src, KindOf(tc.src))
			}
			if stmt.ReturnsRows() || stmt.Params() != 0 {
				t.Fatalf("%q: unexpected ReturnsRows/Params", tc.src)
			}
		}
		for _, bad := range []string{
			`ANALYZE docs ()`,
			`ANALYZE docs (id,)`,
			`ANALYZE (id)`,
		} {
			if _, err := ParseStatement(bad); err == nil {
				t.Fatalf("%q: expected parse error, got nil", bad)
			}
		}
	})
}

func TestViewGrammarRefusesAmbiguousOrUnboundedNames(t *testing.T) {
	tests := []struct {
		source string
		want   string
	}{
		{"CREATE VIEW AS SELECT id FROM docs", "view name"},
		{"CREATE VIEW public.latest AS SELECT id FROM docs", "qualified"},
		{"CREATE VIEW latest () AS SELECT id FROM docs", "may not be empty"},
		{"CREATE VIEW latest (id, id) AS SELECT id FROM docs", "declared twice"},
		{"DROP VIEW public.latest", "qualified"},
		{"DROP VIEW IF latest", "EXISTS"},
	}
	for _, test := range tests {
		t.Run(test.source, func(t *testing.T) {
			_, err := ParseStatement(test.source)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}
}
