package sql

import (
	"errors"
	"strings"
	"testing"
)

func TestDerivedTableAliasFormsProduceExplicitRelationAST(t *testing.T) {
	for _, tc := range []struct {
		name  string
		src   string
		alias string
	}{
		{
			name:  "AS alias",
			src:   `SELECT d.id FROM (SELECT id FROM docs) AS d`,
			alias: "d",
		},
		{
			name:  "bare alias",
			src:   `SELECT derived.id FROM (SELECT id FROM docs) derived`,
			alias: "derived",
		},
		{
			name:  "quoted alias",
			src:   `SELECT "derived rows".id FROM (SELECT id FROM docs) AS "derived rows"`,
			alias: "derived rows",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := Parse(tc.src)
			if err != nil {
				t.Fatal(err)
			}
			if len(stmt.From) != 1 {
				t.Fatalf("FROM entries = %d, want 1", len(stmt.From))
			}
			ref := &stmt.From[0]
			if ref.Kind != RelationDerived || ref.Name != "" || ref.Query == nil {
				t.Fatalf("derived relation payload = %+v", ref)
			}
			if ref.Alias != tc.alias || !ref.HasAlias {
				t.Fatalf("derived alias = %q/%v, want %q/true", ref.Alias, ref.HasAlias, tc.alias)
			}
			if ref.Join != JoinNone || ref.On != nil {
				t.Fatalf("sole derived relation carries join state: %+v", ref)
			}
			if ref.Query.ParamBase != 0 || ref.Query.Params != 0 {
				t.Fatalf("nested placeholder range = base %d, count %d", ref.Query.ParamBase, ref.Query.Params)
			}
			if stmt.Columns[0].Path.Source != 0 || stmt.Columns[0].Path.Spec() != "id" {
				t.Fatalf("outer projection did not resolve against derived alias: %+v", stmt.Columns[0].Path)
			}
			want := "select path(0:id) from derived(select path(0:id) from docs)/" + tc.alias
			if got := dumpStmt(stmt); got != want {
				t.Fatalf("AST dump:\n got %s\nwant %s", got, want)
			}
		})
	}
}

func TestNestedDerivedTablesPreservePositionsAndPlaceholderRanges(t *testing.T) {
	const src = `SELECT d.id FROM (
		SELECT innerq.id FROM (
			SELECT b.id FROM base AS b WHERE b.flag = ?
		) innerq
		WHERE innerq.keep = ? AND innerq.id IN (
			SELECT p.id FROM permitted AS p WHERE p.tag = ?
		)
	) AS d WHERE d.id = ? LIMIT ?`
	stmt, err := Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	if stmt.Params != 5 {
		t.Fatalf("outer Params = %d, want 5", stmt.Params)
	}
	outerRef := &stmt.From[0]
	if outerRef.Pos != strings.Index(src, "(") {
		t.Fatalf("outer relation Pos = %d, want %d", outerRef.Pos, strings.Index(src, "("))
	}
	middle := outerRef.Query
	if middle == nil || middle.ParamBase != 0 || middle.Params != 3 {
		t.Fatalf("middle query placeholder range = %+v", middle)
	}
	if middle.Columns[0].Pos != strings.Index(src, "innerq.id") {
		t.Fatalf("middle projection Pos = %d", middle.Columns[0].Pos)
	}
	innerRef := &middle.From[0]
	wantInnerRefPos := strings.Index(src[strings.Index(src, "(")+1:], "(") + strings.Index(src, "(") + 1
	if innerRef.Pos != wantInnerRefPos {
		t.Fatalf("inner relation Pos = %d, want %d", innerRef.Pos, wantInnerRefPos)
	}
	inner := innerRef.Query
	if inner == nil || inner.ParamBase != 0 || inner.Params != 1 {
		t.Fatalf("inner query placeholder range = %+v", inner)
	}
	if inner.Columns[0].Pos != strings.Index(src, "b.id") ||
		inner.From[0].Pos != strings.Index(src, "base AS b") {
		t.Fatalf("inner absolute positions = column %d, source %d", inner.Columns[0].Pos, inner.From[0].Pos)
	}

	questionMarks := positionsOf(src, '?')
	assertParam := func(name string, operand Operand, ordinal, pos int) {
		t.Helper()
		if operand.Kind != OperandParam || operand.Ordinal != ordinal || operand.Pos != pos {
			t.Fatalf("%s = kind %d ordinal %d pos %d, want parameter %d at %d",
				name, operand.Kind, operand.Ordinal, operand.Pos, ordinal, pos)
		}
	}
	assertParam("inner WHERE", inner.Where.Value, 0, questionMarks[0])
	assertParam("middle WHERE", middle.Where.Kids[0].Value, 1, questionMarks[1])
	predicateSubquery := middle.Where.Kids[1].Subquery
	if predicateSubquery == nil || predicateSubquery.ParamBase != 2 || predicateSubquery.Params != 1 {
		t.Fatalf("predicate subquery placeholder range = %+v", predicateSubquery)
	}
	assertParam("predicate subquery WHERE", predicateSubquery.Where.Value, 0, questionMarks[2])
	assertParam("outer WHERE", stmt.Where.Value, 3, questionMarks[3])
	assertParam("outer LIMIT", *stmt.Limit, 4, questionMarks[4])
	if stmt.Where.Path.Pos != strings.LastIndex(src, "d.id") {
		t.Fatalf("outer WHERE path Pos = %d, want %d", stmt.Where.Path.Pos, strings.LastIndex(src, "d.id"))
	}
}

func TestDerivedTableSyntaxErrorsArePrecise(t *testing.T) {
	runRejections(t, []rejection{
		{
			name: "empty body", src: `SELECT * FROM () AS d`, pos: 15,
			want: "expected SELECT, WITH or VALUES in a derived table",
		},
		{
			name: "non SELECT body", src: `SELECT * FROM (docs) AS d`, pos: 15,
			want: "expected SELECT, WITH or VALUES in a derived table",
		},
		{
			name: "missing alias", src: `SELECT * FROM (SELECT * FROM docs)`, pos: 34,
			want: "requires a non-empty alias",
		},
		{
			name: "missing alias before WHERE", src: `SELECT * FROM (SELECT * FROM docs) WHERE x = 1`, pos: 35,
			want: "requires a non-empty alias",
		},
		{
			name: "AS without alias", src: `SELECT * FROM (SELECT * FROM docs) AS`, pos: 37,
			want: "expected an alias after AS",
		},
		{
			name: "empty quoted alias", src: `SELECT * FROM (SELECT * FROM docs) AS ""`, pos: 38,
			want: "alias may not be empty",
		},
		{
			name: "unterminated body", src: `SELECT * FROM (SELECT * FROM docs`, pos: 33,
			want: "unterminated subquery",
		},
		{
			name: "extra body parenthesis", src: `SELECT * FROM (SELECT * FROM docs)) AS d`, pos: 34,
			want: "requires a non-empty alias",
		},
		{
			name: "double opening parenthesis", src: `SELECT * FROM ((SELECT * FROM docs)) AS d`, pos: 15,
			want: "expected SELECT, WITH or VALUES in a derived table",
		},
	})
}

func TestDerivedJoinAndLateralRefusalsStayTyped(t *testing.T) {
	for _, tc := range []struct {
		name string
		src  string
		pos  int
		want string
	}{
		{
			name: "leading lateral",
			src:  `SELECT d.id FROM LATERAL (SELECT id FROM docs) d`,
			pos:  17,
			want: "leading LATERAL item has no preceding",
		},
		{
			name: "nested lateral keeps absolute position",
			src:  `SELECT d.id FROM (SELECT x.id FROM LATERAL (SELECT id FROM docs) x) d`,
			pos:  35,
			want: "leading LATERAL item has no preceding",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.src)
			var unsupported *FeatureNotSupportedError
			if !errors.As(err, &unsupported) {
				t.Fatalf("Parse error = %T %v, want *FeatureNotSupportedError", err, err)
			}
			if unsupported.Pos != tc.pos || !strings.Contains(unsupported.Msg, tc.want) {
				t.Fatalf("typed refusal = offset %d, %q; want %d containing %q",
					unsupported.Pos, unsupported.Msg, tc.pos, tc.want)
			}
			var parse *ParseError
			if !errors.As(err, &parse) || parse.Pos != tc.pos {
				t.Fatalf("typed refusal lost ParseError at %d: %+v", tc.pos, parse)
			}
		})
	}
}

func TestDerivedRelationsAreValidJoinOperands(t *testing.T) {
	for _, src := range []string{
		`SELECT d.id FROM (SELECT id FROM docs) d JOIN other o ON d.id = o.id`,
		`SELECT d.id FROM docs JOIN (SELECT id FROM other) d ON docs.id = d.id`,
	} {
		stmt, err := Parse(src)
		if err != nil {
			t.Fatalf("Parse(%q): %v", src, err)
		}
		found := false
		for i := range stmt.From {
			found = found || stmt.From[i].Kind == RelationDerived
		}
		if !found {
			t.Fatalf("Parse(%q) lost its derived operand", src)
		}
	}
}

func TestDerivedTableColumnAliasListsStayTyped(t *testing.T) {
	for _, test := range []struct {
		src    string
		marker string
	}{
		{
			src:    `SELECT d.id FROM (SELECT id FROM docs) AS d(id)`,
			marker: `(id)`,
		},
		{
			src: `SELECT outer_d.id FROM (` +
				`SELECT inner_d.id FROM (SELECT id FROM docs) inner_d(id)` +
				`) outer_d`,
			marker: `(id)`,
		},
		{
			src:    `SELECT d.id FROM (SELECT id FROM docs) AS d("renamed", order)`,
			marker: `("renamed"`,
		},
	} {
		t.Run(test.src, func(t *testing.T) {
			_, err := Parse(test.src)
			var unsupported *FeatureNotSupportedError
			if !errors.As(err, &unsupported) {
				t.Fatalf("Parse error = %T %v, want *FeatureNotSupportedError", err, err)
			}
			wantPos := strings.Index(test.src, test.marker)
			if unsupported.Pos != wantPos ||
				!strings.Contains(unsupported.Msg, "column alias lists") {
				t.Fatalf("typed refusal = offset %d, %q; want %d naming column alias lists",
					unsupported.Pos, unsupported.Msg, wantPos)
			}
		})
	}
}

func TestMalformedDerivedTableColumnAliasListsRemainSyntaxErrors(t *testing.T) {
	for _, test := range []struct {
		src     string
		marker  string
		message string
	}{
		{
			src:     `SELECT d.id FROM (SELECT id FROM docs) AS d()`,
			marker:  `)`,
			message: "expected a column name",
		},
		{
			src:     `SELECT d.id FROM (SELECT id FROM docs) AS d(id,)`,
			marker:  `)`,
			message: "expected a column name",
		},
		{
			src:     `SELECT d.id FROM (SELECT id FROM docs) AS d(id name)`,
			marker:  `name`,
			message: "expected ',' or ')'",
		},
		{
			src:     `SELECT d.id FROM (SELECT id FROM docs) AS d("")`,
			marker:  `""`,
			message: "may not be empty",
		},
	} {
		t.Run(test.src, func(t *testing.T) {
			_, err := Parse(test.src)
			var unsupported *FeatureNotSupportedError
			if errors.As(err, &unsupported) {
				t.Fatalf("malformed alias list was classified as supported grammar: %v", err)
			}
			var parse *ParseError
			wantPos := strings.LastIndex(test.src, test.marker)
			if !errors.As(err, &parse) || parse.Pos != wantPos ||
				!strings.Contains(parse.Msg, test.message) {
				t.Fatalf("Parse error = %T %v, want offset %d containing %q",
					err, err, wantPos, test.message)
			}
		})
	}
}

func TestDerivedTableNestingBound(t *testing.T) {
	build := func(depth int) string {
		return strings.Repeat(`SELECT * FROM (`, depth) +
			`SELECT * FROM base` + strings.Repeat(`) AS d`, depth)
	}
	if _, err := Parse(build(maxSubqueryDepth)); err != nil {
		t.Fatalf("Parse(at nesting bound) = %v", err)
	}
	_, err := Parse(build(maxSubqueryDepth + 1))
	var parse *ParseError
	if !errors.As(err, &parse) || !strings.Contains(parse.Msg, "subqueries nest deeper") {
		t.Fatalf("Parse(over nesting bound) = %T %v, want positioned depth rejection", err, err)
	}
}

func positionsOf(src string, needle byte) []int {
	positions := make([]int, 0, strings.Count(src, string(needle)))
	for i := 0; i < len(src); i++ {
		if src[i] == needle {
			positions = append(positions, i)
		}
	}
	return positions
}

func TestValuesDerivedTableColumns(t *testing.T) {
	var parser Parser
	var stmt Statement
	for _, tc := range []struct{ list, left, right string }{
		{"(i,j)", "i", "j"},
		{`("a/b")`, "a/b", "column2"},
		{"", "column1", "column2"},
	} {
		src := "SELECT v.* FROM (VALUES(?,20),(2,?)) AS v" + tc.list
		if err := parser.ParseStatement(&stmt, src); err != nil {
			t.Fatal(src, err)
		}
		child := stmt.Select.From[0].Query
		if child.Params != 2 || len(child.Columns) != 2 || child.Columns[0].Alias != tc.left || child.Columns[1].Alias != tc.right || child.Set.Outputs[0].Name != tc.left || child.Set.Outputs[1].Name != tc.right {
			t.Fatalf("%s: %+v", src, child)
		}
	}
	for _, suffix := range []string{"(x,y,z)", "()", "(a,)", "(a b)"} {
		if err := parser.ParseStatement(&stmt, "SELECT v.* FROM (VALUES(1,2)) AS v"+suffix); err == nil {
			t.Fatalf("accepted aliases %s", suffix)
		}
	}
}
