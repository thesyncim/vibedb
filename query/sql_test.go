package query

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
)

// Given a battery of SQL statements paired with the builder query each is meant
// to denote, when both run over a set of corpora, then their column-oriented
// Results are identical — SQL and builder syntax lower to one typed plan.
//
// Given null-bearing documents and a battery of predicates whose reading
// differs between SQL's three-valued logic and this engine's two-valued
// comparison, when a lowered statement runs, then it keeps exactly the rows an
// independent Kleene evaluator over encoding/json values keeps. That second
// differential is the one that matters: the whole point of the lowering is that
// "WHERE NOT (x = 1)" drops a null x, and nothing but a reference that
// implements UNKNOWN separately can show that it does.

// sqlCorpora returns the corpora the SQL differential runs every pair over;
// between them they carry every field, nesting, array, and container the
// battery names.
func sqlCorpora(t *testing.T) []*store.Segment {
	t.Helper()
	return []*store.Segment{
		mustSegment(t,
			`{"a":1,"b":2,"c":3,"active":true}`,
			`{"a":2,"b":1,"active":false}`,
			`{"a":1,"b":5,"c":1}`,
			`{"a":null,"b":2,"c":9}`,
			`{"b":7}`,
			`{"a":2,"b":2,"c":2}`,
		),
		mustSegment(t,
			`{"user":{"name":"amy"},"xs":[10,20,30],"tags":["a","b","c"],"m":{"x":1}}`,
			`{"user":{"name":"bob"},"xs":[40,50],"tags":["a"],"m":{"x":2}}`,
			`{"tags":["x"],"n":9007199254740993,"p":1.5}`,
			`{"n":9007199254740992,"p":2.5,"tags":["a","b"]}`,
			`{"user":{"name":"amy"},"m":{"x":1,"y":9}}`,
		),
	}
}

// resultKey renders a Result to a canonical string for equality: two Results
// with the same headers, row count, and per-cell kind and JSON bytes are equal.
// Both sides run the same executor, so a projected or computed cell that agrees
// on value agrees byte for byte.
func resultKey(r Result) string {
	var b strings.Builder
	for _, c := range r.Columns {
		b.WriteByte('|')
		b.WriteString(c.Header)
	}
	b.WriteByte('\n')
	for row := 0; row < r.RowCount; row++ {
		for _, c := range r.Columns {
			cell := c.Cells[row]
			fmt.Fprintf(&b, "%d:%s|", cell.Kind(), cell.JSON())
		}
		b.WriteByte('\n')
	}
	return b.String()
}

// cursorKey renders the rows a Statement's cursor yields, which is the Result
// after HAVING, OFFSET, and a cursor-applied LIMIT. It deliberately reads
// through Cursor.Cell rather than the Result, so a hidden HAVING column would
// show up as a difference rather than being quietly skipped by the comparison.
func (s *Statement) cursorKey(c Cursor) string {
	var b strings.Builder
	for _, name := range s.Columns() {
		b.WriteByte('|')
		b.WriteString(name)
	}
	b.WriteByte('\n')
	for c.Next() {
		for i := range s.Columns() {
			cell := c.Cell(i)
			fmt.Fprintf(&b, "%d:%s|", cell.Kind(), cell.JSON())
		}
		b.WriteByte('\n')
	}
	return b.String()
}

func runStatement(t testing.TB, s *Statement, src Source, args ...any) string {
	t.Helper()
	var e Exec
	cursor, err := s.RunInto(&e, src, args)
	if err != nil {
		t.Fatalf("RunInto(%q): %v", s.SQL(), err)
	}
	return s.cursorKey(cursor)
}

// TestSQLMatchesBuilder is the lowering differential: a prepared statement must
// return exactly what the builder query it denotes returns.
func TestSQLMatchesBuilder(t *testing.T) {
	cases := []struct {
		sql     string
		builder *Query
	}{
		{`SELECT a FROM t`, Select(Path("a"))},
		{`SELECT a, b, c FROM t`, Select(Path("a"), Path("b"), Path("c"))},
		{`SELECT * FROM t`, Select(Path(""))},
		{`SELECT COUNT(*) FROM t`, Select(Count())},
		{`SELECT COUNT(a), SUM(b), AVG(b), MIN(c), MAX(c) FROM t`,
			Select(Count("a"), Sum("b"), Avg("b"), Min("c"), Max("c"))},
		{`SELECT a FROM t WHERE a = 1`, Select(Path("a")).Where(Cmp("a", Eq, 1))},
		{`SELECT a FROM t WHERE a <> 1`, Select(Path("a")).Where(Cmp("a", Ne, 1))},
		{`SELECT a FROM t WHERE b >= 2 AND b <= 5`,
			Select(Path("a")).Where(And(Cmp("b", Ge, 2), Cmp("b", Le, 5)))},
		{`SELECT a FROM t WHERE b BETWEEN 2 AND 5`,
			Select(Path("a")).Where(And(Cmp("b", Ge, 2), Cmp("b", Le, 5)))},
		{`SELECT a FROM t WHERE a IN (1, 2)`, Select(Path("a")).Where(In("a", 1, 2))},
		{`SELECT a FROM t WHERE a IS NULL`, Select(Path("a")).Where(IsNull("a"))},
		{`SELECT a FROM t WHERE a IS NOT NULL`, Select(Path("a")).Where(Not(IsNull("a")))},
		{`SELECT a FROM t WHERE a IS MISSING`, Select(Path("a")).Where(Not(Exists("a")))},
		{`SELECT a FROM t WHERE a IS NOT MISSING`, Select(Path("a")).Where(Exists("a"))},
		{`SELECT a FROM t WHERE a LIKE 'x%'`, Select(Path("a")).Where(Like("a", "x%"))},
		{`SELECT a FROM t WHERE a ILIKE 'x%'`, Select(Path("a")).Where(ILike("a", "x%"))},
		{`SELECT a FROM t WHERE active = true OR b = 7`,
			Select(Path("a")).Where(Or(Cmp("active", Eq, true), Cmp("b", Eq, 7)))},
		{`SELECT b FROM t WHERE a = 1 AND b = 2`,
			Select(Path("b")).Where(And(Cmp("a", Eq, 1), Cmp("b", Eq, 2)))},
		{`SELECT a FROM t ORDER BY a`, Select(Path("a")).OrderBy("a", Asc)},
		{`SELECT a FROM t ORDER BY a DESC, b ASC`,
			Select(Path("a")).OrderBy("a", Desc).OrderBy("b", Asc)},
		{`SELECT a FROM t ORDER BY a LIMIT 3`,
			Select(Path("a")).OrderBy("a", Asc).Limit(3)},
		{`SELECT a, COUNT(*) FROM t GROUP BY a`,
			Select(Path("a"), Count()).GroupBy("a")},
		{`SELECT a, SUM(b) FROM t GROUP BY a ORDER BY a DESC`,
			Select(Path("a"), Sum("b")).GroupBy("a").OrderBy("a", Desc)},
		{`SELECT user.name FROM t`, Select(Path("user.name"))},
		{`SELECT xs[1] FROM t`, Select(Path("/xs/1"))},
		{`SELECT m FROM t WHERE m @> {"x":1}`,
			Select(Path("m")).Where(Contains("m", `{"x":1}`))},
		{`SELECT n FROM t WHERE n = 9007199254740993`,
			Select(Path("n")).Where(Cmp("n", Eq, Number("9007199254740993")))},
		{`SELECT p FROM t WHERE p > 1.5`, Select(Path("p")).Where(Cmp("p", Gt, 1.5))},
		{`SELECT tags FROM t WHERE tags @> ["a"]`,
			Select(Path("tags")).Where(Contains("tags", `["a"]`))},
	}
	corpora := sqlCorpora(t)
	for _, tc := range cases {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
		}
		for i, set := range corpora {
			want, err := tc.builder.Run(FromSegment(set))
			if err != nil {
				t.Fatalf("builder for %q on corpus %d: %v", tc.sql, i, err)
			}
			got := runStatement(t, stmt, FromSegment(set))
			// The builder's headers are its own path spellings; the statement's
			// are the SQL ones. Compare rows, which is what the caller reads.
			if gotRows, wantRows := rowsOf(got), rowsOf(resultKey(want)); gotRows != wantRows {
				t.Fatalf("%q on corpus %d:\n got %s\nwant %s", tc.sql, i, gotRows, wantRows)
			}
		}
	}
}

// rowsOf drops the header line from a rendered result, leaving the rows two
// front ends must agree on even when they name their columns differently.
func rowsOf(key string) string {
	if i := strings.IndexByte(key, '\n'); i >= 0 {
		return key[i+1:]
	}
	return key
}

// --- three-valued logic ----------------------------------------------------

// nullPool is the null-bearing document domain the three-valued differential
// runs over. It is docPool — the pool the exhaustive query differential already
// uses, which carries explicit nulls, absent fields, duplicate keys, and a
// non-object root — plus the shapes that only matter once NOT is involved: a
// field that is null in one document and present in another, and a field no
// document has at all.
var nullPool = func() [][]byte {
	pool := make([][]byte, 0, len(docPool)+4)
	pool = append(pool, docPool...)
	return append(pool,
		[]byte(`{"a":null}`),
		[]byte(`{"a":1,"b":null}`),
		[]byte(`{"b":null,"c":null}`),
		[]byte(`{"a":"1"}`), // a string that a numeric comparison must not match
	)
}()

// sqlPredicates is the battery the three-valued differential evaluates. Every
// entry either contains a negation or is a shape whose negation appears
// elsewhere, because a positive predicate is where the two dialects already
// agreed and proves nothing.
var sqlPredicates = []string{
	`a = 1`,
	`NOT (a = 1)`,
	`NOT (a <> 1)`,
	`NOT (a < 2)`,
	`NOT (a >= 2)`,
	`NOT (a = 'x')`,
	`NOT (a = true)`,
	`a IN (1, 2)`,
	`a NOT IN (1, 2)`,
	`NOT (a IN (1, 2))`,
	`a BETWEEN 1 AND 2`,
	`a NOT BETWEEN 1 AND 2`,
	`NOT (a BETWEEN 1 AND 2)`,
	`a IS NULL`,
	`a IS NOT NULL`,
	`NOT (a IS NULL)`,
	`a IS MISSING`,
	`a IS NOT MISSING`,
	`NOT (a IS MISSING)`,
	`NOT (a = 1) AND NOT (b = 1)`,
	`NOT (a = 1) OR NOT (b = 1)`,
	`NOT (a = 1 AND b = 1)`,
	`NOT (a = 1 OR b = 1)`,
	`NOT (NOT (a = 1))`,
	`NOT (a = 1 AND NOT (b = 2))`,
	`a = 1 OR NOT (b = 1)`,
	`NOT (a IS NULL AND b = 1)`,
	`NOT (a IS NOT NULL OR b = 2)`,
	`NOT (c = 0)`,
	`NOT (a @> 1)`,
	`a @> 1`,
	`a IS NOT MISSING AND NOT (a = 1)`,
	`NOT (a = ?)`,
	`a NOT IN (1, ?)`,
	`NOT (a BETWEEN ? AND 2)`,
}

// TestSQLThreeValuedLogicMatchesKleene is the divergence-one differential.
//
// The reference is deliberately independent of the lowering it checks: it walks
// the parsed SQL tree, resolves paths against encoding/json values, compares
// numbers with math/big through refCompare, and implements Kleene's tables
// directly with an explicit UNKNOWN. The engine, meanwhile, evaluates a
// two-valued compiled predicate. Agreement over a null-bearing corpus is
// therefore evidence that the T/F recursion in sqllower.go is Kleene and not
// merely plausible.
func TestSQLThreeValuedLogicMatchesKleene(t *testing.T) {
	segments, docsets := nullSegments(t)
	args := []any{int64(1)}
	checked := 0
	for _, predicate := range sqlPredicates {
		src := `SELECT a, b, c FROM t WHERE ` + predicate
		stmt, err := PrepareStatement(src)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", src, err)
		}
		tree, err := sqlast.Parse(src)
		if err != nil {
			t.Fatalf("reference parse(%q): %v", src, err)
		}
		bound := args[:stmt.NumParams()]
		for i, set := range segments {
			got := runStatement(t, stmt, FromSegment(set), bound...)
			want, refErr := kleeneReference(tree, docsets[i], bound)
			if refErr != nil {
				t.Fatalf("reference WHERE %s: %v", predicate, refErr)
			}
			if got != want {
				t.Fatalf("WHERE %s over corpus %d:\n got %s\nwant %s",
					predicate, i, got, want)
			}
			checked++
		}
	}
	t.Logf("checked %d (predicate x corpus) pairs over %d documents",
		checked, len(nullPool))
}

// TestSQLThreeValuedLogicWithNullArguments checks the shape a literal cannot
// express: the parser refuses "x = NULL" precisely because its reading is
// ambiguous, so a placeholder bound to nil is the only way a NULL comparison
// reaches the lowering, and it must behave as SQL's does — never TRUE, never
// FALSE, and therefore never kept by WHERE nor by the negation of WHERE.
func TestSQLThreeValuedLogicWithNullArguments(t *testing.T) {
	segments, docsets := nullSegments(t)
	for _, predicate := range []string{
		`a = ?`,
		`NOT (a = ?)`,
		`a IN (1, ?)`,
		`a NOT IN (1, ?)`,
		`a BETWEEN ? AND 2`,
		`NOT (a BETWEEN ? AND 2)`,
		`a = ? OR b = 1`,
		`a = ? AND b = 1`,
		`NOT (a = ? OR b = 1)`,
		`NOT (a = ? AND b = 1)`,
	} {
		src := `SELECT a, b, c FROM t WHERE ` + predicate
		stmt, err := PrepareStatement(src)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", src, err)
		}
		tree, err := sqlast.Parse(src)
		if err != nil {
			t.Fatalf("reference parse(%q): %v", src, err)
		}
		bound := []any{nil}
		for i, set := range segments {
			got := runStatement(t, stmt, FromSegment(set), bound...)
			want, refErr := kleeneReference(tree, docsets[i], bound)
			if refErr != nil {
				t.Fatalf("reference WHERE %s: %v", predicate, refErr)
			}
			if got != want {
				t.Fatalf("WHERE %s (NULL argument) over corpus %d:\n got %s\nwant %s",
					predicate, i, got, want)
			}
		}
	}
}

// nullSegments builds the null-bearing corpora in every storage mode, paired
// with the decoded documents the reference reads.
func nullSegments(t *testing.T) ([]*store.Segment, [][]any) {
	t.Helper()
	var segments []*store.Segment
	var docsets [][]any
	for _, mode := range storageModes {
		segments = append(segments, buildSegment(t, nullPool, mode))
		docs := make([]any, 0, len(nullPool))
		for _, raw := range nullPool {
			dec := json.NewDecoder(strings.NewReader(string(raw)))
			dec.UseNumber()
			var v any
			if err := dec.Decode(&v); err != nil {
				t.Fatalf("reference decode %s: %v", raw, err)
			}
			docs = append(docs, v)
		}
		docsets = append(docsets, docs)
	}
	return segments, docsets
}

// kleeneReference renders the rows "SELECT a, b, c WHERE <e>" must produce,
// evaluating the filter with an explicit UNKNOWN.
func kleeneReference(tree *sqlast.SelectStmt, docs []any, args []any) (string, error) {
	var b strings.Builder
	for i := range tree.Columns {
		b.WriteByte('|')
		b.WriteString(tree.Columns[i].Path.Spec())
	}
	b.WriteByte('\n')
	for _, doc := range docs {
		truth, err := refTri(tree.Where, doc, args)
		if err != nil {
			return "", err
		}
		if truth != triTrue {
			continue
		}
		for i := range tree.Columns {
			cell := refCellFromScalar(refClassify(refResolve(tree.Columns[i].Path.Spec(), doc)))
			fmt.Fprintf(&b, "%d:%s|", cell.kind, refCellJSON(cell))
		}
		b.WriteByte('\n')
	}
	return b.String(), nil
}

// refCellJSON renders a reference cell the way Cell.JSON renders the engine's.
func refCellJSON(c refCell) string {
	switch c.kind {
	case TypeNull:
		return "null"
	case TypeBool:
		if c.b {
			return "true"
		}
		return "false"
	case TypeNumber:
		return c.num
	case TypeString:
		raw, _ := json.Marshal(c.s)
		return string(raw)
	default:
		return string(c.raw)
	}
}

// refTri is the independent Kleene evaluator. It shares nothing with the
// lowering under test but the parsed tree: paths resolve through refResolve,
// values classify through refClassify, and numbers compare through refCompare's
// math/big rational order.
func refTri(e *sqlast.Expr, doc any, args []any) (tri, error) {
	switch e.Kind {
	case sqlast.ExprAnd:
		out := triTrue
		for _, kid := range e.Kids {
			value, err := refTri(kid, doc, args)
			if err != nil {
				return triFalse, err
			}
			switch value {
			case triFalse:
				return triFalse, nil
			case triUnknown:
				out = triUnknown
			}
		}
		return out, nil
	case sqlast.ExprOr:
		out := triFalse
		for _, kid := range e.Kids {
			value, err := refTri(kid, doc, args)
			if err != nil {
				return triFalse, err
			}
			switch value {
			case triTrue:
				return triTrue, nil
			case triUnknown:
				out = triUnknown
			}
		}
		return out, nil
	case sqlast.ExprNot:
		value, err := refTri(e.Kids[0], doc, args)
		return notTri(value), err
	}
	return refLeafTri(e, [2]any{doc, nil}, false, args)
}

func refLeafTri(e *sqlast.Expr, docs [2]any, joined bool, args []any) (tri, error) {
	resolve := func(path *sqlast.PathExpr) (any, bool) {
		doc := docs[0]
		if joined && path.Source == 1 {
			doc = docs[1]
		}
		return refResolve(path.Spec(), doc)
	}
	value, present := resolve(e.Path)
	cell := refClassify(value, present)
	var out tri
	switch e.Kind {
	case sqlast.ExprIsNull:
		out = boolTri(cell.kind == kindNull)
	case sqlast.ExprIsMissing:
		// The engine's existence test, defined over every document and so
		// never UNKNOWN. It is the dialect's answer to SQL having no absent
		// column at all.
		out = boolTri(!present)
	case sqlast.ExprContains:
		out = refContainsTri(cell, e.Value.Text)
	case sqlast.ExprCompare:
		if e.RightPath != nil {
			rightValue, rightPresent := resolve(e.RightPath)
			right := refClassify(rightValue, rightPresent)
			if cell.kind == kindNull || right.kind == kindNull {
				out = triUnknown
			} else if cell.kind != right.kind || cell.kind == kindContainer {
				return triFalse, fmt.Errorf(
					"reference: operator does not exist for kinds %d %s %d",
					cell.kind, e.Op.String(), right.kind,
				)
			} else {
				out = boolTri(acceptSign(refCompare(cell, right), Op(e.Op)))
			}
		} else {
			out = refCompareTri(cell, e.Op, e.Value, args)
		}
	case sqlast.ExprBetween:
		out = andTri(
			refCompareTri(cell, sqlast.OpGe, e.List[0], args),
			refCompareTri(cell, sqlast.OpLe, e.List[1], args))
	default: // sqlast.ExprIn
		out = refInTri(cell, e.List, args)
	}
	if e.Negated {
		return notTri(out), nil
	}
	return out, nil
}

func refCompareTri(cell refScalar, op sqlast.CmpOp, o sqlast.Operand, args []any) tri {
	lit, known := refOperand(o, args)
	if !known || cell.kind == kindNull {
		return triUnknown
	}
	return boolTri(acceptSign(refCompare(cell, lit), Op(op)))
}

func refInTri(cell refScalar, list []sqlast.Operand, args []any) tri {
	if cell.kind == kindNull {
		return triUnknown
	}
	unknown := false
	for _, o := range list {
		lit, known := refOperand(o, args)
		if !known {
			unknown = true
			continue
		}
		if refCompare(cell, lit) == 0 {
			return triTrue
		}
	}
	if unknown {
		return triUnknown
	}
	return triFalse
}

// refContainsTri answers '@>' for the scalar needles the battery uses. It is
// NULL for a null or absent haystack; any other contains a scalar needle
// exactly when it equals it.
func refContainsTri(cell refScalar, needle string) tri {
	if cell.kind == kindNull {
		return triUnknown
	}
	var v any
	dec := json.NewDecoder(strings.NewReader(needle))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return triFalse
	}
	return boolTri(refCompare(cell, refClassify(v, true)) == 0)
}

// refOperand resolves one operand to a reference scalar, reporting known=false
// for SQL NULL.
func refOperand(o sqlast.Operand, args []any) (refScalar, bool) {
	switch o.Kind {
	case sqlast.OperandString:
		return refScalar{kind: kindString, present: true, s: o.Text}, true
	case sqlast.OperandNumber:
		return refScalar{kind: kindNumber, present: true, num: o.Text}, true
	case sqlast.OperandBool:
		return refScalar{kind: kindBool, present: true, b: o.Bool}, true
	default: // sqlast.OperandParam
		switch v := args[o.Ordinal].(type) {
		case nil:
			return refScalar{}, false
		case bool:
			return refScalar{kind: kindBool, present: true, b: v}, true
		case int64:
			return refScalar{kind: kindNumber, present: true, num: fmt.Sprint(v)}, true
		case string:
			return refScalar{kind: kindString, present: true, s: v}, true
		default:
			panic(fmt.Sprintf("reference: unbound operand %T", v))
		}
	}
}
