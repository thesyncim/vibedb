package query

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
)

// --- joins -----------------------------------------------------------------

// sqlJoinDriving and sqlJoinJoined are the two tables the join
// differentials run over. Between them they carry a driving row with no
// partner, a driving row with several, a null and an absent join key on both
// sides, a null in the projected joined column, and a joined document that no
// driving row references — the shapes a fan-out expansion and a pushed-down
// filter can each get wrong in a different way.
var (
	sqlJoinDriving = []string{
		`{"a":1,"k":"x"}`,
		`{"a":2,"k":"y"}`,
		`{"a":null,"k":"x"}`,
		`{"a":4,"k":"none"}`,
		`{"a":5}`,
		`{"a":6,"k":null}`,
		`{"a":7,"k":"z"}`,
	}
	sqlJoinJoined = []string{
		`{"b":10,"fk":"x"}`,
		`{"b":null,"fk":"x"}`,
		`{"b":30,"fk":"y"}`,
		`{"b":40,"fk":"unused"}`,
		`{"b":50}`,
		`{"b":60,"fk":null}`,
		`{"fk":"z"}`,
	}
)

// sqlJoinDatabase publishes the two tables into one Database and returns
// it with the decoded documents the reference walks.
func sqlJoinDatabase(t *testing.T) (*store.Database, []any, []any) {
	t.Helper()
	db := &store.Database{}
	decode := func(name string, docs []string) []any {
		// Two documents per chunk, so the expansion crosses a chunk edge on a
		// table this small.
		collection, err := db.CreateTable(name, store.Options{ChunkDocuments: 2})
		if err != nil {
			t.Fatalf("CreateTable(%s): %v", name, err)
		}
		out := make([]any, 0, len(docs))
		for i, doc := range docs {
			if _, err := collection.Put(fmt.Appendf(nil, "%s%d", name, i), []byte(doc)); err != nil {
				t.Fatalf("Put: %v", err)
			}
			dec := json.NewDecoder(strings.NewReader(doc))
			dec.UseNumber()
			var v any
			if err := dec.Decode(&v); err != nil {
				t.Fatalf("decode %s: %v", doc, err)
			}
			out = append(out, v)
		}
		return out
	}
	return db, decode("d", sqlJoinDriving), decode("j", sqlJoinJoined)
}

// sqlJoinPredicates is the battery the join differential evaluates. Every entry
// either reads the joined table under a negation or is the positive shape
// its negation is compared against, because a null in a joined column under NOT
// is the case the pushdown is most likely to get wrong: SQL evaluates it over
// the pair, and lowering evaluates it over the joined document before the pair
// exists.
var sqlJoinPredicates = []string{
	``,
	`o.b = 10`,
	`NOT (o.b = 10)`,
	`o.b IS NULL`,
	`o.b IS NOT NULL`,
	`NOT (o.b IS NULL)`,
	`o.b IS MISSING`,
	`NOT (o.b IS MISSING)`,
	`o.b NOT IN (10, 30)`,
	`NOT (o.b IN (10, 30))`,
	`o.b NOT BETWEEN 10 AND 30`,
	`NOT (o.b BETWEEN 10 AND 30)`,
	`d.a = 1`,
	`NOT (d.a = 1)`,
	`NOT (d.a = 1) AND NOT (o.b = 10)`,
	`d.a >= 2 AND NOT (o.b = 30)`,
	`NOT (o.b = 10) AND NOT (o.b = 30)`,
	`NOT (o.b = 10 OR o.b = 30)`,
	`o.b = 10 OR NOT (o.b IS NULL)`,
	`NOT (o.b = ?)`,
	`o.b NOT IN (?, 30)`,
}

// TestSQLJoinThreeValuedLogicMatchesKleene is the join half of the
// divergence-one differential, and the check that the WHERE pushdown is sound.
//
// The reference builds every pair by nested loop and then applies the predicate
// to the pair, which is SQL's evaluation order. The lowering does the opposite:
// it moves a conjunct reading only the joined table into that clause's own
// filter, which runs before any pair exists. Agreement over a corpus carrying
// nulls and absences on both sides of the join is what makes that reordering a
// theorem rather than an optimism, and the negated leaves are there because a
// two-valued engine and a three-valued dialect disagree precisely under NOT.
func TestSQLJoinThreeValuedLogicMatchesKleene(t *testing.T) {
	db, driving, joined := sqlJoinDatabase(t)
	args := []any{int64(10)}
	checked := 0
	for _, predicate := range sqlJoinPredicates {
		src := `SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k`
		if predicate != "" {
			src += ` WHERE ` + predicate
		}
		stmt, err := PrepareStatement(src)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", src, err)
		}
		tree, err := sqlast.Parse(src)
		if err != nil {
			t.Fatalf("reference parse(%q): %v", src, err)
		}
		bound := args[:stmt.NumParams()]
		got := runStatement(t, stmt, FromDatabase(db.Snapshot(), "d"), bound...)
		want, refErr := joinKleeneReference(tree, driving, joined, bound)
		if refErr != nil {
			t.Fatalf("reference WHERE %s: %v", predicate, refErr)
		}
		if got != want {
			t.Fatalf("WHERE %s:\n got %s\nwant %s", predicate, got, want)
		}
		checked++
	}
	t.Logf("checked %d predicates over %d x %d documents",
		checked, len(sqlJoinDriving), len(sqlJoinJoined))
}

func TestSQLLeftJoinNullExtendsUnmatchedRows(t *testing.T) {
	db, driving, joined := sqlJoinDatabase(t)
	for _, predicate := range []string{"", "d.a >= 2", "d.k IS NULL"} {
		src := `SELECT d.a, o.b FROM d LEFT JOIN j o ON o.fk = d.k`
		if predicate != "" {
			src += ` WHERE ` + predicate
		}
		stmt, err := PrepareStatement(src)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", src, err)
		}
		tree, err := sqlast.Parse(src)
		if err != nil {
			t.Fatalf("reference parse(%q): %v", src, err)
		}
		got := runStatement(t, stmt, FromDatabase(db.Snapshot(), "d"))
		want, refErr := joinKleeneReference(tree, driving, joined, nil)
		if refErr != nil {
			t.Fatalf("reference WHERE %s: %v", predicate, refErr)
		}
		if got != want {
			t.Fatalf("WHERE %s:\n got %s\nwant %s", predicate, got, want)
		}
	}
}

func TestSQLLeftJoinNullableSideWhereRunsAfterExtension(t *testing.T) {
	db, driving, joined := sqlJoinDatabase(t)
	src := `SELECT d.a, o.b FROM d LEFT JOIN j o ON o.fk = d.k WHERE o.b IS NULL`
	stmt, err := PrepareStatement(src)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := sqlast.Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	got := runStatement(t, stmt, FromDatabase(db.Snapshot(), "d"))
	want, refErr := joinKleeneReference(tree, driving, joined, nil)
	if refErr != nil {
		t.Fatal(refErr)
	}
	if got != want {
		t.Fatalf("nullable-side WHERE:\n got %s\nwant %s", got, want)
	}
}

// joinKleeneReference renders the rows the statement must produce, by nested
// loop over the two decoded tables with the predicate applied to each pair
// under Kleene's tables.
func joinKleeneReference(
	tree *sqlast.SelectStmt,
	driving, joined []any,
	args []any,
) (string, error) {
	var b strings.Builder
	for i := range tree.Columns {
		b.WriteByte('|')
		// A joined column's output name is qualified by the range variable, so
		// the header line checks the alias resolution as well as the rows.
		if source := tree.Columns[i].Path.Source; source != 0 {
			b.WriteString(tree.From[source].Alias)
			b.WriteByte('.')
		}
		b.WriteString(tree.Columns[i].Path.Spec())
	}
	b.WriteByte('\n')
	// Driving ordinal, then joined ordinal: the order the engine defines, and
	// the order a nested loop produces without sorting anything.
	for _, outer := range driving {
		key := refClassify(refResolve("k", outer))
		matched := false
		for _, inner := range joined {
			partner := refClassify(refResolve("fk", inner))
			if key.kind == kindNull || partner.kind == kindNull || refCompare(key, partner) != 0 {
				continue
			}
			matched = true
			pair := [2]any{outer, inner}
			if tree.Where != nil {
				truth, err := joinRefTri(tree.Where, pair, args)
				if err != nil {
					return "", err
				}
				if truth != triTrue {
					continue
				}
			}
			for i := range tree.Columns {
				path := tree.Columns[i].Path
				cell := refCellFromScalar(
					refClassify(refResolve(path.Spec(), pair[path.Source])))
				fmt.Fprintf(&b, "%d:%s|", cell.kind, refCellJSON(cell))
			}
			b.WriteByte('\n')
		}
		if matched || tree.From[1].Join != sqlast.JoinLeft {
			continue
		}
		pair := [2]any{outer, nil}
		if tree.Where != nil {
			truth, err := joinRefTri(tree.Where, pair, args)
			if err != nil {
				return "", err
			}
			if truth != triTrue {
				continue
			}
		}
		for i := range tree.Columns {
			path := tree.Columns[i].Path
			cell := refCellFromScalar(
				refClassify(refResolve(path.Spec(), pair[path.Source])))
			fmt.Fprintf(&b, "%d:%s|", cell.kind, refCellJSON(cell))
		}
		b.WriteByte('\n')
	}
	return b.String(), nil
}

// joinRefTri is refTri over a pair: a leaf resolves against the driving or the
// joined document according to the range variable its path names, and the
// boolean tables are the same three-valued ones.
func joinRefTri(e *sqlast.Expr, pair [2]any, args []any) (tri, error) {
	switch e.Kind {
	case sqlast.ExprAnd:
		out := triTrue
		for _, kid := range e.Kids {
			value, err := joinRefTri(kid, pair, args)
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
			value, err := joinRefTri(kid, pair, args)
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
		value, err := joinRefTri(e.Kids[0], pair, args)
		return notTri(value), err
	}
	return refLeafTri(e, pair, true, args)
}

// TestSQLJoinMatchesBuilder is the join lowering differential: a prepared
// statement must return exactly what the builder query it denotes returns,
// including the argument order of JoinOn, which is driving-then-joined and the
// reverse of the order ON writes its two sides in.
func TestSQLJoinMatchesBuilder(t *testing.T) {
	db, _, _ := sqlJoinDatabase(t)
	source := FromDatabase(db.Snapshot(), "d")
	for _, tc := range []struct {
		sql     string
		builder *Query
	}{
		{`SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k`,
			Select(Path("a"), Path("o.b")).Join(JoinOn("j", "k", "fk").As("o"))},
		{`SELECT o.b, d.a FROM d JOIN j o ON d.k = o.fk`,
			Select(Path("o.b"), Path("a")).Join(JoinOn("j", "k", "fk").As("o"))},
		{`SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k WHERE o.b > 10`,
			Select(Path("a"), Path("o.b")).
				Join(JoinOn("j", "k", "fk").As("o").Where(Cmp("b", Gt, 10)))},
		{`SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k WHERE d.a >= 2 AND o.b > 10`,
			Select(Path("a"), Path("o.b")).
				Where(Cmp("a", Ge, 2)).
				Join(JoinOn("j", "k", "fk").As("o").Where(Cmp("b", Gt, 10)))},
		{`SELECT COUNT(*) FROM d JOIN j o ON o.fk = d.k`,
			Select(Count()).Join(JoinOn("j", "k", "fk").As("o"))},
		{`SELECT SUM(o.b), COUNT(o.b) FROM d JOIN j o ON o.fk = d.k`,
			Select(Sum("o.b"), Count("o.b")).Join(JoinOn("j", "k", "fk").As("o"))},
		{`SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k ORDER BY o.b DESC`,
			Select(Path("a"), Path("o.b")).
				Join(JoinOn("j", "k", "fk").As("o")).OrderBy("o.b", Desc)},
		{`SELECT d.k, SUM(o.b) FROM d JOIN j o ON o.fk = d.k GROUP BY d.k ORDER BY d.k`,
			Select(Path("k"), Sum("o.b")).
				Join(JoinOn("j", "k", "fk").As("o")).GroupBy("k").OrderBy("k", Asc)},
		{`SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k LIMIT 2`,
			Select(Path("a"), Path("o.b")).Join(JoinOn("j", "k", "fk").As("o")).Limit(2)},
	} {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
		}
		got := runStatement(t, stmt, source)
		want, err := tc.builder.Run(source)
		if err != nil {
			t.Fatalf("builder for %q: %v", tc.sql, err)
		}
		if gotRows, wantRows := rowsOf(got), rowsOf(resultKey(want)); gotRows != wantRows {
			t.Fatalf("%q:\n got %s\nwant %s", tc.sql, gotRows, wantRows)
		}
	}
}

// TestSQLJoinAliasDoesNotShadowADrivingField pins the one place SQL's name
// resolution and the engine's could disagree.
//
// Both say a declared alias wins over a field of the same name, and that
// agreement is the problem: "d.o.b" says unambiguously that o is a field of the
// driving table, but it renders as "o.b", which the engine reads as the
// joined table's b. Lowering renders such a path as a JSON Pointer, which
// the engine never treats as qualified, so the statement means what it says.
func TestSQLJoinAliasDoesNotShadowADrivingField(t *testing.T) {
	db := &store.Database{}
	driving, err := db.CreateTable("d", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := driving.Put([]byte("d0"), []byte(`{"k":"x","o":{"b":"driving"}}`)); err != nil {
		t.Fatal(err)
	}
	joined, err := db.CreateTable("j", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := joined.Put([]byte("j0"), []byte(`{"fk":"x","b":"joined"}`)); err != nil {
		t.Fatal(err)
	}
	stmt, err := PrepareStatement(
		`SELECT d.o.b, o.b FROM d JOIN j o ON o.fk = d.k`)
	if err != nil {
		t.Fatal(err)
	}
	got := runStatement(t, stmt, FromDatabase(db.Snapshot(), "d"))
	want := "|o.b|o.b\n4:\"driving\"|4:\"joined\"|\n"
	if got != want {
		t.Fatalf("got %q, want %q; a qualified driving path must not read the joined side", got, want)
	}
}

// TestSQLJoinWhereRedirectionIsOnlyForTopLevelConjuncts keeps the legacy-safe
// pushdown subset while routing mixed expressions through post-spool WHERE.
func TestSQLJoinWhereRedirectionIsOnlyForTopLevelConjuncts(t *testing.T) {
	for _, src := range []string{
		`SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k WHERE o.b = 10`,
		`SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k WHERE d.a = 1 AND o.b = 10`,
		`SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k WHERE NOT (o.b = 10) AND d.a = 1`,
		`SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k WHERE (o.b = 10 OR o.b = 30)`,
	} {
		if _, err := PrepareStatement(src); err != nil {
			t.Fatalf("%q must lower: %v", src, err)
		}
	}
	for _, src := range []string{
		`SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k WHERE d.a = 1 OR o.b = 10`,
		`SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k WHERE NOT (d.a = 1 AND o.b = 10)`,
		`SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k WHERE NOT (o.b = 10 OR d.a = 1)`,
	} {
		if _, err := PrepareStatement(src); err != nil {
			t.Fatalf("%q must lower through generalized post-join WHERE: %v", src, err)
		}
	}
}

// TestSQLJoinQuotedAliasReadsItsTable asserts a range variable whose name holds
// a path separator still names its table, not a nested field of another one.
func TestSQLJoinQuotedAliasReadsItsTable(t *testing.T) {
	db := legacySQLJoinDatabase(t,
		[]string{`{"id":"l","k":1,"o":{"x":{"b":"wrong"}}}`}, []string{`{"id":"r","k":1,"b":"right"}`}, false)
	for _, alias := range []string{`"o.x"`, `"o/x"`, `"o x"`} {
		statement, exec, err := runSQLJoin(t, db,
			`SELECT `+alias+`.b FROM left_docs d JOIN right_docs AS `+alias+` ON `+alias+`.k = d.k`)
		if err != nil {
			t.Fatalf("%s: %v", alias, err)
		}
		if cur := statement.cursor(&exec.Result); exec.Result.RowCount != 1 || !cur.Next() || cur.Cell(0).String() != `"right"` {
			t.Fatalf("%s: %d rows, want b of the joined table", alias, exec.Result.RowCount)
		}
		statement.Release()
	}
}
