package query

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// --- HAVING, OFFSET, and LIMIT ---------------------------------------------

// TestSQLHavingOffsetLimit checks the three clauses applied outside the plan.
// Each expectation is written out rather than derived, because a derivation
// would share the arithmetic it is meant to check.
func TestSQLHavingOffsetLimit(t *testing.T) {
	set := mustSegment(t,
		`{"team":"a","score":1}`,
		`{"team":"a","score":2}`,
		`{"team":"b","score":10}`,
		`{"team":"b","score":20}`,
		`{"team":"c","score":100}`,
	)
	cases := []struct {
		sql  string
		rows []string
	}{
		{`SELECT team, SUM(score) FROM t GROUP BY team ORDER BY team`,
			[]string{`"a" 3`, `"b" 30`, `"c" 100`}},
		{`SELECT team, SUM(score) FROM t GROUP BY team HAVING SUM(score) > 3 ORDER BY team`,
			[]string{`"b" 30`, `"c" 100`}},
		{`SELECT team, SUM(score) FROM t GROUP BY team HAVING SUM(score) >= 3 AND SUM(score) < 100 ORDER BY team`,
			[]string{`"a" 3`, `"b" 30`}},
		{`SELECT team, SUM(score) FROM t GROUP BY team HAVING NOT (SUM(score) > 3) ORDER BY team`,
			[]string{`"a" 3`}},
		{`SELECT team, SUM(score) FROM t GROUP BY team HAVING SUM(score) IN (3, 100) ORDER BY team`,
			[]string{`"a" 3`, `"c" 100`}},
		{`SELECT team, SUM(score) FROM t GROUP BY team HAVING SUM(score) BETWEEN 3 AND 30 ORDER BY team`,
			[]string{`"a" 3`, `"b" 30`}},
		{`SELECT team, SUM(score) FROM t GROUP BY team HAVING team <> 'a' ORDER BY team`,
			[]string{`"b" 30`, `"c" 100`}},
		{`SELECT team, SUM(score) FROM t GROUP BY team HAVING SUM(score) > 3 ORDER BY team LIMIT 1`,
			[]string{`"b" 30`}},
		{`SELECT team, SUM(score) FROM t GROUP BY team HAVING SUM(score) > 3 ORDER BY team OFFSET 1`,
			[]string{`"c" 100`}},
		{`SELECT team, SUM(score) FROM t GROUP BY team ORDER BY team OFFSET 1`,
			[]string{`"b" 30`, `"c" 100`}},
		{`SELECT team, SUM(score) FROM t GROUP BY team ORDER BY team LIMIT 1 OFFSET 1`,
			[]string{`"b" 30`}},
		{`SELECT team, SUM(score) FROM t GROUP BY team ORDER BY team OFFSET 5`, nil},
		{`SELECT team, SUM(score) FROM t GROUP BY team ORDER BY team LIMIT 0`, nil},
		{`SELECT score FROM t ORDER BY score LIMIT 2 OFFSET 2`,
			[]string{`10`, `20`}},
		{`SELECT score FROM t ORDER BY score LIMIT ? OFFSET ?`,
			[]string{`10`, `20`}},
	}
	for _, tc := range cases {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
		}
		args := make([]any, stmt.NumParams())
		for i := range args {
			args[i] = int64(2)
		}
		var e Exec
		cursor, err := stmt.RunInto(&e, FromSegment(set), args)
		if err != nil {
			t.Fatalf("RunInto(%q): %v", tc.sql, err)
		}
		var got []string
		for cursor.Next() {
			var parts []string
			for i := range stmt.Columns() {
				parts = append(parts, string(cursor.Cell(i).JSON()))
			}
			got = append(got, strings.Join(parts, " "))
		}
		if strings.Join(got, ";") != strings.Join(tc.rows, ";") {
			t.Fatalf("%q:\n got %q\nwant %q", tc.sql, got, tc.rows)
		}
	}
}

// TestSQLHavingIsNotIgnored is the regression the parser's own documentation
// asks for: a lowering that dropped HAVING would return every group, which is
// a strictly larger answer and therefore invisible to a test that only checked
// that the rows it wanted were present.
func TestSQLHavingIsNotIgnored(t *testing.T) {
	set := mustSegment(t, `{"t":"a","n":1}`, `{"t":"b","n":9}`)
	stmt, err := PrepareStatement(`SELECT t, SUM(n) FROM x GROUP BY t HAVING SUM(n) > 5`)
	if err != nil {
		t.Fatal(err)
	}
	var e Exec
	cursor, err := stmt.RunInto(&e, FromSegment(set), nil)
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	for cursor.Next() {
		rows++
		if got := string(cursor.Cell(0).JSON()); got != `"b"` {
			t.Fatalf("HAVING kept group %s, which does not satisfy it", got)
		}
	}
	if rows != 1 {
		t.Fatalf("HAVING kept %d groups, want 1; a dropped clause returns them all", rows)
	}
}

// --- rejections ------------------------------------------------------------

func TestSQLLikePatterns(t *testing.T) {
	set := mustSegment(t,
		`{"name":"alpha"}`,
		`{"name":"ALPHA"}`,
		`{"name":"beta"}`,
		`{"name":"a_b"}`,
		`{"name":"a%b"}`,
		`{"name":7}`,
		`{"name":null}`,
	)
	checks := []struct {
		src  string
		want []string
	}{
		{`SELECT name FROM t WHERE name LIKE 'a%'`, []string{`"alpha"`, `"a_b"`, `"a%b"`}},
		{`SELECT name FROM t WHERE name ILIKE 'a%'`, []string{`"alpha"`, `"ALPHA"`, `"a_b"`, `"a%b"`}},
		{`SELECT name FROM t WHERE name NOT LIKE 'a%'`, []string{`"ALPHA"`, `"beta"`}},
		{`SELECT name FROM t WHERE name NOT ILIKE 'a%'`, []string{`"beta"`}},
		{`SELECT name FROM t WHERE name LIKE 'a\_%'`, []string{`"a_b"`}},
	}
	for _, tc := range checks {
		stmt, err := PrepareStatement(tc.src)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", tc.src, err)
		}
		var e Exec
		cursor, err := stmt.RunInto(&e, FromSegment(set), nil)
		if err != nil {
			t.Fatalf("RunInto(%q): %v", tc.src, err)
		}
		var got []string
		for cursor.Next() {
			got = append(got, string(cursor.Cell(0).JSON()))
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%q returned %v, want %v", tc.src, got, tc.want)
		}
	}
	for _, src := range []string{
		`SELECT name FROM t WHERE name LIKE 'a\'`,
		`SELECT name FROM t WHERE name LIKE 1`,
		`SELECT name FROM t GROUP BY name HAVING name LIKE 'a%'`,
	} {
		if _, err := PrepareStatement(src); err == nil {
			t.Errorf("PrepareStatement(%q) succeeded; want an explicit rejection", src)
		}
	}
}

// TestSQLRejections asserts each unsupported shape is refused, and refused
// where it can still be explained, rather than executed as something else.
func TestSQLRejections(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`SELECT u.name FROM users u JOIN orders u ON u.uid = u.id`,
			"declared twice"},
		{`SELECT team, COUNT(*) FROM t GROUP BY team HAVING team IS MISSING`,
			"IS MISSING is not available in HAVING"},
		{`SELECT team, COUNT(*) FROM t GROUP BY team HAVING team @> 1`,
			"'@>' is not available in HAVING"},
	} {
		_, err := PrepareStatement(tc.sql)
		if err == nil {
			t.Fatalf("PrepareStatement(%q) succeeded; want a rejection naming %q", tc.sql, tc.want)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("PrepareStatement(%q) = %v, want a message naming %q", tc.sql, err, tc.want)
		}
	}
}

// TestSQLParseErrorsCarryAPosition asserts a syntax error is the parser's own
// *ParseError, so a driver can report a line and column rather than a sentence.
func TestSQLParseErrorsCarryAPosition(t *testing.T) {
	for _, src := range []string{
		`SELECT`,
		`SELECT a FROM`,
		`SELECT a FROM t WHERE`,
		`DELETE FROM t`,
		`SELECT a FROM t WHERE a = NULL`,
		`SELECT a FROM t LEFT JOIN u ON u.a = t.a`,
	} {
		_, err := PrepareStatement(src)
		if err == nil {
			t.Fatalf("PrepareStatement(%q) succeeded; want a parse error", src)
		}
		var pe *sqlast.ParseError
		if !errors.As(err, &pe) {
			t.Fatalf("PrepareStatement(%q) = %v (%T), want a *sql.ParseError", src, err, err)
		}
		if pe.Pos < 0 || pe.Pos > len(src) {
			t.Fatalf("PrepareStatement(%q) reported offset %d, outside the source", src, pe.Pos)
		}
	}
}

// TestSQLPlaceholderCountIsCheckedAtBind asserts the count check happens before
// anything executes, which is what SelectStmt.Params is exposed for.
func TestSQLPlaceholderCountIsCheckedAtBind(t *testing.T) {
	set := mustSegment(t, `{"a":1}`)
	stmt, err := PrepareStatement(`SELECT a FROM t WHERE a = ? AND a < ?`)
	if err != nil {
		t.Fatal(err)
	}
	if stmt.NumParams() != 2 {
		t.Fatalf("NumParams = %d, want 2", stmt.NumParams())
	}
	var e Exec
	for _, args := range [][]any{nil, {int64(1)}, {int64(1), int64(2), int64(3)}} {
		if _, err := stmt.RunInto(&e, FromSegment(set), args); err == nil {
			t.Fatalf("binding %d arguments to a 2-placeholder statement succeeded", len(args))
		}
	}
	if _, err := stmt.RunInto(&e, FromSegment(set), []any{int64(1), int64(2)}); err != nil {
		t.Fatalf("binding 2 arguments: %v", err)
	}
}

// TestSQLColumnNames asserts the output schema: bare and AS aliases win, a
// projection takes its engine path spelling, and an aggregate takes the
// engine's header.
func TestSQLColumnNames(t *testing.T) {
	stmt, err := PrepareStatement(
		`SELECT a, u.b bee, COUNT(*), SUM(c) total, MIN(u.d) AS minimum FROM u GROUP BY a, u.b`)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"a", "bee", "count(*)", "total", "minimum"}
	got := stmt.Columns()
	if len(got) != len(want) {
		t.Fatalf("Columns() = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Columns()[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

// TestSQLBindReuseIsStable asserts a statement re-bound with different
// arguments answers each binding, rather than caching the first plan.
func TestSQLBindReuseIsStable(t *testing.T) {
	set := mustSegment(t, `{"a":1}`, `{"a":2}`, `{"a":3}`)
	stmt, err := PrepareStatement(`SELECT a FROM t WHERE a >= ? ORDER BY a`)
	if err != nil {
		t.Fatal(err)
	}
	var e Exec
	for _, tc := range []struct {
		arg  int64
		want string
	}{{1, "1,2,3"}, {3, "3"}, {2, "2,3"}, {4, ""}, {1, "1,2,3"}} {
		cursor, err := stmt.RunInto(&e, FromSegment(set), []any{tc.arg})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for cursor.Next() {
			got = append(got, string(cursor.Cell(0).JSON()))
		}
		if strings.Join(got, ",") != tc.want {
			t.Fatalf("a >= %d gave %q, want %q", tc.arg, got, tc.want)
		}
	}
}

// --- allocation ------------------------------------------------------------

// TestSQLStatementRebindZeroCost asserts the steady state the whole design is
// for: a prepared statement re-bound with fresh arguments, executed, and read
// to exhaustion allocates nothing at all.
//
// It is the contract that makes the driver's per-row cost purely database/sql's
// interface boxing. A statement without placeholders never re-lowers, so it is
// the easy half; a statement with them rebuilds the plan on every bind, and the
// only reason that is free is that the Statement owns a compiler whose arenas a
// warmed compile refills rather than reallocates.
func TestSQLStatementRebindZeroCost(t *testing.T) {
	set := mustSegment(t,
		`{"a":1,"b":"x","c":{"n":1}}`,
		`{"a":2,"b":"y"}`,
		`{"a":3,"b":"z","c":{"n":3}}`,
		`{"a":null,"b":"w"}`,
		`{"b":"v","c":[1,2]}`,
	)
	joinDB, _, _ := sqlJoinDatabase(t)
	for _, tc := range []struct {
		name string
		src  string
		args []any
		// join marks a case that runs over the two-table database rather
		// than the segment, because a fan-out expansion is a whole extra
		// execution phase and has its own buffers to hold at a high-water mark.
		join bool
	}{
		{"literal", `SELECT a, b, c FROM t WHERE a >= 2 ORDER BY a`, nil, false},
		{"placeholder", `SELECT a, b, c FROM t WHERE a >= ? ORDER BY a`, []any{int64(2)}, false},
		{"negation", `SELECT a, b FROM t WHERE NOT (a = ?) ORDER BY a`, []any{int64(2)}, false},
		{"membership", `SELECT a, b FROM t WHERE a NOT IN (?, 3) ORDER BY a`, []any{int64(1)}, false},
		{"grouped", `SELECT b, COUNT(*), SUM(a) FROM t GROUP BY b ORDER BY b`, nil, false},
		{"having", `SELECT b, SUM(a) FROM t GROUP BY b HAVING SUM(a) > ? ORDER BY b`,
			[]any{int64(0)}, false},
		{"limited", `SELECT a FROM t ORDER BY a LIMIT ? OFFSET ?`,
			[]any{int64(2), int64(1)}, false},
		{"join", `SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k`, nil, true},
		{"join filtered", `SELECT d.a, o.b FROM d JOIN j o ON o.fk = d.k WHERE o.b >= ?`,
			[]any{int64(0)}, true},
		{"join grouped", `SELECT d.k, SUM(o.b) FROM d JOIN j o ON o.fk = d.k ` +
			`GROUP BY d.k ORDER BY d.k`, nil, true},
		{"dollar-key field join", `SELECT d.a FROM d JOIN j o ON o."$key" = d.k`, nil, true},
	} {
		stmt, err := PrepareStatement(tc.src)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		source := FromSegment(set)
		if tc.join {
			// The snapshot is taken once, outside the measured closure: a
			// Database.Snapshot allocates its own entry list, which is the
			// source's cost rather than the statement's.
			source = FromDatabase(joinDB.Snapshot(), "d")
		}
		var e Exec
		run := func() {
			cursor, err := stmt.RunInto(&e, source, tc.args)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			for cursor.Next() {
				for i := range stmt.Columns() {
					sqlSink += len(cursor.Cell(i).Payload())
				}
			}
		}
		// Two warm-up executions: the first grows every arena to its high-water
		// mark, and the second proves the mark was reached rather than merely
		// approached.
		run()
		run()
		if got := alloctest.PerRun(50, run); got != 0 {
			t.Fatalf("%s: %.1f allocations per bind-and-execute, want 0", tc.name, got)
		}
		stmt.Release()
	}
}

var sqlSink int
