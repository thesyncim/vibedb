package query

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
)

func TestSQLScalarOrderMixedDecimalZeroAlloc(t *testing.T) {
	// Dropping the integer's original spelling makes each mixed comparison
	// format it again. The fractional part here is smaller than a float64 ULP.
	src := FromSegment(mustSegment(t,
		`{"id":1,"n":9007199254740993}`,
		`{"id":2,"n":9007199254740992.95}`,
		`{"id":3,"n":9007199254740992}`,
		`{"id":4,"n":9007199254740993.01}`,
	))
	for _, limit := range []string{" LIMIT 2", ""} {
		stmt, err := PrepareStatement("SELECT id FROM docs ORDER BY n, id + 0" + limit)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		var e Exec
		defer e.Release()
		run := func() {
			if _, err := stmt.RunInto(&e, src, nil); err != nil {
				t.Fatal(err)
			}
		}
		run()
		if got := alloctest.PerRun(20, run); got != 0 {
			t.Fatalf("mixed decimal sort %q allocated %v times", limit, got)
		}
		want := []int64{3, 2, 1, 4}
		if limit != "" {
			want = want[:2]
		}
		if e.Result.RowCount != len(want) {
			t.Fatalf("got %d rows, want %d", e.Result.RowCount, len(want))
		}
		for i, v := range want {
			if got, ok := e.Result.Columns[0].Cells[i].Int64(); !ok || got != v {
				t.Fatalf("row %d: got %d, want %d", i, got, v)
			}
		}
	}
}

func TestSQLScalarOrderByTopKMatchesFullSort(t *testing.T) {
	// Repeated sort keys straddle page boundaries. The projected ID makes
	// equal-key rows distinguishable and differs from their input position.
	docs := make([]string, 1537)
	labels := [...]string{`"ALPHA"`, `"alpha"`, `"a\"b"`, `"Zed"`, `null`, `""`}
	for i := range docs {
		id := i * 37 % len(docs)
		n := strconv.Itoa(id%9 - 4)
		if id%17 == 0 {
			n = "null"
		}
		docs[i] = fmt.Sprintf(`{"id":%d,"grp":%d,"n":%s,"label":%s}`, id, id%97, n, labels[i%len(labels)])
	}
	src := FromSegment(mustSegment(t, docs...))
	for _, tc := range []struct{ name, sql string }{
		{"implicit_nulls", `SELECT id, n * 2 AS score, lower(label) AS word FROM docs ORDER BY score DESC, word`},
		{"explicit_nulls", `SELECT id, label FROM docs ORDER BY lower(label) ASC NULLS FIRST, n + 1 DESC NULLS LAST`},
		{"ties", `SELECT id FROM docs ORDER BY id % 3`},
		{"sparse", `SELECT id FROM docs WHERE id % 103 = 0 ORDER BY lower(label) DESC, n + 1`},
		{"having", `SELECT grp, SUM(n) + 1 AS score FROM docs GROUP BY grp HAVING SUM(n) > 0 ORDER BY score DESC`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			full, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer full.Release()
			limited, err := PrepareStatement(tc.sql + " LIMIT ? OFFSET ?")
			if err != nil {
				t.Fatal(err)
			}
			defer limited.Release()
			var exec Exec
			defer exec.Release()
			cur, err := full.RunInto(&exec, src, nil)
			if err != nil {
				t.Fatal(err)
			}
			rows := collectCursorJSONRows(cur, cur.Width())
			if len(rows) < 2 {
				t.Fatal("expected multiple rows in the full sort")
			}
			// Rebind one prepared statement across narrow and wide windows.
			for _, w := range []struct{ limit, offset int }{
				{1, 0}, {7, 3}, {32, 5}, {0, 3}, {5, len(rows) - 2},
				{2, len(rows)}, {math.MaxInt, 1}, {1, math.MaxInt}, {3, 1},
			} {
				cur, err := limited.RunInto(&exec, src, []any{int64(w.limit), int64(w.offset)})
				if err != nil {
					t.Fatalf("window %+v: %v", w, err)
				}
				got := collectCursorJSONRows(cur, cur.Width())
				want := rows[min(w.offset, len(rows)):]
				want = want[:min(w.limit, len(want))]
				if len(got) != len(want) {
					t.Fatalf("window %+v: got %d rows, want %d", w, len(got), len(want))
				}
				for i := range want {
					if !slices.Equal(got[i], want[i]) {
						t.Fatalf("window %+v row %d: got %v, want %v", w, i, got[i], want[i])
					}
				}
			}
		})
	}
}

// Compare compact keys against the scalar ordering used by other operators.
// Mixed integers and decimals must stay exact beyond float64 precision.
func TestSQLScalarOrderKeyParity(t *testing.T) {
	values := []scalar{
		{kind: kindNull}, {kind: kindBool}, {kind: kindBool, bval: true},
		{kind: kindNumber, isInt: true, ival: math.MinInt64},
		{kind: kindNumber, isInt: true, ival: 9007199254740993, num: []byte("9007199254740993")},
		{kind: kindNumber, num: []byte("9007199254740992.95")},
		{kind: kindString, sval: "2"}, {kind: kindString, sval: "10"},
		{kind: kindString, sval: "é"}, {kind: kindString, sval: ""},
		{kind: kindContainer, raw: []byte("[1]")}, {kind: kindContainer, raw: []byte("[10]")},
	}
	var arena byteSlabArena
	defer arena.release()
	for _, sem := range []semanticOrder{semanticDefault, semanticJSONB, semanticTimeTZ, semanticInterval} {
		for _, dir := range []Direction{Asc, Desc, AscNullsFirst, DescNullsLast} {
			term := statementScalarOrder{dir: dir, sem: sem}
			for _, a := range values {
				for _, b := range values {
					left, right := toSScalar(a), toSScalar(b)
					got := term.compare(borrowOrderKey(&left), borrowOrderKey(&right))
					arena.reset()
					want := compareOrderedScalarSemantic(sem, ownScalar(a, &arena), ownScalar(b, &arena), dir)
					if (got < 0) != (want < 0) || (got > 0) != (want > 0) {
						t.Fatalf("sem %d direction %d: compare(%+v, %+v) = %d, want sign of %d", sem, dir, a, b, got, want)
					}
				}
			}
		}
	}
}
