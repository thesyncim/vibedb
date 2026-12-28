package query

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
)

func collectCursorJSONRows(cursor Cursor, cols int) [][]string {
	var rows [][]string
	for cursor.Next() {
		row := make([]string, cols)
		for i := 0; i < cols; i++ {
			cell := cursor.Cell(i)
			if cell.IsNull() {
				row[i] = "null"
			} else if n, ok := cell.Int64(); ok {
				row[i] = fmt.Sprintf("%d", n)
			} else if f, ok := cell.Float64(); ok {
				row[i] = fmt.Sprintf("%g", f)
			} else {
				row[i] = string(cell.JSON())
			}
		}
		rows = append(rows, row)
	}
	return rows
}

func TestSelectBareBooleanProjectionThreeValuedLogicAndOperators(t *testing.T) {
	seg := FromSegment(mustSegment(t,
		`{"id":1,"a":10,"b":10,"flag":true}`,
		`{"id":2,"a":10,"b":20,"flag":false}`,
		`{"id":3,"a":10,"b":null,"flag":null}`,
		`{"id":4,"a":null,"b":10,"flag":true}`,
		`{"id":5,"a":null,"b":null,"flag":false}`,
		`{"id":6,"a":0,"b":-5,"flag":null}`,
	))

	// 1. Direct 3VL truth table without CASE wrapper.
	stmt, err := PrepareStatement(`
		SELECT id, flag AND true, flag AND false, flag OR true, flag OR false, NOT flag
		FROM t
		ORDER BY id
	`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	var exec Exec
	cursor, err := stmt.RunInto(&exec, seg, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := collectCursorJSONRows(cursor, 6)
	want := [][]string{
		{"1", "true", "false", "true", "true", "false"},
		{"2", "false", "false", "true", "false", "true"},
		{"3", "null", "false", "true", "null", "null"},
		{"4", "true", "false", "true", "true", "false"},
		{"5", "false", "false", "true", "false", "true"},
		{"6", "null", "false", "true", "null", "null"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("3VL truth table =\n%v\nwant\n%v", got, want)
	}

	// 2. Comparisons, IS [NOT] NULL, IS [NOT] DISTINCT FROM, IN, NOT IN, BETWEEN, NOT BETWEEN, parenthesized.
	stmt2, err := PrepareStatement(`
		SELECT
			id,
			a > 1 AND b < 15,
			a = b,
			a IS NULL,
			a IS NOT NULL,
			a IS NOT DISTINCT FROM b,
			a IN (0, 10),
			a NOT IN (10, 20),
			b BETWEEN -5 AND 10,
			b NOT BETWEEN 0 AND 15,
			(a > 0) AND (b > 0)
		FROM t
		ORDER BY id
	`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt2.Release()

	cursor2, err := stmt2.RunInto(&exec, seg, nil)
	if err != nil {
		t.Fatal(err)
	}
	got2 := collectCursorJSONRows(cursor2, 11)
	want2 := [][]string{
		{"1", "true", "true", "false", "true", "true", "true", "false", "true", "false", "true"},
		{"2", "false", "false", "false", "true", "false", "true", "false", "false", "true", "true"},
		{"3", "null", "null", "false", "true", "false", "true", "false", "null", "null", "null"},
		{"4", "null", "null", "true", "false", "false", "null", "null", "true", "false", "null"},
		{"5", "null", "null", "true", "false", "true", "null", "null", "null", "null", "null"},
		{"6", "false", "false", "false", "true", "false", "true", "true", "true", "true", "false"},
	}
	if !reflect.DeepEqual(got2, want2) {
		t.Fatalf("operators projection =\n%v\nwant\n%v", got2, want2)
	}

	// 3. FROM-less boolean projections including IN and BETWEEN with NULL bounds.
	fromless, err := PrepareStatement(`
		SELECT true AND false, true OR false, NOT true, 1 < 2, NULL IS NULL,
		       1 IN (1, 2), 2 NOT IN (1, NULL), 5 BETWEEN 10 AND NULL, 5 BETWEEN 1 AND NULL
	`)
	if err != nil {
		t.Fatal(err)
	}
	defer fromless.Release()
	cursor3, err := fromless.RunInto(&exec, Source{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	got3 := collectCursorJSONRows(cursor3, 9)
	want3 := [][]string{
		{"false", "true", "false", "true", "true", "true", "null", "false", "null"},
	}
	if !reflect.DeepEqual(got3, want3) {
		t.Fatalf("fromless booleans = %v, want %v", got3, want3)
	}

	// 4. Warm execution must allocate 0 bytes.
	var warmExec Exec
	warmExec.Options.Workers = 1
	run := func() {
		if _, err := stmt.RunInto(&warmExec, seg, nil); err != nil {
			panic(err)
		}
	}
	run()
	run()
	if allocs := alloctest.PerRun(50, run); allocs != 0 {
		t.Fatalf("warm bare boolean projection allocated %.2f, want 0", allocs)
	}

	// 5. LIKE / NOT LIKE / ILIKE / NOT ILIKE and boolean literals with NOT IN / NOT BETWEEN.
	likeSeg := FromSegment(mustSegment(t,
		`{"id":1,"s":"alpha","flag":true}`,
		`{"id":2,"s":"BETA","flag":false}`,
		`{"id":3,"s":null,"flag":null}`,
		`{"id":4,"s":123,"flag":true}`,
	))
	likeStmt, err := PrepareStatement(`
		SELECT id, s LIKE 'a%', s NOT LIKE 'a%', s ILIKE 'b%', s NOT ILIKE 'b%',
		       flag AND true NOT IN (false), flag AND true NOT BETWEEN false AND true
		FROM t
		ORDER BY id
	`)
	if err != nil {
		t.Fatalf("PrepareStatement LIKE/NOT IN failed: %v", err)
	}
	defer likeStmt.Release()
	curLike, err := likeStmt.RunInto(&exec, likeSeg, nil)
	if err != nil {
		t.Fatalf("RunInto LIKE/NOT IN failed: %v", err)
	}
	gotLike := collectCursorJSONRows(curLike, 7)
	wantLike := [][]string{
		{"1", "true", "false", "false", "true", "true", "false"},
		{"2", "false", "true", "true", "false", "false", "false"},
		{"3", "null", "null", "null", "null", "null", "false"},
		{"4", "false", "true", "false", "true", "true", "false"},
	}
	if !reflect.DeepEqual(gotLike, wantLike) {
		t.Fatalf("LIKE/NOT IN projection =\n%v\nwant\n%v", gotLike, wantLike)
	}
	runLike := func() {
		if _, err := likeStmt.RunInto(&warmExec, likeSeg, nil); err != nil {
			panic(err)
		}
	}
	runLike()
	runLike()
	if allocs := alloctest.PerRun(50, runLike); allocs != 0 {
		t.Fatalf("warm LIKE projection allocated %.2f, want 0", allocs)
	}
}

func TestRecursiveCTEAndUnionDynamicWithTypedScalars(t *testing.T) {
	database := &store.Database{}
	c1, err := database.CreateTable("c1", store.Options{ChunkDocuments: 2})
	if err != nil {
		t.Fatal(err)
	}
	for i, doc := range []string{
		`{"x":1,"s":"alpha","flag":true}`,
		`{"x":2,"s":"beta","flag":false}`,
	} {
		if _, err := c1.Put(fmt.Appendf(nil, "c1-%d", i), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	db := FromDatabase(database.Snapshot(), "c1")

	// 1. Exact Bug #4 repro: WITH RECURSIVE dynamic table column UNION ALL numeric expression.
	recStmt, err := PrepareRecursiveSQLStatement(`
		WITH RECURSIVE cnt(n) AS (
			SELECT x FROM c1 WHERE x = 1
			UNION ALL
			SELECT n + 1 FROM cnt WHERE n < 5
		)
		SELECT n FROM cnt ORDER BY n
	`, RecursiveSQLStatementOptions{
		Limits: RecursiveCTELimits{MaxIterations: 16, MaxRows: 64, MaxBytes: -1},
	})
	if err != nil {
		t.Fatalf("PrepareRecursiveSQLStatement failed: %v", err)
	}
	defer recStmt.Release()

	var exec Exec
	cursor, err := recStmt.RunInto(&exec, db, nil)
	if err != nil {
		t.Fatalf("recursive CTE run failed: %v", err)
	}
	got := collectCursorJSONRows(cursor, 1)
	want := [][]string{{"1"}, {"2"}, {"3"}, {"4"}, {"5"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("recursive CTE dynamic+numeric = %v, want %v", got, want)
	}

	// 2. WITH RECURSIVE UNION (distinct) with dynamic anchor + numeric recursive term.
	recDistinct, err := PrepareRecursiveSQLStatement(`
		WITH RECURSIVE cnt(n) AS (
			SELECT x FROM c1 WHERE x = 1
			UNION
			SELECT n + 1 FROM cnt WHERE n < 4
		)
		SELECT n FROM cnt ORDER BY n
	`, RecursiveSQLStatementOptions{
		Limits: RecursiveCTELimits{MaxIterations: 16, MaxRows: 64, MaxBytes: -1},
	})
	if err != nil {
		t.Fatalf("PrepareRecursiveSQLStatement UNION distinct failed: %v", err)
	}
	defer recDistinct.Release()
	cursor, err = recDistinct.RunInto(&exec, db, nil)
	if err != nil {
		t.Fatalf("recursive CTE UNION distinct run failed: %v", err)
	}
	got = collectCursorJSONRows(cursor, 1)
	want = [][]string{{"1"}, {"2"}, {"3"}, {"4"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("recursive CTE UNION distinct = %v, want %v", got, want)
	}

	// 3. Regular UNION / UNION ALL: dynamic + numeric, numeric + dynamic, dynamic + string, dynamic + bool.
	setCases := []struct {
		name string
		sql  string
		want [][]string
	}{
		{
			name: "dynamic union all numeric",
			sql:  `SELECT x FROM c1 UNION ALL SELECT x + 10 FROM c1 ORDER BY 1`,
			want: [][]string{{"1"}, {"2"}, {"11"}, {"12"}},
		},
		{
			name: "numeric union all dynamic",
			sql:  `SELECT x + 10 FROM c1 UNION ALL SELECT x FROM c1 ORDER BY 1`,
			want: [][]string{{"1"}, {"2"}, {"11"}, {"12"}},
		},
		{
			name: "dynamic union distinct numeric",
			sql:  `SELECT x FROM c1 UNION SELECT x + 1 FROM c1 ORDER BY 1`,
			want: [][]string{{"1"}, {"2"}, {"3"}},
		},
		{
			name: "dynamic union all text",
			sql:  `SELECT s FROM c1 UNION ALL SELECT UPPER(s) FROM c1 ORDER BY 1`,
			want: [][]string{{`"ALPHA"`}, {`"BETA"`}, {`"alpha"`}, {`"beta"`}},
		},
		{
			name: "dynamic union all bool",
			sql:  `SELECT flag FROM c1 UNION ALL SELECT flag AND true FROM c1 ORDER BY 1`,
			want: [][]string{{"false"}, {"false"}, {"true"}, {"true"}},
		},
		{
			name: "finalized string literal sub-union union all dynamic",
			sql:  `(SELECT 'gamma' UNION ALL SELECT 'delta') UNION ALL SELECT s FROM c1 ORDER BY 1`,
			want: [][]string{{`"alpha"`}, {`"beta"`}, {`"delta"`}, {`"gamma"`}},
		},
		{
			name: "dynamic union all finalized string literal sub-union",
			sql:  `SELECT s FROM c1 UNION ALL (SELECT 'gamma' UNION ALL SELECT 'delta') ORDER BY 1`,
			want: [][]string{{`"alpha"`}, {`"beta"`}, {`"delta"`}, {`"gamma"`}},
		},
		{
			name: "finalized string literal sub-union union distinct dynamic",
			sql:  `(SELECT 'alpha' UNION SELECT 'gamma') UNION SELECT s FROM c1 ORDER BY 1`,
			want: [][]string{{`"alpha"`}, {`"beta"`}, {`"gamma"`}},
		},
		{
			name: "typed text plus unknown sub-union union all dynamic",
			sql:  `(SELECT TEXT 'gamma' UNION ALL SELECT 'delta') UNION ALL SELECT s FROM c1 ORDER BY 1`,
			want: [][]string{{`"alpha"`}, {`"beta"`}, {`"delta"`}, {`"gamma"`}},
		},
		{
			name: "dynamic union all typed text plus unknown sub-union",
			sql:  `SELECT s FROM c1 UNION ALL (SELECT TEXT 'gamma' UNION ALL SELECT 'delta') ORDER BY 1`,
			want: [][]string{{`"alpha"`}, {`"beta"`}, {`"delta"`}, {`"gamma"`}},
		},
	}

	for _, tc := range setCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement(%q) failed: %v", tc.sql, err)
			}
			defer stmt.Release()
			cur, err := stmt.RunInto(&exec, db, nil)
			if err != nil {
				t.Fatalf("RunInto(%q) failed: %v", tc.sql, err)
			}
			got := collectCursorJSONRows(cur, 1)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}

	// 4. Explicit static type conflicts must still fail with ErrScalarType.
	if _, err := PrepareStatement(`SELECT BOOL 't' UNION ALL SELECT TEXT 'x'`); !errors.Is(err, ErrScalarType) {
		t.Fatalf("explicit bool/text conflict = %v, want ErrScalarType", err)
	}
}
