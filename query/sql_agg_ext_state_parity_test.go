package query

import (
	"errors"
	"slices"
	"testing"
)

func TestExtAggInterleavedGroupStateReuse(t *testing.T) {
	// Each state kind appears repeatedly, separated by other kinds and a
	// group key. MAX(n) needs a hidden slot distinct from the visible MAX(tag).
	stmt, err := PrepareStatement(`
		SELECT COUNT(*), SUM(n) FILTER (WHERE ok = TRUE), MIN(tag), BOOL_OR(ok),
		       ARRAY_AGG(n), STRING_AGG(tag, '|'), g,
		       COUNT(DISTINCT n), SUM(DISTINCT n), MAX(tag), BOOL_AND(ok),
		       JSON_AGG(tag) FILTER (WHERE ok = FALSE), STRING_AGG(DISTINCT tag, '-')
		FROM docs GROUP BY g ORDER BY MAX(n) DESC NULLS LAST`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	docs := []string{
		`{"g":"b","n":-7,"ok":false,"tag":"zz"}`,
		`{"g":"a","n":4.25,"ok":true,"tag":"z"}`,
		`{"g":"c","n":null,"ok":null,"tag":null}`,
		`{"g":"b","n":2,"ok":null,"tag":"m"}`,
		`{"g":"a","n":4.25,"ok":true,"tag":"a"}`,
		`{"g":"b","n":-7,"ok":false,"tag":null}`,
		`{"g":"a","n":-2,"ok":false,"tag":"z"}`,
	}
	want := [][]string{
		{"3", "8.50", `"a"`, "true", "[4.25,4.25,-2]", `"z|a|z"`, `"a"`,
			"2", "2.25", `"z"`, "false", `["z"]`, `"z-a"`},
		{"3", "null", `"m"`, "false", "[-7,2,-7]", `"zz|m"`, `"b"`,
			"2", "-5", `"zz"`, "false", `["zz",null]`, `"zz-m"`},
		{"1", "null", "null", "null", "[null]", "null", `"c"`,
			"0", "null", "null", "null", "null", "null"},
	}
	var exec Exec
	defer exec.Release()
	// Swap b and the all-NULL group c between state slots, preserving each
	// group's input order and therefore all expected values.
	for run := range 3 {
		cur, err := stmt.RunInto(&exec, FromSegment(mustSegment(t, docs...)), nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := cur.Width(); got != len(want[0]) {
			t.Fatalf("run %d: cursor width %d, want %d visible columns", run, got, len(want[0]))
		}
		for i, row := range want {
			if !cur.Next() {
				t.Fatalf("run %d: missing row %d", run, i)
			}
			for j, expected := range row {
				if got := string(cur.Cell(j).JSON()); got != expected {
					t.Fatalf("run %d row %d column %d: got %s, want %s", run, i, j, got, expected)
				}
			}
		}
		if cur.Next() {
			t.Fatal("unexpected extra group")
		}
		slices.Reverse(docs[:3])
	}
}

func TestExtAggBooleanFilter(t *testing.T) {
	const sql = `SELECT COUNT(*) FILTER (WHERE ok = TRUE),
        COUNT(*) FILTER (WHERE ok = FALSE), SUM(v) FILTER (WHERE ok <> FALSE)
        FROM docs`
	st, err := PrepareStatement(sql)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	var exec Exec
	defer exec.Release()
	for i, doc := range []string{`{"ok":1}`, `{"ok":"true"}`, `{"ok":{}}`} {
		if _, err := st.RunInto(&exec, FromSegment(mustSegment(t, doc)), nil); err == nil {
			t.Fatalf("invalid boolean filter %s succeeded", doc)
		} else {
			var mismatch *ScalarTypeError
			want := [...]ValueType{TypeNumber, TypeString, TypeJSON}[i]
			if !errors.As(err, &mismatch) || mismatch.Pos != st.tree.Columns[0].AggFilter.Pos ||
				mismatch.Left != want || mismatch.Right != TypeBool || mismatch.Operation != "CASE comparison" {
				t.Fatalf("filter %s: %v", doc, err)
			}
		}
	}
	src := FromSegment(mustSegment(t, `{"ok":true,"v":15}`, `{"ok":false,"v":9}`, `{"ok":null,"v":4}`, `{"v":3}`))
	cur, err := st.RunInto(&exec, src, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cur.Next() {
		t.Fatal("missing row")
	}
	for i, want := range []int64{1, 1, 15} {
		if got, ok := cur.Cell(i).Int64(); !ok || got != want {
			t.Fatalf("column %d got %v, want %d", i, cur.Cell(i), want)
		}
	}
}

func TestExtAggNumericPromotion(t *testing.T) {
	st, err := PrepareStatement("SELECT g, SUM(n), SUM(DISTINCT n), SUM(m) FROM docs GROUP BY g ORDER BY g")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	var exec Exec
	defer exec.Release()
	// Promote different columns in each group, then reuse the same slots
	// with compact coefficients and a different display scale.
	for _, tc := range []struct {
		src  Source
		want [2][3]string
	}{
		{FromSegment(mustSegment(t,
			`{"g":1,"n":9223372036854775807,"m":0.50}`,
			`{"g":2,"n":1.20,"m":-9999999999999999999999}`,
			`{"g":1,"n":9223372036854775807,"m":0.50}`,
			`{"g":2,"n":3,"m":-1}`,
		)), [2][3]string{{"18446744073709551614", "9223372036854775807", "1.00"}, {"4.20", "4.20", "-10000000000000000000000"}}},
		{FromSegment(mustSegment(t, `{"g":1,"n":0.125,"m":-2}`, `{"g":2,"n":null,"m":3}`)),
			[2][3]string{{"0.125", "0.125", "-2"}, {"null", "null", "3"}}},
	} {
		cur, err := st.RunInto(&exec, tc.src, nil)
		if err != nil {
			t.Fatal(err)
		}
		for g, row := range tc.want {
			if !cur.Next() {
				t.Fatal("missing row")
			}
			for i, want := range row {
				if got := string(cur.Cell(i + 1).JSON()); got != want {
					t.Fatalf("group %d column %d got %s, want %s", g+1, i+1, got, want)
				}
			}
		}
		if cur.Next() {
			t.Fatal("unexpected extra group")
		}
	}
}

func TestExtAggIntegerSumBudgetAndScale(t *testing.T) {
	st, err := PrepareStatement("SELECT SUM(DISTINCT amount) FROM docs")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	src := FromSegment(mustSegment(t, `{"amount":3}`, `{"amount":-12345}`))
	var e Exec
	defer e.Release()
	// Admit the first integer, then fail when the wider spelling raises the
	// lease. A retry must start with an empty sum and a fresh budget epoch.
	e.Options.AggregateBytes = aggregateAccBaseBytes + 8*(32+5)
	if _, err := st.RunInto(&e, src, nil); !errors.Is(err, ErrAggregateBudget) || e.Result.RowCount != 0 {
		t.Fatalf("rejected sum has %d rows, err %v", e.Result.RowCount, err)
	}
	e.Options.AggregateBytes = 0
	for _, tc := range []struct {
		src  Source
		want string
	}{
		{src, "-12342"},
		{FromSegment(mustSegment(t, `{"amount":3}`, `{"amount":2.00}`, `{"amount":-1}`)), "4.00"},
		{FromSegment(mustSegment(t, `{"amount":-9223372036854775808}`, `{"amount":-1}`, `{"amount":3}`)), "-9223372036854775806"},
		{src, "-12342"},
	} {
		cur, err := st.RunInto(&e, tc.src, nil)
		if err != nil || !cur.Next() {
			t.Fatalf("missing sum, err %v", err)
		}
		if got := string(cur.Cell(0).JSON()); got != tc.want {
			t.Fatalf("got %s, want %s", got, tc.want)
		}
	}
}
