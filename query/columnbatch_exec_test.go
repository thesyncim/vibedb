package query

import (
	"fmt"
	"math"
	"math/big"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

func TestColumnBatchNumericReuse(t *testing.T) {
	raws := make([]vibejson.RawValue, 513)
	for i := range raws {
		raws[i].Src = []byte("42")
	}
	raws[63].Src = nil
	raws[64].Src = []byte("null")
	raws[256].Src = []byte("true")
	var col numColumn
	for _, cancel := range []*CancelFlag{nil, {}} {
		for _, token := range []string{"-0", "1.2300", "1e2", "9223372036854775808"} {
			raws[255].Src = []byte(token)
			var err error
			col, err = numericRawsCancelable(col, raws, cancel)
			if err != nil || col.denseInt || col.rows != len(raws) {
				t.Fatalf("fallback for %q got %d rows, dense %t, err %v", token, col.rows, col.denseInt, err)
			}
			for i, r := range raws {
				got := col.scalarAt(i)
				switch i {
				case 63, 64, 256:
					if got.kind != kindNull {
						t.Fatalf("row %d should be null", i)
					}
				default:
					if got.kind != kindNumber || string(got.num) != string(r.Bytes()) {
						t.Fatalf("row %d got %q, want %q", i, got.num, r.Bytes())
					}
				}
			}
		}
		raws[255].Src = []byte("0")
		var err error
		col, err = numericRawsCancelable(col, raws, cancel)
		if err != nil || !col.denseInt || !col.scalarAt(255).isInt || col.scalarAt(255).ival != 0 ||
			col.scalarAt(256).kind != kindNull || col.scalarAt(512).ival != 42 {
			t.Fatalf("failed to reuse dense column after scalar input, err %v", err)
		}
	}
}

func buildColumnBatchTestSegment(tb testing.TB, docs []string) *store.Segment {
	tb.Helper()
	seg := &store.Segment{ShapeTapes: true, Options: document.IndexOptions{HashKeys: true}}
	for i, doc := range docs {
		if _, err := seg.Append([]byte(doc)); err != nil {
			tb.Fatalf("append doc %d: %v", i, err)
		}
	}
	return seg
}

func runSQLSingleRow(t *testing.T, src Source, sql string) []string {
	t.Helper()
	stmt, err := PrepareStatement(sql)
	if err != nil {
		t.Fatalf("PrepareStatement(%q): %v", sql, err)
	}
	defer stmt.Release()
	var exec Exec
	exec.Options.Workers = 1
	defer exec.Release()
	cur, err := stmt.RunInto(&exec, src, nil)
	if err != nil {
		t.Fatalf("RunInto(%q): %v", sql, err)
	}
	if !cur.Next() {
		t.Fatalf("expected 1 row for %q, got 0", sql)
	}
	row := make([]string, len(exec.Result.Columns))
	for i := range row {
		cell := cur.Cell(i)
		if cell.Kind() == TypeNull {
			row[i] = "NULL"
		} else {
			row[i] = string(cell.JSON())
		}
	}
	if cur.Next() {
		t.Fatalf("expected 1 row for %q, got >1", sql)
	}
	return row
}

func TestColumnBatchAggregateMultiChunkNullsAndFilters(t *testing.T) {
	const rows = 9000 // > 2 * MaxBatchRows (4096) to exercise multi-chunk boundaries
	docs := make([]string, rows)

	var wantSum int64
	var wantCount int64
	var wantMin int64 = math.MaxInt64
	var wantMax int64 = math.MinInt64

	var wantFiltSum int64
	var wantFiltCount int64
	var wantFiltMin int64 = math.MaxInt64
	var wantFiltMax int64 = math.MinInt64
	var wantNullCount int64
	var wantNotNullCount int64

	for i := 0; i < rows; i++ {
		// Place explicit NULLs and absent fields at chunk and word boundaries.
		isNull := i == 0 || i == 63 || i == 64 || i == 4095 || i == 4096 || i == 4097 || i == 8191 || i == 8192 || i == rows-1 || i%17 == 0
		qty := int64(i % 100)
		if isNull {
			wantNullCount++
			if i%2 == 0 {
				docs[i] = fmt.Sprintf(`{"id":%d,"amount":null,"qty":%d}`, i, qty)
			} else {
				docs[i] = fmt.Sprintf(`{"id":%d,"qty":%d}`, i, qty)
			}
			continue
		}
		wantNotNullCount++
		amt := int64((i%500)-250) * 10
		docs[i] = fmt.Sprintf(`{"id":%d,"amount":%d,"qty":%d}`, i, amt, qty)

		wantSum += amt
		wantCount++
		if amt < wantMin {
			wantMin = amt
		}
		if amt > wantMax {
			wantMax = amt
		}
		if amt >= -500 && amt <= 1000 && amt != 0 && qty > 20 {
			wantFiltSum += amt
			wantFiltCount++
			if amt < wantFiltMin {
				wantFiltMin = amt
			}
			if amt > wantFiltMax {
				wantFiltMax = amt
			}
		}
	}

	seg := buildColumnBatchTestSegment(t, docs)
	src := FromSegment(seg)

	got := runSQLSingleRow(t, src, `SELECT SUM(amount), MIN(amount), MAX(amount), COUNT(amount), COUNT(*) FROM docs`)
	want := []string{
		fmt.Sprint(wantSum),
		fmt.Sprint(wantMin),
		fmt.Sprint(wantMax),
		fmt.Sprint(wantCount),
		fmt.Sprint(rows),
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("unfiltered col %d = %s, want %s (all=%v)", i, got[i], want[i], got)
		}
	}

	gotFilt := runSQLSingleRow(t, src, `SELECT SUM(amount), MIN(amount), MAX(amount), COUNT(amount), COUNT(*) FROM docs WHERE amount >= -500 AND amount <= 1000 AND amount != 0 AND qty > 20`)
	wantFilt := []string{
		fmt.Sprint(wantFiltSum),
		fmt.Sprint(wantFiltMin),
		fmt.Sprint(wantFiltMax),
		fmt.Sprint(wantFiltCount),
		fmt.Sprint(wantFiltCount),
	}
	for i := range wantFilt {
		if gotFilt[i] != wantFilt[i] {
			t.Fatalf("filtered col %d = %s, want %s (all=%v)", i, gotFilt[i], wantFilt[i], gotFilt)
		}
	}

	gotNull := runSQLSingleRow(t, src, `SELECT COUNT(*) FROM docs WHERE amount IS NULL`)
	if gotNull[0] != fmt.Sprint(wantNullCount) {
		t.Fatalf("IS NULL count = %s, want %d", gotNull[0], wantNullCount)
	}
	gotNotNull := runSQLSingleRow(t, src, `SELECT COUNT(*) FROM docs WHERE amount IS NOT NULL`)
	if gotNotNull[0] != fmt.Sprint(wantNotNullCount) {
		t.Fatalf("IS NOT NULL count = %s, want %d", gotNotNull[0], wantNotNullCount)
	}
}

func TestColumnBatchAggregateInt64OverflowExactFallback(t *testing.T) {
	t.Run("positive_single_chunk_and_multi_chunk_overflow", func(t *testing.T) {
		const rows = 5000 // > MaxBatchRows (4096)
		docs := make([]string, rows)
		val := int64(math.MaxInt64 / 2)
		maxI64 := int64(math.MaxInt64)
		minI64 := int64(math.MinInt64)
		for i := range docs {
			if i == 0 {
				docs[i] = fmt.Sprintf(`{"n":%d}`, maxI64)
			} else if i == rows-1 {
				docs[i] = fmt.Sprintf(`{"n":%d}`, minI64)
			} else {
				docs[i] = fmt.Sprintf(`{"n":%d}`, val)
			}
		}
		seg := buildColumnBatchTestSegment(t, docs)
		src := FromSegment(seg)

		wantSum := new(big.Int).Add(big.NewInt(maxI64), big.NewInt(minI64))
		wantSum.Add(wantSum, new(big.Int).Mul(big.NewInt(val), big.NewInt(rows-2)))

		got := runSQLSingleRow(t, src, `SELECT SUM(n), MIN(n), MAX(n), COUNT(n) FROM docs`)
		if got[0] != wantSum.String() {
			t.Fatalf("overflow SUM = %s, want %s", got[0], wantSum.String())
		}
		if got[1] != fmt.Sprint(minI64) {
			t.Fatalf("MIN = %s, want %d", got[1], minI64)
		}
		if got[2] != fmt.Sprint(maxI64) {
			t.Fatalf("MAX = %s, want %d", got[2], maxI64)
		}
		if got[3] != fmt.Sprint(rows) {
			t.Fatalf("COUNT = %s, want %d", got[3], rows)
		}
	})

	t.Run("negative_overflow", func(t *testing.T) {
		minI64 := int64(math.MinInt64)
		docs := []string{
			fmt.Sprintf(`{"n":%d}`, minI64),
			fmt.Sprintf(`{"n":%d}`, minI64),
			fmt.Sprintf(`{"n":%d}`, -1),
		}
		seg := buildColumnBatchTestSegment(t, docs)
		wantSum := new(big.Int).Mul(big.NewInt(minI64), big.NewInt(2))
		wantSum.Sub(wantSum, big.NewInt(1))

		got := runSQLSingleRow(t, FromSegment(seg), `SELECT SUM(n), MIN(n), MAX(n) FROM docs`)
		if got[0] != wantSum.String() {
			t.Fatalf("negative overflow SUM = %s, want %s", got[0], wantSum.String())
		}
		if got[1] != fmt.Sprint(minI64) {
			t.Fatalf("MIN = %s, want %d", got[1], minI64)
		}
		if got[2] != "-1" {
			t.Fatalf("MAX = %s, want -1", got[2])
		}
	})

	t.Run("avg_uses_numeric_division_scale", func(t *testing.T) {
		docs := []string{`{"n":1}`, `{"n":0}`, `{"n":0}`}
		seg := buildColumnBatchTestSegment(t, docs)
		got := runSQLSingleRow(t, FromSegment(seg), `SELECT AVG(n) FROM docs`)
		want := "0." + strings.Repeat("3", 20) // PostgreSQL 16 avg(1, 0, 0)
		if got[0] != want {
			t.Fatalf("AVG(1,0,0) = %s, want %s", got[0], want)
		}
	})
}

func TestColumnBatchAggregateEdgeCasesAllNullEmptyAndMixedTypes(t *testing.T) {
	t.Run("all_null", func(t *testing.T) {
		docs := []string{`{"n":null}`, `{}`, `{"n":null}`}
		seg := buildColumnBatchTestSegment(t, docs)
		got := runSQLSingleRow(t, FromSegment(seg), `SELECT SUM(n), MIN(n), MAX(n), AVG(n), COUNT(n), COUNT(*) FROM docs`)
		want := []string{"NULL", "NULL", "NULL", "NULL", "0", "3"}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("all_null col %d = %s, want %s", i, got[i], want[i])
			}
		}
	})

	t.Run("empty_filter_match", func(t *testing.T) {
		docs := []string{`{"n":1}`, `{"n":2}`, `{"n":3}`}
		seg := buildColumnBatchTestSegment(t, docs)
		got := runSQLSingleRow(t, FromSegment(seg), `SELECT SUM(n), MIN(n), MAX(n), AVG(n), COUNT(n), COUNT(*) FROM docs WHERE n > 100`)
		want := []string{"NULL", "NULL", "NULL", "NULL", "0", "0"}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("empty_filter col %d = %s, want %s", i, got[i], want[i])
			}
		}
	})

	t.Run("mixed_decimals_and_strings", func(t *testing.T) {
		docs := []string{
			`{"n":10}`,
			`{"n":0.1}`,
			`{"n":0.2}`,
			`{"n":"not-a-number"}`,
			`{"n":true}`,
			`{"n":null}`,
		}
		seg := buildColumnBatchTestSegment(t, docs)
		got := runSQLSingleRow(t, FromSegment(seg), `SELECT SUM(n), MIN(n), MAX(n), COUNT(n) FROM docs`)
		want := []string{"10.3", "0.1", "10", "5"}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("mixed col %d = %s, want %s", i, got[i], want[i])
			}
		}
	})
}

func TestColumnBatchZeroAllocsSteadyState(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping alloc test in short mode")
	}
	seg := buildColumnBatchBenchSegment(t, 10_000)
	src := FromSegment(seg)

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{
			name: "aggregate",
			sql:  `SELECT SUM(amount), MIN(amount), MAX(amount), AVG(amount), COUNT(amount), COUNT(*) FROM docs`,
		},
		{
			name: "filter",
			sql:  `SELECT COUNT(*) FROM docs WHERE amount >= 1000 AND amount <= 8000 AND qty > 10`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()

			var exec Exec
			exec.Options.Workers = 1
			defer exec.Release()

			// Warm up twice.
			for range 2 {
				cur, err := stmt.RunInto(&exec, src, nil)
				if err != nil {
					t.Fatalf("warmup: %v", err)
				}
				if cur.countRows() != 1 {
					t.Fatal("expected 1 row")
				}
			}

			allocs := alloctest.PerRun(20, func() {
				cur, err := stmt.RunInto(&exec, src, nil)
				if err != nil {
					panic(err)
				}
				if cur.countRows() != 1 {
					panic("unexpected row count")
				}
			})
			if allocs != 0 {
				t.Fatalf("%s steady-state allocs/op = %.2f, want 0", tc.name, allocs)
			}
		})
	}
}

func TestColumnBatchMixedConjunctiveWhereFallback(t *testing.T) {
	// Column a is pure int64 (classified into denseCols with skipScalar=true),
	// while column b contains a decimal and a string so canColumnBatchFilter
	// returns false and selectRows falls back to ctx.values.
	docs := []string{
		`{"a":15,"b":25.5}`,
		`{"a":15,"b":30}`,
		`{"a":5,"b":30}`,
		`{"a":20,"b":"text"}`,
		`{"a":null,"b":30}`,
	}
	seg := buildColumnBatchTestSegment(t, docs)
	src := FromSegment(seg)

	got := runSQLSingleRow(t, src, `SELECT COUNT(*) FROM docs WHERE a > 10 AND b > 20`)
	if got[0] != "3" {
		t.Fatalf("mixed conjunctive WHERE COUNT(*) = %v, want 3", got)
	}
	got2 := runSQLSingleRow(t, src, `SELECT COUNT(*) FROM docs WHERE a > 10 AND b > 20 AND b < 100`)
	if got2[0] != "2" {
		t.Fatalf("mixed conjunctive bounded WHERE COUNT(*) = %v, want 2", got2)
	}
}

func TestColumnBatchGroupedInt64OverflowExact(t *testing.T) {
	docs := []string{
		fmt.Sprintf(`{"grp":"pos","amount":%d}`, int64(math.MaxInt64)),
		fmt.Sprintf(`{"grp":"pos","amount":%d}`, int64(math.MaxInt64)),
		`{"grp":"pos","amount":100}`,
		fmt.Sprintf(`{"grp":"neg","amount":%d}`, int64(math.MinInt64)),
		fmt.Sprintf(`{"grp":"neg","amount":%d}`, int64(math.MinInt64)),
		`{"grp":"neg","amount":-50}`,
	}
	seg := buildColumnBatchTestSegment(t, docs)
	src := FromSegment(seg)

	stmt, err := PrepareStatement(`SELECT grp, SUM(amount), MIN(amount), MAX(amount) FROM docs GROUP BY grp ORDER BY grp`)
	if err != nil {
		t.Fatalf("PrepareStatement: %v", err)
	}
	defer stmt.Release()

	var exec Exec
	exec.Options.Workers = 1
	defer exec.Release()

	cur, err := stmt.RunInto(&exec, src, nil)
	if err != nil {
		t.Fatalf("RunInto: %v", err)
	}

	wantPos := new(big.Int).Mul(big.NewInt(math.MaxInt64), big.NewInt(2))
	wantPos.Add(wantPos, big.NewInt(100))
	wantNeg := new(big.Int).Mul(big.NewInt(math.MinInt64), big.NewInt(2))
	wantNeg.Add(wantNeg, big.NewInt(-50))

	wantRows := [][]string{
		{`"neg"`, wantNeg.String(), fmt.Sprint(int64(math.MinInt64)), "-50"},
		{`"pos"`, wantPos.String(), "100", fmt.Sprint(int64(math.MaxInt64))},
	}
	var gotRows [][]string
	for cur.Next() {
		row := make([]string, 4)
		for i := range row {
			row[i] = string(cur.Cell(i).JSON())
		}
		gotRows = append(gotRows, row)
	}
	if len(gotRows) != len(wantRows) {
		t.Fatalf("got %d rows, want %d: %v", len(gotRows), len(wantRows), gotRows)
	}
	for i := range wantRows {
		for j := range wantRows[i] {
			if gotRows[i][j] != wantRows[i][j] {
				t.Fatalf("row %d col %d = %s, want %s", i, j, gotRows[i][j], wantRows[i][j])
			}
		}
	}
}

func TestColumnBatchWorkspaceReuseAcrossSingleAndParallelWorkers(t *testing.T) {
	// Build two segments with different row counts and values, and reuse one Exec
	// across Workers=1 (which populates ctx.denseCols) and Workers=4 (which uses
	// selectSegmentParallel and writes ctx.values).
	smallDocs := make([]string, 32)
	for i := range smallDocs {
		smallDocs[i] = fmt.Sprintf(`{"amount":%d}`, i+1)
	}
	largeDocs := make([]string, 5000)
	var wantLarge int
	for i := range largeDocs {
		if i%3 == 0 {
			largeDocs[i] = `{"amount":null}`
			continue
		}
		v := i + 10
		largeDocs[i] = fmt.Sprintf(`{"amount":%d}`, v)
		if v > 1000 {
			wantLarge++
		}
	}
	smallSrc := FromSegment(buildColumnBatchTestSegment(t, smallDocs))
	largeSrc := FromSegment(buildColumnBatchTestSegment(t, largeDocs))

	stmt, err := PrepareStatement(`SELECT COUNT(amount), COUNT(*) FROM docs WHERE amount > 1000`)
	if err != nil {
		t.Fatalf("PrepareStatement: %v", err)
	}
	defer stmt.Release()

	var exec Exec
	defer exec.Release()

	// Run 1: single-threaded on small segment (populates denseCols with 32 rows).
	exec.Options.Workers = 1
	cur, err := stmt.RunInto(&exec, smallSrc, nil)
	if err != nil {
		t.Fatalf("small RunInto: %v", err)
	}
	if !cur.Next() || string(cur.Cell(0).JSON()) != "0" {
		t.Fatalf("small result unexpected")
	}

	// Run 2: parallel workers on large segment reusing the same Exec/Workspace.
	exec.Options.Workers = 4
	cur, err = stmt.RunInto(&exec, largeSrc, nil)
	if err != nil {
		t.Fatalf("large RunInto: %v", err)
	}
	if !cur.Next() {
		t.Fatal("expected 1 row")
	}
	want := fmt.Sprint(wantLarge)
	if got := string(cur.Cell(0).JSON()); got != want {
		t.Fatalf("parallel COUNT(amount) = %s, want %s", got, want)
	}
	if got := string(cur.Cell(1).JSON()); got != want {
		t.Fatalf("parallel COUNT(*) = %s, want %s", got, want)
	}
}

func TestColumnBatchAccumulateNonAscendingAndDuplicateSelection(t *testing.T) {
	// The same workspace sees different selections with the same bounds.
	// Only columns within a reduction can reuse packed indexes. Duplicates
	// and out-of-order rows must still use the scalar path.
	const rows = 4100
	docs := make([]string, rows)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"amount":%d}`, i+1)
	}
	seg := buildColumnBatchTestSegment(t, docs)

	q := Select(Sum("/amount"), Min("/amount"), Max("/amount"), Count("/amount"))
	p, err := q.compile()
	if err != nil {
		t.Fatalf("compile: %v", err)
	}

	var w Workspace
	defer w.Release()
	w.aggregateBudget.begin(1 << 20)
	ctx := &w.ctx
	ctx.s, ctx.rows = seg, seg.Len()
	if err := ctx.extract(p, nil, &w); err != nil {
		t.Fatalf("extract: %v", err)
	}

	cases := []struct {
		name     string
		selected []int
		wantSum  string
		wantMin  string
		wantMax  string
		wantCnt  int
	}{
		{"first_chunk", []int{1, 3, 5}, "12", "2", "6", 3},
		{"changed_first_chunk", []int{0, 2, 4}, "9", "1", "5", 3},
		{"tail_only", []int{4096, 4099}, "8197", "4097", "4100", 2},
		{"first_and_last", []int{0, 1, 4099}, "4103", "1", "4100", 3},
		{
			name:     "non_ascending_cross_chunk",
			selected: []int{0, 4096, 10}, // amounts: 1 + 4097 + 11 = 4109
			wantSum:  "4109",
			wantMin:  "1",
			wantMax:  "4097",
			wantCnt:  3,
		},
		{
			name:     "duplicate_rows",
			selected: []int{2, 2, 2}, // amounts: 3 + 3 + 3 = 9
			wantSum:  "9",
			wantMin:  "3",
			wantMax:  "3",
			wantCnt:  3,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			accs := make([]aggAcc, len(p.columns))
			resetAggs(accs)
			if err := p.accumulateColumnBatch(accs, ctx, tc.selected, false, &w.aggregateBudget, &w); err != nil {
				t.Fatalf("accumulateColumnBatch: %v", err)
			}
			sumCell, err := w.exactSumCell(&accs[0])
			if err != nil {
				t.Fatalf("exactSumCell: %v", err)
			}
			if got := string(sumCell.JSON()); got != tc.wantSum {
				t.Fatalf("SUM = %s, want %s", got, tc.wantSum)
			}
			if got := string(accs[1].extremeCell().JSON()); got != tc.wantMin {
				t.Fatalf("MIN = %s, want %s", got, tc.wantMin)
			}
			if got := string(accs[2].extremeCell().JSON()); got != tc.wantMax {
				t.Fatalf("MAX = %s, want %s", got, tc.wantMax)
			}
			if got := accs[3].count; got != tc.wantCnt {
				t.Fatalf("COUNT = %d, want %d", got, tc.wantCnt)
			}
		})
	}
}

// TestNumericAggregateScaleAcrossSegmentsAndReuse checks PostgreSQL's SUM
// and AVG display scale through columnbatch segments, grouped and FILTER
// aggregation, and an Exec reused for integer input after decimal input:
// a stale display scale would print 3 as 3.00.
func TestNumericAggregateScaleAcrossSegmentsAndReuse(t *testing.T) {
	decimals := buildColumnBatchTestSegment(t, []string{
		`{"g":1,"n":1.50}`, `{"g":1,"n":2.250}`, `{"g":2,"n":2.25}`,
	})
	integers := buildColumnBatchTestSegment(t, []string{
		`{"g":1,"n":1}`, `{"g":1,"n":2}`, `{"g":2,"n":3}`,
	})
	for _, tc := range []struct {
		sql           string
		decimal, ints string
	}{
		{`SELECT SUM(n), AVG(n) FROM docs`,
			"6.000|2.0000000000000000", "6|2.0000000000000000"},
		{`SELECT g, SUM(n), AVG(n) FROM docs GROUP BY g ORDER BY g`,
			"1|3.750|1.8750000000000000;2|2.25|2.2500000000000000",
			"1|3|1.5000000000000000;2|3|3.0000000000000000"},
		{`SELECT SUM(n) FILTER (WHERE g = 1), AVG(n) FILTER (WHERE g = 1) FROM docs`,
			"3.750|1.8750000000000000", "3|1.5000000000000000"},
	} {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
		}
		var exec Exec
		for _, run := range []struct {
			src  *store.Segment
			want string
		}{{decimals, tc.decimal}, {integers, tc.ints}, {decimals, tc.decimal}} {
			cur, err := stmt.RunInto(&exec, FromSegment(run.src), nil)
			if err != nil {
				t.Fatalf("RunInto(%q): %v", tc.sql, err)
			}
			width := strings.Count(tc.decimal, "|")/(strings.Count(tc.decimal, ";")+1) + 1
			var rows []string
			for _, row := range collectCursorMatrix(t, &cur, width) {
				var cells []string
				for _, cell := range row {
					cells = append(cells, string(cell.JSON()))
				}
				rows = append(rows, strings.Join(cells, "|"))
			}
			if got := strings.Join(rows, ";"); got != run.want {
				t.Fatalf("%s = %s, want %s", tc.sql, got, run.want)
			}
		}
		exec.Release()
		stmt.Release()
	}
}
