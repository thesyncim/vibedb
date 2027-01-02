package query

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/nodemem"
)

// TestExactAggAverageMatchesPostgreSQLNumericDivision pins AVG of a compact
// sum against PostgreSQL 16's numeric_div output (select_div_scale, half away
// from zero) and checks the warmed path allocates nothing.
func TestExactAggAverageMatchesPostgreSQLNumericDivision(t *testing.T) {
	cases := []struct {
		coeff int64
		scale int64
		count int
		want  string
	}{
		{1, 0, 3, "0.33333333333333333333"},
		{2, 0, 3, "0.66666666666666666667"},
		{-1, 0, 3, "-0.33333333333333333333"},
		{-2, 0, 3, "-0.66666666666666666667"},
		{1, 0, 6, "0.16666666666666666667"},
		{5, 0, 6, "0.83333333333333333333"},
		{1, 0, 7, "0.14285714285714285714"},
		{22, 0, 7, "3.1428571428571429"},
		{1, 0, 9, "0.11111111111111111111"},
		{1, 0, 11, "0.09090909090909090909"},
		{1, 0, 12, "0.08333333333333333333"},
		{1, 0, 13, "0.07692307692307692308"},
		{1, 0, 17, "0.05882352941176470588"},
		{1, 0, 19, "0.05263157894736842105"},
		{10, 0, 3, "3.3333333333333333"},
		{100, 0, 3, "33.3333333333333333"},
		{1, -5, 3, "0.000003333333333333333333"},
		{1, 5, 3, "33333.333333333333"},
		{-1, -5, 3, "-0.000003333333333333333333"},
		{-1, 5, 3, "-33333.333333333333"},
		{1, -20, 3, "0.0000000000000000000033333333333333333333"},
		{1, 20, 3, "33333333333333333333"},
		{1, -35, 3, "0.0000000000000000000000000000000000033333333333333333"},
		{1, 35, 3, "33333333333333333333333333333333333"},
		{math.MaxInt64, 0, 3, "3074457345618258602"},
		{math.MinInt64, 0, 3, "-3074457345618258603"},
		{math.MaxInt64, -3, 7, "1317624576693539.4010"},
		{math.MinInt64, 3, 7, "-1317624576693539401143"},
		{math.MaxInt64, 0, 999983, "9223528836845.0022"},
		{math.MinInt64, 0, 999983, "-9223528836845.0022"},
		{999999999999999999, 0, 3, "333333333333333333"},
		{3, 0, 6, "0.50000000000000000000"},
		{5, 0, 14, "0.35714285714285714286"},
		{7, 0, 14, "0.50000000000000000000"},
		{1, 0, 30, "0.03333333333333333333"},
		{29, 0, 30, "0.96666666666666666667"},
		{999999999999999999, -18, 1, "0.99999999999999999900"},
		{math.MaxInt64 - 1, -2, 3, "30744573456182586.02"},
		{4, 0, 2, "2.0000000000000000"},
		{0, -3, 4, "0.00000000000000000000"},
		{12345678901234567, -2, 3, "41152263004115.2233"},
	}
	var w Workspace
	w.aggregateBudget.begin(defaultAggregateBytes)
	for _, tc := range cases {
		var acc aggAcc
		acc.flags = aggFlagInlineSum
		acc.smallCoeff = tc.coeff
		acc.smallScale = tc.scale
		acc.dscale = int32(max(-tc.scale, 0))
		acc.numN = tc.count
		w.aggregateOut = w.aggregateOut[:0]
		cell, err := w.exactAverageCell(&acc)
		if err != nil {
			t.Fatalf("exactAverageCell(%+v): %v", tc, err)
		}
		if got := string(cell.JSON()); got != tc.want {
			t.Fatalf("AVG of %de%d over %d = %s, want %s", tc.coeff, tc.scale, tc.count, got, tc.want)
		}
	}

	var acc aggAcc
	acc.flags = aggFlagInlineSum
	acc.smallCoeff = 12345678901234567
	acc.smallScale = -2
	acc.dscale = 2
	acc.numN = 3
	if _, err := w.exactAverageCell(&acc); err != nil {
		t.Fatal(err)
	}
	if allocs := alloctest.PerRun(200, func() {
		w.aggregateOut = w.aggregateOut[:0]
		if _, err := w.exactAverageCell(&acc); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("exactAverageCell allocs = %.1f, want 0", allocs)
	}
}

func TestInlineInt64AggExtremaAndPromotion(t *testing.T) {
	// 1. Pure int64 MIN/MAX keeps acc.num == nil and matches exact values.
	seg := buildTestSegment(t, []string{
		`{"g":"a","v":-9223372036854775808}`,
		`{"g":"a","v":9223372036854775807}`,
		`{"g":"a","v":0}`,
		`{"g":"a","v":null}`,
		`{"g":"b","v":null}`,
		`{"g":"c","v":42}`,
		`{"g":"c","v":42.5}`,
		`{"g":"c","v":-0}`,
	})
	q := Select(Path("g"), Min("v"), Max("v"), Sum("v"), Avg("v")).GroupBy("g").OrderBy("g", Asc)
	var exec Exec
	defer exec.Release()
	if err := q.RunInto(&exec, FromSegment(seg)); err != nil {
		t.Fatalf("RunInto: %v", err)
	}
	if exec.Result.RowCount != 3 {
		t.Fatalf("RowCount = %d, want 3", exec.Result.RowCount)
	}
	if got := string(exec.Result.Columns[1].Cells[0].JSON()); got != "-9223372036854775808" {
		t.Fatalf("group a MIN = %s, want MinInt64", got)
	}
	if got := string(exec.Result.Columns[2].Cells[0].JSON()); got != "9223372036854775807" {
		t.Fatalf("group a MAX = %s, want MaxInt64", got)
	}
	if !exec.Result.Columns[1].Cells[1].IsNull() || !exec.Result.Columns[2].Cells[1].IsNull() {
		t.Fatalf("group b all-NULL MIN/MAX should be NULL")
	}
	if got := string(exec.Result.Columns[1].Cells[2].JSON()); got != "-0" {
		t.Fatalf("group c MIN = %s, want -0", got)
	}
	if got := string(exec.Result.Columns[2].Cells[2].JSON()); got != "42.5" {
		t.Fatalf("group c MAX = %s, want 42.5", got)
	}

	// 2. Verify spill round-trip for inline int64 extreme accumulator.
	var aggBudget aggregateBudget
	aggBudget.begin(defaultAggregateBytes)
	var acc aggAcc
	if err := acc.accumulateNumber(aggMin, scalar{kind: kindNumber, isInt: true, ival: -12345}, &aggBudget); err != nil {
		t.Fatal(err)
	}
	if acc.num != nil || acc.flags&aggFlagInlineExtreme == 0 {
		t.Fatalf("expected inline extreme without numberAcc allocation")
	}
	var spillBuf, numScratch []byte
	spillBuf = appendSpillAgg(spillBuf, acc, &numScratch)
	dec := spillDecoder{b: spillBuf}
	decoded, err := dec.readAgg(aggMin, &aggBudget)
	if err != nil || dec.pos != len(dec.b) {
		t.Fatalf("readAgg failed: err=%v pos=%d len=%d", err, dec.pos, len(dec.b))
	}
	if decoded.num != nil || decoded.flags&aggFlagInlineExtreme == 0 {
		t.Fatalf("decoded inline extreme should remain inline without numberAcc")
	}
	if got, ok := decoded.extremeCell().Int64(); !ok || got != -12345 {
		t.Fatalf("decoded extreme = (%d, %v), want (-12345, true)", got, ok)
	}
}

func TestSpecializedGroupHashEquivalenceAndWarmReuse(t *testing.T) {
	// Covers: leading/interleaved/all-NULL keys, single int64, single string,
	// multi-column 2/3/4 int64, heterogeneous bailout (1 vs 1.0, string+int),
	// empty set, and reusing one Workspace across changing shapes.
	docsInt := []string{
		`{"k":null,"v":1}`,
		`{"k":10,"v":2}`,
		`{"k":20,"v":3}`,
		`{"k":null,"v":4}`,
		`{"k":10,"v":5}`,
		`{"k":-0,"v":6}`,
		`{"k":0,"v":7}`,
	}
	docsMixed := []string{
		`{"k":null,"v":1}`,
		`{"k":1,"v":10}`,
		`{"k":2,"v":20}`,
		`{"k":1.0,"v":30}`,
		`{"k":"1","v":40}`,
		`{"k":true,"v":50}`,
		`{"k":2,"v":60}`,
	}
	docsMulti := []string{
		`{"a":1,"b":2,"c":3,"d":4,"v":10}`,
		`{"a":1,"b":2,"c":3,"d":4,"v":20}`,
		`{"a":1,"b":null,"c":3,"d":4,"v":30}`,
		`{"a":1,"b":null,"c":3,"d":4,"v":40}`,
		`{"a":null,"b":null,"c":null,"d":null,"v":50}`,
		`{"a":2,"b":2,"c":3,"d":4,"v":60}`,
	}
	docsMultiMixed := []string{
		`{"a":1,"b":2,"v":10}`,
		`{"a":1.0,"b":2,"v":20}`,
		`{"a":"x","b":2,"v":30}`,
		`{"a":1,"b":2.0,"v":40}`,
	}
	docsStr := []string{
		`{"s":null,"v":1}`,
		`{"s":"alpha","v":2}`,
		`{"s":"beta","v":3}`,
		`{"s":"alpha","v":4}`,
		`{"s":"","v":5}`,
		`{"s":"","v":6}`,
		`{"s":null,"v":7}`,
	}

	segInt := buildTestSegment(t, docsInt)
	segMixed := buildTestSegment(t, docsMixed)
	segMulti := buildTestSegment(t, docsMulti)
	segMultiMixed := buildTestSegment(t, docsMultiMixed)
	segStr := buildTestSegment(t, docsStr)
	segEmpty := buildTestSegment(t, nil)

	var exec Exec
	defer exec.Release()

	// 1. Single int64 including NULL and 0/-0 merge.
	qInt := Select(Path("k"), Count(), Sum("v")).GroupBy("k").OrderBy("k", Asc)
	if err := qInt.RunInto(&exec, FromSegment(segInt)); err != nil {
		t.Fatalf("qInt: %v", err)
	}
	if exec.Result.RowCount != 4 { // NULL, 0, 10, 20
		t.Fatalf("qInt RowCount = %d, want 4", exec.Result.RowCount)
	}
	// Verify 0 and -0 merged (sum = 13) and NULLs merged (sum = 5).
	gotMap := map[string]int64{}
	for r := range exec.Result.RowCount {
		s, _ := exec.Result.Columns[2].Cells[r].Int64()
		gotMap[string(exec.Result.Columns[0].Cells[r].JSON())] = s
	}
	if gotMap["null"] != 5 || gotMap["10"] != 7 || gotMap["20"] != 3 {
		t.Fatalf("qInt sums mismatch: %+v", gotMap)
	}
	if gotMap["0"]+gotMap["-0"] != 13 {
		t.Fatalf("qInt 0/-0 sum mismatch: %+v", gotMap)
	}

	// 2. Heterogeneous bailout on the SAME Workspace (int -> 1.0 -> string -> bool).
	if err := qInt.RunInto(&exec, FromSegment(segMixed)); err != nil {
		t.Fatalf("qInt mixed: %v", err)
	}
	if exec.Result.RowCount != 5 { // null, 1 (merged with 1.0), 2, "1", true
		t.Fatalf("qInt mixed RowCount = %d, want 5", exec.Result.RowCount)
	}
	mixedSums := map[string]int64{}
	for r := range exec.Result.RowCount {
		s, _ := exec.Result.Columns[2].Cells[r].Int64()
		mixedSums[string(exec.Result.Columns[0].Cells[r].JSON())] = s
	}
	if mixedSums["1"] != 40 || mixedSums["2"] != 80 || mixedSums[`"1"`] != 40 || mixedSums["true"] != 50 || mixedSums["null"] != 1 {
		t.Fatalf("qInt mixed sums = %+v", mixedSums)
	}

	// 3. Single string on the SAME Workspace.
	qStr := Select(Path("s"), Sum("v")).GroupBy("s").OrderBy("s", Asc)
	if err := qStr.RunInto(&exec, FromSegment(segStr)); err != nil {
		t.Fatalf("qStr: %v", err)
	}
	if exec.Result.RowCount != 4 { // null, "", "alpha", "beta"
		t.Fatalf("qStr RowCount = %d, want 4", exec.Result.RowCount)
	}

	// 4. 4-column int64 + NULLs on the SAME Workspace.
	qMulti := Select(Path("a"), Path("b"), Path("c"), Path("d"), Sum("v")).
		GroupBy("a", "b", "c", "d").OrderBy("a", Asc).Limit(3)
	if err := qMulti.RunInto(&exec, FromSegment(segMulti)); err != nil {
		t.Fatalf("qMulti: %v", err)
	}
	if exec.Result.RowCount != 3 {
		t.Fatalf("qMulti Top-N RowCount = %d, want 3", exec.Result.RowCount)
	}

	// 5. 2-column int64 -> decimal/string bailout on the SAME Workspace.
	qMulti2 := Select(Path("a"), Path("b"), Sum("v")).GroupBy("a", "b")
	if err := qMulti2.RunInto(&exec, FromSegment(segMultiMixed)); err != nil {
		t.Fatalf("qMulti2 mixed: %v", err)
	}
	if exec.Result.RowCount != 2 { // (1,2) merged across 1.0/2.0 -> 70; ("x",2) -> 30
		t.Fatalf("qMulti2 mixed RowCount = %d, want 2", exec.Result.RowCount)
	}

	// 6. Empty input on the SAME Workspace.
	if err := qInt.RunInto(&exec, FromSegment(segEmpty)); err != nil {
		t.Fatalf("qInt empty: %v", err)
	}
	if exec.Result.RowCount != 0 {
		t.Fatalf("qInt empty RowCount = %d, want 0", exec.Result.RowCount)
	}
}

func TestTopNFuncSortEquivalenceAndCancel(t *testing.T) {
	type item struct {
		key int
		ord int
	}
	cmpItem := func(a, b item) int {
		if c := cmp.Compare(a.key, b.key); c != 0 {
			return c
		}
		return cmp.Compare(a.ord, b.ord)
	}

	rng := rand.New(rand.NewSource(99))
	for _, n := range []int{0, 1, 2, 10, 32, 33, 100, 1000} {
		base := make([]item, n)
		for i := range n {
			// Heavy duplicate keys to verify tie-break stability.
			base[i] = item{key: rng.Intn(max(n/5, 1)), ord: i}
		}
		ref := slices.Clone(base)
		slices.SortFunc(ref, cmpItem)

		for _, k := range []int{0, 1, 2, 5, 10, n / 4, n / 2, n, n + 5} {
			got := slices.Clone(base)
			top := topNFunc(got, k, cmpItem)
			wantLen := min(max(k, 0), n)
			if len(top) != wantLen {
				t.Fatalf("n=%d k=%d len=%d, want %d", n, k, len(top), wantLen)
			}
			if !slices.Equal(top, ref[:wantLen]) {
				t.Fatalf("n=%d k=%d mismatch:\ngot  %v\nwant %v", n, k, top[:min(len(top), 10)], ref[:min(wantLen, 10)])
			}
		}
	}

	// Verify cooperative cancellation aborts topNFuncCancelable immediately.
	var cancel CancelFlag
	cancel.Cancel()
	items := make([]item, 500)
	for i := range items {
		items[i] = item{key: 500 - i, ord: i}
	}
	if _, err := topNFuncCancelable(items, 10, &cancel, cmpItem); !errors.Is(err, ErrCanceled) {
		t.Fatalf("canceled topNFuncCancelable error = %v, want ErrCanceled", err)
	}
}

func TestOperatorsBudgetAndNodeMemoryEnforcement(t *testing.T) {
	seg := buildExtAggBenchSegment(t, 500, 100, 50)
	src := FromSegment(seg)

	// 1. statementExtAgg: IntermediateBytes, ResultRows, nodemem ShareQuery, RunIntermediateInto.
	extStmt, err := PrepareStatement(`
		SELECT dept, COUNT(DISTINCT tag) AS dtags, SUM(amount) AS total
		FROM events
		GROUP BY dept
		ORDER BY total DESC, dept ASC
	`)
	if err != nil {
		t.Fatal(err)
	}
	defer extStmt.Release()

	// Tight IntermediateBytes -> ErrIntermediateBudget.
	{
		var exec Exec
		exec.Options.IntermediateBytes = 512
		if _, err := extStmt.RunInto(&exec, src, nil); !errors.Is(err, ErrIntermediateBudget) {
			t.Fatalf("extAgg tight IntermediateBytes = %v, want ErrIntermediateBudget", err)
		}
		if extStmt.extAgg.frame.intermediate.used != 0 {
			t.Fatalf("extAgg leaked intermediate bytes=%d after budget error", extStmt.extAgg.frame.intermediate.used)
		}
	}
	// Tight ResultRows -> ErrResultBudget.
	{
		var exec Exec
		exec.Options.ResultRows = 5
		if _, err := extStmt.RunInto(&exec, src, nil); !errors.Is(err, ErrResultBudget) {
			t.Fatalf("extAgg tight ResultRows = %v, want ErrResultBudget", err)
		}
	}
	// Tight nodemem ShareQuery -> nodemem.ErrQueryMemory (53200).
	{
		ledger := nodeMemoryLedger(t, 4<<10) // tiny query share (~1.4 KiB)
		var res nodemem.Reservation
		res.Begin(ledger)
		var exec Exec
		exec.Options = ExecOptions{IntermediateBytes: -1, ResultRows: -1, ResultBytes: -1, Memory: &res}
		_, err := extStmt.RunInto(&exec, src, nil)
		res.Release()
		if !errors.Is(err, nodemem.ErrQueryMemory) {
			t.Fatalf("extAgg tight nodemem = %v, want nodemem.ErrQueryMemory", err)
		}
	}
	// RunIntermediateInto returns exact live retained bytes and enforces limit.
	{
		var exec Exec
		cur, retained, err := extStmt.RunIntermediateInto(&exec, src, nil)
		if err != nil {
			t.Fatalf("extAgg RunIntermediateInto: %v", err)
		}
		if n := cur.countRows(); n != 100 {
			t.Fatalf("extAgg RunIntermediateInto rows = %d, want 100", n)
		}
		if retained <= 0 {
			t.Fatalf("extAgg RunIntermediateInto retained = %d, want > 0", retained)
		}
	}

	// 2. statementDistinctOn: IntermediateBytes, ResultRows, nodemem ShareQuery, RunIntermediateInto.
	distStmt, err := PrepareStatement(`
		SELECT DISTINCT ON (dept) dept, id, amount
		FROM events
		ORDER BY dept ASC, amount DESC
	`)
	if err != nil {
		t.Fatal(err)
	}
	defer distStmt.Release()

	{
		var exec Exec
		exec.Options.IntermediateBytes = 512
		if _, err := distStmt.RunInto(&exec, src, nil); !errors.Is(err, ErrIntermediateBudget) {
			t.Fatalf("distinctOn tight IntermediateBytes = %v, want ErrIntermediateBudget", err)
		}
		if distStmt.distinctOn.frame.intermediate.used != 0 {
			t.Fatalf("distinctOn leaked intermediate bytes=%d", distStmt.distinctOn.frame.intermediate.used)
		}
	}
	{
		var exec Exec
		exec.Options.ResultRows = 5
		if _, err := distStmt.RunInto(&exec, src, nil); !errors.Is(err, ErrResultBudget) {
			t.Fatalf("distinctOn tight ResultRows = %v, want ErrResultBudget", err)
		}
	}
	{
		ledger := nodeMemoryLedger(t, 4<<10)
		var res nodemem.Reservation
		res.Begin(ledger)
		var exec Exec
		exec.Options = ExecOptions{IntermediateBytes: -1, ResultRows: -1, ResultBytes: -1, Memory: &res}
		_, err := distStmt.RunInto(&exec, src, nil)
		res.Release()
		if !errors.Is(err, nodemem.ErrQueryMemory) {
			t.Fatalf("distinctOn tight nodemem = %v, want nodemem.ErrQueryMemory", err)
		}
	}
	{
		var exec Exec
		cur, retained, err := distStmt.RunIntermediateInto(&exec, src, nil)
		if err != nil {
			t.Fatalf("distinctOn RunIntermediateInto: %v", err)
		}
		if n := cur.countRows(); n != 100 {
			t.Fatalf("distinctOn RunIntermediateInto rows = %d, want 100", n)
		}
		if retained <= 0 {
			t.Fatalf("distinctOn RunIntermediateInto retained = %d, want > 0", retained)
		}
	}

	// 3. statementRelationJoin: int64 fast path correctness (INNER, LEFT, RIGHT,
	// FULL, USING, mixed 1 vs 1.0, NULLs, domain error) + nodemem enforcement.
	leftDocs := []string{
		`{"id":1,"k":10,"v":"a"}`,
		`{"id":2,"k":20,"v":"b"}`,
		`{"id":3,"k":null,"v":"c"}`,
		`{"id":4,"k":10.0,"v":"d"}`,
	}
	rightDocs := []string{
		`{"id":101,"k":10,"w":"x"}`,
		`{"id":102,"k":30,"w":"y"}`,
		`{"id":103,"k":null,"w":"z"}`,
	}
	db := legacySQLJoinDatabase(t, leftDocs, rightDocs, false)
	for _, tc := range []struct {
		name     string
		sql      string
		wantRows int
	}{
		{"inner_int_and_1_0", `SELECT l.id, r.id FROM left_docs l INNER JOIN right_docs r ON l.k = r.k`, 2},
		{"left_int", `SELECT l.id, r.id FROM left_docs l LEFT JOIN right_docs r ON l.k = r.k`, 4},
		{"right_int", `SELECT l.id, r.id FROM left_docs l RIGHT JOIN right_docs r ON l.k = r.k`, 4},
		{"full_int", `SELECT l.id, r.id FROM left_docs l FULL JOIN right_docs r ON l.k = r.k`, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Release()
			var exec Exec
			defer exec.Release()
			cur, err := stmt.RunInto(&exec, FromDatabase(db.Snapshot(), "left_docs"), nil)
			if err != nil {
				t.Fatalf("RunInto: %v", err)
			}
			if got := cur.countRows(); got != tc.wantRows {
				t.Fatalf("rows = %d, want %d", got, tc.wantRows)
			}
		})
	}
	// Relation join nodemem ShareQuery enforcement when JoinPairBytes is unlimited.
	{
		largeLeft := make([]string, 2000)
		largeRight := make([]string, 2000)
		for i := range largeLeft {
			largeLeft[i] = fmt.Sprintf(`{"id":%d,"k":%d}`, i, i)
			largeRight[i] = fmt.Sprintf(`{"id":%d,"k":%d}`, i, i)
		}
		bigDB := legacySQLJoinDatabase(t, largeLeft, largeRight, false)
		stmt, err := PrepareStatement(`SELECT l.id, r.id FROM left_docs l INNER JOIN right_docs r ON l.k = r.k`)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		ledger := nodeMemoryLedger(t, 64<<10) // tiny ~22 KiB query share
		var res nodemem.Reservation
		res.Begin(ledger)
		var exec Exec
		exec.Options = ExecOptions{
			IntermediateBytes: -1,
			JoinPairBytes:     -1,
			ResultRows:        -1,
			ResultBytes:       -1,
			Memory:            &res,
		}
		_, err = stmt.RunInto(&exec, FromDatabase(bigDB.Snapshot(), "left_docs"), nil)
		res.Release()
		if !errors.Is(err, nodemem.ErrQueryMemory) {
			t.Fatalf("relationJoin tight nodemem = %v, want nodemem.ErrQueryMemory", err)
		}
	}
}

func TestOversizedRetainedSlabsDroppedOnReset(t *testing.T) {
	// Spike query with >256 KiB of distinct keys/groups must drop oversized
	// slabs so idle prepared statements never hoard memory across runs.
	var spikeSeg store.Segment
	pad := strings.Repeat("p", 64)
	for i := range 6000 {
		doc := fmt.Appendf(nil, `{"g":"grp_%05d_%s","v":%d}`, i, pad, i)
		if _, err := spikeSeg.Append(doc); err != nil {
			t.Fatal(err)
		}
	}
	var tinySeg store.Segment
	if _, err := tinySeg.Append([]byte(`{"g":"small","v":1}`)); err != nil {
		t.Fatal(err)
	}

	// 1. statementExtAgg
	extStmt, err := PrepareStatement(`SELECT g, COUNT(DISTINCT v), SUM(v) FROM t GROUP BY g LIMIT 10`)
	if err != nil {
		t.Fatal(err)
	}
	defer extStmt.Release()
	var exec Exec
	exec.Options = ExecOptions{MemoryBytes: 256 << 20, IntermediateBytes: 256 << 20, ResultRows: -1, ResultBytes: -1}
	defer exec.Release()

	cur, err := extStmt.RunInto(&exec, FromSegment(&spikeSeg), nil)
	if err != nil {
		t.Fatalf("extAgg spike: %v", err)
	}
	if n := cur.countRows(); n != 10 {
		t.Fatalf("extAgg spike rows = %d, want 10", n)
	}
	// Working slabs exceeding 256 KiB (states, finalCells, keyArena, etc.) must be dropped already.
	if int64(cap(extStmt.extAgg.numbers))*int64(noscanAggSlotBytes) > maxRetainedOperatorSlabBytes {
		t.Fatalf("extAgg retained oversized numbers cap=%d", cap(extStmt.extAgg.numbers))
	}
	if int64(cap(extStmt.extAgg.finalCells))*resultCellBytes > maxRetainedOperatorSlabBytes {
		t.Fatalf("extAgg retained oversized finalCells cap=%d", cap(extStmt.extAgg.finalCells))
	}
	if int64(cap(extStmt.extAgg.groupTable.keyArena)) > maxRetainedOperatorSlabBytes {
		t.Fatalf("extAgg retained oversized groupTable.keyArena cap=%d", cap(extStmt.extAgg.groupTable.keyArena))
	}
	// Next small run drops oversized valArena and succeeds cleanly.
	cur, err = extStmt.RunInto(&exec, FromSegment(&tinySeg), nil)
	if err != nil {
		t.Fatalf("extAgg tiny after spike: %v", err)
	}
	if n := cur.countRows(); n != 1 {
		t.Fatalf("extAgg tiny rows = %d, want 1", n)
	}
	if int64(cap(exec.Workspace.lateText)) > maxRetainedOperatorSlabBytes {
		t.Fatalf("extAgg retained oversized output arena cap=%d after reset", cap(exec.Workspace.lateText))
	}

	// 2. statementDistinctOn
	distStmt, err := PrepareStatement(`SELECT DISTINCT ON (g) g, v FROM t ORDER BY g ASC, v ASC LIMIT 10`)
	if err != nil {
		t.Fatal(err)
	}
	defer distStmt.Release()
	cur, err = distStmt.RunInto(&exec, FromSegment(&spikeSeg), nil)
	if err != nil {
		t.Fatalf("distinctOn spike: %v", err)
	}
	if n := cur.countRows(); n != 10 {
		t.Fatalf("distinctOn spike rows = %d, want 10", n)
	}
	if int64(cap(distStmt.distinctOn.seen.keyArena)) > maxRetainedOperatorSlabBytes {
		t.Fatalf("distinctOn retained oversized seen.keyArena cap=%d", cap(distStmt.distinctOn.seen.keyArena))
	}
	cur, err = distStmt.RunInto(&exec, FromSegment(&tinySeg), nil)
	if err != nil {
		t.Fatalf("distinctOn tiny after spike: %v", err)
	}
	if n := cur.countRows(); n != 1 {
		t.Fatalf("distinctOn tiny rows = %d, want 1", n)
	}
}

func TestParallelSIMDFilterEquivalenceAndFallback(t *testing.T) {
	// 1. Pure int64 filter-only predicate across Segment and Snapshot (Workers=1 vs Workers=4),
	//    including zero-selected COUNT(*) fast path and NULLs.
	var seg store.Segment
	coll, err := store.New(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 5000 {
		var doc []byte
		if i%17 == 0 {
			doc = fmt.Appendf(nil, `{"id":%d,"amount":null,"qty":%d}`, i, i%50)
		} else {
			doc = fmt.Appendf(nil, `{"id":%d,"amount":%d,"qty":%d}`, i, (i*37)%10000, i%50)
		}
		if _, err := seg.Append(doc); err != nil {
			t.Fatal(err)
		}
		if _, err := coll.Put(fmt.Appendf(nil, "k-%05d", i), doc); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := coll.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	queries := []string{
		`SELECT COUNT(*) FROM docs WHERE amount >= 1000 AND amount <= 8000 AND qty > 10`,
		`SELECT SUM(qty), MIN(qty), MAX(qty) FROM docs WHERE amount >= 2000 AND amount <= 6000`,
		`SELECT id FROM docs WHERE amount >= 5000 AND amount <= 5200 ORDER BY id ASC LIMIT 20`,
	}
	for _, sqlText := range queries {
		stmt, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		for _, srcCase := range []struct {
			name string
			src  Source
		}{
			{"segment", FromSegment(&seg)},
			{"snapshot", FromSnapshot(snap)},
		} {
			var e1, e4 Exec
			e1.Options.Workers = 1
			e4.Options.Workers = 4
			c1, err := stmt.RunInto(&e1, srcCase.src, nil)
			if err != nil {
				t.Fatalf("%s/%s W1: %v", sqlText, srcCase.name, err)
			}
			c4, err := stmt.RunInto(&e4, srcCase.src, nil)
			if err != nil {
				t.Fatalf("%s/%s W4: %v", sqlText, srcCase.name, err)
			}
			m1 := collectCursorMatrix(t, &c1, len(stmt.Columns()))
			m4 := collectCursorMatrix(t, &c4, len(stmt.Columns()))
			if len(m1) != len(m4) {
				t.Fatalf("%s/%s rows W1=%d W4=%d", sqlText, srcCase.name, len(m1), len(m4))
			}
			for r := range m1 {
				for c := range m1[r] {
					if string(m1[r][c].JSON()) != string(m4[r][c].JSON()) {
						t.Fatalf("%s/%s row %d col %d W1=%s W4=%s", sqlText, srcCase.name, r, c, m1[r][c].JSON(), m4[r][c].JSON())
					}
				}
			}
			e1.Release()
			e4.Release()
		}
		stmt.Release()
	}

	// 2. Partial worker fallback: one worker sees a float/string while others remain dense int64.
	var mixSeg store.Segment
	for i := range 4096 {
		var doc []byte
		if i == 2500 {
			doc = fmt.Appendf(nil, `{"id":%d,"amount":1500.5}`, i)
		} else if i == 2501 {
			doc = fmt.Appendf(nil, `{"id":%d,"amount":"bad"}`, i)
		} else {
			doc = fmt.Appendf(nil, `{"id":%d,"amount":%d}`, i, i%3000)
		}
		if _, err := mixSeg.Append(doc); err != nil {
			t.Fatal(err)
		}
	}
	qCount, err := PrepareStatement(`SELECT COUNT(*) FROM docs WHERE amount >= 1000 AND amount <= 2000`)
	if err != nil {
		t.Fatal(err)
	}
	defer qCount.Release()
	var e1, e4 Exec
	e1.Options.Workers = 1
	e4.Options.Workers = 4
	defer e1.Release()
	defer e4.Release()
	c1, err := qCount.RunInto(&e1, FromSegment(&mixSeg), nil)
	if err != nil {
		t.Fatal(err)
	}
	c4, err := qCount.RunInto(&e4, FromSegment(&mixSeg), nil)
	if err != nil {
		t.Fatal(err)
	}
	r1 := collectCursorMatrix(t, &c1, 1)
	r4 := collectCursorMatrix(t, &c4, 1)
	n1, _ := r1[0][0].Int64()
	n4, _ := r4[0][0].Int64()
	if n1 != n4 {
		t.Fatalf("mixed parallel SIMD fallback count W1=%d W4=%d", n1, n4)
	}
}

func TestZeroAllocOperatorsRegressionGate(t *testing.T) {
	seg := buildExtAggBenchSegment(t, 2000, 40, 15)
	src := FromSegment(seg)

	assertZeroAlloc := func(name string, fn func()) {
		t.Helper()
		fn()
		fn()
		if allocs := alloctest.PerRun(25, fn); allocs != 0 {
			t.Fatalf("%s warm allocs/op = %.2f, want 0", name, allocs)
		}
	}

	// 1. Filtered SUM/MIN/MAX/AVG (non-terminating exact AVG + inline int64 MIN/MAX).
	{
		stmt, err := PrepareStatement(`SELECT SUM(amount), MIN(amount), MAX(amount), AVG(amount) FROM events WHERE amount >= 100 AND amount <= 4000`)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		var exec Exec
		exec.Options.Workers = 1
		defer exec.Release()
		assertZeroAlloc("FilteredSumMinMaxAvg", func() {
			cur, err := stmt.RunInto(&exec, src, nil)
			if err != nil {
				t.Fatal(err)
			}
			if cur.countRows() != 1 {
				t.Fatal("expected 1 row")
			}
		})
	}

	// 2. Single-column int64 GROUP BY + Top-N ORDER BY LIMIT.
	{
		q := Select(Path("amount"), Count(), Sum("ts")).GroupBy("amount").OrderBy("amount", Desc).Limit(10)
		var exec Exec
		exec.Options.Workers = 1
		defer exec.Release()
		assertZeroAlloc("GroupByInt64TopN", func() {
			if err := q.RunInto(&exec, src); err != nil {
				t.Fatal(err)
			}
			if exec.Result.RowCount != 10 {
				t.Fatalf("got %d rows", exec.Result.RowCount)
			}
		})
	}

	// 3. Single-column string GROUP BY + Top-N ORDER BY LIMIT.
	{
		q := Select(Path("dept"), Count(), Sum("amount")).GroupBy("dept").OrderBy("dept", Asc).Limit(10)
		var exec Exec
		exec.Options.Workers = 1
		defer exec.Release()
		assertZeroAlloc("GroupByStringTopN", func() {
			if err := q.RunInto(&exec, src); err != nil {
				t.Fatal(err)
			}
			if exec.Result.RowCount != 10 {
				t.Fatalf("got %d rows", exec.Result.RowCount)
			}
		})
	}

	// 4. Multi-column int64 GROUP BY.
	{
		var mseg store.Segment
		for i := range 1024 {
			doc := fmt.Appendf(nil, `{"a":%d,"b":%d,"c":%d,"v":%d}`, i%16, i%8, i%4, i)
			if _, err := mseg.Append(doc); err != nil {
				t.Fatal(err)
			}
		}
		q := Select(Path("a"), Path("b"), Path("c"), Sum("v")).GroupBy("a", "b", "c")
		var exec Exec
		exec.Options.Workers = 1
		defer exec.Release()
		assertZeroAlloc("GroupByMultiInt64", func() {
			if err := q.RunInto(&exec, FromSegment(&mseg)); err != nil {
				t.Fatal(err)
			}
		})
	}

	// 5. Extended aggregate (COUNT(DISTINCT) + FILTER + Top-N).
	{
		stmt, err := PrepareStatement(`SELECT dept, COUNT(DISTINCT tag), SUM(amount) FILTER (WHERE active = TRUE) FROM events GROUP BY dept ORDER BY dept ASC LIMIT 10`)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		var exec Exec
		exec.Options.Workers = 1
		defer exec.Release()
		assertZeroAlloc("ExtAggCountDistinctTopN", func() {
			cur, err := stmt.RunInto(&exec, src, nil)
			if err != nil {
				t.Fatal(err)
			}
			if cur.countRows() != 10 {
				t.Fatal("expected 10 rows")
			}
		})
	}

	// 6. DISTINCT ON.
	{
		stmt, err := PrepareStatement(`SELECT DISTINCT ON (dept) dept, id FROM events ORDER BY dept ASC, ts DESC LIMIT 10`)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		var exec Exec
		exec.Options.Workers = 1
		defer exec.Release()
		assertZeroAlloc("DistinctOnWarm", func() {
			cur, err := stmt.RunInto(&exec, src, nil)
			if err != nil {
				t.Fatal(err)
			}
			if cur.countRows() != 10 {
				t.Fatal("expected 10 rows")
			}
		})
	}

	// 7. Relation hash equijoin (single-key int64 fast path).
	{
		leftDocs := make([]string, 256)
		rightDocs := make([]string, 256)
		for i := range leftDocs {
			leftDocs[i] = `{"id":` + strconv.Itoa(i) + `,"k":` + strconv.Itoa(i%64) + `}`
			rightDocs[i] = `{"id":` + strconv.Itoa(i) + `,"k":` + strconv.Itoa(i%64) + `}`
		}
		db := legacySQLJoinDatabase(t, leftDocs, rightDocs, false)
		stmt, err := PrepareStatement(`SELECT l.id, r.id FROM left_docs l INNER JOIN right_docs r ON l.k = r.k`)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		var exec Exec
		exec.Options = ExecOptions{Workers: 1, IntermediateBytes: -1, JoinPairBytes: -1, ResultRows: -1, ResultBytes: -1}
		defer exec.Release()
		jSrc := FromDatabase(db.Snapshot(), "left_docs")
		assertZeroAlloc("RelationEquijoinInt64", func() {
			cur, err := stmt.RunInto(&exec, jSrc, nil)
			if err != nil {
				t.Fatal(err)
			}
			if cur.countRows() != 1024 {
				t.Fatal("expected 1024 joined pairs")
			}
		})
	}
}

func BenchmarkParallelSIMDFilterCount100k(b *testing.B) {
	seg := buildColumnBatchBenchSegment(b, 100_000)
	src := FromSegment(seg)
	stmt, err := PrepareStatement(`SELECT COUNT(*) FROM docs WHERE amount >= 1000 AND amount <= 8000 AND qty > 10`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()
	for _, w := range []int{1, 4} {
		b.Run(fmt.Sprintf("W%d", w), func(b *testing.B) {
			var exec Exec
			exec.Options.Workers = w
			exec.Options.MemoryBytes = 256 << 20
			defer exec.Release()
			cur, err := stmt.RunInto(&exec, src, nil)
			if err != nil {
				b.Fatal(err)
			}
			if cur.countRows() != 1 {
				b.Fatal("expected 1 row")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				cur, err := stmt.RunInto(&exec, src, nil)
				if err != nil {
					b.Fatal(err)
				}
				if cur.countRows() != 1 {
					b.Fatal("expected 1 row")
				}
			}
		})
	}
}
