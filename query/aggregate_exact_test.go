package query

import (
	"errors"
	"math/big"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestExactNumericAggregatesBeyondFloat64(t *testing.T) {
	segment := aggregateSegment(t,
		`{"n":9007199254740993}`,
		`{"n":1}`,
		`{"n":-9007199254740994}`,
	)
	result, err := Select(Sum("n"), Min("n"), Max("n")).Run(FromSegment(segment))
	if err != nil {
		t.Fatal(err)
	}
	assertAggregateJSON(t, result, "sum(n)", "0")
	assertAggregateJSON(t, result, "min(n)", "-9007199254740994")
	assertAggregateJSON(t, result, "max(n)", "9007199254740993")
}

func TestExactSumCommonDecimals(t *testing.T) {
	segment := aggregateSegment(t,
		`{"n":0.1}`,
		`{"n":0.2}`,
		`{"n":9007199254740993.25}`,
		`{"n":-9007199254740993.00}`,
	)
	result, err := Select(Sum("n")).Run(FromSegment(segment))
	if err != nil {
		t.Fatal(err)
	}
	assertAggregateJSON(t, result, "sum(n)", "0.55")
}

func TestExactAveragePolicy(t *testing.T) {
	t.Run("finite result stays exact", func(t *testing.T) {
		result, err := Select(Avg("n")).Run(FromSegment(aggregateSegment(t,
			`{"n":1}`, `{"n":2}`,
		)))
		if err != nil {
			t.Fatal(err)
		}
		assertAggregateJSON(t, result, "avg(n)", "1.5")
	})

	t.Run("nonterminating result is 34 digit half even", func(t *testing.T) {
		result, err := Select(Avg("n")).Run(FromSegment(aggregateSegment(t,
			`{"n":1}`, `{"n":0}`, `{"n":0}`,
		)))
		if err != nil {
			t.Fatal(err)
		}
		assertAggregateJSON(t, result, "avg(n)", "0."+strings.Repeat("3", averageDigits))
	})

	for _, test := range []struct {
		name  string
		value string
		want  string
	}{
		{
			name:  "halfway retained digit even rounds down",
			value: "12345678901234567890123456789012345",
			want:  "12345678901234567890123456789012340",
		},
		{
			name:  "halfway retained digit odd rounds up",
			value: "12345678901234567890123456789012355",
			want:  "12345678901234567890123456789012360",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, err := Select(Avg("n")).Run(FromSegment(aggregateSegment(t,
				`{"n":`+test.value+`}`, `{"n":`+test.value+`}`,
			)))
			if err != nil {
				t.Fatal(err)
			}
			assertAggregateJSON(t, result, "avg(n)", test.want)
		})
	}
}

func TestExactAggregateHugeExponent(t *testing.T) {
	exponent := "1" + strings.Repeat("0", 96)
	segment := aggregateSegment(t,
		`{"n":1e`+exponent+`}`,
		`{"n":2e`+exponent+`}`,
	)
	result, err := Select(Sum("n"), Min("n"), Max("n")).Run(FromSegment(segment))
	if err != nil {
		t.Fatal(err)
	}
	assertAggregateJSON(t, result, "sum(n)", "3e"+exponent)
	assertAggregateJSON(t, result, "min(n)", "1e"+exponent)
	assertAggregateJSON(t, result, "max(n)", "2e"+exponent)
	if value, ok := result.Columns[0].Cells[0].Float64(); ok || value != 0 {
		t.Fatalf("Float64(huge exact SUM) = (%v,%v), want (0,false)", value, ok)
	}
}

func TestWideProjectedNumberFloat64DeclinesOverflow(t *testing.T) {
	exponent := "1" + strings.Repeat("0", 96)
	result, err := Select(Path("n")).Run(FromSegment(aggregateSegment(
		t, `{"n":1e`+exponent+`}`,
	)))
	if err != nil {
		t.Fatal(err)
	}
	cell := result.Columns[0].Cells[0]
	if got := string(cell.JSON()); got != "1e"+exponent {
		t.Fatalf("projected JSON = %s", got)
	}
	if value, ok := cell.Float64(); ok || value != 0 {
		t.Fatalf("Float64(projected huge number) = (%v,%v), want (0,false)", value, ok)
	}
}

func TestExactAggregateBudgetRejectsUnboundedAlignment(t *testing.T) {
	exponent := "1" + strings.Repeat("0", 96)
	segment := aggregateSegment(t,
		`{"n":1e`+exponent+`}`,
		`{"n":1}`,
	)
	query := Select(Sum("n"))
	var exec Exec
	exec.Options.AggregateBytes = 4096
	err := query.RunInto(&exec, FromSegment(segment))
	if !errors.Is(err, ErrAggregateBudget) {
		t.Fatalf("RunInto error = %v, want ErrAggregateBudget", err)
	}
	var budgetErr *AggregateBudgetError
	if !errors.As(err, &budgetErr) || budgetErr.Limit != exec.Options.AggregateBytes {
		t.Fatalf("RunInto error = %#v, want typed limit %d", err, exec.Options.AggregateBytes)
	}
}

func TestExactAggregateBudgetIsWholeExecutionAcrossGroups(t *testing.T) {
	segment := aggregateSegment(t,
		`{"g":"a","n":1}`,
		`{"g":"b","n":2}`,
	)
	query := Select(Path("g"), Sum("n")).GroupBy("g")
	var exec Exec
	exec.Options.AggregateBytes = 1024
	err := query.RunInto(&exec, FromSegment(segment))
	if !errors.Is(err, ErrAggregateBudget) {
		t.Fatalf("grouped RunInto error = %v, want ErrAggregateBudget", err)
	}
	var budgetErr *AggregateBudgetError
	if !errors.As(err, &budgetErr) || budgetErr.Used == 0 {
		t.Fatalf("grouped RunInto error = %#v, want a charged whole-execution budget", err)
	}
}

func TestAggregateBudgetOverflowFailsWithPositiveRequest(t *testing.T) {
	budget := aggregateBudget{limit: int64(^uint64(0) >> 1), epoch: 1}
	budget.used.Store(17)
	var lease aggregateLease
	err := lease.reserve(&budget, -1)
	var budgetErr *AggregateBudgetError
	if !errors.As(err, &budgetErr) {
		t.Fatalf("overflow reserve error = %v, want AggregateBudgetError", err)
	}
	if budgetErr.Requested <= 0 || budgetErr.Used != 17 {
		t.Fatalf("overflow reserve accounting = %+v", budgetErr)
	}
}

func TestExactGroupedAggregates(t *testing.T) {
	segment := aggregateSegment(t,
		`{"g":"a","n":9007199254740993}`,
		`{"g":"b","n":-9007199254740994}`,
		`{"g":"a","n":7}`,
		`{"g":"b","n":-6}`,
	)
	result, err := Select(Path("g"), Sum("n"), Avg("n"), Min("n"), Max("n")).
		GroupBy("g").
		OrderBy("g", Asc).
		Run(FromSegment(segment))
	if err != nil {
		t.Fatal(err)
	}
	assertColumnJSON(t, result, "g", `"a"`, `"b"`)
	assertColumnJSON(t, result, "sum(n)", "9007199254741000", "-9007199254741000")
	assertColumnJSON(t, result, "avg(n)", "4503599627370500", "-4503599627370500")
	assertColumnJSON(t, result, "min(n)", "7", "-9007199254740994")
	assertColumnJSON(t, result, "max(n)", "9007199254740993", "-6")
}

func TestExactAggregateHavingDoesNotRoundThroughFloat64(t *testing.T) {
	segment := aggregateSegment(t,
		`{"g":"above","n":9007199254740993}`,
		`{"g":"equal","n":9007199254740992}`,
	)
	statement, err := PrepareStatement(
		`SELECT g, SUM(n) FROM docs GROUP BY g ` +
			`HAVING SUM(n) > 9007199254740992 ORDER BY g`,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Release()
	var exec Exec
	cursor, err := statement.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cursor.Next() {
		t.Fatal("exact HAVING returned no row")
	}
	if got := string(cursor.Cell(0).JSON()); got != `"above"` {
		t.Fatalf("exact HAVING group = %s, want above", got)
	}
	if got := string(cursor.Cell(1).JSON()); got != "9007199254740993" {
		t.Fatalf("exact HAVING SUM = %s", got)
	}
	if cursor.Next() {
		t.Fatal("exact HAVING kept a value equal to its threshold")
	}
}

func TestExactIntegerSumWarmAllocations(t *testing.T) {
	segment := aggregateSegment(t,
		`{"n":9007199254740993}`,
		`{"n":7}`,
		`{"n":-3}`,
	)
	query := Select(Sum("n"))
	var exec Exec
	if err := query.RunInto(&exec, FromSegment(segment)); err != nil {
		t.Fatal(err)
	}
	if got := testing.AllocsPerRun(1_000, func() {
		if err := query.RunInto(&exec, FromSegment(segment)); err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("warmed exact integer SUM allocated %.2f times per run", got)
	}
	assertAggregateJSON(t, exec.Result, "sum(n)", "9007199254740997")
}

func TestExactDecimalSumWarmAllocations(t *testing.T) {
	segment := aggregateSegment(t,
		`{"n":0.1}`,
		`{"n":0.2}`,
		`{"n":0.3}`,
	)
	query := Select(Sum("n"))
	var exec Exec
	if err := query.RunInto(&exec, FromSegment(segment)); err != nil {
		t.Fatal(err)
	}
	if got := testing.AllocsPerRun(1_000, func() {
		if err := query.RunInto(&exec, FromSegment(segment)); err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("warmed exact decimal SUM allocated %.2f times per run", got)
	}
	assertAggregateJSON(t, exec.Result, "sum(n)", "0.6")
}

func TestExactAverageWarmAllocations(t *testing.T) {
	segment := aggregateSegment(t,
		`{"n":1}`,
		`{"n":2}`,
		`{"n":3}`,
	)
	query := Select(Avg("n"))
	var exec Exec
	if err := query.RunInto(&exec, FromSegment(segment)); err != nil {
		t.Fatal(err)
	}
	if got := testing.AllocsPerRun(1_000, func() {
		if err := query.RunInto(&exec, FromSegment(segment)); err != nil {
			panic(err)
		}
	}); got != 0 {
		t.Fatalf("warmed exact AVG allocated %.2f times per run", got)
	}
	assertAggregateJSON(t, exec.Result, "avg(n)", "2")
}

func TestExactAverageTrailingZeroNormalization(t *testing.T) {
	// Reproduces the 10x decimal-shift bug when normalizeBig strips trailing
	// zeros from a big coefficient and increments scale while leaving s.parse
	// un-truncated.
	cases := []struct {
		name string
		sum  string
		rows int
		want string
	}{
		{
			// 10.61 / 215 = 0.0493488372093023255813953488372093023...
			// 34th significant digit is '0', stripped by normalizeBig().
			name: "tpch_lt_0_1_trailing_zero",
			sum:  "10.61",
			rows: 215,
			want: "0.0493488372093023255813953488372093",
		},
		{
			name: "negative_lt_0_1_trailing_zero",
			sum:  "-10.61",
			rows: 215,
			want: "-0.0493488372093023255813953488372093",
		},
		{
			name: "lt_0_01_trailing_zero",
			sum:  "1.061",
			rows: 215,
			want: "0.00493488372093023255813953488372093",
		},
		{
			name: "gt_1_trailing_zero",
			sum:  "10610",
			rows: 215,
			want: "49.3488372093023255813953488372093",
		},
		{
			// 1 / 7000000000000000000000000000000000 * 7... pick a small
			// denominator whose 34-digit quotient ends in two zeros:
			// 10000 / 3333333333333333333333333333333333? Simpler:
			// 100 / 299 -> 0.334448160535117056856187290969899665...
			// 10.61 / 215 has 1 trailing zero; 3000000000000000000000000000000000 / 3 = 10^33 (demotes).
			// 1000000000000000000000000000000100 / 3 -> ...333333333333333333333333333333366.666...
			// 1000000000000000000000000000000000 + 300 = ...300 / 3 = ...100 (exact, 2 trailing zeros, 32 digits -> stays big!)
			name: "exact_big_multiple_trailing_zeros",
			sum:  "3000000000000000000000000000000300",
			rows: 3,
			want: "1000000000000000000000000000000100",
		},
		{
			// Rounding carry produces 3 trailing zeros in a 34-digit quotient
			// that stays big (>18 digits) and is < 0.1; before the fix this
			// shifted by 10^3 (1000x too large).
			name: "rounding_carry_multiple_trailing_zeros_lt_0_1",
			sum:  "0.030000000000000000000000000000029999",
			rows: 3,
			want: "0.01000000000000000000000000000001",
		},
		{
			// Scientific-notation AVG (< 0.1 scaled by 1e-5000) with trailing zero.
			name: "scientific_lt_0_1_trailing_zero",
			sum:  "10.61e-5000",
			rows: 215,
			want: "493488372093023255813953488372093e-5034",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			docs := make([]string, tc.rows)
			docs[0] = `{"n":` + tc.sum + `}`
			for i := 1; i < tc.rows; i++ {
				docs[i] = `{"n":0}`
			}
			result, err := Select(Avg("n")).Run(FromSegment(aggregateSegment(t, docs...)))
			if err != nil {
				t.Fatal(err)
			}
			assertAggregateJSON(t, result, "avg(n)", tc.want)

			// Verify against exact big.Rat within 0.5 ULP of 34 significant digits.
			num, ok := new(big.Rat).SetString(tc.sum)
			if !ok {
				t.Fatalf("invalid sum %q", tc.sum)
			}
			exact := new(big.Rat).Quo(num, big.NewRat(int64(tc.rows), 1))
			gotCell, _ := result.Column("avg(n)")
			gotRat, ok := new(big.Rat).SetString(string(gotCell.Cells[0].JSON()))
			if !ok {
				t.Fatalf("invalid avg JSON %q", string(gotCell.Cells[0].JSON()))
			}
			diff := new(big.Rat).Sub(gotRat, exact)
			diff.Abs(diff)
			// Relative error must be <= 1e-33 (34 significant digits half-even).
			absExact := new(big.Rat).Abs(exact)
			rel := new(big.Rat).Quo(diff, absExact)
			maxRel, _ := new(big.Rat).SetString("1e-33")
			if rel.Cmp(maxRel) > 0 {
				t.Fatalf("avg(n) = %s, relative error %s exceeds 1e-33 vs exact %s",
					string(gotCell.Cells[0].JSON()), rel.FloatString(40), exact.FloatString(40))
			}
		})
	}

	t.Run("big_sum_trailing_zero_fixed_and_scientific", func(t *testing.T) {
		result, err := Select(Sum("a"), Sum("b")).Run(FromSegment(aggregateSegment(t,
			`{"a":100000000000000000001,"b":100000000000000000001e5000}`,
			`{"a":100000000000000000009,"b":100000000000000000009e5000}`,
		)))
		if err != nil {
			t.Fatal(err)
		}
		assertAggregateJSON(t, result, "sum(a)", "200000000000000000010")
		assertAggregateJSON(t, result, "sum(b)", "20000000000000000001e5001")
	})
}

func aggregateSegment(t testing.TB, documents ...string) *store.Segment {
	t.Helper()
	segment := &store.Segment{}
	for _, document := range documents {
		if _, err := segment.Append([]byte(document)); err != nil {
			t.Fatalf("Append(%s): %v", document, err)
		}
	}
	return segment
}

func assertAggregateJSON(t testing.TB, result Result, column, want string) {
	t.Helper()
	got, ok := result.Column(column)
	if !ok || len(got.Cells) != 1 {
		t.Fatalf("column %q = (%v,%v), want one cell", column, got, ok)
	}
	if value := string(got.Cells[0].JSON()); value != want {
		t.Fatalf("%s = %s, want %s", column, value, want)
	}
}

func assertColumnJSON(t testing.TB, result Result, column string, want ...string) {
	t.Helper()
	got, ok := result.Column(column)
	if !ok || len(got.Cells) != len(want) {
		t.Fatalf("column %q = (%v,%v), want %d cells", column, got, ok, len(want))
	}
	for i := range want {
		if value := string(got.Cells[i].JSON()); value != want[i] {
			t.Fatalf("%s[%d] = %s, want %s", column, i, value, want[i])
		}
	}
}
