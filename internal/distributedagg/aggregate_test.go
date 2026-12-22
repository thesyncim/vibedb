package distributedagg

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	queryengine "github.com/thesyncim/vibedb/query"
)

// testCell is the cell of a JSON text, and a malformed number for any other.
func testCell(value string) queryengine.Cell { return borrowedCell([]byte(value)) }

func borrowedCell(value []byte) queryengine.Cell {
	cell, err := queryengine.ParseJSONCell(value)
	if err != nil {
		return queryengine.FloatSpellingCell(0, value)
	}
	return cell
}

func addRow(m *Merger, row []queryengine.Cell) error {
	rows := colwire.RowsOf(row)
	_, err := m.Add(&rows)
	return err
}

func cellText(rows colwire.Rows, row, column int) string { return rows.Cell(row, column).String() }

func isNull(rows colwire.Rows, row, column int) bool { return rows.Cell(row, column).IsNull() }

func TestMergerExactIdentityArithmeticAndInputOwnership(t *testing.T) {
	merger, err := NewMerger(
		[]Kind{None, Count, Sum, Min, Max}, []uint16{0}, 1<<20,
	)
	if err != nil {
		t.Fatal(err)
	}
	key := []byte(`1`)
	minimum := []byte(`2`)
	if err := addRow(merger, []queryengine.Cell{
		borrowedCell(key), testCell(`18446744073709551615`),
		testCell(`9223372036854775807`), borrowedCell(minimum), testCell(`3`),
	}); err != nil {
		t.Fatal(err)
	}
	copy(key, []byte(`9`))
	minimum[0] = '8'
	if err := addRow(merger, []queryengine.Cell{
		testCell(`1e0`), testCell(`1`), testCell(`1`), testCell(`1`), testCell(`10`),
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := merger.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if rows.Len() != 1 {
		t.Fatalf("groups = %d, want 1", rows.Len())
	}
	want := []string{`1`, `18446744073709551616`, `9223372036854775808`, `1`, `10`}
	for column := range want {
		if isNull(rows, 0, column) || cellText(rows, 0, column) != want[column] {
			t.Fatalf("column %d = %q/null=%v, want %q", column,
				cellText(rows, 0, column), isNull(rows, 0, column), want[column])
		}
	}
}

func TestMergeCellsFiniteDecimalAndNullIdentity(t *testing.T) {
	sum, err := MergeCells(Sum, []queryengine.Cell{
		testCell(`1.25`), testCell(`2.5`), queryengine.NullCell(), testCell(`-0.75`),
	}, 1<<20)
	// PostgreSQL's numeric sum keeps the largest input display scale.
	if err != nil || sum.IsNull() || sum.String() != "3.00" {
		t.Fatalf("SUM = %q/null=%v, %v; want 3.00", sum, sum.IsNull(), err)
	}
	empty, err := MergeCells(Sum, []queryengine.Cell{queryengine.NullCell()}, 1<<20)
	if err != nil || !empty.IsNull() {
		t.Fatalf("empty SUM = %+v, %v; want NULL", empty, err)
	}
}

func TestMergerRejectsUnboundedOrOverBudgetPrograms(t *testing.T) {
	if _, err := NewMerger([]Kind{None, Count}, []uint16{0}, 0); !errors.Is(err, ErrAggregate) {
		t.Fatalf("zero budget error = %v", err)
	}
	merger, err := NewMerger([]Kind{None, Count}, []uint16{0}, 256)
	if err != nil {
		t.Fatal(err)
	}
	if err := addRow(merger, []queryengine.Cell{testCell(`"a"`), testCell(`1`)}); !errors.Is(err, ErrLimit) {
		t.Fatalf("over-budget group error = %v", err)
	}
}

func TestMergerOverflowPromotionReserveAndEdgeCases(t *testing.T) {
	// Reserve on a tiny budget must clamp cleanly without bypassing ErrLimit.
	tiny, err := NewMerger([]Kind{None, Count}, []uint16{0}, 256)
	if err != nil {
		t.Fatal(err)
	}
	tiny.Reserve(1_000_000)
	if err := addRow(tiny, []queryengine.Cell{testCell(`"a"`), testCell(`1`)}); !errors.Is(err, ErrLimit) {
		t.Fatalf("over-budget group after Reserve = %v, want ErrLimit", err)
	}

	// Test int64 negative overflow, big.Int -> big.Rat promotion, -0, and MIN/MAX
	// mixing canonical int64 with decimals and wide numbers.
	merger, err := NewMerger([]Kind{None, Count, Sum, Min, Max}, []uint16{0}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	merger.Reserve(128)
	rowsCap := cap(merger.cells[0])
	countsCap := cap(merger.counts[1])
	sumsCap := cap(merger.sums[2])
	merger.Reserve(4)
	if cap(merger.cells[0]) < rowsCap || cap(merger.counts[1]) < countsCap || cap(merger.sums[2]) < sumsCap {
		t.Fatalf("smaller Reserve shrank capacities: rows %d<%d counts %d<%d sums %d<%d",
			cap(merger.cells[0]), rowsCap, cap(merger.counts[1]), countsCap, cap(merger.sums[2]), sumsCap)
	}
	rowsIn := [][]queryengine.Cell{
		// Group 1: negative int64 overflow then fractional promotion
		{testCell(`"neg"`), testCell(`0`), testCell(`-9223372036854775808`), testCell(`-9223372036854775808`), testCell(`-0`)},
		{testCell(`"neg"`), testCell(`1`), testCell(`-1`), testCell(`-9223372036854775809`), testCell(`0.5`)},
		{testCell(`"neg"`), testCell(`2`), testCell(`0.5`), testCell(`10`), testCell(`9223372036854775807`)},
		// Group 2: all-null SUM/MIN/MAX
		{testCell(`"nulls"`), testCell(`0`), queryengine.NullCell(), queryengine.NullCell(), queryengine.NullCell()},
		// Group 3: whitespace-padded integers
		{testCell(` 42 `), testCell(` 3 `), testCell(` -0 `), testCell(` -10 `), testCell(` 20 `)},
		{testCell(`42.0`), testCell(`4`), testCell(` 100 `), testCell(` -20 `), testCell(` 15 `)},
	}
	for _, r := range rowsIn {
		if err := addRow(merger, r); err != nil {
			t.Fatalf("Add(%v) failed: %v", r, err)
		}
	}
	got, err := merger.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if got.Len() != 3 {
		t.Fatalf("groups = %d, want 3", got.Len())
	}
	if merger.sums[2][0].wide == nil || !merger.sums[2][0].wide.fraction || len(merger.sums[2][0].wide.integer.Bits()) != 0 {
		t.Fatalf("promoted fractional sum retained stale integer words: %+v", merger.sums[2][0].wide)
	}
	wantNeg := []string{`"neg"`, `3`, `-9223372036854775808.5`, `-9223372036854775809`, `9223372036854775807`}
	for col, want := range wantNeg {
		if isNull(got, 0, col) || cellText(got, 0, col) != want {
			t.Fatalf("neg col %d = %q (null=%v), want %q", col, cellText(got, 0, col), isNull(got, 0, col), want)
		}
	}
	if !isNull(got, 1, 2) || !isNull(got, 1, 3) || !isNull(got, 1, 4) {
		t.Fatalf("nulls group should produce NULL for SUM/MIN/MAX: %+v", got)
	}
	want42 := []string{` 42 `, `7`, `100`, ` -20 `, ` 20 `}
	for col, want := range want42 {
		if isNull(got, 2, col) || cellText(got, 2, col) != want {
			t.Fatalf("group 42 col %d = %q (null=%v), want %q", col, cellText(got, 2, col), isNull(got, 2, col), want)
		}
	}

	// Reject malformed COUNT/SUM/MIN/MAX tokens that must not pass integer fast paths.
	for _, bad := range []string{"01", "-01", "-", "", "1x", `"1"`, "NaN"} {
		if _, err := MergeCells(Count, []queryengine.Cell{testCell(bad)}, 1<<20); err == nil {
			t.Fatalf("MergeCells(Count, %q) succeeded, want error", bad)
		}
		if _, err := MergeCells(Min, []queryengine.Cell{testCell(bad)}, 1<<20); err == nil {
			t.Fatalf("MergeCells(Min, %q) succeeded, want error", bad)
		}
	}
	if _, err := MergeCells(Count, []queryengine.Cell{testCell("-1")}, 1<<20); err == nil {
		t.Fatalf("MergeCells(Count, -1) succeeded, want error")
	}
}

func BenchmarkMergerAddExistingCountGroup(b *testing.B) {
	merger, err := NewMerger([]Kind{None, Count}, []uint16{0}, 1<<20)
	if err != nil {
		b.Fatal(err)
	}
	row := []queryengine.Cell{testCell(`"hot"`), testCell(`1`)}
	if err := addRow(merger, row); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := addRow(merger, row); err != nil {
			b.Fatal(err)
		}
	}
}

func TestMergeCellsSumKeepsPostgreSQLDisplayScale(t *testing.T) {
	for _, tc := range []struct {
		in   []string
		want string
	}{
		{[]string{`1.50`, `2`}, `3.50`},
		{[]string{`1.0`, `2.0`}, `3.0`},
		{[]string{`1.25`, `-1.25`}, `0.00`},
		{[]string{`1e3`, `2`}, `1002`},
		{[]string{`4`, `5`}, `9`},
	} {
		cells := make([]queryengine.Cell, len(tc.in))
		for i, v := range tc.in {
			cells[i] = testCell(v)
		}
		sum, err := MergeCells(Sum, cells, 1<<20)
		if err != nil || sum.String() != tc.want {
			t.Fatalf("SUM%v = %q, %v; want %s", tc.in, sum, err, tc.want)
		}
	}
}
