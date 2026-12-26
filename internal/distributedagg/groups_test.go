package distributedagg

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	queryengine "github.com/thesyncim/vibedb/query"
)

// groupSpellings are values of which many are equal in several spellings.
func groupSpellings(rng *rand.Rand) string {
	switch rng.Intn(12) {
	case 0:
		return fmt.Sprint(rng.Intn(30) - 15)
	case 1:
		return fmt.Sprintf("%d.%d0", rng.Intn(3), rng.Intn(10))
	case 2:
		return fmt.Sprintf("%de%d", rng.Intn(20)-10, rng.Intn(3)-1)
	case 3:
		return []string{"null", "true", "false", "0", "-0", "0.0", "-0.0", "0e5"}[rng.Intn(8)]
	case 4:
		return []string{`""`, `"a"`, `"\u0061"`, `"\n"`, `"\u000a"`, `"é"`, `"\u00e9"`, `"1"`}[rng.Intn(8)]
	case 5:
		return []string{`{}`, `[]`, `{"a":1}`, `{"a": 1}`, `[1]`, `[1.0]`}[rng.Intn(6)]
	case 6:
		return []string{
			"9223372036854775807", "9223372036854775807.0", "9223372036854775808", "9223372036854775808.00",
			"-9223372036854775808", "-9223372036854775808e0", "-9223372036854775809", "922337203685477580.7e1",
		}[rng.Intn(8)]
	case 7:
		return []string{
			"0.000000000000000001", "1e-18", "0.0000000000000000001", "1e-19", "10e-20", "1.0000000000000000000000",
			"1e22", "10000000000000000000000", "1e400", "10e399", "123456789012345678.9", "1234567890123456789e-1",
		}[rng.Intn(12)]
	case 8:
		return fmt.Sprintf(`"%d"`, rng.Intn(10))
	}
	return fmt.Sprint(rng.Intn(5))
}

// TestMergerGroupsByValue compares the groups with those of the canonical key
// encoding that GROUP BY uses elsewhere, over pages of any size.
func TestMergerGroupsByValue(t *testing.T) {
	for round := range 200 {
		rng := rand.New(rand.NewSource(int64(round)))
		keys := 1 + rng.Intn(3)
		kinds, columns := []Kind{Count, Sum}, []uint16(nil)
		for k := range keys {
			kinds, columns = append(kinds, None), append(columns, uint16(2+k))
		}
		merger, err := NewMerger(kinds, columns, 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		var coder queryengine.JSONGroupKeyEncoder
		var order, first []string
		counts := map[string]int64{}
		for range 1 + rng.Intn(5) {
			var page colwire.Rows
			var source [][]byte
			for range 1 + rng.Intn(400) {
				row := []queryengine.Cell{queryengine.Int64Cell(1), queryengine.Int64Cell(2)}
				var key []byte
				spelled := ""
				for range keys {
					raw := []byte(groupSpellings(rng))
					cell, err := queryengine.ParseJSONCell(raw)
					if err != nil {
						t.Fatal(err)
					}
					if value, ok := cell.Int64(); ok && rng.Intn(2) == 0 {
						cell = queryengine.Int64Cell(value)
					}
					if rng.Intn(8) == 0 {
						cell = queryengine.JSONValueCell(raw) // a scalar as a JSON value
					}
					spelled += string(cell.AppendJSON(nil)) + " "
					source = append(source, raw)
					var ok bool
					if key, ok = coder.Append(key, raw); !ok {
						t.Fatalf("no key for %s", raw)
					}
					row = append(row, cell)
				}
				if counts[string(key)]++; counts[string(key)] == 1 {
					order, first = append(order, string(key)), append(first, spelled)
				}
				page.AppendRow(row...)
			}
			if at, err := merger.Add(&page); err != nil {
				t.Fatal(at, err)
			}
			for _, raw := range source { // the merger keeps none of it
				for i := range raw {
					raw[i] = '#'
				}
			}
		}
		got, err := merger.Finish()
		if err != nil {
			t.Fatal(err)
		}
		if got.Len() != len(order) {
			t.Fatalf("round %d: %d groups, want %d", round, got.Len(), len(order))
		}
		for g, key := range order {
			spelled := ""
			for k := range keys {
				spelled += string(got.Cell(g, 2+k).AppendJSON(nil)) + " "
			}
			count, _ := got.Cell(g, 0).Int64()
			sum, _ := got.Cell(g, 1).Int64()
			if spelled != first[g] || count != counts[key] || sum != 2*count {
				t.Fatalf("round %d group %d: %s count %d sum %d, want %s count %d", round, g, spelled, count, sum, first[g], counts[key])
			}
		}
	}
}

// TestMergerNamesTheFailedRow stops at the first row that fails in any column.
func TestMergerNamesTheFailedRow(t *testing.T) {
	good, bad := queryengine.Int64Cell(1), queryengine.NullCell()
	for _, failed := range []int{0, 3, 9} {
		merger, err := NewMerger([]Kind{None, Sum, Count, Count}, []uint16{0}, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		var page colwire.Rows
		for row := range 10 {
			first, second := good, good
			if row == failed+1 {
				first = bad
			}
			if row == failed {
				second = bad
			}
			page.AppendRow(good, good, first, second)
		}
		if at, err := merger.Add(&page); err == nil || at != failed {
			t.Errorf("row %d failed, reported %d, %v", failed, at, err)
		}
	}
}

func TestMergerAddZeroAlloc(t *testing.T) {
	merger, err := NewMerger([]Kind{None, None, Count, Sum}, []uint16{0, 1}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var page colwire.Rows
	for i := range 500 {
		amount, _ := queryengine.ParseJSONCell(fmt.Appendf(nil, "%d.%02d", i%7, i%100))
		page.AppendRow(queryengine.QuotedStringCell(fmt.Appendf(nil, `"k%d"`, i%40)), queryengine.Int64Cell(int64(i%3)), queryengine.Int64Cell(1), amount)
	}
	add := func() {
		if _, err := merger.Add(&page); err != nil {
			t.Fatal(err)
		}
	}
	add()
	if n := testing.AllocsPerRun(20, add); n != 0 {
		t.Errorf("%v allocations per page of known groups", n)
	}
}

func TestGroupTableEmptyStringGrow(t *testing.T) {
	merger, err := NewMerger([]Kind{None, Count}, []uint16{0}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var page colwire.Rows
	page.AppendRow(queryengine.QuotedStringCell([]byte(`""`)), queryengine.Int64Cell(1))
	if _, err := merger.Add(&page); err != nil {
		t.Fatal(err)
	}
	for i := range 64 {
		page.AppendRow(queryengine.QuotedStringCell(fmt.Appendf(nil, `"g%d"`, i)), queryengine.Int64Cell(1))
	}
	if _, err := merger.Add(&page); err != nil {
		t.Fatal(err)
	}
	rows, err := merger.Finish()
	if err != nil || rows.Len() != 65 {
		t.Fatalf("Finish() = %d rows, %v; want 65, nil", rows.Len(), err)
	}
}
