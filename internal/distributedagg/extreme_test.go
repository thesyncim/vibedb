package distributedagg

import (
	"errors"
	"math/big"
	"testing"

	queryengine "github.com/thesyncim/vibedb/query"
)

// TestMergeCellsTypedExtremes merges shard-local MIN and MAX states of the
// textual orders. Every arrival order merges to one answer: equal values
// resolve to the bytewise smaller spelling.
func TestMergeCellsTypedExtremes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		order   queryengine.ExtremeOrder
		maximum bool
		cells   []string
		want    string
	}{
		{"text min", queryengine.ExtremeBytes, false, []string{`"a"`, `"B"`, `"\u00e9"`}, `"B"`},
		{"text max", queryengine.ExtremeBytes, true, []string{`"a"`, `"é"`, `"Z"`}, `"é"`},
		{"timestamp max", queryengine.ExtremeBytes, true,
			[]string{`"1999-01-01T00:00:00.000000Z"`, `"2024-01-02T03:04:05.500000Z"`}, `"2024-01-02T03:04:05.500000Z"`},
		{"interval min", queryengine.ExtremeInterval, false, []string{`"25:00:00"`, `"1 mon"`, `"2 days"`}, `"25:00:00"`},
		{"interval max", queryengine.ExtremeInterval, true, []string{`"1 mon"`, `"29 days 23:59:59"`, `"10 days"`}, `"1 mon"`},
		{"interval tie", queryengine.ExtremeInterval, false, []string{`"24:00:00"`, `"1 day"`}, `"1 day"`},
		{"interval tie reversed", queryengine.ExtremeInterval, false, []string{`"1 day"`, `"24:00:00"`}, `"1 day"`},
		{"timetz min", queryengine.ExtremeTimeTZ, false,
			[]string{`"09:00:00+00"`, `"10:00:00+02"`, `"08:00:00+00"`, `"09:00:00+01"`}, `"10:00:00+02"`},
		{"timetz max", queryengine.ExtremeTimeTZ, true,
			[]string{`"10:00:00+02"`, `"09:00:00+00"`, `"09:00:00+01"`}, `"09:00:00+00"`},
		{"numeric tie", queryengine.ExtremeJSON, false, []string{`1.50`, `1.5`}, `1.5`},
	} {
		cells := make([]queryengine.Cell, 0, len(tc.cells)+1)
		for _, c := range tc.cells {
			cells = append(cells, testCell(c))
		}
		cells = append(cells, queryengine.NullCell())
		got, err := MergeCells(ExtremeKind(tc.maximum, tc.order), cells, 1<<20)
		if err != nil || got.IsNull() || got.String() != tc.want {
			t.Errorf("%s: %q/null=%v, %v; want %s", tc.name, got, got.IsNull(), err, tc.want)
		}
	}
	if _, err := MergeCells(ExtremeKind(false, queryengine.ExtremeBytes), []queryengine.Cell{testCell(`1`)}, 1<<20); !errors.Is(err, ErrAggregate) {
		t.Fatalf("number under a text order: %v", err)
	}
	if _, err := MergeCells(Min, []queryengine.Cell{testCell(`"a"`)}, 1<<20); !errors.Is(err, ErrAggregate) {
		t.Fatalf("string under the numeric order: %v", err)
	}
}

// TestMergerTypedExtremesOwnInput checks that grouped textual extremes are
// copied before Add returns and finalize independent of arrival order.
func TestMergerTypedExtremesOwnInput(t *testing.T) {
	merger, err := NewMerger([]Kind{None, MinText, MaxInterval}, []uint16{0}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	text := []byte(`"b"`)
	if err := addRow(merger, []queryengine.Cell{testCell(`1`), borrowedCell(text), testCell(`"1 day"`)}); err != nil {
		t.Fatal(err)
	}
	text[1] = 'z'
	if err := addRow(merger, []queryengine.Cell{testCell(`1`), testCell(`"c"`), testCell(`"24:00:00"`)}); err != nil {
		t.Fatal(err)
	}
	if err := addRow(merger, []queryengine.Cell{testCell(`1`), queryengine.NullCell(), testCell(`"23:00:00"`)}); err != nil {
		t.Fatal(err)
	}
	rows, err := merger.Finish()
	if err != nil || rows.Len() != 1 {
		t.Fatalf("rows = %v, %v", rows, err)
	}
	if got := cellText(rows, 0, 1); got != `"b"` {
		t.Errorf("MIN(text) = %s, want \"b\"", got)
	}
	if got := cellText(rows, 0, 2); got != `"1 day"` {
		t.Errorf("MAX(interval) = %s, want \"1 day\"", got)
	}
}

// Numbers of any spelling order by value, however they are held.
func TestMergeCellsNumberExtremes(t *testing.T) {
	numbers := []string{`0`, `-0.0`, `1`, `1.0`, `-1.5`, `1.50`, `1.5`, `15e-1`, `0.000000000000000001`,
		`999999999999999999`, `9223372036854775807`, `9223372036854775807.5`, `9999999999999999.99`,
		`-9999999999999999.99`, `1e30`, `-1e30`, `12.345678901234567890123`, `12.34567890123456789`, `12.3`, `99.999`}
	for _, a := range numbers {
		for _, b := range numbers {
			x, _ := new(big.Rat).SetString(a)
			y, _ := new(big.Rat).SetString(b)
			low, high := a, b
			switch c := x.Cmp(y); {
			case c > 0:
				low, high = b, a
			case c == 0:
				low = min(a, b) // the smaller spelling wins either way
				high = low
			}
			for kind, want := range map[Kind]string{Min: low, Max: high} {
				got, err := MergeCells(kind, []queryengine.Cell{testCell(a), testCell(b)}, 1<<20)
				if err != nil || string(got.AppendJSON(nil)) != want {
					t.Errorf("kind %d of %s and %s = %s, %v, want %s", kind, a, b, got.AppendJSON(nil), err, want)
				}
			}
		}
	}
}
