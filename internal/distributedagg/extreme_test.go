package distributedagg

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/exchange"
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
		cells := make([]exchange.Cell, 0, len(tc.cells)+1)
		for _, c := range tc.cells {
			cells = append(cells, testCell(c))
		}
		cells = append(cells, exchange.Cell{Null: true})
		got, err := MergeCells(ExtremeKind(tc.maximum, tc.order), cells, 1<<20)
		if err != nil || got.Null || string(got.Bytes) != tc.want {
			t.Errorf("%s: %q/null=%v, %v; want %s", tc.name, got.Bytes, got.Null, err, tc.want)
		}
	}
	if _, err := MergeCells(ExtremeKind(false, queryengine.ExtremeBytes), []exchange.Cell{testCell(`1`)}, 1<<20); !errors.Is(err, ErrAggregate) {
		t.Fatalf("number under a text order: %v", err)
	}
	if _, err := MergeCells(Min, []exchange.Cell{testCell(`"a"`)}, 1<<20); !errors.Is(err, ErrAggregate) {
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
	if err := merger.Add([]exchange.Cell{testCell(`1`), {Bytes: text}, testCell(`"1 day"`)}); err != nil {
		t.Fatal(err)
	}
	text[1] = 'z'
	if err := merger.Add([]exchange.Cell{testCell(`1`), testCell(`"c"`), testCell(`"24:00:00"`)}); err != nil {
		t.Fatal(err)
	}
	if err := merger.Add([]exchange.Cell{testCell(`1`), {Null: true}, testCell(`"23:00:00"`)}); err != nil {
		t.Fatal(err)
	}
	rows, err := merger.Finish()
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows = %v, %v", rows, err)
	}
	if got := string(rows[0][1].Bytes); got != `"b"` {
		t.Errorf("MIN(text) = %s, want \"b\"", got)
	}
	if got := string(rows[0][2].Bytes); got != `"1 day"` {
		t.Errorf("MAX(interval) = %s, want \"1 day\"", got)
	}
}
