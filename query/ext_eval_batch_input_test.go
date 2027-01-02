package query

import (
	"errors"
	"math"
	"slices"
	"testing"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb-ext/alloctest"
)

func TestPackBatchInputReuse(t *testing.T) {
	raw := Cell{kind: TypeNumber, flag: cellNumberRaw, raw: []byte("-9223372036854775808")}
	rows := []Cell{
		BoolCell(true), Int64Cell(7), nullCell(), raw, FloatSpellingCell(1.25, nil),
		Cell{kind: TypeString, text: "é"}, nullCell(), Cell{kind: TypeString}, Cell{kind: TypeString, text: "x"},
	}
	c := ext.BatchColumn{Broadcast: true}
	check := func(kind ext.Kind, start, n int, sel []int) {
		t.Helper()
		if err := packBatchInput(&c, kind, rows, start, n, sel); err != nil {
			t.Fatal(err)
		}
		if c.Broadcast || !c.ValidFor(kind, n) {
			t.Fatalf("invalid %v column: %+v", kind, c)
		}
	}
	check(ext.KindInt64, 1, 3, nil)
	if !slices.Equal(c.Int64, []int64{7, 0, math.MinInt64}) || !slices.Equal(c.Nulls, []bool{false, true, false}) {
		t.Fatalf("dense integers: %+v", c)
	}
	check(ext.KindFloat64, 0, 3, []int{1, 3, 4})
	if !slices.Equal(c.Float64, []float64{7, math.MinInt64, 1.25}) || len(c.Nulls) != 0 {
		t.Fatalf("selected numbers: %+v", c)
	}
	check(ext.KindBool, 0, 2, []int{0, 2})
	if !slices.Equal(c.Bool, []bool{true, false}) || !c.IsNull(1) {
		t.Fatalf("selected booleans: %+v", c)
	}
	check(ext.KindText, 5, 4, nil)
	if !slices.Equal(c.Offsets, []int32{0, 2, 2, 2, 3}) || string(c.Bytes) != "éx" || !c.IsNull(1) || c.IsNull(2) {
		t.Fatalf("NULL and empty text: %+v", c)
	}
	check(ext.KindText, 0, 2, []int{6, 8})
	if !slices.Equal(c.Offsets, []int32{0, 0, 1}) || string(c.Bytes) != "x" || !c.IsNull(0) || c.IsNull(1) {
		t.Fatalf("shorter text batch: %+v", c)
	}
	for _, k := range []ext.Kind{ext.KindInt64, ext.KindFloat64, ext.KindBool, ext.KindText} {
		if err := packBatchInput(&c, k, rows, 0, 2, nil); !errors.Is(err, ErrScalarType) {
			t.Fatalf("%v accepted mixed types: %v", k, err)
		}
	}
	check(ext.KindText, 8, 1, nil)
	if len(c.Nulls) != 0 || string(c.BytesAt(0)) != "x" {
		t.Fatalf("retry after error: %+v", c)
	}
}

func TestPackBatchInputZeroAlloc(t *testing.T) {
	var c ext.BatchColumn
	src := []Cell{nullCell(), Int64Cell(3), {kind: TypeString, text: "test"}}
	sel := []int{0, 2}
	if got := alloctest.PerRun(100, func() {
		if err := packBatchInput(&c, ext.KindInt64, src, 0, 2, nil); err != nil {
			t.Fatal(err)
		}
		if err := packBatchInput(&c, ext.KindText, src, 0, 2, sel); err != nil {
			t.Fatal(err)
		}
	}); got != 0 {
		t.Fatalf("warm input packing allocated %v times", got)
	}
}
