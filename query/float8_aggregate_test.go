package query

import (
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

// TestFloat8SumAddsDoubles pins PostgreSQL's float8pl: SUM and AVG over
// float8 add in double precision, in input order, and a finite sum past the
// double range is 22003.
func TestFloat8SumAddsDoubles(t *testing.T) {
	var a aggAcc
	for _, v := range []string{"0.1", "0.2"} {
		if err := a.accumulateFloat(scalar{kind: kindNumber, num: []byte(v)}); err != nil {
			t.Fatal(err)
		}
	}
	if got := math.Float64frombits(uint64(a.smallCoeff)); got != 0.30000000000000004 || a.numN != 2 {
		t.Fatalf("sum = %v over %d, want 0.30000000000000004 over 2", got, a.numN)
	}
	var w Workspace
	if cell, err := w.floatSumCell(&a, true); err != nil || cell.String() != "0.15000000000000002" {
		t.Fatalf("avg = %v, %v; want 0.15000000000000002", cell, err)
	}

	var huge aggAcc
	if err := huge.addFloat(1e308, 1); err != nil {
		t.Fatal(err)
	}
	err := huge.addFloat(1e308, 1)
	if !errors.Is(err, ErrScalarNumericRange) || err.Error() != "value out of range: overflow" {
		t.Fatalf("1e308 + 1e308 = %v, want value out of range: overflow (22003)", err)
	}
}

// TestFloat8SumSpillsAndMerges round-trips a float8 SUM state through the
// spill encoding and merges partial states by float8pl, as PostgreSQL's
// parallel float8 combine does.
func TestFloat8SumSpillsAndMerges(t *testing.T) {
	var part aggAcc
	if err := part.addFloat(0.1, 1); err != nil {
		t.Fatal(err)
	}
	var scratch []byte
	buf := appendSpillAgg(nil, part, &scratch)
	var budget aggregateBudget
	budget.begin(defaultAggregateBytes)
	dec := spillDecoder{b: buf}
	got, err := dec.readAgg(aggSum, &budget)
	if err != nil || got.flags&aggFlagFloat8 == 0 || got.numN != 1 || got.smallCoeff != part.smallCoeff {
		t.Fatalf("spill round trip = %+v, %v", got, err)
	}

	var other aggAcc
	if err := other.addFloat(0.2, 1); err != nil {
		t.Fatal(err)
	}
	dst := []aggAcc{got}
	if err := mergeAggs(dst, []aggAcc{other}, []planColumn{{agg: aggSum}}, &budget); err != nil {
		t.Fatal(err)
	}
	if sum := math.Float64frombits(uint64(dst[0].smallCoeff)); sum != 0.30000000000000004 || dst[0].numN != 2 {
		t.Fatalf("merged = %v over %d", sum, dst[0].numN)
	}
}

func TestFloat8SumIsAllocationFree(t *testing.T) {
	value := scalar{kind: kindNumber, num: []byte("0.1")}
	var a aggAcc
	if allocs := alloctest.PerRun(1000, func() { _ = a.accumulateFloat(value) }); allocs != 0 {
		t.Fatalf("accumulateFloat allocates %v times per input", allocs)
	}
}

func BenchmarkFloat8SumAccumulate(b *testing.B) {
	value := scalar{kind: kindNumber, num: []byte("0.30000000000000004")}
	var a aggAcc
	b.ReportAllocs()
	for b.Loop() {
		if err := a.accumulateFloat(value); err != nil {
			b.Fatal(err)
		}
	}
}
