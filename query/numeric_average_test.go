package query

import (
	"math"
	"math/rand/v2"
	"testing"
)

func TestAverageInt64MatchesNumericDivision(t *testing.T) {
	var d sqlScalarDecimal
	var budget aggregateBudget
	budget.begin(math.MaxInt64)
	fast := 0
	check := func(sum, count int64) {
		t.Helper()
		got, ok := appendAverageInt64(nil, sum, count)
		if !ok {
			return
		}
		fast++
		if len(got) > averageInt64Bytes {
			t.Fatalf("%d/%d: %d bytes", sum, count, len(got))
		}
		d.inner.A().SetInt64(sum)
		d.inner.SetLeftScale(0)
		scale, err := d.average(int(count), &budget)
		if err != nil {
			t.Fatal(err)
		}
		_, fixed := d.aggregateNumberLen(d.inner.Result(), scale)
		if want := d.appendAggregateNumber(nil, scale, fixed); string(got) != string(want) {
			t.Fatalf("%d/%d = %s, want %s", sum, count, got, want)
		}
	}
	edges := []int64{0, 1, 2, 3, 5, 7, 9, 10, 9_999, 10_000, 10_001, 99_999_999, 100_000_000, 1<<31 - 1, 1 << 53, math.MaxInt64 - 1, math.MaxInt64}
	for _, sum := range edges {
		for _, count := range edges[1:] {
			check(sum, count)
			check(-sum, count)
		}
	}
	check(math.MinInt64, 1)
	check(math.MinInt64, math.MaxInt64)
	rng := rand.New(rand.NewPCG(1, 2))
	for range 200_000 {
		check(int64(rng.Uint64())>>rng.IntN(64), int64(rng.Uint64()>>1>>rng.IntN(62))+1)
	}
	if fast < 150_000 {
		t.Fatalf("only %d averages took the short way", fast)
	}
}

func BenchmarkAverageInt64Cell(b *testing.B) {
	var d sqlScalarDecimal
	var budget aggregateBudget
	budget.begin(math.MaxInt64)
	a := aggAcc{flags: aggFlagInlineSum, smallCoeff: 123_457, numN: 53}
	var dst []byte
	b.ReportAllocs()
	for b.Loop() {
		var err error
		if dst, _, err = d.aggregateCell(&a, true, dst[:0], &a.lease, &budget); err != nil {
			b.Fatal(err)
		}
	}
}
