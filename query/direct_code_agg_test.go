package query

import (
	"cmp"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func refMapGroupBy(codes []uint32, keyValid []uint64, vals []int64, valValid []uint64) []DirectAggResult {
	m := make(map[uint32]DirectAggSlot)
	var nullSlot DirectAggSlot
	hasNull := false
	for i, c := range codes {
		kNull := keyValid != nil && (keyValid[i>>6]&(uint64(1)<<uint(i&63))) == 0
		vNull := valValid != nil && (valValid[i>>6]&(uint64(1)<<uint(i&63))) == 0
		if kNull {
			hasNull = true
			if vNull {
				nullSlot.addNull()
			} else {
				nullSlot.addVal(vals[i])
			}
			continue
		}
		s := m[c]
		if vNull {
			s.addNull()
		} else {
			s.addVal(vals[i])
		}
		m[c] = s
	}
	out := make([]DirectAggResult, 0, len(m)+1)
	for c, s := range m {
		out = append(out, DirectAggResult{Code: c, Stats: s})
	}
	if hasNull {
		out = append(out, DirectAggResult{NullKey: true, Stats: nullSlot})
	}
	slices.SortFunc(out, func(x, y DirectAggResult) int {
		if x.NullKey != y.NullKey {
			if x.NullKey {
				return 1
			}
			return -1
		}
		return cmp.Compare(x.Code, y.Code)
	})
	return out
}

func TestDirectCodeAggParityAndPromotion(t *testing.T) {
	a := NewDirectCodeAgg(64)

	// Empty input.
	var out []DirectAggResult
	if out = a.EmitSortedInto(out); len(out) != 0 || a.GroupCount() != 0 {
		t.Fatalf("expected empty output, got %+v", out)
	}

	// Low-cardinality with NULL keys, NULL values, negative numbers, and ties.
	codes := []uint32{0, 5, 5, 63, 0, 5, 12, 12, 65535, 65535}
	vals := []int64{10, -20, 40, 0, 10, 0, 7, -7, 100, -50}
	keyValid := []uint64{0b11_1101_1111} // row 5 has NULL key
	valValid := []uint64{0b11_0111_0111} // rows 3 and 7 have NULL value

	a.AddBatchNullable(codes, keyValid, vals, valValid)
	if a.Promoted() {
		t.Fatalf("unexpected promotion at max code 65535")
	}
	got := a.EmitSortedInto(out)
	want := refMapGroupBy(codes, keyValid, vals, valValid)
	if !slices.Equal(got, want) {
		t.Fatalf("direct parity mismatch:\ngot:  %+v\nwant: %+v", got, want)
	}
	// Verify Avg on group with all-NULL values (code 63 has only row 3, NULL value).
	for _, r := range got {
		if r.Code == 63 {
			if _, ok := r.Stats.Avg(); ok {
				t.Fatalf("expected Avg valid=false for all-NULL group 63")
			}
		}
		if r.Code == 5 {
			avg, ok := r.Stats.Avg()
			if !ok || avg != 10 {
				t.Fatalf("code 5 avg got (%v,%v), want (10,true)", avg, ok)
			}
		}
	}

	// Reset and verify seamless promotion into Swiss hash table above 65,536.
	a.Reset()
	if a.Promoted() || a.GroupCount() != 0 {
		t.Fatalf("expected clean reset back to direct tier")
	}
	rng := rand.New(rand.NewPCG(99, 123))
	const n = 20_000
	hiCodes := make([]uint32, n)
	hiVals := make([]int64, n)
	for i := range n {
		if i < 5000 {
			hiCodes[i] = uint32(rng.IntN(2000)) // start in direct tier
		} else {
			hiCodes[i] = uint32(rng.IntN(150_000)) // cross 65,536 -> promote!
		}
		hiVals[i] = int64(rng.IntN(2001) - 1000)
	}
	a.AddBatchInt64(hiCodes, hiVals)
	if !a.Promoted() {
		t.Fatalf("expected promotion when codes >= 65536")
	}
	gotHi := a.EmitSortedInto(got)
	wantHi := refMapGroupBy(hiCodes, nil, hiVals, nil)
	if !slices.Equal(gotHi, wantHi) {
		t.Fatalf("promoted Swiss parity mismatch: got %d groups, want %d groups", len(gotHi), len(wantHi))
	}

	// Reset back to direct tier and confirm AddBatchSumOnly parity.
	a.Reset()
	if a.Promoted() {
		t.Fatalf("expected Reset to return to direct tier")
	}
	sumCodes := []uint32{1, 2, 1, 3, 2, 1, 70_000, 70_000}
	sumVals := []int64{10, 20, 30, 40, 50, 60, 100, -30}
	a.AddBatchSumOnly(sumCodes, sumVals)
	gotSum := a.EmitSortedInto(got)
	wantSum := refMapGroupBy(sumCodes, nil, sumVals, nil)
	if len(gotSum) != len(wantSum) {
		t.Fatalf("sum-only len mismatch: got %d want %d", len(gotSum), len(wantSum))
	}
	for i := range gotSum {
		if gotSum[i].Code != wantSum[i].Code ||
			gotSum[i].Stats.CountAll != wantSum[i].Stats.CountAll ||
			gotSum[i].Stats.CountVal != wantSum[i].Stats.CountVal ||
			gotSum[i].Stats.Sum != wantSum[i].Stats.Sum {
			t.Fatalf("sum-only mismatch at %d: got %+v want %+v", i, gotSum[i], wantSum[i])
		}
	}
}

func TestDirectCodeAggZeroAllocsWarm(t *testing.T) {
	const n = 4096
	codes := make([]uint32, n)
	vals := make([]int64, n)
	keyValid := make([]uint64, n/64)
	valValid := make([]uint64, n/64)
	for i := range n {
		codes[i] = uint32(i % 256)
		vals[i] = int64(i)
		keyValid[i>>6] |= uint64(1) << uint(i&63)
		valValid[i>>6] |= uint64(1) << uint(i&63)
	}
	a := NewDirectCodeAgg(256)
	out := make([]DirectAggResult, 0, 256)

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"DirectBatchInt64", func() {
			a.Reset()
			a.AddBatchInt64(codes, vals)
			out = a.EmitInto(out)
		}},
		{"DirectBatchSumOnly", func() {
			a.Reset()
			a.AddBatchSumOnly(codes, vals)
			out = a.EmitInto(out)
		}},
		{"DirectBatchNullable", func() {
			a.Reset()
			a.AddBatchNullable(codes, keyValid, vals, valValid)
			out = a.EmitInto(out)
		}},
	} {
		for range 5 {
			tc.fn()
		}
		if allocs := alloctest.PerRun(100, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
		}
	}

	// Verify warm 0-allocs for promoted Swiss path after initial sizing.
	hiCodes := make([]uint32, 1024)
	hiVals := make([]int64, 1024)
	for i := range hiCodes {
		hiCodes[i] = uint32(70_000 + i)
		hiVals[i] = int64(i)
	}
	hiOut := make([]DirectAggResult, 0, 1024)
	a.initSwiss(4096)
	for range 5 {
		a.Reset()
		a.promote(1024)
		a.AddBatchInt64(hiCodes, hiVals)
		hiOut = a.EmitInto(hiOut)
	}
	if allocs := alloctest.PerRun(100, func() {
		a.Reset()
		a.AddBatchInt64(hiCodes, hiVals)
		hiOut = a.EmitInto(hiOut)
	}); allocs != 0 {
		t.Fatalf("PromotedSwiss warm allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkDirectCodeAggVsMap(b *testing.B) {
	const n = 100_000
	rng := rand.New(rand.NewPCG(2026, 77))
	vals := make([]int64, n)
	for i := range n {
		vals[i] = int64(rng.IntN(10_000) - 5_000)
	}
	for _, card := range []int{64, 4096, 65536, 100_000} {
		codes := make([]uint32, n)
		for i := range n {
			if card <= 65536 {
				codes[i] = uint32(rng.IntN(card))
			} else {
				codes[i] = uint32(i) // guarantees promotion > 65,536
			}
		}
		capDir := min(card, DirectCodeMax)
		a := NewDirectCodeAgg(capDir)
		out := make([]DirectAggResult, 0, card)
		if card > DirectCodeMax {
			// Warm Swiss backing once for apples-to-apples steady-state comparison.
			a.initSwiss(262_144)
		}
		label := "direct"
		if card > DirectCodeMax {
			label = "swiss_promoted"
		}
		b.Run(label+fmtCard(card)+"/all_aggs", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				a.Reset()
				a.AddBatchInt64(codes, vals)
				out = a.EmitInto(out)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		})
		if card <= DirectCodeMax {
			b.Run(label+fmtCard(card)+"/sum_only", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					a.Reset()
					a.AddBatchSumOnly(codes, vals)
					out = a.EmitInto(out)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
			})
		}
		b.Run("gomap"+fmtCard(card)+"/all_aggs", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				m := make(map[uint32]DirectAggSlot, card)
				for i, c := range codes {
					s := m[c]
					s.addVal(vals[i])
					m[c] = s
				}
				out = out[:0]
				for c, s := range m {
					out = append(out, DirectAggResult{Code: c, Stats: s})
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		})
	}
}

func fmtCard(c int) string {
	switch c {
	case 64:
		return "/64g"
	case 4096:
		return "/4kg"
	case 65536:
		return "/64kg"
	default:
		return "/100kg"
	}
}
