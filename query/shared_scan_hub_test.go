package query

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func refIndependentScan(tbl SharedScanTable, q SharedScanQuery) SharedScanResult {
	var res SharedScanResult
	if q.KeyLo > q.KeyHi {
		return res
	}
	n := tbl.NumRows()
	sortKeys := tbl.SortKey
	sortValid := tbl.SortValid
	if sortKeys == nil {
		sortKeys = tbl.Val
		sortValid = tbl.ValValid
	}
	var top []SharedScanTopKItem
	for i := range n {
		k := tbl.Key[i]
		if k < q.KeyLo || k > q.KeyHi {
			continue
		}
		v := tbl.Val[i]
		vOk := tbl.ValValid == nil || (tbl.ValValid[i>>6]&(uint64(1)<<uint(i&63))) != 0
		res.CountAll++
		if vOk {
			if res.CountVal == 0 {
				res.CountVal = 1
				res.Sum = v
				res.Min = v
				res.Max = v
			} else {
				res.CountVal++
				res.Sum += v
				if v < res.Min {
					res.Min = v
				}
				if v > res.Max {
					res.Max = v
				}
			}
		}
		if q.TopK > 0 {
			sk := sortKeys[i]
			skOk := sortValid == nil || (sortValid[i>>6]&(uint64(1)<<uint(i&63))) != 0
			rid := uint64(i)
			if tbl.RowID != nil {
				rid = tbl.RowID[i]
			}
			top = append(top, SharedScanTopKItem{
				RowID: rid, SortKey: sk, SortValid: skOk, Val: v, ValValid: vOk,
			})
		}
	}
	if q.TopK > 0 && len(top) > 0 {
		slices.SortFunc(top, func(a, b SharedScanTopKItem) int {
			if sharedScanTopKBetter(a, b) {
				return -1
			}
			if sharedScanTopKBetter(b, a) {
				return 1
			}
			return 0
		})
		if len(top) > q.TopK {
			top = top[:q.TopK]
		}
		res.TopK = top
	}
	return res
}

func makeSharedScanTable(rows int, seed uint64) SharedScanTable {
	rng := rand.New(rand.NewPCG(seed, seed^0x517cc1b727220a95))
	keys := make([]int64, rows)
	vals := make([]int64, rows)
	valValid := make([]uint64, (rows+63)/64)
	sortKey := make([]int64, rows)
	sortValid := make([]uint64, (rows+63)/64)
	rowID := make([]uint64, rows)
	for i := range rows {
		keys[i] = int64(rng.IntN(1000))
		vals[i] = int64(rng.IntN(20001) - 10000)
		if i%19 != 0 {
			valValid[i>>6] |= uint64(1) << uint(i&63)
		}
		sortKey[i] = int64(rng.IntN(50_000))
		if i%23 != 0 {
			sortValid[i>>6] |= uint64(1) << uint(i&63)
		}
		rowID[i] = uint64(rows - i)
	}
	return SharedScanTable{
		Key: keys, Val: vals, ValValid: valValid,
		SortKey: sortKey, SortValid: sortValid, RowID: rowID,
	}
}

func assertSharedScanEqual(t *testing.T, label string, got, want SharedScanResult) {
	t.Helper()
	if got.CountAll != want.CountAll || got.CountVal != want.CountVal ||
		got.Sum != want.Sum || got.Min != want.Min || got.Max != want.Max {
		t.Fatalf("%s agg mismatch:\ngot:  %+v\nwant: %+v", label, got, want)
	}
	if !slices.Equal(got.TopK, want.TopK) {
		t.Fatalf("%s TopK mismatch:\ngot:  %+v\nwant: %+v", label, got.TopK, want.TopK)
	}
}

func TestSharedScanHubParityAndEdgeCases(t *testing.T) {
	tbl := makeSharedScanTable(5000, 42)
	queries := make([]SharedScanQuery, 70) // > 64 to exercise multi-chunk batching
	for i := range queries {
		switch i {
		case 0:
			queries[i] = SharedScanQuery{KeyLo: 100, KeyHi: 50} // empty range
		case 1:
			queries[i] = SharedScanQuery{KeyLo: math.MinInt64, KeyHi: math.MaxInt64, TopK: 10} // full int64 span
		case 2:
			queries[i] = SharedScanQuery{KeyLo: 9999, KeyHi: 10000, TopK: 5} // no matching rows
		case 3:
			queries[i] = SharedScanQuery{KeyLo: 42, KeyHi: 42, TopK: 8} // point equality + TopK
		default:
			lo := int64((i * 37) % 950)
			hi := lo + int64((i*13)%80)
			topK := 0
			if i%3 == 0 {
				topK = 1 + (i % 12)
			}
			queries[i] = SharedScanQuery{KeyLo: lo, KeyHi: hi, TopK: topK}
		}
	}

	var sc SharedScanScratch
	got := ExecuteSharedScanBatchInto(tbl, queries, nil, &sc)
	for i, q := range queries {
		want := refIndependentScan(tbl, q)
		assertSharedScanEqual(t, fmt.Sprintf("q=%d", i), got[i], want)
	}

	// Verify aggregate-only fast path (all TopK == 0).
	aggOnly := make([]SharedScanQuery, 64)
	for i := range aggOnly {
		lo := int64((i * 15) % 900)
		aggOnly[i] = SharedScanQuery{KeyLo: lo, KeyHi: lo + 40}
	}
	gotAgg := ExecuteSharedScanBatchInto(tbl, aggOnly, nil, &sc)
	for i, q := range aggOnly {
		want := refIndependentScan(tbl, q)
		assertSharedScanEqual(t, fmt.Sprintf("agg_only=%d", i), gotAgg[i], want)
	}
}

func TestSharedScanHubConcurrentRaceAndParity(t *testing.T) {
	tbl := makeSharedScanTable(16_384, 777)
	hub := NewSharedScanHub(tbl)

	const workers = 64
	const rounds = 4
	wants := make([]SharedScanResult, workers)
	queries := make([]SharedScanQuery, workers)
	for i := range workers {
		lo := int64((i * 19) % 900)
		topK := 0
		if i%4 == 0 {
			topK = 8
		}
		queries[i] = SharedScanQuery{KeyLo: lo, KeyHi: lo + 60, TopK: topK}
		wants[i] = refIndependentScan(tbl, queries[i])
	}

	var start sync.WaitGroup
	var done sync.WaitGroup
	start.Add(1)
	done.Add(workers)
	for w := range workers {
		go func(id int) {
			defer done.Done()
			var ticket SharedScanTicket
			topBuf := make([]SharedScanTopKItem, 0, 16)
			start.Wait()
			for range rounds {
				res := hub.SubmitInto(queries[id], topBuf, &ticket)
				assertSharedScanEqual(t, fmt.Sprintf("worker=%d", id), res, wants[id])
			}
		}(w)
	}
	start.Done()
	done.Wait()

	st := hub.Stats()
	if st.TotalQueries != workers*rounds {
		t.Fatalf("TotalQueries=%d want %d", st.TotalQueries, workers*rounds)
	}
	t.Logf("concurrent stats: queries=%d sweeps=%d max_batch=%d", st.TotalQueries, st.TotalSweeps, st.MaxBatchSize)
}

func TestSharedScanHubZeroAllocsWarm(t *testing.T) {
	tbl := makeSharedScanTable(4096, 11)
	var sc SharedScanScratch
	qAgg := make([]SharedScanQuery, 64)
	resAgg := make([]SharedScanResult, 64)
	qTopK := make([]SharedScanQuery, 64)
	resTopK := make([]SharedScanResult, 64)
	for i := range 64 {
		lo := int64(i * 10)
		qAgg[i] = SharedScanQuery{KeyLo: lo, KeyHi: lo + 50}
		qTopK[i] = SharedScanQuery{KeyLo: lo, KeyHi: lo + 50, TopK: 8}
		resTopK[i].TopK = make([]SharedScanTopKItem, 0, 8)
	}
	hub := NewSharedScanHub(tbl)
	var ticket SharedScanTicket
	ticketTop := make([]SharedScanTopKItem, 0, 8)

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"ExecuteBatch_agg64", func() { resAgg = ExecuteSharedScanBatchInto(tbl, qAgg, resAgg, &sc) }},
		{"ExecuteBatch_topk64", func() { resTopK = ExecuteSharedScanBatchInto(tbl, qTopK, resTopK, &sc) }},
		{"SubmitInto_ticket", func() { _ = hub.SubmitInto(qTopK[0], ticketTop, &ticket) }},
	} {
		for range 5 {
			tc.fn()
		}
		if allocs := alloctest.PerRun(100, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkSharedScanHubScaling(b *testing.B) {
	const rows = 1_048_576 // 16 MiB Key+Val (exceeds L1/L2, stresses memory bandwidth)
	tbl := makeSharedScanTable(rows, 2026)
	var sc SharedScanScratch
	bytesPerQuery := int64(rows * 16)

	for _, qCount := range []int{1, 8, 32, 64} {
		queries := make([]SharedScanQuery, qCount)
		results := make([]SharedScanResult, qCount)
		for i := range qCount {
			lo := int64((i * 13) % 900)
			queries[i] = SharedScanQuery{KeyLo: lo, KeyHi: lo + 80}
		}
		b.Run(fmt.Sprintf("fused/Q=%d", qCount), func(b *testing.B) {
			b.SetBytes(bytesPerQuery * int64(qCount))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				results = ExecuteSharedScanBatchInto(tbl, queries, results, &sc)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*qCount), "ns/query")
		})
		b.Run(fmt.Sprintf("independent/Q=%d", qCount), func(b *testing.B) {
			b.SetBytes(bytesPerQuery * int64(qCount))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				for i, q := range queries {
					results[i] = refIndependentScan(tbl, q)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*qCount), "ns/query")
		})
	}
}
