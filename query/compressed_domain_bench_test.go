package query

import (
	"bytes"
	"math/rand/v2"
	"testing"
)

var cdeBenchSink uint64
var cdeBenchSumSink CDEInt128

// BenchmarkCDE1M compares CDE direct compressed-domain execution against flat
// decompressed scanning on 1,000,000-row columns.
func BenchmarkCDE1M(b *testing.B) {
	const n = 1_000_000

	// 1. RLE-direct vs flat int64 SUM/COUNT/MIN/MAX (ClickBench-style sorted/low-card).
	flatInts := make([]int64, n)
	for i := range n {
		flatInts[i] = int64(i / 4096) // 245 runs over 1M rows
	}
	var rle CDERLEInt64
	if err := rle.Encode(flatInts, nil); err != nil {
		b.Fatal(err)
	}
	b.Run("RLE_SumCountMinMax_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			agg, err := rle.SumCountMinMax()
			if err != nil {
				b.Fatal(err)
			}
			cdeBenchSumSink = agg.Sum
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("Flat_SumCountMinMax_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var sum CDEInt128
			mn, mx := flatInts[0], flatInts[0]
			for _, v := range flatInts {
				sum = sum.AddInt64(v)
				if v < mn {
					mn = v
				}
				if v > mx {
					mx = v
				}
			}
			cdeBenchSumSink = sum
			cdeBenchSink = uint64(mn ^ mx)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	// 2. Dict-code-direct LIKE filter + GROUP BY vs raw [][]byte scan.
	vocab := []string{
		"https://vibedb.io/docs/sql",
		"https://vibedb.io/blog/release",
		"https://api.example.com/v1/query",
		"https://api.example.com/v1/ingest",
		"https://cdn.static.net/assets/app.js",
		"https://cdn.static.net/assets/style.css",
		"http://localhost:8080/healthz",
		"http://localhost:8080/metrics",
	}
	rawStrs := make([][]byte, n)
	vals := make([]int64, n)
	rng := rand.New(rand.NewPCG(7, 13))
	for i := range n {
		rawStrs[i] = []byte(vocab[rng.IntN(len(vocab))])
		vals[i] = int64(i & 255)
	}
	var dc CDEDictColumn
	if err := dc.Encode(rawStrs, nil); err != nil {
		b.Fatal(err)
	}
	var df CDEDictFilterScratch
	likePat := []byte("https://vibedb.io/%")
	b.Run("Dict_LIKE_Count_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := dc.PrepareLike(likePat, &df); err != nil {
				b.Fatal(err)
			}
			cdeBenchSink = dc.CountMatching(&df)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("Flat_LIKE_Count_1M", func(b *testing.B) {
		prefix := []byte("https://vibedb.io/")
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var cnt uint64
			for _, s := range rawStrs {
				if bytes.HasPrefix(s, prefix) {
					cnt++
				}
			}
			cdeBenchSink = cnt
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	var dg CDEDictGroupScratch
	b.Run("Dict_GroupBy_SumCount_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := dc.GroupBySumCount(vals, nil, &dg); err != nil {
				b.Fatal(err)
			}
			cdeBenchSumSink = dg.Sums[0]
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("Flat_GroupBy_SumCount_1M", func(b *testing.B) {
		m := make(map[string]CDEInt128, len(vocab))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			clear(m)
			for i, s := range rawStrs {
				k := string(s)
				m[k] = m[k].AddInt64(vals[i])
			}
			cdeBenchSumSink = m[vocab[0]]
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	// 3. FSST symbol-space prefix filter vs full decode + HasPrefix.
	var fc CDEFSSTColumn
	if err := fc.Encode(rawStrs, nil); err != nil {
		b.Fatal(err)
	}
	var ff CDEFSSTFilterScratch
	prefix := []byte("http://localhost:8080")
	b.Run("FSST_Prefix_SymbolSpace_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cnt, err := fc.FilterPrefixCount(prefix, &ff)
			if err != nil {
				b.Fatal(err)
			}
			cdeBenchSink = cnt
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("FSST_DecodeThenPrefix_1M", func(b *testing.B) {
		var buf []byte
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var cnt uint64
			for i := range n {
				var err error
				buf, _, err = fc.DecodeRowInto(buf[:0], i)
				if err != nil {
					b.Fatal(err)
				}
				if bytes.HasPrefix(buf, prefix) {
					cnt++
				}
			}
			cdeBenchSink = cnt
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	// 4. FOR-direct & FOR-delta-direct SUM vs flat []int64 SUM (bw=8 & arithmetic).
	forVals := make([]int64, n)
	arithVals := make([]int64, n)
	for i := range n {
		forVals[i] = 1_000_000 + int64(i&255)
		arithVals[i] = 1_700_000_000 + int64(i)*10
	}
	var forCol CDEFORColumn
	var fdCol, fdArith CDEFORDeltaColumn
	if err := forCol.Encode(forVals, nil); err != nil {
		b.Fatal(err)
	}
	if err := fdCol.Encode(forVals); err != nil {
		b.Fatal(err)
	}
	if err := fdArith.Encode(arithVals); err != nil {
		b.Fatal(err)
	}
	b.Run("FOR_Sum_bw8_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			s, _, err := forCol.Sum()
			if err != nil {
				b.Fatal(err)
			}
			cdeBenchSumSink = s
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("FORDelta_Sum_nonarith_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			s, _, err := fdCol.Sum()
			if err != nil {
				b.Fatal(err)
			}
			cdeBenchSumSink = s
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("FORDelta_Sum_arith_O1_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			s, _, err := fdArith.Sum()
			if err != nil {
				b.Fatal(err)
			}
			cdeBenchSumSink = s
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("Flat_Sum_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var s CDEInt128
			for _, v := range forVals {
				s = s.AddInt64(v)
			}
			cdeBenchSumSink = s
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
}
