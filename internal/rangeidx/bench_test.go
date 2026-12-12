package rangeidx

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// buildLexSimplexDataset generates a realistic bi-temporal Portuguese statutory
// article_versions corpus: numRows versions across numArticles articles
// (avg 3.25 versions/article for 65,000 / 20,000), with strictly non-overlapping
// consecutive amendment intervals per article from 1966..2026 and the latest
// version open-ended [valid_from, infinity).
func buildLexSimplexDataset(numRows, numArticles int) (
	globalIdx *RangeIndex,
	partIdx *PartitionedRangeIndex,
	sampleQueryDay int32,
	sampleQueryRange DateRange,
) {
	rng := rand.New(rand.NewSource(19760425)) // deterministic LexSimplex seed
	globalIdx = NewRangeIndexWithCapacity(numRows)
	partIdx = NewPartitionedRangeIndexWithCapacity(numArticles, numRows)

	baseDay, _ := DaysFromDate(1966, 11, 25) // Código Civil baseline
	endDay, _ := DaysFromDate(2026, 1, 1)
	spanTotal := int(endDay - baseDay)

	// Distribute numRows across numArticles with realistic skew (1..12 versions/article).
	counts := make([]int, numArticles)
	assigned := 0
	for a := 0; a < numArticles && assigned < numRows; a++ {
		counts[a] = 1
		assigned++
	}
	for assigned < numRows {
		a := rng.Intn(numArticles)
		if counts[a] < 14 {
			counts[a]++
			assigned++
		}
	}

	var docID uint64 = 1
	for a := 0; a < numArticles; a++ {
		key := []byte(fmt.Sprintf("diploma:%06d/art:%03d", a/50, a%50))
		vCnt := counts[a]

		// Start date of article enactment.
		curLower := baseDay + int32(rng.Intn(spanTotal-vCnt*90))
		remainingSpan := int(endDay - curLower)
		stepAvg := remainingSpan / vCnt
		if stepAvg < 30 {
			stepAvg = 30
		}

		for v := 0; v < vCnt; v++ {
			var upper int32
			if v == vCnt-1 && rng.Intn(10) < 8 {
				// 80% of articles remain in force today: [valid_from, infinity).
				upper = PosInfDay
			} else {
				dur := int32(30 + rng.Intn(stepAvg))
				upper = curLower + dur
				if upper >= endDay && v < vCnt-1 {
					upper = curLower + 30
				}
			}
			r := DateRange{Lower: curLower, Upper: upper}
			globalIdx.Insert(docID, r)
			if err := partIdx.InsertChecked(key, docID, r); err != nil {
				panic(fmt.Sprintf("LexSimplex dataset construction overlap: %v", err))
			}
			docID++
			curLower = upper // adjacent bi-temporal amendment transition!
		}
	}

	globalIdx.Compact()
	partIdx.Compact()

	sampleQueryDay, _ = DaysFromDate(2018, 6, 15)
	qLo, _ := DaysFromDate(2018, 1, 1)
	qHi, _ := DaysFromDate(2018, 7, 1)
	sampleQueryRange = DateRange{Lower: qLo, Upper: qHi}
	return globalIdx, partIdx, sampleQueryDay, sampleQueryRange
}

func activeArticleKeys(partIdx *PartitionedRangeIndex, day int32, n int) [][]byte {
	keys := make([][]byte, 0, n)
	dst := make([]uint64, 0, 8)
	for a := 0; a < 20_000 && len(keys) < n; a++ {
		k := []byte(fmt.Sprintf("diploma:%06d/art:%03d", a/50, a%50))
		dst = partIdx.LookupPointInto(k, day, dst)
		if len(dst) > 0 {
			keys = append(keys, k)
		}
	}
	return keys
}

func BenchmarkLexSimplex65k_Partitioned_CheckExclude_NoConflict(b *testing.B) {
	_, partIdx, qDay, _ := buildLexSimplexDataset(65_000, 20_000)
	keys := activeArticleKeys(partIdx, qDay, 1024)

	// Non-overlapping pre-enactment interval (guaranteed no conflict).
	earlyLo, _ := DaysFromDate(1960, 1, 1)
	earlyHi, _ := DaysFromDate(1961, 1, 1)
	probeRange := DateRange{Lower: earlyLo, Upper: earlyHi}

	b.ResetTimer()
	var sink bool
	for i := 0; i < b.N; i++ {
		_, sink = partIdx.CheckExclude(keys[i&1023], probeRange, 0)
	}
	if sink {
		b.Fatal("unexpected conflict")
	}
}

func BenchmarkLexSimplex65k_Partitioned_CheckExclude_Conflict(b *testing.B) {
	_, partIdx, qDay, _ := buildLexSimplexDataset(65_000, 20_000)
	keys := activeArticleKeys(partIdx, qDay, 1024)
	probeRange := DateRange{Lower: qDay - 30, Upper: qDay + 30}

	b.ResetTimer()
	var conflicts int
	for i := 0; i < b.N; i++ {
		if _, ok := partIdx.CheckExclude(keys[i&1023], probeRange, 0); ok {
			conflicts++
		}
	}
	if conflicts != b.N {
		b.Fatalf("expected all %d checks to conflict, got %d", b.N, conflicts)
	}
}

func BenchmarkLexSimplex65k_Partitioned_LookupPoint(b *testing.B) {
	_, partIdx, qDay, _ := buildLexSimplexDataset(65_000, 20_000)
	keys := activeArticleKeys(partIdx, qDay, 1024)
	dst := make([]uint64, 0, 16)

	b.ResetTimer()
	var totalHits int
	for i := 0; i < b.N; i++ {
		dst = partIdx.LookupPointInto(keys[i&1023], qDay, dst)
		totalHits += len(dst)
	}
	if totalHits != b.N {
		b.Fatalf("expected %d hits, got %d", b.N, totalHits)
	}
}

func BenchmarkLexSimplex65k_Partitioned_LookupOverlap(b *testing.B) {
	_, partIdx, qDay, qRange := buildLexSimplexDataset(65_000, 20_000)
	keys := activeArticleKeys(partIdx, qDay, 1024)
	dst := make([]uint64, 0, 16)

	b.ResetTimer()
	var totalHits int
	for i := 0; i < b.N; i++ {
		dst = partIdx.LookupOverlapInto(keys[i&1023], qRange, dst)
		totalHits += len(dst)
	}
	if totalHits < b.N {
		b.Fatalf("expected >= %d hits, got %d", b.N, totalHits)
	}
}

func BenchmarkLexSimplex65k_Global_LookupPoint_EarlySelective_SIMD(b *testing.B) {
	globalIdx, _, _, _ := buildLexSimplexDataset(65_000, 20_000)
	earlyDay, _ := DaysFromDate(1972, 6, 15)
	dst := make([]uint64, 0, 65_000)

	b.ResetTimer()
	var hits int
	for i := 0; i < b.N; i++ {
		dst = globalIdx.LookupPointInto(earlyDay, dst)
		hits += len(dst)
	}
	if hits == 0 {
		b.Fatal("expected hits")
	}
}

func BenchmarkLexSimplex65k_Global_LookupPoint_EarlySelective_Scalar(b *testing.B) {
	globalIdx, _, _, _ := buildLexSimplexDataset(65_000, 20_000)
	earlyDay, _ := DaysFromDate(1972, 6, 15)
	dst := make([]uint64, 0, 65_000)

	b.ResetTimer()
	var hits int
	for i := 0; i < b.N; i++ {
		dst = globalIdx.lookupPointScalarInto(earlyDay, dst)
		hits += len(dst)
	}
	if hits == 0 {
		b.Fatal("expected hits")
	}
}

func BenchmarkLexSimplex65k_Global_LookupPoint_SIMD(b *testing.B) {
	globalIdx, _, qDay, _ := buildLexSimplexDataset(65_000, 20_000)
	dst := make([]uint64, 0, 65_000)

	b.ResetTimer()
	var hits int
	for i := 0; i < b.N; i++ {
		dst = globalIdx.LookupPointInto(qDay, dst)
		hits += len(dst)
	}
	if hits == 0 {
		b.Fatal("expected hits")
	}
}

func BenchmarkLexSimplex65k_Global_LookupPoint_Scalar(b *testing.B) {
	globalIdx, _, qDay, _ := buildLexSimplexDataset(65_000, 20_000)
	dst := make([]uint64, 0, 65_000)

	b.ResetTimer()
	var hits int
	for i := 0; i < b.N; i++ {
		dst = globalIdx.lookupPointScalarInto(qDay, dst)
		hits += len(dst)
	}
	if hits == 0 {
		b.Fatal("expected hits")
	}
}

func BenchmarkLexSimplex65k_Global_LookupOverlap_SIMD(b *testing.B) {
	globalIdx, _, _, qRange := buildLexSimplexDataset(65_000, 20_000)
	dst := make([]uint64, 0, 65_000)

	b.ResetTimer()
	var hits int
	for i := 0; i < b.N; i++ {
		dst = globalIdx.LookupOverlapInto(qRange, dst)
		hits += len(dst)
	}
	if hits == 0 {
		b.Fatal("expected hits")
	}
}

func BenchmarkLexSimplex65k_Global_LookupOverlap_Scalar(b *testing.B) {
	globalIdx, _, _, qRange := buildLexSimplexDataset(65_000, 20_000)
	dst := make([]uint64, 0, 65_000)

	b.ResetTimer()
	var hits int
	for i := 0; i < b.N; i++ {
		dst = globalIdx.lookupOverlapScalarInto(qRange, dst)
		hits += len(dst)
	}
	if hits == 0 {
		b.Fatal("expected hits")
	}
}

// Pure 65k-interval SoA kernel benchmarks (low selectivity: ~0.2% match rate)
// isolating vector comparison throughput (SIMD vs Scalar).
func makeLowSelectivitySoA(n int) ([]int32, []int32, []uint64, int32, DateRange) {
	rng := rand.New(rand.NewSource(12345))
	lowers := make([]int32, n)
	uppers := make([]int32, n)
	docIDs := make([]uint64, n)
	for i := 0; i < n; i++ {
		lo := int32(rng.Intn(20000))
		hi := lo + int32(1+rng.Intn(40))
		lowers[i] = lo
		uppers[i] = hi
		docIDs[i] = uint64(i + 1)
	}
	return lowers, uppers, docIDs, 10000, DateRange{Lower: 10000, Upper: 10020}
}

func BenchmarkKernel65k_PointScan_SIMD(b *testing.B) {
	lowers, uppers, docIDs, day, _ := makeLowSelectivitySoA(65_000)
	dst := make([]uint64, 0, 1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dst = scanPointBlockImpl(lowers, uppers, docIDs, nil, 0, day, dst[:0])
	}
	_ = dst
}

func BenchmarkKernel65k_PointScan_Scalar(b *testing.B) {
	lowers, uppers, docIDs, day, _ := makeLowSelectivitySoA(65_000)
	dst := make([]uint64, 0, 1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dst = scanPointBlockScalar(lowers, uppers, docIDs, nil, 0, day, dst[:0])
	}
	_ = dst
}

func BenchmarkKernel65k_OverlapScan_SIMD(b *testing.B) {
	lowers, uppers, docIDs, _, qr := makeLowSelectivitySoA(65_000)
	dst := make([]uint64, 0, 1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dst = scanOverlapBlockImpl(lowers, uppers, docIDs, nil, 0, qr.Lower, qr.Upper, dst[:0])
	}
	_ = dst
}

func BenchmarkKernel65k_OverlapScan_Scalar(b *testing.B) {
	lowers, uppers, docIDs, _, qr := makeLowSelectivitySoA(65_000)
	dst := make([]uint64, 0, 1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dst = scanOverlapBlockScalar(lowers, uppers, docIDs, nil, 0, qr.Lower, qr.Upper, dst[:0])
	}
	_ = dst
}

func BenchmarkParseDateRange(b *testing.B) {
	lit := []byte("[2020-01-01,2024-06-30]")
	var sink DateRange
	var err error
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sink, err = ParseDateRange(lit)
	}
	if err != nil || sink.IsEmpty() {
		b.Fatal("unexpected parse error")
	}
}

func BenchmarkFormatAppend(b *testing.B) {
	r, _ := ParseDateRange([]byte("[2020-01-01,2024-06-30)"))
	dst := make([]byte, 0, 32)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dst = FormatAppend(dst[:0], r)
	}
	_ = dst
}

func BenchmarkVRNG_OpenLexSimplex65k_Partitioned(b *testing.B) {
	_, partIdx, _, _ := buildLexSimplexDataset(65_000, 20_000)
	path := filepath.Join(b.TempDir(), "lexsimplex_65k.vrng")
	if err := partIdx.SaveToFile(path); err != nil {
		b.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		re, err := OpenPartitionedRangeIndex(path)
		if err != nil || re.Len() != 65_000 {
			b.Fatalf("OpenPartitionedRangeIndex: err=%v", err)
		}
	}
	b.ReportMetric(float64(st.Size())/65_000.0, "disk_B/row")
}

func BenchmarkVRNG_OpenLexSimplex65k_Global(b *testing.B) {
	globalIdx, _, _, _ := buildLexSimplexDataset(65_000, 20_000)
	path := filepath.Join(b.TempDir(), "lexsimplex_global_65k.vrng")
	if err := globalIdx.SaveToFile(path); err != nil {
		b.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		re, err := OpenRangeIndex(path)
		if err != nil || re.Len() != 65_000 {
			b.Fatalf("OpenRangeIndex: err=%v", err)
		}
	}
	b.ReportMetric(float64(st.Size())/65_000.0, "disk_B/row")
}
