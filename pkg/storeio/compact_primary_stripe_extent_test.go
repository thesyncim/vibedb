package storeio

import (
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchcorpus"
)

func legacyPow2ExtentClass(need int) int {
	if need <= 4<<10 {
		return 4 << 10
	}
	if need <= 8<<10 {
		return 8 << 10
	}
	if need <= 16<<10 {
		return 16 << 10
	}
	if need <= 32<<10 {
		return 32 << 10
	}
	if need <= CommonPrimaryLeafMaxExtentBytes {
		return CommonPrimaryLeafMaxExtentBytes
	}
	return (need + int(physicalPageQuantum) - 1) &^ (int(physicalPageQuantum) - 1)
}

func TestCompactPrimaryStripeExtentClassBoundaries(t *testing.T) {
	cases := []struct {
		need int
		want int
	}{
		{0, 4 << 10},
		{1, 4 << 10},
		{4 << 10, 4 << 10},
		{(4 << 10) + 1, 8 << 10},
		{8 << 10, 8 << 10},
		{(8 << 10) + 1, 12 << 10},
		{12 << 10, 12 << 10},
		{(12 << 10) + 1, 16 << 10},
		{16 << 10, 16 << 10},
		{(16 << 10) + 1, 24 << 10},
		{24 << 10, 24 << 10},
		{(24 << 10) + 1, 32 << 10},
		{32 << 10, 32 << 10},
		{(32 << 10) + 1, 48 << 10},
		{48 << 10, 48 << 10},
		{(48 << 10) + 1, 64 << 10},
		{64 << 10, 64 << 10},
		{(64 << 10) + 1, 68 << 10},
	}
	for _, tc := range cases {
		got := compactPrimaryStripeExtentClass(tc.need)
		if got != tc.want {
			t.Fatalf("compactPrimaryStripeExtentClass(%d) = %d, want %d", tc.need, got, tc.want)
		}
		if got%int(physicalPageQuantum) != 0 {
			t.Fatalf("extent %d is not a multiple of 4 KiB quantum", got)
		}
	}
}

// buildRecordsForTargetLeafNeed builds a realistic slice of compact primary
// leaf records whose encoded page requirement (header + payload + trailer)
// lands in [targetMin, targetMax].
func buildRecordsForTargetLeafNeed(
	tb testing.TB,
	corpus []benchcorpus.Document,
	builder *UnifiedPrimaryLeafBuilder,
	targetMin, targetMax int,
) ([]CommonPrimaryLeafRecord, int) {
	tb.Helper()
	all := make([]CommonPrimaryLeafRecord, len(corpus))
	for i := range corpus {
		all[i] = CommonPrimaryLeafRecord{
			Key:   []byte(corpus[i].Key),
			Value: CommonPrimaryLeafValue{Inline: corpus[i].JSON},
		}
	}
	lo, hi := 1, len(all)
	bestCount, bestNeed := 0, 0
	for lo <= hi {
		mid := (lo + hi) / 2
		payload, err := BuildCompactPrimaryStripePayload(all[:mid], builder)
		if err != nil {
			tb.Fatalf("build payload (%d rows): %v", mid, err)
		}
		need := PageHeaderSize + len(payload) + PageTrailerSize
		if need < targetMin {
			lo = mid + 1
		} else if need > targetMax {
			hi = mid - 1
		} else {
			bestCount, bestNeed = mid, need
			break
		}
	}
	if bestCount == 0 {
		tb.Fatalf("could not find record count with need in [%d, %d]", targetMin, targetMax)
	}
	return all[:bestCount], bestNeed
}

func TestCompactPrimaryStripeFinerExtentSavings(t *testing.T) {
	type targetCase struct {
		name      string
		targetMin int
		targetMax int
		wantFiner int
		wantPow2  int
	}
	targets := []targetCase{
		{name: "5KiB", targetMin: 4600, targetMax: 5600, wantFiner: 8 << 10, wantPow2: 8 << 10},
		{name: "10KiB", targetMin: 9500, targetMax: 11000, wantFiner: 12 << 10, wantPow2: 16 << 10},
		{name: "18KiB", targetMin: 17400, targetMax: 19400, wantFiner: 24 << 10, wantPow2: 32 << 10},
		{name: "22KiB", targetMin: 21500, targetMax: 23500, wantFiner: 24 << 10, wantPow2: 32 << 10},
		{name: "35KiB", targetMin: 34500, targetMax: 37500, wantFiner: 48 << 10, wantPow2: 64 << 10},
		{name: "44KiB", targetMin: 43000, targetMax: 46500, wantFiner: 48 << 10, wantPow2: 64 << 10},
	}

	corpus := benchcorpus.Corpus(2048, true)
	builder := NewUnifiedPrimaryLeafBuilder()
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)

	var totalFiner, totalPow2 int
	for _, tc := range targets {
		records, need := buildRecordsForTargetLeafNeed(t, corpus, builder, tc.targetMin, tc.targetMax)
		page, err := EncodeBestCompactPrimaryStripe(
			dst,
			CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0},
			storeID,
			records,
			builder,
		)
		if err != nil {
			t.Fatalf("%s: encode failed: %v", tc.name, err)
		}
		if len(page) != tc.wantFiner {
			t.Fatalf("%s (need=%d): len(page)=%d, want %d", tc.name, need, len(page), tc.wantFiner)
		}
		pow2 := legacyPow2ExtentClass(need)
		if pow2 != tc.wantPow2 {
			t.Fatalf("%s (need=%d): pow2=%d, want %d", tc.name, need, pow2, tc.wantPow2)
		}
		view, err := OpenCompactPrimaryStripe(
			page, storeID, 0,
			PageRef{
				Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID,
				Generation: 1, Kind: PagePrimaryLeaf,
			},
			1, unifiedTestBounds(),
		)
		if err != nil {
			t.Fatalf("%s: open failed: %v", tc.name, err)
		}
		if view.Len() != len(records) {
			t.Fatalf("%s: view rows=%d, want %d", tc.name, view.Len(), len(records))
		}
		totalFiner += len(page)
		totalPow2 += pow2
	}

	savedPct := 100 * float64(totalPow2-totalFiner) / float64(totalPow2)
	t.Logf("total encoded leaf bytes: finer=%d pow2=%d saved=%d (%.2f%%)",
		totalFiner, totalPow2, totalPow2-totalFiner, savedPct)
	if savedPct < 15.0 {
		t.Fatalf("savedPct=%.2f%%, want >= 15%%", savedPct)
	}
}

func TestCompactPrimaryStripeFinerExtentPageCache(t *testing.T) {
	targets := []struct {
		name      string
		targetMin int
		targetMax int
	}{
		{"5KiB", 4600, 5600},
		{"10KiB", 9500, 11000},
		{"18KiB", 17400, 19400},
		{"22KiB", 21500, 23500},
		{"35KiB", 34500, 37500},
		{"44KiB", 43000, 46500},
	}

	corpus := benchcorpus.Corpus(2048, true)
	builder := NewUnifiedPrimaryLeafBuilder()
	storeID := unifiedTestStoreID()
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)

	file, err := os.CreateTemp(t.TempDir(), "finer-extents-*.vdb")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })

	layout, err := MutableStoreLayout(physicalPageQuantum)
	if err != nil {
		t.Fatal(err)
	}
	offset := layout.DataStart
	refs := make([]PageRef, len(targets))
	wantRows := make([]int, len(targets))
	var totalFiner, totalPow2 uint64
	for i, tc := range targets {
		records, need := buildRecordsForTargetLeafNeed(t, corpus, builder, tc.targetMin, tc.targetMax)
		bucket := BucketID(i)
		logicalID, ok := CommonPrimaryLeafLogicalID(bucket)
		if !ok {
			t.Fatalf("logical id for bucket %d", bucket)
		}
		page, err := EncodeBestCompactPrimaryStripe(
			dst,
			CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: bucket},
			storeID,
			records,
			builder,
		)
		if err != nil {
			t.Fatalf("%s: encode failed: %v", tc.name, err)
		}
		if _, err := file.WriteAt(page, int64(offset)); err != nil {
			t.Fatalf("%s: write page: %v", tc.name, err)
		}
		refs[i] = PageRef{
			Offset:     offset,
			Length:     uint32(len(page)),
			LogicalID:  logicalID,
			Generation: 1,
			Kind:       PagePrimaryLeaf,
		}
		wantRows[i] = len(records)
		offset += uint64(len(page))
		totalFiner += uint64(len(page))
		totalPow2 += uint64(legacyPow2ExtentClass(need))
	}

	// Use 4 zones (256 KiB) so all 6 leaves (8, 12, 24, 24, 48, 48 KiB) can be
	// pinned simultaneously regardless of zone-class assignment order, and verify
	// that PageCache resident bytes match the finer total (164 KiB vs 216 KiB pow2).
	const cacheCapacity = 256 << 10
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize:      int(physicalPageQuantum),
		MaxPageSize:   CommonPrimaryLeafMaxExtentBytes,
		ResidentBytes: cacheCapacity,
		StoreID:       storeID,
	})
	if err != nil {
		t.Fatal(err)
	}
	leases := make([]PageLease, 0, len(refs))
	t.Cleanup(func() {
		for _, lease := range leases {
			lease.Release()
		}
		if err := cache.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	for i, ref := range refs {
		lease, err := cache.Acquire(ref)
		if err != nil {
			t.Fatalf("%s (len=%d): Acquire failed: %v", targets[i].name, ref.Length, err)
		}
		leases = append(leases, lease)
		bounds := unifiedTestBounds()
		bounds.FileEnd = offset
		view, err := OpenCompactPrimaryStripe(lease.Page(), storeID, BucketID(i), ref, 1, bounds)
		if err != nil {
			t.Fatalf("%s: OpenCompactPrimaryStripe failed: %v", targets[i].name, err)
		}
		if view.Len() != wantRows[i] {
			t.Fatalf("%s: view rows=%d, want %d", targets[i].name, view.Len(), wantRows[i])
		}
	}
	stats := cache.Stats()
	if stats.Evictions != 0 {
		t.Fatalf("PageCache evictions = %d, want 0", stats.Evictions)
	}
	if stats.ResidentBytes != totalFiner {
		t.Fatalf("PageCache ResidentBytes = %d, want %d", stats.ResidentBytes, totalFiner)
	}
	if stats.ResidentBytes >= totalPow2 {
		t.Fatalf("PageCache ResidentBytes = %d, want < pow2 %d", stats.ResidentBytes, totalPow2)
	}
}

func BenchmarkCompactPrimaryStripeExtentSavings(b *testing.B) {
	type targetCase struct {
		name      string
		targetMin int
		targetMax int
	}
	targets := []targetCase{
		{name: "5KiB", targetMin: 4600, targetMax: 5600},
		{name: "10KiB", targetMin: 9500, targetMax: 11000},
		{name: "18KiB", targetMin: 17400, targetMax: 19400},
		{name: "22KiB", targetMin: 21500, targetMax: 23500},
		{name: "35KiB", targetMin: 34500, targetMax: 37500},
		{name: "44KiB", targetMin: 43000, targetMax: 46500},
	}

	corpus := benchcorpus.Corpus(2048, true)
	builder := NewUnifiedPrimaryLeafBuilder()
	storeID := unifiedTestStoreID()
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)

	recordSets := make([][]CommonPrimaryLeafRecord, len(targets))
	var totalFiner, totalPow2 int
	for i, tc := range targets {
		records, need := buildRecordsForTargetLeafNeed(b, corpus, builder, tc.targetMin, tc.targetMax)
		recordSets[i] = records
		page, err := EncodeBestCompactPrimaryStripe(
			dst,
			CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0},
			storeID,
			records,
			builder,
		)
		if err != nil {
			b.Fatalf("%s: warmup encode: %v", tc.name, err)
		}
		totalFiner += len(page)
		totalPow2 += legacyPow2ExtentClass(need)
	}
	savedPct := 100 * float64(totalPow2-totalFiner) / float64(totalPow2)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for _, records := range recordSets {
			if _, err := EncodeBestCompactPrimaryStripe(
				dst,
				CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0},
				storeID,
				records,
				builder,
			); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.ReportMetric(float64(totalFiner), "disk_bytes")
	b.ReportMetric(float64(totalPow2), "pow2_bytes")
	b.ReportMetric(savedPct, "saved_pct")
}
