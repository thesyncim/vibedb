package query

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func execTestLogSpecs() []columnbatch.ColSpec {
	return []columnbatch.ColSpec{
		{Name: "ts", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "latency_ms", Type: columnbatch.TypeFloat64},
		{Name: "service", Type: columnbatch.TypeBytes},
		{Name: "body", Type: columnbatch.TypeBytes},
	}
}

func execTestDimSpecs() []columnbatch.ColSpec {
	return []columnbatch.ColSpec{
		{Name: "service", Type: columnbatch.TypeBytes},
		{Name: "tier", Type: columnbatch.TypeInt64},
	}
}

func buildExecLogBlock(
	rows int,
	baseTS int64,
	blockIdx int,
	needleBlock int,
	needle string,
) ([][]byte, *columnbatch.WideBatch, int) {
	specs := execTestLogSpecs()
	var wb columnbatch.WideBatch
	wb.ResetSchema(specs...)
	nw := columnbatch.NullWords(rows)
	for i := range wb.Cols {
		wb.Cols[i].Rows = rows
		wb.Cols[i].Nulls = make([]uint64, nw)
	}
	wb.Cols[0].I64 = make([]int64, rows)
	wb.Cols[1].I64 = make([]int64, rows)
	wb.Cols[2].F64 = make([]float64, rows)
	wb.Cols[3].Refs = make([]uint64, rows)
	wb.Cols[4].Refs = make([]uint64, rows)

	services := []string{"auth", "billing", "catalog", "gateway", "orders", "search", "metrics", "notify"}
	statuses := []int64{200, 200, 200, 201, 204, 400, 404, 500, 503}
	keys := make([][]byte, rows)
	keyArena := make([]byte, rows*8)
	rawJSONBytes := 0
	baseKey := uint64(blockIdx)*uint64(rows) + 1

	for r := 0; r < rows; r++ {
		off := r * 8
		binary.BigEndian.PutUint64(keyArena[off:off+8], baseKey+uint64(r))
		keys[r] = keyArena[off : off+8 : off+8]

		ts := baseTS + int64(r)*1000
		status := statuses[(r+blockIdx)%len(statuses)]
		lat := 1.0 + float64((r+blockIdx*3)%100)*0.75
		wb.Cols[0].I64[r] = ts
		wb.Cols[1].I64[r] = status
		wb.Cols[2].F64[r] = lat

		var sv string
		if r%31 == 0 {
			wb.Cols[3].SetNull(r)
			sv = "null"
		} else {
			sv = services[(r+blockIdx)%len(services)]
			ao := len(wb.Cols[3].Arena)
			wb.Cols[3].Arena = append(wb.Cols[3].Arena, sv...)
			wb.Cols[3].Refs[r] = columnbatch.PackRef(ao, len(sv))
		}

		var body string
		if blockIdx == needleBlock && (r == 1024 || r == rows-123) {
			body = needle
		} else {
			body = fmt.Sprintf("request completed method=GET route=/v1/items/%d code=%d node=n%d", r%64, status, r%16)
		}
		bo := len(wb.Cols[4].Arena)
		wb.Cols[4].Arena = append(wb.Cols[4].Arena, body...)
		wb.Cols[4].Refs[r] = columnbatch.PackRef(bo, len(body))

		rawJSONBytes += len(fmt.Sprintf(`{"ts":%d,"status":%d,"latency_ms":%.2f,"service":"%s","body":"%s"}`+"\n", ts, status, lat, sv, body))
	}
	wb.Rows = rows
	return keys, &wb, rawJSONBytes
}

func openExecTestTable(t testing.TB, path string, specs []columnbatch.ColSpec) (*durable.Table, *os.File) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("OpenFile(%s): %v", path, err)
	}
	tbl, err := durable.Create(f, durable.Options{
		ColumnarCols: specs,
		Durability:   durable.DurabilitySync,
	})
	if err != nil {
		f.Close()
		t.Fatalf("Create(%s): %v", path, err)
	}
	return tbl, f
}

func TestCompressedExecDifferentialAndZeroAllocSkip(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "logs.vjc")
	dimPath := filepath.Join(dir, "dim.vjc")

	logTbl, logFile := openExecTestTable(t, logPath, execTestLogSpecs())
	defer logFile.Close()
	defer logTbl.Close()

	const (
		blockRows   = 4096
		numBlocks   = 4
		needleBlock = 2
		needle      = "fatal upstream_timeout shard=09 retry=exhausted"
	)

	// Write 4 distinct timestamp-ranged blocks using PutColumnarBatches then Seal.
	var allKeys [][]byte
	batches := make([]*columnbatch.Batch, 0, numBlocks)
	for bi := 0; bi < numBlocks; bi++ {
		baseTS := int64(1_700_000_000_000) + int64(bi)*10_000_000
		ks, wb, _ := buildExecLogBlock(blockRows, baseTS, bi, needleBlock, needle)
		allKeys = append(allKeys, ks...)
		b := columnbatch.GetBatch()
		b.ResetSchema(execTestLogSpecs()...)
		for r := 0; r < blockRows; r++ {
			b.Cols[0].AppendInt64(wb.Cols[0].I64[r])
			b.Cols[1].AppendInt64(wb.Cols[1].I64[r])
			b.Cols[2].AppendFloat64(wb.Cols[2].F64[r])
			if wb.Cols[3].IsNull(r) {
				b.Cols[3].AppendNull()
			} else {
				b.Cols[3].AppendBytes(wb.Cols[3].Bytes(r))
			}
			b.Cols[4].AppendBytes(wb.Cols[4].Bytes(r))
		}
		b.Rows = blockRows
		batches = append(batches, b)
	}
	if err := logTbl.PutColumnarBatches(allKeys, batches); err != nil {
		t.Fatalf("PutColumnarBatches: %v", err)
	}
	for _, b := range batches {
		columnbatch.PutBatch(b)
	}
	// Seal into wide block(s) with WSK1 min/max + VTT1 token/trigram filters on service(3) and body(4).
	if _, err := logTbl.SealWideColumnar(nil, []int{3, 4}); err != nil {
		t.Fatalf("SealWideColumnar: %v", err)
	}

	// Build dimension table matching a subset of services.
	// Build dimension table matching a subset of services (repeated rows so
	// StripeEncoder emits EncDictHash for zero-decompression join verification).
	dimTbl, dimFile := openExecTestTable(t, dimPath, execTestDimSpecs())
	defer dimFile.Close()
	defer dimTbl.Close()
	baseDim := []string{"auth", "billing", "orders"}
	var dimServices []string
	for rep := 0; rep < 32; rep++ {
		dimServices = append(dimServices, baseDim...)
	}
	var dimWB columnbatch.WideBatch
	dimWB.ResetSchema(execTestDimSpecs()...)
	dnw := columnbatch.NullWords(len(dimServices))
	dimWB.Cols[0].Nulls = make([]uint64, dnw)
	dimWB.Cols[1].Nulls = make([]uint64, dnw)
	dimWB.Cols[0].Refs = make([]uint64, len(dimServices))
	dimWB.Cols[1].I64 = make([]int64, len(dimServices))
	dimKeys := make([][]byte, len(dimServices))
	for i, sv := range dimServices {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, uint64(i+1))
		dimKeys[i] = k
		ao := len(dimWB.Cols[0].Arena)
		dimWB.Cols[0].Arena = append(dimWB.Cols[0].Arena, sv...)
		dimWB.Cols[0].Refs[i] = columnbatch.PackRef(ao, len(sv))
		dimWB.Cols[1].I64[i] = int64(i%len(baseDim) + 1)
	}
	dimWB.Cols[0].Rows = len(dimServices)
	dimWB.Cols[1].Rows = len(dimServices)
	dimWB.Rows = len(dimServices)
	if err := dimTbl.PutColumnarWideBatch(dimKeys, &dimWB, nil, []int{0}); err != nil {
		t.Fatalf("dim PutColumnarWideBatch: %v", err)
	}

	var logSnap, dimSnap durable.Snapshot
	if err := logTbl.SnapshotInto(&logSnap); err != nil {
		t.Fatalf("log SnapshotInto: %v", err)
	}
	defer logSnap.Close()
	if err := dimTbl.SnapshotInto(&dimSnap); err != nil {
		t.Fatalf("dim SnapshotInto: %v", err)
	}
	defer dimSnap.Close()

	// Reference decoded counts.
	var (
		refRangeCount uint64
		refLikeCount  uint64
		refILikeCount uint64
		refJoinInner  uint64
		refJoinSemi   uint64
		refJoinAnti   uint64
		refBuckets    = make(map[int64]uint64)
		dimSet        = map[string]bool{"auth": true, "billing": true, "orders": true}
		scanBatch     = columnbatch.GetBatch()
		bucketWidth   = int64(5_000_000)
		tsLo          = int64(1_700_010_000_000)
		tsHi          = int64(1_700_025_000_000)
		statusLo      = int64(500)
		latLo         = float64(20.0)
	)
	defer columnbatch.PutBatch(scanBatch)
	if err := logSnap.ScanColumnarInto(nil, scanBatch, func(b *columnbatch.Batch) error {
		for r := 0; r < b.Rows; r++ {
			ts := b.Cols[0].I64[r]
			st := b.Cols[1].I64[r]
			lat := b.Cols[2].F64[r]
			if ts >= tsLo && ts <= tsHi && st >= statusLo && lat >= latLo {
				refRangeCount++
			}
			body := b.Cols[4].Bytes(r)
			if bytes.Contains(body, []byte("upstream_timeout")) {
				refLikeCount++
			}
			if bytes.Contains(bytes.ToLower(body), []byte("upstream_timeout")) {
				refILikeCount++
			}
			if !b.Cols[3].IsNull(r) {
				sv := string(b.Cols[3].Bytes(r))
				if dimSet[sv] {
					refJoinInner += 32 // each service appears 32x in dim
					refJoinSemi++
				} else {
					refJoinAnti++
				}
			}
			bk := floorDivBucket(ts, bucketWidth)
			refBuckets[bk]++
		}
		return nil
	}); err != nil {
		t.Fatalf("reference scan: %v", err)
	}

	var sc CompressedExecScratch
	defer sc.Release()

	// 1. Differential: conjunctive range filter.
	rangePreds := []CompressedPredicate{
		{Kind: PredInt64Range, Col: 0, LoI64: tsLo, HiI64: tsHi, HasLo: true, HasHi: true},
		{Kind: PredInt64Range, Col: 1, LoI64: statusLo, HasLo: true},
		{Kind: PredFloat64Range, Col: 2, LoF64: latLo, HasLo: true},
	}
	var gotRange uint64
	if _, err := ScanCompressedFiltered(&logSnap, rangePreds, []int{0, 1}, &sc, func(b *columnbatch.Batch, sel []uint32) error {
		gotRange += uint64(len(sel))
		return nil
	}); err != nil {
		t.Fatalf("ScanCompressedFiltered range: %v", err)
	}
	if gotRange != refRangeCount {
		t.Fatalf("range count got=%d want=%d", gotRange, refRangeCount)
	}

	// 2. Differential: LIKE & ILIKE.
	likePreds := []CompressedPredicate{
		{Kind: PredBytesLike, Col: 4, Pattern: "%upstream_timeout%", PatternBytes: []byte("%upstream_timeout%")},
	}
	var gotLike uint64
	if _, err := ScanCompressedFiltered(&logSnap, likePreds, []int{4}, &sc, func(b *columnbatch.Batch, sel []uint32) error {
		gotLike += uint64(len(sel))
		return nil
	}); err != nil {
		t.Fatalf("ScanCompressedFiltered LIKE: %v", err)
	}
	if gotLike != refLikeCount || gotLike != 2 {
		t.Fatalf("LIKE count got=%d want=%d", gotLike, refLikeCount)
	}

	ilikePreds := []CompressedPredicate{
		{Kind: PredBytesLike, Col: 4, Pattern: "%UPSTREAM_TIMEOUT%", PatternBytes: []byte("%UPSTREAM_TIMEOUT%"), CaseInsensitive: true},
	}
	var gotILike uint64
	if _, err := ScanCompressedFiltered(&logSnap, ilikePreds, []int{4}, &sc, func(b *columnbatch.Batch, sel []uint32) error {
		gotILike += uint64(len(sel))
		return nil
	}); err != nil {
		t.Fatalf("ScanCompressedFiltered ILIKE: %v", err)
	}
	if gotILike != refILikeCount || gotILike != 2 {
		t.Fatalf("ILIKE count got=%d want=%d", gotILike, refILikeCount)
	}

	// 3. Differential: CompressedDictHashJoin (Inner, Semi, Anti).
	gotInner, _, err := CompressedDictHashJoin(&dimSnap, 0, &logSnap, 3, columnbatch.JoinInner, nil, &sc)
	if err != nil {
		t.Fatalf("CompressedDictHashJoin Inner: %v", err)
	}
	if gotInner != refJoinInner {
		t.Fatalf("join inner got=%d want=%d", gotInner, refJoinInner)
	}
	gotSemi, _, err := CompressedDictHashJoin(&dimSnap, 0, &logSnap, 3, columnbatch.JoinSemi, nil, &sc)
	if err != nil {
		t.Fatalf("CompressedDictHashJoin Semi: %v", err)
	}
	if gotSemi != refJoinSemi {
		t.Fatalf("join semi got=%d want=%d", gotSemi, refJoinSemi)
	}
	gotAnti, _, err := CompressedDictHashJoin(&dimSnap, 0, &logSnap, 3, columnbatch.JoinAnti, nil, &sc)
	if err != nil {
		t.Fatalf("CompressedDictHashJoin Anti: %v", err)
	}
	if gotAnti != refJoinAnti {
		t.Fatalf("join anti got=%d want=%d", gotAnti, refJoinAnti)
	}

	// 4. Differential: CompressedTimeBucketAgg.
	buckets, _, err := CompressedTimeBucketAgg(&logSnap, 0, bucketWidth, nil, &sc, nil)
	if err != nil {
		t.Fatalf("CompressedTimeBucketAgg: %v", err)
	}
	if len(buckets) != len(refBuckets) {
		t.Fatalf("time buckets len=%d want=%d", len(buckets), len(refBuckets))
	}
	for _, bk := range buckets {
		if refBuckets[bk.Bucket] != bk.Count {
			t.Fatalf("bucket %d got=%d want=%d", bk.Bucket, bk.Count, refBuckets[bk.Bucket])
		}
	}

	// 5. Verify 0.00 allocs/run warm on VTT1 skip pruning (absent needle skips block without reading overflow!).
	absentPreds := []CompressedPredicate{
		{Kind: PredBytesLike, Col: 4, Pattern: "%absent_needle_xyz_99%", PatternBytes: []byte("%absent_needle_xyz_99%")},
	}
	if stats, err := ScanCompressedFiltered(&logSnap, absentPreds, nil, &sc, nil); err != nil {
		t.Fatalf("absent scan: %v", err)
	} else if stats.BlocksSkippedVTT1 != stats.BlocksTotal || stats.OverflowBlocksRead != 0 {
		t.Fatalf("expected 100%% VTT1 skip with 0 overflow reads, got %+v", stats)
	}
	allocs := testing.AllocsPerRun(100, func() {
		_, _ = ScanCompressedFiltered(&logSnap, absentPreds, nil, &sc, nil)
	})
	if allocs != 0 {
		t.Fatalf("warm VTT1 skip allocs = %.2f, want 0", allocs)
	}
}

func TestCompressedExecEndToEndBenchmarkReport(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end wide block benchmark report in -short mode")
	}
	dir := t.TempDir()
	logPath := filepath.Join(dir, "bench_logs.vjc")
	dimPath := filepath.Join(dir, "bench_dim.vjc")

	const (
		blockRows   = storeio.ColumnarWideLeafMaxRows // 65,536
		numBlocks   = 4                               // 262,144 total rows
		needleBlock = 2
		needle      = "fatal upstream_timeout_cluster_99 shard=07"
	)

	// Load 262,144 rows into 4 separate wide blocks using PutColumnarBatches -> SealWideColumnar
	// is 1 table, so we seal each partition child (simulating time-partitioned logs!).
	var (
		totalJSONBytes uint64
		totalDiskBytes uint64
		partTables     []*durable.Table
		partFiles      []*os.File
		partSnaps      []durable.Snapshot
	)
	for bi := 0; bi < numBlocks; bi++ {
		p := filepath.Join(dir, fmt.Sprintf("part_%d.vjc", bi))
		tbl, f := openExecTestTable(t, p, execTestLogSpecs())
		partTables = append(partTables, tbl)
		partFiles = append(partFiles, f)
		defer f.Close()
		defer tbl.Close()

		baseTS := int64(1_700_000_000_000) + int64(bi)*100_000_000
		ks, wb, rawBytes := buildExecLogBlock(blockRows, baseTS, bi, needleBlock, needle)
		totalJSONBytes += uint64(rawBytes)
		// Keep time order (EncDoD timestamps + EncDictHash services) for zero-decompress join & agg bench.
		if err := tbl.PutColumnarWideBatch(ks, wb, nil, []int{3, 4}); err != nil {
			t.Fatalf("part %d PutColumnarWideBatch: %v", bi, err)
		}
		var snap durable.Snapshot
		if err := tbl.SnapshotInto(&snap); err != nil {
			t.Fatalf("part %d SnapshotInto: %v", bi, err)
		}
		defer snap.Close()
		partSnaps = append(partSnaps, snap)

		fi, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat %s: %v", p, err)
		}
		totalDiskBytes += uint64(fi.Size())
	}
	_ = logPath

	// Build dimension table matching a subset of services (repeated rows so
	// StripeEncoder emits EncDictHash for zero-decompression join verification).
	dimTbl, dimFile := openExecTestTable(t, dimPath, execTestDimSpecs())
	defer dimFile.Close()
	defer dimTbl.Close()
	baseDim := []string{"auth", "billing", "orders"}
	var dimServices []string
	for rep := 0; rep < 32; rep++ {
		dimServices = append(dimServices, baseDim...)
	}
	var dimWB columnbatch.WideBatch
	dimWB.ResetSchema(execTestDimSpecs()...)
	dnw := columnbatch.NullWords(len(dimServices))
	dimWB.Cols[0].Nulls = make([]uint64, dnw)
	dimWB.Cols[1].Nulls = make([]uint64, dnw)
	dimWB.Cols[0].Refs = make([]uint64, len(dimServices))
	dimWB.Cols[1].I64 = make([]int64, len(dimServices))
	dimKeys := make([][]byte, len(dimServices))
	for i, sv := range dimServices {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, uint64(i+1))
		dimKeys[i] = k
		ao := len(dimWB.Cols[0].Arena)
		dimWB.Cols[0].Arena = append(dimWB.Cols[0].Arena, sv...)
		dimWB.Cols[0].Refs[i] = columnbatch.PackRef(ao, len(sv))
		dimWB.Cols[1].I64[i] = int64(i%len(baseDim) + 1)
	}
	dimWB.Cols[0].Rows = len(dimServices)
	dimWB.Cols[1].Rows = len(dimServices)
	dimWB.Rows = len(dimServices)
	if err := dimTbl.PutColumnarWideBatch(dimKeys, &dimWB, nil, []int{0}); err != nil {
		t.Fatalf("dim PutColumnarWideBatch: %v", err)
	}
	var dimSnap durable.Snapshot
	if err := dimTbl.SnapshotInto(&dimSnap); err != nil {
		t.Fatalf("dim SnapshotInto: %v", err)
	}
	defer dimSnap.Close()

	var sc CompressedExecScratch
	defer sc.Release()

	// 1. Needle-in-haystack LIKE across 4 wide 65,536-row blocks (262,144 rows).
	likePreds := []CompressedPredicate{
		{Kind: PredBytesLike, Col: 4, Pattern: "%upstream_timeout_cluster_99%", PatternBytes: []byte("%upstream_timeout_cluster_99%")},
	}
	var totalSkipped, totalBlocks int
	var likeMatches uint64
	// Warm once.
	for i := range partSnaps {
		_, _ = ScanCompressedFiltered(&partSnaps[i], likePreds, []int{4}, &sc, nil)
	}
	const iters = 20
	t0 := time.Now()
	for it := 0; it < iters; it++ {
		totalSkipped, totalBlocks, likeMatches = 0, 0, 0
		for i := range partSnaps {
			st, err := ScanCompressedFiltered(&partSnaps[i], likePreds, []int{4}, &sc, func(b *columnbatch.Batch, sel []uint32) error {
				likeMatches += uint64(len(sel))
				return nil
			})
			if err != nil {
				t.Fatalf("LIKE bench: %v", err)
			}
			totalSkipped += st.BlocksSkippedVTT1
			totalBlocks += st.BlocksTotal
		}
	}
	likeDur := time.Since(t0) / iters

	// 2. Compressed DictHash inner join across all 262,144 rows.
	var joinMatches uint64
	t1 := time.Now()
	for it := 0; it < iters; it++ {
		joinMatches = 0
		for i := range partSnaps {
			m, _, err := CompressedDictHashJoin(&dimSnap, 0, &partSnaps[i], 3, columnbatch.JoinInner, nil, &sc)
			if err != nil {
				t.Fatalf("join bench: %v", err)
			}
			joinMatches += m
		}
	}
	joinDur := time.Since(t1) / iters

	// 3. Time-bucket aggregation across all 262,144 rows.
	var bktBuf []columnbatch.TimeBucketCount
	t2 := time.Now()
	for it := 0; it < iters; it++ {
		for i := range partSnaps {
			var err error
			bktBuf, _, err = CompressedTimeBucketAgg(&partSnaps[i], 0, 60_000, nil, &sc, bktBuf)
			if err != nil {
				t.Fatalf("agg bench: %v", err)
			}
		}
	}
	aggDur := time.Since(t2) / iters

	// Also measure stripe-only size vs raw JSON (excluding empty file padding/superblocks).
	var rawStripeBytes uint64
	for i := range partSnaps {
		_ = partSnaps[i].ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
			rawStripeBytes += uint64(v.StripeTotalBytes())
			return nil
		})
	}

	t.Logf("BENCH 262,144 rows (4x65,536 wide VCSB blocks):")
	t.Logf("  raw JSON: %.2f MiB | wide VCSB stripes: %.2f MiB (%.1fx) | total .vjc file bytes: %.2f MiB (%.1fx)",
		float64(totalJSONBytes)/(1<<20),
		float64(rawStripeBytes)/(1<<20),
		float64(totalJSONBytes)/float64(rawStripeBytes),
		float64(totalDiskBytes)/(1<<20),
		float64(totalJSONBytes)/float64(totalDiskBytes),
	)
	t.Logf("  LIKE needle (%d matches): skipped %d/%d blocks (%.0f%%) in %v",
		likeMatches, totalSkipped, totalBlocks,
		100.0*float64(totalSkipped)/float64(totalBlocks),
		likeDur,
	)
	t.Logf("  Compressed DictHash JOIN (%d matches): %v", joinMatches, joinDur)
	t.Logf("  Compressed TimeBucket AGG (60s buckets): %v", aggDur)
}
