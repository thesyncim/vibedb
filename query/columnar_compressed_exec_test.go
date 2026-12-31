package query

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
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
	// StripeEncoder emits EncDict for zero-decompression join verification).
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

	// 3. Differential: CompressedDictEquiJoinInto (Inner) + whole-relation Semi/Anti oracle.
	var jExec Exec
	joinCur, handled, err := CompressedDictEquiJoinInto(&jExec, CompressedJoinSpec{
		FactSnaps: []*durable.Snapshot{&logSnap},
		FactCol:   3,
		DimSnaps:  []*durable.Snapshot{&dimSnap},
		DimCol:    0,
		Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
	})
	if err != nil || !handled {
		t.Fatalf("CompressedDictEquiJoinInto Inner: handled=%v err=%v", handled, err)
	}
	if !joinCur.Next() {
		t.Fatalf("join cursor empty")
	}
	gotInner, _ := jExec.Result.Columns[0].Cells[0].Int64()
	if uint64(gotInner) != refJoinInner {
		t.Fatalf("join inner got=%d want=%d", gotInner, refJoinInner)
	}
	gotSemi, gotAnti := evalWholeRelationSemiAnti(t, &dimSnap, 0, &logSnap, 3, &sc)
	if gotSemi != refJoinSemi {
		t.Fatalf("join semi got=%d want=%d", gotSemi, refJoinSemi)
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
		partSnaps      []*durable.Snapshot
	)
	for bi := 0; bi < numBlocks; bi++ {
		p := filepath.Join(dir, fmt.Sprintf("part_%d.vjc", bi))
		tbl, f := openExecTestTable(t, p, execTestLogSpecs())
		defer f.Close()
		defer tbl.Close()

		baseTS := int64(1_700_000_000_000) + int64(bi)*100_000_000
		ks, wb, rawBytes := buildExecLogBlock(blockRows, baseTS, bi, needleBlock, needle)
		totalJSONBytes += uint64(rawBytes)
		// Keep time order (EncDoD timestamps + EncDict services) for zero-decompress join & agg bench.
		if err := tbl.PutColumnarWideBatch(ks, wb, nil, []int{3, 4}); err != nil {
			t.Fatalf("part %d PutColumnarWideBatch: %v", bi, err)
		}
		snap := new(durable.Snapshot)
		if err := tbl.SnapshotInto(snap); err != nil {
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
	// StripeEncoder emits EncDict for zero-decompression join verification).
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
		_, _ = ScanCompressedFiltered(partSnaps[i], likePreds, []int{4}, &sc, nil)
	}
	const iters = 20
	t0 := time.Now()
	for it := 0; it < iters; it++ {
		totalSkipped, totalBlocks, likeMatches = 0, 0, 0
		for i := range partSnaps {
			st, err := ScanCompressedFiltered(partSnaps[i], likePreds, []int{4}, &sc, func(b *columnbatch.Batch, sel []uint32) error {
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
	var jExec Exec
	t1 := time.Now()
	for it := 0; it < iters; it++ {
		joinMatches = 0
		cur, handled, err := CompressedDictEquiJoinInto(&jExec, CompressedJoinSpec{
			FactSnaps: partSnaps,
			FactCol:   3,
			DimSnaps:  []*durable.Snapshot{&dimSnap},
			DimCol:    0,
			Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
		})
		if err != nil || !handled {
			t.Fatalf("join bench: handled=%v err=%v", handled, err)
		}
		if cur.Next() {
			v, _ := jExec.Result.Columns[0].Cells[0].Int64()
			joinMatches = uint64(v)
		}
	}
	joinDur := time.Since(t1) / iters

	// 3. Time-bucket aggregation across all 262,144 rows.
	var bktBuf []columnbatch.TimeBucketCount
	t2 := time.Now()
	for it := 0; it < iters; it++ {
		for i := range partSnaps {
			var err error
			bktBuf, _, err = CompressedTimeBucketAgg(partSnaps[i], 0, 60_000, nil, &sc, bktBuf)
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

	t.Logf("BENCH 262,144 rows (4x65,536 wide VCSD blocks):")
	t.Logf("  raw JSON: %.2f MiB | wide VCSD stripes: %.2f MiB (%.1fx) | total .vjc file bytes: %.2f MiB (%.1fx)",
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

func TestAggregateEncodedTimeBucketDictParityAndZeroAlloc(t *testing.T) {
	specs := execTestLogSpecs()
	const rows = 4096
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

	services := []string{"auth", "billing", "catalog", "gateway"}
	for r := 0; r < rows; r++ {
		// Deliberately cross negative -> 0 -> positive timestamps to verify
		// SQL truncation-toward-zero semantics (NOT floor division!).
		ts := int64(r-2048) * 1000
		if r%97 == 0 {
			wb.Cols[0].SetNull(r)
		} else {
			wb.Cols[0].I64[r] = ts
		}
		if r%53 == 0 {
			wb.Cols[1].SetNull(r)
		} else {
			wb.Cols[1].I64[r] = int64(200 + (r%4)*100)
		}
		if r%61 == 0 {
			wb.Cols[2].SetNull(r)
		} else {
			wb.Cols[2].F64[r] = 1.5 + float64(r%80)*0.5
		}
		if r%37 == 0 {
			wb.Cols[3].SetNull(r)
		} else {
			sv := services[r%len(services)]
			off := len(wb.Cols[3].Arena)
			wb.Cols[3].Arena = append(wb.Cols[3].Arena, sv...)
			wb.Cols[3].Refs[r] = columnbatch.PackRef(off, len(sv))
		}
		off := len(wb.Cols[4].Arena)
		wb.Cols[4].Arena = append(wb.Cols[4].Arena, "ok"...)
		wb.Cols[4].Refs[r] = columnbatch.PackRef(off, 2)
	}
	wb.Rows = rows

	stripe, err := columnbatch.EncodeWideStripe(nil, &wb)
	if err != nil {
		t.Fatalf("EncodeWideStripe: %v", err)
	}

	const bucketWidth = int64(60_000)
	aggSpecs := []columnbatch.TimeBucketAggSpec{
		{Col: -1, Op: columnbatch.TimeBucketAggCountStar},
		{Col: 1, Op: columnbatch.TimeBucketAggCountCol},
		{Col: 1, Op: columnbatch.TimeBucketAggSum},
		{Col: 2, Op: columnbatch.TimeBucketAggMin},
		{Col: 2, Op: columnbatch.TimeBucketAggMax},
		{Col: 2, Op: columnbatch.TimeBucketAggAvg},
	}

	type refKey struct {
		bk     int64
		bkNull bool
		sv     string
		svNull bool
	}
	type refVal struct {
		cntStar int64
		cntCol  int64
		sumI64  int64
		hasF64  bool
		minF64  float64
		maxF64  float64
		sumF64  float64
		cntF64  int64
	}

	for _, tc := range []struct {
		name     string
		multiply bool
		hasSel   bool
		sel      []uint32
	}{
		{name: "full_mul", multiply: true},
		{name: "full_div", multiply: false},
		{name: "sparse_sel_mul", multiply: true, hasSel: true, sel: []uint32{0, 1, 37, 53, 61, 97, 1990, 2047, 2048, 2049, 2100, 4095}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := make(map[refKey]*refVal)
			addRef := func(r int) {
				var k refKey
				if wb.Cols[0].IsNull(r) {
					k.bkNull = true
				} else {
					bk := wb.Cols[0].I64[r] / bucketWidth
					if tc.multiply {
						bk *= bucketWidth
					}
					k.bk = bk
				}
				if wb.Cols[3].IsNull(r) {
					k.svNull = true
				} else {
					k.sv = string(wb.Cols[3].Bytes(r))
				}
				v := want[k]
				if v == nil {
					v = &refVal{}
					want[k] = v
				}
				v.cntStar++
				if !wb.Cols[1].IsNull(r) {
					v.cntCol++
					v.sumI64 += wb.Cols[1].I64[r]
				}
				if !wb.Cols[2].IsNull(r) {
					f := wb.Cols[2].F64[r]
					if !v.hasF64 {
						v.minF64, v.maxF64 = f, f
						v.hasF64 = true
					} else {
						if f < v.minF64 {
							v.minF64 = f
						}
						if f > v.maxF64 {
							v.maxF64 = f
						}
					}
					v.sumF64 += f
					v.cntF64++
				}
			}
			if tc.hasSel {
				for _, r := range tc.sel {
					addRef(int(r))
				}
			} else {
				for r := 0; r < rows; r++ {
					addRef(r)
				}
			}

			var res columnbatch.TimeBucketDictResult
			var sc columnbatch.CompressedOpScratch
			ok, err := columnbatch.AggregateEncodedTimeBucketDict(
				stripe, 0, bucketWidth, tc.multiply, 3, aggSpecs, tc.sel, tc.hasSel, &res, &sc,
			)
			if err != nil || !ok {
				t.Fatalf("AggregateEncodedTimeBucketDict: ok=%v err=%v", ok, err)
			}
			if len(res.Keys) != len(want) {
				t.Fatalf("group count got=%d want=%d", len(res.Keys), len(want))
			}
			nSpecs := len(aggSpecs)
			for i := range res.Keys {
				rk := res.Keys[i]
				var k refKey
				k.bk = rk.Bucket
				k.bkNull = rk.BucketNull
				k.svNull = rk.GroupNull
				if !rk.GroupNull {
					off := res.GroupBytesOff[rk.GroupCode]
					ln := res.GroupBytesLen[rk.GroupCode]
					k.sv = string(res.GroupArena[off : off+ln])
				}
				w := want[k]
				if w == nil {
					t.Fatalf("unexpected group key %+v", k)
				}
				ag := res.Aggs[i*nSpecs : (i+1)*nSpecs]
				if ag[0].Count != w.cntStar {
					t.Fatalf("%+v count(*): got=%d want=%d", k, ag[0].Count, w.cntStar)
				}
				if ag[1].Count != w.cntCol {
					t.Fatalf("%+v count(col): got=%d want=%d", k, ag[1].Count, w.cntCol)
				}
				if ag[2].SumI64 != w.sumI64 {
					t.Fatalf("%+v sum: got=%d want=%d", k, ag[2].SumI64, w.sumI64)
				}
				if ag[3].HasExtreme != w.hasF64 || (w.hasF64 && ag[3].MinF64 != w.minF64) {
					t.Fatalf("%+v min: got=%v want=%v", k, ag[3].MinF64, w.minF64)
				}
				if ag[4].HasExtreme != w.hasF64 || (w.hasF64 && ag[4].MaxF64 != w.maxF64) {
					t.Fatalf("%+v max: got=%v want=%v", k, ag[4].MaxF64, w.maxF64)
				}
				if w.cntF64 > 0 && math.Abs(ag[5].SumF64/float64(ag[5].Count)-w.sumF64/float64(w.cntF64)) > 1e-9 {
					t.Fatalf("%+v avg mismatch", k)
				}
			}
			// Warm run must be 0 allocs/op.
			allocs := testing.AllocsPerRun(50, func() {
				_, _ = columnbatch.AggregateEncodedTimeBucketDict(
					stripe, 0, bucketWidth, tc.multiply, 3, aggSpecs, tc.sel, tc.hasSel, &res, &sc,
				)
			})
			if allocs != 0 {
				t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
			}
		})
	}
}

func TestDecodeWideStripeChunkWithScratchParityAndZeroAlloc(t *testing.T) {
	const rows = 8000
	_, wb, _ := buildExecLogBlock(rows, 1_700_000_000_000, 0, -1, "")
	stripe, err := columnbatch.EncodeWideStripe(nil, wb)
	if err != nil {
		t.Fatalf("EncodeWideStripe: %v", err)
	}
	cols := []int{0, 2}
	refBatch := columnbatch.GetBatch()
	gotBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(refBatch)
	defer columnbatch.PutBatch(gotBatch)
	var sc columnbatch.CompressedOpScratch

	for _, start := range []int{0, 4096} {
		cr := min(columnbatch.MaxBatchRows, rows-start)
		if err := columnbatch.DecodeWideStripeChunkInto(refBatch, stripe, start, cr, cols); err != nil {
			t.Fatalf("ref decode: %v", err)
		}
		if err := columnbatch.DecodeWideStripeChunkWithScratchInto(gotBatch, stripe, start, cr, cols, &sc); err != nil {
			t.Fatalf("scratch decode: %v", err)
		}
		for r := 0; r < cr; r++ {
			if gotBatch.Cols[0].I64[r] != refBatch.Cols[0].I64[r] {
				t.Fatalf("col 0 row %d mismatch", start+r)
			}
			if gotBatch.Cols[1].F64[r] != refBatch.Cols[1].F64[r] {
				t.Fatalf("col 1 row %d mismatch", start+r)
			}
		}
	}
	allocs := testing.AllocsPerRun(50, func() {
		_ = columnbatch.DecodeWideStripeChunkWithScratchInto(gotBatch, stripe, 0, 4096, cols, &sc)
		_ = columnbatch.DecodeWideStripeChunkWithScratchInto(gotBatch, stripe, 4096, rows-4096, cols, &sc)
	})
	if !raceDetectorEnabled() && allocs != 0 {
		t.Fatalf("DecodeWideStripeChunkWithScratchInto warm allocs = %.2f, want 0", allocs)
	}
}

func TestSingleSnapshotMultiBlockParallelAndSparseOrder(t *testing.T) {
	dir := t.TempDir()
	tbl, f := openExecTestTable(t, filepath.Join(dir, "logs_par.vjc"), execTestLogSpecs())
	defer f.Close()
	defer tbl.Close()

	const (
		blockRows = 4096
		numBlocks = 4
	)
	var allKeys [][]byte
	batches := make([]*columnbatch.Batch, 0, numBlocks)
	for bi := 0; bi < numBlocks; bi++ {
		baseTS := int64(1_700_000_000_000) + int64(bi)*10_000_000
		ks, wb, _ := buildExecLogBlock(blockRows, baseTS, bi, 2, "fatal upstream_timeout shard=09")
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
	if err := tbl.PutColumnarBatches(allKeys, batches); err != nil {
		t.Fatalf("PutColumnarBatches: %v", err)
	}
	for _, b := range batches {
		columnbatch.PutBatch(b)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Close()

	// Exercise scanWideBlocksParallel with workers=4 over a SINGLE snapshot with 4 blocks.
	snaps := []*durable.Snapshot{snap}
	var cScs [4]*CompressedExecScratch
	for i := range cScs {
		cScs[i] = &CompressedExecScratch{}
	}
	var totalMatched uint64
	var mu sync.Mutex
	cs, err := scanWideBlocksParallel(snaps, 4, []CompressedPredicate{
		{Kind: PredBytesEq, Col: 3, BytesVal: []byte("svc-02")},
		{Kind: PredBytesLike, Col: 4, Pattern: "%upstream_timeout%"},
	}, cScs[:], func(_ int, _ int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, _ []CompressedPredicate) error {
		if hasSel && len(sel) > 0 {
			dst := columnbatch.GetBatch()
			defer columnbatch.PutBatch(dst)
			var sc columnbatch.CompressedOpScratch
			if derr := vs.DecodeSelectedRowsInto(dst, sel, []int{0, 2, 3, 4}, &sc); derr != nil {
				return derr
			}
			if dst.Rows != len(sel) {
				return fmt.Errorf("sparse rows=%d want %d", dst.Rows, len(sel))
			}
			mu.Lock()
			totalMatched += uint64(len(sel))
			mu.Unlock()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("scanWideBlocksParallel: %v", err)
	}
	if cs.BlocksTotal != numBlocks {
		t.Fatalf("BlocksTotal=%d want %d", cs.BlocksTotal, numBlocks)
	}
	if cs.RowsMatched != totalMatched {
		t.Fatalf("RowsMatched=%d want %d", cs.RowsMatched, totalMatched)
	}
}

func TestContainsFoldASCIIAndResidualZeroAlloc(t *testing.T) {
	cases := []struct {
		h, n string
		want bool
	}{
		{"Hello World", "", true},
		{"", "a", false},
		{"Upstream_Timeout_Cluster", "upstream_timeout", true},
		{"UPSTREAM_TIMEOUT", "TIMEOUT", true},
		{"upstream", "downstream", false},
		{"abc", "abcd", false},
		{"Café Résumé", "café", true},
		{"Café Résumé", "RÉSUMÉ", true},
		{"Café Résumé", "espresso", false},
	}
	for _, tc := range cases {
		if got := containsFoldASCII([]byte(tc.h), []byte(tc.n)); got != tc.want {
			t.Fatalf("containsFoldASCII(%q, %q) = %v, want %v", tc.h, tc.n, got, tc.want)
		}
	}

	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(columnbatch.ColSpec{Name: "msg", Type: columnbatch.TypeBytes})
	b.Cols[0].AppendBytes([]byte("ERROR Upstream_Timeout shard=09"))
	b.Rows = 1
	cols := []int{0}
	preds := []CompressedPredicate{
		{Kind: PredBytesTokens, Col: 0, Tokens: [][]byte{[]byte("error"), []byte("upstream_timeout")}},
	}
	if !evalResidualRow(b, 0, cols, preds) {
		t.Fatal("expected residual tokens predicate to match")
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if !evalResidualRow(b, 0, cols, preds) {
			t.Fatal("unexpected mismatch")
		}
	}); allocs != 0 {
		t.Fatalf("evalResidualRow ASCII tokens allocs = %.2f, want 0", allocs)
	}
}
