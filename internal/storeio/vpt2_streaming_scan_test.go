package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

type countingReaderAt struct {
	r     io.ReaderAt
	bytes atomic.Int64
	calls atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := c.r.ReadAt(p, off)
	c.bytes.Add(int64(n))
	c.calls.Add(1)
	return n, err
}

func makeWideTestSchema() VPK1Schema {
	cols := make([]VPK1ColSchema, 16)
	cols[0] = VPK1ColSchema{Kind: VPK1Int64}    // pk (strictly ascending)
	cols[1] = VPK1ColSchema{Kind: VPK1Int64}    // ts (BWV1)
	cols[2] = VPK1ColSchema{Kind: VPK1Int64}    // region (BWV1)
	cols[3] = VPK1ColSchema{Kind: VPK1Int64}    // tenant (nullable int64)
	cols[4] = VPK1ColSchema{Kind: VPK1Int64}    // status (small uint8 delta)
	cols[5] = VPK1ColSchema{Kind: VPK1Int64}    // const_flag (constant)
	cols[6] = VPK1ColSchema{Kind: VPK1Int64}    // metric_a
	cols[7] = VPK1ColSchema{Kind: VPK1Int64}    // metric_b
	cols[8] = VPK1ColSchema{Kind: VPK1Float64}  // price
	cols[9] = VPK1ColSchema{Kind: VPK1Float64}  // discount (const)
	cols[10] = VPK1ColSchema{Kind: VPK1Float64} // score
	cols[11] = VPK1ColSchema{Kind: VPK1Float64} // latency
	cols[12] = VPK1ColSchema{Kind: VPK1Bool}    // active
	cols[13] = VPK1ColSchema{Kind: VPK1Bool}    // verified
	cols[14] = VPK1ColSchema{Kind: VPK1String}  // url (shared FSST)
	cols[15] = VPK1ColSchema{Kind: VPK1String}  // payload (wide unprojected padding!)
	return VPK1Schema{Cols: cols}
}

func fillWideTestLeaf(rng *rand.Rand, leafIdx, leafRows int, basePK int64, withNulls bool) []VPK1ColumnInput {
	pks := make([]int64, leafRows)
	ts := make([]int64, leafRows)
	region := make([]int64, leafRows)
	tenant := make([]int64, leafRows)
	tenantValid := make([]bool, leafRows)
	status := make([]int64, leafRows)
	constFlag := make([]int64, leafRows)
	metricA := make([]int64, leafRows)
	metricB := make([]int64, leafRows)
	price := make([]float64, leafRows)
	discount := make([]float64, leafRows)
	score := make([]float64, leafRows)
	latency := make([]float64, leafRows)
	active := make([]bool, leafRows)
	verified := make([]bool, leafRows)
	urls := make([][]byte, leafRows)
	payloads := make([][]byte, leafRows)

	const urlBase = "https://api.vibedb.example/v2/tenants/cluster-east/orders/"
	var payBuf = bytes.Repeat([]byte("wide-unprojected-column-payload-0123456789abcdef"), 6) // 288 B/row!

	for r := range leafRows {
		pks[r] = basePK + int64(r)
		// Monotonic-ish timestamps separated per leaf for crisp zone-map pruning.
		ts[r] = int64(leafIdx)*100_000 + int64(r)*10 + int64(rng.IntN(5))
		region[r] = int64((leafIdx%8)*100 + rng.IntN(16))
		tenant[r] = int64(rng.IntN(500))
		tenantValid[r] = !withNulls || (r%11 != 0)
		status[r] = int64(r % 4)
		constFlag[r] = 42
		metricA[r] = int64(r*3 - 1000)
		metricB[r] = int64(rng.IntN(100_000))
		price[r] = float64(100+r%500) * 0.25
		discount[r] = 0.15
		score[r] = rng.Float64() * 100.0
		latency[r] = float64(rng.IntN(10000)) * 0.01
		active[r] = r%2 == 0
		verified[r] = r%3 == 0
		urls[r] = []byte(fmt.Sprintf("%s%06d", urlBase, r%200))
		payloads[r] = payBuf
	}
	var tv []bool
	if withNulls {
		tv = tenantValid
	}
	return []VPK1ColumnInput{
		{Ints: pks},
		{Ints: ts},
		{Ints: region},
		{Ints: tenant, Valid: tv},
		{Ints: status},
		{Ints: constFlag},
		{Ints: metricA},
		{Ints: metricB},
		{Floats: price},
		{Floats: discount},
		{Floats: score},
		{Floats: latency},
		{Bools: active},
		{Bools: verified},
		{Strings: urls},
		{Strings: payloads},
	}
}

func TestVPT2DatasetFileEndToEndAndWideProjection(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 7))
	schema := makeWideTestSchema()
	const (
		leafRows  = 1024
		numLeaves = 16
	)

	// Train a shared VPKTableDict on sample URLs.
	var scEnc VPK1EncodeScratch
	sample := make([][]byte, 128)
	for i := range sample {
		sample[i] = []byte(fmt.Sprintf("https://api.vibedb.example/v2/tenants/cluster-east/orders/%06d", i))
	}
	dict, err := BuildVPKTableDict(sample, &scEnc)
	if err != nil {
		t.Fatalf("BuildVPKTableDict: %v", err)
	}

	path := filepath.Join(t.TempDir(), "wide.v2ds")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewVPT2DatasetWriter(f, schema, VPT2DatasetOptions{
		LeafRows:   leafRows,
		PreferBWV1: true,
		TableDict:  dict,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Keep ground-truth copies for exact parity verification.
	type leafTruth struct {
		cols []VPK1ColumnInput
	}
	truth := make([]leafTruth, numLeaves)
	for l := range numLeaves {
		cols := fillWideTestLeaf(rng, l, leafRows, int64(l)*leafRows*2, true)
		truth[l] = leafTruth{cols: cols}
		if err := w.AppendLeaf(cols); err != nil {
			t.Fatalf("AppendLeaf %d: %v", l, err)
		}
	}
	meta, err := w.Close()
	if err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	rf, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Close()
	fi, err := rf.Stat()
	if err != nil {
		t.Fatal(err)
	}
	cr := &countingReaderAt{r: rf}
	ds, err := OpenVPT2Dataset(cr, fi.Size(), schema.Hash())
	if err != nil {
		t.Fatalf("OpenVPT2Dataset: %v", err)
	}
	if got := cr.calls.Load(); got != 2 {
		t.Fatalf("expected exactly 2 ReadAt calls on open, got %d", got)
	}
	if ds.TotalRows() != numLeaves*leafRows || ds.LeafCount() != numLeaves {
		t.Fatalf("unexpected header: rows=%d leaves=%d", ds.TotalRows(), ds.LeafCount())
	}

	// 1. Wide-table column projection [0, 1] skips >90% of file bytes.
	cr.bytes.Store(0)
	cr.calls.Store(0)
	var projRows uint64
	pStats, err := ds.Scan(VPT2ScanOptions{
		ProjectedCols:   []int{0, 1},
		MaxMemoryBytes:  8 << 20,
		RingDepth:       2,
		PrefetchWorkers: 2,
	}, func(b *VPT2LeafBatch) bool {
		lt := truth[b.LeafIdx]
		for r := range b.Rows {
			if b.Cols[0].Ints[r] != lt.cols[0].Ints[r] || b.Cols[1].Ints[r] != lt.cols[1].Ints[r] {
				t.Fatalf("mismatch leaf=%d row=%d", b.LeafIdx, r)
			}
		}
		projRows += uint64(b.Rows)
		return true
	})
	if err != nil {
		t.Fatalf("wide projection scan: %v", err)
	}
	if projRows != numLeaves*leafRows {
		t.Fatalf("projRows=%d want=%d", projRows, numLeaves*leafRows)
	}
	if pStats.BytesRead != cr.bytes.Load() {
		t.Fatalf("pread accounting mismatch: stats=%d actual=%d", pStats.BytesRead, cr.bytes.Load())
	}
	skip := pStats.IOSkipRatio()
	t.Logf("wide 16-col projection [0,1]: file=%d B read=%d B skip=%.2f%% readAtCalls=%d peakBuf=%d B meta=%.4f B/row",
		pStats.TotalFileBytes, pStats.BytesRead, skip*100, pStats.ReadAtCalls, pStats.PeakBufferBytes, meta.MetadataBytesPerRow())
	if skip < 0.90 {
		t.Fatalf("expected >90%% I/O skip on wide projection [0,1], got %.2f%%", skip*100)
	}

	// 2. Full 16-column round-trip parity (including NULLs, const, floats, bools, shared FSST strings).
	fullStats, err := ds.Scan(VPT2ScanOptions{
		MaxMemoryBytes:  8 << 20,
		RingDepth:       2,
		PrefetchWorkers: 2,
	}, func(b *VPT2LeafBatch) bool {
		lt := truth[b.LeafIdx]
		for r := range b.Rows {
			if b.Cols[0].Ints[r] != lt.cols[0].Ints[r] {
				t.Fatalf("pk mismatch l=%d r=%d", b.LeafIdx, r)
			}
			wantValid := lt.cols[3].Valid[r]
			gotValid := b.Cols[3].AllValid || b.Cols[3].Valid[r]
			if gotValid != wantValid || (wantValid && b.Cols[3].Ints[r] != lt.cols[3].Ints[r]) {
				t.Fatalf("tenant mismatch l=%d r=%d", b.LeafIdx, r)
			}
			if b.Cols[5].Ints[r] != 42 {
				t.Fatalf("const int mismatch l=%d r=%d", b.LeafIdx, r)
			}
			if math.Float64bits(b.Cols[8].Floats[r]) != math.Float64bits(lt.cols[8].Floats[r]) {
				t.Fatalf("price mismatch l=%d r=%d", b.LeafIdx, r)
			}
			if b.Cols[9].Floats[r] != 0.15 {
				t.Fatalf("const float mismatch l=%d r=%d", b.LeafIdx, r)
			}
			if b.Cols[12].Bools[r] != lt.cols[12].Bools[r] || b.Cols[13].Bools[r] != lt.cols[13].Bools[r] {
				t.Fatalf("bool mismatch l=%d r=%d", b.LeafIdx, r)
			}
			if !bytes.Equal(b.Cols[14].StringAt(r), lt.cols[14].Strings[r]) {
				t.Fatalf("url FSST mismatch l=%d r=%d got=%q want=%q", b.LeafIdx, r, b.Cols[14].StringAt(r), lt.cols[14].Strings[r])
			}
			if !bytes.Equal(b.Cols[15].StringAt(r), lt.cols[15].Strings[r]) {
				t.Fatalf("payload mismatch l=%d r=%d", b.LeafIdx, r)
			}
		}
		return true
	})
	if err != nil {
		t.Fatalf("full scan: %v", err)
	}
	if fullStats.PeakBufferBytes > 8<<20 {
		t.Fatalf("peakBuf %d exceeded 8 MiB", fullStats.PeakBufferBytes)
	}

	// 3. BWV1 bank-by-bank early-stop parity across ALL 6 ops!
	ops := []struct {
		name string
		op   BWV1Op
		lo   int64
		hi   int64
	}{
		{"eq", BWV1OpEq, 500_123, 0},
		{"gt", BWV1OpGT, 1_205_000, 0},
		{"ge", BWV1OpGE, 700_000, 0},
		{"lt", BWV1OpLT, 305_000, 0},
		{"le", BWV1OpLE, 902_000, 0},
		{"between", BWV1OpBetween, 400_500, 608_000},
	}
	for _, tc := range ops {
		var wantMatches uint64
		for _, lt := range truth {
			for _, v := range lt.cols[1].Ints {
				var ok bool
				switch tc.op {
				case BWV1OpEq:
					ok = v == tc.lo
				case BWV1OpGT:
					ok = v > tc.lo
				case BWV1OpGE:
					ok = v >= tc.lo
				case BWV1OpLT:
					ok = v < tc.lo
				case BWV1OpLE:
					ok = v <= tc.lo
				case BWV1OpBetween:
					ok = v >= tc.lo && v <= tc.hi
				}
				if ok {
					wantMatches++
				}
			}
		}
		var gotMatches uint64
		st, err := ds.Scan(VPT2ScanOptions{
			ProjectedCols:   []int{0},
			Pred:            VPT2Pred{Kind: VPT2PredBWV1, Col: 1, Op: tc.op, Lo: tc.lo, Hi: tc.hi},
			MaxMemoryBytes:  8 << 20,
			RingDepth:       2,
			PrefetchWorkers: 2,
		}, func(b *VPT2LeafBatch) bool {
			if b.AllMatch {
				gotMatches += uint64(b.Rows)
			} else {
				gotMatches += uint64(len(b.MatchedRows))
			}
			return true
		})
		if err != nil {
			t.Fatalf("BWV1 %s: %v", tc.name, err)
		}
		if gotMatches != wantMatches {
			t.Fatalf("BWV1 %s mismatch: got=%d want=%d", tc.name, gotMatches, wantMatches)
		}
		t.Logf("BWV1 %-7s matches=%d prunedZone=%d prunedBWV1=%d banksRead=%d banksSkipped=%d skip=%.2f%%",
			tc.name, gotMatches, st.LeavesPrunedZone, st.LeavesPrunedBWV1, st.BWV1BanksRead, st.BWV1BanksSkipped, st.IOSkipRatio()*100)
	}

	// 4. VLI2 PK-range pruning + early-stop callback cancellation (no leaked goroutines).
	pkStats, err := ds.Scan(VPT2ScanOptions{
		ProjectedCols:   []int{0, 1},
		HasPKRange:      true,
		MinPK:           5*leafRows*2 + 10,
		MaxPK:           7*leafRows*2 + 10,
		MaxMemoryBytes:  8 << 20,
		RingDepth:       2,
		PrefetchWorkers: 2,
	}, func(b *VPT2LeafBatch) bool {
		return true
	})
	if err != nil {
		t.Fatalf("pk range scan: %v", err)
	}
	if pkStats.LeavesPrunedVLI2 != numLeaves-3 {
		t.Fatalf("expected %d leaves pruned by VLI2, got %d", numLeaves-3, pkStats.LeavesPrunedVLI2)
	}
	earlyCount := 0
	_, err = ds.Scan(VPT2ScanOptions{
		ProjectedCols:   []int{0, 1},
		MaxMemoryBytes:  8 << 20,
		RingDepth:       2,
		PrefetchWorkers: 2,
	}, func(b *VPT2LeafBatch) bool {
		earlyCount++
		return earlyCount < 3
	})
	if err != nil || earlyCount != 3 {
		t.Fatalf("early stop failed: count=%d err=%v", earlyCount, err)
	}
}

// virtualVPT2ReaderAt maps 100M+ logical rows (12,208 leaves × 8,192 rows) onto
// a single real CRC32C-authenticated compressed template leaf plus a real footer,
// enabling full 100M-row streaming proof tests without writing 10+ GB to disk.
type virtualVPT2ReaderAt struct {
	leafBytes []byte
	leafLen   int64
	dataEnd   int64
	footer    []byte
	trailer   [vpt2DSTrailerLen]byte
	totalSize int64
}

func (v *virtualVPT2ReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off >= v.totalSize {
		return 0, io.EOF
	}
	rem := p
	cur := off
	read := 0
	for len(rem) > 0 && cur < v.totalSize {
		if cur < v.dataEnd {
			inLeaf := cur % v.leafLen
			avail := v.leafLen - inLeaf
			n := min(int64(len(rem)), avail, v.dataEnd-cur)
			copy(rem[:n], v.leafBytes[inLeaf:inLeaf+n])
			rem = rem[n:]
			cur += n
			read += int(n)
		} else if cur < v.dataEnd+int64(len(v.footer)) {
			fo := cur - v.dataEnd
			n := min(int64(len(rem)), int64(len(v.footer))-fo)
			copy(rem[:n], v.footer[fo:fo+n])
			rem = rem[n:]
			cur += n
			read += int(n)
		} else {
			to := cur - (v.dataEnd + int64(len(v.footer)))
			n := min(int64(len(rem)), int64(vpt2DSTrailerLen)-to)
			copy(rem[:n], v.trailer[to:to+n])
			rem = rem[n:]
			cur += n
			read += int(n)
		}
	}
	if len(rem) > 0 {
		return read, io.EOF
	}
	return read, nil
}

func buildVirtual100MDataset(t testing.TB, leafRows, numLeaves int) (*virtualVPT2ReaderAt, VPK1Schema, int64) {
	t.Helper()
	rng := rand.New(rand.NewPCG(99, 123))
	schema := makeWideTestSchema()
	cols := fillWideTestLeaf(rng, 0, leafRows, 0, false)
	// Make col 0 delta small (already 0..leafRows-1) and compute exact col 6 sum per leaf.
	var leafSumCol6 int64
	for _, v := range cols[6].Ints {
		leafSumCol6 += v
	}

	// Encode one real leaf into bytes to capture exact chunk lengths/encs/flags/zones.
	var leafBuf bytes.Buffer
	tw, err := NewVPT2DatasetWriter(&leafBuf, schema, VPT2DatasetOptions{
		LeafRows:   leafRows,
		PreferBWV1: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tw.AppendLeaf(cols); err != nil {
		t.Fatal(err)
	}
	leafData := leafBuf.Bytes()
	leafLen := int64(len(leafData))
	colCount := len(schema.Cols)
	zoneColCount := 0
	for _, z := range tw.zoneCols {
		if z {
			zoneColCount++
		}
	}

	// Build a genuine 100M-row footer with 12,208 distinct leaf dir entries,
	// real VLI2 over minPKs, and real zone maps.
	minPKs := make([]int64, numLeaves)
	for l := range numLeaves {
		minPKs[l] = int64(l) * int64(leafRows)
	}
	vli2Bytes, _, err := BuildVLI2Int64Into(nil, minPKs, VLI2DefaultEpsilon)
	if err != nil {
		t.Fatal(err)
	}
	footerLen := vpt2DSHeaderLen +
		colCount*2 +
		4 + // dictLen=0
		4 + len(vli2Bytes) +
		numLeaves*vpt2DSDirEntryLen +
		numLeaves*colCount*4 +
		numLeaves*colCount*2 +
		numLeaves*zoneColCount*(1+LeafZoneSize)

	totalRows := uint64(numLeaves) * uint64(leafRows)
	dataEnd := int64(numLeaves) * leafLen
	footer := make([]byte, footerLen)
	binary.LittleEndian.PutUint16(footer[0:2], uint16(colCount))
	binary.LittleEndian.PutUint32(footer[4:8], uint32(numLeaves))
	binary.LittleEndian.PutUint32(footer[8:12], uint32(leafRows))
	binary.LittleEndian.PutUint64(footer[16:24], totalRows)
	binary.LittleEndian.PutUint64(footer[24:32], schema.Hash())
	pos := vpt2DSHeaderLen
	for i := range colCount {
		footer[pos] = uint8(schema.Cols[i].Kind)
		pos++
	}
	for i := range colCount {
		if tw.zoneCols[i] {
			footer[pos] = 1
		}
		pos++
	}
	binary.LittleEndian.PutUint32(footer[pos:pos+4], 0)
	pos += 4
	binary.LittleEndian.PutUint32(footer[pos:pos+4], uint32(len(vli2Bytes)))
	pos += 4
	copy(footer[pos:], vli2Bytes)
	pos += len(vli2Bytes)
	for l := range numLeaves {
		mn := int64(l) * int64(leafRows)
		mx := mn + int64(leafRows) - 1
		binary.LittleEndian.PutUint64(footer[pos:pos+8], uint64(mn))
		binary.LittleEndian.PutUint64(footer[pos+8:pos+16], uint64(mx))
		binary.LittleEndian.PutUint64(footer[pos+16:pos+24], uint64(l)*uint64(leafLen))
		binary.LittleEndian.PutUint32(footer[pos+24:pos+28], uint32(leafRows))
		pos += vpt2DSDirEntryLen
	}
	for range numLeaves {
		for _, cl := range tw.chunkLens {
			binary.LittleEndian.PutUint32(footer[pos:pos+4], cl)
			pos += 4
		}
	}
	for range numLeaves {
		pos += copy(footer[pos:], tw.chunkEncs)
	}
	for range numLeaves {
		pos += copy(footer[pos:], tw.chunkFlags)
	}
	for range numLeaves {
		pos += copy(footer[pos:], tw.zoneFlags)
	}
	for range numLeaves {
		pos += copy(footer[pos:], tw.zones)
	}

	footerCRC := crc32.Checksum(footer, vpt2DSCRCTable)
	var trailer [vpt2DSTrailerLen]byte
	binary.LittleEndian.PutUint64(trailer[0:8], uint64(dataEnd))
	binary.LittleEndian.PutUint64(trailer[8:16], uint64(footerLen))
	binary.LittleEndian.PutUint32(trailer[16:20], footerCRC)
	trailer[20] = vpt2DSVersion
	trailer[24], trailer[25], trailer[26], trailer[27] = vpt2DSMagic0, vpt2DSMagic1, vpt2DSMagic2, vpt2DSMagic3

	return &virtualVPT2ReaderAt{
		leafBytes: leafData,
		leafLen:   leafLen,
		dataEnd:   dataEnd,
		footer:    footer,
		trailer:   trailer,
		totalSize: dataEnd + int64(len(footer)) + vpt2DSTrailerLen,
	}, schema, leafSumCol6
}

func TestVPT2Dataset100MRowStreamingBoundedRAM(t *testing.T) {
	const (
		leafRows  = 8192
		numLeaves = 12208 // 100,007,936 logical rows!
		maxMem    = 8 << 20
	)
	vr, schema, leafSumCol6 := buildVirtual100MDataset(t, leafRows, numLeaves)
	cr := &countingReaderAt{r: vr}
	ds, err := OpenVPT2Dataset(cr, vr.totalSize, schema.Hash())
	if err != nil {
		t.Fatalf("OpenVPT2Dataset(100M): %v", err)
	}
	if ds.TotalRows() != uint64(numLeaves)*uint64(leafRows) {
		t.Fatalf("unexpected total rows: %d", ds.TotalRows())
	}
	if bpr := ds.MetadataBytesPerRow(); bpr >= 0.5 {
		t.Fatalf("metadata %.4f B/row exceeded <0.5 B/row target (footer=%d B)", bpr, ds.MetadataBytes())
	}

	// Full 100M-row streaming scan projecting ONLY column 6 (metric_a), strictly <= 8 MiB RAM.
	cr.bytes.Store(0)
	cr.calls.Store(0)
	var totalRows uint64
	var totalSum int64
	stats, err := ds.Scan(VPT2ScanOptions{
		ProjectedCols:   []int{6},
		MaxMemoryBytes:  maxMem,
		RingDepth:       2,
		PrefetchWorkers: 2,
	}, func(b *VPT2LeafBatch) bool {
		totalRows += uint64(b.Rows)
		for _, v := range b.Cols[0].Ints[:b.Rows] {
			totalSum += v
		}
		return true
	})
	if err != nil {
		t.Fatalf("100M streaming scan: %v", err)
	}
	wantRows := uint64(numLeaves) * uint64(leafRows)
	wantSum := int64(numLeaves) * leafSumCol6
	if totalRows != wantRows || totalSum != wantSum {
		t.Fatalf("100M parity mismatch: rows=%d/%d sum=%d/%d", totalRows, wantRows, totalSum, wantSum)
	}
	if stats.BytesRead != cr.bytes.Load() {
		t.Fatalf("100M pread accounting mismatch: stats=%d actual=%d", stats.BytesRead, cr.bytes.Load())
	}
	if stats.PeakBufferBytes > maxMem {
		t.Fatalf("100M peak buffer %d exceeded 8 MiB cap %d", stats.PeakBufferBytes, maxMem)
	}
	if stats.IOSkipRatio() < 0.90 {
		t.Fatalf("expected >90%% I/O skip on 100M col-6 projection, got %.2f%%", stats.IOSkipRatio()*100)
	}
	t.Logf("100M-row streaming scan (col 6): rows=%d file=%.2f GiB read=%.2f MiB skip=%.2f%% meta=%.4f B/row (%.2f MiB) peakBuf=%.2f MiB",
		totalRows, float64(stats.TotalFileBytes)/(1<<30), float64(stats.BytesRead)/(1<<20),
		stats.IOSkipRatio()*100, ds.MetadataBytesPerRow(), float64(ds.MetadataBytes())/(1<<20),
		float64(stats.PeakBufferBytes)/(1<<20))

	// Selective 100M-row PK-range query via VLI2 (>99.9% I/O skip!).
	cr.bytes.Store(0)
	selStats, err := ds.Scan(VPT2ScanOptions{
		ProjectedCols:   []int{6},
		HasPKRange:      true,
		MinPK:           5000*leafRows + 100,
		MaxPK:           5002*leafRows + 100,
		MaxMemoryBytes:  maxMem,
		RingDepth:       2,
		PrefetchWorkers: 2,
	}, func(b *VPT2LeafBatch) bool {
		return true
	})
	if err != nil {
		t.Fatalf("100M selective scan: %v", err)
	}
	if selStats.LeavesPrunedVLI2 != numLeaves-3 || selStats.IOSkipRatio() < 0.999 {
		t.Fatalf("100M VLI2 selective pruning weak: pruned=%d skip=%.4f%%", selStats.LeavesPrunedVLI2, selStats.IOSkipRatio()*100)
	}
}

func TestVPT2DatasetCorruptionFailClosed(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 9))
	schema := makeWideTestSchema()
	var buf bytes.Buffer
	w, err := NewVPT2DatasetWriter(&buf, schema, VPT2DatasetOptions{LeafRows: 256, PreferBWV1: true})
	if err != nil {
		t.Fatal(err)
	}
	cols := fillWideTestLeaf(rng, 0, 256, 100, false)
	if err := w.AppendLeaf(cols); err != nil {
		t.Fatal(err)
	}
	// Unsorted PK across leaves must fail closed.
	badCols := fillWideTestLeaf(rng, 1, 256, 100, false)
	if err := w.AppendLeaf(badCols); err == nil {
		t.Fatal("expected error for overlapping/unsorted PK across leaves")
	}
	meta, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()

	// Wrong schema hash.
	if _, err := OpenVPT2Dataset(bytes.NewReader(raw), int64(len(raw)), schema.Hash()^1); err != ErrVPT2DSSchemaMismatch {
		t.Fatalf("expected ErrVPT2DSSchemaMismatch, got %v", err)
	}
	// Truncated trailer.
	if _, err := OpenVPT2Dataset(bytes.NewReader(raw[:len(raw)-5]), int64(len(raw)-5), schema.Hash()); err == nil {
		t.Fatal("expected error on truncated trailer")
	}
	// Corrupted magic.
	corruptMagic := append([]byte(nil), raw...)
	corruptMagic[len(corruptMagic)-8] ^= 0xFF
	if _, err := OpenVPT2Dataset(bytes.NewReader(corruptMagic), int64(len(corruptMagic)), schema.Hash()); err == nil {
		t.Fatal("expected error on corrupted magic")
	}
	// Corrupted footer CRC.
	corruptFooter := append([]byte(nil), raw...)
	corruptFooter[len(corruptFooter)-vpt2DSTrailerLen-4] ^= 0x01
	if _, err := OpenVPT2Dataset(bytes.NewReader(corruptFooter), int64(len(corruptFooter)), schema.Hash()); err == nil {
		t.Fatal("expected error on corrupted footer CRC")
	}
	// Corrupted data chunk CRC (col 0 PK chunk).
	corruptChunk := append([]byte(nil), raw...)
	corruptChunk[16] ^= 0x01
	dsBad, err := OpenVPT2Dataset(bytes.NewReader(corruptChunk), int64(len(corruptChunk)), schema.Hash())
	if err != nil {
		t.Fatalf("open should succeed before chunk read: %v", err)
	}
	if _, err := dsBad.Scan(VPT2ScanOptions{ProjectedCols: []int{0}, PrefetchWorkers: 1}, func(*VPT2LeafBatch) bool { return true }); err == nil {
		t.Fatal("expected chunk CRC error on corrupted col 0")
	}
	// Corrupted BWV1 bank CRC (col 1).
	off1, _ := dsBad.chunkSpan(0, 1)
	corruptBWV1 := append([]byte(nil), raw...)
	corruptBWV1[off1+vpt2DSBWV1HdrLen+2] ^= 0x01
	dsBadBW, err := OpenVPT2Dataset(bytes.NewReader(corruptBWV1), int64(len(corruptBWV1)), schema.Hash())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dsBadBW.Scan(VPT2ScanOptions{
		ProjectedCols:   []int{0},
		Pred:            VPT2Pred{Kind: VPT2PredBWV1, Col: 1, Op: BWV1OpEq, Lo: cols[1].Ints[10]},
		PrefetchWorkers: 1,
	}, func(*VPT2LeafBatch) bool { return true }); err == nil {
		t.Fatal("expected BWV1 bank CRC error")
	}
	// Tiny MaxMemoryBytes fails closed.
	dsOK, err := OpenVPT2Dataset(bytes.NewReader(raw), meta.FileBytes, schema.Hash())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dsOK.Scan(VPT2ScanOptions{MaxMemoryBytes: 64}, func(*VPT2LeafBatch) bool { return true }); err != ErrVPT2DSMemoryBudget {
		t.Fatalf("expected ErrVPT2DSMemoryBudget, got %v", err)
	}
}

func TestVPT2DatasetZeroAllocsWarmChunk(t *testing.T) {
	rng := rand.New(rand.NewPCG(55, 66))
	schema := makeWideTestSchema()
	var buf bytes.Buffer
	w, err := NewVPT2DatasetWriter(&buf, schema, VPT2DatasetOptions{LeafRows: 1024, PreferBWV1: true})
	if err != nil {
		t.Fatal(err)
	}
	cols := fillWideTestLeaf(rng, 0, 1024, 0, false)
	if err := w.AppendLeaf(cols); err != nil {
		t.Fatal(err)
	}
	meta, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	ds, err := OpenVPT2Dataset(bytes.NewReader(raw), meta.FileBytes, schema.Hash())
	if err != nil {
		t.Fatal(err)
	}
	proj := []int{0, 6}
	var sc VPT2ScanScratch
	// Warm once.
	if _, _, _, _, _, _, err := ds.ScanLeafInto(0, proj, VPT2Pred{}, &sc); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(200, func() {
		if _, _, _, _, _, _, err := ds.ScanLeafInto(0, proj, VPT2Pred{}, &sc); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/run on warm ScanLeafInto, got %.2f", allocs)
	}

	pred := VPT2Pred{Kind: VPT2PredBWV1, Col: 1, Op: BWV1OpGT, Lo: 5000}
	if _, _, _, _, _, _, err := ds.ScanLeafInto(0, proj, pred, &sc); err != nil {
		t.Fatal(err)
	}
	allocsBW := testing.AllocsPerRun(200, func() {
		if _, _, _, _, _, _, err := ds.ScanLeafInto(0, proj, pred, &sc); err != nil {
			t.Fatal(err)
		}
	})
	if allocsBW != 0 {
		t.Fatalf("expected 0 allocs/run on warm BWV1 ScanLeafInto, got %.2f", allocsBW)
	}
}

func BenchmarkVPT2DatasetStreaming(b *testing.B) {
	const (
		leafRows  = 8192
		numLeaves = 128 // ~1M rows per iter
	)
	vr, schema, _ := buildVirtual100MDataset(b, leafRows, numLeaves)
	ds, err := OpenVPT2Dataset(vr, vr.totalSize, schema.Hash())
	if err != nil {
		b.Fatal(err)
	}
	totalRows := float64(numLeaves * leafRows)

	b.Run("proj_col6_parallel2", func(b *testing.B) {
		b.ReportAllocs()
		var lastStats VPT2ScanStats
		b.ResetTimer()
		for range b.N {
			var sum int64
			st, err := ds.Scan(VPT2ScanOptions{
				ProjectedCols:   []int{6},
				MaxMemoryBytes:  8 << 20,
				RingDepth:       2,
				PrefetchWorkers: 2,
			}, func(batch *VPT2LeafBatch) bool {
				for _, v := range batch.Cols[0].Ints[:batch.Rows] {
					sum += v
				}
				return true
			})
			if err != nil {
				b.Fatal(err)
			}
			_ = sum
			lastStats = st
		}
		sec := b.Elapsed().Seconds() / float64(b.N)
		b.ReportMetric(totalRows/sec/1e6, "Mrows/s")
		b.ReportMetric(float64(lastStats.BytesRead)/sec/(1<<20), "MiB/s_read")
		b.ReportMetric(lastStats.IOSkipRatio()*100, "skip_%")
		b.ReportMetric(ds.MetadataBytesPerRow(), "meta_B/row")
	})

	b.Run("proj_col6_sync_zeroalloc", func(b *testing.B) {
		var sc VPT2ScanScratch
		proj := []int{6}
		// Warm scratch once.
		_, _ = ds.Scan(VPT2ScanOptions{ProjectedCols: proj, Scratch: &sc, PrefetchWorkers: 1}, func(*VPT2LeafBatch) bool { return true })
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var sum int64
			_, err := ds.Scan(VPT2ScanOptions{
				ProjectedCols:   proj,
				MaxMemoryBytes:  8 << 20,
				PrefetchWorkers: 1,
				Scratch:         &sc,
			}, func(batch *VPT2LeafBatch) bool {
				for _, v := range batch.Cols[0].Ints[:batch.Rows] {
					sum += v
				}
				return true
			})
			if err != nil {
				b.Fatal(err)
			}
			_ = sum
		}
		sec := b.Elapsed().Seconds() / float64(b.N)
		b.ReportMetric(totalRows/sec/1e6, "Mrows/s")
	})

	b.Run("leaf_bwv1_early_stop", func(b *testing.B) {
		var sc VPT2ScanScratch
		proj := []int{0}
		pred := VPT2Pred{Kind: VPT2PredBWV1, Col: 1, Op: BWV1OpGT, Lo: 40_000}
		if _, _, _, _, _, _, err := ds.ScanLeafInto(0, proj, pred, &sc); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, _, _, _, _, _, err := ds.ScanLeafInto(0, proj, pred, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})
}
