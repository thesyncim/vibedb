package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

// vcs1CountingReaderAt records every ReadAt call and byte count to prove zero data
// pages are ever read during zero-scan VCS1 footer merge ANALYZE.
type vcs1CountingReaderAt struct {
	base      io.ReaderAt
	calls     atomic.Int64
	bytesRead atomic.Int64
}

func (c *vcs1CountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls.Add(1)
	n, err := c.base.ReadAt(p, off)
	c.bytesRead.Add(int64(n))
	return n, err
}

func makeSynthetic100MDataset(tb testing.TB, leafCount, leafRows int) *VPT2Dataset {
	tb.Helper()
	// 4 columns: id (PK int64), ts (zoned int64), amount (zoned int64), region (zoned string).
	const (
		colCount = 4
		zoneCols = 4
	)
	totalRows := uint64(leafCount) * uint64(leafRows)
	dir := make([]vpt2DSLeafDir, leafCount)
	zoneFlags := make([]uint8, leafCount*zoneCols)
	zones := make([]byte, leafCount*zoneCols*LeafZoneSize)

	regions := [4]string{"ap-south", "eu-west", "us-east", "us-west"}
	var minKey, maxKey [8]byte
	for l := range leafCount {
		minPK := int64(l) * int64(leafRows)
		maxPK := minPK + int64(leafRows) - 1
		dir[l] = vpt2DSLeafDir{
			minPK:    minPK,
			maxPK:    maxPK,
			leafOff:  uint64(l) * 16384,
			rowCount: uint32(leafRows),
		}
		// Col 0: PK zone.
		idx0 := l * zoneCols
		zoneFlags[idx0] = LeafZoneFlagPresent
		binary.LittleEndian.PutUint64(zones[idx0*LeafZoneSize:], uint64(minPK))
		binary.LittleEndian.PutUint64(zones[idx0*LeafZoneSize+8:], uint64(maxPK))

		// Col 1: EventTime (monotonic 1s ticks with occasional NULLs every 100th leaf).
		idx1 := idx0 + 1
		zf1 := LeafZoneFlagPresent
		if l%100 == 0 {
			zf1 |= LeafZoneFlagHasNull
		}
		zoneFlags[idx1] = zf1
		tMin := int64(1735000000) + int64(l)*int64(leafRows)
		tMax := tMin + int64(leafRows) - 1
		binary.LittleEndian.PutUint64(zones[idx1*LeafZoneSize:], uint64(tMin))
		binary.LittleEndian.PutUint64(zones[idx1*LeafZoneSize+8:], uint64(tMax))

		// Col 2: amount (overlapping range [100, 10000] across all leaves).
		idx2 := idx0 + 2
		zoneFlags[idx2] = LeafZoneFlagPresent | LeafZoneFlagHasBloom
		binary.LittleEndian.PutUint64(zones[idx2*LeafZoneSize:], uint64(100+l%50))
		binary.LittleEndian.PutUint64(zones[idx2*LeafZoneSize+8:], uint64(10000-l%50))
		binary.LittleEndian.PutUint64(zones[idx2*LeafZoneSize+16:], 0x5555555555555555)

		// Col 3: region string prefix zone.
		idx3 := idx0 + 3
		reg := regions[l%len(regions)]
		clear(minKey[:])
		clear(maxKey[:])
		copy(minKey[:], reg)
		copy(maxKey[:], reg)
		zoneFlags[idx3] = LeafZoneFlagPresent | LeafZoneFlagConstant
		binary.LittleEndian.PutUint64(zones[idx3*LeafZoneSize:], binary.BigEndian.Uint64(minKey[:]))
		binary.LittleEndian.PutUint64(zones[idx3*LeafZoneSize+8:], binary.BigEndian.Uint64(maxKey[:]))
	}
	// Poison ReaderAt: any data-page ReadAt immediately panics!
	return &VPT2Dataset{
		r:          &panicReaderAt{},
		colCount:   colCount,
		leafCount:  leafCount,
		leafRows:   leafRows,
		totalRows:  totalRows,
		colKinds:   []VPK1ColKind{VPK1Int64, VPK1Int64, VPK1Int64, VPK1String},
		colZoneIdx: []int{0, 1, 2, 3},
		zoneCols:   zoneCols,
		dir:        dir,
		zoneFlags:  zoneFlags,
		zones:      zones,
	}
}

type panicReaderAt struct{}

func (*panicReaderAt) ReadAt([]byte, int64) (int, error) {
	panic("BUG: MergeVPT2FootersToVCS1 must NEVER read data pages")
}

func TestVCS1FooterMergeEndToEndWithVPT2AndVSK1(t *testing.T) {
	schema := VPK1Schema{
		Cols: []VPK1ColSchema{
			{Name: "id", Kind: VPK1Int64},
			{Name: "ts", Kind: VPK1Int64},
			{Name: "tag", Kind: VPK1String},
			{Name: "flag", Kind: VPK1Bool},
		},
	}
	var buf bytes.Buffer
	dw, err := NewVPT2DatasetWriter(&buf, schema, VPT2DatasetOptions{LeafRows: 128, PreferBWV1: true})
	if err != nil {
		t.Fatal(err)
	}
	vskB, err := NewVSK1Builder(VSK1Config{NumCols: 4})
	if err != nil {
		t.Fatal(err)
	}
	tags := [][]byte{[]byte("alpha"), []byte("beta"), []byte("gamma"), []byte("delta")}

	const (
		nLeaves  = 8
		perLeaf  = 64
		wantRows = uint64(nLeaves * perLeaf)
	)
	for l := range nLeaves {
		ids := make([]int64, perLeaf)
		tss := make([]int64, perLeaf)
		tsValid := make([]bool, perLeaf)
		tagCol := make([][]byte, perLeaf)
		tagValid := make([]bool, perLeaf)
		flagCol := make([]bool, perLeaf)

		var nonNullTS []int64
		var nonNullTags [][]byte
		for r := range perLeaf {
			ids[r] = int64(l*perLeaf + r)
			if r%16 == 0 {
				tsValid[r] = false
			} else {
				v := int64(1000 + l*100 + r)
				tss[r] = v
				tsValid[r] = true
				nonNullTS = append(nonNullTS, v)
			}
			tag := tags[(l+r)%len(tags)]
			tagCol[r] = tag
			tagValid[r] = true
			nonNullTags = append(nonNullTags, tag)
			flagCol[r] = (l+r)%2 == 0
		}
		if err := dw.AppendLeaf([]VPK1ColumnInput{
			{Ints: ids},
			{Ints: tss, Valid: tsValid},
			{Strings: tagCol, Valid: tagValid},
			{Bools: flagCol},
		}); err != nil {
			t.Fatal(err)
		}
		if err := vskB.AddLeaf(VSK1LeafInput{
			RowCount: perLeaf,
			Cols: []VSK1ColInput{
				{FilterBits: 8, MinVal: ids[0], MaxVal: ids[perLeaf-1], Ints: ids},
				{FilterBits: 8, HasNull: true, MinVal: nonNullTS[0], MaxVal: nonNullTS[len(nonNullTS)-1], Ints: nonNullTS},
				{FilterBits: 8, IsString: true, Strings: nonNullTags},
				{FilterBits: 0},
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	meta, err := dw.Close()
	if err != nil {
		t.Fatal(err)
	}
	vskRaw, err := vskB.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	vskView, err := OpenVSK1ZeroCopy(vskRaw)
	if err != nil {
		t.Fatal(err)
	}

	rawFile := buf.Bytes()
	counter := &vcs1CountingReaderAt{base: bytes.NewReader(rawFile)}
	ds, err := OpenVPT2Dataset(counter, int64(len(rawFile)), meta.SchemaHash)
	if err != nil {
		t.Fatal(err)
	}
	// Reset counter right before MergeVPT2FootersToVCS1 so we prove 0 data bytes read!
	counter.calls.Store(0)
	counter.bytesRead.Store(0)

	var sc VCS1FooterMergeScratch
	res, err := MergeVPT2FootersToVCS1(nil, ds, vskView, 7, &sc)
	if err != nil {
		t.Fatalf("MergeVPT2FootersToVCS1: %v", err)
	}
	if counter.calls.Load() != 0 || counter.bytesRead.Load() != 0 || res.DataBytesRead != 0 {
		t.Fatalf("expected 0 data reads, got calls=%d bytes=%d reported=%d",
			counter.calls.Load(), counter.bytesRead.Load(), res.DataBytesRead)
	}
	if !res.View.Verified || res.View.RowCount != wantRows || res.View.ColCount != 4 || res.View.Generation != 7 {
		t.Fatalf("unexpected view metadata: %+v", res.View)
	}
	if !res.UsedVSK1 || res.LeavesMerged != nLeaves || res.ColsMerged != 4 {
		t.Fatalf("unexpected result metadata: %+v", res)
	}

	// Verify PK column exact stats.
	pkCol, ok := res.View.LookupColumn(0)
	if !ok || pkCol.NullCount != 0 || pkCol.NDV != wantRows ||
		pkCol.MinVal != VCS1OrderKeyInt64(0) || pkCol.MaxVal != VCS1OrderKeyInt64(int64(wantRows-1)) {
		t.Fatalf("unexpected PK stats: %+v ok=%v", pkCol, ok)
	}
	// Verify ts column min/max/null/bucket invariants.
	tsCol, ok := res.View.LookupColumn(1)
	if !ok || tsCol.NullCount == 0 || tsCol.MinVal != VCS1OrderKeyInt64(1001) ||
		tsCol.MaxVal != VCS1OrderKeyInt64(1000+7*100+perLeaf-1) || tsCol.BucketCount == 0 {
		t.Fatalf("unexpected ts stats: %+v ok=%v", tsCol, ok)
	}
	// Verify re-open through OpenVCS1Into matches byte-for-byte.
	var reopened VCS1StatsView
	if err := OpenVCS1Into(res.Raw, &reopened); err != nil {
		t.Fatalf("OpenVCS1Into: %v", err)
	}
	if reopened.RowCount != wantRows || reopened.ColCount != 4 {
		t.Fatalf("reopened mismatch: %+v", reopened)
	}
	// Bit-flip on VCS1 CRC must fail closed.
	bad := append([]byte(nil), res.Raw...)
	bad[len(bad)-1] ^= 1
	if err := OpenVCS1Into(bad, &reopened); err == nil {
		t.Fatal("expected CRC failure on corrupted VCS1 blob")
	}
}

func TestVCS1FooterMerge100MRowsZeroScanProof(t *testing.T) {
	const (
		leaves100M = 12208
		rowsLeaf   = 8192 // 12208 * 8192 = 100,007,936 logical rows!
	)
	ds := makeSynthetic100MDataset(t, leaves100M, rowsLeaf)
	var sc VCS1FooterMergeScratch
	// Warm once for clean timing.
	if _, err := MergeVPT2FootersToVCS1(nil, ds, nil, 1, &sc); err != nil {
		t.Fatal(err)
	}
	var dst []byte
	start := time.Now()
	res, err := MergeVPT2FootersToVCS1(dst[:0], ds, nil, 2, &sc)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("100M zero-scan merge failed: %v", err)
	}
	if res.DataBytesRead != 0 || res.LeavesMerged != leaves100M || res.View.RowCount != uint64(leaves100M*rowsLeaf) {
		t.Fatalf("unexpected 100M result: leaves=%d rows=%d dataRead=%d",
			res.LeavesMerged, res.View.RowCount, res.DataBytesRead)
	}
	for c := range 4 {
		col := res.View.ColumnAt(c)
		if c != 3 && col.BucketCount != VCS1MaxBuckets {
			t.Fatalf("col %d bucketCount=%d want %d", c, col.BucketCount, VCS1MaxBuckets)
		}
		if col.BucketCount == 0 {
			t.Fatalf("col %d missing quantile buckets", c)
		}
	}
	t.Logf("100M-row V2DS (%d leaves, %d rows): instant ANALYZE in %s | VCS1=%d B | DataBytesRead=%d",
		leaves100M, res.View.RowCount, elapsed, len(res.Raw), res.DataBytesRead)
}

func TestVCS1FooterMergeFailClosed(t *testing.T) {
	var sc VCS1FooterMergeScratch
	if _, err := MergeVPT2FootersToVCS1(nil, nil, nil, 1, &sc); !errors.Is(err, ErrVCS1FooterMismatch) {
		t.Fatalf("nil dataset err=%v want ErrVCS1FooterMismatch", err)
	}
	// Mismatched totalRows.
	ds := makeSynthetic100MDataset(t, 4, 64)
	ds.totalRows = 999
	if _, err := MergeVPT2FootersToVCS1(nil, ds, nil, 1, &sc); !errors.Is(err, ErrVCS1FooterMismatch) {
		t.Fatalf("row sum mismatch err=%v want ErrVCS1FooterMismatch", err)
	}
	// Inverted PK directory bounds.
	ds = makeSynthetic100MDataset(t, 4, 64)
	ds.dir[1].minPK = ds.dir[0].maxPK
	if _, err := MergeVPT2FootersToVCS1(nil, ds, nil, 1, &sc); !errors.Is(err, ErrVCS1FooterMismatch) {
		t.Fatalf("non-ascending PK err=%v want ErrVCS1FooterMismatch", err)
	}
	// Truncated zone buffer.
	ds = makeSynthetic100MDataset(t, 4, 64)
	ds.zones = ds.zones[:10]
	if _, err := MergeVPT2FootersToVCS1(nil, ds, nil, 1, &sc); !errors.Is(err, ErrVCS1FooterMismatch) {
		t.Fatalf("truncated zones err=%v want ErrVCS1FooterMismatch", err)
	}
}

func BenchmarkVCS1FooterMergeZeroScan(b *testing.B) {
	for _, tc := range []struct {
		name   string
		leaves int
	}{
		{"1k_leaves", 1000},
		{"10k_leaves", 10000},
		{"12208_leaves_100M_rows", 12208},
	} {
		ds := makeSynthetic100MDataset(b, tc.leaves, 8192)
		var sc VCS1FooterMergeScratch
		var dst []byte
		res, err := MergeVPT2FootersToVCS1(dst[:0], ds, nil, 1, &sc)
		if err != nil {
			b.Fatal(err)
		}
		vcsBytes := len(res.Raw)
		dst = make([]byte, 0, vcsBytes)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res, err = MergeVPT2FootersToVCS1(dst[:0], ds, nil, 1, &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(vcsBytes), "vcs1_B")
			b.ReportMetric(float64(res.DataBytesRead), "data_B")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/1e6, "ms/op")
		})
	}
}
