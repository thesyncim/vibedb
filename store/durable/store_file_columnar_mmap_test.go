package durable

import (
	"bytes"
	"errors"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

func createWideMmapTestTable(t *testing.T, blocks int, rowsPerBlock int, residentBytes int64) (*Table, string, Options) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "mmap-wide.vjc")
	f := openTestFile(t, path)
	opts := Options{
		ColumnarCols:  logColumnarSpecs(),
		Durability:    DurabilitySync,
		ResidentBytes: residentBytes,
	}
	tbl, err := Create(f, opts)
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}
	prepared := make([]PreparedWideBlock, blocks)
	scratches := make([]WideBlockScratch, blocks)
	for b := range blocks {
		keys, wb := makeLogWideBatch(rowsPerBlock, int64(b*rowsPerBlock)*100, b%rowsPerBlock, "needle-value")
		// Make keys strictly disjoint and sorted across blocks.
		for r := range keys {
			v := uint64(b*rowsPerBlock + r + 1)
			keys[r][0] = byte(v >> 56)
			keys[r][1] = byte(v >> 48)
			keys[r][2] = byte(v >> 40)
			keys[r][3] = byte(v >> 32)
			keys[r][4] = byte(v >> 24)
			keys[r][5] = byte(v >> 16)
			keys[r][6] = byte(v >> 8)
			keys[r][7] = byte(v)
		}
		if err := prepared[b].Prepare(keys, wb, []int{3, 0}, []int{3, 4}, uint64(b*rowsPerBlock+1), &scratches[b]); err != nil {
			tbl.Close()
			f.Close()
			t.Fatalf("PrepareWideBlock %d: %v", b, err)
		}
	}
	if err := tbl.PutColumnarWideBlocks(prepared); err != nil {
		tbl.Close()
		f.Close()
		t.Fatalf("PutColumnarWideBlocks: %v", err)
	}
	if err := tbl.Close(); err != nil {
		f.Close()
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	f2 := openTestFile(t, path)
	t.Cleanup(func() { _ = f2.Close() })
	tbl, err = Open(f2, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return tbl, path, opts
}

func TestColumnarMmapMatchesPageCacheAndSkipsPread(t *testing.T) {
	// Keep ResidentBytes tight so the wide overflow blocks exceed cache RAM.
	tbl, _, _ := createWideMmapTestTable(t, 4, 8192, 32<<20)
	defer func() {
		if err := tbl.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	defer snap.Close()

	before := tbl.cache.Stats()
	var sc ColumnarRawScanScratch
	var mmapStripes [][]byte
	var stripeBuf []byte
	var mmapRows int
	if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
		mmapRows += v.Rows()
		s, err := v.MaterializeStripeInto(stripeBuf[:0])
		if err != nil {
			return err
		}
		mmapStripes = append(mmapStripes, append([]byte(nil), s...))
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarRawStripesInto: %v", err)
	}
	after := tbl.cache.Stats()
	if tbl.readMap.Load() == nil {
		t.Fatal("expected durable readMap to be initialized on mmap scan")
	}
	if mmapRows != 4*8192 {
		t.Fatalf("mmapRows = %d, want %d", mmapRows, 4*8192)
	}
	// Verify PageCache did not suffer page reads for the durable leaves/overflow.
	if got := after.PageReads - before.PageReads; got != 0 {
		t.Fatalf("expected 0 PageCache page reads during durable mmap scan, got %d", got)
	}

	// Compare byte-for-byte against PageCache fallback (disable mmap temporarily).
	tbl.closeReadWindow()
	var cacheStripes [][]byte
	var cacheRows int
	if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
		cacheRows += v.Rows()
		s, err := v.MaterializeStripeInto(stripeBuf[:0])
		if err != nil {
			return err
		}
		cacheStripes = append(cacheStripes, append([]byte(nil), s...))
		return nil
	}); err != nil {
		t.Fatalf("PageCache fallback scan: %v", err)
	}
	if cacheRows != mmapRows || len(cacheStripes) != len(mmapStripes) {
		t.Fatalf("row/block mismatch: mmap=(%d,%d) cache=(%d,%d)", mmapRows, len(mmapStripes), cacheRows, len(cacheStripes))
	}
	for i := range mmapStripes {
		if !bytes.Equal(mmapStripes[i], cacheStripes[i]) {
			t.Fatalf("stripe %d bytes differ between mmap and PageCache", i)
		}
	}
}

func TestColumnarMmapParallelAndZeroAllocsWarm(t *testing.T) {
	tbl, _, _ := createWideMmapTestTable(t, 6, 4096, 32<<20)
	defer func() {
		if err := tbl.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	defer snap.Close()

	var psc ColumnarRawParallelScanScratch
	defer psc.Release()

	var totalRows atomic.Int64
	visit := func(_ any, _ int, v *ColumnarRawBlockView) error {
		totalRows.Add(int64(v.Rows()))
		return nil
	}
	if err := snap.ScanColumnarRawStripesParallelCtxInto(&psc, 4, nil, visit); err != nil {
		t.Fatalf("parallel mmap scan: %v", err)
	}
	if got := totalRows.Load(); got != 6*4096 {
		t.Fatalf("parallel totalRows = %d, want %d", got, 6*4096)
	}

	var sc ColumnarRawScanScratch
	seqVisit := func(v *ColumnarRawBlockView) error {
		_ = v.Rows()
		return nil
	}
	seqAllocs := testing.AllocsPerRun(20, func() {
		if err := snap.ScanColumnarRawStripesInto(&sc, seqVisit); err != nil {
			t.Fatal(err)
		}
	})
	if seqAllocs != 0 {
		t.Fatalf("ScanColumnarRawStripesInto warm allocs = %.1f, want 0", seqAllocs)
	}

	parVisit := func(_ any, _ int, v *ColumnarRawBlockView) error {
		_ = v.Rows()
		return nil
	}
	parAllocs := testing.AllocsPerRun(20, func() {
		if err := snap.ScanColumnarRawStripesParallelCtxInto(&psc, 4, nil, parVisit); err != nil {
			t.Fatal(err)
		}
	})
	if parAllocs != 0 {
		t.Fatalf("ScanColumnarRawStripesParallelCtxInto warm allocs = %.1f, want 0", parAllocs)
	}
}

func TestColumnarMmapRejectsDirtyGenAndRefreshRace(t *testing.T) {
	tbl, _, _ := createWideMmapTestTable(t, 4, 4096, 32<<20)
	defer func() {
		if err := tbl.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	win, durableGen := tbl.pinDurableReadWindow()
	if win == nil {
		t.Fatal("expected non-nil read window")
	}
	defer win.Release()

	// Dirty page (Generation > durableGen) must NOT be served from mmap.
	dirtyRef := storeio.PageRef{
		Offset:     uint64(tbl.options.PageSize) * 4,
		LogicalID:  storeio.PrimaryLeafLogicalIDBase,
		Generation: durableGen + 1,
		Length:     uint32(tbl.options.PageSize),
		Kind:       storeio.PagePrimaryLeaf,
	}
	if _, ok := tbl.sliceDurableMmapPage(win, durableGen, dirtyRef); ok {
		t.Fatal("dirty page with Generation > durableGen must fall back to PageCache")
	}

	// Out-of-window ref must NOT be served from mmap.
	beyondRef := storeio.PageRef{
		Offset:     win.FileEnd(),
		LogicalID:  storeio.PrimaryLeafLogicalIDBase,
		Generation: durableGen,
		Length:     uint32(tbl.options.PageSize),
		Kind:       storeio.PagePrimaryLeaf,
	}
	if _, ok := tbl.sliceDurableMmapPage(win, durableGen, beyondRef); ok {
		t.Fatal("page past FileEnd must fall back to PageCache")
	}

	// Concurrent scans + repeated append/refresh under -race.
	var wg sync.WaitGroup
	done := make(chan struct{})
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var sc ColumnarRawScanScratch
			for {
				select {
				case <-done:
					return
				default:
				}
				var snap Snapshot
				if err := tbl.SnapshotInto(&snap); err != nil {
					t.Errorf("SnapshotInto: %v", err)
					return
				}
				if err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
					_ = v.Rows()
					return nil
				}); err != nil {
					snap.Close()
					t.Errorf("ScanColumnarRawStripesInto: %v", err)
					return
				}
				snap.Close()
			}
		}()
	}

	keys, wb := makeLogWideBatch(1024, 999999, 10, "refresh-needle")
	for r := range keys {
		v := uint64(100000 + r)
		keys[r][0] = byte(v >> 56)
		keys[r][1] = byte(v >> 48)
		keys[r][2] = byte(v >> 40)
		keys[r][3] = byte(v >> 32)
		keys[r][4] = byte(v >> 24)
		keys[r][5] = byte(v >> 16)
		keys[r][6] = byte(v >> 8)
		keys[r][7] = byte(v)
	}
	if err := tbl.AppendColumnarWideBatch(keys, wb, []int{3, 0}, []int{3, 4}); err != nil {
		close(done)
		wg.Wait()
		t.Fatalf("AppendColumnarWideBatch: %v", err)
	}
	close(done)
	wg.Wait()
}

func TestColumnarMmapDetectsCorruptionFailClosed(t *testing.T) {
	tbl, _, _ := createWideMmapTestTable(t, 2, 4096, 32<<20)
	defer func() {
		if err := tbl.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	router := tbl.primaryRouter.Load()
	if router == nil || router.Len() == 0 {
		t.Fatal("expected populated primaryRouter")
	}
	route, ok := router.RouteAtRank(0)
	if !ok {
		t.Fatal("RouteAtRank(0) failed")
	}
	// Flip a byte inside the committed leaf payload on disk.
	var orig [1]byte
	off := int64(route.Ref.Offset) + storeio.PageHeaderSize + 12
	if _, err := tbl.file.ReadAt(orig[:], off); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	flipped := [1]byte{orig[0] ^ 0x5a}
	if _, err := tbl.file.WriteAt(flipped[:], off); err != nil {
		t.Fatalf("WriteAt flip: %v", err)
	}
	defer func() {
		_, _ = tbl.file.WriteAt(orig[:], off)
	}()

	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	defer snap.Close()

	var sc ColumnarRawScanScratch
	err := snap.ScanColumnarRawStripesInto(&sc, func(*ColumnarRawBlockView) error {
		return nil
	})
	if !errors.Is(err, storeio.ErrPageCorrupt) {
		t.Fatalf("corrupted leaf mmap scan error = %v, want ErrPageCorrupt", err)
	}
}

func TestColumnarRawParallelChunkSizeAndPoolNoLeak(t *testing.T) {
	// 16 blocks with 2 workers triggers chunkSize=4 (16 >= 2*8);
	// 16 blocks with 4 workers triggers chunkSize=1 (16 < 4*8).
	const blocks = 16
	const rowsPerBlock = 256
	tbl, _, _ := createWideMmapTestTable(t, blocks, rowsPerBlock, 32<<20)
	defer func() {
		if err := tbl.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	defer snap.Close()

	baseGoroutines := runtime.NumGoroutine()
	var psc ColumnarRawParallelScanScratch
	for _, workers := range []int{2, 8, 3, 4, 2} {
		var rows atomic.Int64
		var seenBlocks atomic.Int64
		visit := func(_ any, _ int, v *ColumnarRawBlockView) error {
			rows.Add(int64(v.Rows()))
			seenBlocks.Add(1)
			return nil
		}
		if err := snap.ScanColumnarRawStripesParallelCtxInto(&psc, workers, nil, visit); err != nil {
			psc.Release()
			t.Fatalf("workers=%d scan: %v", workers, err)
		}
		if gotRows, gotBlocks := rows.Load(), seenBlocks.Load(); gotRows != blocks*rowsPerBlock || gotBlocks != blocks {
			psc.Release()
			t.Fatalf("workers=%d got (%d rows, %d blocks), want (%d, %d)", workers, gotRows, gotBlocks, blocks*rowsPerBlock, blocks)
		}
		wantChunk := 1
		if blocks >= workers*8 {
			wantChunk = 4
		}
		if gotChunk := columnarRawScanChunkSize(blocks, workers); gotChunk != wantChunk {
			psc.Release()
			t.Fatalf("workers=%d chunkSize=%d, want %d", workers, gotChunk, wantChunk)
		}
	}

	// Verify warm 0-allocs for chunkSize=4 (workers=2, 16 blocks).
	var count atomic.Int64
	zeroVisit := func(_ any, _ int, v *ColumnarRawBlockView) error {
		count.Add(int64(v.Rows()))
		return nil
	}
	allocs := testing.AllocsPerRun(50, func() {
		if err := snap.ScanColumnarRawStripesParallelCtxInto(&psc, 2, nil, zeroVisit); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		psc.Release()
		t.Fatalf("warm parallel chunk=4 allocs=%.1f, want 0", allocs)
	}

	// Verify Release stops all pool goroutines cleanly and is idempotent.
	psc.Release()
	psc.Release()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines {
			return
		}
		runtime.Gosched()
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("goroutine leak after Release(): got %d, baseline %d", runtime.NumGoroutine(), baseGoroutines)
}

func TestColumnarRawSingleLeafZeroAllocs(t *testing.T) {
	tbl, _, _ := createWideMmapTestTable(t, 1, 256, 32<<20)
	defer func() {
		if err := tbl.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	defer snap.Close()

	var sc ColumnarRawScanScratch
	seqVisit := func(v *ColumnarRawBlockView) error {
		if v.Rows() != 256 {
			t.Fatalf("rows=%d, want 256", v.Rows())
		}
		return nil
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if err := snap.ScanColumnarRawStripesInto(&sc, seqVisit); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("single-leaf ScanColumnarRawStripesInto allocs=%.1f, want 0", allocs)
	}

	var psc ColumnarRawParallelScanScratch
	defer psc.Release()
	parVisit := func(_ any, _ int, v *ColumnarRawBlockView) error {
		if v.Rows() != 256 {
			t.Fatalf("rows=%d, want 256", v.Rows())
		}
		return nil
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if err := snap.ScanColumnarRawStripesParallelCtxInto(&psc, 4, nil, parVisit); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("single-leaf ScanColumnarRawStripesParallelCtxInto allocs=%.1f, want 0", allocs)
	}
}
