package durable

import (
	"sync"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
)

func TestColumnarOverflowDirectoryAdmission(t *testing.T) {
	const rows = columnbatch.MaxBatchRows
	tbl, _, cleanup := buildDualOverflow64ColTable(t, rows)
	defer cleanup()

	// Admit pages and size the destination before evicting both metadata levels.
	var dst columnbatch.Batch
	scan := func(cols []int) {
		t.Helper()
		n := 0
		err := tbl.ScanColumnarInto(cols, &dst, func(b *columnbatch.Batch) error {
			n += b.Rows
			last := 0
			if cols == nil {
				last = 63
			}
			if b.Cols[last].I64[rows-1] != (rows-1)*100+63 {
				t.Fatal("wrong last value")
			}
			return nil
		})
		if err != nil || n != rows {
			t.Fatalf("rows=%d err=%v", n, err)
		}
	}
	last := []int{63}
	scan(last)
	var e *columnarOverflowDirEntry
	for i := range tbl.overflowDir {
		if cur := tbl.overflowDir[i].Load(); cur != nil && cur.stripeCols.Load() != nil {
			e = cur
			break
		}
	}
	if e == nil {
		t.Fatal("missing stripe chain")
	}
	head, total := e.head, e.total
	slot := overflowDirSlot(head)
	state := tbl.state.Load()
	fresh := func(width int) *columnarOverflowDirEntry {
		tbl.replaceOverflowDir(slot, nil)
		entry, err := tbl.getOrBuildOverflowDir(head, total, state, width)
		if err != nil {
			t.Fatal(err)
		}
		if entry.stripeCols.Load() != nil {
			t.Fatal("directory already warm")
		}
		return entry
	}
	r := overflowChainReaderPool.Get()
	defer overflowChainReaderPool.Put(r)
	// A valid directory must agree with the outer leaf width, including
	// when the announced prefix would be large enough for extra entries.
	for _, width := range []int{63, 65} {
		bad := fresh(width)
		defer bad.release()
		if _, err := tbl.overflowDirectory(state, bad, r); err == nil || bad.stripeCols.Load() != nil {
			t.Fatalf("published mismatched width %d", width)
		}
	}
	first := fresh(64)
	defer first.release()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			reader := overflowChainReaderPool.Get()
			defer overflowChainReaderPool.Put(reader)
			d, err := tbl.overflowDirectory(state, first, reader)
			if err != nil || d != first.stripeCols.Load() || d.Rows() != rows || d.NumCols() != 64 {
				t.Errorf("concurrent directory open: %v", err)
			}
		})
	}
	wg.Wait()
	// Keep the first view borrowed while a second caller evicts it and
	// races with other readers rebuilding the same slot.
	for range 6 {
		wg.Go(func() {
			var dst columnbatch.Batch
			for range 24 {
				tbl.replaceOverflowDir(slot, nil)
				err := tbl.ScanColumnarInto(last, &dst, func(b *columnbatch.Batch) error {
					if b.Rows != rows || b.Cols[0].I64[rows-1] != (rows-1)*100+63 {
						t.Error("recycled an active directory")
					}
					return nil
				})
				if err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if first.refs.Load() != 1 || first.stripeCols.Load() == nil {
		t.Fatal("eviction invalidated a borrowed directory")
	}
	if raceDetectorEnabled {
		return
	}
	for _, cols := range [][]int{last, {63, 5, 0, 31}, nil} {
		scan(cols)
		// Count an entire batch as one run so a single allocation cannot
		// disappear through integer division in testing.AllocsPerRun.
		allocs := testing.AllocsPerRun(1, func() {
			for range 12 {
				tbl.replaceOverflowDir(slot, nil)
				scan(cols)
				cur := tbl.overflowDir[slot].Load()
				if cur == nil || cur.stripeCols.Load() == nil || cur.refs.Load() != 1 {
					t.Fatal("missing directory or leaked reader pin")
				}
			}
		})
		if allocs != 0 {
			t.Fatalf("12 complete metadata misses for %v: %.0f allocs", cols, allocs)
		}
	}
}

func TestColumnarRawLeaseLifetime(t *testing.T) {
	tbl, _, cleanup := buildDualOverflow64ColTable(t, columnbatch.MaxBatchRows)
	defer cleanup()
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	var sc ColumnarRawScanScratch
	for _, mode := range []string{"error", "panic", "success"} {
		func() {
			defer func() {
				got := recover()
				if mode == "panic" && got != mode || mode != "panic" && got != nil {
					t.Fatalf("%s: panic %v", mode, got)
				}
			}()
			err := snap.ScanColumnarRawStripesInto(&sc, func(v *ColumnarRawBlockView) error {
				switch mode {
				case "panic":
					panic(mode)
				case "error":
					return ErrClosed
				}
				return nil
			})
			if mode == "error" && err != ErrClosed || mode != "error" && err != nil {
				t.Fatalf("%s: %v", mode, err)
			}
		}()
		if sc.blockView.table != nil || sc.blockView.state != nil || sc.blockView.Rows() != 0 {
			t.Fatalf("scratch retained borrowed page after %s", mode)
		}
	}
}

func TestColumnarOverflowScanMultipleChunks(t *testing.T) {
	const rows = columnbatch.MaxBatchRows*2 + 37
	tbl, specs, _, _, cleanup := buildWideAllTypesCompositeTable(t, rows)
	defer cleanup()
	var dst columnbatch.Batch
	for _, cols := range [][]int{nil, {0, 3, 4, 5, 6, 7}} {
		n := 0
		err := tbl.ScanColumnarInto(cols, &dst, func(b *columnbatch.Batch) error {
			if b.Rows != min(columnbatch.MaxBatchRows, rows-n) {
				t.Fatalf("chunk size %d at row %d", b.Rows, n)
			}
			for _, i := range []int{0, b.Rows - 1} {
				if cols == nil {
					if len(b.Cols) != len(specs) {
						t.Fatal("wrong width")
					}
					assertWideRowMatches(t, b, i, n+i)
				} else if b.Cols[0].Int64(i) != int64(((n+i)/10)/64) {
					t.Fatalf("projection mismatch at %d", n+i)
				}
			}
			n += b.Rows
			return nil
		})
		if err != nil || n != rows {
			t.Fatalf("rows=%d err=%v", n, err)
		}
	}
}

func TestWideCacheProjectionLifetime(t *testing.T) {
	tbl, keys, cleanup := buildDualOverflow64ColTable(t, columnbatch.MaxBatchRows)
	defer cleanup()
	var dst columnbatch.Batch
	var cols [129]int
	for i := range cols {
		cols[i] = 63
	}
	read := func() {
		ok, err := tbl.GetColumnarInto(keys[3], cols[:], &dst)
		if !ok || err != nil || len(dst.Cols) != len(cols) || dst.Cols[128].I64[0] != 363 {
			t.Fatalf("repeated projection: %t %v", ok, err)
		}
	}
	read()
	if !raceDetectorEnabled {
		if n := testing.AllocsPerRun(1, func() {
			for range 10 {
				read()
			}
		}); n != 0 {
			t.Fatalf("wide cache hit allocated %g times", n)
		}
	}
	// The FIFO still holds the old entries after a slot collision. A new
	// scan must not reuse those addresses before eviction clears the slots.
	for i := range tbl.overflowDir {
		tbl.replaceOverflowDir(i, nil)
	}
	for i := range tbl.wideCache.count {
		rec := tbl.wideCache.ring[(tbl.wideCache.head+i)%len(tbl.wideCache.ring)]
		if rec.dir.refs.Load() < 1 {
			t.Fatal("missing FIFO reference")
		}
	}
	read()
}
