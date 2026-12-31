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

	// Admit pages and size the output buffers. Each iteration below gets a
	// different, never-opened directory with the same immutable page spans.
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
	slot := &tbl.overflowDir[overflowDirSlot(e.head)]
	state := tbl.state.Load()
	fresh := func(width int) *columnarOverflowDirEntry {
		slot.Store(nil)
		entry, err := tbl.getOrBuildOverflowDir(e.head, e.total, state, width)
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
		if _, err := tbl.overflowDirectory(state, bad, r); err == nil || bad.stripeCols.Load() != nil {
			t.Fatalf("published mismatched width %d", width)
		}
	}
	first := fresh(64)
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
	if raceDetectorEnabled {
		return
	}
	for _, cols := range [][]int{last, {63, 5, 0, 31}, nil} {
		scan(cols)
		const runs = 12
		var dirs [runs + 1]*columnarOverflowDirEntry
		for i := range dirs {
			dirs[i] = fresh(64)
		}
		next := 0
		allocs := testing.AllocsPerRun(runs, func() {
			slot.Store(dirs[next])
			next++
			scan(cols)
		})
		if allocs != 0 {
			t.Fatalf("cold directory projection %v: %.2f allocs", cols, allocs)
		}
		for _, dir := range dirs {
			if dir.stripeCols.Load() == nil {
				t.Fatal("did not read a fresh directory")
			}
		}
	}
}

func TestColumnarOverflowDirectoryWidths(t *testing.T) {
	for cols := 1; cols <= columnbatch.MaxBatchCols; cols = cols * 2 {
		size := columnbatch.StripeHeaderSize + cols*columnbatch.StripeEntrySize
		entry := newOverflowDirEntry(size)
		if len(entry.stripe.prefix) != size || cap(entry.stripe.prefix) != size {
			t.Fatalf("unclipped prefix for %d columns", cols)
		}
	}
	if newOverflowDirEntry(0).stripe != nil {
		t.Fatal("key chain has stripe storage")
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
