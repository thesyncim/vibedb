package query

import (
	"bytes"
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

func TestResultByteSlabArenaMultiSlabAndOversized(t *testing.T) {
	var arena byteSlabArena

	// 1. Allocate > 1 MiB of small cells so geometric slabs grow 4 KiB -> 256 KiB cap.
	const smallCells = 600
	const cellSize = 2048 // 600 * 2048 = 1.2 MiB
	saved := make([][]byte, 0, smallCells+2)
	expected := make([][]byte, 0, smallCells+2)
	for i := 0; i < smallCells; i++ {
		payload := bytes.Repeat([]byte{byte('a' + (i % 26))}, cellSize)
		owned := arena.appendBytes(payload)
		clear(payload)
		saved = append(saved, owned)
		expected = append(expected, bytes.Repeat([]byte{byte('a' + (i % 26))}, cellSize))
	}

	// 2. Allocate two oversized cells (> 256 KiB) into exact-sized largeSlabs.
	big1 := bytes.Repeat([]byte("X"), 300<<10)
	big2 := bytes.Repeat([]byte("Y"), 420<<10)
	ownedBig1 := arena.appendBytes(big1)
	ownedBig2 := arena.appendBytes(big2)
	clear(big1)
	clear(big2)
	saved = append(saved, ownedBig1, ownedBig2)
	expected = append(expected, bytes.Repeat([]byte("X"), 300<<10), bytes.Repeat([]byte("Y"), 420<<10))

	if arena.SlabCount() < 4 {
		t.Fatalf("expected multi-slab growth, got %d slabs", arena.SlabCount())
	}
	for i := range arena.SlabCount() {
		if cap(arena.Slab(i)) > byteSlabMaxBytes {
			t.Fatalf("standard slab %d cap=%d exceeds max=%d", i, cap(arena.Slab(i)), byteSlabMaxBytes)
		}
	}
	if arena.largeSlabsLen() != 2 {
		t.Fatalf("largeSlabs = %d, want 2", arena.largeSlabsLen())
	}
	wantLen := smallCells*cellSize + (300 << 10) + (420 << 10)
	if arena.len() != wantLen {
		t.Fatalf("arena.len() = %d, want %d", arena.len(), wantLen)
	}
	for i := range saved {
		if !bytes.Equal(saved[i], expected[i]) {
			t.Fatalf("cell %d corrupted across slab growth", i)
		}
	}

	// 3. Warm reset() reuse with large cells arriving in reversed order -> 0 allocs!
	warmPayload := bytes.Repeat([]byte("Z"), cellSize)
	warmBigA := bytes.Repeat([]byte("A"), 400<<10) // fits in 420 KiB largeSlab
	warmBigB := bytes.Repeat([]byte("B"), 280<<10) // fits in 300 KiB largeSlab
	allocs := alloctest.PerRun(20, func() {
		arena.reset()
		for i := 0; i < smallCells; i++ {
			_ = arena.appendBytes(warmPayload)
		}
		a := arena.appendBytes(warmBigA)
		b := arena.appendBytes(warmBigB)
		if len(a) != len(warmBigA) || len(b) != len(warmBigB) || a[0] != 'A' || b[0] != 'B' {
			t.Fatal("warm oversized reuse corrupted")
		}
	})
	if allocs != 0 {
		t.Fatalf("warm multi-slab + oversized reuse allocated %.1f allocs/run, want 0", allocs)
	}

	// 4. scrubAndReset zeroes all used bytes while keeping exact cap; release drops all.
	capBefore := arena.cap()
	arena.scrubAndReset()
	if arena.len() != 0 || arena.cap() != capBefore {
		t.Fatalf("scrubAndReset len/cap = %d/%d, want 0/%d", arena.len(), arena.cap(), capBefore)
	}
	for i := range arena.SlabCount() {
		slab := arena.Slab(i)
		full := slab[:cap(slab)]
		for j, b := range full {
			if b != 0 {
				t.Fatalf("slab %d byte %d not scrubbed: %d", i, j, b)
			}
		}
	}
	arena.release()
	if arena.len() != 0 || arena.cap() != 0 || arena.SlabCount() != 0 || arena.HasExtra() {
		t.Fatalf("release retained storage: %+v", arena)
	}
}

func TestResultFileDataSlabParityAndReuse(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "result-slab-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	coll, err := durable.Create(file, durable.Options{
		Table:      store.Options{ChunkDocuments: 32},
		Durability: durable.DurabilityAsyncVisible,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer coll.Close()

	const rows = 400
	wantPayloads := make([]string, rows)
	for i := range rows {
		var val string
		if i == 17 {
			// Oversized cell (> 256 KiB) exercising largeSlabs inside Result.fileData.
			val = fmt.Sprintf("oversized-%04d-", i) + strings.Repeat("Q", 300<<10)
		} else {
			val = fmt.Sprintf("row-%04d-", i) + strings.Repeat(string(rune('a'+(i%26))), 2000)
		}
		wantPayloads[i] = val
		doc := fmt.Appendf(nil, `{"id":%d,"payload":%q}`, i, val)
		if _, err := coll.Put([]byte(fmt.Sprintf("key-%05d", i)), doc); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := coll.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	q := Select(Path("id"), Path("payload")).OrderBy("id", Asc)
	var exec Exec
	exec.Options = ExecOptions{Workers: 1, ResultRows: -1, ResultBytes: -1, MemoryBytes: 16 << 20}
	defer exec.Release()

	for run := 0; run < 2; run++ {
		if err := q.RunInto(&exec, FromFile(snap)); err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		if exec.Result.RowCount != rows {
			t.Fatalf("run %d RowCount = %d, want %d", run, exec.Result.RowCount, rows)
		}
		if exec.Result.fileData.SlabCount() < 2 || exec.Result.fileData.largeSlabsLen() != 1 {
			t.Fatalf("run %d expected multi-slab + 1 largeSlab, got slabs=%d largeSlabs=%d",
				run, exec.Result.fileData.SlabCount(), exec.Result.fileData.largeSlabsLen())
		}
		for i := range rows {
			got, ok := exec.Result.Columns[1].Cells[i].Text()
			if !ok || got != wantPayloads[i] {
				t.Fatalf("run %d row %d mismatch (len=%d want=%d)", run, i, len(got), len(wantPayloads[i]))
			}
		}
	}

	// Verify ReuseCapacityBytes accounts for exact multi-slab + largeSlab dataCap.
	reuseCap := exec.Result.ReuseCapacityBytes()
	if reuseCap < int64(exec.Result.fileData.cap()) {
		t.Fatalf("ReuseCapacityBytes %d < fileData.cap() %d", reuseCap, exec.Result.fileData.cap())
	}
	exec.Result.ResetForReuse(reuseCap)
	if exec.Result.ReuseCapacityBytes() != reuseCap {
		t.Fatalf("ResetForReuse(exact) changed capacity %d -> %d", reuseCap, exec.Result.ReuseCapacityBytes())
	}
	exec.Result.ResetForReuse(reuseCap - 1)
	if exec.Result.ReuseCapacityBytes() != 0 || exec.Result.fileData.cap() != 0 {
		t.Fatalf("ResetForReuse(cap-1) did not release slabs: cap=%d", exec.Result.fileData.cap())
	}
}

func TestStatementScalarOrderedSlabArenaMultiSlabAndOversized(t *testing.T) {
	const rows = 350
	docs := make([]string, rows)
	for i := range rows {
		var key string
		if i == 11 {
			// Oversized sort key (> 256 KiB) exercising largeSlabs in ordered.arena.
			key = fmt.Sprintf("%04d-", rows-1-i) + strings.Repeat("K", 300<<10)
		} else {
			key = fmt.Sprintf("%04d-", rows-1-i) + strings.Repeat("k", 2000)
		}
		docs[i] = fmt.Sprintf(`{"id":%d,"k":%q}`, i, key)
	}
	seg := FromSegment(mustSegment(t, docs...))
	stmt, err := PrepareStatement(`SELECT id, k FROM docs ORDER BY k || '' ASC`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	var exec Exec
	exec.Options = ExecOptions{Workers: 1, ResultRows: -1, ResultBytes: -1, IntermediateBytes: -1}
	defer exec.Release()

	for run := 0; run < 2; run++ {
		if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		if exec.Result.RowCount != rows {
			t.Fatalf("run %d RowCount = %d, want %d", run, exec.Result.RowCount, rows)
		}
		ord := stmt.scalarStatement().ordered
		if ord.arena.SlabCount() < 2 || ord.arena.largeSlabsLen() != 1 {
			t.Fatalf("run %d expected multi-slab + 1 largeSlab in ordered.arena, got slabs=%d largeSlabs=%d",
				run, ord.arena.SlabCount(), ord.arena.largeSlabsLen())
		}
		for i := range rows {
			wantID := int64(rows - 1 - i)
			gotID, ok := exec.Result.Columns[0].Cells[i].Int64()
			if !ok || gotID != wantID {
				t.Fatalf("run %d row %d id = %d/%v, want %d", run, i, gotID, ok, wantID)
			}
		}
	}

	// Warm run with smaller multi-slab keys (no large cell, fits in slabs) allocates 0!
	warmDocs := make([]string, 80)
	for i := range warmDocs {
		warmDocs[i] = fmt.Sprintf(`{"id":%d,"k":"%04d-%s"}`, i, 80-i, strings.Repeat("v", 256))
	}
	warmSeg := FromSegment(mustSegment(t, warmDocs...))
	warmStmt, err := PrepareStatement(`SELECT id FROM docs ORDER BY k || '' ASC`)
	if err != nil {
		t.Fatal(err)
	}
	defer warmStmt.Release()
	var warmExec Exec
	warmExec.Options.Workers = 1
	for i := 0; i < 3; i++ {
		if _, err := warmStmt.RunInto(&warmExec, warmSeg, nil); err != nil {
			t.Fatal(err)
		}
	}
	if warmStmt.scalarStatement().ordered.arena.SlabCount() < 2 {
		t.Fatalf("expected multi-slab warm ordered.arena, got %d slabs",
			warmStmt.scalarStatement().ordered.arena.SlabCount())
	}
	allocs := alloctest.PerRun(50, func() {
		if _, err := warmStmt.RunInto(&warmExec, warmSeg, nil); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm multi-slab ordered sort allocated %.1f allocs/run, want 0", allocs)
	}
}

// BenchmarkResultFileDataPeakLiveHeap compares peak live heap when retaining
// ~4 MiB of owned cells via Result.fileData (slabbed byteSlabArena) versus a
// monolithic doubling []byte arena whose abandoned pre-growth backing arrays
// remain pinned by earlier Cell subslices.
func BenchmarkResultFileDataPeakLiveHeap(b *testing.B) {
	const rows = 4096
	srcCells := make([]Cell, rows)
	for i := range rows {
		raw := fmt.Appendf(nil, `"row-%05d-%s"`, i, strings.Repeat("x", 1000))
		srcCells[i] = Cell{
			kind: TypeString,
			raw:  raw,
			text: byteview.String(raw[1 : len(raw)-1]),
		}
	}

	measureLiveHeap := func(fn func() any) uint64 {
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		keep := fn()
		runtime.GC()
		runtime.ReadMemStats(&after)
		runtime.KeepAlive(keep)
		if after.HeapAlloc > before.HeapAlloc {
			return after.HeapAlloc - before.HeapAlloc
		}
		return 0
	}

	b.Run("slabbed_Result_fileData", func(b *testing.B) {
		live := measureLiveHeap(func() any {
			var res Result
			cells := make([]Cell, rows)
			for i := range rows {
				cells[i] = res.ownProjectedCell(srcCells[i])
			}
			return cells
		})
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var res Result
			cells := make([]Cell, rows)
			for r := range rows {
				cells[r] = res.ownProjectedCell(srcCells[r])
			}
			runtime.KeepAlive(cells)
		}
		b.ReportMetric(float64(live), "live-heap-B")
	})

	b.Run("monolithic_doubling_control", func(b *testing.B) {
		live := measureLiveHeap(func() any {
			var mono []byte
			cells := make([]Cell, rows)
			for i := range rows {
				cells[i], mono = OwnCellInto(mono, srcCells[i])
			}
			return cells
		})
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var mono []byte
			cells := make([]Cell, rows)
			for r := range rows {
				cells[r], mono = OwnCellInto(mono, srcCells[r])
			}
			runtime.KeepAlive(cells)
		}
		b.ReportMetric(float64(live), "live-heap-B")
	})
}

// BenchmarkScalarOrderedArenaPeakLiveHeap compares peak live heap for retaining
// ~4 MiB of scalar ORDER BY sort keys in statementScalarOrdered.arena (slabbed)
// versus a monolithic doubling []byte slice.
func BenchmarkScalarOrderedArenaPeakLiveHeap(b *testing.B) {
	const rows = 4096
	keys := make([]scalar, rows)
	for i := range rows {
		keys[i] = scalar{kind: kindString, sval: fmt.Sprintf("key-%05d-%s", i, strings.Repeat("k", 1000))}
	}

	measureLiveHeap := func(fn func() any) uint64 {
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		keep := fn()
		runtime.GC()
		runtime.ReadMemStats(&after)
		runtime.KeepAlive(keep)
		if after.HeapAlloc > before.HeapAlloc {
			return after.HeapAlloc - before.HeapAlloc
		}
		return 0
	}

	b.Run("slabbed_ordered_arena", func(b *testing.B) {
		live := measureLiveHeap(func() any {
			var arena byteSlabArena
			owned := make([]scalar, rows)
			for i := range rows {
				owned[i] = ownScalar(keys[i], &arena)
			}
			return owned
		})
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var arena byteSlabArena
			owned := make([]scalar, rows)
			for r := range rows {
				owned[r] = ownScalar(keys[r], &arena)
			}
			runtime.KeepAlive(owned)
		}
		b.ReportMetric(float64(live), "live-heap-B")
	})

	b.Run("monolithic_doubling_control", func(b *testing.B) {
		live := measureLiveHeap(func() any {
			var mono []byte
			owned := make([]scalar, rows)
			for i := range rows {
				s := keys[i]
				start := len(mono)
				mono = append(mono, s.sval...)
				s.sval = byteview.String(mono[start:len(mono):len(mono)])
				owned[i] = s
			}
			return owned
		})
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var mono []byte
			owned := make([]scalar, rows)
			for r := range rows {
				s := keys[r]
				start := len(mono)
				mono = append(mono, s.sval...)
				s.sval = byteview.String(mono[start:len(mono):len(mono)])
				owned[r] = s
			}
			runtime.KeepAlive(owned)
		}
		b.ReportMetric(float64(live), "live-heap-B")
	})
}
