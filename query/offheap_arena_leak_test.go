package query

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibemem/memlife"
)

func TestByteSlabArenaOffHeapLifecycleAndZeroLeak(t *testing.T) {
	beforeStats := memlife.TagSnapshot(memlife.TagQueryScratch)

	// 1. Small allocations (<= 128 KiB) never touch the off-heap slab pool.
	var small byteSlabArena
	small.enableOffHeap()
	for range 16 {
		_ = small.alloc(256) // total 4 KiB
	}
	if live := memlife.LiveBytes(memlife.TagQueryScratch); live != beforeStats.LiveBytes {
		t.Fatalf("small arena touched off-heap slab pool: before=%d live=%d", beforeStats.LiveBytes, live)
	}
	allocs := alloctest.PerRun(50, func() {
		small.reset()
		for range 16 {
			_ = small.alloc(256)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm small byteSlabArena allocated %.1f allocs/run, want 0", allocs)
	}
	small.release()

	// 2. Multi-slab growth reaching byteSlabMaxBytes (256 KiB) leases from OffHeapSlab.
	var arena byteSlabArena
	arena.enableOffHeap()
	payload := bytes.Repeat([]byte("M"), 64<<10)
	var saved [][]byte
	for range 16 { // 1 MiB -> grows 4K..128K on heap, then leases 256K slabs off-heap
		saved = append(saved, arena.appendBytes(payload))
	}
	for i, s := range saved {
		if !bytes.Equal(s, payload) {
			t.Fatalf("chunk %d corrupted across off-heap slab growth", i)
		}
	}

	// 3. reset() and scrubAndReset() preserve handles cleanly with 0 allocs warm.
	capBefore := arena.cap()
	arena.scrubAndReset()
	if arena.len() != 0 || arena.cap() != capBefore {
		t.Fatalf("scrubAndReset len/cap = %d/%d, want 0/%d", arena.len(), arena.cap(), capBefore)
	}
	warmAllocs := alloctest.PerRun(10, func() {
		arena.reset()
		for range 16 {
			_ = arena.appendBytes(payload)
		}
	})
	if warmAllocs != 0 {
		t.Fatalf("warm off-heap multi-slab reuse allocated %.1f allocs/run, want 0", warmAllocs)
	}

	// 4. Value copy + repeated release() must be idempotent with zero double-frees.
	dup := arena
	arena.release()
	dup.release()
	arena.release()
	if arena.len() != 0 || arena.cap() != 0 || arena.SlabCount() != 0 || arena.HasExtra() {
		t.Fatalf("release retained storage: len=%d cap=%d slabs=%d extra=%v",
			arena.len(), arena.cap(), arena.SlabCount(), arena.HasExtra())
	}
	afterStats := memlife.TagSnapshot(memlife.TagQueryScratch)
	if afterStats.DoubleFrees != beforeStats.DoubleFrees {
		t.Fatalf("double-free recorded: %d -> %d", beforeStats.DoubleFrees, afterStats.DoubleFrees)
	}

	// 5. resetExact() releases prior handles when replacing slabs.
	var exact byteSlabArena
	exact.enableOffHeap()
	for range 12 {
		_ = exact.appendBytes(payload)
	}
	exact.resetExact(1024)
	if exact.cap() < 1024 {
		t.Fatalf("resetExact cap = %d, want >= 1024", exact.cap())
	}
	exact.release()
	if exact.cap() != 0 || exact.SlabCount() != 0 || exact.HasExtra() {
		t.Fatalf("resetExact release retained storage: cap=%d slabs=%d extra=%v",
			exact.cap(), exact.SlabCount(), exact.HasExtra())
	}
}

func TestStatementScalarOrderedArenaOffHeapZeroLeak(t *testing.T) {
	beforeStats := memlife.TagSnapshot(memlife.TagQueryScratch)

	const rows = 350
	docs := make([]string, rows)
	for i := range rows {
		key := fmt.Sprintf("%04d-", rows-1-i) + strings.Repeat("k", 2000)
		docs[i] = fmt.Sprintf(`{"id":%d,"k":%q}`, i, key)
	}
	seg := FromSegment(mustSegment(t, docs...))
	stmt, err := PrepareStatement(`SELECT id, k FROM docs ORDER BY k || '' ASC`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	exec.Options = ExecOptions{Workers: 1, ResultRows: -1, ResultBytes: -1, IntermediateBytes: -1}
	defer exec.Release()
	if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
		stmt.Release()
		t.Fatal(err)
	}
	if stmt.scalarStatement().ordered.arena.SlabCount() < 2 {
		stmt.Release()
		t.Fatal("expected ordered scalar arena to grow across multiple slabs")
	}
	stmt.Release()
	afterStats := memlife.TagSnapshot(memlife.TagQueryScratch)
	if afterStats.DoubleFrees != beforeStats.DoubleFrees {
		t.Fatalf("double-free recorded: %d -> %d", beforeStats.DoubleFrees, afterStats.DoubleFrees)
	}
}

func TestNoscanGroupSlabMmapZeroLeak(t *testing.T) {
	before := memlife.Snapshot()
	var slab noscanGroupSlab
	slab.offHeap = true
	slab.configure(0, 0)

	key := bytes.Repeat([]byte("G"), 1024)
	for i := range 600 { // > 600 KiB across 256K -> 512K -> 1M mmap doublings
		if _, err := slab.appendHeader(key, uint64(i), 1024, 0); err != nil {
			slab.release()
			t.Fatal(err)
		}
	}
	if !slab.keyLease.IsSpill() {
		slab.release()
		t.Fatal("expected keyLease backed by memlife.MmapBackend spill")
	}
	if got := memlife.LiveBytes(memlife.TagQueryScratch); got <= before.Tags[memlife.TagQueryScratch].LiveBytes {
		slab.release()
		t.Fatalf("TagQueryScratch LiveBytes did not increase: before=%d after=%d",
			before.Tags[memlife.TagQueryScratch].LiveBytes, got)
	}
	slab.release()
	memlife.AssertDeltaZero(t, before, memlife.TagQueryScratch)
}
