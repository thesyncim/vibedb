package query

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/memlife"
)

func TestByteSlabArenaOffHeapLifecycleAndZeroLeak(t *testing.T) {
	beforeStats := memlife.TagSnapshot(memlife.TagQueryScratch)

	// 1. Small allocations (<= 128 KiB) never touch the off-heap slab pool.
	var small byteSlabArena
	small.enableOffHeap()
	for range 16 {
		_ = small.alloc(256) // total 4 KiB
	}
	if pool := queryByteSlabPool; pool != nil {
		if _, _, live, _ := pool.TierStats(0); live != 0 {
			t.Fatalf("small arena touched off-heap slab pool: liveSlots=%d", live)
		}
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
	pool := sharedQueryByteSlabPool()
	if pool == nil {
		t.Fatal("expected sharedQueryByteSlabPool to initialize")
	}
	_, _, liveAfterGrow, _ := pool.TierStats(0)
	if liveAfterGrow == 0 {
		t.Fatal("expected off-heap slab slots leased after 1 MiB growth")
	}
	for i, s := range saved {
		if !bytes.Equal(s, payload) {
			t.Fatalf("chunk %d corrupted across off-heap slab growth", i)
		}
	}

	// 3. reset() and scrubAndReset() preserve handles cleanly with 0 allocs warm.
	arena.scrubAndReset()
	if _, _, live, _ := pool.TierStats(0); live != liveAfterGrow {
		t.Fatalf("scrubAndReset changed LiveSlots %d -> %d", liveAfterGrow, live)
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
	if _, _, live, _ := pool.TierStats(0); live != 0 {
		t.Fatalf("LiveSlots after release = %d, want 0", live)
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
	if _, _, live, _ := pool.TierStats(0); live == 0 {
		t.Fatal("expected leased slots before resetExact")
	}
	exact.resetExact(1024)
	if _, _, live, _ := pool.TierStats(0); live != 0 {
		t.Fatalf("resetExact leaked slab handles: liveSlots=%d", live)
	}
	exact.release()
}

func TestByteSlabArenaOffHeapOverflowFallback(t *testing.T) {
	pool := sharedQueryByteSlabPool()
	if pool == nil {
		t.Fatal("expected sharedQueryByteSlabPool to initialize")
	}
	_, tierCap, baseLive, _ := pool.TierStats(0)

	// Drain every remaining slot in the bounded pool.
	holders := make([]memlife.SlabLease, 0, tierCap)
	for {
		l, ok := pool.AcquireTier(0, byteSlabMaxBytes)
		if !ok {
			break
		}
		holders = append(holders, l)
	}
	defer func() {
		for i := range holders {
			holders[i].Release()
		}
		if _, _, got, _ := pool.TierStats(0); got != baseLive {
			t.Errorf("LiveSlots after cleanup = %d, want %d", got, baseLive)
		}
	}()

	// With pool full, byteSlabArena must fall back seamlessly to Go heap.
	var arena byteSlabArena
	arena.enableOffHeap()
	chunk := bytes.Repeat([]byte("H"), 64<<10)
	var saved [][]byte
	for range 16 {
		saved = append(saved, arena.appendBytes(chunk))
	}
	for i, s := range saved {
		if !bytes.Equal(s, chunk) {
			t.Fatalf("heap fallback chunk %d corrupted", i)
		}
	}
	arena.release()
}

func TestStatementScalarOrderedArenaOffHeapZeroLeak(t *testing.T) {
	pool := sharedQueryByteSlabPool()
	if pool == nil {
		t.Fatal("expected sharedQueryByteSlabPool to initialize")
	}
	_, _, baseLive, _ := pool.TierStats(0)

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
	if _, _, live, _ := pool.TierStats(0); live <= baseLive {
		t.Fatalf("expected ordered scalar arena to lease off-heap slots: base=%d live=%d", baseLive, live)
	}
	stmt.Release()
	if _, _, live, _ := pool.TierStats(0); live != baseLive {
		t.Fatalf("LiveSlots after Statement.Release = %d, want %d", live, baseLive)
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
