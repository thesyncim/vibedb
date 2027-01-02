package durable

import (
	"bytes"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibemem"
)

// Give the fixture its own counters. No concurrent table or prior test
// can hide a leaked object or produce a false positive.
func overflowLeaseFixture(t testing.TB, rows int) (*Table, [][]byte, *vibemem.Allocator) {
	t.Helper()
	tbl, keys, cleanup := buildDualOverflow64ColTable(t, rows)
	a := vibemem.New(vibemem.WithMaxEmptyExtentsPerBin(0))
	t.Cleanup(func() {
		cleanup()
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	if !tbl.overflowMem.CompareAndSwap(nil, &overflowMemory{alloc: a}) {
		t.Fatal("unexpected reader before first lookup")
	}
	atomic.StoreInt64(&tbl.wideCache.budget, 2<<20)
	return tbl, keys, a
}

func checkOverflowReleased(t testing.TB, tbl *Table, a *vibemem.Allocator) {
	t.Helper()
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	if tbl.overflowMem.Load() != nil {
		t.Fatal("table retained overflow scratch")
	}
	// Guard builds quarantine released memory.
	if a.Stats().QuarantinedCount != 0 {
		a.Purge()
	}
	s := a.Stats()
	if s.LiveObjects != 0 || s.LiveBytes != 0 || s.MappedBytes != 0 || s.TotalAllocs != s.TotalFrees || s.DoubleFrees != 0 || s.StaleHandles != 0 || s.CanaryViolations != 0 {
		t.Fatalf("allocator after close: %+v", s)
	}
}

func TestOverflowLeaseReuse(t *testing.T) {
	tbl, keys, a := overflowLeaseFixture(t, columnbatch.MaxBatchRows)
	var dst, scan columnbatch.Batch
	empty, last := []int{}, []int{63}
	lookup := func() {
		ok, err := tbl.GetColumnarInto(keys[771], empty, &dst)
		if !ok || err != nil || dst.Rows != 1 {
			t.Fatalf("point: %v %v", ok, err)
		}
	}
	lookup()
	slot := -1
	for i := range tbl.overflowDir {
		if e := tbl.overflowDir[i].Load(); e != nil && e.cachedKeyBlock.Load() != nil {
			slot = i
			break
		}
	}
	if slot < 0 {
		t.Fatal("missing cached keys")
	}
	run := func() {
		tbl.replaceOverflowDir(slot, nil)
		lookup()
		if e := tbl.overflowDir[slot].Load(); e == nil || e.cachedKeyBlock.Load() == nil || len(e.key.data) != cap(e.key.data) {
			t.Fatal("missing or unclipped key block")
		}
		if err := tbl.ScanColumnarInto(last, &scan, func(b *columnbatch.Batch) error {
			if b.Rows != len(keys) || b.Cols[0].I64[771] != 77163 {
				t.Fatal("bad projection")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for range 16 {
		run()
	}
	before := a.Stats()
	if before.LiveBytes == 0 || before.TotalAllocs == 0 {
		t.Fatal("no backing leases")
	}
	if !raceDetectorEnabled {
		if n := testing.AllocsPerRun(1, func() {
			for range 32 {
				run()
			}
		}); n != 0 {
			t.Fatalf("32 key evictions and projections: %v heap allocations", n)
		}
	}
	// Go may clear sync.Pool at any GC. The mappings must stay owned and
	// reusable independently of those pools.
	runtime.GC()
	runtime.GC()
	for range 32 {
		run()
	}
	if after := a.Stats(); after != before {
		t.Fatalf("lease turnover: before=%+v after=%+v", before, after)
	}
	checkOverflowReleased(t, tbl, a)
}

func TestOverflowLeaseConcurrentEviction(t *testing.T) {
	tbl, keys, a := overflowLeaseFixture(t, columnbatch.MaxBatchRows)
	var dst columnbatch.Batch
	empty := []int{}
	if ok, err := tbl.GetColumnarInto(keys[123], empty, &dst); !ok || err != nil {
		t.Fatal(err)
	}
	var pinned *columnarOverflowDirEntry
	for i := range tbl.overflowDir {
		if e := tbl.overflowDir[i].Load(); e != nil && e.cachedKeyBlock.Load() != nil && e.retain() {
			pinned = e
			break
		}
	}
	if pinned == nil {
		t.Fatal("missing key directory")
	}
	func() {
		defer pinned.release()
		kb := pinned.cachedKeyBlock.Load()
		slot := overflowDirSlot(pinned.head, true)
		var wg sync.WaitGroup
		for worker := range 10 {
			wg.Go(func() {
				var point columnbatch.Batch
				for i := range 16 {
					tbl.replaceOverflowDir(slot, nil)
					key := (worker*199 + i*131) % len(keys)
					ok, err := tbl.GetColumnarInto(keys[key], empty, &point)
					if !ok || err != nil {
						t.Errorf("concurrent read: %v %v", ok, err)
						return
					}
					if idx, found, ok := columnbatch.SeekKeyBlock(kb.data, len(keys), keys[key]); !found || !ok || idx != key {
						t.Error("live key block overwritten")
						return
					}
				}
			})
		}
		wg.Wait()
		if pinned.refs.Load() != 1 || pinned.cachedKeyBlock.Load() != kb {
			t.Fatal("lost reader or stale FIFO pin")
		}
	}()
	checkOverflowReleased(t, tbl, a)
}

func TestOverflowLeaseBoundsAndFailures(t *testing.T) {
	tbl, _, a := overflowLeaseFixture(t, columnbatch.MaxBatchRows)
	m := tbl.overflowStorage()
	var owners [34]*overflowChainReader
	for i := range owners {
		r := m.reader()
		owners[i] = r
		page, err := m.reserve(&r.page, 1025)
		if err != nil || len(page) != cap(page) || len(page) != 1025 {
			t.Fatal("invalid page borrow")
		}
		if _, err := m.reserve(&r.column, maxIdleColumnBytes+1); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range owners {
		r.release()
	}
	if s := a.Stats(); s.LiveObjects != 34 || s.LiveBytes != 33*2048+(1<<20) {
		t.Fatalf("retention bounds: %+v", s)
	}
	r := m.reader()
	if len(r.column.Bytes()) != 1<<20 {
		t.Fatal("missing large gather")
	}
	if _, err := m.reserve(&r.column, (4<<20)+1); err != nil {
		t.Fatal(err)
	}
	r.release()
	if s := a.Stats(); s.LiveObjects != 32 || s.LiveBytes != 32*2048 {
		t.Fatalf("unbounded gather retained: %+v", s)
	}
	// Keep a valid output after a callback fails. No column data or names
	// may reference storage that can be unmapped when the table closes.
	var dst columnbatch.Batch
	stop := errors.New("stop")
	err := tbl.ScanColumnarInto([]int{63, 1}, &dst, func(*columnbatch.Batch) error { return stop })
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	saved := string(dst.Cols[1].Bytes(3))
	func() {
		defer func() {
			if recover() != stop {
				t.Fatal("callback panic lost")
			}
		}()
		var nested columnbatch.Batch
		_ = tbl.ScanColumnarInto([]int{5}, &nested, func(*columnbatch.Batch) error { panic(stop) })
	}()
	checkOverflowReleased(t, tbl, a)
	if saved == "" || string(dst.Cols[1].Bytes(3)) != saved || dst.Cols[1].Name != "u1" || dst.Cols[0].I64[3] != 363 {
		t.Fatal("result borrowed released storage")
	}
}

func TestOverflowLeaseAcquireFailure(t *testing.T) {
	tbl, keys, a := overflowLeaseFixture(t, columnbatch.MaxBatchRows)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	var dst columnbatch.Batch
	if ok, err := tbl.GetColumnarInto(keys[3], []int{}, &dst); ok || !errors.Is(err, vibemem.ErrClosed) {
		t.Fatalf("lookup: %v %v", ok, err)
	}
	if err := tbl.ScanColumnarInto([]int{1}, &dst, func(*columnbatch.Batch) error { t.Fatal("unexpected callback"); return nil }); !errors.Is(err, vibemem.ErrClosed) {
		t.Fatalf("projection: %v", err)
	}
	checkOverflowReleased(t, tbl, a)
}

func TestOverflowLeaseLateProbeEnd(t *testing.T) {
	tbl, _, a := overflowLeaseFixture(t, columnbatch.MaxBatchRows)
	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatal(err)
	}
	var sc BatchProbeScratch
	session := snap.BeginBatchProbe(&sc)
	// Model an externally stored small key block without depending on the
	// encoder's choice of leaf size or compression ratio.
	m := tbl.overflowStorage()
	r := m.reader()
	data, err := m.reserve(&r.column, 4096)
	if err != nil {
		t.Fatal(err)
	}
	data[0] = 42
	sc.colKeyOv = columnarOverflowBuf{data: data, reader: r}
	sc.colKeyOvLoaded = true
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	if a.Stats().LiveObjects != 1 || data[0] != 42 {
		t.Fatal("closed a borrowed probe buffer")
	}
	session.End()
	session.End()
	checkOverflowReleased(t, tbl, a)
}

func TestOverflowLeasePinnedKeyAndInvalidLength(t *testing.T) {
	tbl, keys, a := overflowLeaseFixture(t, columnbatch.MaxBatchRows)
	var point columnbatch.Batch
	if ok, err := tbl.GetColumnarInto(keys[43], []int{}, &point); err != nil || !ok {
		t.Fatalf("point: %v %v", ok, err)
	}
	for i := range tbl.overflowDir {
		e := tbl.overflowDir[i].Load()
		if e == nil || e.cachedKeyBlock.Load() == nil {
			continue
		}
		if !e.retain() {
			t.Fatal("unpublished key")
		}
		func() {
			defer e.release()
			state := tbl.state.Load()
			before := a.Stats()
			if _, err := tbl.readColumnarOverflowKeys(e.head, ^uint32(0), len(keys), state); !errors.Is(err, ErrOverflowChainCorrupt) || a.Stats() != before {
				t.Fatalf("unbounded key allocation: %v", err)
			}
			if _, err := tbl.readColumnarOverflowStripe(e.head, (4<<20)+1, state); !errors.Is(err, ErrOverflowChainCorrupt) || a.Stats() != before {
				t.Fatalf("unbounded stripe allocation: %v", err)
			}
			if _, err := tbl.readColumnarOverflowStripe(e.head, 1, state); !errors.Is(err, ErrOverflowChainCorrupt) {
				t.Fatalf("wrong chain length: %v", err)
			}
			kb := e.cachedKeyBlock.Load()
			tbl.wideCache.clear()
			if tbl.overflowDir[i].Load() != nil || e.refs.Load() != 1 || !e.payload.Valid() {
				t.Fatal("FIFO did not detach only its own slot and pin")
			}
			if n, found, ok := columnbatch.SeekKeyBlock(kb.data, len(keys), keys[43]); !ok || !found || n != 43 {
				t.Fatal("eviction invalidated key bytes")
			}
		}()
		checkOverflowReleased(t, tbl, a)
		return
	}
	t.Fatal("missing cached keys")
}

func TestOverflowLeaseLargeGather(t *testing.T) {
	const rows = 4 * columnbatch.MaxBatchRows
	tbl, want, a := overflowLeaseFixture(t, rows)
	run := fullOverflowScan(t, tbl, rows)
	run()
	before := a.Stats()
	if before.LiveBytes <= maxIdleColumnBytes {
		t.Fatalf("fixture did not exercise large gather: %+v", before)
	}
	if raceDetectorEnabled {
		run()
	} else if n := testing.AllocsPerRun(1, run); n != 0 {
		t.Fatalf("warm full scan allocated %v times", n)
	}
	// Decode the keys into caller storage, then reuse the same large
	// reader for the stripe. Verify every key during its callback.
	var keys ColumnarKeys
	var dst columnbatch.Batch
	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatal(err)
	}
	n := 0
	err := snap.ScanColumnarKeysInto(nil, &dst, &keys, func(b *columnbatch.Batch) error {
		if len(keys.Keys) != b.Rows || n+b.Rows > len(want) {
			return errors.New("bad key count")
		}
		for i, k := range keys.Keys {
			if !bytes.Equal(k, want[n+i]) {
				return errors.New("stripe fill overwrote a decoded key")
			}
		}
		n += b.Rows
		return nil
	})
	if closeErr := snap.Close(); closeErr != nil || err != nil || n != rows {
		t.Fatalf("key scan: rows=%d err=%v close=%v", n, err, closeErr)
	}
	if after := a.Stats(); after != before {
		t.Fatalf("gather turnover: before=%+v after=%+v", before, after)
	}
	checkOverflowReleased(t, tbl, a)
}
