package storeio

import (
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestMVCCHorizonNoUnsafeNoGoroutines(t *testing.T) {
	data, err := os.ReadFile("mvcc_horizon_gc.go")
	if err != nil {
		t.Fatal(err)
	}
	src := string(data)
	if strings.Contains(src, `"unsafe"`) {
		t.Fatal("mvcc_horizon_gc.go must not import unsafe")
	}
	if strings.Contains(src, "go func") {
		t.Fatal("mvcc_horizon_gc.go must not spawn background goroutines")
	}
}

func TestMVCCHorizonIsolationAndInlineFold100K(t *testing.T) {
	var reg HorizonRegistry
	eventsHorizon := reg.Table(1)
	accountsHorizon := reg.Table(2)

	var eventsChain, accountsChain MVCCVersionChain
	var hBuf []uint64
	var err error

	// Seed initial rows at TS=5.
	hBuf, err = eventsChain.AppendAndFold(eventsHorizon, 5, 100, false, hBuf)
	if err != nil {
		t.Fatal(err)
	}
	hBuf, err = accountsChain.AppendAndFold(accountsHorizon, 5, 500, false, hBuf)
	if err != nil {
		t.Fatal(err)
	}

	// Pin a long-running OLAP reader on events at TS=10.
	olapTok, err := eventsHorizon.Acquire(10)
	if err != nil {
		t.Fatal(err)
	}
	defer eventsHorizon.Release(&olapTok)

	// Perform 100,000 hot updates on BOTH tables while OLAP reader stays pinned on events.
	const updates = 100_000
	for i := range updates {
		ts := uint64(11 + i)
		hBuf, err = eventsChain.AppendAndFold(eventsHorizon, ts, int64(ts*10), false, hBuf)
		if err != nil {
			t.Fatal(err)
		}
		hBuf, err = accountsChain.AppendAndFold(accountsHorizon, ts, int64(ts*20), false, hBuf)
		if err != nil {
			t.Fatal(err)
		}
	}

	// Per-table isolation: OLAP pin on events MUST NOT pin bloat on accounts.
	if got := accountsChain.Len(); got != 1 {
		t.Fatalf("accounts chain len=%d, want 1 (unpinned table)", got)
	}
	// Inline intermediate-version fold: 100,000 updates with 1 pinned reader -> 2 versions!
	if got := eventsChain.Len(); got != 2 {
		t.Fatalf("events chain len=%d, want 2 (50,000x bloat reduction)", got)
	}

	// Exact snapshot isolation preserved for both the pinned reader and latest reader.
	if v, ok := eventsChain.ReadAt(olapTok.ReadTS()); !ok || v.TS != 5 || v.Value != 100 {
		t.Fatalf("pinned events read got=(%+v,%v) want (TS=5,Value=100,true)", v, ok)
	}
	lastTS := uint64(10 + updates)
	if v, ok := eventsChain.ReadAt(lastTS); !ok || v.TS != lastTS || v.Value != int64(lastTS*10) {
		t.Fatalf("latest events read got=(%+v,%v) want TS=%d", v, ok, lastTS)
	}
	if v, ok := accountsChain.ReadAt(lastTS); !ok || v.TS != lastTS || v.Value != int64(lastTS*20) {
		t.Fatalf("latest accounts read got=(%+v,%v) want TS=%d", v, ok, lastTS)
	}

	// Releasing the OLAP reader allows the next write to fold down to 1 version.
	eventsHorizon.Release(&olapTok)
	hBuf, err = eventsChain.AppendAndFold(eventsHorizon, lastTS+1, 42, false, hBuf)
	if err != nil {
		t.Fatal(err)
	}
	if got := eventsChain.Len(); got != 1 {
		t.Fatalf("events chain after release len=%d, want 1", got)
	}
}

func TestMVCCHorizonMultipleReadersAndTombstones(t *testing.T) {
	th := NewTableHorizon(7)
	var chain MVCCVersionChain
	var hBuf []uint64
	var err error

	// Write v(10), v(20), v(30), v(40), v(50), pin readers at 15, 35, 35 (dup), 45.
	t1, _ := th.Acquire(15)
	t2, _ := th.Acquire(35)
	t3, _ := th.Acquire(35) // duplicate horizon
	t4, _ := th.Acquire(45)
	defer th.Release(&t1)
	defer th.Release(&t2)
	defer th.Release(&t3)
	defer th.Release(&t4)

	for _, ts := range []uint64{10, 12, 14, 20, 25, 30, 34, 40, 44, 50, 55, 60} {
		hBuf, err = chain.AppendAndFold(th, ts, int64(ts), false, hBuf)
		if err != nil {
			t.Fatal(err)
		}
		if got := chain.Len(); got > 4 { // 3 distinct horizons + 1 head
			t.Fatalf("at ts=%d chain len=%d exceeded distinctHorizons+1 (4)", ts, got)
		}
	}
	if v, ok := chain.ReadAt(15); !ok || v.Value != 14 {
		t.Fatalf("ReadAt(15) got=(%+v,%v) want 14", v, ok)
	}
	if v, ok := chain.ReadAt(35); !ok || v.Value != 34 {
		t.Fatalf("ReadAt(35) got=(%+v,%v) want 34", v, ok)
	}
	if v, ok := chain.ReadAt(45); !ok || v.Value != 44 {
		t.Fatalf("ReadAt(45) got=(%+v,%v) want 44", v, ok)
	}
	if v, ok := chain.ReadAt(100); !ok || v.Value != 60 {
		t.Fatalf("ReadAt(100) got=(%+v,%v) want 60", v, ok)
	}

	// Tombstone with zero active readers folds the chain completely empty.
	th.Release(&t1)
	th.Release(&t2)
	th.Release(&t3)
	th.Release(&t4)
	if _, err := chain.AppendAndFold(th, 70, 0, true, hBuf); err != nil {
		t.Fatal(err)
	}
	if got := chain.Len(); got != 0 {
		t.Fatalf("after unpinned delete len=%d, want 0", got)
	}

	// Error validation: zero and non-monotonic timestamps fail closed.
	if _, err := th.Acquire(0); err == nil {
		t.Fatal("expected error for zero Acquire timestamp")
	}
	if _, err := chain.AppendAndFold(th, 0, 1, false, hBuf); err == nil {
		t.Fatal("expected error for zero version timestamp")
	}
	if _, err := chain.AppendAndFold(th, 10, 1, false, hBuf); err != nil {
		t.Fatal(err)
	}
	if _, err := chain.AppendAndFold(th, 10, 2, false, hBuf); err == nil {
		t.Fatal("expected error for duplicate/non-monotonic timestamp")
	}
}

func TestMVCCHorizonConcurrentOverflowAndRace(t *testing.T) {
	th := NewTableHorizon(99)
	var chain MVCCVersionChain
	var hBuf []uint64
	hBuf, _ = chain.AppendAndFold(th, 1, 1, false, hBuf)

	// Hold > HorizonMaxSlots concurrent readers to verify overflow path under -race.
	const numReaders = HorizonMaxSlots + 16
	tokens := make([]HorizonToken, numReaders)
	for i := range numReaders {
		tok, err := th.Acquire(uint64(2 + i))
		if err != nil {
			t.Fatal(err)
		}
		tokens[i] = tok
	}
	if got := th.ActiveReaders(); got != numReaders {
		t.Fatalf("ActiveReaders=%d want %d", got, numReaders)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var localBuf []uint64
		for i := 0; !stop.Load(); i++ {
			ts := uint64(1000 + i)
			localBuf, _ = chain.AppendAndFold(th, ts, int64(ts), false, localBuf)
			if i == 200 {
				break
			}
		}
	}()
	for i := range numReaders {
		v, ok := chain.ReadAt(tokens[i].ReadTS())
		if !ok || v.TS != 1 {
			t.Fatalf("reader %d lost snapshot: got=(%+v,%v)", i, v, ok)
		}
	}
	stop.Store(true)
	wg.Wait()
	for i := range numReaders {
		th.Release(&tokens[i])
	}
	if got := th.ActiveReaders(); got != 0 {
		t.Fatalf("ActiveReaders after release=%d want 0", got)
	}
}

func TestMVCCHorizonZeroAllocsWarm(t *testing.T) {
	th := NewTableHorizon(3)
	var chain MVCCVersionChain
	hBuf := make([]uint64, 0, HorizonMaxSlots)
	hBuf, _ = chain.AppendAndFold(th, 1, 10, false, hBuf)

	tok, _ := th.Acquire(5)
	defer th.Release(&tok)

	ts := uint64(10)
	hBuf, _ = chain.AppendAndFold(th, ts, 20, false, hBuf)
	allocs := testing.AllocsPerRun(1000, func() {
		ts++
		hBuf, _ = chain.AppendAndFold(th, ts, int64(ts), false, hBuf)
	})
	if allocs != 0 {
		t.Fatalf("AppendAndFold warm allocs=%.2f, want 0.00", allocs)
	}

	acqAllocs := testing.AllocsPerRun(1000, func() {
		rt, _ := th.Acquire(ts)
		th.Release(&rt)
	})
	if acqAllocs != 0 {
		t.Fatalf("Acquire/Release warm allocs=%.2f, want 0.00", acqAllocs)
	}
}

func BenchmarkMVCCHorizonInlineFold(b *testing.B) {
	th := NewTableHorizon(1)
	var chain MVCCVersionChain
	hBuf := make([]uint64, 0, HorizonMaxSlots)
	hBuf, _ = chain.AppendAndFold(th, 1, 1, false, hBuf)

	b.Run("AppendAndFold_1PinnedReader", func(b *testing.B) {
		tok, _ := th.Acquire(5)
		defer th.Release(&tok)
		ts := uint64(10)
		b.ReportAllocs()
		for range b.N {
			ts++
			hBuf, _ = chain.AppendAndFold(th, ts, int64(ts), false, hBuf)
		}
	})
	b.Run("AcquireRelease_LockFree", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			tok, _ := th.Acquire(10)
			th.Release(&tok)
		}
	})
}
