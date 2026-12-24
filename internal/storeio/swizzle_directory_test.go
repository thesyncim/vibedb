package storeio

import (
	"errors"
	"runtime/debug"
	"sync"
	"testing"
)

type testSwizzleNode struct {
	id  uint64
	val int64
}

func swizzleRaceEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func TestSwizzleDirectoryLifecycleCoolingAndStaleHandles(t *testing.T) {
	var evicted []uint64
	dir := NewSwizzleDir[testSwizzleNode](4, 300, func(pageID uint64, _ *testSwizzleNode) {
		evicted = append(evicted, pageID)
	})

	// Zero handle must always miss.
	if p, ok := dir.Lookup(SwizzleHandle{}); ok || p != nil {
		t.Fatalf("zero handle unexpectedly hit")
	}

	h0, err := dir.Install(100, &testSwizzleNode{id: 100, val: 1}, 100)
	if err != nil {
		t.Fatal(err)
	}
	h1, err := dir.Install(101, &testSwizzleNode{id: 101, val: 2}, 100)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := dir.Install(102, &testSwizzleNode{id: 102, val: 3}, 100)
	if err != nil {
		t.Fatal(err)
	}
	if st := dir.Stats(); st.Resident != 3 || st.ResidentBytes != 300 {
		t.Fatalf("unexpected stats before cooling: %+v", st)
	}

	// Pin h0 so the clock hand skips it and cools/evicts h1 first.
	p0, ok := dir.Pin(h0)
	if !ok || p0.id != 100 {
		t.Fatalf("Pin(h0) failed")
	}
	h3, err := dir.Install(103, &testSwizzleNode{id: 103, val: 4}, 100)
	if err != nil {
		t.Fatalf("Install(h3): %v", err)
	}
	if len(evicted) != 1 || evicted[0] != 101 {
		t.Fatalf("expected page 101 evicted first, got=%v", evicted)
	}
	// Stale handle h1 must fail closed even after its slot is reused by h3!
	if p, ok := dir.Lookup(h1); ok || p != nil {
		t.Fatalf("stale handle h1 unexpectedly hit %+v", p)
	}
	if p, ok := dir.Lookup(h3); !ok || p.id != 103 {
		t.Fatalf("fresh handle h3 missed: p=%+v ok=%v", p, ok)
	}
	// Second-chance check: touching h2 after eviction keeps it hot.
	if p, ok := dir.Lookup(h2); !ok || p.id != 102 {
		t.Fatalf("h2 missed: %+v ok=%v", p, ok)
	}
	// Unpinning h0 makes it eligible again.
	dir.Unpin(h0)
	if _, ok := dir.Evict(h0); !ok {
		t.Fatalf("Evict(h0) failed after Unpin")
	}
	if p, ok := dir.Lookup(h0); ok || p != nil {
		t.Fatalf("evicted handle h0 unexpectedly hit")
	}

	// Verify ErrSwizzleBudgetPinned when every slot is pinned.
	d2 := NewSwizzleDir[testSwizzleNode](2, 200, nil)
	a, _ := d2.Install(1, &testSwizzleNode{id: 1}, 100)
	b, _ := d2.Install(2, &testSwizzleNode{id: 2}, 100)
	d2.Pin(a)
	d2.Pin(b)
	if _, err := d2.Install(3, &testSwizzleNode{id: 3}, 100); !errors.Is(err, ErrSwizzleBudgetPinned) {
		t.Fatalf("expected ErrSwizzleBudgetPinned, got %v", err)
	}
}

func TestSwizzleDirectoryConcurrentRaceAndZeroAllocs(t *testing.T) {
	dir := NewSwizzleDir[testSwizzleNode](64, 6400, nil)
	handles := make([]SwizzleHandle, 64)
	for i := range 64 {
		h, err := dir.Install(uint64(i), &testSwizzleNode{id: uint64(i), val: int64(i * 10)}, 100)
		if err != nil {
			t.Fatal(err)
		}
		handles[i] = h
	}

	// Concurrent readers + writer exercising generation-safe Lookup under -race.
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 2000 {
				h := handles[(id*7+i)%len(handles)]
				_, _ = dir.Lookup(h)
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 200 {
			_, _ = dir.Install(uint64(1000+i), &testSwizzleNode{id: uint64(1000 + i)}, 100)
		}
	}()
	wg.Wait()

	if swizzleRaceEnabled() {
		return
	}
	dHot := NewSwizzleDir[testSwizzleNode](16, 1600, nil)
	hh, _ := dHot.Install(1, &testSwizzleNode{id: 1, val: 99}, 100)
	if a := testing.AllocsPerRun(50, func() {
		p, ok := dHot.Lookup(hh)
		if !ok || p.val != 99 {
			t.Fatal("hot lookup failed")
		}
	}); a != 0 {
		t.Fatalf("hot Lookup allocs/run=%v want 0", a)
	}
}

var benchSwizzleSink int64

func BenchmarkSwizzleDirVsMap(b *testing.B) {
	const n = 4096
	dir := NewSwizzleDir[testSwizzleNode](n, uint64(n)*100, nil)
	m := make(map[uint64]*testSwizzleNode, n)
	handles := make([]SwizzleHandle, n)
	for i := range n {
		node := &testSwizzleNode{id: uint64(i), val: int64(i)}
		h, err := dir.Install(uint64(i), node, 100)
		if err != nil {
			b.Fatal(err)
		}
		handles[i] = h
		m[uint64(i)] = node
	}

	b.Run("MapLookup", func(b *testing.B) {
		var acc int64
		for i := range b.N {
			p := m[uint64(i&(n-1))]
			acc += p.val
		}
		benchSwizzleSink = acc
	})
	b.Run("SwizzleHotLookup", func(b *testing.B) {
		var acc int64
		for i := range b.N {
			p, ok := dir.Lookup(handles[i&(n-1)])
			if ok {
				acc += p.val
			}
		}
		benchSwizzleSink = acc
	})
}
