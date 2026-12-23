package storeio

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestOLCFrameBasicAndReadGuard(t *testing.T) {
	tbl := NewOLCFrameTable(32)

	// Key 0 works cleanly.
	if _, ok := tbl.BeginRead(0); ok {
		t.Fatal("unexpected hit on empty table for page 0")
	}
	tbl.Insert(0, 100, 100*7+3)
	g, ok := tbl.BeginRead(0)
	if !ok {
		t.Fatal("expected hit for page 0")
	}
	if v, tg, valid := tbl.ReadVal(g); !valid || v != 100 || tg != 703 {
		t.Fatalf("ReadVal(0) = (%d,%d,%v), want (100,703,true)", v, tg, valid)
	}

	// Concurrent Write invalidates the previously captured ReadGuard.
	if !tbl.Write(0, 200, 200*7+3) {
		t.Fatal("expected Write(0) to succeed")
	}
	if _, _, valid := tbl.ReadVal(g); valid {
		t.Fatal("expected stale ReadGuard to fail validation after Write")
	}
	if v, tg, found := tbl.Read(0); !found || v != 200 || tg != 1403 {
		t.Fatalf("Read(0) = (%d,%d,%v), want (200,1403,true)", v, tg, found)
	}

	// Remove invalidates guard and removes page.
	g2, ok := tbl.BeginRead(0)
	if !ok {
		t.Fatal("expected BeginRead(0)")
	}
	if !tbl.Remove(0) {
		t.Fatal("expected Remove(0) true")
	}
	if _, _, valid := tbl.ReadVal(g2); valid {
		t.Fatal("expected stale ReadGuard invalidated after Remove")
	}
	if _, _, found := tbl.Read(0); found {
		t.Fatal("expected page 0 absent after Remove")
	}
}

func TestOLCFrameCoolingAndReheat(t *testing.T) {
	tbl := NewOLCFrameTable(16)
	for i := uint64(1); i <= 16; i++ {
		tbl.Insert(i, i*10, i*70+3)
	}
	// Trigger cooling sweep until page 1 enters Cooling.
	if tbl.CoolStep() != 1 {
		t.Fatal("expected CoolStep to cool one page")
	}
	st := tbl.Stats()
	if st.CoolingLen == 0 {
		t.Fatalf("expected CoolingLen > 0, stats=%+v", st)
	}

	// Find the cooled page and re-heat it with BeginRead.
	var cooled uint64
	for i := uint64(1); i <= 16; i++ {
		if idx, ok := tbl.tableLookupLocked(i); ok && tbl.frames[idx].state.Load() == olcStateCooling {
			cooled = i
			break
		}
	}
	if cooled == 0 {
		t.Fatal("expected at least one page in cooling state")
	}
	if _, ok := tbl.BeginRead(cooled); !ok {
		t.Fatalf("expected hit on cooled page %d", cooled)
	}
	stAfter := tbl.Stats()
	if stAfter.Reheats == 0 {
		t.Fatalf("expected Reheats > 0 after hitting cooling page, stats=%+v", stAfter)
	}

	// Inserting a new page must skip the re-heated page and evict another cooled page.
	ek, ev := tbl.Insert(100, 1000, 7003)
	if !ev {
		t.Fatal("expected eviction on insert into full table")
	}
	if ek == cooled {
		t.Fatalf("re-heated page %d must not be evicted immediately", cooled)
	}
	if _, _, found := tbl.Read(cooled); !found {
		t.Fatalf("re-heated page %d should remain resident", cooled)
	}
}

func TestOLCFrameZeroAllocsWarm(t *testing.T) {
	if vjwRaceEnabled() {
		t.Skip("alloc checks run without -race")
	}
	tbl := NewOLCFrameTable(256)
	for i := uint64(1); i <= 256; i++ {
		tbl.Insert(i, i, i*7+3)
	}
	if a := testing.AllocsPerRun(500, func() {
		g, ok := tbl.BeginRead(42)
		if !ok {
			t.Fatal("missing key 42")
		}
		if _, _, valid := tbl.ReadVal(g); !valid {
			t.Fatal("invalid guard")
		}
	}); a != 0 {
		t.Fatalf("BeginRead+ReadVal warm allocs=%.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(500, func() {
		if _, _, ok := tbl.Read(42); !ok {
			t.Fatal("missing key 42")
		}
	}); a != 0 {
		t.Fatalf("Read warm allocs=%.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(500, func() {
		if !tbl.Write(42, 99, 99*7+3) {
			t.Fatal("write failed")
		}
	}); a != 0 {
		t.Fatalf("Write warm allocs=%.2f, want 0", a)
	}
	next := uint64(1000)
	if a := testing.AllocsPerRun(500, func() {
		tbl.Insert(next, next, next*7+3)
		next++
	}); a != 0 {
		t.Fatalf("Insert/Evict warm allocs=%.2f, want 0", a)
	}
}

func TestOLCFrameConcurrentRaceStress(t *testing.T) {
	tbl := NewOLCFrameTable(64)
	for i := uint64(1); i <= 64; i++ {
		tbl.Insert(i, i, i*7+3)
	}
	var torn atomic.Int64
	var wg sync.WaitGroup
	for w := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 2500 {
				k := uint64((id*131+i)&127) + 1
				switch (id + i) & 7 {
				case 0:
					v := uint64(id*10000 + i)
					tbl.Insert(k, v, v*7+3)
				case 1:
					v := uint64(id*20000 + i)
					tbl.Write(k, v, v*7+3)
				case 2:
					if i%4 == 0 {
						tbl.Remove(k)
					} else {
						tbl.CoolStep()
					}
				default:
					if v, tg, found := tbl.Read(k); found {
						if tg != v*7+3 {
							torn.Add(1)
						}
					}
				}
			}
		}(w)
	}
	wg.Wait()
	if torn.Load() != 0 {
		t.Fatalf("observed %d torn reads", torn.Load())
	}
	st := tbl.Stats()
	if st.Len > st.Cap {
		t.Fatalf("residency overflow: Len=%d > Cap=%d", st.Len, st.Cap)
	}
}

type mutexBufferPool struct {
	mu   sync.RWMutex
	data map[uint64][2]uint64
}

func BenchmarkOLCFrameReadParallel(b *testing.B) {
	const capPages = 1024
	tbl := NewOLCFrameTable(capPages)
	for i := uint64(1); i <= capPages; i++ {
		tbl.Insert(i, i, i*7+3)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var x uint64
		for pb.Next() {
			k := (x & (capPages - 1)) + 1
			_, _, _ = tbl.Read(k)
			x++
		}
	})
}

func BenchmarkMutexPoolReadParallel(b *testing.B) {
	const capPages = 1024
	p := &mutexBufferPool{data: make(map[uint64][2]uint64, capPages)}
	for i := uint64(1); i <= capPages; i++ {
		p.data[i] = [2]uint64{i, i*7 + 3}
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var x uint64
		for pb.Next() {
			k := (x & (capPages - 1)) + 1
			p.mu.RLock()
			_ = p.data[k]
			p.mu.RUnlock()
			x++
		}
	})
}

func BenchmarkOLCFrameMixedParallel(b *testing.B) {
	const capPages = 1024
	tbl := NewOLCFrameTable(capPages)
	for i := uint64(1); i <= capPages; i++ {
		tbl.Insert(i, i, i*7+3)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var x uint64
		for pb.Next() {
			k := (x & (capPages - 1)) + 1
			if x&31 == 0 {
				v := x + 1
				tbl.Write(k, v, v*7+3)
			} else {
				_, _, _ = tbl.Read(k)
			}
			x++
		}
	})
}

func BenchmarkMutexPoolMixedParallel(b *testing.B) {
	const capPages = 1024
	p := &mutexBufferPool{data: make(map[uint64][2]uint64, capPages)}
	for i := uint64(1); i <= capPages; i++ {
		p.data[i] = [2]uint64{i, i*7 + 3}
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var x uint64
		for pb.Next() {
			k := (x & (capPages - 1)) + 1
			if x&31 == 0 {
				v := x + 1
				p.mu.Lock()
				p.data[k] = [2]uint64{v, v*7 + 3}
				p.mu.Unlock()
			} else {
				p.mu.RLock()
				_ = p.data[k]
				p.mu.RUnlock()
			}
			x++
		}
	})
}
