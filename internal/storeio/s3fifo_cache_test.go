package storeio

import (
	"container/list"
	"math"
	"math/rand/v2"
	"sync"
	"testing"
)

func TestS3FIFOBasicAndKeyZero(t *testing.T) {
	c := NewS3FIFOCache(64, 4)

	// Key 0 must work cleanly.
	if _, ok := c.Get(0); ok {
		t.Fatal("unexpected hit on empty cache for key 0")
	}
	c.Insert(0, 777)
	if v, ok := c.Get(0); !ok || v != 777 {
		t.Fatalf("Get(0) = (%d,%v), want (777,true)", v, ok)
	}
	// Update existing key 0.
	if _, _, ev := c.Insert(0, 888); ev {
		t.Fatal("updating existing key must not evict")
	}
	if v, ok := c.Get(0); !ok || v != 888 {
		t.Fatalf("Get(0) after update = (%d,%v), want (888,true)", v, ok)
	}
	// Remove key 0 and reinsert.
	if v, ok := c.Remove(0); !ok || v != 888 {
		t.Fatalf("Remove(0) = (%d,%v), want (888,true)", v, ok)
	}
	if _, ok := c.Get(0); ok {
		t.Fatal("Get(0) hit after Remove")
	}

	// Fill past capacity; cache residency must stay strictly bounded.
	for i := uint64(1); i <= 500; i++ {
		c.Insert(i, uint32(i*10))
	}
	st := c.Stats()
	if st.Len > st.Cap {
		t.Fatalf("residency overflow: Len=%d > Cap=%d", st.Len, st.Cap)
	}
	if st.Evictions == 0 {
		t.Fatal("expected evictions after inserting 500 keys into cap=64")
	}

	// Ghost promotion: inserting a freshly evicted Small key promotes directly to Main.
	c2 := NewS3FIFOCache(20, 1)
	var lastEvicted uint64
	gotEv := false
	for i := uint64(1); i <= 25; i++ {
		ek, _, ev := c2.Insert(i, uint32(i))
		if ev {
			lastEvicted = ek
			gotEv = true
		}
	}
	if !gotEv {
		t.Fatal("expected eviction on c2")
	}
	c2.Insert(lastEvicted, 9999)
	st2 := c2.Stats()
	if st2.GhostHits != 1 || st2.MainLen != 1 {
		t.Fatalf("expected ghost hit promoting key %d to Main, stats=%+v", lastEvicted, st2)
	}
}

func TestS3FIFOScanResistanceVsLRUAndClock(t *testing.T) {
	// Generate a Zipfian hot trace interleaved with large one-pass sequential scans
	// exceeding cache capacity (classic DB buffer-pool scan-pollution stress test).
	const cacheCap = 1024
	const hotDomain = 4096
	const ops = 60_000

	rng := rand.New(rand.NewPCG(0x53f1f0, 0x2023))
	weights := make([]float64, hotDomain)
	var sum float64
	for i := range hotDomain {
		weights[i] = 1.0 / math.Pow(float64(i+1), 1.05)
		sum += weights[i]
	}
	cdf := make([]float64, hotDomain)
	acc := 0.0
	for i, w := range weights {
		acc += w / sum
		cdf[i] = acc
	}
	sampleZipf := func() uint64 {
		u := rng.Float64()
		lo, hi := 0, hotDomain-1
		for lo < hi {
			mid := (lo + hi) / 2
			if cdf[mid] < u {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return uint64(lo + 1)
	}

	trace := make([]uint64, ops)
	scanCursor := uint64(1_000_000)
	for i := range ops {
		// Every 5th op is a one-pass sequential scan page (never revisited).
		if i%5 == 0 {
			trace[i] = scanCursor
			scanCursor++
		} else {
			trace[i] = sampleZipf()
		}
	}

	s3 := NewS3FIFOCache(cacheCap, 1)
	for _, k := range trace {
		if _, ok := s3.Get(k); !ok {
			s3.Insert(k, uint32(k))
		}
	}
	s3Miss := s3.Stats().MissRatio()

	lruMiss := runLRUMissRatio(cacheCap, trace)
	clockMiss := runClockMissRatio(cacheCap, trace)

	t.Logf("Zipf(1.05)+20%% seq scan (cap=%d, ops=%d): S3-FIFO miss=%.4f  LRU miss=%.4f  CLOCK miss=%.4f (ghostHits=%d promos=%d smallEv=%d mainEv=%d)",
		cacheCap, ops, s3Miss, lruMiss, clockMiss,
		s3.Stats().GhostHits, s3.Stats().Promotions, s3.Stats().SmallEvicts, s3.Stats().MainEvicts)

	if s3Miss >= lruMiss {
		t.Fatalf("expected S3-FIFO miss ratio (%.4f) < LRU (%.4f) on scan-polluted Zipf trace", s3Miss, lruMiss)
	}
	if s3Miss >= clockMiss {
		t.Fatalf("expected S3-FIFO miss ratio (%.4f) < CLOCK (%.4f) on scan-polluted Zipf trace", s3Miss, clockMiss)
	}
}

func runLRUMissRatio(capacity int, trace []uint64) float64 {
	ll := list.New()
	m := make(map[uint64]*list.Element, capacity)
	misses := 0
	for _, k := range trace {
		if el, ok := m[k]; ok {
			ll.MoveToFront(el)
			continue
		}
		misses++
		if ll.Len() >= capacity {
			back := ll.Back()
			if back != nil {
				delete(m, back.Value.(uint64))
				ll.Remove(back)
			}
		}
		m[k] = ll.PushFront(k)
	}
	return float64(misses) / float64(len(trace))
}

func runClockMissRatio(capacity int, trace []uint64) float64 {
	keys := make([]uint64, capacity)
	refs := make([]bool, capacity)
	live := make([]bool, capacity)
	m := make(map[uint64]int, capacity)
	hand := 0
	misses := 0
	for _, k := range trace {
		if idx, ok := m[k]; ok {
			refs[idx] = true
			continue
		}
		misses++
		for {
			if !live[hand] {
				break
			}
			if refs[hand] {
				refs[hand] = false
				hand = (hand + 1) % capacity
				continue
			}
			delete(m, keys[hand])
			break
		}
		keys[hand] = k
		refs[hand] = false
		live[hand] = true
		m[k] = hand
		hand = (hand + 1) % capacity
	}
	return float64(misses) / float64(len(trace))
}

func TestS3FIFOZeroAllocsWarm(t *testing.T) {
	if compactInPlaceRaceEnabled() {
		t.Skip("alloc checks run without -race")
	}
	c := NewS3FIFOCache(1024, 16)
	for i := uint64(1); i <= 1024; i++ {
		c.Insert(i, uint32(i))
	}
	// Warm hit.
	if a := testing.AllocsPerRun(500, func() {
		if _, ok := c.Get(42); !ok {
			t.Fatal("expected hit")
		}
	}); a != 0 {
		t.Fatalf("Get warm allocs=%.2f, want 0", a)
	}
	// Warm Insert with eviction.
	next := uint64(2000)
	if a := testing.AllocsPerRun(500, func() {
		c.Insert(next, uint32(next))
		next++
	}); a != 0 {
		t.Fatalf("Insert/Evict warm allocs=%.2f, want 0", a)
	}
	// Warm Remove + Insert cycle.
	k := uint64(99999)
	c.Insert(k, 1)
	if a := testing.AllocsPerRun(500, func() {
		c.Remove(k)
		c.Insert(k, 2)
	}); a != 0 {
		t.Fatalf("Remove+Insert warm allocs=%.2f, want 0", a)
	}
}

func TestS3FIFOConcurrentRace(t *testing.T) {
	c := NewS3FIFOCache(512, 16)
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(id+1), 0xcafe))
			for i := range 2000 {
				k := uint64(rng.IntN(1024))
				switch i % 10 {
				case 0, 1, 2:
					c.Insert(k, uint32(i))
				case 3:
					c.Remove(k)
				default:
					c.Get(k)
				}
			}
		}(g)
	}
	wg.Wait()
	st := c.Stats()
	if st.Len > st.Cap {
		t.Fatalf("concurrent overflow: Len=%d > Cap=%d", st.Len, st.Cap)
	}
}

func BenchmarkS3FIFOGetParallel(b *testing.B) {
	// Size capacity generously above 4096 keys so hash variance across 64 shards
	// keeps all 4096 hot keys resident (100% hit rate).
	c := NewS3FIFOCache(8192, 64)
	for i := uint64(1); i <= 4096; i++ {
		c.Insert(i, uint32(i))
		// Saturate freq to 3 so hot reads do zero slot writes.
		for range 3 {
			c.GetNoStats(i)
		}
	}
	for i := uint64(1); i <= 4096; i++ {
		if _, ok := c.GetNoStats(i); !ok {
			b.Fatalf("setup evicted hot key %d", i)
		}
	}
	b.Run("GetNoStats_Hot", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			var x uint64 = 1
			for pb.Next() {
				k := (x & 4095) + 1
				if _, ok := c.GetNoStats(k); !ok {
					b.Fatalf("missing key %d", k)
				}
				x++
			}
		})
	})
	b.Run("Get_WithStats", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			var x uint64 = 1
			for pb.Next() {
				k := (x & 4095) + 1
				if _, ok := c.Get(k); !ok {
					b.Fatalf("missing key %d", k)
				}
				x++
			}
		})
	})
}

func BenchmarkS3FIFOInsertEvict(b *testing.B) {
	c := NewS3FIFOCache(4096, 64)
	for i := uint64(1); i <= 4096; i++ {
		c.Insert(i, uint32(i))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		c.Insert(uint64(10000+i), uint32(i))
	}
}
