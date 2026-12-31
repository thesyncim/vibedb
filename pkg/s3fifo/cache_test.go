package s3fifo

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestByteBudgetNeverExceeded(t *testing.T) {
	const budget = int64(numShards * 4096) // 256 KiB total, 4 KiB per shard
	var evicted atomic.Int64
	c := New[string, int](budget, func(_ string, _ int) {
		evicted.Add(1)
	})

	for i := range 5000 {
		k := fmt.Sprintf("k-%d", i)
		h := uint64(i)
		if !c.Put(h, k, i, 256, func(cand string) bool { return cand == k }) {
			t.Fatalf("Put(%s) unexpectedly rejected", k)
		}
	}
	if got := c.Bytes(); got > c.MaxBytes() {
		t.Fatalf("Bytes() = %d > MaxBytes() = %d", got, c.MaxBytes())
	}
	if evicted.Load() == 0 {
		t.Fatal("expected evictions under budget pressure")
	}
	// Oversized single entry must be rejected without wiping shard.
	before := c.Len()
	if c.Put(123456, "huge", 1, c.MaxEntryBytes()+1, func(cand string) bool { return cand == "huge" }) {
		t.Fatal("oversized entry should be rejected")
	}
	if c.Len() != before {
		t.Fatalf("oversized Put changed Len from %d to %d", before, c.Len())
	}
}

func TestScanResistanceAndGhostPromotion(t *testing.T) {
	const budget = int64(numShards * 4096) // 4 KiB per shard
	c := New[uint64, uint64](budget, nil)

	// Insert 100 hot keys and hit them immediately so they promote from Small to Main.
	for i := uint64(1); i <= 100; i++ {
		h := i * 11400714819323198485
		c.Put(h, i, i*10, 256, func(cand uint64) bool { return cand == i })
		for range 3 {
			if _, ok := c.Get(h, func(cand uint64) bool { return cand == i }); !ok {
				t.Fatalf("hot key %d missing during warmup", i)
			}
		}
	}

	// Flood with 10,000 one-shot scan keys.
	for i := uint64(10000); i < 20000; i++ {
		h := i * 11400714819323198485
		c.Put(h, i, i, 256, func(cand uint64) bool { return cand == i })
	}

	// Nearly all hot keys in Main must survive the one-shot scan.
	survived := 0
	for i := uint64(1); i <= 100; i++ {
		h := i * 11400714819323198485
		if v, ok := c.Get(h, func(cand uint64) bool { return cand == i }); ok && v == i*10 {
			survived++
		}
	}
	if survived < 90 {
		t.Fatalf("scan resistance: only %d/100 hot keys survived", survived)
	}

	// Ghost promotion: force a key out of Small without hitting it, then re-insert.
	const shardTarget = uint64(0xdeadbeef)
	sh := c.shardFor(shardTarget)
	var sameShard []uint64
	for k := uint64(1); len(sameShard) < 40; k++ {
		if c.shardFor(k) == sh {
			sameShard = append(sameShard, k)
		}
	}
	probe := sameShard[0]
	c.Put(probe, probe, 42, 256, func(cand uint64) bool { return cand == probe })
	// Evict probe from Small once shard exceeds maxBytes (16 * 256 = 4096).
	for _, k := range sameShard[1:20] {
		c.Put(k, k, k, 256, func(cand uint64) bool { return cand == k })
	}
	if _, ok := c.Get(probe, func(cand uint64) bool { return cand == probe }); ok {
		t.Fatal("expected cold probe to be evicted from Small")
	}
	// Re-insert probe: ghost hit must place it straight into Main.
	c.Put(probe, probe, 99, 256, func(cand uint64) bool { return cand == probe })
	sh.mu.RLock()
	e := sh.lookupLocked(probe, func(cand uint64) bool { return cand == probe })
	inMain := e != nil && e.inMain
	sh.mu.RUnlock()
	if !inMain {
		t.Fatal("expected ghost-promoted key to enter Main directly")
	}
}

func TestHashCollisionCorrectness(t *testing.T) {
	c := New[string, int](numShards*4096, nil)
	const sameHash uint64 = 777
	keys := []string{"alpha", "beta", "gamma", "delta"}
	for i, k := range keys {
		c.Put(sameHash, k, i+1, 64, func(cand string) bool { return cand == k })
	}
	for i, k := range keys {
		v, ok := c.Get(sameHash, func(cand string) bool { return cand == k })
		if !ok || v != i+1 {
			t.Fatalf("Get(%s) = (%d, %v), want (%d, true)", k, v, ok, i+1)
		}
	}
	if !c.Delete(sameHash, func(cand string) bool { return cand == "beta" }) {
		t.Fatal("Delete(beta) failed")
	}
	if _, ok := c.Get(sameHash, func(cand string) bool { return cand == "beta" }); ok {
		t.Fatal("beta still present after Delete")
	}
	if v, ok := c.Get(sameHash, func(cand string) bool { return cand == "gamma" }); !ok || v != 3 {
		t.Fatalf("gamma corrupted after deleting beta: (%d, %v)", v, ok)
	}
}

func TestOnEvictRunsOutsideLock(t *testing.T) {
	var c *Cache[string, int]
	var callbacks atomic.Int64
	c = New[string, int](numShards*4096, func(_ string, _ int) {
		callbacks.Add(1)
		// Calling back into c.Bytes()/c.Len() would deadlock if shard lock were held.
		_ = c.Bytes()
		_ = c.Len()
	})
	for i := range 2000 {
		k := fmt.Sprintf("ev-%d", i)
		c.Put(uint64(i), k, i, 512, func(cand string) bool { return cand == k })
	}
	c.Delete(1999, func(cand string) bool { return cand == "ev-1999" })
	c.Purge(func(_ string, v int) bool { return v%2 == 0 })
	c.Clear()
	if callbacks.Load() == 0 {
		t.Fatal("expected onEvict callbacks")
	}
}

func TestGetZeroAllocs(t *testing.T) {
	c := New[string, int](numShards*4096, nil)
	key := "hot-key"
	c.Put(42, key, 123, 64, func(cand string) bool { return cand == key })
	eq := func(cand string) bool { return cand == key }
	if v, ok := c.Get(42, eq); !ok || v != 123 {
		t.Fatalf("Get = (%d, %v)", v, ok)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		_, _ = c.Get(42, eq)
	}); allocs != 0 {
		t.Fatalf("Get allocs/op = %.2f, want 0", allocs)
	}
}

func TestConcurrentStress(t *testing.T) {
	c := New[uint64, uint64](numShards*8192, nil)
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			for i := uint64(0); i < 2000; i++ {
				k := (id*131 + i) % 512
				h := k * 0x9e3779b97f4a7c15
				eq := func(cand uint64) bool { return cand == k }
				switch i & 7 {
				case 0:
					c.Put(h, k, i, 128, eq)
				case 1:
					c.GetOrInsert(h, eq, func() (uint64, uint64, int64) { return k, i, 128 })
				case 2:
					c.UpdateSize(h, eq, 192)
				case 3:
					if i%32 == 0 {
						c.Delete(h, eq)
					} else {
						c.Get(h, eq)
					}
				default:
					c.Get(h, eq)
				}
			}
		}(uint64(g))
	}
	wg.Wait()
	if got := c.Bytes(); got > c.MaxBytes() {
		t.Fatalf("Bytes() = %d > MaxBytes() = %d after concurrent stress", got, c.MaxBytes())
	}
}

func TestNoPrematureEvictionUnderBudget(t *testing.T) {
	var evicted atomic.Int64
	const shardBudget = int64(4096)
	c := New[uint64, uint64](numShards*shardBudget, func(_ uint64, _ uint64) {
		evicted.Add(1)
	})
	sh := c.shardFor(1)
	var keys []uint64
	for k := uint64(1); len(keys) < 13; k++ {
		if c.shardFor(k) == sh {
			keys = append(keys, k)
		}
	}
	// 13 * 256 = 3328 <= 85% of 4096 (even though >> 10% smallMaxBytes).
	for _, k := range keys {
		if !c.Put(k, k, k*3, 256, func(cand uint64) bool { return cand == k }) {
			t.Fatalf("Put(%d) rejected", k)
		}
	}
	if got := evicted.Load(); got != 0 {
		t.Fatalf("evicted %d entries while under shard budget (3328/%d)", got, shardBudget)
	}
	for _, k := range keys {
		if v, ok := c.Get(k, func(cand uint64) bool { return cand == k }); !ok || v != k*3 {
			t.Fatalf("Get(%d) = (%d, %v), want (%d, true)", k, v, ok, k*3)
		}
	}
}
