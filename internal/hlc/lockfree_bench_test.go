package hlc

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkHLCLockFree(b *testing.B) {
	b.Run("clock_peek", func(b *testing.B) {
		clk := NewClock(nil, DefaultMaxOffset)
		_ = clk.Now()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if clk.Peek().IsEmpty() {
					b.Fatal("empty")
				}
			}
		})
	})

	b.Run("clock_now", func(b *testing.B) {
		clk := NewClock(nil, DefaultMaxOffset)
		_ = clk.Now()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if clk.Now().IsEmpty() {
					b.Fatal("empty")
				}
			}
		})
	})

	b.Run("clock_update", func(b *testing.B) {
		clk := NewClock(nil, DefaultMaxOffset)
		base := clk.Now()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := clk.Update(base); err != nil {
					b.Fatal(err)
				}
			}
		})
	})

	b.Run("clock_absorb", func(b *testing.B) {
		clk := NewClock(nil, DefaultMaxOffset)
		base := clk.Now()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if clk.Absorb(base).IsEmpty() {
					b.Fatal("empty")
				}
			}
		})
	})

	tracker := NewClosedTimestampTracker()
	groups := make([]uint64, 16)
	ts := Timestamp{WallTime: time.Now().UnixNano(), Logical: 1}
	for i := range groups {
		groups[i] = uint64(i + 1)
		tracker.Advance(groups[i], ts)
	}

	b.Run("mvcc_safe_follower_read_ts", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var i uint64
			for pb.Next() {
				i++
				if tracker.SafeFollowerReadTS(groups[i&15]).IsEmpty() {
					b.Fatal("empty")
				}
			}
		})
	})

	b.Run("mvcc_safe_follower_read_hot_group", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if tracker.SafeFollowerReadTS(groups[0]).IsEmpty() {
					b.Fatal("empty")
				}
			}
		})
	})

	b.Run("mvcc_global_safe_read_ts_4", func(b *testing.B) {
		subset := groups[:4]
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if tracker.GlobalSafeReadTS(subset).IsEmpty() {
					b.Fatal("empty")
				}
			}
		})
	})

	b.Run("mvcc_advance_stale", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var i uint64
			for pb.Next() {
				i++
				tracker.Advance(groups[i&15], ts)
			}
		})
	})

	b.Run("mvcc_advance_monotonic", func(b *testing.B) {
		var counter atomic.Int64
		counter.Store(ts.WallTime)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				w := counter.Add(1)
				tracker.Advance(groups[0], Timestamp{WallTime: w})
			}
		})
	})
}

func TestHLCLockFreeZeroAllocsAndStress(t *testing.T) {
	now := time.Now().UnixNano()
	clk := NewClock(func() int64 { return now }, DefaultMaxOffset)
	base := clk.Now()

	if a := testing.AllocsPerRun(500, func() {
		_ = clk.Peek()
		_ = clk.Now()
		if _, err := clk.Update(base); err != nil {
			t.Fatal(err)
		}
		_ = clk.Absorb(base)
	}); a != 0 {
		t.Fatalf("Clock hot paths allocated %.2f", a)
	}

	tracker := NewClosedTimestampTracker()
	groups := []uint64{1, 2, 3, 4}
	ts := Timestamp{WallTime: now, Logical: 1}
	for _, g := range groups {
		tracker.Advance(g, ts)
	}
	step := int64(1)
	if a := testing.AllocsPerRun(500, func() {
		if tracker.SafeFollowerReadTS(1).IsEmpty() {
			t.Fatal("empty")
		}
		if tracker.GlobalSafeReadTS(groups).IsEmpty() {
			t.Fatal("empty")
		}
		if tracker.Advance(1, ts) {
			t.Fatal("stale advance should return false")
		}
		step++
		if !tracker.Advance(2, Timestamp{WallTime: now + step}) {
			t.Fatal("monotonic advance should return true")
		}
	}); a != 0 {
		t.Fatalf("ClosedTimestampTracker hot paths allocated %.2f", a)
	}

	// 16-goroutine monotonicity & concurrent Remove/Advance/Read stress test.
	var wg sync.WaitGroup
	var failed atomic.Bool
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var prev Timestamp
			for i := range 2000 {
				cur := clk.Now()
				if !prev.IsEmpty() && !prev.Less(cur) {
					failed.Store(true)
					t.Errorf("goroutine %d: non-monotonic Now: prev=%v cur=%v", id, prev, cur)
					return
				}
				prev = cur

				gid := uint64(i%8 + 1)
				if id%4 == 0 && i%10 == 0 {
					tracker.Remove(gid)
				} else if id%2 == 0 {
					tracker.Advance(gid, cur)
				} else {
					r1 := tracker.SafeFollowerReadTS(gid)
					_ = tracker.GlobalSafeReadTS(groups)
					_ = r1
				}
			}
		}(g)
	}
	wg.Wait()
	if failed.Load() {
		t.Fatal("concurrency invariant failed")
	}

	// Verify monotonicity of SafeFollowerReadTS across readers without Remove.
	t2 := NewClosedTimestampTracker()
	stop := make(chan struct{})
	var monWG sync.WaitGroup
	for r := range 12 {
		monWG.Add(1)
		go func(id int) {
			defer monWG.Done()
			var last Timestamp
			for {
				select {
				case <-stop:
					return
				default:
				}
				cur := t2.SafeFollowerReadTS(42)
				if cur.Less(last) {
					t.Errorf("reader %d: SafeFollowerReadTS regressed: last=%v cur=%v", id, last, cur)
					return
				}
				last = cur
			}
		}(r)
	}
	for w := range 4 {
		monWG.Add(1)
		go func(id int) {
			defer monWG.Done()
			for i := 1; i <= 5000; i++ {
				t2.Advance(42, Timestamp{WallTime: int64(i*4 + id)})
			}
		}(w)
	}
	time.Sleep(50 * time.Millisecond)
	close(stop)
	monWG.Wait()

	// Exercise epoch rollover (>4.29s), raw extreme-domain timestamps, and Remove/re-Advance.
	t3 := NewClosedTimestampTracker()
	w0 := int64(1_700_000_000_000_000_000)
	if !t3.Advance(7, Timestamp{WallTime: w0, Logical: 5}) {
		t.Fatal("initial advance failed")
	}
	if t3.Advance(7, Timestamp{WallTime: w0, Logical: 5}) {
		t.Fatal("duplicate advance should return false")
	}
	if got := t3.SafeFollowerReadTS(7); got != (Timestamp{WallTime: w0, Logical: 5}) {
		t.Fatalf("got %v", got)
	}
	w1 := w0 + int64(10*time.Second)
	if !t3.Advance(7, Timestamp{WallTime: w1, Logical: 3}) {
		t.Fatal("rollover advance failed")
	}
	if got := t3.SafeFollowerReadTS(7); got != (Timestamp{WallTime: w1, Logical: 3}) {
		t.Fatalf("after rollover got %v", got)
	}
	extreme := Timestamp{WallTime: math.MaxInt64 - 1, Logical: 2}
	if !t3.Advance(7, extreme) {
		t.Fatal("extreme advance failed")
	}
	if t3.Advance(7, extreme) {
		t.Fatal("duplicate extreme advance should return false")
	}
	if got := t3.SafeFollowerReadTS(7); got != extreme {
		t.Fatalf("after extreme got %v", got)
	}
	t3.Remove(7)
	if got := t3.SafeFollowerReadTS(7); !got.IsEmpty() {
		t.Fatalf("after remove got %v", got)
	}
	if !t3.Advance(7, Timestamp{WallTime: w0, Logical: 1}) {
		t.Fatal("re-advance after remove failed")
	}
}
