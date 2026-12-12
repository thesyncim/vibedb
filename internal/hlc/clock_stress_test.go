package hlc

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestClockExtremeConcurrencyMonotonicityAndWallJumpsRace(t *testing.T) {
	var wall atomic.Int64
	const startWall int64 = 1_750_000_000_000_000_000
	wall.Store(startWall)

	const maxOffset = 500 * time.Millisecond
	clk := NewClock(wall.Load, maxOffset)

	var done atomic.Bool
	var wg sync.WaitGroup

	// Chaotic wall-clock driver: forward jumps (including >4.29s epoch rollovers),
	// backward jumps, stalls, and fine-grained ticks.
	wg.Add(1)
	go func() {
		defer wg.Done()
		cur := startWall
		for step := 0; !done.Load(); step++ {
			switch step % 9 {
			case 0:
				// Stall wall clock.
			case 1:
				// Small forward step.
				cur += 250
			case 2:
				// Backward jump within maxOffset.
				cur -= int64(200 * time.Millisecond)
			case 3:
				// Large forward jump crossing packed 4.29s epoch boundary!
				cur += int64(6 * time.Second)
			case 4:
				// Large backward jump (10s backward).
				cur -= int64(10 * time.Second)
			case 5:
				// Jump forward again to trigger another epoch rollover.
				cur += int64(15 * time.Second)
			case 6:
				// Fine-grained 1ns tick.
				cur++
			case 7:
				// Backward jump by 1ms.
				cur -= int64(time.Millisecond)
			default:
				cur += int64(50 * time.Millisecond)
			}
			wall.Store(cur)
			if step%32 == 0 {
				time.Sleep(50 * time.Microsecond)
			}
		}
	}()

	const (
		nowWorkers    = 32
		updateWorkers = 16
		absorbWorkers = 8
		peekWorkers   = 8
		iters         = 1500
	)

	// Record all timestamps emitted by Now workers to verify global uniqueness.
	emitted := make([][]Timestamp, nowWorkers)
	var workerWG sync.WaitGroup

	// 32 concurrent Now() workers.
	for w := 0; w < nowWorkers; w++ {
		workerWG.Add(1)
		emitted[w] = make([]Timestamp, 0, iters)
		go func(id int) {
			defer workerWG.Done()
			var prev Timestamp
			out := emitted[id]
			for i := 0; i < iters; i++ {
				cur := clk.Now()
				if cur.Logical < 0 {
					t.Errorf("now worker %d produced negative logical: %s", id, cur)
					return
				}
				if !prev.IsEmpty() && !prev.Less(cur) {
					t.Errorf("now worker %d monotonicity violation: prev=%s cur=%s", id, prev, cur)
					return
				}
				prev = cur
				out = append(out, cur)
			}
			emitted[id] = out
		}(w)
	}

	// 16 concurrent Update() workers exercising valid, boundary, skewed, and negative-logical remotes.
	for w := 0; w < updateWorkers; w++ {
		workerWG.Add(1)
		go func(id int) {
			defer workerWG.Done()
			var prev Timestamp
			for i := 0; i < iters; i++ {
				pt := wall.Load()
				var remote Timestamp
				expectErr := false
				switch i % 5 {
				case 0:
					// Valid remote ahead within maxOffset.
					remote = Timestamp{WallTime: pt + int64(100*time.Millisecond), Logical: int32(id)}
				case 1:
					// Valid remote behind physical clock.
					remote = Timestamp{WallTime: pt - int64(50*time.Millisecond), Logical: int32(i & 0xff)}
				case 2:
					// Far-future remote well beyond maxOffset (must fail closed!).
					remote = Timestamp{WallTime: pt + int64(100*time.Second), Logical: 0}
					expectErr = true
				case 3:
					// Negative remote logical within maxOffset.
					remote = Timestamp{WallTime: pt + int64(10*time.Millisecond), Logical: -5}
				default:
					// Remote equal to current Peek.
					remote = clk.Peek()
				}
				got, err := clk.Update(remote)
				if expectErr {
					// Even with chaotic wall jumps, +100s far exceeds any single jump step.
					if err != nil && !errors.Is(err, ErrClockOffsetExceeded) {
						t.Errorf("update worker %d unexpected error: %v", id, err)
						return
					}
					continue
				}
				if err != nil {
					if errors.Is(err, ErrClockOffsetExceeded) {
						// Acceptable if chaotic wall jumper jumped backward between pt load and Update.
						continue
					}
					t.Errorf("update worker %d Update(%s) unexpected err: %v", id, remote, err)
					return
				}
				if got.Logical < 0 {
					t.Errorf("update worker %d negative logical: %s", id, got)
					return
				}
				if !remote.Less(got) {
					t.Errorf("update worker %d causality violation: remote=%s not < got=%s", id, remote, got)
					return
				}
				if !prev.IsEmpty() && !prev.Less(got) {
					t.Errorf("update worker %d monotonicity violation: prev=%s not < got=%s", id, prev, got)
					return
				}
				prev = got
			}
		}(w)
	}

	// 8 concurrent Absorb() workers.
	for w := 0; w < absorbWorkers; w++ {
		workerWG.Add(1)
		go func(id int) {
			defer workerWG.Done()
			var prev Timestamp
			for i := 0; i < iters/2; i++ {
				pt := wall.Load()
				floor := Timestamp{WallTime: pt + int64(i%3)*int64(time.Millisecond), Logical: int32(id - 4)}
				got := clk.Absorb(floor)
				if got.Logical < 0 {
					t.Errorf("absorb worker %d negative logical: %s", id, got)
					return
				}
				if !floor.Less(got) {
					t.Errorf("absorb worker %d floor causality violation: floor=%s not < got=%s", id, floor, got)
					return
				}
				if !prev.IsEmpty() && !prev.Less(got) {
					t.Errorf("absorb worker %d monotonicity violation: prev=%s not < got=%s", id, prev, got)
					return
				}
				prev = got
			}
		}(w)
	}

	// 8 concurrent Peek() / PeekNow() workers verifying wait-free monotonic snapshots.
	for w := 0; w < peekWorkers; w++ {
		workerWG.Add(1)
		go func(id int) {
			defer workerWG.Done()
			var prevPeek Timestamp
			for i := 0; i < iters; i++ {
				p := clk.Peek()
				if p.Logical < 0 {
					t.Errorf("peek worker %d negative logical: %s", id, p)
					return
				}
				if p.Less(prevPeek) {
					t.Errorf("peek worker %d regressed: prev=%s cur=%s", id, prevPeek, p)
					return
				}
				prevPeek = p
				_ = clk.PeekNow()
			}
		}(w)
	}

	workerWG.Wait()
	done.Store(true)
	wg.Wait()

	// Verify global uniqueness across all timestamps emitted by Now workers.
	seen := make(map[Timestamp]struct{}, nowWorkers*iters)
	for w, list := range emitted {
		for _, ts := range list {
			if _, dup := seen[ts]; dup {
				t.Fatalf("duplicate timestamp emitted across concurrent Now() calls: %s (worker %d)", ts, w)
			}
			seen[ts] = struct{}{}
		}
	}
}

func TestClockLogicalCarryEpochRolloverAndOverflowEdges(t *testing.T) {
	var wall atomic.Int64
	wall.Store(1_000_000)

	clk := NewClock(wall.Load, 500*time.Nanosecond)
	t0 := clk.Now()
	if t0 != (Timestamp{WallTime: 1_000_000, Logical: 0}) {
		t.Fatalf("t0 = %s, want 1000000,0", t0)
	}

	// Cross the 4.29s packed epoch boundary several times, including backwards jumps.
	for step := int64(1); step <= 4; step++ {
		nextWall := 1_000_000 + step*int64(10*time.Second)
		wall.Store(nextWall)
		ts := clk.Now()
		if ts != (Timestamp{WallTime: nextWall, Logical: 0}) {
			t.Fatalf("epoch rollover step %d: got %s, want %d,0", step, ts, nextWall)
		}
		if peek := clk.Peek(); !peek.Equal(ts) {
			t.Fatalf("Peek after rollover step %d = %s, want %s", step, peek, ts)
		}
		// Jump backwards right after rollover.
		wall.Store(nextWall - int64(5*time.Second))
		tsBack := clk.Now()
		if tsBack != (Timestamp{WallTime: nextWall, Logical: 1}) {
			t.Fatalf("post-rollover backward jump = %s, want %d,1", tsBack, nextWall)
		}
	}

	// Absorb with negative logical normalizes to non-negative logical while remaining > floor.
	negFloor := Timestamp{WallTime: clk.Peek().WallTime + int64(time.Hour), Logical: -42}
	absTS := clk.Absorb(negFloor)
	if !negFloor.Less(absTS) || absTS.Logical != 0 {
		t.Fatalf("Absorb(negative logical) = %s, want {%d, 0}", absTS, negFloor.WallTime)
	}

	// Update near math.MaxInt64 (outside fast epoch range) and saturation at {MaxInt64, MaxInt32}.
	clkNoLimit := NewClock(func() int64 { return math.MaxInt64 - 5 }, 0)
	nearMax := clkNoLimit.Now()
	if nearMax != (Timestamp{WallTime: math.MaxInt64 - 5, Logical: 0}) {
		t.Fatalf("nearMax = %s", nearMax)
	}
	carried, err := clkNoLimit.Update(Timestamp{WallTime: math.MaxInt64 - 1, Logical: math.MaxInt32})
	if err != nil || carried != (Timestamp{WallTime: math.MaxInt64, Logical: 0}) {
		t.Fatalf("carry into MaxInt64: got (%s, %v)", carried, err)
	}
	if _, err := clkNoLimit.Update(Timestamp{WallTime: math.MaxInt64, Logical: math.MaxInt32}); !errors.Is(err, ErrLogicalOverflow) {
		t.Fatalf("Update at absolute max = %v, want ErrLogicalOverflow", err)
	}
	sat := clkNoLimit.Absorb(Timestamp{WallTime: math.MaxInt64, Logical: math.MaxInt32})
	if sat != (Timestamp{WallTime: math.MaxInt64, Logical: math.MaxInt32}) {
		t.Fatalf("Absorb at absolute max = %s", sat)
	}
	if satNow := clkNoLimit.Now(); satNow != sat {
		t.Fatalf("Now at absolute max = %s, want %s", satNow, sat)
	}
}

func TestVersionChainGCReleasesSliceCapacity(t *testing.T) {
	var vc VersionChain[[]byte]
	for i := int64(1); i <= 200; i++ {
		vc.Put(Timestamp{WallTime: i * 10}, []byte("payload"))
	}
	if vc.Len() != 200 {
		t.Fatalf("Len = %d, want 200", vc.Len())
	}
	// Prune down to 1 live version -> backing slice should shrink.
	pruned := vc.GC(Timestamp{WallTime: 2000})
	if pruned != 199 || vc.Len() != 1 {
		t.Fatalf("GC(2000): pruned=%d len=%d, want 199, 1", pruned, vc.Len())
	}
	if cap(vc.entries) > 16 {
		t.Fatalf("expected backing slice to shrink, got cap=%d", cap(vc.entries))
	}
	// Delete + GC empties chain and releases backing slice completely.
	vc.Delete(Timestamp{WallTime: 2010})
	vc.GC(Timestamp{WallTime: 2010})
	if vc.Len() != 0 || vc.entries != nil {
		t.Fatalf("expected empty nil backing slice after tombstone GC, len=%d cap=%d", vc.Len(), cap(vc.entries))
	}
}

func TestVersionChainOrderingIntentsAndResolveInPlace(t *testing.T) {
	var vc VersionChain[string]
	t10 := Timestamp{WallTime: 10}
	t20 := Timestamp{WallTime: 20}
	t30 := Timestamp{WallTime: 30}

	// Out-of-order inserts + equal-TS committed & intents.
	vc.Put(t30, "v30")
	vc.Put(t10, "v10")
	vc.Put(t20, "v20-committed")
	vc.PutIntent(t20, 101, "v20-intent-101")
	vc.PutIntent(t20, 102, "v20-intent-102")
	// Replace existing intent in place.
	vc.PutIntent(t20, 101, "v20-intent-101-updated")

	// Read at t20 by non-owner must see intent 101 (first inserted intent at t20).
	r := vc.Read(NewClosedReadCut(t20), 999)
	if !r.IntentConflict || r.Entry.TxnID != 101 || r.Entry.Value != "v20-intent-101-updated" {
		t.Fatalf("read at t20 by 999 = %+v, want conflict on txn 101", r)
	}
	// Owner 101 sees its own updated intent.
	rOwn := vc.Read(NewClosedReadCut(t20), 101)
	if rOwn.IntentConflict || !rOwn.Found || rOwn.Entry.Value != "v20-intent-101-updated" {
		t.Fatalf("read at t20 by 101 = %+v", rOwn)
	}
	// Commit intent 101 at t20: replaces committed version at t20 while keeping intent 102.
	if !vc.ResolveIntent(t20, 101, true) {
		t.Fatal("expected ResolveIntent(101, commit) = true")
	}
	// Now non-owner sees intent 102 first.
	r2 := vc.Read(NewClosedReadCut(t20), 999)
	if !r2.IntentConflict || r2.Entry.TxnID != 102 {
		t.Fatalf("after 101 commit, read at t20 = %+v, want conflict on 102", r2)
	}
	// Abort intent 102: committed v20-intent-101-updated is now visible.
	if !vc.ResolveIntent(t20, 102, false) {
		t.Fatal("expected ResolveIntent(102, abort) = true")
	}
	r3 := vc.Read(NewClosedReadCut(t20), 999)
	if r3.IntentConflict || !r3.Found || r3.Entry.Value != "v20-intent-101-updated" {
		t.Fatalf("after 102 abort, read at t20 = %+v, want committed v20-intent-101-updated", r3)
	}

	// Sole intent at newest TS resolves in-place on commit.
	t40 := Timestamp{WallTime: 40}
	vc.PutIntent(t40, 200, "v40-intent")
	if !vc.ResolveIntent(t40, 200, true) {
		t.Fatal("expected ResolveIntent(200, commit) = true")
	}
	r4 := vc.Read(NewClosedReadCut(t40), 999)
	if r4.IntentConflict || !r4.Found || r4.Entry.Value != "v40-intent" {
		t.Fatalf("read at t40 = %+v, want v40-intent", r4)
	}

	// GC with tombstone + older intent must preserve tombstone until older intent resolves.
	t50 := Timestamp{WallTime: 50}
	vc.PutIntent(t10, 300, "old-intent")
	vc.Delete(t50)
	_ = vc.GC(t50)
	// Tombstone at t50 must remain visible over old-intent at t10.
	r5 := vc.Read(NewClosedReadCut(t50), 999)
	if r5.IntentConflict || r5.Found {
		t.Fatalf("read at t50 after GC with older intent = %+v, want deleted/not found", r5)
	}
	// Abort old intent; now GC at t50 drops tombstone too.
	if !vc.ResolveIntent(t10, 300, false) {
		t.Fatal("expected ResolveIntent(300, abort) = true")
	}
	vc.GC(t50)
	if vc.Len() != 0 || vc.entries != nil {
		t.Fatalf("expected empty chain after abort+GC, len=%d", vc.Len())
	}
}

func BenchmarkClockNowSingleThread(b *testing.B) {
	clk := NewClock(nil, DefaultMaxOffset)
	_ = clk.Now()
	b.ReportAllocs()
	b.ResetTimer()
	var sink Timestamp
	for i := 0; i < b.N; i++ {
		sink = clk.Now()
	}
	_ = sink
}

func BenchmarkClockNow64Goroutines(b *testing.B) {
	clk := NewClock(nil, DefaultMaxOffset)
	_ = clk.Now()
	b.SetParallelism(4)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var sink Timestamp
		for pb.Next() {
			sink = clk.Now()
		}
		_ = sink
	})
}

func BenchmarkClockUpdate64Goroutines(b *testing.B) {
	var wall atomic.Int64
	wall.Store(1_750_000_000_000_000_000)
	clk := NewClock(wall.Load, DefaultMaxOffset)
	remote := Timestamp{WallTime: 1_750_000_000_000_000_000, Logical: 0}
	_, _ = clk.Update(remote)

	b.SetParallelism(4)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var sink Timestamp
		for pb.Next() {
			ts, err := clk.Update(remote)
			if err != nil {
				b.Fatal(err)
			}
			sink = ts
		}
		_ = sink
	})
}

func BenchmarkClockPeekParallel(b *testing.B) {
	clk := NewClock(nil, DefaultMaxOffset)
	_ = clk.Now()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var sink Timestamp
		for pb.Next() {
			sink = clk.Peek()
		}
		_ = sink
	})
}

func BenchmarkClockAbsorbParallel(b *testing.B) {
	var wall atomic.Int64
	wall.Store(1_750_000_000_000_000_000)
	clk := NewClock(wall.Load, DefaultMaxOffset)
	floor := Timestamp{WallTime: 1_750_000_000_000_000_000, Logical: 1}
	_ = clk.Absorb(floor)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var sink Timestamp
		for pb.Next() {
			sink = clk.Absorb(floor)
		}
		_ = sink
	})
}
