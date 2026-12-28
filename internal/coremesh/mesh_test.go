package coremesh

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func TestSPSCBasicFIFOAndBounds(t *testing.T) {
	for _, tc := range []struct {
		req  int
		want int
	}{
		{1, 1},
		{2, 2},
		{3, 4},
		{4, 4},
		{5, 8},
		{16, 16},
	} {
		q := NewSPSC[int](tc.req)
		if got := q.Cap(); got != tc.want {
			t.Fatalf("NewSPSC(%d).Cap() = %d, want %d", tc.req, got, tc.want)
		}
		if !q.Empty() || q.Len() != 0 {
			t.Fatalf("new ring not empty: len=%d", q.Len())
		}
		if _, ok := q.TryPop(); ok {
			t.Fatalf("TryPop on empty ring succeeded")
		}
		for i := range tc.want {
			if !q.TryPush(i + 1) {
				t.Fatalf("TryPush(%d) failed at cap %d", i+1, tc.want)
			}
		}
		if q.TryPush(-1) {
			t.Fatalf("TryPush succeeded on full ring (cap=%d)", tc.want)
		}
		if q.Len() != tc.want || q.Empty() {
			t.Fatalf("full ring len=%d empty=%v, want %d false", q.Len(), q.Empty(), tc.want)
		}
		for i := range tc.want {
			v, ok := q.TryPop()
			if !ok || v != i+1 {
				t.Fatalf("TryPop #%d = (%d, %v), want (%d, true)", i, v, ok, i+1)
			}
		}
		if _, ok := q.TryPop(); ok {
			t.Fatalf("TryPop succeeded after draining ring")
		}
		if !q.Empty() || q.Len() != 0 {
			t.Fatalf("drained ring len=%d, want 0", q.Len())
		}
	}

	assertPanics(t, func() { _ = NewSPSC[int](0) })
	assertPanics(t, func() { _ = NewSPSC[int](-4) })
}

func TestSPSCWraparound(t *testing.T) {
	q := NewSPSC[int](4)
	nextPush := 1
	nextPop := 1
	for round := range 200 {
		pushCount := (round % 4) + 1
		for range pushCount {
			if q.TryPush(nextPush) {
				nextPush++
			}
		}
		popCount := ((round + 1) % 3) + 1
		for range popCount {
			v, ok := q.TryPop()
			if !ok {
				break
			}
			if v != nextPop {
				t.Fatalf("round %d: got %d, want %d", round, v, nextPop)
			}
			nextPop++
		}
	}
	for nextPop < nextPush {
		v, ok := q.TryPop()
		if !ok || v != nextPop {
			t.Fatalf("final pop: got (%d, %v), want (%d, true)", v, ok, nextPop)
		}
		nextPop++
	}
	if !q.Empty() {
		t.Fatalf("ring not empty after drain: len=%d", q.Len())
	}
}

func TestSPSCPushBatchAndDrain(t *testing.T) {
	q := NewSPSC[int](8)

	if n := q.PushBatch(nil); n != 0 {
		t.Fatalf("PushBatch(nil) = %d, want 0", n)
	}
	if n := q.PushBatch([]int{1, 2, 3, 4, 5, 6}); n != 6 {
		t.Fatalf("PushBatch(6) = %d, want 6", n)
	}
	// Pop 4 so cachedTail becomes 0->4 only when refreshed.
	for i := 1; i <= 4; i++ {
		v, ok := q.TryPop()
		if !ok || v != i {
			t.Fatalf("TryPop = (%d, %v), want (%d, true)", v, ok, i)
		}
	}
	// Stale cachedTail is 0 (appears to have 2 free); refreshing allows all 6 to fit.
	if n := q.PushBatch([]int{7, 8, 9, 10, 11, 12, 13}); n != 6 {
		t.Fatalf("PushBatch wrap = %d, want 6", n)
	}
	if q.Len() != 8 {
		t.Fatalf("Len() = %d, want 8", q.Len())
	}

	var got []int
	drained := q.Drain(func(v int) {
		got = append(got, v)
	})
	if drained != 8 {
		t.Fatalf("Drain() = %d, want 8", drained)
	}
	for i, want := range []int{5, 6, 7, 8, 9, 10, 11, 12} {
		if got[i] != want {
			t.Fatalf("got[%d] = %d, want %d", i, got[i], want)
		}
	}
	if n := q.Drain(nil); n != 0 {
		t.Fatalf("Drain on empty = %d, want 0", n)
	}
	// Nil callback still clears and drains.
	if n := q.PushBatch([]int{1, 2, 3}); n != 3 {
		t.Fatalf("PushBatch(3) = %d, want 3", n)
	}
	if n := q.Drain(nil); n != 3 || !q.Empty() {
		t.Fatalf("Drain(nil) = %d, len=%d, want 3, 0", n, q.Len())
	}
}

func TestSPSCPointerClearing(t *testing.T) {
	q := NewSPSC[*int](4)
	for i := range 4 {
		v := i
		if !q.TryPush(&v) {
			t.Fatalf("TryPush %d failed", i)
		}
	}
	if _, ok := q.TryPop(); !ok {
		t.Fatalf("TryPop failed")
	}
	if q.slots[0] != nil {
		t.Fatalf("slot 0 not cleared after TryPop")
	}
	if n := q.Drain(func(*int) {}); n != 3 {
		t.Fatalf("Drain = %d, want 3", n)
	}
	for i, p := range q.slots {
		if p != nil {
			t.Fatalf("slot %d not cleared after Drain", i)
		}
	}
}

func TestSPSCRace(t *testing.T) {
	const total = 20000
	q := NewSPSC[int](64)
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(3)

	go func() {
		defer wg.Done()
		for i := 1; i <= total; i++ {
			for !q.TryPush(i) {
				runtime.Gosched()
			}
		}
	}()

	go func() {
		defer wg.Done()
		defer close(done)
		want := 1
		for want <= total {
			if n := q.Drain(func(v int) {
				if v != want {
					t.Errorf("SPSC out of order: got %d, want %d", v, want)
				}
				want++
			}); n == 0 {
				runtime.Gosched()
			}
		}
	}()

	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				l := q.Len()
				if l < 0 || l > q.Cap() {
					t.Errorf("Len() out of bounds: %d (cap %d)", l, q.Cap())
					return
				}
				_ = q.Empty()
				runtime.Gosched()
			}
		}
	}()

	wg.Wait()
}

func TestSPSCZeroAllocs(t *testing.T) {
	q := NewSPSC[int](64)
	batch := []int{1, 2, 3, 4, 5, 6, 7, 8}
	sink := 0
	if allocs := testing.AllocsPerRun(100, func() {
		q.TryPush(42)
		v, _ := q.TryPop()
		sink += v
		q.PushBatch(batch)
		q.Drain(func(x int) {
			sink += x
		})
	}); allocs != 0 {
		t.Fatalf("SPSC allocs=%v, want 0", allocs)
	}
	if sink == 0 {
		t.Fatalf("unexpected sink 0")
	}
}

func TestMPSCBasicAndCap(t *testing.T) {
	for _, tc := range []struct {
		req  int
		want int
	}{
		{1, 2},
		{2, 2},
		{3, 4},
		{5, 8},
		{16, 16},
	} {
		q := NewMPSC[int](tc.req)
		if got := q.Cap(); got != tc.want {
			t.Fatalf("NewMPSC(%d).Cap() = %d, want %d", tc.req, got, tc.want)
		}
		if !q.Empty() || q.Len() != 0 {
			t.Fatalf("new MPSC not empty: len=%d", q.Len())
		}
		if _, ok := q.TryPop(); ok {
			t.Fatalf("TryPop on empty MPSC succeeded")
		}
		for i := range tc.want {
			if !q.TryPush(i + 1) {
				t.Fatalf("TryPush(%d) failed at cap %d", i+1, tc.want)
			}
		}
		if q.TryPush(-1) {
			t.Fatalf("TryPush succeeded on full MPSC (cap=%d)", tc.want)
		}
		if q.Len() != tc.want || q.Empty() {
			t.Fatalf("full MPSC len=%d empty=%v, want %d false", q.Len(), q.Empty(), tc.want)
		}
		if n := q.Drain(1, func(v int) {
			if v != 1 {
				t.Fatalf("Drain(1) got %d, want 1", v)
			}
		}); n != 1 {
			t.Fatalf("Drain(1) = %d, want 1", n)
		}
		var rest []int
		if n := q.Drain(0, func(v int) { rest = append(rest, v) }); n != tc.want-1 {
			t.Fatalf("Drain(0) = %d, want %d", n, tc.want-1)
		}
		for i, v := range rest {
			if v != i+2 {
				t.Fatalf("rest[%d] = %d, want %d", i, v, i+2)
			}
		}
		if !q.Empty() {
			t.Fatalf("drained MPSC len=%d, want 0", q.Len())
		}
		// Wraparound with Drain(-1, nil).
		for i := range tc.want {
			q.PushSpin(i + 100)
		}
		if n := q.Drain(-1, nil); n != tc.want || !q.Empty() {
			t.Fatalf("Drain(-1, nil) = %d, len=%d, want %d, 0", n, q.Len(), tc.want)
		}
	}

	assertPanics(t, func() { _ = NewMPSC[int](0) })
	assertPanics(t, func() { _ = NewMPSC[int](-2) })
}

func TestMPSCPointerClearing(t *testing.T) {
	q := NewMPSC[*int](4)
	for i := range 4 {
		v := i
		if !q.TryPush(&v) {
			t.Fatalf("TryPush %d failed", i)
		}
	}
	if _, ok := q.TryPop(); !ok {
		t.Fatalf("TryPop failed")
	}
	if q.slots[0].val != nil {
		t.Fatalf("slot 0 not cleared after TryPop")
	}
	if n := q.Drain(0, func(*int) {}); n != 3 {
		t.Fatalf("Drain = %d, want 3", n)
	}
	for i := range q.slots {
		if q.slots[i].val != nil {
			t.Fatalf("slot %d not cleared after Drain", i)
		}
	}
}

func TestMPSCConcurrentStress(t *testing.T) {
	const (
		producers   = 6
		perProducer = 4000
		total       = producers * perProducer
	)
	q := NewMPSC[uint64](64)
	done := make(chan struct{})
	var prodWG sync.WaitGroup
	var obsWG sync.WaitGroup

	for p := range producers {
		prodWG.Add(1)
		go func(pid uint64) {
			defer prodWG.Done()
			for seq := uint64(1); seq <= perProducer; seq++ {
				msg := (pid << 32) | seq
				if seq&1 == 0 {
					q.PushSpin(msg)
				} else {
					for !q.TryPush(msg) {
						runtime.Gosched()
					}
				}
			}
		}(uint64(p))
	}

	obsWG.Add(1)
	go func() {
		defer obsWG.Done()
		for {
			select {
			case <-done:
				return
			default:
				l := q.Len()
				if l < 0 || l > q.Cap() {
					t.Errorf("MPSC Len() out of bounds: %d (cap %d)", l, q.Cap())
					return
				}
				_ = q.Empty()
				runtime.Gosched()
			}
		}
	}()

	seen := make([][]bool, producers)
	for p := range producers {
		seen[p] = make([]bool, perProducer+1)
	}
	received := 0
	record := func(msg uint64) {
		pid := int(msg >> 32)
		seq := int(msg & 0xffffffff)
		if pid < 0 || pid >= producers || seq < 1 || seq > perProducer {
			t.Errorf("invalid message pid=%d seq=%d", pid, seq)
			return
		}
		if seen[pid][seq] {
			t.Errorf("duplicate message pid=%d seq=%d", pid, seq)
			return
		}
		seen[pid][seq] = true
		received++
	}

	for received < total {
		if received%17 == 0 {
			if v, ok := q.TryPop(); ok {
				record(v)
				continue
			}
		}
		if n := q.Drain(0, record); n == 0 {
			runtime.Gosched()
		}
	}

	close(done)
	prodWG.Wait()
	obsWG.Wait()

	if received != total || !q.Empty() {
		t.Fatalf("received=%d len=%d, want %d and 0", received, q.Len(), total)
	}
	for p := range producers {
		for seq := 1; seq <= perProducer; seq++ {
			if !seen[p][seq] {
				t.Fatalf("missing message pid=%d seq=%d", p, seq)
			}
		}
	}
}

func TestMPSCGOMAXPROCS1NoLivelock(t *testing.T) {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)

	const (
		producers   = 2
		perProducer = 256
		total       = producers * perProducer
	)
	q := NewMPSC[int](2)
	var wg sync.WaitGroup
	for p := range producers {
		wg.Add(1)
		go func(pid int) {
			defer wg.Done()
			for i := range perProducer {
				q.PushSpin(pid*perProducer + i)
			}
		}(p)
	}

	received := 0
	for received < total {
		received += q.Drain(0, func(int) {})
		if received < total {
			runtime.Gosched()
		}
	}
	wg.Wait()
	if received != total {
		t.Fatalf("received=%d, want %d", received, total)
	}
}

func TestMPSCZeroAllocs(t *testing.T) {
	q := NewMPSC[int](64)
	sink := 0
	if allocs := testing.AllocsPerRun(100, func() {
		q.TryPush(1)
		q.PushSpin(2)
		v, _ := q.TryPop()
		sink += v
		q.Drain(0, func(x int) {
			sink += x
		})
	}); allocs != 0 {
		t.Fatalf("MPSC allocs=%v, want 0", allocs)
	}
	if sink == 0 {
		t.Fatalf("unexpected sink 0")
	}
}

func TestMeshAllToAllAndPendingExactness(t *testing.T) {
	const (
		cores   = 4
		laneCap = 8
	)
	m := NewMesh[uint64](cores, laneCap, nil)
	if m.Cores() != cores {
		t.Fatalf("Cores() = %d, want %d", m.Cores(), cores)
	}

	for to := range cores {
		if m.Pending(to) != 0 || m.PendingPtr(to).Load() != 0 {
			t.Fatalf("initial pending[%d] != 0", to)
		}
		for from := range cores {
			for seq := uint64(1); seq <= 3; seq++ {
				if !m.Send(from, to, (uint64(from)<<32)|seq) {
					t.Fatalf("Send(%d->%d, %d) failed", from, to, seq)
				}
			}
		}
		want := uint32(cores * 3)
		if got := m.Pending(to); got != want {
			t.Fatalf("Pending(%d) = %d, want %d", to, got, want)
		}
		if got := m.PendingPtr(to).Load(); got != want {
			t.Fatalf("PendingPtr(%d).Load() = %d, want %d", to, got, want)
		}
	}

	// Fill lane (0 -> 1) and confirm failed Send does not alter Pending(1).
	before := m.Pending(1)
	for m.Send(0, 1, 999) {
		before++
	}
	if got := m.Pending(1); got != before {
		t.Fatalf("Pending(1) after full Send = %d, want %d", got, before)
	}

	for to := range cores {
		lastSeq := make([]uint64, cores)
		drained := m.Drain(to, func(from int, msg uint64) {
			if msg == 999 {
				return
			}
			msgFrom := int(msg >> 32)
			seq := msg & 0xffffffff
			if msgFrom != from {
				t.Fatalf("to=%d: callback from=%d != payload from=%d", to, from, msgFrom)
			}
			if seq != lastSeq[from]+1 {
				t.Fatalf("lane %d->%d: seq=%d, want %d", from, to, seq, lastSeq[from]+1)
			}
			lastSeq[from] = seq
		})
		if drained == 0 {
			t.Fatalf("Drain(%d) = 0", to)
		}
		if got := m.Pending(to); got != 0 {
			t.Fatalf("Pending(%d) after Drain = %d, want 0", to, got)
		}
		for from := range cores {
			if lastSeq[from] != 3 {
				t.Fatalf("lane %d->%d: lastSeq=%d, want 3", from, to, lastSeq[from])
			}
		}
	}

	assertPanics(t, func() { _ = NewMesh[int](0, 8, nil) })
	assertPanics(t, func() { _ = NewMesh[int](4, 0, nil) })
	assertPanics(t, func() { _ = m.Send(-1, 0, 1) })
	assertPanics(t, func() { _ = m.Send(0, -1, 1) })
	assertPanics(t, func() { _ = m.Send(cores, 0, 1) })
	assertPanics(t, func() { _ = m.Send(0, cores, 1) })
}

func TestMeshWakeCallbackAndSetWake(t *testing.T) {
	var woken atomic.Int64
	var lastCore atomic.Int64
	lastCore.Store(-1)

	m := NewMesh[int](4, 4, func(toCore int) {
		woken.Add(1)
		lastCore.Store(int64(toCore))
	})

	// Awake core is not woken.
	if !m.Send(0, 2, 1) {
		t.Fatalf("Send failed")
	}
	if woken.Load() != 0 {
		t.Fatalf("woken=%d for awake core, want 0", woken.Load())
	}

	// Sleeping core triggers wake with exact core ID.
	m.SetSleeping(2, true)
	if !m.Send(0, 2, 2) {
		t.Fatalf("Send failed")
	}
	if woken.Load() != 1 || lastCore.Load() != 2 {
		t.Fatalf("woken=%d lastCore=%d, want 1, 2", woken.Load(), lastCore.Load())
	}

	// Full lane must not trigger wake.
	if !m.Send(0, 2, 3) || !m.Send(0, 2, 4) {
		t.Fatalf("Send fill failed")
	}
	beforeFull := woken.Load()
	if m.Send(0, 2, 5) {
		t.Fatalf("expected full lane")
	}
	if woken.Load() != beforeFull {
		t.Fatalf("wake fired on full lane")
	}

	// Custom per-core wake override.
	var customWoken atomic.Int64
	m.SetWake(2, func(core int) {
		if core != 2 {
			t.Errorf("custom wake got core %d, want 2", core)
		}
		customWoken.Add(1)
	})
	m.Drain(2, nil)
	if !m.Send(1, 2, 6) {
		t.Fatalf("Send after SetWake failed")
	}
	if customWoken.Load() != 1 || woken.Load() != beforeFull {
		t.Fatalf("customWoken=%d defaultWoken=%d, want 1, %d", customWoken.Load(), woken.Load(), beforeFull)
	}

	// Clearing wake suppresses notification.
	m.SetWake(2, nil)
	if !m.Send(1, 2, 7) {
		t.Fatalf("Send after clear wake failed")
	}
	if customWoken.Load() != 1 {
		t.Fatalf("cleared wake fired")
	}
}

func TestMeshConcurrentStress(t *testing.T) {
	const (
		cores   = 4
		laneCap = 16
		perPair = 2000
		maxPend = uint32(cores * cores * perPair)
	)
	var wakeCount [cores]atomic.Uint64
	m := NewMesh[uint64](cores, laneCap, func(toCore int) {
		wakeCount[toCore].Add(1)
	})

	var sendWG sync.WaitGroup
	var recvWG sync.WaitGroup
	var sendersDone atomic.Bool

	for to := range cores {
		recvWG.Add(1)
		go func(core int) {
			defer recvWG.Done()
			nextSeq := make([]uint64, cores)
			totalForCore := 0
			wantTotal := cores * perPair
			pendPtr := m.PendingPtr(core)

			for totalForCore < wantTotal {
				if p := pendPtr.Load(); p > maxPend {
					t.Errorf("core %d pending underflow/overflow: %d", core, p)
					return
				}
				drained := m.Drain(core, func(from int, msg uint64) {
					msgFrom := int(msg >> 32)
					seq := msg & 0xffffffff
					if msgFrom != from {
						t.Errorf("core %d: from=%d != msgFrom=%d", core, from, msgFrom)
						return
					}
					if seq != nextSeq[from]+1 {
						t.Errorf("lane %d->%d: seq=%d, want %d", from, core, seq, nextSeq[from]+1)
						return
					}
					nextSeq[from] = seq
					totalForCore++
				})
				if drained == 0 {
					m.SetSleeping(core, true)
					if m.Pending(core) == 0 && !sendersDone.Load() {
						runtime.Gosched()
					}
					m.SetSleeping(core, false)
				}
			}
			for from := range cores {
				if nextSeq[from] != perPair {
					t.Errorf("lane %d->%d: received %d, want %d", from, core, nextSeq[from], perPair)
				}
			}
		}(to)
	}

	for from := range cores {
		sendWG.Add(1)
		go func(src int) {
			defer sendWG.Done()
			for seq := uint64(1); seq <= perPair; seq++ {
				for to := range cores {
					msg := (uint64(src) << 32) | seq
					for !m.Send(src, to, msg) {
						runtime.Gosched()
					}
				}
			}
		}(from)
	}

	sendWG.Wait()
	sendersDone.Store(true)
	recvWG.Wait()

	for core := range cores {
		if got := m.Pending(core); got != 0 {
			t.Fatalf("final Pending(%d) = %d, want 0", core, got)
		}
	}
}

func TestMeshZeroAllocs(t *testing.T) {
	m := NewMesh[int](4, 64, nil)
	sink := 0
	if allocs := testing.AllocsPerRun(100, func() {
		m.Send(0, 1, 7)
		m.Send(2, 1, 9)
		m.Drain(1, func(from int, msg int) {
			sink += from + msg
		})
	}); allocs != 0 {
		t.Fatalf("Mesh allocs=%v, want 0", allocs)
	}
	if sink == 0 {
		t.Fatalf("unexpected sink 0")
	}
}

func BenchmarkSPSC(b *testing.B) {
	b.Run("PushPop", func(b *testing.B) {
		q := NewSPSC[uint64](1024)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			q.TryPush(uint64(i))
			_, _ = q.TryPop()
		}
	})

	b.Run("Batch64", func(b *testing.B) {
		q := NewSPSC[uint64](1024)
		var batch [64]uint64
		for i := range batch {
			batch[i] = uint64(i)
		}
		var sink uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; {
			n := q.PushBatch(batch[:min(64, b.N-i)])
			i += n
			q.Drain(func(v uint64) {
				sink += v
			})
		}
		_ = sink
	})

	b.Run("PingPong", func(b *testing.B) {
		q := NewSPSC[uint64](1024)
		done := make(chan struct{})
		b.ReportAllocs()
		b.ResetTimer()
		go func() {
			defer close(done)
			var got int
			for got < b.N {
				got += q.Drain(func(uint64) {})
			}
		}()
		for i := range b.N {
			for !q.TryPush(uint64(i)) {
				runtime.Gosched()
			}
		}
		<-done
	})
}

func BenchmarkMPSC(b *testing.B) {
	b.Run("SingleThreadPushPop", func(b *testing.B) {
		q := NewMPSC[uint64](1024)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			q.TryPush(uint64(i))
			_, _ = q.TryPop()
		}
	})

	b.Run("Producers4", func(b *testing.B) {
		const producers = 4
		q := NewMPSC[uint64](4096)
		b.ReportAllocs()
		b.ResetTimer()

		total := b.N
		per := total / producers
		rem := total % producers
		var wg sync.WaitGroup
		for p := range producers {
			n := per
			if p < rem {
				n++
			}
			wg.Add(1)
			go func(count int) {
				defer wg.Done()
				for i := range count {
					q.PushSpin(uint64(i))
				}
			}(n)
		}

		got := 0
		for got < total {
			got += q.Drain(0, func(uint64) {})
		}
		wg.Wait()
	})
}

func BenchmarkMeshVsChan(b *testing.B) {
	b.Run("SPSC/TryPushPop", func(b *testing.B) {
		q := NewSPSC[uint64](1024)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			q.TryPush(uint64(i))
			_, _ = q.TryPop()
		}
	})

	b.Run("Chan/SendRecv", func(b *testing.B) {
		ch := make(chan uint64, 1024)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			ch <- uint64(i)
			<-ch
		}
	})

	b.Run("Mesh/SendDrain", func(b *testing.B) {
		m := NewMesh[uint64](4, 1024, nil)
		var sink uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			m.Send(0, 1, uint64(i))
			m.Drain(1, func(_ int, v uint64) {
				sink += v
			})
		}
		_ = sink
	})

	b.Run("Mesh/SendDrainBatch64", func(b *testing.B) {
		m := NewMesh[uint64](4, 1024, nil)
		var sink uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; {
			n := min(64, b.N-i)
			for j := range n {
				m.Send(0, 1, uint64(i+j))
			}
			m.Drain(1, func(_ int, v uint64) {
				sink += v
			})
			i += n
		}
		_ = sink
	})

	b.Run("Mesh/CrossCorePingPong", func(b *testing.B) {
		m := NewMesh[uint64](4, 1024, nil)
		done := make(chan struct{})
		b.ReportAllocs()
		b.ResetTimer()
		go func() {
			defer close(done)
			got := 0
			for got < b.N {
				got += m.Drain(1, func(int, uint64) {})
			}
		}()
		for i := range b.N {
			for !m.Send(0, 1, uint64(i)) {
				runtime.Gosched()
			}
		}
		<-done
	})

	b.Run("Chan/CrossCorePingPong", func(b *testing.B) {
		ch := make(chan uint64, 1024)
		done := make(chan struct{})
		b.ReportAllocs()
		b.ResetTimer()
		go func() {
			defer close(done)
			for range b.N {
				<-ch
			}
		}()
		for i := range b.N {
			ch <- uint64(i)
		}
		<-done
	})

	b.Run("Mesh/PendingPtrLoad", func(b *testing.B) {
		m := NewMesh[uint64](4, 1024, nil)
		p := m.PendingPtr(1)
		var sink uint32
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			sink += p.Load()
		}
		_ = sink
	})
}

func assertPanics(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r == nil {
			t.Fatalf("expected panic, got nil")
		}
	}()
	fn()
}
