package cpuwait

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func TestBackoffStagesAndReset(t *testing.T) {
	var b Backoff
	for want := uint32(1); want <= maxPauseStages; want++ {
		b.Spin()
		if b.spins != want {
			t.Fatalf("after Spin %d: spins=%d, want %d", want, b.spins, want)
		}
	}
	b.Spin()
	if b.spins != maxPauseStages {
		t.Fatalf("after fallback Spin: spins=%d, want %d", b.spins, maxPauseStages)
	}
	b.Reset()
	if b.spins != 0 {
		t.Fatalf("after Reset: spins=%d, want 0", b.spins)
	}
	b.Spin()
	if b.spins != 1 {
		t.Fatalf("after Spin following Reset: spins=%d, want 1", b.spins)
	}
}

func TestBackoffProducerConsumerRace(t *testing.T) {
	const items = 2000
	var seq atomic.Uint64
	var payload uint64
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		var backoff Backoff
		for i := uint64(1); i <= items; i++ {
			backoff.Reset()
			for seq.Load() != 2*(i-1) {
				backoff.Spin()
			}
			payload = i * 7
			seq.Store(2*i - 1)
		}
	}()

	go func() {
		defer wg.Done()
		var backoff Backoff
		for i := uint64(1); i <= items; i++ {
			backoff.Reset()
			for seq.Load() != 2*i-1 {
				backoff.Spin()
			}
			if got, want := payload, i*7; got != want {
				t.Errorf("item %d: payload=%d, want %d", i, got, want)
				return
			}
			seq.Store(2 * i)
		}
	}()

	wg.Wait()
}

func TestBackoffGOMAXPROCS1NoLivelock(t *testing.T) {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)

	const rounds = 256
	var flag atomic.Uint64
	done := make(chan struct{})

	go func() {
		defer close(done)
		var backoff Backoff
		for i := uint64(1); i <= rounds; i++ {
			target := 2*i - 1
			backoff.Reset()
			for flag.Load() != target {
				backoff.Spin()
			}
			flag.Store(2 * i)
		}
	}()

	var backoff Backoff
	for i := uint64(1); i <= rounds; i++ {
		flag.Store(2*i - 1)
		target := 2 * i
		backoff.Reset()
		for flag.Load() != target {
			backoff.Spin()
		}
	}
	<-done
}

func TestBackoffZeroAllocs(t *testing.T) {
	var b Backoff
	allocs := testing.AllocsPerRun(100, func() {
		b.Reset()
		for range maxPauseStages + 1 {
			b.Spin()
		}
	})
	if allocs != 0 {
		t.Fatalf("Backoff allocs=%v, want 0", allocs)
	}
}

func BenchmarkBackoffVsGosched(b *testing.B) {
	b.Run("Pause", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			Pause()
		}
	})
	b.Run("BackoffStage0", func(b *testing.B) {
		b.ReportAllocs()
		var bo Backoff
		for range b.N {
			bo.Reset()
			bo.Spin()
		}
	})
	b.Run("BackoffStages0to5", func(b *testing.B) {
		b.ReportAllocs()
		var bo Backoff
		for i := range b.N {
			if i%maxPauseStages == 0 {
				bo.Reset()
			}
			bo.Spin()
		}
	})
	b.Run("Gosched", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			runtime.Gosched()
		}
	})
}
