package nodemem

import (
	"sync"
	"sync/atomic"
	"testing"
)

func BenchmarkShareTryReserveRelease(b *testing.B) {
	ledger := NewLedger(PlanFor(10 << 30))
	share := ledger.Query
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if !share.TryReserve(Quantum) {
			b.Fatal("refused")
		}
		share.Release(Quantum)
	}
}

func BenchmarkShareTryReserveReleaseParallel64(b *testing.B) {
	ledger := NewLedger(PlanFor(10 << 30))
	share := ledger.Query
	b.ReportAllocs()
	b.SetParallelism(4) // 4 * GOMAXPROCS(16) = 64 goroutines on 16-core host
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if !share.TryReserve(Quantum) {
				b.Error("refused")
				return
			}
			share.Release(Quantum)
		}
	})
}

func BenchmarkReservationRaiseReleaseLargeParallel64(b *testing.B) {
	ledger := NewLedger(PlanFor(100 << 30))
	b.ReportAllocs()
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var r Reservation
		for pb.Next() {
			r.Begin(ledger)
			var mark atomic.Int64
			if err := r.Raise(&mark, registerBytes); err != nil {
				b.Error(err)
				return
			}
			r.Release()
		}
	})
}

func BenchmarkLedgerStatsUnderLargeLoad(b *testing.B) {
	ledger := NewLedger(PlanFor(100 << 30))
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var r Reservation
			for {
				select {
				case <-stop:
					return
				default:
				}
				r.Begin(ledger)
				var mark atomic.Int64
				_ = r.Raise(&mark, registerBytes)
				r.Release()
			}
		}()
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_ = ledger.Stats()
	}
	b.StopTimer()
	close(stop)
	wg.Wait()
}
