package sequence

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
)

type fixedSource struct{ seq *Sequence }

func (f fixedSource) Sequence(string, bool) (*Sequence, error) { return f.seq, nil }

func TestSequenceLockFreeZeroAllocs(t *testing.T) {
	q := New("orders_id_seq", State{
		DataType: "BIGINT", Increment: 1, MinValue: 1, MaxValue: math.MaxInt64,
		Start: 1, Cache: 1, Last: 1, ID: 42,
	}, nil)
	sess := &Session{Source: fixedSource{seq: q}}
	if _, err := sess.NextVal("orders_id_seq"); err != nil {
		t.Fatalf("warmup NextVal: %v", err)
	}
	if a := testing.AllocsPerRun(100, func() {
		if _, err := q.Next(); err != nil {
			t.Fatalf("Next: %v", err)
		}
		if _, err := sess.CurrVal("orders_id_seq"); err != nil {
			t.Fatalf("CurrVal: %v", err)
		}
		if id, ok := q.ID(); !ok || id != 42 {
			t.Fatalf("ID=(%d,%v)", id, ok)
		}
	}); a != 0 {
		t.Fatalf("lock-free sequence warm path allocated %.2f times, want 0", a)
	}
}

func TestSequenceLockFreeUniquenessAndStress(t *testing.T) {
	const (
		goroutines = 16
		perG       = 2000
		total      = goroutines * perG
	)
	q := New("s_uniq", State{
		DataType: "BIGINT", Increment: 1, MinValue: 1, MaxValue: math.MaxInt64,
		Start: 1, Cache: 1, Last: 1, ID: 1,
	}, nil)
	seen := make([]atomic.Uint32, total+1)
	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perG {
				v, err := q.Next()
				if err != nil {
					t.Errorf("Next: %v", err)
					return
				}
				if v < 1 || v > total {
					t.Errorf("value out of expected range: %d", v)
					return
				}
				if seen[v].Add(1) != 1 {
					t.Errorf("duplicate sequence value %d", v)
					return
				}
			}
		}()
	}
	wg.Wait()
	for i := 1; i <= total; i++ {
		if seen[i].Load() != 1 {
			t.Fatalf("missing sequence value %d", i)
		}
	}
	pos := q.Position()
	if pos.Last != total || !pos.Called {
		t.Fatalf("Position=(%d,%v), want (%d,true)", pos.Last, pos.Called, total)
	}

	// Concurrent Next + Position + Set + Observe + Drop stress.
	q2 := New("s_stress", State{
		DataType: "BIGINT", Increment: 1, MinValue: 1, MaxValue: math.MaxInt64,
		Start: 1, Cache: 1, Last: 1, ID: 7,
	}, nil)
	var done atomic.Bool
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				_, _ = q2.Next()
				_ = q2.Position()
				_, _ = q2.ID()
			}
		}()
	}
	for i := range 50 {
		_ = q2.Set(context.Background(), int64(i*100+1), false)
		q2.Observe(State{
			DataType: "BIGINT", Increment: 1, MinValue: 1, MaxValue: math.MaxInt64,
			Start: 1, Cache: 1, Last: int64(i*100 + 50), Called: true, ID: 7,
		})
	}
	q2.Lock()
	q2.Drop()
	q2.Unlock()
	done.Store(true)
	wg.Wait()
	if _, ok := q2.ID(); ok {
		t.Fatal("dropped sequence reported live ID")
	}
	if _, err := q2.Next(); err == nil {
		t.Fatal("dropped sequence handed out value")
	}
}

func BenchmarkSequenceNextParallel(b *testing.B) {
	b.Run("LegacyMutex", func(b *testing.B) {
		q := New("legacy", State{
			DataType: "BIGINT", Increment: 1, MinValue: 1, MaxValue: math.MaxInt64,
			Start: 1, Cache: 1, Last: 1, ID: 1,
		}, nil)
		// Force legacy mutex path for fair in-process comparison.
		q.mu.Lock()
		q.disarmFastLocked()
		q.mu.Unlock()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int64
			for pb.Next() {
				q.mu.Lock()
				q.last++
				q.called = true
				sink += q.last
				q.mu.Unlock()
			}
			_ = sink
		})
	})
	b.Run("LockFree", func(b *testing.B) {
		q := New("lockfree", State{
			DataType: "BIGINT", Increment: 1, MinValue: 1, MaxValue: math.MaxInt64,
			Start: 1, Cache: 1, Last: 1, ID: 1,
		}, nil)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink int64
			for pb.Next() {
				v, err := q.Next()
				if err != nil {
					b.Fatal(err)
				}
				sink += v
			}
			_ = sink
		})
	})
	b.Run("ID/LegacyMutex", func(b *testing.B) {
		q := New("id_legacy", State{
			DataType: "BIGINT", Increment: 1, MinValue: 1, MaxValue: math.MaxInt64,
			Start: 1, Cache: 1, Last: 1, ID: 42,
		}, nil)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink uint64
			for pb.Next() {
				q.mu.Lock()
				sink += q.stored.ID
				q.mu.Unlock()
			}
			_ = sink
		})
	})
	b.Run("ID/LockFree", func(b *testing.B) {
		q := New("id_lockfree", State{
			DataType: "BIGINT", Increment: 1, MinValue: 1, MaxValue: math.MaxInt64,
			Start: 1, Cache: 1, Last: 1, ID: 42,
		}, nil)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink uint64
			for pb.Next() {
				id, _ := q.ID()
				sink += id
			}
			_ = sink
		})
	})
}
