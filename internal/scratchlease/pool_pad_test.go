package scratchlease

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestPoolZeroAllocsAndStress(t *testing.T) {
	var p Pool[[64]byte]
	buf := new([64]byte)
	if !p.Put(buf) {
		t.Fatal("expected Put success")
	}
	if got := testing.AllocsPerRun(200, func() {
		v := p.Get()
		if v == nil {
			t.Fatal("expected non-nil Get")
		}
		if !p.Put(v) {
			t.Fatal("expected Put success")
		}
	}); got != 0 {
		t.Fatalf("warm Pool Get/Put allocs = %v, want 0", got)
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := new([64]byte)
			for range 1000 {
				if v := p.Get(); v != nil {
					p.Put(v)
				} else {
					p.Put(local)
				}
			}
		}()
	}
	wg.Wait()
}

type unpaddedPool[T any] struct {
	idle [8]atomic.Pointer[T]
}

func (p *unpaddedPool[T]) get() *T {
	for i := range p.idle {
		if v := p.idle[i].Load(); v != nil && p.idle[i].CompareAndSwap(v, nil) {
			return v
		}
	}
	return nil
}

func (p *unpaddedPool[T]) put(t *T) bool {
	if t == nil {
		return false
	}
	for i := range p.idle {
		if p.idle[i].Load() == nil && p.idle[i].CompareAndSwap(nil, t) {
			return true
		}
	}
	return false
}

func BenchmarkPoolGetPutParallel(b *testing.B) {
	var unpadded unpaddedPool[[64]byte]
	var padded Pool[[64]byte]
	for range 8 {
		unpadded.put(new([64]byte))
		padded.Put(new([64]byte))
	}
	b.Run("Unpadded64B", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			local := new([64]byte)
			for pb.Next() {
				if v := unpadded.get(); v != nil {
					unpadded.put(v)
				} else {
					unpadded.put(local)
				}
			}
		})
	})
	b.Run("CacheLinePadded", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			local := new([64]byte)
			for pb.Next() {
				if v := padded.Get(); v != nil {
					padded.Put(v)
				} else {
					padded.Put(local)
				}
			}
		})
	})
}
