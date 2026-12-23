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

type poolSlot64[T any] struct {
	ptr atomic.Pointer[T]
	_   [56]byte
}

type padded64Pool[T any] struct {
	idle [8]poolSlot64[T]
}

func (p *padded64Pool[T]) get() *T {
	for i := range p.idle {
		if v := p.idle[i].ptr.Load(); v != nil && p.idle[i].ptr.CompareAndSwap(v, nil) {
			return v
		}
	}
	return nil
}

func (p *padded64Pool[T]) put(t *T) bool {
	if t == nil {
		return false
	}
	for i := range p.idle {
		if p.idle[i].ptr.Load() == nil && p.idle[i].ptr.CompareAndSwap(nil, t) {
			return true
		}
	}
	return false
}

func BenchmarkPoolGetPutParallel(b *testing.B) {
	var pad64 padded64Pool[[64]byte]
	var pad128 Pool[[64]byte]
	for range 8 {
		pad64.put(new([64]byte))
		pad128.Put(new([64]byte))
	}
	b.Run("Padded64B", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			local := new([64]byte)
			for pb.Next() {
				if v := pad64.get(); v != nil {
					pad64.put(v)
				} else {
					pad64.put(local)
				}
			}
		})
	})
	b.Run("Padded128B", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			local := new([64]byte)
			for pb.Next() {
				if v := pad128.Get(); v != nil {
					pad128.Put(v)
				} else {
					pad128.Put(local)
				}
			}
		})
	})
}
