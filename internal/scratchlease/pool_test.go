package scratchlease

import (
	"runtime"
	"sync"
	"testing"
)

func TestLeaseOverlap(t *testing.T) {
	var p WithFirst[[32]byte]
	var wg sync.WaitGroup
	for id := 1; id <= 24; id++ {
		wg.Go(func() {
			for range 100 {
				b := p.Acquire()
				if *b != [32]byte{} {
					t.Error("uncleared lease")
					return
				}
				b[0] = byte(id)
				runtime.Gosched()
				if b[0] != byte(id) {
					t.Error("shared lease")
					return
				}
				p.Release(b)
			}
		})
	}
	wg.Wait()
}

func TestBounded(t *testing.T) {
	var p Pool[int]
	var xs [33]int
	for i := range xs {
		if p.Put(&xs[i]) != (i < 32) {
			t.Fatal(i)
		}
	}
	for i := range xs[:32] {
		if p.Get() != &xs[i] {
			t.Fatal(i)
		}
	}
	if p.Get() != nil || p.Put(nil) {
		t.Fatal("empty pool")
	}
}
