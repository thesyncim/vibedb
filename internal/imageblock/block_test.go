package imageblock

import (
	"runtime"
	"sync"
	"testing"
)

func TestLeaseReuseAcrossGC(t *testing.T) {
	a, b := Borrow(), Borrow()
	a.Release()
	b.Release()
	runtime.GC()
	runtime.GC()
	x, y := Borrow(), Borrow()
	defer x.Release()
	defer y.Release()
	if x != a || y != b {
		t.Fatal("idle transfer buffers lost across GC")
	}
}

func TestExclusiveLeases(t *testing.T) {
	const n = 24
	ready := make(chan *Block, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			b := Borrow()
			defer b.Release()
			b[0], b[Size-1] = byte(i), byte(i)
			ready <- b
			<-start
			if b[0] != byte(i) || b[Size-1] != byte(i) {
				t.Error("shared live buffer")
			}
		})
	}
	var live [n]*Block
	for i := range n {
		live[i] = <-ready
		for _, p := range live[:i] {
			if live[i] == p {
				t.Error("duplicate checkout")
			}
		}
	}
	close(start)
	wg.Wait()
}

func BenchmarkLease(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		x := Borrow()
		x[0]++
		x.Release()
	}
}
